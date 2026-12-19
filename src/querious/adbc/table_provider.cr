require "querious-columnar"
require "querious-engine"
require "./status"
require "./driver"

module Querious
  module Adbc
    # Translates safe Querious `LogicalExpr` predicates and projections into standard
    # SQL for pushdown to any ADBC 1.1.0 data source.
    module AdbcSqlPushdown
      extend self

      SECS_PER_DAY = 86_400_i64

      def can_push?(expr : LogicalExpr) : Bool
        case expr
        when ColumnExpr
          true
        when LiteralExpr
          scalar_pushable?(expr.value)
        when BinaryExpr
          !binary_op_sql(expr.op).nil? && can_push?(expr.left) && can_push?(expr.right)
        when NotExpr
          can_push?(expr.expr)
        when IsNullExpr
          can_push?(expr.expr)
        when IsBoolExpr
          can_push?(expr.expr)
        when AliasExpr
          can_push?(expr.expr)
        when InListExpr
          !expr.list.empty? && can_push?(expr.expr) && expr.list.all? { |item| can_push?(item) }
        when LikeExpr
          !expr.case_insensitive? && expr.escape == '\\' && can_push?(expr.expr) && can_push?(expr.pattern)
        else
          false
        end
      end

      def translate_expr(expr : LogicalExpr, quote_char : Char = '"') : String?
        case expr
        when ColumnExpr
          SqlUtils.quote_identifier(expr.name, quote_char)
        when LiteralExpr
          format_scalar(expr.value)
        when BinaryExpr
          op = binary_op_sql(expr.op)
          return nil unless op
          l = translate_expr(expr.left, quote_char)
          r = translate_expr(expr.right, quote_char)
          return nil unless l && r
          "(#{l} #{op} #{r})"
        when NotExpr
          inner = translate_expr(expr.expr, quote_char)
          return nil unless inner
          "(NOT #{inner})"
        when IsNullExpr
          inner = translate_expr(expr.expr, quote_char)
          return nil unless inner
          expr.negated? ? "(#{inner} IS NOT NULL)" : "(#{inner} IS NULL)"
        when IsBoolExpr
          inner = translate_expr(expr.expr, quote_char)
          return nil unless inner
          op = expr.negated? ? "IS NOT" : "IS"
          val = expr.expected? ? "TRUE" : "FALSE"
          "(#{inner} #{op} #{val})"
        when AliasExpr
          translate_expr(expr.expr, quote_char)
        when InListExpr
          return nil if expr.list.empty?
          target = translate_expr(expr.expr, quote_char)
          return nil unless target
          items = Array(String).new(expr.list.size)
          expr.list.each do |item|
            rendered = translate_expr(item, quote_char)
            return nil unless rendered
            items << rendered
          end
          op = expr.negated? ? "NOT IN" : "IN"
          "(#{target} #{op} (#{items.join(", ")}))"
        when LikeExpr
          return nil if expr.case_insensitive? || expr.escape != '\\'
          target = translate_expr(expr.expr, quote_char)
          pat = translate_expr(expr.pattern, quote_char)
          return nil unless target && pat
          op = expr.negated? ? "NOT LIKE" : "LIKE"
          "(#{target} #{op} #{pat})"
        else
          nil
        end
      end

      def translate_filters(
        filters : Array(LogicalExpr),
        quote_char : Char = '"',
      ) : {String?, Bool}
        clauses = [] of String
        fully_pushed = true

        filters.each do |filter|
          filter.split_conjuncts.each do |conjunct|
            if sql = translate_expr(conjunct, quote_char)
              clauses << sql
            else
              fully_pushed = false
            end
          end
        end

        {clauses.empty? ? nil : clauses.join(" AND "), fully_pushed}
      end

      def build_select(
        catalog : String?,
        db_schema : String?,
        table_name : String,
        columns : Array(String),
        filters : Array(LogicalExpr) = [] of LogicalExpr,
        fetch : Int64? = nil,
        quote_char : Char = '"',
      ) : {String, Bool}
        where_sql, fully_pushed = translate_filters(filters, quote_char)
        select_list = if columns.empty?
                        "1"
                      else
                        columns.map { |c| SqlUtils.quote_identifier(c, quote_char) }.join(", ")
                      end

        sql = String.build do |io|
          io << "SELECT " << select_list
          io << " FROM " << SqlUtils.quote_table_ref(catalog, db_schema, table_name, quote_char)
          if w = where_sql
            io << " WHERE " << w
          end
          if f = fetch
            if fully_pushed
              io << " LIMIT " << Math.max(f, 0_i64)
            end
          end
        end

        {sql, fully_pushed}
      end

      private def binary_op_sql(op : BinaryOp) : String?
        case op
        when .eq?  then "="
        when .neq? then "!="
        when .lt?  then "<"
        when .lte? then "<="
        when .gt?  then ">"
        when .gte? then ">="
        when .and? then "AND"
        when .or?  then "OR"
        when .add? then "+"
        when .sub? then "-"
        when .mul? then "*"
        when .div? then "/"
        else            nil
        end
      end

      private def scalar_pushable?(sv : ScalarValue) : Bool
        return true if sv.null?
        v = sv.value
        case v
        when Bool, Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, String
          true
        when Float32
          v.finite?
        when Float64
          v.finite?
        else
          false
        end
      end

      private def format_scalar(sv : ScalarValue) : String?
        return "NULL" if sv.null?
        v = sv.value
        case sv.data_type.kind
        when .date32?
          if days = v.as?(Int32)
            iso = Time.unix(days.to_i64 * SECS_PER_DAY).to_utc.to_s("%Y-%m-%d")
            return "'#{iso}'"
          end
        when .timestamp?
          if raw = v.as?(Int64)
            unit = sv.data_type.time_unit || Columnar::TimeUnit::Nanosecond
            secs, nanos = case unit
                          when .second?      then {raw, 0}
                          when .millisecond? then {raw // 1_000, ((raw % 1_000) * 1_000_000).to_i32}
                          when .microsecond? then {raw // 1_000_000, ((raw % 1_000_000) * 1_000).to_i32}
                          else                    {raw // 1_000_000_000, (raw % 1_000_000_000).to_i32}
                          end
            if nanos < 0
              secs -= 1
              nanos += 1_000_000_000
            end
            t = Time.unix(secs).to_utc + nanos.nanoseconds
            return "'#{t.to_s("%Y-%m-%d %H:%M:%S.%6N")}'"
          end
        end

        case v
        when Bool
          v ? "TRUE" : "FALSE"
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64
          v.to_s
        when Float32
          v.finite? ? v.to_s : nil
        when Float64
          v.finite? ? v.to_s : nil
        when String
          "'#{v.gsub('\'', "''")}'"
        else
          nil
        end
      end
    end

    # Physical execution operator scanning an ADBC table via a pushed-down SQL query.
    class AdbcScanExec < Querious::ExecutionPlan
      getter provider : AdbcTableProvider
      getter schema : Columnar::Schema
      getter sql : String
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?

      def initialize(
        @provider : AdbcTableProvider,
        @schema : Columnar::Schema,
        @sql : String,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("AdbcScanExec only supports partition 0, got #{partition}") unless partition == 0
        context.check_cancelled!

        stmt = @provider.connection.new_statement
        begin
          stmt.sql_query = @sql
          res = stmt.execute_query
          AdbcScanStream.new(stmt, res.stream, @schema, context)
        rescue ex
          stmt.close rescue nil
          raise ex
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "AdbcScanExec: table=#{@provider.qualified_table_name}, sql=#{@sql.inspect}")
      end

      private class AdbcScanStream < Querious::RecordBatchStream
        getter schema : Columnar::Schema

        @stmt : Statement
        @inner : RecordBatchStream
        @context : TaskContext
        @closed = Atomic(Bool).new(false)

        def initialize(
          @stmt : Statement,
          @inner : RecordBatchStream,
          @schema : Columnar::Schema,
          @context : TaskContext,
        )
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed.get
          @context.check_cancelled!

          msg = @inner.next_message
          case msg
          when Columnar::RecordBatch
            if @schema.empty?
              rows = msg.row_count
              msg.release
              return Columnar::RecordBatch.new(@schema, [] of Columnar::ColumnArray, rows)
            end
            if SchemaEvolution.needs_alignment?(msg.schema, @schema)
              begin
                aligned = SchemaEvolution.align_batch(msg, @schema, @context.memory_pool)
                return aligned
              ensure
                msg.release
              end
            end
            msg
          when EndOfStream
            close
            msg
          when StreamError
            close
            msg
          else
            msg
          end
        rescue ex
          close
          raise ex
        end

        def close : Nil
          return if @closed.swap(true)
          begin
            @inner.close
          ensure
            @stmt.close rescue nil
          end
        end
      end
    end

    # Federated `Querious::TableProvider` backed by any `Querious::Adbc::Connection`
    # (`LocalConnection`, `FlightSqlConnection`, or dynamic C `CConnection`).
    #
    # Supports projection pushdown, safe `WHERE` filter pushdown, `LIMIT` pushdown,
    # and optional `INSERT INTO` via ADBC bulk ingestion (`IngestMode::Append`).
    class AdbcTableProvider
      include Querious::TableProvider

      getter connection : Connection
      getter table_name : String
      getter catalog : String?
      getter db_schema : String?
      getter quote_char : Char

      @mutex = Mutex.new
      @schema : Columnar::Schema?
      @last_pushed_sql : String? = nil

      def initialize(
        @connection : Connection,
        @table_name : String,
        @catalog : String? = nil,
        @db_schema : String? = nil,
        schema : Columnar::Schema? = nil,
        @quote_char : Char = '"',
      )
        @schema = schema
      end

      def qualified_table_name : String
        SqlUtils.format_table_ref(@catalog, @db_schema, @table_name)
      end

      def last_pushed_sql : String?
        @mutex.synchronize { @last_pushed_sql }
      end

      def schema : Columnar::Schema
        if existing = @mutex.synchronize { @schema }
          return existing
        end
        introspected = @connection.get_table_schema(@catalog, @db_schema, @table_name)
        @mutex.synchronize { @schema ||= introspected }
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |expr|
          AdbcSqlPushdown.can_push?(expr) ? FilterPushdown::Exact : FilterPushdown::Unsupported
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        full_schema = self.schema
        out_schema = if proj = projection
                       full_schema.project(proj)
                     else
                       full_schema
                     end

        sql, fully_pushed = AdbcSqlPushdown.build_select(
          @catalog,
          @db_schema,
          @table_name,
          out_schema.column_names,
          filters,
          fetch,
          @quote_char,
        )
        @mutex.synchronize { @last_pushed_sql = sql }

        AdbcScanExec.new(
          self,
          out_schema,
          sql,
          projection,
          filters,
          fully_pushed ? fetch : nil,
        )
      end

      def insert_batches(
        batches : Array(Columnar::RecordBatch),
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Int64
        return 0_i64 if batches.empty?
        retained = batches.map(&.retain)
        stream = ArrayRecordBatchStream.new(self.schema, retained)
        stmt = @connection.new_statement
        begin
          stmt.ingest(
            @table_name,
            stream,
            mode: IngestMode::Append,
            catalog: @catalog,
            db_schema: @db_schema,
          )
        ensure
          stmt.close
        end
      end
    end

    # Federated `Querious::SchemaProvider` exposing tables discovered within a single
    # remote ADBC schema.
    class AdbcSchemaProvider
      include Querious::SchemaProvider

      getter connection : Connection
      getter remote_catalog : String?
      getter remote_schema : String
      getter quote_char : Char

      @mutex = Mutex.new
      @tables = {} of String => AdbcTableProvider
      @discovered = false

      def initialize(
        @connection : Connection,
        @remote_schema : String,
        @remote_catalog : String? = nil,
        initial_tables : Array(String)? = nil,
        @quote_char : Char = '"',
      )
        if list = initial_tables
          list.each do |tname|
            @tables[tname] = AdbcTableProvider.new(
              @connection,
              tname,
              catalog: @remote_catalog,
              db_schema: @remote_schema,
              quote_char: @quote_char,
            )
          end
          @discovered = true
        end
      end

      def refresh : Nil
        stream = @connection.get_objects(
          depth: ObjectDepth::Tables,
          catalog: @remote_catalog,
          db_schema: @remote_schema,
        )
        cats = MetadataCodec.parse_objects_stream(stream)

        names = [] of String
        cats.each do |cat|
          next unless schemas = cat.db_schemas
          schemas.each do |sch|
            next unless sch.name == @remote_schema
            next unless tables = sch.tables
            tables.each { |t| names << t.name unless names.includes?(t.name) }
          end
        end

        @mutex.synchronize do
          updated = {} of String => AdbcTableProvider
          names.each do |tname|
            updated[tname] = @tables[tname]? || AdbcTableProvider.new(
              @connection,
              tname,
              catalog: @remote_catalog,
              db_schema: @remote_schema,
              quote_char: @quote_char,
            )
          end
          @tables = updated
          @discovered = true
        end
      end

      def table_names : Array(String)
        ensure_discovered
        @mutex.synchronize { @tables.keys.sort! }
      end

      def table?(name : String) : TableProvider?
        ensure_discovered
        @mutex.synchronize { @tables[name]?.as(TableProvider?) }
      end

      private def ensure_discovered : Nil
        return if @mutex.synchronize { @discovered }
        refresh
      end
    end

    # Federated `Querious::CatalogProvider` auto-discovering schemas and tables from
    # any ADBC 1.1.0 `Connection` via `Connection#get_objects`.
    #
    # Register on a `Querious::Session` via:
    # ```
    # session.register_catalog("warehouse", Querious::Adbc::AdbcCatalog.new(conn))
    # session.sql("SELECT * FROM warehouse.public.orders JOIN local_users ON ...")
    # ```
    class AdbcCatalog
      include Querious::CatalogProvider

      getter connection : Connection
      getter remote_catalog : String?
      getter quote_char : Char

      @mutex = Mutex.new
      @schemas = {} of String => AdbcSchemaProvider
      @discovered = false

      def initialize(
        @connection : Connection,
        @remote_catalog : String? = nil,
        @quote_char : Char = '"',
      )
      end

      def refresh : Nil
        stream = @connection.get_objects(
          depth: ObjectDepth::Tables,
          catalog: @remote_catalog,
        )
        cats = MetadataCodec.parse_objects_stream(stream)

        discovered_schemas = Hash(String, {String?, Array(String)}).new
        cats.each do |cat|
          next unless schemas = cat.db_schemas
          schemas.each do |sch|
            t_names = (sch.tables || [] of TableObject).map(&.name)
            cat_ref = @remote_catalog || (cat.name.empty? ? nil : cat.name)
            if existing = discovered_schemas[sch.name]?
              t_names.each { |n| existing[1] << n unless existing[1].includes?(n) }
            else
              discovered_schemas[sch.name] = {cat_ref, t_names}
            end
          end
        end

        @mutex.synchronize do
          updated = {} of String => AdbcSchemaProvider
          discovered_schemas.each do |sch_name, (cat_ref, t_names)|
            updated[sch_name] = AdbcSchemaProvider.new(
              @connection,
              sch_name,
              remote_catalog: cat_ref,
              initial_tables: t_names,
              quote_char: @quote_char,
            )
          end
          @schemas = updated
          @discovered = true
        end
      end

      def schema_names : Array(String)
        ensure_discovered
        @mutex.synchronize { @schemas.keys.sort! }
      end

      def schema?(name : String) : SchemaProvider?
        ensure_discovered
        @mutex.synchronize { @schemas[name]? }
      end

      private def ensure_discovered : Nil
        return if @mutex.synchronize { @discovered }
        refresh
      end
    end
  end
end
