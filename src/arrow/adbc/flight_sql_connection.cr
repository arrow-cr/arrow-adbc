require "sync"
require "arrow-flight-sql"
require "./driver"
require "./operations"
require "./xdbc_types"

module Arrow
  module ADBC
    # ADBC connection handle wrapping a live `Arrow::FlightSql::Client`.
    #
    # Disabling autocommit begins a transaction of the server, to which all statements belong
    # until `#commit` or `#rollback`; the next statement then begins another one.
    class FlightSqlConnection < Connection
      # gRPC status code of requests a server does not support.
      GRPC_UNIMPLEMENTED = 12

      # :nodoc:
      TIMEOUT_OPTIONS = {
        Options::FLIGHT_SQL_TIMEOUT_QUERY, Options::FLIGHT_SQL_TIMEOUT_UPDATE, Options::FLIGHT_SQL_TIMEOUT_FETCH,
      }

      # Parent `FlightSqlDatabase` that opened this connection.
      getter database : FlightSqlDatabase
      # Underlying `Arrow::FlightSql::Client`.
      getter client : Arrow::FlightSql::Client

      @mutex = Sync::RWLock.new
      @options = {} of String => String
      @timeouts : Hash(String, Time::Span?)
      @closed = Atomic(Bool).new(false)
      @operations = Operations.new

      # Held while a transaction begins or ends
      @transaction_mutex = Sync::Mutex.new
      @autocommit = Atomic(Bool).new(true)
      @transaction_id : Bytes?

      @sql_dialect : SqlDialect?

      # Creates a `FlightSqlConnection` backed by `database` and `client`.
      def initialize(
        @database : FlightSqlDatabase,
        @client : Arrow::FlightSql::Client,
        timeouts : Hash(String, Time::Span?) = {} of String => Time::Span?,
      )
        @timeouts = timeouts.dup
      end

      # Returns the `Arrow::MemoryPool` associated with `#client`.
      def memory_pool : Arrow::MemoryPool
        @client.pool
      end

      # Returns `true` when autocommit mode is enabled on this connection.
      def autocommit? : Bool
        @autocommit.get
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        case key
        when Options::CONNECTION_AUTOCOMMIT
          switch_autocommit(Options.boolean(key, value))
        when Options::CONNECTION_READ_ONLY
          if Options.boolean(key, value)
            raise Error.new(StatusCode::NOT_IMPLEMENTED, "Flight SQL has no read-only connections")
          end
        when Options::FLIGHT_SQL_DIALECT
          dialect = SqlDialect.parse?(value) || raise Error.new(StatusCode::INVALID_ARGUMENT, "Unknown SQL dialect #{value.inspect}")
          @mutex.write { @sql_dialect = dialect }
        when .in?(TIMEOUT_OPTIONS)
          timeout = Options.seconds(key, value)
          @mutex.write { @timeouts[key] = timeout }
        when .starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF)
          name = key.lchop(Options::FLIGHT_SQL_CALL_HEADER_PREF)
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Option #{key} names no header") if name.empty?
          @client.flight_client.set_header(name, value)
        when .starts_with?("adbc.")
          raise Error.new(StatusCode::NOT_IMPLEMENTED, "Connection option #{key.inspect} is not supported by the Flight SQL driver")
        end
        @mutex.write { @options[key] = value }
      end

      # Leaves the options out, which contain credentials.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << @client.flight_client.inspect << '>'
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      # Returns the value of connection option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        ensure_open!
        if key == Options::CONNECTION_AUTOCOMMIT
          return autocommit? ? Options::OPTION_VALUE_ENABLED : Options::OPTION_VALUE_DISABLED
        end
        @mutex.read { @options[key]? }
      end

      # Limit for the kind of requests the timeout option `key` is about.
      protected def timeout(key : String) : Time::Span?
        @mutex.read { @timeouts[key]? }
      end

      private def query_timeout : Time::Span?
        timeout(Options::FLIGHT_SQL_TIMEOUT_QUERY)
      end

      def new_statement : FlightSqlStatement
        ensure_open!
        FlightSqlStatement.new(self)
      end

      # Cancels the metadata requests other fibers are waiting for.
      def cancel : Nil
        ensure_open!
        @operations.cancel
      end

      # Makes the changes since the last `#commit` or `#rollback` permanent.
      def commit : Nil
        ensure_open!
        end_transaction { |id| @client.commit(id) }
      end

      # Undoes the changes since the last `#commit` or `#rollback`. The next statement begins a new
      # transaction even if this fails, as a server that lost the transaction can never end it.
      def rollback : Nil
        ensure_open!
        end_transaction do |id|
          @transaction_id = nil
          @client.rollback(id)
        end
      end

      # Transaction for the next statement, which is `nil` with autocommit.
      protected def transaction_id : Bytes?
        return nil if autocommit?
        @transaction_mutex.synchronize do
          next nil if autocommit?
          @transaction_id ||= @client.begin_transaction
        end
      end

      private def switch_autocommit(enabled : Bool) : Nil
        @transaction_mutex.synchronize do
          next if enabled == autocommit?
          @operations.run(query_timeout) do
            if enabled
              @transaction_id.try { |id| @client.commit(id) }
              @transaction_id = nil
            else
              # Also finds out whether the server supports transactions
              @transaction_id = @client.begin_transaction
            end
          end
          @autocommit.set(enabled)
        end
      end

      private def end_transaction(& : Bytes ->) : Nil
        @transaction_mutex.synchronize do
          raise Error.new(StatusCode::INVALID_STATE, "No transaction to end while autocommit is enabled") if autocommit?
          # Otherwise there was no statement since the last transaction
          if id = @transaction_id
            @operations.run(query_timeout) { yield id }
            @transaction_id = nil
          end
        end
      end

      # Describes the server, as far as it answers Flight SQL's `GetSqlInfo`, and this driver.
      def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream
        ensure_open!
        sql_info = @operations.run(query_timeout) { server_info(VENDOR_INFO.values) }
        info = {} of UInt32 => Arrow::FlightSql::InfoValue
        VENDOR_INFO.each { |code, sql_code| sql_info[sql_code]?.tap { |value| info[code] = value unless value.nil? } }
        info[InfoCode::DRIVER_NAME] = "arrow-adbc-flight-sql"
        info[InfoCode::DRIVER_VERSION] = VERSION
        info[InfoCode::DRIVER_ARROW_VERSION] = VERSION
        info[InfoCode::DRIVER_ADBC_VERSION] = ADBC_VERSION_1_1_0.to_i64
        MetadataCodec.build_info_stream(info, info_codes, memory_pool)
      end

      # What the codes of ADBC are called in Flight SQL.
      private VENDOR_INFO = {
        InfoCode::VENDOR_NAME          => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME,
        InfoCode::VENDOR_VERSION       => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_VERSION,
        InfoCode::VENDOR_ARROW_VERSION => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_ARROW_VERSION,
        InfoCode::VENDOR_SQL           => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SQL,
        InfoCode::VENDOR_SUBSTRAIT     => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT,
        InfoCode::VENDOR_SUBSTRAIT_MIN => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT_MIN_VERSION,
        InfoCode::VENDOR_SUBSTRAIT_MAX => Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT_MAX_VERSION,
      }

      private def server_info(codes : Array(UInt32)) : Hash(UInt32, Arrow::FlightSql::InfoValue)
        @client.get_sql_info_values(codes)
      rescue ex : Arrow::Flight::RpcError
        raise ex unless ex.code == GRPC_UNIMPLEMENTED
        {} of UInt32 => Arrow::FlightSql::InfoValue
      end

      # SQL the server understands, as far as its name tells.
      protected def sql_dialect : SqlDialect
        if known = @mutex.read { @sql_dialect }
          return known
        end
        code = Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME
        name = begin
          server_info([code])[code]?.as?(String)
        rescue ex : Arrow::Flight::RpcError
          raise ex if ex.code.in?(UNAVAILABLE_CODES)
        end
        dialect = name ? SqlDialect.of_server(name) : SqlDialect::Unknown
        @mutex.write { @sql_dialect ||= dialect }
      end

      # Runs the block, which prepares a query and binds parameters. Returns `nil` if the server
      # does not support this.
      protected def with_binding(& : -> T) : T? forall T
        yield
      rescue ex : Arrow::Flight::RpcError
        raise ex unless ex.code == GRPC_UNIMPLEMENTED
      end

      # Counts the rows of tables; Flight SQL has no requests for other statistics.
      #
      # If `approximate`, the number that the server expects a query for the entire table to
      # return is used, which it need not know. Otherwise a `SELECT COUNT(*)` is run for every
      # table, as part of the current transaction. Tables that cannot be queried are left out.
      def get_statistics(
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        approximate : Bool = false,
      ) : Arrow::BatchStream
        ensure_open!
        statistics = @operations.run(query_timeout) do
          transaction = transaction_id
          tables = [] of RemoteTable
          each_table(nil, db_schema, table_name, [] of String, false) do |table|
            tables << table if catalog.nil? || SqlUtils.sql_like_match?(table.catalog, catalog)
          end
          quote = tables.empty? ? "" : identifier_quote
          tables.compact_map do |table|
            next unless count = row_count(table, quote, approximate, transaction)
            value = approximate ? count.to_f64 : count
            Statistic.new(table.catalog.presence, table.db_schema.presence, table.name, StatisticKey::ROW_COUNT, value, approximate: approximate)
          end
        end
        MetadataCodec.build_statistics_stream(statistics, memory_pool)
      end

      # Returns no names, as this driver has none but the standard statistics.
      def get_statistic_names : Arrow::BatchStream
        ensure_open!
        MetadataCodec.build_statistic_names_stream({} of Int16 => String, memory_pool)
      end

      # What the server encloses identifiers in, which is nothing if it names a space, as in JDBC.
      private def identifier_quote : String
        code = Arrow::FlightSql::SqlInfo::SQL_IDENTIFIER_QUOTE_CHAR
        server_info([code])[code]?.as?(String).try(&.strip) || "\""
      end

      # The names of `table` for use in a query, or `nil` if there is no safe way to write them.
      private def quoted_name(table : RemoteTable, quote : String) : String?
        parts = [table.catalog, table.db_schema, table.name].reject(&.empty?)
        # A backslash may be an escape character, also between backticks
        return nil if parts.any? { |part| part.includes?('\0') || (part.includes?('\\') && quote != "\"") }
        case quote
        when "\"", "`"
          parts.join('.') { |part| SqlUtils.quote_identifier(part, quote[0]) }
        when "[", "[]"
          parts.join('.') { |part| "[#{part.gsub(']', "]]")}]" }
        else
          parts.join('.') if parts.all?(&.matches?(/\A[A-Za-z_][A-Za-z0-9_]*\z/))
        end
      end

      private def row_count(table : RemoteTable, quote : String, approximate : Bool, transaction : Bytes?) : Int64?
        return nil unless name = quoted_name(table, quote)
        if approximate
          count = @client.plan("SELECT * FROM #{name}", transaction).total_records
          return count >= 0 ? count : nil
        end
        count = nil
        each_row(@client.execute_stream("SELECT COUNT(*) FROM #{name}", transaction)[1]) do |batch, row|
          count ||= Arrow::FlightSql::InfoValues.value?(batch[0], row).as?(Int64 | Int32).try(&.to_i64)
        end
        count
      rescue ex : Arrow::Flight::RpcError
        raise ex if ex.code.in?(UNAVAILABLE_CODES)
        nil
      end

      # Codes of failures that aren't about a query: cancelled, deadline exceeded, unavailable and
      # unauthenticated.
      private UNAVAILABLE_CODES = {1, 4, 14, 16}

      # Fetches the catalog/schema/table/column hierarchy via Flight SQL metadata RPCs.
      #
      # Constraints take further requests for every table, and are included only if a `table_name`
      # is given.
      def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Arrow::BatchStream
        ensure_open!
        objects = @operations.run(query_timeout) do
          # Not every server lists all catalogs
          hierarchy = {} of String => Hash(String, Array(TableObject)?)
          @client.get_catalogs.each { |name| hierarchy[name] = {} of String => Array(TableObject)? }
          unless depth.catalogs?
            @client.get_db_schemas(nil, db_schema).each do |(catalog_name, name)|
              schemas = hierarchy[catalog_name] ||= {} of String => Array(TableObject)?
              schemas[name] = depth.db_schemas? ? nil : [] of TableObject
            end
          end
          unless depth.catalogs? || depth.db_schemas?
            add_tables(hierarchy, db_schema, table_name, table_types, column_name, depth.all?)
          end
          hierarchy.select! { |name, _| SqlUtils.sql_like_match?(name, catalog) } if catalog
          hierarchy.map do |name, schemas|
            CatalogObject.new(name, depth.catalogs? ? nil : schemas.map { |schema, tables| SchemaObject.new(schema, tables) })
          end
        end
        MetadataCodec.build_objects_stream(objects, memory_pool)
      end

      private def add_tables(
        hierarchy : Hash(String, Hash(String, Array(TableObject)?)),
        db_schema : String?,
        table_name : String?,
        table_types : Array(String)?,
        column_name : String?,
        include_columns : Bool,
      ) : Nil
        each_table(nil, db_schema, table_name, table_types || [] of String, include_columns) do |table|
          columns = constraints = nil
          if include_columns
            columns = [] of ColumnObject
            table.schema.try &.fields.each_with_index do |field, index|
              next if column_name && !SqlUtils.sql_like_match?(field.name, column_name)
              columns << XdbcTypes.describe(field, index + 1)
            end
            constraints = table_constraints(table) if table_name
          end
          schemas = hierarchy[table.catalog] ||= {} of String => Array(TableObject)?
          tables = schemas[table.db_schema] ||= [] of TableObject
          tables << TableObject.new(table.name, table.type, columns, constraints)
        end
      end

      # Primary and foreign keys of `table`, or `nil` if the server does not tell them.
      private def table_constraints(table : RemoteTable) : Array(ConstraintObject)?
        constraints = [] of ConstraintObject
        catalog, db_schema = table.catalog.presence, table.db_schema.presence

        columns = {} of String? => Array({Int32, String})
        each_row(@client.get_primary_keys(table.name, catalog, db_schema)) do |batch, row|
          columns.put_if_absent(text(batch, "key_name", row)) { [] of {Int32, String} } <<
            {integer(batch, "key_sequence", row), text(batch, "column_name", row) || ""}
        end
        columns.each do |name, parts|
          constraints << ConstraintObject.new(name, "PRIMARY KEY", parts.sort_by!(&.[0]).map(&.[1]))
        end

        references = {} of {String?, String?} => Array({Int32, String, ConstraintUsage})
        each_row(@client.get_imported_keys(table.name, catalog, db_schema)) do |batch, row|
          usage = ConstraintUsage.new(
            text(batch, "pk_catalog_name", row), text(batch, "pk_db_schema_name", row),
            text(batch, "pk_table_name", row) || "", text(batch, "pk_column_name", row) || "",
          )
          name = text(batch, "fk_key_name", row)
          # Unnamed keys can only be told apart by the table they refer to
          references.put_if_absent({name, name ? nil : usage.table}) { [] of {Int32, String, ConstraintUsage} } <<
            {integer(batch, "key_sequence", row), text(batch, "fk_column_name", row) || "", usage}
        end
        references.each do |(name, _), parts|
          parts.sort_by!(&.[0])
          constraints << ConstraintObject.new(name, "FOREIGN KEY", parts.map(&.[1]), parts.map(&.[2]))
        end
        constraints
      rescue ex : Arrow::Flight::RpcError
        raise ex unless ex.code == GRPC_UNIMPLEMENTED
        nil
      end

      def get_table_types : Arrow::BatchStream
        ensure_open!
        types = @operations.run(query_timeout) { @client.get_table_types }
        MetadataCodec.build_table_types_stream(types, memory_pool)
      end

      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
        ensure_open!
        catalog = catalog.presence
        db_schema = db_schema.presence
        found : Arrow::Schema? = nil
        @operations.run(query_timeout) do
          # Flight SQL has no way to escape wildcards, so other tables may match as well
          each_table(catalog, db_schema, table_name, [] of String, true) do |table|
            next unless table.name == table_name
            next if catalog && table.catalog != catalog
            next if db_schema && table.db_schema != db_schema
            found ||= table.schema
          end
        end
        found || raise Error.new(
          StatusCode::NOT_FOUND,
          "Table #{SqlUtils.format_table_ref(catalog, db_schema, table_name).inspect} not found on Flight SQL server",
          sqlstate: "42P01",
        )
      end

      # Streams a partition made by `FlightSqlStatement#execute_partitions`, from the location it
      # names.
      def read_partition(partition : Bytes) : Arrow::BatchStream
        ensure_open!
        @operations.stream(timeout(Options::FLIGHT_SQL_TIMEOUT_FETCH)) do |scope|
          info = Arrow::Flight::FlightInfo.from_proto(partition)
          scope.run(timeout(Options::FLIGHT_SQL_TIMEOUT_FETCH)) { @client.stream(info) }
        end
      end

      # Closes the connection. A transaction in progress is rolled back.
      def close : Nil
        return if @closed.swap(true)
        begin
          @transaction_mutex.synchronize do
            if id = @transaction_id
              @transaction_id = nil
              Arrow::Flight::CallScope.new.run(CLOSE_TIMEOUT) { @client.rollback(id) }
            end
          end
        rescue Arrow::Error | IO::Error | OpenSSL::Error
          # The server rolls back by itself once it finds the connection gone
        ensure
          @client.close
        end
      end

      # Limit for requests while closing.
      private CLOSE_TIMEOUT = 5.seconds

      # Returns `true` if this connection has been closed.
      def closed? : Bool
        @closed.get
      end

      private def ensure_open! : Nil
        raise Error.new(StatusCode::INVALID_STATE, "FlightSqlConnection is closed") if @closed.get
      end

      private record RemoteTable,
        catalog : String, db_schema : String, name : String, type : String, schema : Arrow::Schema?

      private def each_table(
        catalog : String?,
        db_schema_pattern : String?,
        table_pattern : String?,
        table_types : Array(String),
        include_schema : Bool,
        & : RemoteTable ->
      ) : Nil
        stream = @client.get_tables_stream(catalog, db_schema_pattern, table_pattern, table_types, include_schema)
        each_row(stream) do |batch, row|
          schema = nil
          if include_schema && (index = batch.schema.index_of?("table_schema"))
            column = batch[index]
            if column.is_a?(Arrow::BinaryViewArray | Arrow::Utf8ViewArray) && !column.null?(row)
              bytes = column.raw_bytes(row)
              schema = Arrow::Flight::WireCodec.decode_schema(bytes) unless bytes.empty?
            end
          end
          yield RemoteTable.new(
            text(batch, "catalog_name", row) || "",
            text(batch, "db_schema_name", row) || "",
            text(batch, "table_name", row) || "",
            text(batch, "table_type", row) || "TABLE",
            schema,
          )
        end
      end

      private def each_row(stream : Arrow::BatchStream, & : Arrow::RecordBatch, Int32 ->) : Nil
        while batch = stream.next_batch
          begin
            batch.row_count.times { |row| yield batch, row }
          ensure
            batch.release
          end
        end
      ensure
        stream.close
      end

      private def text(batch : Arrow::RecordBatch, name : String, row : Int32) : String?
        return nil unless index = batch.schema.index_of?(name)
        column = batch[index].as?(Arrow::Utf8ViewArray) || raise Arrow::TypeError.new("Column #{name} of server metadata is not a string")
        column[row]
      end

      private def integer(batch : Arrow::RecordBatch, name : String, row : Int32) : Int32
        return 0 unless index = batch.schema.index_of?(name)
        column = batch[index].as?(Arrow::Int32Array) || raise Arrow::TypeError.new("Column #{name} of server metadata is not an int32")
        column[row] || 0
      end
    end
  end
end
