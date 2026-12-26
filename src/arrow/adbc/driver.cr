require "sync"
require "arrow-ffi"
require "./status"
require "./metadata"
require "./sql_dialect"
require "./sql_literals"
require "./stream_bridge"

module Arrow
  # Pure-Crystal Apache Arrow ADBC 1.1.0 driver interfaces, Flight SQL driver,
  # pluggable C ABI bridge, and dynamic C driver client.
  #
  # ```
  # require "arrow-adbc"
  #
  # driver = Arrow::ADBC::FlightSqlDriver.new
  # driver.open({"uri" => "grpc://127.0.0.1:8815"}) do |db|
  #   db.connect do |conn|
  #     schema, batches = conn.query("SELECT 1 AS n")
  #     batches.each(&.release)
  #   end
  # end
  # ```
  module ADBC
    # Alias for `Arrow::BatchStream` representing a pull-based stream of Arrow record batches.
    alias BatchReader = Arrow::BatchStream

    # Shared SQL helper utilities (LIKE matching, placeholder binding, identifier quoting).
    #
    # ```
    # Arrow::ADBC::SqlUtils.sql_like_match?("users_2026", "users_%") # => true
    # Arrow::ADBC::SqlUtils.quote_identifier("my table")             # => "\"my table\""
    # ```
    module SqlUtils
      extend self

      # Evaluates SQL `LIKE` pattern matching (`%`, `_`, and `\` escapes) against `value`.
      def sql_like_match?(value : String, pattern : String) : Bool
        v = value.chars
        p_chars = pattern.chars
        tokens = [] of Char | Symbol
        i = 0
        while i < p_chars.size
          ch = p_chars[i]
          if ch == '\\' && i + 1 < p_chars.size
            tokens << p_chars[i + 1]
            i += 2
          elsif ch == '%'
            tokens << :any_seq unless tokens.last? == :any_seq
            i += 1
          elsif ch == '_'
            tokens << :any_char
            i += 1
          else
            tokens << ch
            i += 1
          end
        end

        vi = 0
        ti = 0
        star_ti = -1
        star_vi = 0

        while vi < v.size
          if ti < tokens.size && (tokens[ti] == :any_char || tokens[ti] == v[vi])
            vi += 1
            ti += 1
          elsif ti < tokens.size && tokens[ti] == :any_seq
            star_ti = ti
            star_vi = vi
            ti += 1
          elsif star_ti != -1
            ti = star_ti + 1
            star_vi += 1
            vi = star_vi
          else
            return false
          end
        end

        while ti < tokens.size && tokens[ti] == :any_seq
          ti += 1
        end

        ti == tokens.size
      end

      # Counts the parameters of `sql`, which are written `?`, `?1`, `?2`, ... or `$1`, `$2`, ...,
      # ignoring what is in strings, quoted identifiers and comments. This is the highest number if
      # they have some.
      def count_placeholders(sql : String, dialect : SqlDialect = SqlDialect::Standard) : Int32
        SqlPlaceholders.find(sql, dialect).max_of?(&.number) || 0
      end

      # Replaces the parameters of `sql` with SQL literals of the values in `row` of `batch`.
      #
      # This is for servers that cannot bind parameters. The result is safe only for servers that
      # read SQL as `dialect` says.
      def substitute_parameters(
        sql : String,
        batch : Arrow::RecordBatch,
        row : Int32 = 0,
        dialect : SqlDialect = SqlDialect::Standard,
      ) : String
        if batch.row_count == 0 || row < 0 || row >= batch.row_count
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Parameter RecordBatch row #{row} out of bounds for #{batch.row_count} rows")
        end
        literals = Array(String).new(batch.column_count) do |col_idx|
          format_column_literal(batch[col_idx], row, dialect)
        end
        substitute_literals(sql, literals, dialect)
      end

      # Replaces the parameters of `sql` with preformatted SQL `literals`.
      def substitute_literals(sql : String, literals : Array(String), dialect : SqlDialect = SqlDialect::Standard) : String
        bytes = sql.to_slice
        position = 0
        String.build(sql.bytesize + 32) do |io|
          SqlPlaceholders.find(sql, dialect).each do |placeholder|
            literal = literals[placeholder.number - 1]? ||
                      raise Error.new(StatusCode::INVALID_ARGUMENT, "Missing bound parameter for placeholder #{placeholder.number}")
            io.write(bytes[position...placeholder.start])
            # `-?` would become a comment, and `?::bigint` negate the result of the cast
            negative = literal.starts_with?('-')
            io << ' ' if placeholder.start > 0 && SqlPlaceholders.name_part?(bytes[placeholder.start - 1])
            io << '(' if negative
            io << literal
            io << ')' if negative
            io << ' ' if bytes[placeholder.stop]?.try { |byte| SqlPlaceholders.name_part?(byte) }
            position = placeholder.stop
          end
          io.write(bytes[position..])
        end
      end

      # Formats element `row` of the Arrow column `col`, which may have any type, as a SQL literal.
      #
      # Numbers, strings, booleans, dates, times, timestamps, binary data, arrays and rows are
      # written as in `dialect`, intervals and maps like in PostgreSQL and DuckDB. Text that has no
      # literal which all servers of that dialect read alike is rejected.
      def format_column_literal(col : Arrow::ColumnArray, row : Int32, dialect : SqlDialect = SqlDialect::Standard) : String
        SqlLiterals.new(dialect).format(col, row)
      end

      # Quotes SQL identifier `ident` using `quote_char`, doubling embedded quote characters.
      def quote_identifier(ident : String, quote_char : Char = '"') : String
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Identifiers cannot contain NUL") if ident.includes?('\0')
        q = quote_char.to_s
        "#{q}#{ident.gsub(q, q + q)}#{q}"
      end

      # Formats an unquoted dot-separated table reference from optional `catalog`, `db_schema`, and `table_name`.
      def format_table_ref(catalog : String?, db_schema : String?, table_name : String) : String
        parts = [] of String
        if c = catalog
          parts << c unless c.empty?
        end
        if s = db_schema
          parts << s unless s.empty?
        end
        parts << table_name
        parts.join('.')
      end

      # Formats a quoted dot-separated table reference from optional `catalog`, `db_schema`, and `table_name`.
      def quote_table_ref(catalog : String?, db_schema : String?, table_name : String, quote_char : Char = '"') : String
        parts = [] of String
        if c = catalog
          parts << quote_identifier(c, quote_char) unless c.empty?
        end
        if s = db_schema
          parts << quote_identifier(s, quote_char) unless s.empty?
        end
        table_name.split('.').each do |seg|
          parts << quote_identifier(seg, quote_char)
        end
        parts.join('.')
      end
    end

    # Result of `Statement#execute_query`, pairing the result `Arrow::BatchStream`
    # with `rows_affected` (`-1` when unknown or not applicable).
    #
    # ```
    # res = stmt.execute_query
    # begin
    #   res.each_batch do |batch|
    #     puts batch.row_count
    #     batch.release
    #   end
    # ensure
    #   res.close
    # end
    # ```
    struct ExecuteResult
      # Pull-based Arrow result stream.
      getter stream : Arrow::BatchStream
      # Number of rows affected by the statement, or `-1` if unknown.
      getter rows_affected : Int64

      # Creates an `ExecuteResult` wrapping `stream` and `rows_affected`.
      def initialize(@stream : Arrow::BatchStream, @rows_affected : Int64 = -1_i64)
      end

      # Returns the result `Arrow::Schema` from `#stream`.
      def schema : Arrow::Schema
        @stream.schema
      end

      # Collects all remaining `Arrow::RecordBatch`es from `#stream`. Caller must `#release` each.
      def collect_batches : Array(Arrow::RecordBatch)
        @stream.collect_batches
      end

      # Yields each `Arrow::RecordBatch` from `#stream`. Caller must `#release` each yielded batch.
      def each_batch(&block : Arrow::RecordBatch ->) : Nil
        @stream.each_batch(&block)
      end

      # Closes the underlying `#stream`.
      def close : Nil
        @stream.close
      end
    end

    # Result of `Statement#execute_partitions`.
    struct PartitionedResult
      # Schema of the result.
      getter schema : Arrow::Schema
      # Opaque descriptors for `Connection#read_partition`.
      getter partitions : Array(Bytes)
      # Number of rows affected by the statement, or `-1` if unknown.
      getter rows_affected : Int64

      # Creates a `PartitionedResult`.
      def initialize(@schema : Arrow::Schema, @partitions : Array(Bytes), @rows_affected : Int64 = -1_i64)
      end
    end

    # Top-level ADBC driver entry point.
    #
    # ```
    # driver = Arrow::ADBC::FlightSqlDriver.new
    # driver.open({"uri" => "grpc://127.0.0.1:8815"}) do |db|
    #   db.connect do |conn|
    #     schema, batches = conn.query("SELECT 1")
    #     batches.each(&.release)
    #   end
    # end
    # ```
    abstract class Driver
      # Opens and initializes a `Database` with the supplied driver-specific `options`.
      abstract def open(options : Hash(String, String) = {} of String => String) : Database

      # Opens a `Database`, yields it to the block, and guarantees `#close` in `ensure`.
      def open(options : Hash(String, String) = {} of String => String, &)
        db = open(options)
        begin
          yield db
        ensure
          db.close
        end
      end

      # Allocates an uninitialized `Database` handle for C ABI `DatabaseNew`.
      # Override in drivers whose `open` requires deferred `set_option` + `init!`.
      def new_database : Database
        open
      end
    end

    # Shared ADBC database handle (owns driver-level configuration / connection pools).
    abstract class Database
      # Sets a string configuration option (`key => value`) on this database handle.
      abstract def set_option(key : String, value : String) : Nil

      # Opens a new `Connection` to this database with optional connection-level `options`.
      abstract def connect(options : Hash(String, String) = {} of String => String) : Connection

      # Closes this database handle and releases associated driver resources.
      abstract def close : Nil

      # Returns the value of option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        nil
      end

      # Finalizes database initialization after deferred `#set_option` calls.
      def init! : Nil
      end

      # Opens a `Connection`, yields it to the block, and guarantees `#close` in `ensure`.
      def connect(options : Hash(String, String) = {} of String => String, &)
        conn = connect(options)
        begin
          yield conn
        ensure
          conn.close
        end
      end
    end

    # ADBC connection handle providing statements, metadata discovery, and transactions.
    abstract class Connection
      # Sets a string configuration option (`key => value`) on this connection.
      abstract def set_option(key : String, value : String) : Nil

      # Creates a new `Statement` bound to this connection.
      abstract def new_statement : Statement

      # Returns driver and vendor capability metadata as an `Arrow::BatchStream`.
      abstract def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream

      # Returns the catalog/schema/table/column hierarchy as an `Arrow::BatchStream`
      # up to `depth`, optionally filtered by SQL `LIKE` patterns and `table_types`.
      def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Arrow::BatchStream
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "get_objects not supported by #{self.class}")
      end

      # Returns statistics about the tables whose names match the given SQL `LIKE` patterns, with
      # the schema `MetadataSchemas::GET_STATISTICS` (see `MetadataCodec.parse_statistics_stream`).
      # `approximate` allows for estimates, which may be a lot cheaper.
      def get_statistics(
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        approximate : Bool = false,
      ) : Arrow::BatchStream
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "get_statistics not supported by #{self.class}")
      end

      # Returns the names of statistics that only this driver has, with the schema
      # `MetadataSchemas::GET_STATISTIC_NAMES`. Those of the standard ones are in `StatisticKey`.
      def get_statistic_names : Arrow::BatchStream
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "get_statistic_names not supported by #{self.class}")
      end

      # Returns supported table types (e.g. `"TABLE"`, `"VIEW"`) as an `Arrow::BatchStream`.
      abstract def get_table_types : Arrow::BatchStream

      # Returns the `Arrow::Schema` for the specified table.
      abstract def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema

      # Closes this connection and releases underlying resources.
      abstract def close : Nil

      # Returns the `Arrow::MemoryPool` used for allocations on this connection.
      def memory_pool : Arrow::MemoryPool
        Arrow::MemoryPool.default
      end

      # Returns the value of connection option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        nil
      end

      # Returns `true` when autocommit mode is enabled.
      def autocommit? : Bool
        true
      end

      # Enables or disables autocommit mode via `Options::CONNECTION_AUTOCOMMIT`.
      def autocommit=(enabled : Bool) : Nil
        set_option(Options::CONNECTION_AUTOCOMMIT, enabled ? Options::OPTION_VALUE_ENABLED : Options::OPTION_VALUE_DISABLED)
      end

      # Commits the current transaction when autocommit is disabled.
      def commit : Nil
        if autocommit?
          raise Error.new(StatusCode::INVALID_STATE, "Cannot commit when autocommit is enabled")
        end
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Transactions are not implemented by #{self.class}")
      end

      # Rolls back the current transaction when autocommit is disabled.
      def rollback : Nil
        if autocommit?
          raise Error.new(StatusCode::INVALID_STATE, "Cannot rollback when autocommit is enabled")
        end
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Transactions are not implemented by #{self.class}")
      end

      # Cancels the metadata requests other fibers are waiting for. They fail with
      # `StatusCode::CANCELLED`.
      def cancel : Nil
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "cancel not supported by #{self.class}")
      end

      # Streams the result of one of `PartitionedResult#partitions`, which may come from another
      # connection or process.
      def read_partition(partition : Bytes) : Arrow::BatchStream
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Partitioned results are not supported by #{self.class}")
      end

      # Opens a `Statement`, yields it to the block, and guarantees `#close` in `ensure`.
      def new_statement(&)
        stmt = new_statement
        begin
          yield stmt
        ensure
          stmt.close
        end
      end

      # Convenience helper executing a one-shot SQL query and returning `{Schema, Array(RecordBatch)}`.
      # Caller owns the returned batches and must `#release` each.
      def query(sql : String) : {Arrow::Schema, Array(Arrow::RecordBatch)}
        stmt = new_statement
        begin
          stmt.sql_query = sql
          res = stmt.execute_query
          schema = res.schema
          batches = res.collect_batches
          {schema, batches}
        ensure
          stmt.close
        end
      end
    end

    # ADBC statement handle for SQL queries, prepared execution, parameter binding, and bulk ingestion.
    abstract class Statement
      # Sets a statement-level option such as `Options::INGEST_TARGET_TABLE` or `Options::INGEST_MODE`.
      abstract def set_option(key : String, value : String) : Nil

      # Sets the SQL query text to be prepared or executed by this statement.
      abstract def sql_query=(sql : String) : Nil

      # Prepares the current SQL query on the backend, optionally returning the result `Arrow::Schema`.
      abstract def prepare : Arrow::Schema?

      # Binds a single `Arrow::RecordBatch` as query parameters or bulk-ingestion input.
      abstract def bind(batch : Arrow::RecordBatch) : Nil

      # Binds an `Arrow::BatchStream` as query parameters or bulk-ingestion input.
      abstract def bind_stream(stream : Arrow::BatchStream) : Nil

      # Executes the statement and returns an `ExecuteResult` carrying the result stream and row count.
      abstract def execute_query : ExecuteResult

      # Executes a DDL/DML or bulk-ingestion statement and returns the number of affected rows (`-1` if unknown).
      abstract def execute_update : Int64

      # Closes this statement and releases any server-side prepared handles or bound buffers.
      abstract def close : Nil

      # Returns the value of statement option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        nil
      end

      # Returns the `Arrow::MemoryPool` used for allocations on this statement.
      def memory_pool : Arrow::MemoryPool
        Arrow::MemoryPool.default
      end

      # Returns the parameter `Arrow::Schema` for a prepared statement.
      def parameter_schema : Arrow::Schema
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "parameter_schema not supported by #{self.class}")
      end

      # Alias for `#sql_query=` matching the C ADBC naming convention.
      def set_sql_query(sql : String) : Nil
        self.sql_query = sql
      end

      # Returns the result `Arrow::Schema` of the statement without fetching rows.
      def execute_schema : Arrow::Schema
        prepare || raise Error.new(StatusCode::NOT_IMPLEMENTED, "execute_schema not supported by #{self.class}")
      end

      # Sets a serialized Substrait plan to be executed instead of a SQL query.
      def substrait_plan=(plan : Bytes) : Nil
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Substrait plans are not supported by #{self.class}")
      end

      # Executes the query without fetching its result, whose parts can be read independently with
      # `Connection#read_partition`.
      def execute_partitions : PartitionedResult
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Partitioned results are not supported by #{self.class}")
      end

      # Cancels the execution another fiber waits for, or whose result it is reading. It fails
      # with `StatusCode::CANCELLED`.
      def cancel : Nil
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "cancel not supported by #{self.class}")
      end

      # Executes the query and exports the result as an Arrow C Stream Interface
      # `{ArrowArrayStream, rows_affected}` tuple.
      def execute_arrow_stream : {Arrow::ArrowCABI::ArrowArrayStream, Int64}
        res = execute_query
        {StreamBridge.export_batch_stream(res.stream, memory_pool), res.rows_affected}
      end

      # Convenience helper configuring bulk-ingest options, binding data, and executing `execute_update`.
      def ingest(
        target_table : String,
        data : Arrow::RecordBatch | Arrow::BatchStream,
        mode : IngestMode = IngestMode::Create,
        catalog : String? = nil,
        db_schema : String? = nil,
        temporary : Bool = false,
      ) : Int64
        set_option(Options::INGEST_TARGET_TABLE, target_table)
        set_option(Options::INGEST_MODE, mode.option_value)
        set_option(Options::INGEST_TARGET_CATALOG, catalog) if catalog
        set_option(Options::INGEST_TARGET_DB_SCHEMA, db_schema) if db_schema
        set_option(Options::INGEST_TEMPORARY, Options::OPTION_VALUE_ENABLED) if temporary
        case data
        when Arrow::RecordBatch
          bind(data)
        when Arrow::BatchStream
          bind_stream(data)
        end
        execute_update
      end
    end
  end
end
