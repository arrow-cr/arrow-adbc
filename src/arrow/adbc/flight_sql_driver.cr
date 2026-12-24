require "uri"
require "openssl"
require "sync"
require "arrow-flight-sql"
require "./status"
require "./driver"

module Arrow
  module ADBC
    # Pure-Crystal ADBC 1.1.0 driver backed by Apache Arrow Flight SQL over HTTP/2 gRPC
    # (`Arrow::FlightSql::Client`).
    #
    # Supported database options:
    # - `"uri"`: e.g. `"grpc://127.0.0.1:8815"`, `"grpc+tcp://..."`, `"grpc+tls://..."`, `"http://..."`, `"https://..."`
    # - `"token"`: Bearer authentication token
    # - `"authorization"` / `"adbc.flight.sql.authorization_header"`: raw `Authorization` header value
    # - `"adbc.flight.sql.rpc.call_header.<name>"`: custom gRPC call headers
    #
    # ```
    # driver = Arrow::ADBC::FlightSqlDriver.new
    # driver.open({"uri" => "grpc://127.0.0.1:8815", "token" => "secret"}) do |db|
    #   db.connect do |conn|
    #     schema, batches = conn.query("SELECT 1 AS n")
    #     batches.each(&.release)
    #   end
    # end
    # ```
    class FlightSqlDriver < Driver
      # Memory pool passed to opened databases and connections.
      getter pool : Arrow::MemoryPool

      # Creates a `FlightSqlDriver` using `pool`.
      def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
      end

      def new_database : FlightSqlDatabase
        FlightSqlDatabase.new(pool: @pool)
      end

      def open(options : Hash(String, String) = {} of String => String) : FlightSqlDatabase
        db = FlightSqlDatabase.new(pool: @pool)
        options.each { |k, v| db.set_option(k, v) }
        db.init!
        db
      end
    end

    # ADBC database handle storing Arrow Flight SQL connection configuration.
    class FlightSqlDatabase < Database
      # Memory pool used by connections opened from this database.
      getter pool : Arrow::MemoryPool
      # Configured string options on this database handle.
      getter options : Hash(String, String)

      @mutex = Sync::RWLock.new
      @host : String = "127.0.0.1"
      @port : Int32 = 8815
      @use_tls : Bool = false
      @auth_token : String? = nil
      @headers = {} of String => String
      @initialized = false
      @closed = false

      # Creates an uninitialized `FlightSqlDatabase` using `pool`.
      def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
        @options = {} of String => String
      end

      def set_option(key : String, value : String) : Nil
        @mutex.write do
          raise Error.new(StatusCode::INVALID_STATE, "Database is closed") if @closed
          @options[key] = value
        end
      end

      def get_option(key : String) : String?
        @mutex.read { @options[key]? }
      end

      def init! : Nil
        @mutex.write do
          raise Error.new(StatusCode::INVALID_STATE, "Database is closed") if @closed
          uri_str = @options[Options::URI]?
          unless uri_str && !uri_str.empty?
            raise Error.new(StatusCode::INVALID_ARGUMENT, "FlightSqlDriver requires the 'uri' option")
          end

          @host, @port, @use_tls = parse_uri(uri_str)
          @auth_token = nil
          @headers.clear

          if tok = @options[Options::TOKEN]?
            @auth_token = tok unless tok.empty?
          end
          if auth = @options[Options::FLIGHT_SQL_AUTH_HEADER]? || @options[Options::AUTHORIZATION]?
            unless auth.empty?
              if auth.starts_with?("Bearer ") || auth.starts_with?("bearer ")
                @auth_token = auth[7..]
              else
                @headers["authorization"] = auth
              end
            end
          end

          @options.each do |k, v|
            if k.starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF)
              hdr_name = k.lchop(Options::FLIGHT_SQL_CALL_HEADER_PREF).downcase
              @headers[hdr_name] = v unless hdr_name.empty?
            end
          end

          @initialized = true
        end
      end

      def connect(options : Hash(String, String) = {} of String => String) : FlightSqlConnection
        init! unless @mutex.read { @initialized }
        host, port, use_tls, auth_token, headers = @mutex.read do
          raise Error.new(StatusCode::INVALID_STATE, "Database is closed") if @closed
          {@host, @port, @use_tls, @auth_token, @headers.dup}
        end

        options.each do |k, v|
          case k
          when Options::TOKEN
            auth_token = v unless v.empty?
          when Options::FLIGHT_SQL_AUTH_HEADER, Options::AUTHORIZATION
            if v.starts_with?("Bearer ") || v.starts_with?("bearer ")
              auth_token = v[7..]
            else
              headers["authorization"] = v
            end
          else
            if k.starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF)
              hdr_name = k.lchop(Options::FLIGHT_SQL_CALL_HEADER_PREF).downcase
              headers[hdr_name] = v unless hdr_name.empty?
            end
          end
        end

        tls_ctx = use_tls ? OpenSSL::SSL::Context::Client.new : nil
        begin
          client = Arrow::FlightSql::Client.connect(
            host,
            port,
            pool: @pool,
            tls_context: tls_ctx,
            auth_token: auth_token,
            headers: headers,
          )
          conn = FlightSqlConnection.new(self, client)
          options.each { |k, v| conn.set_option(k, v) }
          conn
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      def close : Nil
        @mutex.write { @closed = true }
      end

      # Returns `true` if this database handle has been closed.
      def closed? : Bool
        @mutex.read { @closed }
      end

      private def parse_uri(raw : String) : {String, Int32, Bool}
        normalized = raw.includes?("://") ? raw : "grpc://#{raw}"
        uri = URI.parse(normalized)
        scheme = (uri.scheme || "grpc").downcase
        use_tls = case scheme
                  when "grpc+tls", "https"
                    true
                  when "grpc", "grpc+tcp", "http"
                    false
                  else
                    raise Error.new(StatusCode::INVALID_ARGUMENT, "Unsupported Flight SQL URI scheme: #{scheme.inspect}")
                  end

        host = uri.host
        unless host && !host.empty?
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Missing host in Flight SQL URI: #{raw.inspect}")
        end
        port = uri.port || (use_tls ? 443 : 8815)
        {host, port, use_tls}
      rescue ex : URI::Error
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Invalid Flight SQL URI #{raw.inspect}: #{ex.message}")
      end
    end

    # ADBC connection handle wrapping a live `Arrow::FlightSql::Client`.
    class FlightSqlConnection < Connection
      # Parent `FlightSqlDatabase` that opened this connection.
      getter database : FlightSqlDatabase
      # Underlying `Arrow::FlightSql::Client`.
      getter client : Arrow::FlightSql::Client

      @mutex = Sync::RWLock.new
      @options = {} of String => String
      @autocommit = true
      @closed = Atomic(Bool).new(false)

      # Creates a `FlightSqlConnection` backed by `database` and `client`.
      def initialize(@database : FlightSqlDatabase, @client : Arrow::FlightSql::Client)
      end

      # Returns the `Arrow::MemoryPool` associated with `#client`.
      def memory_pool : Arrow::MemoryPool
        @client.pool
      end

      # Returns `true` when autocommit mode is enabled on this connection.
      def autocommit? : Bool
        @mutex.read { @autocommit }
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        @mutex.write do
          if key == Options::CONNECTION_AUTOCOMMIT
            case value.strip.downcase
            when "true", "1", "yes" then @autocommit = true
            when "false", "0", "no" then @autocommit = false
            else
              raise Error.new(StatusCode::INVALID_ARGUMENT, "Invalid boolean option value #{value.inspect}")
            end
          end
          @options[key] = value
        end
      end

      # Returns the value of connection option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        ensure_open!
        @mutex.read { @options[key]? }
      end

      def new_statement : FlightSqlStatement
        ensure_open!
        FlightSqlStatement.new(self)
      end

      # Fetches server and driver capability metadata via Flight SQL `GetSqlInfo`.
      def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream
        ensure_open!
        begin
          sql_info = @client.get_sql_info
          info_map = {
            InfoCode::VENDOR_NAME          => sql_info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME]? || "FlightSQL",
            InfoCode::VENDOR_VERSION       => sql_info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_VERSION]? || "",
            InfoCode::VENDOR_ARROW_VERSION => sql_info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_ARROW_VERSION]? || "15.0.0",
            InfoCode::VENDOR_SQL           => sql_info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SQL]? || "true",
            InfoCode::VENDOR_SUBSTRAIT     => sql_info[Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT]? || "false",
            InfoCode::DRIVER_NAME          => "arrow-adbc-flight-sql",
            InfoCode::DRIVER_VERSION       => VERSION,
            InfoCode::DRIVER_ARROW_VERSION => "15.0.0",
            InfoCode::DRIVER_ADBC_VERSION  => ADBC_VERSION_1_1_0.to_s,
          }
          MetadataCodec.build_info_stream(info_map, info_codes, memory_pool)
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      # Fetches the catalog/schema/table/column hierarchy via Flight SQL metadata RPCs.
      def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Arrow::BatchStream
        ensure_open!
        begin
          raw_catalogs = @client.get_catalogs
          filtered_cats = raw_catalogs.select do |c|
            catalog.nil? || SqlUtils.sql_like_match?(c, catalog)
          end

          if depth.catalogs?
            objs = filtered_cats.map { |c| CatalogObject.new(c, nil) }
            return MetadataCodec.build_objects_stream(objs, memory_pool)
          end

          raw_schemas = @client.get_db_schemas(nil, db_schema)
          schemas_by_cat = Hash(String, Array(String)).new { |h, k| h[k] = [] of String }
          raw_schemas.each do |(c, s)|
            next unless filtered_cats.includes?(c)
            schemas_by_cat[c] << s unless schemas_by_cat[c].includes?(s)
          end

          if depth.db_schemas?
            objs = filtered_cats.map do |c|
              schs = schemas_by_cat[c].map { |s| SchemaObject.new(s, nil) }
              CatalogObject.new(c, schs)
            end
            return MetadataCodec.build_objects_stream(objs, memory_pool)
          end

          tables_with_schemas = fetch_tables_remote(
            catalog: nil,
            db_schema_pattern: db_schema,
            table_name_pattern: table_name,
            table_types: table_types || [] of String,
            include_schema: depth.all?,
          )

          tables_by_key = Hash({String, String}, Array(TableObject)).new { |h, k| h[k] = [] of TableObject }
          tables_with_schemas.each do |(c, s, t, ttype, sch)|
            next unless filtered_cats.includes?(c)
            cols : Array(ColumnObject)? = nil
            if depth.all?
              col_list = [] of ColumnObject
              if s_obj = sch
                s_obj.fields.each_with_index do |f, idx|
                  if pat = column_name
                    next unless SqlUtils.sql_like_match?(f.name, pat)
                  end
                  col_list << ColumnObject.new(
                    name: f.name,
                    ordinal_position: idx + 1,
                    xdbc_type_name: f.data_type.to_s,
                    remarks: nil,
                  )
                end
              end
              cols = col_list
            end
            tables_by_key[{c, s}] << TableObject.new(t, ttype, cols)
          end

          objs = filtered_cats.map do |c|
            schs = schemas_by_cat[c].map do |s|
              SchemaObject.new(s, tables_by_key[{c, s}])
            end
            CatalogObject.new(c, schs)
          end
          MetadataCodec.build_objects_stream(objs, memory_pool)
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      def get_table_types : Arrow::BatchStream
        ensure_open!
        begin
          types = @client.get_table_types
          MetadataCodec.build_table_types_stream(types, memory_pool)
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
        ensure_open!
        begin
          matches = fetch_tables_remote(
            catalog: (catalog && !catalog.empty?) ? catalog : nil,
            db_schema_pattern: (db_schema && !db_schema.empty?) ? db_schema : nil,
            table_name_pattern: table_name,
            table_types: [] of String,
            include_schema: true,
          )
          matches.each do |(c, s, t, _ttype, sch)|
            next unless t == table_name
            if catalog && !catalog.empty? && c != catalog
              next
            end
            if db_schema && !db_schema.empty? && s != db_schema
              next
            end
            return sch if sch
          end
          raise Error.new(
            StatusCode::NOT_FOUND,
            "Table #{SqlUtils.format_table_ref(catalog, db_schema, table_name).inspect} not found on Flight SQL server"
          )
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      def close : Nil
        return if @closed.swap(true)
        @client.close
      end

      # Returns `true` if this connection has been closed.
      def closed? : Bool
        @closed.get
      end

      private def ensure_open! : Nil
        raise Error.new(StatusCode::INVALID_STATE, "FlightSqlConnection is closed") if @closed.get
      end

      private def fetch_tables_remote(
        catalog : String?,
        db_schema_pattern : String?,
        table_name_pattern : String?,
        table_types : Array(String),
        include_schema : Bool,
      ) : Array({String, String, String, String, Arrow::Schema?})
        cmd = Arrow::FlightSql::CommandGetTables.new(
          catalog: catalog,
          db_schema_filter_pattern: db_schema_pattern,
          table_name_filter_pattern: table_name_pattern,
          table_types: table_types,
          include_schema: include_schema,
        )
        packed = Arrow::FlightSql::ProtobufAny.pack(
          Arrow::FlightSql::TYPE_URL_COMMAND_GET_TABLES,
          cmd.to_protobuf
        )
        desc = Arrow::Flight::FlightDescriptor.new(
          Arrow::Flight::DescriptorType::Cmd,
          packed,
          [] of String
        )
        info = @client.flight_client.get_flight_info(desc)
        known_schema = info.schema_bytes.empty? ? nil : Arrow::Flight::WireCodec.decode_schema(info.schema_bytes)

        results = [] of {String, String, String, String, Arrow::Schema?}
        info.endpoints.each do |ep|
          stream = @client.flight_client.do_get(ep.ticket, memory_pool, known_schema: known_schema)
          stream.each_batch do |batch|
            begin
              cat_col = batch["catalog_name"].as(Arrow::Utf8ViewArray)
              sch_col = batch["db_schema_name"].as(Arrow::Utf8ViewArray)
              tbl_col = batch["table_name"].as(Arrow::Utf8ViewArray)
              typ_col = batch["table_type"].as(Arrow::Utf8ViewArray)
              schema_col = include_schema && batch.schema.index_of?("table_schema") ? batch["table_schema"] : nil

              batch.row_count.times do |i|
                decoded_schema : Arrow::Schema? = nil
                if sc = schema_col
                  unless sc.null?(i)
                    raw_bytes = case sc
                                when Arrow::BinaryViewArray then sc.raw_bytes(i)
                                when Arrow::Utf8ViewArray   then sc.raw_bytes(i)
                                else                             nil
                                end
                    if rb = raw_bytes
                      decoded_schema = Arrow::Flight::WireCodec.decode_schema(rb) unless rb.empty?
                    end
                  end
                end
                results << {
                  cat_col[i] || "",
                  sch_col[i] || "",
                  tbl_col[i] || "",
                  typ_col[i] || "TABLE",
                  decoded_schema,
                }
              end
            ensure
              batch.release
            end
          end
        end
        results
      end
    end

    # ADBC statement handle executing queries, prepared statements, and `DoPut` ingest
    # over an Arrow Flight SQL connection.
    class FlightSqlStatement < Statement
      # Parent `FlightSqlConnection`.
      getter connection : FlightSqlConnection

      @mutex = Sync::Mutex.new
      @options = {} of String => String
      @sql_query : String? = nil
      @prepared : Arrow::FlightSql::Client::PreparedStatement? = nil
      @bound_batch : Arrow::RecordBatch? = nil
      @bound_stream : Arrow::BatchStream? = nil
      @closed = Atomic(Bool).new(false)

      # Creates a `FlightSqlStatement` bound to `connection`.
      def initialize(@connection : FlightSqlConnection)
      end

      # Returns the `Arrow::MemoryPool` from `#connection`.
      def memory_pool : Arrow::MemoryPool
        @connection.memory_pool
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        old_prep : Arrow::FlightSql::Client::PreparedStatement? = nil
        @mutex.synchronize do
          @sql_query = sql
          old_prep = @prepared
          @prepared = nil
        end
        old_prep.try { |p| p.close rescue nil }
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        if key == Options::INGEST_MODE
          IngestMode.parse(value)
        end
        @mutex.synchronize { @options[key] = value }
      end

      # Returns the value of statement option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        ensure_open!
        @mutex.synchronize { @options[key]? }
      end

      def prepare : Arrow::Schema?
        ensure_open!
        sql = @mutex.synchronize { @sql_query }
        raise Error.new(StatusCode::INVALID_STATE, "No SQL query set on statement") unless sql

        begin
          prep = @connection.client.prepare(sql)
          old_prep : Arrow::FlightSql::Client::PreparedStatement? = nil
          @mutex.synchronize do
            old_prep = @prepared
            @prepared = prep
          end
          old_prep.try { |p| p.close rescue nil }
          prep.dataset_schema
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      # Returns the bound-parameter `Arrow::Schema` for a prepared statement.
      def parameter_schema : Arrow::Schema
        ensure_open!
        prep = @mutex.synchronize { @prepared }
        if p = prep
          return p.parameter_schema || Arrow::Schema.new([] of Arrow::Field)
        end
        raise Error.new(StatusCode::INVALID_STATE, "Statement must be prepared before querying parameter_schema")
      end

      def bind(batch : Arrow::RecordBatch) : Nil
        ensure_open!
        retained = batch.retain
        old_batch : Arrow::RecordBatch? = nil
        old_stream : Arrow::BatchStream? = nil
        @mutex.synchronize do
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = retained
          @bound_stream = nil
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      def bind_stream(stream : Arrow::BatchStream) : Nil
        ensure_open!
        old_batch : Arrow::RecordBatch? = nil
        old_stream : Arrow::BatchStream? = nil
        @mutex.synchronize do
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = nil
          @bound_stream = stream
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      def execute_query : ExecuteResult
        ensure_open!
        target_table = @mutex.synchronize { @options[Options::INGEST_TARGET_TABLE]? }
        sql = @mutex.synchronize { @sql_query }

        if target_table && !target_table.empty? && sql.nil?
          rows = execute_ingest(target_table)
          return ExecuteResult.new(Arrow::SingleBatchStream.new(Arrow::Schema.new([] of Arrow::Field), nil), rows)
        end

        prep = @mutex.synchronize { @prepared }
        bound_batch = @mutex.synchronize { @bound_batch.try(&.retain) }

        begin
          if p = prep
            if bb = bound_batch
              p.set_parameters(bb, @connection.memory_pool)
            end
            schema, batches = p.execute
            return ExecuteResult.new(Arrow::ArrayBatchStream.new(schema, batches), -1_i64)
          end

          raise Error.new(StatusCode::INVALID_STATE, "No SQL query set on statement") unless sql

          effective_sql = if bb = bound_batch
                            SqlUtils.count_placeholders(sql) > 0 ? SqlUtils.substitute_parameters(sql, bb, 0) : sql
                          else
                            sql
                          end

          _info, stream = @connection.client.execute_stream(effective_sql)
          ExecuteResult.new(stream, -1_i64)
        rescue ex
          raise Error.from_exception(ex)
        ensure
          bound_batch.try(&.release)
        end
      end

      def execute_update : Int64
        ensure_open!
        target_table = @mutex.synchronize { @options[Options::INGEST_TARGET_TABLE]? }
        if target_table && !target_table.empty?
          return execute_ingest(target_table)
        end

        res = execute_query
        rows = 0_i64
        res.each_batch do |b|
          begin
            rows += b.row_count.to_i64
          ensure
            b.release
          end
        end
        rows
      end

      def close : Nil
        return if @closed.swap(true)
        old_prep : Arrow::FlightSql::Client::PreparedStatement? = nil
        old_batch : Arrow::RecordBatch? = nil
        old_stream : Arrow::BatchStream? = nil
        @mutex.synchronize do
          old_prep = @prepared
          old_batch = @bound_batch
          old_stream = @bound_stream
          @prepared = nil
          @bound_batch = nil
          @bound_stream = nil
        end
        old_prep.try { |p| p.close rescue nil }
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      private def ensure_open! : Nil
        raise Error.new(StatusCode::INVALID_STATE, "Statement is closed") if @closed.get || @connection.closed?
      end

      private def execute_ingest(target_table : String) : Int64
        bound_batch, bound_stream = @mutex.synchronize do
          b = @bound_batch
          st = @bound_stream
          @bound_batch = nil
          @bound_stream = nil
          {b, st}
        end

        batches = [] of Arrow::RecordBatch
        begin
          schema : Arrow::Schema
          if b = bound_batch
            schema = b.schema
            batches << b
          elsif st = bound_stream
            schema = st.schema
            batches = st.collect_batches
          else
            raise Error.new(StatusCode::INVALID_STATE, "No data bound for Flight SQL ingestion")
          end

          total_rows = batches.sum(&.row_count).to_i64
          stream = Arrow::ArrayBatchStream.new(schema, batches.dup)
          batches.clear # stream now owns batches
          desc = Arrow::Flight::FlightDescriptor.for_path([target_table])
          @connection.client.flight_client.do_put(desc, stream, @connection.memory_pool)
          total_rows
        rescue ex
          batches.each(&.release)
          raise Error.from_exception(ex)
        end
      end
    end
  end
end
