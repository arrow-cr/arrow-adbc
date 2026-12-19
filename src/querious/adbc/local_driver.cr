require "querious-columnar"
require "querious-engine"
require "./status"
require "./driver"

module Querious
  module Adbc
    # Zero-copy bridge converting any `Querious::RecordBatchStream` into an Arrow
    # C Stream Interface `ArrowArrayStream` while guaranteeing deterministic `stream.close`
    # even if the C consumer releases the stream before `EndOfStream`.
    module StreamBridge
      extend self

      private class StreamCloserState
        getter stream : Querious::RecordBatchStream
        property orig_release : Proc(Columnar::ArrowCABI::ArrowArrayStream*, Nil)
        @closed = Atomic(Bool).new(false)

        def initialize(@stream : Querious::RecordBatchStream)
          @orig_release = Proc(Columnar::ArrowCABI::ArrowArrayStream*, Nil).new(Pointer(Void).null, Pointer(Void).null)
        end

        @[AlwaysInline]
        def closed? : Bool
          @closed.get
        end

        def close_stream_once : Nil
          unless @closed.swap(true)
            @stream.close
          end
        end
      end

      @@mutex = Mutex.new
      @@closers = {} of UInt64 => StreamCloserState

      def export_record_batch_stream(
        stream : Querious::RecordBatchStream,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : Columnar::ArrowCABI::ArrowArrayStream
        # Fast path for in-memory batch streams: export remaining batches directly via
        # CDataInterface.export_stream without closure allocation, mutex locking, or
        # control-frame wrapping.
        if stream.is_a?(ArrayRecordBatchStream)
          return stream.export_to_c_stream(pool)
        end

        schema = stream.schema
        state = StreamCloserState.new(stream)

        producer = -> : Columnar::RecordBatch? do
          return nil if state.closed?
          loop do
            msg = state.stream.next_message
            case msg
            when Columnar::RecordBatch
              return msg
            when Querious::EndOfStream
              state.close_stream_once
              return nil
            when Querious::StreamError
              state.close_stream_once
              raise msg.exception
            else
              # Skip Watermark / CheckpointBarrier control frames.
            end
          end
        end

        c_stream = Columnar::CDataInterface.export_stream(schema, producer, pool)
        pin_id = c_stream.private_data.address
        state.orig_release = c_stream.release
        @@mutex.synchronize do
          @@closers[pin_id] = state
        end
        c_stream.release = ->(st : Columnar::ArrowCABI::ArrowArrayStream*) {
          StreamBridge.release_wrapped_stream(st)
        }
        c_stream
      end

      protected def release_wrapped_stream(st : Columnar::ArrowCABI::ArrowArrayStream*) : Void
        return if st.null? || st.value.private_data.null?
        pin_id = st.value.private_data.address
        state = @@mutex.synchronize { @@closers.delete(pin_id) }
        if s = state
          begin
            s.close_stream_once
          rescue
            # Ensure C release always runs even if close raises.
          end
          orig_release = s.orig_release
          orig_release.call(st) unless orig_release.pointer.null?
        end
      end
    end

    # Pure-Crystal ADBC 1.1.0 driver backed directly by an embedded `Querious::Session`.
    #
    # Supports:
    # - Ad-hoc and prepared SQL execution with `$1`/`?` parameter binding
    # - Full ADBC metadata (`get_info`, `get_objects`, `get_table_types`, `get_table_schema`)
    # - Bulk Arrow ingestion (`create`, `append`, `replace`, `create_append`) directly
    #   into `Querious::MemoryTable`s on the session
    # - Zero-copy Arrow C Stream Interface (`ArrowArrayStream`) export
    class LocalDriver < Driver
      @@registry_mutex = Mutex.new
      @@registered_sessions = {} of String => Querious::Session

      # Registers a `Querious::Session` under a URI (e.g. `"querious://analytics"`) so
      # both Crystal and C ABI callers can attach to it via option `"uri"`.
      def self.register_session(uri : String, session : Querious::Session) : Nil
        @@registry_mutex.synchronize { @@registered_sessions[uri] = session }
      end

      def self.unregister_session(uri : String) : Querious::Session?
        @@registry_mutex.synchronize { @@registered_sessions.delete(uri) }
      end

      def self.lookup_session(uri : String) : Querious::Session?
        @@registry_mutex.synchronize { @@registered_sessions[uri]? }
      end

      getter default_session : Querious::Session?
      getter default_pool : Columnar::MemoryPool?

      def initialize(
        session : Querious::Session? = nil,
        pool : Columnar::MemoryPool? = nil,
      )
        @default_session = session
        @default_pool = pool
      end

      def open(options : Hash(String, String) = {} of String => String) : LocalDatabase
        db = LocalDatabase.new(session: @default_session, pool: @default_pool)
        options.each { |k, v| db.set_option(k, v) }
        db.init!
        db
      end
    end

    # ADBC database handle wrapping a `Querious::Session`.
    class LocalDatabase < Database
      getter options : Hash(String, String)

      @mutex = Mutex.new
      @session : Querious::Session?
      @owns_session : Bool
      @pool : Columnar::MemoryPool
      @initialized = Atomic(Bool).new(false)
      @closed = Atomic(Bool).new(false)
      @ingested_tables = [] of {String, MemoryTable}

      def initialize(
        session : Querious::Session? = nil,
        pool : Columnar::MemoryPool? = nil,
      )
        @session = session
        @owns_session = session.nil?
        @pool = pool || session.try(&.memory_pool) || Columnar::MemoryPool.default
        @options = {} of String => String
      end

      def session : Querious::Session
        ensure_initialized!
        @session.not_nil!
      end

      def memory_pool : Columnar::MemoryPool
        if s = @session
          s.memory_pool
        else
          @pool
        end
      end

      def set_option(key : String, value : String) : Nil
        @mutex.synchronize do
          raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Database is closed") if @closed.get
          @options[key] = value
        end
      end

      def get_option(key : String) : String?
        @mutex.synchronize { @options[key]? }
      end

      def init! : Nil
        @mutex.synchronize do
          raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Database is closed") if @closed.get
          return if @initialized.get

          if @session.nil?
            if uri = @options[Options::URI]?
              if registered = LocalDriver.lookup_session(uri)
                @session = registered
                @owns_session = false
              elsif uri.empty? || uri == ":memory:" || uri == "querious://memory" || uri == "querious://"
                @session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: @pool))
                @owns_session = true
              else
                raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "No registered Querious session for URI #{uri.inspect}")
              end
            else
              @session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: @pool))
              @owns_session = true
            end
          end

          @initialized.set(true)
        end
      end

      def connect(options : Hash(String, String) = {} of String => String) : LocalConnection
        ensure_initialized!
        conn = LocalConnection.new(self)
        options.each { |k, v| conn.set_option(k, v) }
        conn
      end

      # Records a `MemoryTable` created via ADBC bulk ingestion so `#release_ingested`
      # (or `#close` on an owned embedded session) can deterministically free all buffers.
      protected def track_ingested(full_name : String, table : MemoryTable) : Nil
        @mutex.synchronize do
          @ingested_tables.reject! { |(n, _)| n == full_name }
          @ingested_tables << {full_name, table}
        end
      end

      protected def untrack_ingested(full_name : String) : Nil
        @mutex.synchronize do
          @ingested_tables.reject! { |(n, _)| n == full_name }
        end
      end

      # Deregisters and releases all `MemoryTable`s created via ADBC ingestion on this database.
      def release_ingested : Nil
        entries = @mutex.synchronize do
          list = @ingested_tables.dup
          @ingested_tables.clear
          list
        end
        if s = @session
          entries.each do |(name, tbl)|
            removed = s.deregister_table(name, release_memory: true)
            tbl.release unless removed.same?(tbl)
          end
        else
          entries.each { |(_, tbl)| tbl.release }
        end
      end

      def close : Nil
        return if @closed.swap(true)

        if @owns_session
          if s = @session
            # Release every MemoryTable registered on the owned embedded session.
            s.catalog_names.each do |cat_name|
              cat = s.catalog?(cat_name)
              next unless cat
              cat.schema_names.each do |sch_name|
                sch = cat.schema?(sch_name)
                next unless sch
                sch.table_names.each do |tbl_name|
                  provider = sch.table?(tbl_name)
                  if provider.is_a?(MemoryTable)
                    sch.deregister_table(tbl_name) rescue nil
                    provider.release
                  end
                end
              end
            end
          end
          @mutex.synchronize { @ingested_tables.clear }
        end
      end

      def closed? : Bool
        @closed.get
      end

      private def ensure_initialized! : Nil
        init! unless @initialized.get
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Database is closed") if @closed.get
      end
    end

    # ADBC connection handle operating against a `LocalDatabase`'s `Querious::Session`.
    class LocalConnection < Connection
      getter database : LocalDatabase

      @mutex = Mutex.new
      @options = {} of String => String
      @autocommit = true
      @read_only = false
      @current_catalog : String? = nil
      @current_db_schema : String? = nil
      @closed = Atomic(Bool).new(false)

      def initialize(@database : LocalDatabase)
        @current_catalog = @database.session.default_catalog_name
        @current_db_schema = @database.session.default_schema_name
      end

      def session : Querious::Session
        ensure_open!
        @database.session
      end

      def memory_pool : Columnar::MemoryPool
        @database.memory_pool
      end

      def autocommit? : Bool
        @mutex.synchronize { @autocommit }
      end

      def read_only? : Bool
        @mutex.synchronize { @read_only }
      end

      def current_catalog : String
        @mutex.synchronize { @current_catalog || @database.session.default_catalog_name }
      end

      def current_db_schema : String
        @mutex.synchronize { @current_db_schema || @database.session.default_schema_name }
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        @mutex.synchronize do
          case key
          when Options::CONNECTION_AUTOCOMMIT
            @autocommit = parse_bool_option(key, value)
          when Options::CONNECTION_READ_ONLY
            @read_only = parse_bool_option(key, value)
          when Options::CONNECTION_CURRENT_CATALOG
            @current_catalog = value
          when Options::CONNECTION_CURRENT_DB_SCHEMA
            @current_db_schema = value
          end
          @options[key] = value
        end
      end

      def get_option(key : String) : String?
        @mutex.synchronize do
          case key
          when Options::CONNECTION_AUTOCOMMIT
            @autocommit ? Options::OPTION_VALUE_ENABLED : Options::OPTION_VALUE_DISABLED
          when Options::CONNECTION_READ_ONLY
            @read_only ? Options::OPTION_VALUE_ENABLED : Options::OPTION_VALUE_DISABLED
          when Options::CONNECTION_CURRENT_CATALOG
            @current_catalog
          when Options::CONNECTION_CURRENT_DB_SCHEMA
            @current_db_schema
          else
            @options[key]?
          end
        end
      end

      def new_statement : LocalStatement
        ensure_open!
        LocalStatement.new(self)
      end

      def get_info(info_codes : Array(UInt32)? = nil) : Querious::RecordBatchStream
        ensure_open!
        info_map = {
          InfoCode::VENDOR_NAME          => "Querious",
          InfoCode::VENDOR_VERSION       => Querious::VERSION,
          InfoCode::VENDOR_ARROW_VERSION => "15.0.0",
          InfoCode::VENDOR_SQL           => "true",
          InfoCode::VENDOR_SUBSTRAIT     => "true",
          InfoCode::DRIVER_NAME          => "querious-adbc-local",
          InfoCode::DRIVER_VERSION       => VERSION,
          InfoCode::DRIVER_ARROW_VERSION => "15.0.0",
          InfoCode::DRIVER_ADBC_VERSION  => ADBC_VERSION_1_1_0.to_s,
        }
        MetadataCodec.build_info_stream(info_map, info_codes, memory_pool)
      end

      def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Querious::RecordBatchStream
        ensure_open!
        sess = @database.session
        cat_objects = [] of CatalogObject

        sess.catalog_names.sort!.each do |cat_name|
          if pat = catalog
            next unless SqlUtils.sql_like_match?(cat_name, pat)
          end
          if depth.catalogs?
            cat_objects << CatalogObject.new(cat_name, nil)
            next
          end

          cat_provider = sess.catalog?(cat_name)
          next unless cat_provider

          sch_objects = [] of SchemaObject
          cat_provider.schema_names.sort!.each do |sch_name|
            if pat = db_schema
              next unless SqlUtils.sql_like_match?(sch_name, pat)
            end
            if depth.db_schemas?
              sch_objects << SchemaObject.new(sch_name, nil)
              next
            end

            sch_provider = cat_provider.schema?(sch_name)
            next unless sch_provider

            tbl_objects = [] of TableObject
            sch_provider.table_names.sort!.each do |tname|
              if pat = table_name
                next unless SqlUtils.sql_like_match?(tname, pat)
              end
              provider = sch_provider.table?(tname)
              next unless provider

              ttype = provider.boundedness.unbounded? ? "STREAM" : "TABLE"
              if types = table_types
                if !types.empty? && !types.includes?(ttype)
                  next
                end
              end

              if depth.tables?
                tbl_objects << TableObject.new(tname, ttype, nil)
                next
              end

              col_objects = [] of ColumnObject
              provider.schema.fields.each_with_index do |field, idx|
                if pat = column_name
                  next unless SqlUtils.sql_like_match?(field.name, pat)
                end
                col_objects << ColumnObject.new(
                  name: field.name,
                  ordinal_position: idx + 1,
                  xdbc_type_name: field.data_type.to_s,
                  remarks: nil,
                )
              end
              tbl_objects << TableObject.new(tname, ttype, col_objects)
            end

            sch_objects << SchemaObject.new(sch_name, tbl_objects)
          end

          cat_objects << CatalogObject.new(cat_name, sch_objects)
        end

        MetadataCodec.build_objects_stream(cat_objects, memory_pool)
      end

      def get_table_types : Querious::RecordBatchStream
        ensure_open!
        MetadataCodec.build_table_types_stream(["TABLE", "STREAM", "VIEW"], memory_pool)
      end

      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Columnar::Schema
        ensure_open!
        sess = @database.session
        cat_name = (catalog && !catalog.empty?) ? catalog : current_catalog
        sch_name = (db_schema && !db_schema.empty?) ? db_schema : current_db_schema

        cat = sess.catalog?(cat_name) || raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Catalog #{cat_name.inspect} not found")
        sch = cat.schema?(sch_name) || raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
        tbl = sch.table?(table_name) || raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Table #{table_name.inspect} not found in #{cat_name}.#{sch_name}")
        tbl.schema
      end

      def close : Nil
        @closed.set(true)
      end

      def closed? : Bool
        @closed.get
      end

      private def ensure_open! : Nil
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Connection is closed") if @closed.get || @database.closed?
      end

      private def parse_bool_option(key : String, value : String) : Bool
        case value.strip.downcase
        when "true", "1", "yes" then true
        when "false", "0", "no" then false
        else
          raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Invalid boolean value #{value.inspect} for option #{key.inspect}")
        end
      end
    end

    # ADBC statement handle backed by an embedded `Querious::Session`.
    class LocalStatement < Statement
      getter connection : LocalConnection

      @mutex = Mutex.new
      @options = {} of String => String
      @sql_query : String? = nil
      @prepared = false
      @prepared_plan : LogicalPlan? = nil
      @prepared_schema : Columnar::Schema? = nil
      @param_count = 0
      @bound_batch : Columnar::RecordBatch? = nil
      @bound_stream : Querious::RecordBatchStream? = nil
      @closed = Atomic(Bool).new(false)

      def initialize(@connection : LocalConnection)
      end

      def sql_query : String?
        @mutex.synchronize { @sql_query }
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        @mutex.synchronize do
          @sql_query = sql
          @prepared = false
          @prepared_plan = nil
          @prepared_schema = nil
          @param_count = 0
        end
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        if key == Options::INGEST_MODE
          IngestMode.parse(value)
        end
        @mutex.synchronize { @options[key] = value }
      end

      def get_option(key : String) : String?
        @mutex.synchronize { @options[key]? }
      end

      def prepare : Columnar::Schema?
        ensure_open!
        sql = @mutex.synchronize { @sql_query }
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "No SQL query set on statement") unless sql

        sess = @connection.session
        pcount = SqlUtils.count_placeholders(sql)
        plan : LogicalPlan? = nil
        schema : Columnar::Schema

        begin
          if pcount == 0
            p = sess.sql(sql).build
            plan = p
            schema = p.schema
          else
            probe_sql = SqlUtils.substitute_literals(sql, Array(String).new(pcount, "NULL"))
            schema = sess.sql(probe_sql).build.schema
          end
        rescue ex
          raise AdbcError.from_exception(ex)
        end

        @mutex.synchronize do
          @prepared = true
          @prepared_plan = plan
          @prepared_schema = schema
          @param_count = pcount
        end
        schema
      end

      def parameter_schema : Columnar::Schema
        ensure_open!
        pcount = @mutex.synchronize do
          if @prepared
            @param_count
          elsif sql = @sql_query
            SqlUtils.count_placeholders(sql)
          else
            0
          end
        end
        fields = Array(Columnar::Field).new(pcount) do |i|
          Columnar::Field.new("$#{i + 1}", Columnar::DataType.utf8_view, nullable: true)
        end
        Columnar::Schema.new(fields)
      end

      # Binds a `RecordBatch` to this statement (retaining ownership so caller may release its handle).
      def bind(batch : Columnar::RecordBatch) : Nil
        ensure_open!
        retained = batch.retain
        old_batch : Columnar::RecordBatch? = nil
        old_stream : Querious::RecordBatchStream? = nil
        @mutex.synchronize do
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = retained
          @bound_stream = nil
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      # Binds a `RecordBatchStream` to this statement (taking ownership of the stream).
      def bind_stream(stream : Querious::RecordBatchStream) : Nil
        ensure_open!
        old_batch : Columnar::RecordBatch? = nil
        old_stream : Querious::RecordBatchStream? = nil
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
        target_table, sql, bound_batch, prepared_plan, param_count, prepared = @mutex.synchronize do
          {
            @options[Options::INGEST_TARGET_TABLE]?,
            @sql_query,
            @bound_batch.try(&.retain),
            @prepared ? @prepared_plan : nil,
            @param_count,
            @prepared,
          }
        end

        if target_table && !target_table.empty? && sql.nil?
          bound_batch.try(&.release)
          rows = execute_ingest(target_table)
          empty_schema = Columnar::Schema.new([] of Columnar::Field)
          return ExecuteResult.new(ArrayRecordBatchStream.single(empty_schema, nil), rows)
        end

        unless sql
          bound_batch.try(&.release)
          raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "No SQL query or ingest target set on statement")
        end

        sess = @connection.session

        begin
          stream = if p = prepared_plan
                     sess.execute_stream(p)
                   elsif bb = bound_batch
                     has_placeholders = prepared ? (param_count > 0) : (SqlUtils.count_placeholders(sql) > 0)
                     effective_sql = has_placeholders ? SqlUtils.substitute_parameters(sql, bb, 0) : sql
                     sess.execute_sql_stream(effective_sql)
                   else
                     sess.execute_sql_stream(sql)
                   end
          ExecuteResult.new(stream, -1_i64)
        rescue ex
          raise AdbcError.from_exception(ex)
        ensure
          bound_batch.try(&.release)
        end
      end

      # Zero-copy Arrow C Stream Interface (`ArrowArrayStream`) execution export!
      def execute_arrow_stream : {Columnar::ArrowCABI::ArrowArrayStream, Int64}
        res = execute_query
        c_stream = StreamBridge.export_record_batch_stream(res.stream, @connection.memory_pool)
        {c_stream, res.rows_affected}
      end

      def execute_update : Int64
        ensure_open!
        target_table, sql = @mutex.synchronize do
          {@options[Options::INGEST_TARGET_TABLE]?, @sql_query}
        end
        if target_table && !target_table.empty?
          return execute_ingest(target_table)
        end

        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "No SQL query or ingest target set on statement") unless sql

        res = execute_query
        rows = 0_i64
        res.each_batch do |b|
          begin
            # DML plans like INSERT emit a single-row count batch or empty result
            if b.row_count == 1 && b.column_count == 1 && b[0].is_a?(Columnar::Int64Array)
              rows += b[0].as(Columnar::Int64Array)[0] || 0_i64
            else
              rows += b.row_count.to_i64
            end
          ensure
            b.release
          end
        end
        rows
      end

      def execute_schema : Columnar::Schema
        prepare || raise AdbcError.new(AdbcStatusCode::INTERNAL, "Failed to infer statement schema")
      end

      def close : Nil
        old_batch : Columnar::RecordBatch? = nil
        old_stream : Querious::RecordBatchStream? = nil
        @mutex.synchronize do
          return if @closed.swap(true)
          old_batch = @bound_batch
          old_stream = @bound_stream
          @bound_batch = nil
          @bound_stream = nil
          @prepared_plan = nil
          @prepared_schema = nil
        end
        old_batch.try(&.release)
        old_stream.try(&.close)
      end

      private def ensure_open! : Nil
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Statement is closed") if @closed.get || @connection.closed?
      end

      private def execute_ingest(target_table : String) : Int64
        raise AdbcError.new(AdbcStatusCode::UNAUTHORIZED, "Connection is read-only") if @connection.read_only?

        mode_str, target_cat, target_sch, bound_batch, bound_stream = @mutex.synchronize do
          b = @bound_batch
          st = @bound_stream
          @bound_batch = nil
          @bound_stream = nil
          {
            @options[Options::INGEST_MODE]? || Options::INGEST_MODE_CREATE,
            @options[Options::INGEST_TARGET_CATALOG]?,
            @options[Options::INGEST_TARGET_DB_SCHEMA]?,
            b,
            st,
          }
        end

        mode = IngestMode.parse(mode_str)
        schema : Columnar::Schema
        batches = [] of Columnar::RecordBatch

        begin
          if b = bound_batch
            schema = b.schema
            batches << b
          elsif st = bound_stream
            schema = st.schema
            batches = st.collect_batches
          else
            raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "No RecordBatch or RecordBatchStream bound for ingestion into #{target_table.inspect}")
          end

          sess = @connection.session
          cat_name = (target_cat && !target_cat.empty?) ? target_cat : @connection.current_catalog
          sch_name = (target_sch && !target_sch.empty?) ? target_sch : @connection.current_db_schema
          full_name = SqlUtils.format_table_ref(cat_name, sch_name, target_table)

          cat = sess.catalog?(cat_name) || raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Catalog #{cat_name.inspect} not found")
          sch = cat.schema?(sch_name) || raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
          existing = sch.table?(target_table)

          total_rows = batches.sum(&.row_count).to_i64

          case mode
          when .create?
            if existing
              raise AdbcError.new(AdbcStatusCode::ALREADY_EXISTS, "Table #{full_name.inspect} already exists")
            end
            tbl = MemoryTable.new(schema, batches.dup)
            batches.clear # ownership transferred into MemoryTable
            sch.register_table(target_table, tbl)
            sess.clear_sql_plan_cache
            @connection.database.track_ingested(full_name, tbl)
            total_rows
          when .append?
            unless existing
              raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Table #{full_name.inspect} does not exist for append")
            end
            inserted = existing.insert_batches(batches, @connection.memory_pool)
            batches.each(&.release)
            batches.clear
            inserted
          when .replace?
            if existing
              sess.deregister_table(full_name, release_memory: true)
              @connection.database.untrack_ingested(full_name)
            end
            tbl = MemoryTable.new(schema, batches.dup)
            batches.clear # ownership transferred into MemoryTable
            sch.register_table(target_table, tbl)
            sess.clear_sql_plan_cache
            @connection.database.track_ingested(full_name, tbl)
            total_rows
          when .create_append?
            if existing
              inserted = existing.insert_batches(batches, @connection.memory_pool)
              batches.each(&.release)
              batches.clear
              inserted
            else
              tbl = MemoryTable.new(schema, batches.dup)
              batches.clear # ownership transferred into MemoryTable
              sch.register_table(target_table, tbl)
              sess.clear_sql_plan_cache
              @connection.database.track_ingested(full_name, tbl)
              total_rows
            end
          else
            raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Unsupported ingest mode: #{mode}")
          end
        rescue ex
          batches.each(&.release)
          raise AdbcError.from_exception(ex)
        end
      end
    end
  end
end
