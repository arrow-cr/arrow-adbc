require "querious-columnar"
require "querious-engine"
require "./status"
require "./driver"
require "./c_abi"

module Querious
  module Adbc
    {% if flag?(:linux) %}
      @[Link("dl")]
    {% end %}
    lib LibAdbcDL
      RTLD_LAZY = 1
      RTLD_NOW  = 2

      fun dlopen(filename : LibC::Char*, flag : LibC::Int) : Void*
      fun dlsym(handle : Void*, symbol : LibC::Char*) : Void*
      fun dlclose(handle : Void*) : LibC::Int
      fun dlerror : LibC::Char*
    end

    # Pull-based `Querious::RecordBatchStream` wrapping an owned Arrow C Stream
    # Interface `ArrowArrayStream`. Streams batches lazily via `CDataInterface`
    # and guarantees deterministic `release_stream` on completion or early close.
    class ArrowCStreamReader < Querious::RecordBatchStream
      getter schema : Columnar::Schema

      @c_stream : Columnar::ArrowCABI::ArrowArrayStream
      @pool : Columnar::MemoryPool
      @wm_sent = false
      @eof = false
      @closed = Atomic(Bool).new(false)

      def initialize(
        c_stream : Columnar::ArrowCABI::ArrowArrayStream,
        @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      )
        @c_stream = c_stream
        @schema = begin
          Columnar::CDataInterface.import_stream_schema(pointerof(@c_stream))
        rescue ex
          close
          raise AdbcError.from_exception(ex)
        end
      end

      def next_message : StreamMessage
        return EndOfStream.new if @closed.get

        unless @eof
          begin
            batch = Columnar::CDataInterface.import_stream_next(pointerof(@c_stream), @schema, @pool)
            if batch
              return batch
            end
            @eof = true
          rescue ex
            close
            raise AdbcError.from_exception(ex)
          end
        end

        unless @wm_sent
          @wm_sent = true
          return Watermark::MAX
        end

        close
        EndOfStream.new
      end

      def each_batch(& : Columnar::RecordBatch ->) : Nil
        return if @closed.get
        begin
          unless @eof
            loop do
              batch = begin
                Columnar::CDataInterface.import_stream_next(pointerof(@c_stream), @schema, @pool)
              rescue ex
                close
                raise AdbcError.from_exception(ex)
              end
              break unless batch
              yield batch
            end
            @eof = true
          end
        ensure
          close
        end
      end

      def collect_batches : Array(Columnar::RecordBatch)
        batches = [] of Columnar::RecordBatch
        begin
          each_batch { |b| batches << b }
          batches
        rescue ex
          batches.each(&.release)
          raise ex
        end
      end

      def close : Nil
        return if @closed.swap(true)
        Columnar::CDataInterface.release_stream(pointerof(@c_stream))
      end

      def finalize : Nil
        close
      end
    end

    # ADBC 1.1.0 C driver client capable of loading and invoking any C ABI
    # `CAdbcDriver` struct—either dynamically via `dlopen`/`dlsym` on an external
    # `.dylib`/`.so` shared library or in-process via an `AdbcDriverInitFunc`.
    class CDriverClient < Driver
      getter version : Int32
      getter pool : Columnar::MemoryPool

      @driver : AdbcCABI::CAdbcDriver
      @dl_handle : Void*
      @owns_driver : Bool
      @closed = Atomic(Bool).new(false)

      # Dynamically loads a shared library (`.dylib` / `.so`) and initializes its
      # ADBC driver via `entrypoint` (default `"AdbcDriverInit"`). Automatically falls
      # back from ADBC 1.1.0 to ADBC 1.0.0 if the driver returns `NOT_IMPLEMENTED`.
      def self.load(
        library_path : String,
        entrypoint : String = "AdbcDriverInit",
        version : Int32 = ADBC_VERSION_1_1_0,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : CDriverClient
        handle = LibAdbcDL.dlopen(library_path, LibAdbcDL::RTLD_NOW)
        if handle.null?
          err_ptr = LibAdbcDL.dlerror
          msg = err_ptr.null? ? "unknown dlopen error" : String.new(err_ptr)
          raise AdbcError.new(AdbcStatusCode::IO, "Failed to dlopen ADBC driver #{library_path.inspect}: #{msg}")
        end

        sym = LibAdbcDL.dlsym(handle, entrypoint)
        if sym.null?
          err_ptr = LibAdbcDL.dlerror
          msg = err_ptr.null? ? "symbol not found" : String.new(err_ptr)
          LibAdbcDL.dlclose(handle)
          raise AdbcError.new(AdbcStatusCode::NOT_FOUND, "Symbol #{entrypoint.inspect} not found in #{library_path.inspect}: #{msg}")
        end

        init_fn = AdbcCABI::AdbcDriverInitFunc.new(sym, Pointer(Void).null)
        begin
          from_init_func(init_fn, version: version, pool: pool, dl_handle: handle)
        rescue ex
          LibAdbcDL.dlclose(handle)
          raise ex
        end
      end

      # Initializes a `CDriverClient` from an `AdbcDriverInitFunc` C function pointer.
      def self.from_init_func(
        init_func : AdbcCABI::AdbcDriverInitFunc,
        version : Int32 = ADBC_VERSION_1_1_0,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        dl_handle : Void* = Pointer(Void).null,
      ) : CDriverClient
        driver = AdbcCABI::CAdbcDriver.new
        err = AdbcCABI::CAdbcError.new
        status = init_func.call(version, pointerof(driver).as(Void*), pointerof(err))

        # Graceful fallback from 1.1.0 -> 1.0.0 if driver only implements 1.0.0.
        if status == AdbcStatusCode::NOT_IMPLEMENTED.value && version == ADBC_VERSION_1_1_0
          AdbcDriverBridge.release_c_error(pointerof(err))
          err = AdbcCABI::CAdbcError.new
          driver = AdbcCABI::CAdbcDriver.new
          version = ADBC_VERSION_1_0_0
          status = init_func.call(version, pointerof(driver).as(Void*), pointerof(err))
        end

        check_status!(status, pointerof(err), "AdbcDriverInit")
        new(driver, version: version, pool: pool, dl_handle: dl_handle, owns_driver: true)
      end

      # Convenience helper initializing Querious's own exported C ABI driver via `querious_adbc_driver_init`.
      def self.querious_local(
        version : Int32 = ADBC_VERSION_1_1_0,
        pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      ) : CDriverClient
        init_fn = ->(v : Int32, raw : Void*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.init_local_driver(v, raw, e).value
        }
        from_init_func(init_fn, version: version, pool: pool)
      end

      def initialize(
        @driver : AdbcCABI::CAdbcDriver,
        @version : Int32 = ADBC_VERSION_1_1_0,
        @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
        @dl_handle : Void* = Pointer(Void).null,
        @owns_driver : Bool = true,
      )
      end

      def driver : AdbcCABI::CAdbcDriver
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
        @driver
      end

      def driver_ptr : AdbcCABI::CAdbcDriver*
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
        pointerof(@driver)
      end

      def open(options : Hash(String, String) = {} of String => String) : CDatabase
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
        db = CDatabase.new(self)
        begin
          options.each { |k, v| db.set_option(k, v) }
          db.init!
          db
        rescue ex
          db.close rescue nil
          raise ex
        end
      end

      def close : Nil
        return if @closed.swap(true)
        if @owns_driver
          rel = @driver.release
          unless rel.pointer.null?
            err = AdbcCABI::CAdbcError.new
            rel.call(pointerof(@driver), pointerof(err))
            AdbcDriverBridge.release_c_error(pointerof(err))
          end
        end
        unless @dl_handle.null?
          LibAdbcDL.dlclose(@dl_handle)
          @dl_handle = Pointer(Void).null
        end
      end

      def closed? : Bool
        @closed.get
      end

      def self.check_status!(status_code : UInt8, err : AdbcCABI::CAdbcError*, context : String) : Nil
        return if status_code == AdbcStatusCode::OK.value
        status = AdbcStatusCode.from_value?(status_code) || AdbcStatusCode::UNKNOWN
        msg = context
        vendor_code = 0_i32
        sqlstate = StaticArray(UInt8, 5).new(0_u8)
        unless err.null?
          unless err.value.message.null?
            msg = String.new(err.value.message)
          end
          vendor_code = err.value.vendor_code
          sqlstate = err.value.sqlstate
          AdbcDriverBridge.release_c_error(err)
        end
        raise AdbcError.new(status, msg, vendor_code, sqlstate)
      end
    end

    # ADBC database handle backed by a C ABI `CAdbcDatabase`.
    class CDatabase < Database
      getter client : CDriverClient

      @c_db : AdbcCABI::CAdbcDatabase
      @initialized = false
      @closed = Atomic(Bool).new(false)

      def initialize(@client : CDriverClient)
        @c_db = AdbcCABI::CAdbcDatabase.new
        drv = @client.driver
        fn = drv.database_new
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement DatabaseNew") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_db), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseNew")
      end

      def c_database_ptr : AdbcCABI::CAdbcDatabase*
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        pointerof(@c_db)
      end

      def set_option(key : String, value : String) : Nil
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        fn = @client.driver.database_set_option
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement DatabaseSetOption") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_db), key.to_unsafe, value.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseSetOption")
      end

      def init! : Nil
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        return if @initialized
        fn = @client.driver.database_init
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement DatabaseInit") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_db), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseInit")
        @initialized = true
      end

      def connect(options : Hash(String, String) = {} of String => String) : CConnection
        init! unless @initialized
        conn = CConnection.new(self)
        begin
          options.each { |k, v| conn.set_option(k, v) }
          conn
        rescue ex
          conn.close rescue nil
          raise ex
        end
      end

      def close : Nil
        return if @closed.swap(true)
        return if @client.closed?
        fn = @client.driver.database_release
        return if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        fn.call(pointerof(@c_db), pointerof(err))
        AdbcDriverBridge.release_c_error(pointerof(err))
      end

      def closed? : Bool
        @closed.get
      end
    end

    # ADBC connection handle backed by a C ABI `CAdbcConnection`.
    class CConnection < Connection
      getter database : CDatabase

      @c_conn : AdbcCABI::CAdbcConnection
      @closed = Atomic(Bool).new(false)

      def initialize(@database : CDatabase)
        @c_conn = AdbcCABI::CAdbcConnection.new
        drv = @database.client.driver

        new_fn = drv.connection_new
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionNew") if new_fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = new_fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionNew")

        init_fn = drv.connection_init
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionInit") if init_fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = init_fn.call(pointerof(@c_conn), @database.c_database_ptr, pointerof(err))
        if rc != AdbcStatusCode::OK.value
          rel_fn = drv.connection_release
          unless rel_fn.pointer.null?
            rel_err = AdbcCABI::CAdbcError.new
            rel_fn.call(pointerof(@c_conn), pointerof(rel_err))
            AdbcDriverBridge.release_c_error(pointerof(rel_err))
          end
        end
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionInit")
      end

      def c_connection_ptr : AdbcCABI::CAdbcConnection*
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CConnection is closed") if @closed.get
        pointerof(@c_conn)
      end

      def client : CDriverClient
        @database.client
      end

      def memory_pool : Columnar::MemoryPool
        @database.client.pool
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        fn = client.driver.connection_set_option
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionSetOption") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), key.to_unsafe, value.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionSetOption")
      end

      def new_statement : CStatement
        ensure_open!
        CStatement.new(self)
      end

      def get_info(info_codes : Array(UInt32)? = nil) : Querious::RecordBatchStream
        ensure_open!
        fn = client.driver.connection_get_info
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetInfo") if fn.pointer.null?
        c_stream = Columnar::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        codes_ptr = Pointer(UInt32).null
        codes_len = 0_u64
        if codes = info_codes
          unless codes.empty?
            codes_ptr = codes.to_unsafe
            codes_len = codes.size.to_u64
          end
        end
        rc = fn.call(pointerof(@c_conn), codes_ptr, codes_len, pointerof(c_stream), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetInfo")
        ArrowCStreamReader.new(c_stream, memory_pool)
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
        fn = client.driver.connection_get_objects
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetObjects") if fn.pointer.null?

        type_ptrs : Array(LibC::Char*)? = nil
        types_c_ptr = Pointer(LibC::Char*).null
        if tt = table_types
          unless tt.empty?
            ptrs = Array(LibC::Char*).new(tt.size + 1)
            tt.each { |s| ptrs << s.to_unsafe }
            ptrs << Pointer(LibC::Char).null
            type_ptrs = ptrs
            types_c_ptr = ptrs.to_unsafe
          end
        end

        c_stream = Columnar::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(
          pointerof(@c_conn),
          depth.value,
          catalog ? catalog.to_unsafe : Pointer(LibC::Char).null,
          db_schema ? db_schema.to_unsafe : Pointer(LibC::Char).null,
          table_name ? table_name.to_unsafe : Pointer(LibC::Char).null,
          types_c_ptr,
          column_name ? column_name.to_unsafe : Pointer(LibC::Char).null,
          pointerof(c_stream),
          pointerof(err),
        )
        # Keep type_ptrs alive across the C call.
        _ = type_ptrs
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetObjects")
        ArrowCStreamReader.new(c_stream, memory_pool)
      end

      def get_table_types : Querious::RecordBatchStream
        ensure_open!
        fn = client.driver.connection_get_table_types
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetTableTypes") if fn.pointer.null?
        c_stream = Columnar::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(c_stream), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetTableTypes")
        ArrowCStreamReader.new(c_stream, memory_pool)
      end

      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Columnar::Schema
        ensure_open!
        fn = client.driver.connection_get_table_schema
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetTableSchema") if fn.pointer.null?
        c_schema = Columnar::ArrowCABI::ArrowSchema.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(
          pointerof(@c_conn),
          catalog ? catalog.to_unsafe : Pointer(LibC::Char).null,
          db_schema ? db_schema.to_unsafe : Pointer(LibC::Char).null,
          table_name.to_unsafe,
          pointerof(c_schema),
          pointerof(err),
        )
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetTableSchema")
        begin
          Columnar::CDataInterface.import_schema(pointerof(c_schema))
        ensure
          Columnar::CDataInterface.release_schema(pointerof(c_schema))
        end
      end

      def commit : Nil
        ensure_open!
        fn = client.driver.connection_commit
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionCommit") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionCommit")
      end

      def rollback : Nil
        ensure_open!
        fn = client.driver.connection_rollback
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionRollback") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionRollback")
      end

      def close : Nil
        return if @closed.swap(true)
        return if client.closed?
        fn = client.driver.connection_release
        return if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        fn.call(pointerof(@c_conn), pointerof(err))
        AdbcDriverBridge.release_c_error(pointerof(err))
      end

      def closed? : Bool
        @closed.get
      end

      private def ensure_open! : Nil
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CConnection is closed") if @closed.get
      end
    end

    # ADBC statement handle backed by a C ABI `CAdbcStatement`.
    class CStatement < Statement
      getter connection : CConnection

      @c_stmt : AdbcCABI::CAdbcStatement
      @closed = Atomic(Bool).new(false)

      def initialize(@connection : CConnection)
        @c_stmt = AdbcCABI::CAdbcStatement.new
        fn = @connection.client.driver.statement_new
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementNew") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(@connection.c_connection_ptr, pointerof(@c_stmt), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementNew")
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_set_option
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementSetOption") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), key.to_unsafe, value.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementSetOption")
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_set_sql_query
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementSetSqlQuery") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), sql.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementSetSqlQuery")
      end

      def prepare : Columnar::Schema?
        ensure_open!
        fn = @connection.client.driver.statement_prepare
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementPrepare") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementPrepare")

        # If ADBC 1.1.0 StatementExecuteSchema is available, return the result schema.
        if @connection.client.version >= ADBC_VERSION_1_1_0
          es_fn = @connection.client.driver.statement_execute_schema
          unless es_fn.pointer.null?
            c_schema = Columnar::ArrowCABI::ArrowSchema.new
            es_err = AdbcCABI::CAdbcError.new
            es_rc = es_fn.call(pointerof(@c_stmt), pointerof(c_schema), pointerof(es_err))
            if es_rc == AdbcStatusCode::OK.value
              begin
                return Columnar::CDataInterface.import_schema(pointerof(c_schema))
              ensure
                Columnar::CDataInterface.release_schema(pointerof(c_schema))
              end
            else
              AdbcDriverBridge.release_c_error(pointerof(es_err))
            end
          end
        end
        nil
      end

      def execute_schema : Columnar::Schema
        ensure_open!
        if @connection.client.version >= ADBC_VERSION_1_1_0
          fn = @connection.client.driver.statement_execute_schema
          unless fn.pointer.null?
            c_schema = Columnar::ArrowCABI::ArrowSchema.new
            err = AdbcCABI::CAdbcError.new
            rc = fn.call(pointerof(@c_stmt), pointerof(c_schema), pointerof(err))
            CDriverClient.check_status!(rc, pointerof(err), "StatementExecuteSchema")
            begin
              return Columnar::CDataInterface.import_schema(pointerof(c_schema))
            ensure
              Columnar::CDataInterface.release_schema(pointerof(c_schema))
            end
          end
        end
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecuteSchema")
      end

      def bind(batch : Columnar::RecordBatch) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_bind
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementBind") if fn.pointer.null?
        c_schema, c_array = Columnar::CDataInterface.export_batch(batch, @connection.memory_pool)
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_array), pointerof(c_schema), pointerof(err))
        # Defensive release in case a buggy C driver did not release on error.
        Columnar::CDataInterface.release_array(pointerof(c_array))
        Columnar::CDataInterface.release_schema(pointerof(c_schema))
        CDriverClient.check_status!(rc, pointerof(err), "StatementBind")
      end

      def bind_stream(stream : Querious::RecordBatchStream) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_bind_stream
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementBindStream") if fn.pointer.null?
        c_stream = StreamBridge.export_record_batch_stream(stream, @connection.memory_pool)
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_stream), pointerof(err))
        Columnar::CDataInterface.release_stream(pointerof(c_stream))
        CDriverClient.check_status!(rc, pointerof(err), "StatementBindStream")
      end

      def execute_query : ExecuteResult
        ensure_open!
        fn = @connection.client.driver.statement_execute_query
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecuteQuery") if fn.pointer.null?
        c_stream = Columnar::ArrowCABI::ArrowArrayStream.new
        rows_affected = -1_i64
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_stream), pointerof(rows_affected), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementExecuteQuery")
        reader = ArrowCStreamReader.new(c_stream, @connection.memory_pool)
        ExecuteResult.new(reader, rows_affected)
      end

      def execute_update : Int64
        ensure_open!
        fn = @connection.client.driver.statement_execute_query
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecuteQuery") if fn.pointer.null?
        rows_affected = -1_i64
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), Pointer(Columnar::ArrowCABI::ArrowArrayStream).null, pointerof(rows_affected), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementExecuteQuery(update)")
        rows_affected
      end

      def close : Nil
        return if @closed.swap(true)
        return if @connection.client.closed?
        fn = @connection.client.driver.statement_release
        return if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        fn.call(pointerof(@c_stmt), pointerof(err))
        AdbcDriverBridge.release_c_error(pointerof(err))
      end

      private def ensure_open! : Nil
        raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "CStatement is closed") if @closed.get
      end
    end
  end
end
