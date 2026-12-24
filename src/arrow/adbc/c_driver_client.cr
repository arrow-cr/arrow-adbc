require "arrow-ffi"
require "./status"
require "./driver"
require "./c_abi"

module Arrow
  module ADBC
    # :nodoc:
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

    # Pull-based `Arrow::BatchStream` wrapping an owned Arrow C Stream
    # Interface `ArrowArrayStream`. Streams batches lazily via `CDataInterface`
    # and guarantees deterministic `release_stream` on completion or early close.
    class ArrowCStreamReader
      include Arrow::BatchStream

      # Imported `Arrow::Schema` of the C stream.
      getter schema : Arrow::Schema

      @c_stream : Arrow::ArrowCABI::ArrowArrayStream
      @pool : Arrow::MemoryPool
      @eof = false
      @closed = Atomic(Bool).new(false)

      # Takes ownership of `c_stream`, imports its schema, and decodes batches into `pool`.
      def initialize(
        c_stream : Arrow::ArrowCABI::ArrowArrayStream,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @c_stream = c_stream
        @schema = begin
          Arrow::CDataInterface.import_stream_schema(pointerof(@c_stream))
        rescue ex
          close
          raise Error.from_exception(ex)
        end
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @eof || @closed.get

        begin
          batch = Arrow::CDataInterface.import_stream_next(pointerof(@c_stream), @schema, @pool)
          if batch
            return batch
          end
          @eof = true
          close
          nil
        rescue ex
          close
          raise Error.from_exception(ex)
        end
      end

      def close : Nil
        return if @closed.swap(true)
        Arrow::CDataInterface.release_stream(pointerof(@c_stream))
      end

      # Releases the underlying C stream when the reader is garbage-collected.
      def finalize : Nil
        close
      end
    end

    # ADBC 1.1.0 C driver client capable of loading and invoking any C ABI
    # `CAdbcDriver` struct—either dynamically via `dlopen`/`dlsym` on an external
    # `.dylib`/`.so` shared library or in-process via an `AdbcDriverInitFunc`.
    #
    # ```
    # client = Arrow::ADBC::CDriverClient.flight_sql
    # begin
    #   client.open({"uri" => "grpc://127.0.0.1:8815"}) do |db|
    #     db.connect do |conn|
    #       _schema, batches = conn.query("SELECT 1")
    #       batches.each(&.release)
    #     end
    #   end
    # ensure
    #   client.close
    # end
    # ```
    class CDriverClient < Driver
      # Negotiated ADBC C ABI version (`ADBC_VERSION_1_0_0` or `ADBC_VERSION_1_1_0`).
      getter version : Int32
      # Memory pool used when importing Arrow data from the C driver.
      getter pool : Arrow::MemoryPool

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
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : CDriverClient
        handle = LibAdbcDL.dlopen(library_path, LibAdbcDL::RTLD_NOW)
        if handle.null?
          err_ptr = LibAdbcDL.dlerror
          msg = err_ptr.null? ? "unknown dlopen error" : String.new(err_ptr)
          raise Error.new(StatusCode::IO, "Failed to dlopen ADBC driver #{library_path.inspect}: #{msg}")
        end

        sym = LibAdbcDL.dlsym(handle, entrypoint)
        if sym.null?
          err_ptr = LibAdbcDL.dlerror
          msg = err_ptr.null? ? "symbol not found" : String.new(err_ptr)
          LibAdbcDL.dlclose(handle)
          raise Error.new(StatusCode::NOT_FOUND, "Symbol #{entrypoint.inspect} not found in #{library_path.inspect}: #{msg}")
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
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        dl_handle : Void* = Pointer(Void).null,
      ) : CDriverClient
        driver = AdbcCABI::CAdbcDriver.new
        err = AdbcCABI::CAdbcError.new
        status = init_func.call(version, pointerof(driver).as(Void*), pointerof(err))

        # Graceful fallback from 1.1.0 -> 1.0.0 if driver only implements 1.0.0.
        if status == StatusCode::NOT_IMPLEMENTED.value && version == ADBC_VERSION_1_1_0
          AdbcDriverBridge.release_c_error(pointerof(err))
          err = AdbcCABI::CAdbcError.new
          driver = AdbcCABI::CAdbcDriver.new
          version = ADBC_VERSION_1_0_0
          status = init_func.call(version, pointerof(driver).as(Void*), pointerof(err))
        end

        check_status!(status, pointerof(err), "AdbcDriverInit")
        new(driver, version: version, pool: pool, dl_handle: dl_handle, owns_driver: true)
      end

      # Initializes a `CDriverClient` targeting a driver registered on `AdbcDriverBridge`
      # (defaults to the bridge's default driver, `"flight_sql"`).
      def self.for_driver(
        driver_name : String? = nil,
        version : Int32 = ADBC_VERSION_1_1_0,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : CDriverClient
        driver = AdbcCABI::CAdbcDriver.new
        err = AdbcCABI::CAdbcError.new
        status = AdbcDriverBridge.init_driver(version, pointerof(driver).as(Void*), pointerof(err), driver_name: driver_name)
        check_status!(status.value, pointerof(err), "AdbcDriverInit(#{driver_name || AdbcDriverBridge.default_driver_name})")
        new(driver, version: version, pool: pool, dl_handle: Pointer(Void).null, owns_driver: true)
      end

      # Convenience helper initializing the built-in Flight SQL driver through the C ABI bridge.
      def self.flight_sql(
        version : Int32 = ADBC_VERSION_1_1_0,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : CDriverClient
        driver = AdbcCABI::CAdbcDriver.new
        err = AdbcCABI::CAdbcError.new
        status = AdbcDriverBridge.init_flight_sql_driver(version, pointerof(driver).as(Void*), pointerof(err), pool: pool)
        check_status!(status.value, pointerof(err), "AdbcDriverInit(flight_sql)")
        new(driver, version: version, pool: pool, dl_handle: Pointer(Void).null, owns_driver: true)
      end

      # Wraps an initialized `CAdbcDriver` struct with the given ADBC `version`,
      # memory `pool`, optional `dlopen` handle, and ownership flag.
      def initialize(
        @driver : AdbcCABI::CAdbcDriver,
        @version : Int32 = ADBC_VERSION_1_1_0,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @dl_handle : Void* = Pointer(Void).null,
        @owns_driver : Bool = true,
      )
      end

      # Returns a copy of the underlying `CAdbcDriver` function table.
      def driver : AdbcCABI::CAdbcDriver
        raise Error.new(StatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
        @driver
      end

      # Returns a pointer to the underlying `CAdbcDriver` function table.
      def driver_ptr : AdbcCABI::CAdbcDriver*
        raise Error.new(StatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
        pointerof(@driver)
      end

      def new_database : CDatabase
        raise Error.new(StatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
        CDatabase.new(self)
      end

      def open(options : Hash(String, String) = {} of String => String) : CDatabase
        raise Error.new(StatusCode::INVALID_STATE, "CDriverClient is closed") if @closed.get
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

      # Releases the underlying `CAdbcDriver` and closes any `dlopen` handle.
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

      # Returns `true` if this client has been closed.
      def closed? : Bool
        @closed.get
      end

      # Checks `status_code` from a C ABI call, releasing `err` and raising `Arrow::ADBC::Error` on failure.
      def self.check_status!(status_code : UInt8, err : AdbcCABI::CAdbcError*, context : String) : Nil
        return if status_code == StatusCode::OK.value
        status = StatusCode.from_value?(status_code) || StatusCode::UNKNOWN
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
        raise Error.new(status, msg, vendor_code, sqlstate)
      end
    end

    # ADBC database handle backed by a C ABI `CAdbcDatabase`.
    class CDatabase < Database
      # Owning `CDriverClient` that allocated this database handle.
      getter client : CDriverClient

      @c_db : AdbcCABI::CAdbcDatabase
      @initialized = false
      @closed = Atomic(Bool).new(false)

      # Allocates a new C ABI database handle via `DatabaseNew` on `client`.
      def initialize(@client : CDriverClient)
        @c_db = AdbcCABI::CAdbcDatabase.new
        @c_db.private_driver = @client.driver_ptr
        drv = @client.driver
        fn = drv.database_new
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement DatabaseNew") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_db), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseNew")
      end

      # Returns a pointer to the underlying `CAdbcDatabase` struct.
      def c_database_ptr : AdbcCABI::CAdbcDatabase*
        raise Error.new(StatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        pointerof(@c_db)
      end

      def set_option(key : String, value : String) : Nil
        raise Error.new(StatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        fn = @client.driver.database_set_option
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement DatabaseSetOption") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_db), key.to_unsafe, value.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseSetOption")
      end

      def get_option(key : String) : String?
        raise Error.new(StatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        return nil unless @client.version >= ADBC_VERSION_1_1_0
        fn = @client.driver.database_get_option
        return nil if fn.pointer.null?
        stack_buf = uninitialized UInt8[256]
        len = 256_u64
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_db), key.to_unsafe, stack_buf.to_unsafe.as(LibC::Char*), pointerof(len), pointerof(err))
        if rc == StatusCode::NOT_FOUND.value
          AdbcDriverBridge.release_c_error(pointerof(err))
          return nil
        end
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseGetOption")
        if len > 256_u64
          buf = Bytes.new(len.to_i32)
          err2 = AdbcCABI::CAdbcError.new
          rc2 = fn.call(pointerof(@c_db), key.to_unsafe, buf.to_unsafe.as(LibC::Char*), pointerof(len), pointerof(err2))
          CDriverClient.check_status!(rc2, pointerof(err2), "DatabaseGetOption")
          return len > 0 ? String.new(buf.to_unsafe, len.to_i32 - 1) : ""
        end
        len > 0 ? String.new(stack_buf.to_unsafe, len.to_i32 - 1) : ""
      end

      def init! : Nil
        raise Error.new(StatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        return if @initialized
        fn = @client.driver.database_init
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement DatabaseInit") if fn.pointer.null?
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

      # Returns `true` if this database handle has been closed.
      def closed? : Bool
        @closed.get
      end
    end

    # ADBC connection handle backed by a C ABI `CAdbcConnection`.
    class CConnection < Connection
      # Parent `CDatabase` handle.
      getter database : CDatabase

      @c_conn : AdbcCABI::CAdbcConnection
      @closed = Atomic(Bool).new(false)

      # Allocates and initializes a new C ABI connection handle against `database`.
      def initialize(@database : CDatabase)
        @c_conn = AdbcCABI::CAdbcConnection.new
        @c_conn.private_driver = @database.client.driver_ptr
        drv = @database.client.driver

        new_fn = drv.connection_new
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionNew") if new_fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = new_fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionNew")

        init_fn = drv.connection_init
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionInit") if init_fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = init_fn.call(pointerof(@c_conn), @database.c_database_ptr, pointerof(err))
        if rc != StatusCode::OK.value
          rel_fn = drv.connection_release
          unless rel_fn.pointer.null?
            rel_err = AdbcCABI::CAdbcError.new
            rel_fn.call(pointerof(@c_conn), pointerof(rel_err))
            AdbcDriverBridge.release_c_error(pointerof(rel_err))
          end
        end
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionInit")
      end

      # Returns a pointer to the underlying `CAdbcConnection` struct.
      def c_connection_ptr : AdbcCABI::CAdbcConnection*
        raise Error.new(StatusCode::INVALID_STATE, "CConnection is closed") if @closed.get
        pointerof(@c_conn)
      end

      # Returns the owning `CDriverClient`.
      def client : CDriverClient
        @database.client
      end

      # Returns the `Arrow::MemoryPool` from `#client`.
      def memory_pool : Arrow::MemoryPool
        @database.client.pool
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        fn = client.driver.connection_set_option
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionSetOption") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), key.to_unsafe, value.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionSetOption")
      end

      def new_statement : CStatement
        ensure_open!
        CStatement.new(self)
      end

      # Fetches driver and vendor metadata via C ABI `ConnectionGetInfo`.
      def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_get_info
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetInfo") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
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

      # Fetches catalog, schema, table, and column metadata via C ABI `ConnectionGetObjects`.
      def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_get_objects
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetObjects") if fn.pointer.null?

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

        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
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
        _ = type_ptrs
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetObjects")
        ArrowCStreamReader.new(c_stream, memory_pool)
      end

      def get_table_types : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_get_table_types
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetTableTypes") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(c_stream), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetTableTypes")
        ArrowCStreamReader.new(c_stream, memory_pool)
      end

      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
        ensure_open!
        fn = client.driver.connection_get_table_schema
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetTableSchema") if fn.pointer.null?
        c_schema = Arrow::ArrowCABI::ArrowSchema.new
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
          Arrow::CDataInterface.import_schema(pointerof(c_schema))
        ensure
          Arrow::CDataInterface.release_schema(pointerof(c_schema))
        end
      end

      # Commits the active transaction via C ABI `ConnectionCommit`.
      def commit : Nil
        ensure_open!
        fn = client.driver.connection_commit
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionCommit") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionCommit")
      end

      # Rolls back the active transaction via C ABI `ConnectionRollback`.
      def rollback : Nil
        ensure_open!
        fn = client.driver.connection_rollback
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionRollback") if fn.pointer.null?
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

      # Returns `true` if this connection has been closed.
      def closed? : Bool
        @closed.get
      end

      private def ensure_open! : Nil
        raise Error.new(StatusCode::INVALID_STATE, "CConnection is closed") if @closed.get
      end
    end

    # ADBC statement handle backed by a C ABI `CAdbcStatement`.
    class CStatement < Statement
      # Parent `CConnection`.
      getter connection : CConnection

      @c_stmt : AdbcCABI::CAdbcStatement
      @closed = Atomic(Bool).new(false)

      # Allocates a new C ABI statement handle via `StatementNew` on `connection`.
      def initialize(@connection : CConnection)
        @c_stmt = AdbcCABI::CAdbcStatement.new
        @c_stmt.private_driver = @connection.client.driver_ptr
        fn = @connection.client.driver.statement_new
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementNew") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(@connection.c_connection_ptr, pointerof(@c_stmt), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementNew")
      end

      # Returns the `Arrow::MemoryPool` from `#connection`.
      def memory_pool : Arrow::MemoryPool
        @connection.memory_pool
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_set_option
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementSetOption") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), key.to_unsafe, value.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementSetOption")
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_set_sql_query
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementSetSqlQuery") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), sql.to_unsafe, pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementSetSqlQuery")
      end

      def prepare : Arrow::Schema?
        ensure_open!
        fn = @connection.client.driver.statement_prepare
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementPrepare") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementPrepare")

        if @connection.client.version >= ADBC_VERSION_1_1_0
          es_fn = @connection.client.driver.statement_execute_schema
          unless es_fn.pointer.null?
            c_schema = Arrow::ArrowCABI::ArrowSchema.new
            es_err = AdbcCABI::CAdbcError.new
            es_rc = es_fn.call(pointerof(@c_stmt), pointerof(c_schema), pointerof(es_err))
            if es_rc == StatusCode::OK.value
              begin
                return Arrow::CDataInterface.import_schema(pointerof(c_schema))
              ensure
                Arrow::CDataInterface.release_schema(pointerof(c_schema))
              end
            else
              AdbcDriverBridge.release_c_error(pointerof(es_err))
            end
          end
        end
        nil
      end

      # Returns the result `Arrow::Schema` via ADBC 1.1.0 `StatementExecuteSchema`.
      def execute_schema : Arrow::Schema
        ensure_open!
        if @connection.client.version >= ADBC_VERSION_1_1_0
          fn = @connection.client.driver.statement_execute_schema
          unless fn.pointer.null?
            c_schema = Arrow::ArrowCABI::ArrowSchema.new
            err = AdbcCABI::CAdbcError.new
            rc = fn.call(pointerof(@c_stmt), pointerof(c_schema), pointerof(err))
            CDriverClient.check_status!(rc, pointerof(err), "StatementExecuteSchema")
            begin
              return Arrow::CDataInterface.import_schema(pointerof(c_schema))
            ensure
              Arrow::CDataInterface.release_schema(pointerof(c_schema))
            end
          end
        end
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecuteSchema")
      end

      def bind(batch : Arrow::RecordBatch) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_bind
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementBind") if fn.pointer.null?
        c_schema, c_array = Arrow::CDataInterface.export_batch(batch, @connection.memory_pool)
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_array), pointerof(c_schema), pointerof(err))
        Arrow::CDataInterface.release_array(pointerof(c_array))
        Arrow::CDataInterface.release_schema(pointerof(c_schema))
        CDriverClient.check_status!(rc, pointerof(err), "StatementBind")
      end

      def bind_stream(stream : Arrow::BatchStream) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_bind_stream
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementBindStream") if fn.pointer.null?
        c_stream = StreamBridge.export_batch_stream(stream, @connection.memory_pool)
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_stream), pointerof(err))
        Arrow::CDataInterface.release_stream(pointerof(c_stream))
        CDriverClient.check_status!(rc, pointerof(err), "StatementBindStream")
      end

      def execute_query : ExecuteResult
        ensure_open!
        fn = @connection.client.driver.statement_execute_query
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecuteQuery") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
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
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecuteQuery") if fn.pointer.null?
        rows_affected = -1_i64
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), Pointer(Arrow::ArrowCABI::ArrowArrayStream).null, pointerof(rows_affected), pointerof(err))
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
        raise Error.new(StatusCode::INVALID_STATE, "CStatement is closed") if @closed.get
      end
    end
  end
end
