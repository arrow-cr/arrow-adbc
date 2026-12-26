require "arrow-ffi"
require "./status"
require "./driver"
require "./c_abi"
require "./c_stream_reader"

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
        # The library stays loaded: result streams that outlive the client still call into it,
        # possibly from a finalizer, and drivers written in Go cannot be unloaded at all.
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

      # The zero-terminated form of `value`, or a null pointer for `nil`. A driver would silently
      # ignore everything after a zero byte in it: possibly the condition of a DELETE.
      protected def self.c_string(value : String?, name : String) : LibC::Char*
        return Pointer(LibC::Char).null unless value
        raise Error.new(StatusCode::INVALID_ARGUMENT, "The #{name} contains a zero byte") if value.to_slice.includes?(0_u8)
        value.to_unsafe
      end

      # Returns the string option which the block has the driver write into a buffer of the given
      # length, or `nil` if the driver does not know it.
      protected def self.read_option(context : String, & : LibC::Char*, LibC::SizeT*, AdbcCABI::CAdbcError* -> UInt8) : String?
        stack = uninitialized UInt8[256]
        buffer = stack.to_slice
        loop do
          length = LibC::SizeT.new(buffer.size)
          err = AdbcCABI::CAdbcError.new
          rc = yield buffer.to_unsafe.as(LibC::Char*), pointerof(length), pointerof(err)
          if rc == StatusCode::NOT_FOUND.value
            AdbcDriverBridge.release_c_error(pointerof(err))
            return nil
          end
          check_status!(rc, pointerof(err), context)
          if length > Int32::MAX
            raise Error.new(StatusCode::INVALID_DATA, "#{context}: an option of #{length} bytes is too long")
          end
          # The length includes the terminating zero
          return length > 0 ? String.new(buffer[0, length.to_i32 - 1]) : "" if length <= buffer.size
          buffer = Bytes.new(length.to_i32)
        end
      end

      # Wraps a stream returned by the driver, whose own errors its reader raises.
      protected def reader(stream : Arrow::ArrowCABI::ArrowArrayStream) : ArrowCStreamReader
        source = @driver.error_from_array_stream if @version >= ADBC_VERSION_1_1_0
        source = nil if source && source.pointer.null?
        ArrowCStreamReader.new(stream, @pool, source)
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
        rc = fn.call(pointerof(@c_db), CDriverClient.c_string(key, "option name"), CDriverClient.c_string(value, "option value"), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "DatabaseSetOption")
      end

      def get_option(key : String) : String?
        raise Error.new(StatusCode::INVALID_STATE, "CDatabase is closed") if @closed.get
        return nil unless @client.version >= ADBC_VERSION_1_1_0
        fn = @client.driver.database_get_option
        return nil if fn.pointer.null?
        CDriverClient.read_option("DatabaseGetOption") do |buffer, length, err|
          fn.call(pointerof(@c_db), CDriverClient.c_string(key, "option name"), buffer, length, err)
        end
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
        CConnection.new(self, options)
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
      @autocommit = true
      @closed = Atomic(Bool).new(false)

      # Allocates and initializes a new C ABI connection handle against `database`.
      def initialize(@database : CDatabase, options : Hash(String, String) = {} of String => String)
        @c_conn = AdbcCABI::CAdbcConnection.new
        @c_conn.private_driver = @database.client.driver_ptr
        drv = @database.client.driver

        new_fn = drv.connection_new
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionNew") if new_fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = new_fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionNew")

        begin
          options.each { |k, v| set_option(k, v) }
          init_fn = drv.connection_init
          raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionInit") if init_fn.pointer.null?
          err = AdbcCABI::CAdbcError.new
          rc = init_fn.call(pointerof(@c_conn), @database.c_database_ptr, pointerof(err))
          CDriverClient.check_status!(rc, pointerof(err), "ConnectionInit")
        rescue ex
          close
          raise ex
        end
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
        rc = fn.call(pointerof(@c_conn), CDriverClient.c_string(key, "option name"), CDriverClient.c_string(value, "option value"), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionSetOption")
        @autocommit = Options.boolean(key, value) if key == Options::CONNECTION_AUTOCOMMIT
      end

      # Returns the value of an option via ADBC 1.1.0 `ConnectionGetOption`.
      def get_option(key : String) : String?
        ensure_open!
        return nil unless client.version >= ADBC_VERSION_1_1_0
        fn = client.driver.connection_get_option
        return nil if fn.pointer.null?
        CDriverClient.read_option("ConnectionGetOption") do |buffer, length, err|
          fn.call(pointerof(@c_conn), CDriverClient.c_string(key, "option name"), buffer, length, err)
        end
      end

      # Autocommit mode as last set. It is enabled on new connections.
      def autocommit? : Bool
        @autocommit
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
        client.reader(c_stream)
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
            tt.each { |s| ptrs << CDriverClient.c_string(s, "table_types") }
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
          CDriverClient.c_string(catalog, "catalog"),
          CDriverClient.c_string(db_schema, "db_schema"),
          CDriverClient.c_string(table_name, "table_name"),
          types_c_ptr,
          CDriverClient.c_string(column_name, "column_name"),
          pointerof(c_stream),
          pointerof(err),
        )
        _ = type_ptrs
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetObjects")
        client.reader(c_stream)
      end

      # Fetches statistics via C ABI `ConnectionGetStatistics`, which ADBC 1.0.0 drivers lack.
      def get_statistics(
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        approximate : Bool = false,
      ) : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_get_statistics
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetStatistics") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(
          pointerof(@c_conn),
          CDriverClient.c_string(catalog, "catalog"),
          CDriverClient.c_string(db_schema, "db_schema"),
          CDriverClient.c_string(table_name, "table_name"),
          approximate ? 1_u8 : 0_u8,
          pointerof(c_stream),
          pointerof(err),
        )
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetStatistics")
        client.reader(c_stream)
      end

      # Fetches the names of driver-specific statistics via C ABI `ConnectionGetStatisticNames`.
      def get_statistic_names : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_get_statistic_names
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetStatisticNames") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(c_stream), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetStatisticNames")
        client.reader(c_stream)
      end

      def get_table_types : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_get_table_types
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetTableTypes") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(c_stream), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionGetTableTypes")
        client.reader(c_stream)
      end

      def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
        ensure_open!
        fn = client.driver.connection_get_table_schema
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionGetTableSchema") if fn.pointer.null?
        c_schema = Arrow::ArrowCABI::ArrowSchema.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(
          pointerof(@c_conn),
          CDriverClient.c_string(catalog, "catalog"),
          CDriverClient.c_string(db_schema, "db_schema"),
          CDriverClient.c_string(table_name, "table_name"),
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

      # Reads a partition of a result, as returned by `CStatement#execute_partitions`, via C ABI
      # `ConnectionReadPartition`.
      def read_partition(partition : Bytes) : Arrow::BatchStream
        ensure_open!
        fn = client.driver.connection_read_partition
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionReadPartition") if fn.pointer.null?
        c_stream = Arrow::ArrowCABI::ArrowArrayStream.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), partition.to_unsafe, LibC::SizeT.new(partition.size), pointerof(c_stream), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionReadPartition")
        client.reader(c_stream)
      end

      # Cancels the metadata request in progress via ADBC 1.1.0 `ConnectionCancel`.
      def cancel : Nil
        ensure_open!
        fn = client.driver.connection_cancel if client.version >= ADBC_VERSION_1_1_0
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement ConnectionCancel") if fn.nil? || fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_conn), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "ConnectionCancel")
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
        rc = fn.call(pointerof(@c_stmt), CDriverClient.c_string(key, "option name"), CDriverClient.c_string(value, "option value"), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementSetOption")
      end

      # Returns the value of an option via ADBC 1.1.0 `StatementGetOption`.
      def get_option(key : String) : String?
        ensure_open!
        return nil unless @connection.client.version >= ADBC_VERSION_1_1_0
        fn = @connection.client.driver.statement_get_option
        return nil if fn.pointer.null?
        CDriverClient.read_option("StatementGetOption") do |buffer, length, err|
          fn.call(pointerof(@c_stmt), CDriverClient.c_string(key, "option name"), buffer, length, err)
        end
      end

      # Sets a serialized Substrait plan as the query via C ABI `StatementSetSubstraitPlan`.
      def substrait_plan=(plan : Bytes) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_set_substrait_plan
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementSetSubstraitPlan") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), plan.to_unsafe, LibC::SizeT.new(plan.size), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementSetSubstraitPlan")
      end

      # Returns the schema of the parameters of a prepared statement via C ABI
      # `StatementGetParameterSchema`.
      def parameter_schema : Arrow::Schema
        ensure_open!
        fn = @connection.client.driver.statement_get_parameter_schema
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementGetParameterSchema") if fn.pointer.null?
        c_schema = Arrow::ArrowCABI::ArrowSchema.new
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_schema), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementGetParameterSchema")
        begin
          Arrow::CDataInterface.import_schema(pointerof(c_schema))
        ensure
          Arrow::CDataInterface.release_schema(pointerof(c_schema))
        end
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        fn = @connection.client.driver.statement_set_sql_query
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementSetSqlQuery") if fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), CDriverClient.c_string(sql, "query"), pointerof(err))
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
        reader = @connection.client.reader(c_stream)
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

      # Executes the query without fetching its result, and returns descriptors of the partitions
      # which any connection to the same database can read, via C ABI `StatementExecutePartitions`.
      def execute_partitions : PartitionedResult
        ensure_open!
        fn = @connection.client.driver.statement_execute_partitions
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementExecutePartitions") if fn.pointer.null?
        c_schema = Arrow::ArrowCABI::ArrowSchema.new
        c_partitions = AdbcCABI::CAdbcPartitions.new
        rows_affected = -1_i64
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(c_schema), pointerof(c_partitions), pointerof(rows_affected), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementExecutePartitions")
        begin
          partitions = Array.new(c_partitions.num_partitions.to_i32) do |index|
            Bytes.new(c_partitions.partitions[index], c_partitions.partition_lengths[index].to_i32).dup
          end
          # Drivers may leave the schema out if they do not know it
          schema = c_schema.release.pointer.null? ? Arrow::Schema.new([] of Arrow::Field) : Arrow::CDataInterface.import_schema(pointerof(c_schema))
          PartitionedResult.new(schema, partitions, rows_affected)
        ensure
          Arrow::CDataInterface.release_schema(pointerof(c_schema))
          c_partitions.release.call(pointerof(c_partitions)) unless c_partitions.release.pointer.null?
        end
      end

      # Cancels the execution in progress, or the stream of its result, via ADBC 1.1.0
      # `StatementCancel`. Unlike other methods, it is meant to be called concurrently with them.
      def cancel : Nil
        ensure_open!
        fn = @connection.client.driver.statement_cancel if @connection.client.version >= ADBC_VERSION_1_1_0
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Driver does not implement StatementCancel") if fn.nil? || fn.pointer.null?
        err = AdbcCABI::CAdbcError.new
        rc = fn.call(pointerof(@c_stmt), pointerof(err))
        CDriverClient.check_status!(rc, pointerof(err), "StatementCancel")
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
