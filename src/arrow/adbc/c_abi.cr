require "sync"
require "arrow-ffi"
require "./status"
require "./driver"
require "./flight_sql_driver"

module Arrow
  module ADBC
    # Official Apache Arrow ADBC 1.1.0 C ABI struct definitions matching `adbc.h` v1.0.0 & v1.1.0.
    lib AdbcCABI
      # ADBC 1.0.0 C ABI version constant (`1_000_000`).
      ADBC_VERSION_1_0_0 = 1_000_000_i32
      # ADBC 1.1.0 C ABI version constant (`1_001_000`).
      ADBC_VERSION_1_1_0 = 1_001_000_i32
      # Sentinel `vendor_code` indicating extended ADBC 1.1.0 error details are populated.
      ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA = -2147483648_i32

      # Key-value error detail entry (`struct AdbcErrorDetail` in `adbc.h` v1.1.0).
      struct CAdbcErrorDetail
        key : LibC::Char*
        value : UInt8*
        value_length : LibC::SizeT
      end

      # Exact C layout of `struct AdbcError` in `adbc.h` v1.1.0.
      # First 4 fields match v1.0.0; `private_data` & `private_driver` were appended in v1.1.0.
      struct CAdbcError
        message : LibC::Char*
        vendor_code : Int32
        sqlstate : StaticArray(UInt8, 5)
        release : (CAdbcError* -> Void)
        private_data : Void*
        private_driver : Void*
      end

      # Opaque C ABI database handle (`struct AdbcDatabase`).
      struct CAdbcDatabase
        private_data : Void*
        private_driver : CAdbcDriver*
      end

      # Opaque C ABI connection handle (`struct AdbcConnection`).
      struct CAdbcConnection
        private_data : Void*
        private_driver : CAdbcDriver*
      end

      # Opaque C ABI statement handle (`struct AdbcStatement`).
      struct CAdbcStatement
        private_data : Void*
        private_driver : CAdbcDriver*
      end

      # Partition descriptors returned by `statement_execute_partitions` (`struct AdbcPartitions`).
      struct CAdbcPartitions
        num_partitions : LibC::SizeT
        partitions : UInt8**
        partition_lengths : LibC::SizeT*
        private_data : Void*
        release : (CAdbcPartitions* -> Void)
      end

      # ADBC 1.0.0 driver function table (exact 29-field prefix of `CAdbcDriver`).
      struct CAdbcDriver100
        private_data : Void*
        private_manager : Void*
        release : (CAdbcDriver*, CAdbcError* -> UInt8)

        database_init : (CAdbcDatabase*, CAdbcError* -> UInt8)
        database_new : (CAdbcDatabase*, CAdbcError* -> UInt8)
        database_set_option : (CAdbcDatabase*, LibC::Char*, LibC::Char*, CAdbcError* -> UInt8)
        database_release : (CAdbcDatabase*, CAdbcError* -> UInt8)

        connection_commit : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_get_info : (CAdbcConnection*, UInt32*, LibC::SizeT, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_get_objects : (CAdbcConnection*, LibC::Int, LibC::Char*, LibC::Char*, LibC::Char*, LibC::Char**, LibC::Char*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_get_table_schema : (CAdbcConnection*, LibC::Char*, LibC::Char*, LibC::Char*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        connection_get_table_types : (CAdbcConnection*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_init : (CAdbcConnection*, CAdbcDatabase*, CAdbcError* -> UInt8)
        connection_new : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_set_option : (CAdbcConnection*, LibC::Char*, LibC::Char*, CAdbcError* -> UInt8)
        connection_read_partition : (CAdbcConnection*, UInt8*, LibC::SizeT, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_release : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_rollback : (CAdbcConnection*, CAdbcError* -> UInt8)

        statement_bind : (CAdbcStatement*, Arrow::ArrowCABI::ArrowArray*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        statement_bind_stream : (CAdbcStatement*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        statement_execute_query : (CAdbcStatement*, Arrow::ArrowCABI::ArrowArrayStream*, Int64*, CAdbcError* -> UInt8)
        statement_execute_partitions : (CAdbcStatement*, Arrow::ArrowCABI::ArrowSchema*, CAdbcPartitions*, Int64*, CAdbcError* -> UInt8)
        statement_get_parameter_schema : (CAdbcStatement*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        statement_new : (CAdbcConnection*, CAdbcStatement*, CAdbcError* -> UInt8)
        statement_prepare : (CAdbcStatement*, CAdbcError* -> UInt8)
        statement_release : (CAdbcStatement*, CAdbcError* -> UInt8)
        statement_set_option : (CAdbcStatement*, LibC::Char*, LibC::Char*, CAdbcError* -> UInt8)
        statement_set_sql_query : (CAdbcStatement*, LibC::Char*, CAdbcError* -> UInt8)
        statement_set_substrait_plan : (CAdbcStatement*, UInt8*, LibC::SizeT, CAdbcError* -> UInt8)
      end

      # Full ADBC 1.1.0 driver function pointer table (`struct AdbcDriver` in `adbc.h` v1.1.0).
      struct CAdbcDriver
        private_data : Void*
        private_manager : Void*
        release : (CAdbcDriver*, CAdbcError* -> UInt8)

        database_init : (CAdbcDatabase*, CAdbcError* -> UInt8)
        database_new : (CAdbcDatabase*, CAdbcError* -> UInt8)
        database_set_option : (CAdbcDatabase*, LibC::Char*, LibC::Char*, CAdbcError* -> UInt8)
        database_release : (CAdbcDatabase*, CAdbcError* -> UInt8)

        connection_commit : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_get_info : (CAdbcConnection*, UInt32*, LibC::SizeT, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_get_objects : (CAdbcConnection*, LibC::Int, LibC::Char*, LibC::Char*, LibC::Char*, LibC::Char**, LibC::Char*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_get_table_schema : (CAdbcConnection*, LibC::Char*, LibC::Char*, LibC::Char*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        connection_get_table_types : (CAdbcConnection*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_init : (CAdbcConnection*, CAdbcDatabase*, CAdbcError* -> UInt8)
        connection_new : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_set_option : (CAdbcConnection*, LibC::Char*, LibC::Char*, CAdbcError* -> UInt8)
        connection_read_partition : (CAdbcConnection*, UInt8*, LibC::SizeT, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_release : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_rollback : (CAdbcConnection*, CAdbcError* -> UInt8)

        statement_bind : (CAdbcStatement*, Arrow::ArrowCABI::ArrowArray*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        statement_bind_stream : (CAdbcStatement*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        statement_execute_query : (CAdbcStatement*, Arrow::ArrowCABI::ArrowArrayStream*, Int64*, CAdbcError* -> UInt8)
        statement_execute_partitions : (CAdbcStatement*, Arrow::ArrowCABI::ArrowSchema*, CAdbcPartitions*, Int64*, CAdbcError* -> UInt8)
        statement_get_parameter_schema : (CAdbcStatement*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        statement_new : (CAdbcConnection*, CAdbcStatement*, CAdbcError* -> UInt8)
        statement_prepare : (CAdbcStatement*, CAdbcError* -> UInt8)
        statement_release : (CAdbcStatement*, CAdbcError* -> UInt8)
        statement_set_option : (CAdbcStatement*, LibC::Char*, LibC::Char*, CAdbcError* -> UInt8)
        statement_set_sql_query : (CAdbcStatement*, LibC::Char*, CAdbcError* -> UInt8)
        statement_set_substrait_plan : (CAdbcStatement*, UInt8*, LibC::SizeT, CAdbcError* -> UInt8)

        # ADBC 1.1.0 extensions
        error_get_detail_count : (CAdbcError* -> LibC::Int)
        error_get_detail : (CAdbcError*, LibC::Int -> CAdbcErrorDetail)
        error_from_array_stream : (Arrow::ArrowCABI::ArrowArrayStream*, UInt8* -> CAdbcError*)

        database_get_option : (CAdbcDatabase*, LibC::Char*, LibC::Char*, LibC::SizeT*, CAdbcError* -> UInt8)
        database_get_option_bytes : (CAdbcDatabase*, LibC::Char*, UInt8*, LibC::SizeT*, CAdbcError* -> UInt8)
        database_get_option_double : (CAdbcDatabase*, LibC::Char*, Float64*, CAdbcError* -> UInt8)
        database_get_option_int : (CAdbcDatabase*, LibC::Char*, Int64*, CAdbcError* -> UInt8)
        database_set_option_bytes : (CAdbcDatabase*, LibC::Char*, UInt8*, LibC::SizeT, CAdbcError* -> UInt8)
        database_set_option_double : (CAdbcDatabase*, LibC::Char*, Float64, CAdbcError* -> UInt8)
        database_set_option_int : (CAdbcDatabase*, LibC::Char*, Int64, CAdbcError* -> UInt8)

        connection_cancel : (CAdbcConnection*, CAdbcError* -> UInt8)
        connection_get_option : (CAdbcConnection*, LibC::Char*, LibC::Char*, LibC::SizeT*, CAdbcError* -> UInt8)
        connection_get_option_bytes : (CAdbcConnection*, LibC::Char*, UInt8*, LibC::SizeT*, CAdbcError* -> UInt8)
        connection_get_option_double : (CAdbcConnection*, LibC::Char*, Float64*, CAdbcError* -> UInt8)
        connection_get_option_int : (CAdbcConnection*, LibC::Char*, Int64*, CAdbcError* -> UInt8)
        connection_get_statistics : (CAdbcConnection*, LibC::Char*, LibC::Char*, LibC::Char*, UInt8, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_get_statistic_names : (CAdbcConnection*, Arrow::ArrowCABI::ArrowArrayStream*, CAdbcError* -> UInt8)
        connection_set_option_bytes : (CAdbcConnection*, LibC::Char*, UInt8*, LibC::SizeT, CAdbcError* -> UInt8)
        connection_set_option_double : (CAdbcConnection*, LibC::Char*, Float64, CAdbcError* -> UInt8)
        connection_set_option_int : (CAdbcConnection*, LibC::Char*, Int64, CAdbcError* -> UInt8)

        statement_cancel : (CAdbcStatement*, CAdbcError* -> UInt8)
        statement_execute_schema : (CAdbcStatement*, Arrow::ArrowCABI::ArrowSchema*, CAdbcError* -> UInt8)
        statement_get_option : (CAdbcStatement*, LibC::Char*, LibC::Char*, LibC::SizeT*, CAdbcError* -> UInt8)
        statement_get_option_bytes : (CAdbcStatement*, LibC::Char*, UInt8*, LibC::SizeT*, CAdbcError* -> UInt8)
        statement_get_option_double : (CAdbcStatement*, LibC::Char*, Float64*, CAdbcError* -> UInt8)
        statement_get_option_int : (CAdbcStatement*, LibC::Char*, Int64*, CAdbcError* -> UInt8)
        statement_set_option_bytes : (CAdbcStatement*, LibC::Char*, UInt8*, LibC::SizeT, CAdbcError* -> UInt8)
        statement_set_option_double : (CAdbcStatement*, LibC::Char*, Float64, CAdbcError* -> UInt8)
        statement_set_option_int : (CAdbcStatement*, LibC::Char*, Int64, CAdbcError* -> UInt8)
      end

      # Function pointer signature for ADBC driver entrypoints (`AdbcDriverInitFunc`).
      alias AdbcDriverInitFunc = (Int32, Void*, CAdbcError* -> UInt8)
    end

    # Pluggable bridge exposing any registered `Arrow::ADBC::Driver` (with
    # `FlightSqlDriver` registered natively as `"flight_sql"` and default) over
    # the official ADBC 1.1.0 C ABI (`CAdbcDriver`), with thread-safe handle
    # pinning and zero-copy Arrow C Data & C Stream Interface interchange.
    #
    # ```
    # Arrow::ADBC::AdbcDriverBridge.register_driver("custom", MyDriver.new)
    # client = Arrow::ADBC::CDriverClient.for_driver("custom")
    # client.close
    # ```
    module AdbcDriverBridge
      extend self

      # Registry name for the built-in `FlightSqlDriver` (`"flight_sql"`).
      FLIGHT_SQL_DRIVER_NAME = "flight_sql"

      @@mutex = Sync::RWLock.new
      @@next_id = Atomic(UInt64).new(1_u64)
      @@registered_drivers = {
        FLIGHT_SQL_DRIVER_NAME => -> : Database { FlightSqlDatabase.new },
      } of String => Proc(Database)
      @@default_driver_name : String = FLIGHT_SQL_DRIVER_NAME
      @@driver_factories = {} of UInt64 => Proc(Database)
      @@databases = {} of UInt64 => Database
      @@connections = {} of UInt64 => Connection
      @@statements = {} of UInt64 => Statement

      # Registers a custom `Database` factory under `name` for C ABI dispatch.
      def register_driver(name : String, &factory : -> Database) : Nil
        @@mutex.write { @@registered_drivers[name] = factory }
      end

      # Registers an `Arrow::ADBC::Driver` instance under `name` for C ABI dispatch.
      def register_driver(name : String, driver : Driver) : Nil
        @@mutex.write { @@registered_drivers[name] = -> : Database { driver.new_database } }
      end

      # Unregisters the driver named `name`, returning `true` if one was removed.
      def unregister_driver(name : String) : Bool
        @@mutex.write { @@registered_drivers.delete(name) != nil }
      end

      # Returns the default driver name used by `#init_driver` when `driver_name` is `nil`.
      def default_driver_name : String
        @@mutex.read { @@default_driver_name }
      end

      # Sets the default driver name used by `#init_driver` when `driver_name` is `nil`.
      def default_driver_name=(name : String) : Nil
        @@mutex.write { @@default_driver_name = name }
      end

      # Returns the total number of currently pinned database, connection, and statement handles.
      def live_handles : Int32
        @@mutex.read { @@databases.size + @@connections.size + @@statements.size }
      end

      # Returns the number of currently active C ABI driver instances.
      def live_drivers : Int32
        @@mutex.read { @@driver_factories.size }
      end

      # Populates `raw_driver` (`CAdbcDriver100*` for 1.0.0 or `CAdbcDriver*` for 1.1.0)
      # with ADBC C ABI function pointers backed by `driver_name` (or the registered
      # default driver, `"flight_sql"`).
      def init_driver(
        version : Int32,
        raw_driver : Void*,
        err : AdbcCABI::CAdbcError*,
        driver_name : String? = nil,
      ) : StatusCode
        if raw_driver.null?
          return set_error(err, StatusCode::INVALID_ARGUMENT, "raw_driver pointer must not be NULL")
        end

        unless version == AdbcCABI::ADBC_VERSION_1_0_0 || version == AdbcCABI::ADBC_VERSION_1_1_0
          return set_error(err, StatusCode::NOT_IMPLEMENTED, "Unsupported ADBC version: #{version}")
        end

        target_name = driver_name || @@mutex.read { @@default_driver_name }
        factory = @@mutex.read { @@registered_drivers[target_name]? }
        unless factory
          return set_error(err, StatusCode::NOT_FOUND, "ADBC driver #{target_name.inspect} is not registered")
        end

        init_driver_with_factory(version, raw_driver, err, factory)
      end

      # Populates `raw_driver` with the built-in `FlightSqlDriver` (`"flight_sql"`).
      def init_flight_sql_driver(
        version : Int32,
        raw_driver : Void*,
        err : AdbcCABI::CAdbcError*,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : StatusCode
        init_driver_with_factory(version, raw_driver, err, -> : Database { FlightSqlDatabase.new(pool: pool) })
      end

      # Populates `raw_driver` with an arbitrary `Database` factory block.
      def init_driver_with_factory(
        version : Int32,
        raw_driver : Void*,
        err : AdbcCABI::CAdbcError*,
        factory : Proc(Database),
      ) : StatusCode
        if raw_driver.null?
          return set_error(err, StatusCode::INVALID_ARGUMENT, "raw_driver pointer must not be NULL")
        end

        unless version == AdbcCABI::ADBC_VERSION_1_0_0 || version == AdbcCABI::ADBC_VERSION_1_1_0
          return set_error(err, StatusCode::NOT_IMPLEMENTED, "Unsupported ADBC version: #{version}")
        end

        byte_size = version == AdbcCABI::ADBC_VERSION_1_0_0 ? sizeof(AdbcCABI::CAdbcDriver100) : sizeof(AdbcCABI::CAdbcDriver)
        Arrow::AlignedLibC.memset(raw_driver, 0, byte_size.to_u64)

        factory_id = @@next_id.add(1_u64)
        @@mutex.write { @@driver_factories[factory_id] = factory }

        d100 = raw_driver.as(AdbcCABI::CAdbcDriver100*)
        d100.value.private_data = Pointer(Void).new(factory_id)
        d100.value.release = ->(drv : AdbcCABI::CAdbcDriver*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.driver_release(drv, e)
        }

        d100.value.database_new = ->(db : AdbcCABI::CAdbcDatabase*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.database_new(db, e)
        }
        d100.value.database_set_option = ->(db : AdbcCABI::CAdbcDatabase*, k : LibC::Char*, v : LibC::Char*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.database_set_option(db, k, v, e)
        }
        d100.value.database_init = ->(db : AdbcCABI::CAdbcDatabase*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.database_init(db, e)
        }
        d100.value.database_release = ->(db : AdbcCABI::CAdbcDatabase*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.database_release(db, e)
        }

        d100.value.connection_new = ->(conn : AdbcCABI::CAdbcConnection*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_new(conn, e)
        }
        d100.value.connection_set_option = ->(conn : AdbcCABI::CAdbcConnection*, k : LibC::Char*, v : LibC::Char*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_set_option(conn, k, v, e)
        }
        d100.value.connection_init = ->(conn : AdbcCABI::CAdbcConnection*, db : AdbcCABI::CAdbcDatabase*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_init(conn, db, e)
        }
        d100.value.connection_get_info = ->(conn : AdbcCABI::CAdbcConnection*, codes : UInt32*, len : LibC::SizeT, out_s : Arrow::ArrowCABI::ArrowArrayStream*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_get_info(conn, codes, len, out_s, e)
        }
        d100.value.connection_get_objects = ->(conn : AdbcCABI::CAdbcConnection*, depth : LibC::Int, cat : LibC::Char*, sch : LibC::Char*, tbl : LibC::Char*, types : LibC::Char**, col : LibC::Char*, out_s : Arrow::ArrowCABI::ArrowArrayStream*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_get_objects(conn, depth, cat, sch, tbl, types, col, out_s, e)
        }
        d100.value.connection_get_table_types = ->(conn : AdbcCABI::CAdbcConnection*, out_s : Arrow::ArrowCABI::ArrowArrayStream*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_get_table_types(conn, out_s, e)
        }
        d100.value.connection_get_table_schema = ->(conn : AdbcCABI::CAdbcConnection*, cat : LibC::Char*, sch : LibC::Char*, tbl : LibC::Char*, out_sch : Arrow::ArrowCABI::ArrowSchema*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_get_table_schema(conn, cat, sch, tbl, out_sch, e)
        }
        d100.value.connection_commit = ->(conn : AdbcCABI::CAdbcConnection*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_commit(conn, e)
        }
        d100.value.connection_rollback = ->(conn : AdbcCABI::CAdbcConnection*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_rollback(conn, e)
        }
        d100.value.connection_release = ->(conn : AdbcCABI::CAdbcConnection*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.connection_release(conn, e)
        }

        d100.value.statement_new = ->(conn : AdbcCABI::CAdbcConnection*, stmt : AdbcCABI::CAdbcStatement*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_new(conn, stmt, e)
        }
        d100.value.statement_set_option = ->(stmt : AdbcCABI::CAdbcStatement*, k : LibC::Char*, v : LibC::Char*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_set_option(stmt, k, v, e)
        }
        d100.value.statement_set_sql_query = ->(stmt : AdbcCABI::CAdbcStatement*, q : LibC::Char*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_set_sql_query(stmt, q, e)
        }
        d100.value.statement_prepare = ->(stmt : AdbcCABI::CAdbcStatement*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_prepare(stmt, e)
        }
        d100.value.statement_bind = ->(stmt : AdbcCABI::CAdbcStatement*, vals : Arrow::ArrowCABI::ArrowArray*, sch : Arrow::ArrowCABI::ArrowSchema*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_bind(stmt, vals, sch, e)
        }
        d100.value.statement_bind_stream = ->(stmt : AdbcCABI::CAdbcStatement*, stream : Arrow::ArrowCABI::ArrowArrayStream*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_bind_stream(stmt, stream, e)
        }
        d100.value.statement_get_parameter_schema = ->(stmt : AdbcCABI::CAdbcStatement*, out_sch : Arrow::ArrowCABI::ArrowSchema*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_get_parameter_schema(stmt, out_sch, e)
        }
        d100.value.statement_execute_query = ->(stmt : AdbcCABI::CAdbcStatement*, out_s : Arrow::ArrowCABI::ArrowArrayStream*, rows : Int64*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_execute_query(stmt, out_s, rows, e)
        }
        d100.value.statement_release = ->(stmt : AdbcCABI::CAdbcStatement*, e : AdbcCABI::CAdbcError*) {
          AdbcDriverBridge.statement_release(stmt, e)
        }

        if version == AdbcCABI::ADBC_VERSION_1_1_0
          d110 = raw_driver.as(AdbcCABI::CAdbcDriver*)
          d110.value.error_get_detail_count = ->(_e : AdbcCABI::CAdbcError*) { 0_i32 }
          d110.value.database_get_option = ->(db : AdbcCABI::CAdbcDatabase*, k : LibC::Char*, v : LibC::Char*, len : LibC::SizeT*, e : AdbcCABI::CAdbcError*) {
            AdbcDriverBridge.database_get_option(db, k, v, len, e)
          }
          d110.value.connection_get_option = ->(conn : AdbcCABI::CAdbcConnection*, k : LibC::Char*, v : LibC::Char*, len : LibC::SizeT*, e : AdbcCABI::CAdbcError*) {
            AdbcDriverBridge.connection_get_option(conn, k, v, len, e)
          }
          d110.value.statement_execute_schema = ->(stmt : AdbcCABI::CAdbcStatement*, out_sch : Arrow::ArrowCABI::ArrowSchema*, e : AdbcCABI::CAdbcError*) {
            AdbcDriverBridge.statement_execute_schema(stmt, out_sch, e)
          }
          d110.value.statement_get_option = ->(stmt : AdbcCABI::CAdbcStatement*, k : LibC::Char*, v : LibC::Char*, len : LibC::SizeT*, e : AdbcCABI::CAdbcError*) {
            AdbcDriverBridge.statement_get_option(stmt, k, v, len, e)
          }
        end

        StatusCode::OK
      end

      # ------------------------------------------------------------------
      # Driver / Database / Connection / Statement C ABI Callbacks
      # ------------------------------------------------------------------

      # :nodoc:
      protected def driver_release(drv : AdbcCABI::CAdbcDriver*, _err : AdbcCABI::CAdbcError*) : UInt8
        unless drv.null?
          unless drv.value.private_data.null?
            fid = drv.value.private_data.address
            @@mutex.write { @@driver_factories.delete(fid) }
          end
          drv.value.private_data = Pointer(Void).null
          drv.value.release = Proc(AdbcCABI::CAdbcDriver*, AdbcCABI::CAdbcError*, UInt8).new(Pointer(Void).null, Pointer(Void).null)
        end
        StatusCode::OK.value
      end

      # :nodoc:
      protected def database_new(db : AdbcCABI::CAdbcDatabase*, err : AdbcCABI::CAdbcError*) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcDatabase* must not be NULL").value if db.null?

        factory : Proc(Database)? = nil
        drv_ptr = db.value.private_driver
        if !drv_ptr.null? && !drv_ptr.value.private_data.null?
          fid = drv_ptr.value.private_data.address
          factory = @@mutex.read { @@driver_factories[fid]? }
        end
        factory ||= @@mutex.read { @@registered_drivers[@@default_driver_name]? }
        unless factory
          return set_error(err, StatusCode::INVALID_STATE, "No ADBC driver factory registered").value
        end

        handle = factory.call
        id = register_database(handle)
        db.value.private_data = Pointer(Void).new(id)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def database_set_option(
        db : AdbcCABI::CAdbcDatabase*,
        key : LibC::Char*,
        value : LibC::Char*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option key must not be NULL").value if key.null?
        handle = lookup_database(db) || return set_error(err, StatusCode::INVALID_STATE, "Database not initialized").value
        k = String.new(key)
        v = value.null? ? "" : String.new(value)
        handle.set_option(k, v)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def database_get_option(
        db : AdbcCABI::CAdbcDatabase*,
        key : LibC::Char*,
        value : LibC::Char*,
        length : LibC::SizeT*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option key and length must not be NULL").value if key.null? || length.null?
        handle = lookup_database(db) || return set_error(err, StatusCode::INVALID_STATE, "Database not initialized").value
        val = handle.get_option(String.new(key))
        return set_error(err, StatusCode::NOT_FOUND, "Database option not found").value unless val
        write_c_option_string(val, value, length)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def database_init(db : AdbcCABI::CAdbcDatabase*, err : AdbcCABI::CAdbcError*) : UInt8
        handle = lookup_database(db) || return set_error(err, StatusCode::INVALID_STATE, "Database not allocated via DatabaseNew").value
        handle.init!
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def database_release(db : AdbcCABI::CAdbcDatabase*, err : AdbcCABI::CAdbcError*) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcDatabase* must not be NULL").value if db.null?
        return StatusCode::OK.value if db.value.private_data.null?
        id = db.value.private_data.address
        handle = @@mutex.write { @@databases.delete(id) }
        db.value.private_data = Pointer(Void).null
        handle.try(&.close)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_new(conn : AdbcCABI::CAdbcConnection*, err : AdbcCABI::CAdbcError*) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcConnection* must not be NULL").value if conn.null?
        conn.value.private_data = Pointer(Void).null
        StatusCode::OK.value
      end

      # :nodoc:
      protected def connection_set_option(
        conn : AdbcCABI::CAdbcConnection*,
        key : LibC::Char*,
        value : LibC::Char*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option key must not be NULL").value if key.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        handle.set_option(String.new(key), value.null? ? "" : String.new(value))
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_option(
        conn : AdbcCABI::CAdbcConnection*,
        key : LibC::Char*,
        value : LibC::Char*,
        length : LibC::SizeT*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option key and length must not be NULL").value if key.null? || length.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        val = handle.get_option(String.new(key))
        return set_error(err, StatusCode::NOT_FOUND, "Connection option not found").value unless val
        write_c_option_string(val, value, length)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_init(
        conn : AdbcCABI::CAdbcConnection*,
        db : AdbcCABI::CAdbcDatabase*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcConnection* must not be NULL").value if conn.null?
        db_handle = lookup_database(db) || return set_error(err, StatusCode::INVALID_STATE, "Database not initialized").value
        c_handle = db_handle.connect
        id = register_connection(c_handle)
        conn.value.private_data = Pointer(Void).new(id)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_info(
        conn : AdbcCABI::CAdbcConnection*,
        info_codes : UInt32*,
        info_codes_length : LibC::SizeT,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_stream must not be NULL").value if out_stream.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        codes : Array(UInt32)? = if !info_codes.null? && info_codes_length > 0
          Array(UInt32).new(info_codes_length.to_i32) { |i| info_codes[i] }
        else
          nil
        end
        stream = handle.get_info(codes)
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_objects(
        conn : AdbcCABI::CAdbcConnection*,
        depth : LibC::Int,
        catalog : LibC::Char*,
        db_schema : LibC::Char*,
        table_name : LibC::Char*,
        table_type : LibC::Char**,
        column_name : LibC::Char*,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_stream must not be NULL").value if out_stream.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value

        obj_depth = ObjectDepth.from_value?(depth.to_i32) || begin
          return set_error(err, StatusCode::INVALID_ARGUMENT, "Invalid object depth: #{depth}").value
        end

        types : Array(String)? = nil
        unless table_type.null?
          list = [] of String
          i = 0
          loop do
            ptr = table_type[i]
            break if ptr.null?
            list << String.new(ptr)
            i += 1
          end
          types = list unless list.empty?
        end

        stream = handle.get_objects(
          depth: obj_depth,
          catalog: catalog.null? ? nil : String.new(catalog),
          db_schema: db_schema.null? ? nil : String.new(db_schema),
          table_name: table_name.null? ? nil : String.new(table_name),
          table_types: types,
          column_name: column_name.null? ? nil : String.new(column_name),
        )
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_table_types(
        conn : AdbcCABI::CAdbcConnection*,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_stream must not be NULL").value if out_stream.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        stream = handle.get_table_types
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_table_schema(
        conn : AdbcCABI::CAdbcConnection*,
        catalog : LibC::Char*,
        db_schema : LibC::Char*,
        table_name : LibC::Char*,
        out_schema : Arrow::ArrowCABI::ArrowSchema*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "table_name and out_schema must not be NULL").value if table_name.null? || out_schema.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        schema = handle.get_table_schema(
          catalog.null? ? nil : String.new(catalog),
          db_schema.null? ? nil : String.new(db_schema),
          String.new(table_name),
        )
        out_schema.value = Arrow::CDataInterface.export_schema(schema)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_commit(conn : AdbcCABI::CAdbcConnection*, err : AdbcCABI::CAdbcError*) : UInt8
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        handle.commit
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_rollback(conn : AdbcCABI::CAdbcConnection*, err : AdbcCABI::CAdbcError*) : UInt8
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        handle.rollback
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_release(conn : AdbcCABI::CAdbcConnection*, err : AdbcCABI::CAdbcError*) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcConnection* must not be NULL").value if conn.null?
        return StatusCode::OK.value if conn.value.private_data.null?
        id = conn.value.private_data.address
        handle = @@mutex.write { @@connections.delete(id) }
        conn.value.private_data = Pointer(Void).null
        handle.try(&.close)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_new(
        conn : AdbcCABI::CAdbcConnection*,
        stmt : AdbcCABI::CAdbcStatement*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcStatement* must not be NULL").value if stmt.null?
        c_handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        s_handle = c_handle.new_statement
        id = register_statement(s_handle)
        stmt.value.private_data = Pointer(Void).new(id)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_set_option(
        stmt : AdbcCABI::CAdbcStatement*,
        key : LibC::Char*,
        value : LibC::Char*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option key must not be NULL").value if key.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        handle.set_option(String.new(key), value.null? ? "" : String.new(value))
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_get_option(
        stmt : AdbcCABI::CAdbcStatement*,
        key : LibC::Char*,
        value : LibC::Char*,
        length : LibC::SizeT*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option key and length must not be NULL").value if key.null? || length.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        val = handle.get_option(String.new(key))
        return set_error(err, StatusCode::NOT_FOUND, "Statement option not found").value unless val
        write_c_option_string(val, value, length)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_set_sql_query(
        stmt : AdbcCABI::CAdbcStatement*,
        query : LibC::Char*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "SQL query must not be NULL").value if query.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        handle.sql_query = String.new(query)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_prepare(stmt : AdbcCABI::CAdbcStatement*, err : AdbcCABI::CAdbcError*) : UInt8
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        handle.prepare
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_bind(
        stmt : AdbcCABI::CAdbcStatement*,
        values : Arrow::ArrowCABI::ArrowArray*,
        schema : Arrow::ArrowCABI::ArrowSchema*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        begin
          if values.null? || schema.null?
            return set_error(err, StatusCode::INVALID_ARGUMENT, "values and schema must not be NULL").value
          end
          handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
          batch = Arrow::CDataInterface.import_batch(schema, values, handle.memory_pool)
          begin
            handle.bind(batch)
          ensure
            batch.release
          end
          StatusCode::OK.value
        rescue ex
          set_exception(err, ex).value
        ensure
          # Per ADBC spec, StatementBind always takes ownership of `values` and `schema`.
          Arrow::CDataInterface.release_array(values) unless values.null?
          Arrow::CDataInterface.release_schema(schema) unless schema.null?
        end
      end

      # :nodoc:
      protected def statement_bind_stream(
        stmt : AdbcCABI::CAdbcStatement*,
        stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        begin
          if stream.null?
            return set_error(err, StatusCode::INVALID_ARGUMENT, "stream must not be NULL").value
          end
          handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
          schema, batches = Arrow::CDataInterface.import_stream(stream, handle.memory_pool)
          handle.bind_stream(Arrow::ArrayBatchStream.new(schema, batches))
          StatusCode::OK.value
        rescue ex
          set_exception(err, ex).value
        ensure
          Arrow::CDataInterface.release_stream(stream) unless stream.null?
        end
      end

      # :nodoc:
      protected def statement_get_parameter_schema(
        stmt : AdbcCABI::CAdbcStatement*,
        out_schema : Arrow::ArrowCABI::ArrowSchema*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_schema must not be NULL").value if out_schema.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        out_schema.value = Arrow::CDataInterface.export_schema(handle.parameter_schema)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_execute_schema(
        stmt : AdbcCABI::CAdbcStatement*,
        out_schema : Arrow::ArrowCABI::ArrowSchema*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_schema must not be NULL").value if out_schema.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        out_schema.value = Arrow::CDataInterface.export_schema(handle.execute_schema)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_execute_query(
        stmt : AdbcCABI::CAdbcStatement*,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        rows_affected : Int64*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        if out_stream.null?
          rows = handle.execute_update
          rows_affected.value = rows unless rows_affected.null?
        else
          c_stream, rows = handle.execute_arrow_stream
          out_stream.value = c_stream
          rows_affected.value = rows unless rows_affected.null?
        end
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_release(stmt : AdbcCABI::CAdbcStatement*, err : AdbcCABI::CAdbcError*) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcStatement* must not be NULL").value if stmt.null?
        return StatusCode::OK.value if stmt.value.private_data.null?
        id = stmt.value.private_data.address
        handle = @@mutex.write { @@statements.delete(id) }
        stmt.value.private_data = Pointer(Void).null
        handle.try(&.close)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # ------------------------------------------------------------------
      # C Error Helpers
      # ------------------------------------------------------------------

      # Invokes the `release` callback on a non-null `CAdbcError` if present.
      def release_c_error(err : AdbcCABI::CAdbcError*) : Nil
        return if err.null?
        cb = err.value.release
        return if cb.pointer.null?
        cb.call(err)
      end

      # :nodoc:
      protected def release_c_error_cb(err : AdbcCABI::CAdbcError*) : Void
        return if err.null?
        unless err.value.message.null?
          Arrow::AlignedLibC.free(err.value.message.as(Void*))
          err.value.message = Pointer(LibC::Char).null
        end
        err.value.release = Proc(AdbcCABI::CAdbcError*, Void).new(Pointer(Void).null, Pointer(Void).null)
      end

      # :nodoc:
      protected def set_exception(err : AdbcCABI::CAdbcError*, ex : Exception) : StatusCode
        adbc_ex = Error.from_exception(ex)
        set_error(err, adbc_ex.status, adbc_ex.message || adbc_ex.class.name, adbc_ex.vendor_code, adbc_ex.sqlstate)
      end

      # :nodoc:
      protected def set_error(
        err : AdbcCABI::CAdbcError*,
        status : StatusCode,
        message : String,
        vendor_code : Int32 = 0_i32,
        sqlstate : StaticArray(UInt8, 5)? = nil,
      ) : StatusCode
        unless err.null?
          release_c_error(err)
          err.value.message = dup_cstr(message)
          err.value.vendor_code = vendor_code
          err.value.sqlstate = sqlstate || StaticArray(UInt8, 5).new(0_u8)
          err.value.release = ->(e : AdbcCABI::CAdbcError*) { AdbcDriverBridge.release_c_error_cb(e) }
        end
        status
      end

      private def register_database(db : Database) : UInt64
        id = @@next_id.add(1_u64)
        @@mutex.write { @@databases[id] = db }
        id
      end

      private def register_connection(conn : Connection) : UInt64
        id = @@next_id.add(1_u64)
        @@mutex.write { @@connections[id] = conn }
        id
      end

      private def register_statement(stmt : Statement) : UInt64
        id = @@next_id.add(1_u64)
        @@mutex.write { @@statements[id] = stmt }
        id
      end

      private def lookup_database(db : AdbcCABI::CAdbcDatabase*) : Database?
        return nil if db.null? || db.value.private_data.null?
        id = db.value.private_data.address
        @@mutex.read { @@databases[id]? }
      end

      private def lookup_connection(conn : AdbcCABI::CAdbcConnection*) : Connection?
        return nil if conn.null? || conn.value.private_data.null?
        id = conn.value.private_data.address
        @@mutex.read { @@connections[id]? }
      end

      private def lookup_statement(stmt : AdbcCABI::CAdbcStatement*) : Statement?
        return nil if stmt.null? || stmt.value.private_data.null?
        id = stmt.value.private_data.address
        @@mutex.read { @@statements[id]? }
      end

      private def dup_cstr(str : String) : LibC::Char*
        sz = str.bytesize + 1
        raw = LibC.malloc(LibC::SizeT.new(sz))
        return Pointer(LibC::Char).null if raw.null?
        ptr = raw.as(Pointer(UInt8))
        Intrinsics.memcpy(ptr.as(Void*), str.to_unsafe.as(Void*), str.bytesize.to_u64, false) if str.bytesize > 0
        ptr[str.bytesize] = 0_u8
        ptr.as(LibC::Char*)
      end

      private def write_c_option_string(val : String, out_buf : LibC::Char*, length : LibC::SizeT*) : Nil
        needed = (val.bytesize + 1).to_u64
        avail = length.value
        length.value = needed
        if !out_buf.null? && avail >= needed
          Arrow::AlignedLibC.memcpy(out_buf.as(Void*), val.to_unsafe.as(Void*), val.bytesize.to_u64) if val.bytesize > 0
          out_buf[val.bytesize] = 0_u8
        end
      end
    end
  end
end

# Exported C ABI entry point matching `AdbcDriverInitFunc` (`adbc.h` v1.1.0).
# Compile with `-Darrow_adbc_export` when building a shared library so
# external C/Python/Rust/Go ADBC driver managers can `dlopen` it and invoke
# `arrow_adbc_driver_init(ADBC_VERSION_1_1_0, &driver, &error)`.
{% if flag?(:arrow_adbc_export) %}
  fun arrow_adbc_driver_init(
    version : Int32,
    raw_driver : Void*,
    err : Arrow::ADBC::AdbcCABI::CAdbcError*,
  ) : UInt8
    Arrow::ADBC::AdbcDriverBridge.init_driver(version, raw_driver, err).value
  end
{% end %}
