require "sync"
require "arrow-ffi"
require "./status"
require "./adbc_h"
require "./foreign_calls"
require "./stream_bridge"
require "./driver"
require "./flight_sql_driver"

module Arrow
  module ADBC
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
      # Options of connections between `ConnectionNew` and `ConnectionInit`
      @@pending_connections = {} of UInt64 => Hash(String, String)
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
        @@mutex.read { @@databases.size + @@connections.size + @@pending_connections.size + @@statements.size }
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

        # Threads which Crystal did not create may call the driver, too
        ForeignCalls.start

        d100 = raw_driver.as(AdbcCABI::CAdbcDriver100*)
        d100.value.private_data = Pointer(Void).new(factory_id)
        expose(
          d100, release, driver_release,
          driver : Pointer(AdbcCABI::CAdbcDriver), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, database_new, database_new,
          db : Pointer(AdbcCABI::CAdbcDatabase), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, database_set_option, database_set_option,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Pointer(LibC::Char), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, database_init, database_init,
          db : Pointer(AdbcCABI::CAdbcDatabase), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, database_release, database_release,
          db : Pointer(AdbcCABI::CAdbcDatabase), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_new, connection_new,
          conn : Pointer(AdbcCABI::CAdbcConnection), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_set_option, connection_set_option,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Pointer(LibC::Char), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_init, connection_init,
          conn : Pointer(AdbcCABI::CAdbcConnection), db : Pointer(AdbcCABI::CAdbcDatabase), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_get_info, connection_get_info,
          conn : Pointer(AdbcCABI::CAdbcConnection), codes : Pointer(UInt32), length : LibC::SizeT, stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_get_objects, connection_get_objects,
          conn : Pointer(AdbcCABI::CAdbcConnection), depth : LibC::Int, catalog : Pointer(LibC::Char), db_schema : Pointer(LibC::Char), table : Pointer(LibC::Char), types : Pointer(Pointer(LibC::Char)), column : Pointer(LibC::Char), stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_get_table_types, connection_get_table_types,
          conn : Pointer(AdbcCABI::CAdbcConnection), stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_get_table_schema, connection_get_table_schema,
          conn : Pointer(AdbcCABI::CAdbcConnection), catalog : Pointer(LibC::Char), db_schema : Pointer(LibC::Char), table : Pointer(LibC::Char), schema : Pointer(Arrow::ArrowCABI::ArrowSchema), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_commit, connection_commit,
          conn : Pointer(AdbcCABI::CAdbcConnection), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_rollback, connection_rollback,
          conn : Pointer(AdbcCABI::CAdbcConnection), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_read_partition, connection_read_partition,
          conn : Pointer(AdbcCABI::CAdbcConnection), partition : Pointer(UInt8), length : LibC::SizeT, stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, connection_release, connection_release,
          conn : Pointer(AdbcCABI::CAdbcConnection), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_new, statement_new,
          conn : Pointer(AdbcCABI::CAdbcConnection), stmt : Pointer(AdbcCABI::CAdbcStatement), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_set_option, statement_set_option,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Pointer(LibC::Char), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_set_sql_query, statement_set_sql_query,
          stmt : Pointer(AdbcCABI::CAdbcStatement), query : Pointer(LibC::Char), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_set_substrait_plan, statement_set_substrait_plan,
          stmt : Pointer(AdbcCABI::CAdbcStatement), plan : Pointer(UInt8), length : LibC::SizeT, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_prepare, statement_prepare,
          stmt : Pointer(AdbcCABI::CAdbcStatement), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_bind, statement_bind,
          stmt : Pointer(AdbcCABI::CAdbcStatement), values : Pointer(Arrow::ArrowCABI::ArrowArray), schema : Pointer(Arrow::ArrowCABI::ArrowSchema), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_bind_stream, statement_bind_stream,
          stmt : Pointer(AdbcCABI::CAdbcStatement), stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_get_parameter_schema, statement_get_parameter_schema,
          stmt : Pointer(AdbcCABI::CAdbcStatement), schema : Pointer(Arrow::ArrowCABI::ArrowSchema), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_execute_query, statement_execute_query,
          stmt : Pointer(AdbcCABI::CAdbcStatement), stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), rows : Pointer(Int64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_execute_partitions, statement_execute_partitions,
          stmt : Pointer(AdbcCABI::CAdbcStatement), schema : Pointer(Arrow::ArrowCABI::ArrowSchema), partitions : Pointer(AdbcCABI::CAdbcPartitions), rows : Pointer(Int64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d100, statement_release, statement_release,
          stmt : Pointer(AdbcCABI::CAdbcStatement), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose_1_1_0(raw_driver.as(AdbcCABI::CAdbcDriver*)) if version == AdbcCABI::ADBC_VERSION_1_1_0
        StatusCode::OK
      end

      # Sets the function `field` of the driver at `driver` to the method `name`.
      private macro expose(driver, field, name, *parameters)
        {{driver}}.value.{{field}} = ForeignCalls.callback(UInt8, StatusCode::INTERNAL.value, {{parameters.splat}}) do
          AdbcDriverBridge.{{name}}({% for parameter in parameters %} {{parameter.var}}, {% end %})
        end
      end

      # ErrorGetDetail remains unset, as no error has details.
      private def expose_1_1_0(d110 : AdbcCABI::CAdbcDriver*) : Nil
        d110.value.error_get_detail_count = ->(_err : AdbcCABI::CAdbcError*) { 0_i32 }
        d110.value.error_from_array_stream = ->(stream : Arrow::ArrowCABI::ArrowArrayStream*, status : UInt8*) {
          StreamBridge.error_from(stream, status)
        }
        expose(
          d110, database_get_option, database_get_option,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Pointer(LibC::Char), length : Pointer(LibC::SizeT), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, database_get_option_bytes, database_get_option_bytes,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Pointer(UInt8), length : Pointer(LibC::SizeT), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, database_get_option_double, database_get_option_double,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Pointer(Float64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, database_get_option_int, database_get_option_int,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Pointer(Int64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, database_set_option_bytes, database_set_option_bytes,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Pointer(UInt8), length : LibC::SizeT, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, database_set_option_double, database_set_option_double,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Float64, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, database_set_option_int, database_set_option_int,
          db : Pointer(AdbcCABI::CAdbcDatabase), key : Pointer(LibC::Char), value : Int64, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_cancel, connection_cancel,
          conn : Pointer(AdbcCABI::CAdbcConnection), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_get_statistics, connection_get_statistics,
          conn : Pointer(AdbcCABI::CAdbcConnection), catalog : Pointer(LibC::Char), db_schema : Pointer(LibC::Char), table : Pointer(LibC::Char), approximate : UInt8, stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_get_statistic_names, connection_get_statistic_names,
          conn : Pointer(AdbcCABI::CAdbcConnection), stream : Pointer(Arrow::ArrowCABI::ArrowArrayStream), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_get_option, connection_get_option,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Pointer(LibC::Char), length : Pointer(LibC::SizeT), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_get_option_bytes, connection_get_option_bytes,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Pointer(UInt8), length : Pointer(LibC::SizeT), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_get_option_double, connection_get_option_double,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Pointer(Float64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_get_option_int, connection_get_option_int,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Pointer(Int64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_set_option_bytes, connection_set_option_bytes,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Pointer(UInt8), length : LibC::SizeT, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_set_option_double, connection_set_option_double,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Float64, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, connection_set_option_int, connection_set_option_int,
          conn : Pointer(AdbcCABI::CAdbcConnection), key : Pointer(LibC::Char), value : Int64, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_cancel, statement_cancel,
          stmt : Pointer(AdbcCABI::CAdbcStatement), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_execute_schema, statement_execute_schema,
          stmt : Pointer(AdbcCABI::CAdbcStatement), schema : Pointer(Arrow::ArrowCABI::ArrowSchema), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_get_option, statement_get_option,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Pointer(LibC::Char), length : Pointer(LibC::SizeT), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_get_option_bytes, statement_get_option_bytes,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Pointer(UInt8), length : Pointer(LibC::SizeT), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_get_option_double, statement_get_option_double,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Pointer(Float64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_get_option_int, statement_get_option_int,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Pointer(Int64), err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_set_option_bytes, statement_set_option_bytes,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Pointer(UInt8), length : LibC::SizeT, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_set_option_double, statement_set_option_double,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Float64, err : Pointer(AdbcCABI::CAdbcError)
        )
        expose(
          d110, statement_set_option_int, statement_set_option_int,
          stmt : Pointer(AdbcCABI::CAdbcStatement), key : Pointer(LibC::Char), value : Int64, err : Pointer(AdbcCABI::CAdbcError)
        )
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
        return set_error(err, StatusCode::INVALID_STATE, "Database is already allocated").value if lookup_database(db)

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
        release_leftovers
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_new(conn : AdbcCABI::CAdbcConnection*, err : AdbcCABI::CAdbcError*) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "CAdbcConnection* must not be NULL").value if conn.null?
        if update_pending_connection(conn) { } || lookup_connection(conn)
          return set_error(err, StatusCode::INVALID_STATE, "Connection is already allocated").value
        end
        id = @@next_id.add(1_u64)
        @@mutex.write { @@pending_connections[id] = {} of String => String }
        conn.value.private_data = Pointer(Void).new(id)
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
        k = String.new(key)
        v = value.null? ? "" : String.new(value)
        # Options set before `ConnectionInit` take part in opening the connection
        return StatusCode::OK.value if update_pending_connection(conn, &.[]=(k, v))
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        handle.set_option(k, v)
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
        k = String.new(key)
        val : String? = nil
        unless update_pending_connection(conn) { |options| val = options[k]? }
          handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
          val = handle.get_option(k)
        end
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
        pending_id = conn.value.private_data.address
        # Taken away from other threads that might initialize it, too
        options = @@mutex.write { @@pending_connections.delete(pending_id) }
        unless options || pending_id == 0
          return set_error(err, StatusCode::INVALID_STATE, "Connection is not allocated, or already initialized").value
        end
        begin
          c_handle = db_handle.connect(options.try(&.dup) || {} of String => String)
        rescue ex
          # May be tried again, unless it was released in the meantime
          @@mutex.write { @@pending_connections[pending_id] = options if options && conn.value.private_data.address == pending_id }
          raise ex
        end
        if conn.value.private_data.address != pending_id
          c_handle.close
          return set_error(err, StatusCode::INVALID_STATE, "Connection was released during its initialization").value
        end
        conn.value.private_data = Pointer(Void).new(register_connection(c_handle))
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
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool, plain_strings: true)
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
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool, plain_strings: true)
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
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool, plain_strings: true)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_statistics(
        conn : AdbcCABI::CAdbcConnection*,
        catalog : LibC::Char*,
        db_schema : LibC::Char*,
        table_name : LibC::Char*,
        approximate : UInt8,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_stream must not be NULL").value if out_stream.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        stream = handle.get_statistics(
          catalog.null? ? nil : String.new(catalog),
          db_schema.null? ? nil : String.new(db_schema),
          table_name.null? ? nil : String.new(table_name),
          approximate != 0,
        )
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool, plain_strings: true)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_get_statistic_names(
        conn : AdbcCABI::CAdbcConnection*,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_stream must not be NULL").value if out_stream.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        out_stream.value = StreamBridge.export_batch_stream(handle.get_statistic_names, handle.memory_pool, plain_strings: true)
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
        export_schema(schema, out_schema)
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
        handle = @@mutex.write do
          @@pending_connections.delete(id)
          @@connections.delete(id)
        end
        conn.value.private_data = Pointer(Void).null
        handle.try(&.close)
        release_leftovers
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
        return set_error(err, StatusCode::INVALID_STATE, "Statement is already allocated").value if lookup_statement(stmt)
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
          CallerStream.release_array(values) unless values.null?
          CallerStream.release_schema(schema) unless schema.null?
        end
      end

      # :nodoc:
      protected def statement_bind_stream(
        stmt : AdbcCABI::CAdbcStatement*,
        stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "stream must not be NULL").value if stream.null?
        # Takes ownership of the stream in any case
        reader = StreamBridge.import_batch_stream(stream, bind_pool(stmt))
        handle = lookup_statement(stmt)
        unless handle
          reader.close
          return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        end
        begin
          handle.bind_stream(reader)
        rescue ex
          reader.close
          raise ex
        end
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_get_parameter_schema(
        stmt : AdbcCABI::CAdbcStatement*,
        out_schema : Arrow::ArrowCABI::ArrowSchema*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_schema must not be NULL").value if out_schema.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        export_schema(handle.parameter_schema, out_schema)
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
        export_schema(handle.execute_schema, out_schema)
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
          result = handle.execute_query
          out_stream.value = StreamBridge.export_batch_stream(result.stream, handle.memory_pool, plain_strings: true)
          rows_affected.value = result.rows_affected unless rows_affected.null?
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
        release_leftovers
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_cancel(conn : AdbcCABI::CAdbcConnection*, err : AdbcCABI::CAdbcError*) : UInt8
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        handle.cancel
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_read_partition(
        conn : AdbcCABI::CAdbcConnection*,
        partition : UInt8*,
        length : LibC::SizeT,
        out_stream : Arrow::ArrowCABI::ArrowArrayStream*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "out_stream must not be NULL").value if out_stream.null?
        handle = lookup_connection(conn) || return set_error(err, StatusCode::INVALID_STATE, "Connection not initialized").value
        # The stream may refer to the bytes for longer than the caller keeps them
        stream = handle.read_partition(bytes_at(partition, length).dup)
        out_stream.value = StreamBridge.export_batch_stream(stream, handle.memory_pool, plain_strings: true)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_cancel(stmt : AdbcCABI::CAdbcStatement*, err : AdbcCABI::CAdbcError*) : UInt8
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        handle.cancel
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_set_substrait_plan(
        stmt : AdbcCABI::CAdbcStatement*,
        plan : UInt8*,
        length : LibC::SizeT,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        handle.substrait_plan = bytes_at(plan, length)
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_execute_partitions(
        stmt : AdbcCABI::CAdbcStatement*,
        out_schema : Arrow::ArrowCABI::ArrowSchema*,
        out_partitions : AdbcCABI::CAdbcPartitions*,
        rows_affected : Int64*,
        err : AdbcCABI::CAdbcError*,
      ) : UInt8
        return set_error(err, StatusCode::INVALID_ARGUMENT, "partitions must not be NULL").value if out_partitions.null?
        handle = lookup_statement(stmt) || return set_error(err, StatusCode::INVALID_STATE, "Statement not initialized").value
        result = handle.execute_partitions
        export_schema(result.schema, out_schema) unless out_schema.null?
        begin
          out_partitions.value = export_partitions(result.partitions)
        rescue ex
          Arrow::CDataInterface.release_schema(out_schema) unless out_schema.null?
          raise ex
        end
        rows_affected.value = result.rows_affected unless rows_affected.null?
        StatusCode::OK.value
      rescue ex
        set_exception(err, ex).value
      end

      # Exports `schema` as that of data whose strings are converted.
      private def export_schema(schema : Arrow::Schema, target : Arrow::ArrowCABI::ArrowSchema*) : Nil
        target.value = Arrow::CDataInterface.export_schema(schema, strings: Arrow::CDataInterface::StringLayout::Offsets)
      end

      # Copies `partitions` into a single allocation: pointers, lengths, contents.
      private def export_partitions(partitions : Array(Bytes)) : AdbcCABI::CAdbcPartitions
        count = partitions.size
        header = count.to_u64 * (sizeof(UInt8*) + sizeof(LibC::SizeT))
        memory = LibC.malloc(LibC::SizeT.new(Math.max(header + partitions.sum(0_u64, &.size), 1_u64)))
        raise Error.new(StatusCode::INTERNAL, "Out of memory") if memory.null?
        pointers = memory.as(UInt8**)
        lengths = (pointers + count).as(LibC::SizeT*)
        content = memory.as(UInt8*) + header
        partitions.each_with_index do |partition, index|
          partition.copy_to(content, partition.size)
          pointers[index] = content
          lengths[index] = LibC::SizeT.new(partition.size)
          content += partition.size
        end
        exported = AdbcCABI::CAdbcPartitions.new
        exported.num_partitions = LibC::SizeT.new(count)
        exported.partitions = pointers
        exported.partition_lengths = lengths
        exported.private_data = memory
        # Needs nothing of the runtime, hence may run on any thread
        exported.release = ->(released : AdbcCABI::CAdbcPartitions*) {
          LibC.free(released.value.private_data)
          released.value.private_data = Pointer(Void).null
          released.value.release = Proc(AdbcCABI::CAdbcPartitions*, Void).new(Pointer(Void).null, Pointer(Void).null)
          nil
        }
        exported
      end

      private def bind_pool(stmt : AdbcCABI::CAdbcStatement*) : Arrow::MemoryPool
        lookup_statement(stmt).try(&.memory_pool) || Arrow::MemoryPool.default
      end

      private def bytes_at(pointer : UInt8*, length : LibC::SizeT) : Bytes
        raise Error.new(StatusCode::INVALID_ARGUMENT, "#{length} bytes are too many") if length > Int32::MAX
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Bytes must not be NULL") if pointer.null? && length > 0
        Bytes.new(pointer, length.to_i32, read_only: true)
      end

      # Parses the option the block writes into a buffer.
      private def numeric_option(value : T*, err : AdbcCABI::CAdbcError*, owner : String, & : LibC::Char*, LibC::SizeT* -> UInt8) : UInt8 forall T
        return set_error(err, StatusCode::INVALID_ARGUMENT, "value must not be NULL").value if value.null?
        buffer = uninitialized UInt8[64]
        length = LibC::SizeT.new(64)
        status = yield buffer.to_unsafe, pointerof(length)
        return status unless status == StatusCode::OK.value
        text = length <= 64 ? String.new(buffer.to_unsafe) : ""
        number = T == Int64 ? text.to_i64? : text.to_f?
        return set_error(err, StatusCode::INVALID_ARGUMENT, "#{owner} option is not a number").value unless number
        value.value = T.new(number)
        status
      end

      # Releases what garbage collection or foreign threads could only set aside.
      private def release_leftovers : Nil
        ArrowCStreamReader.release_abandoned
        Arrow::CDataInterface.live_export_pins
      end

      # :nodoc:
      protected def database_get_option_bytes(handle : AdbcCABI::CAdbcDatabase*, key : LibC::Char*, value : UInt8*, length : LibC::SizeT*, err : AdbcCABI::CAdbcError*) : UInt8
        size = length.null? ? LibC::SizeT.new(0) : length.value
        status = database_get_option(handle, key, Pointer(LibC::Char).null, length, err)
        return status unless status == StatusCode::OK.value
        # Without the terminator of a string
        length.value -= 1
        return status if value.null? || size < length.value
        text = LibC.malloc(length.value + 1).as(LibC::Char*)
        return set_error(err, StatusCode::INTERNAL, "Out of memory").value if text.null?
        full = length.value + 1
        status = database_get_option(handle, key, text, pointerof(full), err)
        value.copy_from(text, length.value) if status == StatusCode::OK.value && full == length.value + 1
        LibC.free(text.as(Void*))
        status
      end

      # :nodoc:
      protected def database_get_option_double(handle : AdbcCABI::CAdbcDatabase*, key : LibC::Char*, value : Float64*, err : AdbcCABI::CAdbcError*) : UInt8
        numeric_option(value, err, "Database") { |buffer, length| database_get_option(handle, key, buffer, length, err) }
      end

      # :nodoc:
      protected def database_get_option_int(handle : AdbcCABI::CAdbcDatabase*, key : LibC::Char*, value : Int64*, err : AdbcCABI::CAdbcError*) : UInt8
        numeric_option(value, err, "Database") { |buffer, length| database_get_option(handle, key, buffer, length, err) }
      end

      # :nodoc:
      protected def database_set_option_bytes(handle : AdbcCABI::CAdbcDatabase*, key : LibC::Char*, value : UInt8*, length : LibC::SizeT, err : AdbcCABI::CAdbcError*) : UInt8
        text = bytes_at(value, length)
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option value contains a zero byte").value if text.includes?(0_u8)
        database_set_option(handle, key, String.new(text).to_unsafe, err)
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def database_set_option_double(handle : AdbcCABI::CAdbcDatabase*, key : LibC::Char*, value : Float64, err : AdbcCABI::CAdbcError*) : UInt8
        database_set_option(handle, key, value.to_s.to_unsafe, err)
      end

      # :nodoc:
      protected def database_set_option_int(handle : AdbcCABI::CAdbcDatabase*, key : LibC::Char*, value : Int64, err : AdbcCABI::CAdbcError*) : UInt8
        database_set_option(handle, key, value.to_s.to_unsafe, err)
      end

      # :nodoc:
      protected def connection_get_option_bytes(handle : AdbcCABI::CAdbcConnection*, key : LibC::Char*, value : UInt8*, length : LibC::SizeT*, err : AdbcCABI::CAdbcError*) : UInt8
        size = length.null? ? LibC::SizeT.new(0) : length.value
        status = connection_get_option(handle, key, Pointer(LibC::Char).null, length, err)
        return status unless status == StatusCode::OK.value
        # Without the terminator of a string
        length.value -= 1
        return status if value.null? || size < length.value
        text = LibC.malloc(length.value + 1).as(LibC::Char*)
        return set_error(err, StatusCode::INTERNAL, "Out of memory").value if text.null?
        full = length.value + 1
        status = connection_get_option(handle, key, text, pointerof(full), err)
        value.copy_from(text, length.value) if status == StatusCode::OK.value && full == length.value + 1
        LibC.free(text.as(Void*))
        status
      end

      # :nodoc:
      protected def connection_get_option_double(handle : AdbcCABI::CAdbcConnection*, key : LibC::Char*, value : Float64*, err : AdbcCABI::CAdbcError*) : UInt8
        numeric_option(value, err, "Connection") { |buffer, length| connection_get_option(handle, key, buffer, length, err) }
      end

      # :nodoc:
      protected def connection_get_option_int(handle : AdbcCABI::CAdbcConnection*, key : LibC::Char*, value : Int64*, err : AdbcCABI::CAdbcError*) : UInt8
        numeric_option(value, err, "Connection") { |buffer, length| connection_get_option(handle, key, buffer, length, err) }
      end

      # :nodoc:
      protected def connection_set_option_bytes(handle : AdbcCABI::CAdbcConnection*, key : LibC::Char*, value : UInt8*, length : LibC::SizeT, err : AdbcCABI::CAdbcError*) : UInt8
        text = bytes_at(value, length)
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option value contains a zero byte").value if text.includes?(0_u8)
        connection_set_option(handle, key, String.new(text).to_unsafe, err)
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def connection_set_option_double(handle : AdbcCABI::CAdbcConnection*, key : LibC::Char*, value : Float64, err : AdbcCABI::CAdbcError*) : UInt8
        connection_set_option(handle, key, value.to_s.to_unsafe, err)
      end

      # :nodoc:
      protected def connection_set_option_int(handle : AdbcCABI::CAdbcConnection*, key : LibC::Char*, value : Int64, err : AdbcCABI::CAdbcError*) : UInt8
        connection_set_option(handle, key, value.to_s.to_unsafe, err)
      end

      # :nodoc:
      protected def statement_get_option_bytes(handle : AdbcCABI::CAdbcStatement*, key : LibC::Char*, value : UInt8*, length : LibC::SizeT*, err : AdbcCABI::CAdbcError*) : UInt8
        size = length.null? ? LibC::SizeT.new(0) : length.value
        status = statement_get_option(handle, key, Pointer(LibC::Char).null, length, err)
        return status unless status == StatusCode::OK.value
        # Without the terminator of a string
        length.value -= 1
        return status if value.null? || size < length.value
        text = LibC.malloc(length.value + 1).as(LibC::Char*)
        return set_error(err, StatusCode::INTERNAL, "Out of memory").value if text.null?
        full = length.value + 1
        status = statement_get_option(handle, key, text, pointerof(full), err)
        value.copy_from(text, length.value) if status == StatusCode::OK.value && full == length.value + 1
        LibC.free(text.as(Void*))
        status
      end

      # :nodoc:
      protected def statement_get_option_double(handle : AdbcCABI::CAdbcStatement*, key : LibC::Char*, value : Float64*, err : AdbcCABI::CAdbcError*) : UInt8
        numeric_option(value, err, "Statement") { |buffer, length| statement_get_option(handle, key, buffer, length, err) }
      end

      # :nodoc:
      protected def statement_get_option_int(handle : AdbcCABI::CAdbcStatement*, key : LibC::Char*, value : Int64*, err : AdbcCABI::CAdbcError*) : UInt8
        numeric_option(value, err, "Statement") { |buffer, length| statement_get_option(handle, key, buffer, length, err) }
      end

      # :nodoc:
      protected def statement_set_option_bytes(handle : AdbcCABI::CAdbcStatement*, key : LibC::Char*, value : UInt8*, length : LibC::SizeT, err : AdbcCABI::CAdbcError*) : UInt8
        text = bytes_at(value, length)
        return set_error(err, StatusCode::INVALID_ARGUMENT, "Option value contains a zero byte").value if text.includes?(0_u8)
        statement_set_option(handle, key, String.new(text).to_unsafe, err)
      rescue ex
        set_exception(err, ex).value
      end

      # :nodoc:
      protected def statement_set_option_double(handle : AdbcCABI::CAdbcStatement*, key : LibC::Char*, value : Float64, err : AdbcCABI::CAdbcError*) : UInt8
        statement_set_option(handle, key, value.to_s.to_unsafe, err)
      end

      # :nodoc:
      protected def statement_set_option_int(handle : AdbcCABI::CAdbcStatement*, key : LibC::Char*, value : Int64, err : AdbcCABI::CAdbcError*) : UInt8
        statement_set_option(handle, key, value.to_s.to_unsafe, err)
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
      def set_exception(err : AdbcCABI::CAdbcError*, ex : Exception) : StatusCode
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

      # Yields the options of `conn` if it awaits `ConnectionInit`; returns whether it does.
      private def update_pending_connection(conn : AdbcCABI::CAdbcConnection*, & : Hash(String, String) ->) : Bool
        return false if conn.null?
        id = conn.value.private_data.address
        @@mutex.write do
          options = @@pending_connections[id]?
          yield options if options
          !options.nil?
        end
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
