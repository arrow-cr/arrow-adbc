require "openssl"
require "arrow-buffer"
require "arrow-flight"
require "arrow-flight-sql"

# Apache Arrow columnar data platform for Crystal.
module Arrow
  module ADBC
    # Shard version of `arrow-adbc`.
    VERSION = "1.0.1"
    # Apache Arrow ADBC specification version implemented by this shard.
    ADBC_VERSION = "1.1.0"

    # ADBC 1.0.0 C ABI version integer (`1_000_000`).
    ADBC_VERSION_1_0_0 = 1_000_000_i32
    # ADBC 1.1.0 C ABI version integer (`1_001_000`).
    ADBC_VERSION_1_1_0 = 1_001_000_i32

    # Official Apache Arrow ADBC 1.1.0 status codes (`AdbcStatusCode` in `adbc.h`).
    enum StatusCode : UInt8
      # Operation completed successfully (`0`).
      OK = 0_u8
      # Unknown error occurred (`1`).
      UNKNOWN = 1_u8
      # Operation is not implemented or supported (`2`).
      NOT_IMPLEMENTED = 2_u8
      # Requested resource (table, option, driver, etc.) was not found (`3`).
      NOT_FOUND = 3_u8
      # Resource already exists (`4`).
      ALREADY_EXISTS = 4_u8
      # Invalid argument supplied by caller (`5`).
      INVALID_ARGUMENT = 5_u8
      # Handle is in an invalid state for the requested operation (`6`).
      INVALID_STATE = 6_u8
      # Invalid or corrupted data encountered (`7`).
      INVALID_DATA = 7_u8
      # Database constraint or integrity violation (`8`).
      INTEGRITY = 8_u8
      # Internal driver or server error (`9`).
      INTERNAL = 9_u8
      # I/O or network transport failure (`10`).
      IO = 10_u8
      # Operation was cancelled (`11`).
      CANCELLED = 11_u8
      # Operation timed out (`12`).
      TIMEOUT = 12_u8
      # Authentication failed or credentials missing (`13`).
      UNAUTHENTICATED = 13_u8
      # Authenticated caller lacks permission (`14`).
      UNAUTHORIZED = 14_u8
    end

    # Alias for `StatusCode` matching the C `AdbcStatusCode` typedef name.
    alias AdbcStatusCode = StatusCode

    # Official ADBC 1.1.0 `AdbcConnectionGetInfo` info codes.
    module InfoCode
      # Database vendor or product name (`0`).
      VENDOR_NAME = 0_u32
      # Database vendor or product version string (`1`).
      VENDOR_VERSION = 1_u32
      # Apache Arrow version used by the vendor (`2`).
      VENDOR_ARROW_VERSION = 2_u32
      # Whether the vendor supports SQL (`3`).
      VENDOR_SQL = 3_u32
      # Whether the vendor supports Substrait (`4`).
      VENDOR_SUBSTRAIT = 4_u32
      # Minimum Substrait version supported by the vendor (`5`).
      VENDOR_SUBSTRAIT_MIN = 5_u32
      # Maximum Substrait version supported by the vendor (`6`).
      VENDOR_SUBSTRAIT_MAX = 6_u32

      # ADBC driver name (`100`).
      DRIVER_NAME = 100_u32
      # ADBC driver version string (`101`).
      DRIVER_VERSION = 101_u32
      # Apache Arrow version used by the driver (`102`).
      DRIVER_ARROW_VERSION = 102_u32
      # ADBC specification version integer supported by the driver (`103`).
      DRIVER_ADBC_VERSION = 103_u32
    end

    # Keys of the standard statistics of `Connection#get_statistics`. Counts and widths have an
    # `Int64` value if exact, and a `Float64` one if approximate.
    module StatisticKey
      # Average size of a value of the column in bytes, always `Float64` (`0`).
      AVERAGE_BYTE_WIDTH = 0_i16
      # Number of distinct values in the column (`1`).
      DISTINCT_COUNT = 1_i16
      # Size of the largest value of the column in bytes (`2`).
      MAX_BYTE_WIDTH = 2_i16
      # Largest value of the column (`3`).
      MAX_VALUE = 3_i16
      # Smallest value of the column (`4`).
      MIN_VALUE = 4_i16
      # Number of nulls in the column (`5`).
      NULL_COUNT = 5_i16
      # Number of rows of the table or column (`6`).
      ROW_COUNT = 6_i16

      # Names of the standard statistics by key.
      NAMES = {
        AVERAGE_BYTE_WIDTH => "adbc.statistic.byte_width",
        DISTINCT_COUNT     => "adbc.statistic.distinct_count",
        MAX_BYTE_WIDTH     => "adbc.statistic.max_byte_width",
        MAX_VALUE          => "adbc.statistic.max_value",
        MIN_VALUE          => "adbc.statistic.min_value",
        NULL_COUNT         => "adbc.statistic.null_count",
        ROW_COUNT          => "adbc.statistic.row_count",
      }
    end

    # Official ADBC 1.1.0 canonical option names and values.
    module Options
      # Database connection URI option (`"uri"`).
      URI = "uri"
      # Authentication username option (`"username"`).
      USERNAME = "username"
      # Authentication password option (`"password"`).
      PASSWORD = "password"
      # Bearer authentication token option (`"token"`).
      TOKEN = "token"
      # Raw `Authorization` header option (`"authorization"`).
      AUTHORIZATION = "authorization"
      # Flight SQL `Authorization` header option (`"adbc.flight.sql.authorization_header"`).
      FLIGHT_SQL_AUTH_HEADER = "adbc.flight.sql.authorization_header"
      # Prefix for custom Flight SQL gRPC call headers (`"adbc.flight.sql.rpc.call_header."`).
      FLIGHT_SQL_CALL_HEADER_PREF = "adbc.flight.sql.rpc.call_header."
      # PEM certificates to trust instead of those of the system.
      FLIGHT_SQL_TLS_ROOT_CERTS = "adbc.flight.sql.client_option.tls_root_certs"
      # Whether to accept any server certificate.
      FLIGHT_SQL_TLS_SKIP_VERIFY = "adbc.flight.sql.client_option.tls_skip_verify"
      # Host name expected in the server's certificate instead of that of the URI.
      FLIGHT_SQL_TLS_OVERRIDE_HOSTNAME = "adbc.flight.sql.client_option.tls_override_hostname"
      # PEM client certificate, followed by intermediate certificates.
      FLIGHT_SQL_MTLS_CERT_CHAIN = "adbc.flight.sql.client_option.mtls_cert_chain"
      # PEM private key of the client certificate.
      FLIGHT_SQL_MTLS_PRIVATE_KEY = "adbc.flight.sql.client_option.mtls_private_key"
      # Value of the HTTP/2 `:authority` header.
      FLIGHT_SQL_AUTHORITY = "adbc.flight.sql.client_option.authority"
      # Maximum size in bytes of a received message.
      FLIGHT_SQL_MAX_MESSAGE_SIZE = "adbc.flight.sql.client_option.with_max_msg_size"
      # Seconds to wait for each part of a result; fractions and 0 (no limit) are allowed.
      FLIGHT_SQL_TIMEOUT_FETCH = "adbc.flight.sql.rpc.timeout_seconds.fetch"
      # Seconds the planning of a query and metadata requests may take, like `FLIGHT_SQL_TIMEOUT_FETCH`.
      FLIGHT_SQL_TIMEOUT_QUERY = "adbc.flight.sql.rpc.timeout_seconds.query"
      # Seconds updates and bulk ingests may take, like `FLIGHT_SQL_TIMEOUT_FETCH`.
      FLIGHT_SQL_TIMEOUT_UPDATE = "adbc.flight.sql.rpc.timeout_seconds.update"
      # Substrait version of the plan set on a statement.
      FLIGHT_SQL_SUBSTRAIT_VERSION = "adbc.flight.sql.substrait.version"
      # `SqlDialect` of the server by name, e.g. `"PostgreSQL"`, a connection option of this driver.
      # It is derived from the name of the server by default, and matters only for bound parameters
      # if the server has no prepared statements.
      FLIGHT_SQL_DIALECT = "arrow.flight_sql.dialect"
      # Seconds a connection attempt may take; fractions are allowed.
      FLIGHT_SQL_TIMEOUT_CONNECT = "adbc.flight.sql.rpc.timeout_seconds.connect"
      # Connection autocommit toggle option (`"adbc.connection.autocommit"`).
      CONNECTION_AUTOCOMMIT = "adbc.connection.autocommit"
      # Connection read-only mode option (`"adbc.connection.readonly"`).
      CONNECTION_READ_ONLY = "adbc.connection.readonly"
      # Current default catalog option (`"adbc.connection.catalog"`).
      CONNECTION_CURRENT_CATALOG = "adbc.connection.catalog"
      # Current default database schema option (`"adbc.connection.db_schema"`).
      CONNECTION_CURRENT_DB_SCHEMA = "adbc.connection.db_schema"
      # Target table name for bulk ingestion (`"adbc.ingest.target_table"`).
      INGEST_TARGET_TABLE = "adbc.ingest.target_table"
      # Target catalog name for bulk ingestion (`"adbc.ingest.target_catalog"`).
      INGEST_TARGET_CATALOG = "adbc.ingest.target_catalog"
      # Target database schema name for bulk ingestion (`"adbc.ingest.target_db_schema"`).
      INGEST_TARGET_DB_SCHEMA = "adbc.ingest.target_db_schema"
      # Bulk ingestion mode option (`"adbc.ingest.mode"`).
      INGEST_MODE = "adbc.ingest.mode"
      # Ingestion mode: create a new table, failing if it already exists.
      INGEST_MODE_CREATE = "adbc.ingest.mode.create"
      # Ingestion mode: append rows to an existing table.
      INGEST_MODE_APPEND = "adbc.ingest.mode.append"
      # Ingestion mode: replace an existing table (or create if absent).
      INGEST_MODE_REPLACE = "adbc.ingest.mode.replace"
      # Ingestion mode: create the table if absent, otherwise append rows.
      INGEST_MODE_CREATE_APPEND = "adbc.ingest.mode.create_append"
      # Whether bulk ingestion targets a temporary table (`"adbc.ingest.temporary"`).
      INGEST_TEMPORARY = "adbc.ingest.temporary"
      # Canonical string value enabling a boolean option (`"true"`).
      OPTION_VALUE_ENABLED = "true"
      # Canonical string value disabling a boolean option (`"false"`).
      OPTION_VALUE_DISABLED = "false"

      # Parses the `value` of the timeout option `key`; 0 stands for no limit.
      def self.seconds(key : String, value : String) : Time::Span?
        seconds = value.to_f?
        unless seconds && seconds.finite? && 0 <= seconds <= Int32::MAX
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Option #{key} is not a number of seconds: #{value.inspect}")
        end
        seconds == 0 ? nil : seconds.seconds
      end

      # Parses the `value` of the boolean option `key`.
      def self.boolean(key : String, value : String) : Bool
        case value.strip.downcase
        when "true", "1", "yes" then true
        when "false", "0", "no" then false
        else
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Invalid boolean value of option #{key}: #{value.inspect}")
        end
      end
    end

    # Official ADBC `AdbcConnectionGetObjects` hierarchy depth constants.
    enum ObjectDepth : Int32
      # Return catalogs, schemas, tables, and columns (`0`).
      All = 0
      # Return catalogs only (`1`).
      Catalogs = 1
      # Return catalogs and database schemas (`2`).
      DbSchemas = 2
      # Return catalogs, schemas, and tables (`3`).
      Tables = 3

      # Alias for `ObjectDepth::All` (include column metadata).
      def self.columns : ObjectDepth
        All
      end
    end

    # Bulk ingestion mode for `Statement#ingest` / `adbc.ingest.mode`.
    #
    # ```
    # mode = Arrow::ADBC::IngestMode.parse("append")
    # mode.option_value # => "adbc.ingest.mode.append"
    # ```
    enum IngestMode : UInt8
      # Create a new table; fail if it already exists.
      Create
      # Append to an existing table; fail if it does not exist.
      Append
      # Drop/replace an existing table or create it if absent.
      Replace
      # Create the table if absent, or append if it already exists.
      CreateAppend

      # What Flight SQL's `CommandStatementIngest` is to do if the table does not exist, and if it
      # does.
      def table_options : {Arrow::FlightSql::TableNotExistOption, Arrow::FlightSql::TableExistsOption}
        case self
        in .create?        then {Arrow::FlightSql::TableNotExistOption::Create, Arrow::FlightSql::TableExistsOption::Fail}
        in .append?        then {Arrow::FlightSql::TableNotExistOption::Fail, Arrow::FlightSql::TableExistsOption::Append}
        in .replace?       then {Arrow::FlightSql::TableNotExistOption::Create, Arrow::FlightSql::TableExistsOption::Replace}
        in .create_append? then {Arrow::FlightSql::TableNotExistOption::Create, Arrow::FlightSql::TableExistsOption::Append}
        end
      end

      # Returns the canonical ADBC option string for this ingestion mode.
      def option_value : String
        case self
        when .create?        then Options::INGEST_MODE_CREATE
        when .append?        then Options::INGEST_MODE_APPEND
        when .replace?       then Options::INGEST_MODE_REPLACE
        when .create_append? then Options::INGEST_MODE_CREATE_APPEND
        else                      Options::INGEST_MODE_CREATE
        end
      end

      # Parses a canonical `adbc.ingest.mode.*` string or shorthand (`"create"`, `"append"`, `"replace"`, `"create_append"`).
      def self.parse(value : String) : IngestMode
        case value.strip.downcase
        when Options::INGEST_MODE_CREATE, "create"
          Create
        when Options::INGEST_MODE_APPEND, "append"
          Append
        when Options::INGEST_MODE_REPLACE, "replace"
          Replace
        when Options::INGEST_MODE_CREATE_APPEND, "create_append"
          CreateAppend
        else
          raise Error.new(
            StatusCode::INVALID_ARGUMENT,
            "Invalid adbc.ingest.mode value: #{value.inspect}"
          )
        end
      end
    end

    # Rich ADBC 1.1.0 exception carrying official status code, vendor code, and 5-byte SQLSTATE.
    #
    # ```
    # err = Arrow::ADBC::Error.new(Arrow::ADBC::StatusCode::NOT_FOUND, "Table not found", sqlstate: "42P01")
    # err.status          # => Arrow::ADBC::StatusCode::NOT_FOUND
    # err.sqlstate_string # => "42P01"
    # ```
    class Error < Arrow::Error
      # Official ADBC `StatusCode` describing the error category.
      getter status : StatusCode
      # Driver- or database-specific vendor error code (`0` if unset).
      getter vendor_code : Int32
      # Raw 5-byte SQLSTATE code (all zero bytes if unset).
      getter sqlstate : StaticArray(UInt8, 5)

      # Creates an `Arrow::ADBC::Error` with `status`, `message`, optional `vendor_code`,
      # `sqlstate` (5-byte array or string), and underlying `cause`.
      def initialize(
        @status : StatusCode,
        message : String,
        @vendor_code : Int32 = 0_i32,
        sqlstate : StaticArray(UInt8, 5) | String? = nil,
        cause : Exception? = nil,
      )
        @sqlstate = StaticArray(UInt8, 5).new(0_u8)
        case sqlstate
        when StaticArray(UInt8, 5)
          @sqlstate = sqlstate
        when String
          bytes = sqlstate.to_slice
          Math.min(5, bytes.size).times { |i| @sqlstate[i] = bytes[i] }
        end
        super(message, cause: cause)
      end

      # Returns the SQLSTATE as a 5-character string (empty string if unset).
      def sqlstate_string : String
        return "" if @sqlstate.all? { |b| b == 0_u8 }
        String.new(@sqlstate.to_slice).rstrip('\0')
      end

      # Maps any Crystal/Arrow exception to an `Arrow::ADBC::Error` with an appropriate ADBC status code.
      def self.from_exception(ex : Exception) : Error
        return ex if ex.is_a?(Error)

        msg = ex.message || ex.class.name
        status, sqlstate = case ex
                           when Arrow::Flight::RpcError
                             from_grpc_code(ex.code)
                           when Arrow::UnsupportedError
                             {StatusCode::NOT_IMPLEMENTED, "0A000"}
                           when Arrow::TimeoutError
                             {StatusCode::TIMEOUT, "57014"}
                           when Arrow::CancelledError
                             {StatusCode::CANCELLED, "57014"}
                           when Arrow::SchemaError
                             if msg.downcase.includes?("not found")
                               {StatusCode::NOT_FOUND, "42P01"}
                             else
                               {StatusCode::INVALID_ARGUMENT, "42000"}
                             end
                           when Arrow::TypeError, Arrow::CastError, ArgumentError
                             {StatusCode::INVALID_ARGUMENT, "22000"}
                           when IO::TimeoutError
                             {StatusCode::TIMEOUT, "08000"}
                           when IO::Error, OpenSSL::Error
                             {StatusCode::IO, "08006"}
                           else
                             {StatusCode::INTERNAL, "XX000"}
                           end
        new(status, msg, 0_i32, sqlstate, cause: ex)
      end

      private def self.from_grpc_code(code : Int32) : {StatusCode, String}
        case code
        when 1     then {StatusCode::CANCELLED, "57014"}
        when 3, 11 then {StatusCode::INVALID_ARGUMENT, "22000"} # INVALID_ARGUMENT, OUT_OF_RANGE
        when 4     then {StatusCode::TIMEOUT, "57014"}          # DEADLINE_EXCEEDED
        when 5     then {StatusCode::NOT_FOUND, "42704"}        # NOT_FOUND
        when 6     then {StatusCode::ALREADY_EXISTS, "42710"}   # ALREADY_EXISTS
        when 7     then {StatusCode::UNAUTHORIZED, "42501"}     # PERMISSION_DENIED
        when 9, 10 then {StatusCode::INVALID_STATE, "55000"}    # FAILED_PRECONDITION, ABORTED
        when 12    then {StatusCode::NOT_IMPLEMENTED, "0A000"}  # UNIMPLEMENTED
        when 14    then {StatusCode::IO, "08006"}               # UNAVAILABLE
        when 16    then {StatusCode::UNAUTHENTICATED, "28000"}  # UNAUTHENTICATED
        when 2     then {StatusCode::UNKNOWN, "XX000"}          # UNKNOWN
        else            {StatusCode::INTERNAL, "XX000"}
        end
      end
    end

    # Alias for `Arrow::ADBC::Error`.
    alias AdbcError = Error
  end
end
