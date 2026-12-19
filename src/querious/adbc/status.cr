require "querious-columnar"

module Querious
  module Adbc
    VERSION      = "0.1.0"
    ADBC_VERSION = "1.1.0"

    ADBC_VERSION_1_0_0 = 1_000_000_i32
    ADBC_VERSION_1_1_0 = 1_001_000_i32

    # Official Apache Arrow ADBC 1.1.0 status codes (`AdbcStatusCode` in `adbc.h`).
    enum AdbcStatusCode : UInt8
      OK               =  0_u8
      UNKNOWN          =  1_u8
      NOT_IMPLEMENTED  =  2_u8
      NOT_FOUND        =  3_u8
      ALREADY_EXISTS   =  4_u8
      INVALID_ARGUMENT =  5_u8
      INVALID_STATE    =  6_u8
      INVALID_DATA     =  7_u8
      INTEGRITY        =  8_u8
      INTERNAL         =  9_u8
      IO               = 10_u8
      CANCELLED        = 11_u8
      TIMEOUT          = 12_u8
      UNAUTHENTICATED  = 13_u8
      UNAUTHORIZED     = 14_u8
    end

    # Official ADBC 1.1.0 `AdbcConnectionGetInfo` info codes.
    module InfoCode
      VENDOR_NAME          = 0_u32
      VENDOR_VERSION       = 1_u32
      VENDOR_ARROW_VERSION = 2_u32
      VENDOR_SQL           = 3_u32
      VENDOR_SUBSTRAIT     = 4_u32
      VENDOR_SUBSTRAIT_MIN = 5_u32
      VENDOR_SUBSTRAIT_MAX = 6_u32

      DRIVER_NAME          = 100_u32
      DRIVER_VERSION       = 101_u32
      DRIVER_ARROW_VERSION = 102_u32
      DRIVER_ADBC_VERSION  = 103_u32
    end

    # Official ADBC 1.1.0 canonical option names and values.
    module Options
      URI                          = "uri"
      USERNAME                     = "username"
      PASSWORD                     = "password"
      TOKEN                        = "token"
      AUTHORIZATION                = "authorization"
      FLIGHT_SQL_AUTH_HEADER       = "adbc.flight.sql.authorization_header"
      FLIGHT_SQL_CALL_HEADER_PREF  = "adbc.flight.sql.rpc.call_header."
      CONNECTION_AUTOCOMMIT        = "adbc.connection.autocommit"
      CONNECTION_READ_ONLY         = "adbc.connection.readonly"
      CONNECTION_CURRENT_CATALOG   = "adbc.connection.catalog"
      CONNECTION_CURRENT_DB_SCHEMA = "adbc.connection.db_schema"
      INGEST_TARGET_TABLE          = "adbc.ingest.target_table"
      INGEST_TARGET_CATALOG        = "adbc.ingest.target_catalog"
      INGEST_TARGET_DB_SCHEMA      = "adbc.ingest.target_db_schema"
      INGEST_MODE                  = "adbc.ingest.mode"
      INGEST_MODE_CREATE           = "adbc.ingest.mode.create"
      INGEST_MODE_APPEND           = "adbc.ingest.mode.append"
      INGEST_MODE_REPLACE          = "adbc.ingest.mode.replace"
      INGEST_MODE_CREATE_APPEND    = "adbc.ingest.mode.create_append"
      INGEST_TEMPORARY             = "adbc.ingest.temporary"
      OPTION_VALUE_ENABLED         = "true"
      OPTION_VALUE_DISABLED        = "false"
    end

    # Official ADBC `AdbcConnectionGetObjects` hierarchy depth constants.
    enum ObjectDepth : Int32
      All       = 0
      Catalogs  = 1
      DbSchemas = 2
      Tables    = 3

      def self.columns : ObjectDepth
        All
      end
    end

    # Bulk ingestion mode for `Statement#ingest` / `adbc.ingest.mode`.
    enum IngestMode : UInt8
      Create
      Append
      Replace
      CreateAppend

      def option_value : String
        case self
        when .create?        then Options::INGEST_MODE_CREATE
        when .append?        then Options::INGEST_MODE_APPEND
        when .replace?       then Options::INGEST_MODE_REPLACE
        when .create_append? then Options::INGEST_MODE_CREATE_APPEND
        else                      Options::INGEST_MODE_CREATE
        end
      end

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
          raise AdbcError.new(
            AdbcStatusCode::INVALID_ARGUMENT,
            "Invalid adbc.ingest.mode value: #{value.inspect}"
          )
        end
      end
    end

    # Rich ADBC 1.1.0 exception carrying official status code, vendor code, and 5-byte SQLSTATE.
    class AdbcError < Querious::Error
      getter status : AdbcStatusCode
      getter vendor_code : Int32
      getter sqlstate : StaticArray(UInt8, 5)

      def initialize(
        @status : AdbcStatusCode,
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

      # Maps any Crystal/Querious exception to an `AdbcError` with an appropriate ADBC status code.
      def self.from_exception(ex : Exception) : AdbcError
        return ex if ex.is_a?(AdbcError)

        msg = ex.message || ex.class.name
        status, sqlstate = case ex
                           when Querious::UnsupportedError
                             {AdbcStatusCode::NOT_IMPLEMENTED, "0A000"}
                           when Querious::QueryTimeoutError
                             {AdbcStatusCode::TIMEOUT, "57014"}
                           when Querious::QueryCancelledError
                             {AdbcStatusCode::CANCELLED, "57014"}
                           when Querious::SchemaError
                             if msg.downcase.includes?("not found")
                               {AdbcStatusCode::NOT_FOUND, "42P01"}
                             else
                               {AdbcStatusCode::INVALID_ARGUMENT, "42000"}
                             end
                           when Querious::TypeError, Querious::CastError, ArgumentError
                             {AdbcStatusCode::INVALID_ARGUMENT, "22000"}
                           when IO::TimeoutError
                             {AdbcStatusCode::TIMEOUT, "08000"}
                           when IO::Error
                             {AdbcStatusCode::IO, "08006"}
                           else
                             {AdbcStatusCode::INTERNAL, "XX000"}
                           end
        new(status, msg, 0_i32, sqlstate, cause: ex)
      end
    end
  end
end
