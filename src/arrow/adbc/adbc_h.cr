require "arrow-ffi"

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
  end
end
