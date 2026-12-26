require "arrow-schema"
require "./metadata"

module Arrow
  module ADBC
    # :nodoc:
    #
    # Describes Arrow fields in the terms of ODBC and JDBC.
    module XdbcTypes
      extend self

      # Metadata keys by which Flight SQL servers describe columns.
      private TYPE_NAME      = "ARROW:FLIGHT:SQL:TYPE_NAME"
      private PRECISION      = "ARROW:FLIGHT:SQL:PRECISION"
      private SCALE          = "ARROW:FLIGHT:SQL:SCALE"
      private AUTO_INCREMENT = "ARROW:FLIGHT:SQL:IS_AUTO_INCREMENT"
      private REMARKS        = "ARROW:FLIGHT:SQL:REMARKS"

      # The column `field` at the 1-based `position`.
      def describe(field : Arrow::Field, position : Int32) : ColumnObject
        type = field.data_type
        code = data_type(type)
        ColumnObject.new(
          name: field.name,
          ordinal_position: position,
          xdbc_type_name: metadata(field, TYPE_NAME) || type.to_s,
          remarks: metadata(field, REMARKS),
          xdbc: ColumnXdbc.new(
            data_type: code,
            sql_data_type: code,
            column_size: metadata(field, PRECISION).try(&.to_i32?) || (type.decimal? ? type.decimal_precision.to_i32 : nil),
            decimal_digits: metadata(field, SCALE).try(&.to_i16?) || (type.decimal? ? type.decimal_scale.to_i16 : nil),
            num_prec_radix: type.numeric? ? 10_i16 : nil,
            nullable: field.nullable? ? 1_i16 : 0_i16,
            is_nullable: field.nullable? ? "YES" : "NO",
            autoincrement: metadata(field, AUTO_INCREMENT).try(&.in?("1", "true")),
          ),
        )
      end

      private def metadata(field : Arrow::Field, key : String) : String?
        field.metadata.try(&.[key]?)
      end

      # XDBC code for values of `type`. Nested types have none of their own; like the reference
      # driver, this one presents them as binary data.
      def data_type(type : Arrow::DataType) : Int16
        code = case type.kind
               in .null?                                                           then 0
               in .boolean?                                                        then -7
               in .int8?, .u_int8?                                                 then -6
               in .int16?, .u_int16?                                               then 5
               in .int32?, .u_int32?                                               then 4
               in .int64?, .u_int64?                                               then -5
               in .float16?, .float32?, .float64?                                  then 6
               in .decimal32?, .decimal64?, .decimal128?, .decimal256?             then 3
               in .utf8_view?                                                      then 12
               in .binary_view?, .fixed_size_binary?                               then -2
               in .date32?, .date64?                                               then 91
               in .time32?, .time64?                                               then 92
               in .timestamp?                                                      then 93
               in .duration?, .interval?                                           then 10
               in .list?, .list_view?, .fixed_size_list?, .struct?, .map?, .union? then -3
               in .dictionary?                                                     then return data_type(type.dict_value_type)
               in .run_end_encoded?                                                then return data_type(type.run_value_type)
               end
        code.to_i16
      end
    end
  end
end
