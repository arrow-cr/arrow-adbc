require "arrow-array"
require "./status"
require "./sql_dialect"

module Arrow
  module ADBC
    # :nodoc:
    #
    # Writes elements of arrays as literals of `SqlDialect`, or where that has none, of the dialect
    # PostgreSQL and DuckDB share.
    struct SqlLiterals
      def initialize(@dialect : SqlDialect)
      end

      def format(array : Arrow::ColumnArray, row : Int32) : String
        String.build { |io| write(io, array, row) }
      end

      private def write(io : IO, array : Arrow::ColumnArray, row : Int32) : Nil
        case array
        when Arrow::DictionaryArray    then return array.null?(row) ? null(io) : write(io, array.values, array.key_at(row))
        when Arrow::RunEndEncodedArray then return write(io, array.values, array.physical_index(row))
        when Arrow::ConstantArray      then return write(io, array.value, 0)
        when Arrow::UnionArray         then return write(io, *array.locate(row))
        end
        return null(io) if array.null?(row)

        type = array.data_type
        case type.kind
        when .decimal32?, .decimal64?, .decimal128?, .decimal256? then io << decimal(array, row)
        when .date32?, .date64?, .time32?, .time64?, .timestamp?  then write_temporal(io, type, integer(array, row))
        when .duration?                                           then write_interval(io, 0, 0, nanoseconds(type, integer(array, row)))
        else                                                           write_plain(io, array, row)
        end
      end

      private def null(io : IO) : Nil
        io << "NULL"
      end

      private def write_plain(io : IO, array : Arrow::ColumnArray, row : Int32) : Nil
        case array
        when Arrow::BooleanArray                                               then io << (array[row] ? "TRUE" : "FALSE")
        when Arrow::Float16Array                                               then write_float(io, array.raw_value(row).to_f32)
        when Arrow::Float32Array, Arrow::Float64Array                          then write_float(io, array.raw_value(row))
        when Arrow::Utf8ViewArray                                              then write_text(io, String.new(array.raw_bytes(row)))
        when Arrow::BinaryViewArray, Arrow::FixedSizeBinaryArray               then write_binary(io, array.raw_bytes(row))
        when Arrow::IntervalArray                                              then write_interval(io, array, row)
        when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray then write_array(io, array.values, array.value_range(row))
        when Arrow::StructArray
          io << "ROW("
          array.children.each_with_index do |child, index|
            io << ", " if index > 0
            write(io, child, row)
          end
          io << ')'
        when Arrow::MapArray
          io << "MAP("
          write_array(io, array.keys, array.value_range(row))
          io << ", "
          write_array(io, array.values, array.value_range(row))
          io << ')'
        else
          io << integer(array, row)
        end
      ensure
        Arrow.keep_alive(array)
      end

      private def write_text(io : IO, text : String) : Nil
        # Servers may read what follows a NUL as part of the query, or not at all
        reject_text("a NUL character") if text.includes?('\0')
        reject_text("invalid UTF-8") unless text.valid_encoding?
        escapes = text.includes?('\\')
        reject_text("a backslash, which this server may take for an escape sequence") if escapes && @dialect.unknown?
        # A plain string depends on the setting standard_conforming_strings
        io << 'E' if escapes && @dialect.postgre_sql?
        escapes &&= @dialect.postgre_sql? || @dialect.backslash_escapes?
        io << '\''
        text.each_char do |char|
          case char
          when '\'' then io << (@dialect.spark? || @dialect.big_query? ? "\\'" : "''")
          when '\\' then io << (escapes ? "\\\\" : "\\")
          when '\n' then io << (@dialect.big_query? ? "\\n" : "\n")
          when '\r' then io << (@dialect.big_query? ? "\\r" : "\r")
          else           io << char
          end
        end
        io << '\''
      end

      private def reject_text(what : String) : NoReturn
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Cannot write text with #{what} into a query, and the server binds no parameters")
      end

      private def write_binary(io : IO, bytes : Bytes) : Nil
        case @dialect
        when .postgre_sql? then io << "decode('" << bytes.hexstring << "', 'hex')"
        when .big_query?   then io << "FROM_HEX('" << bytes.hexstring << "')"
        else                    io << "X'" << bytes.hexstring << '\''
        end
      end

      private def write_float(io : IO, value : Float32 | Float64) : Nil
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Cannot bind NaN/Infinity float parameter") unless value.finite?
        io << value
      end

      private def write_array(io : IO, elements : Arrow::ColumnArray, range : {Int32, Int32}) : Nil
        io << "ARRAY["
        (range[0]...range[1]).each do |index|
          io << ", " if index > range[0]
          write(io, elements, index)
        end
        io << ']'
      end

      private def integer(array : Arrow::ColumnArray, row : Int32) : Int64 | UInt64
        case array
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::Int32Array, Arrow::Int64Array
          array.raw_value(row).to_i64
        when Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array
          array.raw_value(row).to_u64
        else
          raise Error.new(StatusCode::INTERNAL, "No SQL literal for a #{array.class} of #{array.data_type}")
        end
      end

      private def decimal(array : Arrow::ColumnArray, row : Int32) : String
        case array
        when Arrow::Decimal128Array, Arrow::Int32Array, Arrow::Int64Array, Arrow::Int256Array
          array.format_value(row)
        else
          raise Error.new(StatusCode::INTERNAL, "No SQL literal for a #{array.class} of #{array.data_type}")
        end
      end

      private def units_per_second(type : Arrow::DataType) : Int64
        case type.time_unit
        when Arrow::TimeUnit::Second      then 1_i64
        when Arrow::TimeUnit::Millisecond then 1_000_i64
        when Arrow::TimeUnit::Microsecond then 1_000_000_i64
        else                                   1_000_000_000_i64
        end
      end

      private def nanoseconds(type : Arrow::DataType, value : Int64 | UInt64) : Int128
        value.to_i128 * (1_000_000_000_i64 // units_per_second(type))
      end

      private def write_temporal(io : IO, type : Arrow::DataType, value : Int64 | UInt64) : Nil
        value = value.to_i64
        case type.kind
        when .date32?, .date64?
          io << "DATE '"
          write_date(io, type.kind.date32? ? value : value // 86_400_000)
        when .time32?, .time64?
          io << "TIME '"
          write_time(io, *value.divmod(units_per_second(type)), type)
        else
          seconds, fraction = value.divmod(units_per_second(type))
          days, seconds = seconds.divmod(86_400)
          io << (type.timezone.presence ? "TIMESTAMP WITH TIME ZONE '" : "TIMESTAMP '")
          write_date(io, days)
          io << ' '
          write_time(io, seconds, fraction, type)
          # Values with a time zone are in UTC. PostgreSQL and DuckDB ignore the offset of a plain TIMESTAMP
          io << "+00:00" if type.timezone.presence
        end
        io << '\''
      end

      private def write_time(io : IO, seconds : Int64, fraction : Int64, type : Arrow::DataType) : Nil
        unless 0 <= seconds < 86_400
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Cannot bind the #{type} parameter: #{seconds} s is no time of day")
        end
        two_digits(io, seconds // 3600)
        io << ':'
        two_digits(io, seconds // 60 % 60)
        io << ':'
        two_digits(io, seconds % 60)
        digits = units_per_second(type).to_s.size - 1
        io << '.' << fraction.to_s.rjust(digits, '0') if fraction > 0
      end

      # Writes the date `days` after 1970-01-01 in the proleptic Gregorian calendar.
      private def write_date(io : IO, days : Int64) : Nil
        unless -719_162 <= days <= 2_932_896
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Cannot bind a date outside of the years 1 to 9999")
        end
        (Time.utc(1970, 1, 1) + days.days).to_s(io, "%Y-%m-%d")
      end

      private def two_digits(io : IO, value : Int64) : Nil
        io << '0' if value < 10
        io << value
      end

      private def write_interval(io : IO, array : Arrow::IntervalArray, row : Int32) : Nil
        value = array[row]
        return null(io) unless value
        write_interval(io, value.months, value.days, value.nanoseconds.to_i128)
      end

      private def write_interval(io : IO, months : Int32, days : Int32, nanoseconds : Int128) : Nil
        io << "INTERVAL '"
        io << months << " months " unless months == 0
        io << days << " days " unless days == 0
        io << '-' if nanoseconds < 0
        seconds, fraction = nanoseconds.abs.divmod(1_000_000_000)
        io << seconds
        io << '.' << fraction.to_s.rjust(9, '0').rstrip('0') if fraction > 0
        io << " seconds'"
      end
    end
  end
end
