require "./status"

module Arrow
  module ADBC
    # What SQL texts with values filled in must look like for a server to read them as intended.
    # `FlightSqlConnection` derives it from the name the server gives itself.
    enum SqlDialect
      # A server of unknown make. Text with backslashes is rejected, as they may or may not begin an
      # escape sequence, which decides where the string ends.
      Unknown
      # Backslashes have no meaning, and binary data is written `X'00ff'`.
      Standard
      # `X'00ff'` is a bit string, and backslashes are safe in `E''` strings only.
      PostgreSQL
      # Backslashes begin escape sequences; `#` begins a comment.
      MySQL
      # Backslashes begin escape sequences, also that of a quote.
      Spark
      # Like `Spark`, but without `X''`; `#` begins a comment.
      BigQuery

      # Guesses the dialect of a server from its name.
      def self.of_server(name : String) : SqlDialect
        case name.downcase
        when /postgres|cockroach|greenplum|redshift|timescale|yugabyte/   then PostgreSQL
        when /mysql|mariadb|tidb|doris|starrocks|singlestore/             then MySQL
        when /spark|databricks|snowflake|clickhouse|kyuubi|impala|\bhive/ then Spark
        when /bigquery/                                                   then BigQuery
        when /duck|sqlite|dremio|datafusion|influx|trino|presto|\bh2\b|hsql|derby|oracle|sql server|firebird/
          Standard
        else
          Unknown
        end
      end

      # Backslashes in all strings begin escape sequences.
      def backslash_escapes? : Bool
        my_sql? || spark? || big_query?
      end

      # `#` begins a comment.
      def hash_comments? : Bool
        my_sql? || big_query?
      end
    end

    # :nodoc:
    #
    # Finds the parameters of SQL texts.
    module SqlPlaceholders
      extend self

      # Parameter in the bytes from `start` to before `stop`. Those written `?` are numbered in
      # the order they appear, from 1.
      record Placeholder, start : Int32, stop : Int32, number : Int32

      # Returns the parameters written `?`, `?1` or `$1` that aren't part of strings, quoted
      # identifiers or comments. A text with parameters like `$1` has no others: `?` is an operator
      # then.
      def find(sql : String, dialect : SqlDialect) : Array(Placeholder)
        found = [] of Placeholder
        bytes = sql.to_slice
        return found unless bytes.includes?('?'.ord.to_u8) || bytes.includes?('$'.ord.to_u8)
        dollars = false
        questions = 0
        i = 0
        while i < bytes.size
          stop = skip_token(bytes, i, dialect)
          if stop > i
            i = stop
            next
          end
          char = bytes[i].unsafe_chr
          stop = i + 1
          while stop < bytes.size && bytes[stop].unsafe_chr.ascii_number?
            stop += 1
          end
          numbered = stop > i + 1
          if char == '$' && numbered && !within_name?(bytes, i)
            number = number_at(bytes, i + 1, stop)
            unless number == 0
              dollars = true
              found << Placeholder.new(i, stop, number)
            end
          elsif char == '?' && !(dialect.postgre_sql? && json_operator?(bytes, i))
            questions += 1 unless numbered
            found << Placeholder.new(i, stop, numbered ? -number_at(bytes, i + 1, stop) : -questions)
          end
          i = stop
        end
        found.select! { |placeholder| placeholder.number > 0 } if dollars
        found.map! { |placeholder| placeholder.copy_with(number: placeholder.number.abs) }
      end

      private def number_at(bytes : Bytes, from : Int32, to : Int32) : Int32
        String.new(bytes[from...to]).to_i? ||
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Parameter number #{String.new(bytes[from...to])} is too large")
      end

      # `?|` and `?&` of PostgreSQL, but not `?||` which appends to a parameter.
      private def json_operator?(bytes : Bytes, index : Int32) : Bool
        case bytes[index + 1]?.try(&.unsafe_chr)
        when '&' then true
        when '|' then bytes[index + 2]?.try(&.unsafe_chr) != '|'
        else          false
        end
      end

      # The `$` at `index` belongs to an identifier.
      private def within_name?(bytes : Bytes, index : Int32) : Bool
        index > 0 && name_part?(bytes[index - 1])
      end

      def name_part?(byte : UInt8) : Bool
        char = byte.unsafe_chr
        byte >= 0x80_u8 || char.ascii_alphanumeric? || char.in?('_', '$')
      end

      # Returns the index after the string, quoted identifier or comment that begins at `start`, or
      # `start` if there is none.
      private def skip_token(bytes : Bytes, start : Int32, dialect : SqlDialect) : Int32
        following = bytes[start + 1]?.try(&.unsafe_chr)
        case char = bytes[start].unsafe_chr
        when '\''
          skip_quoted(bytes, start, dialect.backslash_escapes? || escape_string?(bytes, start))
        when '"'
          skip_quoted(bytes, start, dialect.backslash_escapes?)
        when '`'
          skip_quoted(bytes, start, dialect.big_query?)
        when '-'
          following == '-' ? skip_line(bytes, start) : start
        when '#'
          dialect.hash_comments? ? skip_line(bytes, start) : start
        when '/'
          following == '*' ? skip_comment(bytes, start, nested: dialect.postgre_sql?) : start
        when '$'
          skip_dollar_quoted(bytes, start)
        else
          start
        end
      end

      # The string is written `E'...'`.
      private def escape_string?(bytes : Bytes, start : Int32) : Bool
        start > 0 && bytes[start - 1].unsafe_chr.in?('E', 'e') && (start == 1 || !name_part?(bytes[start - 2]))
      end

      private def skip_quoted(bytes : Bytes, start : Int32, escapes : Bool) : Int32
        i = start + 1
        while i < bytes.size
          if escapes && bytes[i].unsafe_chr == '\\'
            i += 2
          elsif bytes[i] != bytes[start]
            i += 1
          elsif bytes[i + 1]? == bytes[start]
            i += 2
          else
            return i + 1
          end
        end
        bytes.size
      end

      private def skip_line(bytes : Bytes, start : Int32) : Int32
        bytes.index('\n'.ord.to_u8, start) || bytes.size
      end

      private def skip_comment(bytes : Bytes, start : Int32, nested : Bool) : Int32
        depth = 1
        i = start + 2
        while i + 1 < bytes.size
          case {bytes[i].unsafe_chr, bytes[i + 1].unsafe_chr}
          when {'*', '/'}
            depth -= 1
            i += 2
            return i if depth == 0
          when {'/', '*'}
            depth += 1 if nested
            i += nested ? 2 : 1
          else
            i += 1
          end
        end
        bytes.size
      end

      # Skips `$$text$$` or `$tag$text$tag$`.
      private def skip_dollar_quoted(bytes : Bytes, start : Int32) : Int32
        return start if within_name?(bytes, start) || bytes[start + 1]?.try(&.unsafe_chr.ascii_number?)
        tag_end = start + 1
        while tag_end < bytes.size && name_part?(bytes[tag_end]) && bytes[tag_end].unsafe_chr != '$'
          tag_end += 1
        end
        return start unless bytes[tag_end]?.try(&.unsafe_chr) == '$'
        tag = bytes[start..tag_end]
        i = tag_end + 1
        while i + tag.size <= bytes.size
          return i + tag.size if bytes[i, tag.size] == tag
          i += 1
        end
        start
      end
    end
  end
end
