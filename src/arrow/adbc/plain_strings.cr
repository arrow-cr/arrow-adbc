require "arrow-ffi"
require "./status"

module Arrow
  module ADBC
    # :nodoc:
    #
    # Prepares batches for an export as `utf8` and `binary` arrays, whose offsets have 32 bits.
    module PlainStrings
      extend self

      # Slices `batch`, taking ownership of it, such that no string or binary column has more than
      # `limit` bytes, unless a single value has.
      def split(batch : Arrow::RecordBatch, limit : Int64 = Int32::MAX.to_i64) : Array(Arrow::RecordBatch)
        starts = [0]
        batch.columns.each do |column|
          next unless column.is_a?(Arrow::Utf8ViewArray) || column.is_a?(Arrow::BinaryViewArray)
          next if total_size(column.views_ptr.as(UInt8*), column.length.to_i64) <= limit
          size = 0_i64
          start = 0
          column.length.times do |row|
            bytes = column.null?(row) ? 0 : column.raw_bytes(row).size
            if size + bytes > limit && row > start
              starts << (start = row)
              size = 0_i64
            end
            size += bytes
          end
        end
        return [batch] if starts.size == 1
        starts.sort!.uniq!
        starts << batch.row_count
        begin
          starts.each_cons_pair.map { |from, to| batch.slice(from, to - from) }.to_a
        ensure
          batch.release
        end
      end

      private VIEW_SIZE = 16

      # Sum of the lengths of `count` views, including those of null values.
      private def total_size(views : UInt8*, count : Int64) : Int64
        size = 0_i64
        count.times { |i| size &+= (views + i * VIEW_SIZE).as(UInt32*).value }
        size
      end
    end
  end
end
