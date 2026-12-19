require "querious-columnar"
require "querious-engine"
require "./status"

module Querious
  module Adbc
    # Structured metadata objects returned when parsing `Connection#get_objects`.
    struct ColumnObject
      getter name : String
      getter ordinal_position : Int32
      getter remarks : String?
      getter xdbc_type_name : String

      def initialize(
        @name : String,
        @ordinal_position : Int32,
        @xdbc_type_name : String = "",
        @remarks : String? = nil,
      )
      end
    end

    struct TableObject
      getter name : String
      getter table_type : String
      getter columns : Array(ColumnObject)?

      def initialize(
        @name : String,
        @table_type : String,
        @columns : Array(ColumnObject)? = nil,
      )
      end
    end

    struct SchemaObject
      getter name : String
      getter tables : Array(TableObject)?

      def initialize(
        @name : String,
        @tables : Array(TableObject)? = nil,
      )
      end
    end

    struct CatalogObject
      getter name : String
      getter db_schemas : Array(SchemaObject)?

      def initialize(
        @name : String,
        @db_schemas : Array(SchemaObject)? = nil,
      )
      end
    end

    # Arrow schemas for ADBC 1.1.0 metadata streams (`get_info`, `get_table_types`, `get_objects`).
    module MetadataSchemas
      extend self

      def get_info : Columnar::Schema
        Columnar::Schema.new([
          Columnar::Field.new("info_name", Columnar::DataType.uint32, nullable: false),
          Columnar::Field.new("info_value", Columnar::DataType.utf8_view, nullable: true),
        ])
      end

      def get_table_types : Columnar::Schema
        Columnar::Schema.new([
          Columnar::Field.new("table_type", Columnar::DataType.utf8_view, nullable: false),
        ])
      end

      def column_struct_type : Columnar::DataType
        Columnar::DataType.struct_type([
          {"column_name", Columnar::DataType.utf8_view},
          {"ordinal_position", Columnar::DataType.int32},
          {"remarks", Columnar::DataType.utf8_view},
          {"xdbc_type_name", Columnar::DataType.utf8_view},
        ])
      end

      def columns_list_type : Columnar::DataType
        Columnar::DataType.list(column_struct_type, "table_columns_item")
      end

      def table_struct_type : Columnar::DataType
        Columnar::DataType.struct_type([
          {"table_name", Columnar::DataType.utf8_view},
          {"table_type", Columnar::DataType.utf8_view},
          {"table_columns", columns_list_type},
        ])
      end

      def tables_list_type : Columnar::DataType
        Columnar::DataType.list(table_struct_type, "db_schema_tables_item")
      end

      def schema_struct_type : Columnar::DataType
        Columnar::DataType.struct_type([
          {"db_schema_name", Columnar::DataType.utf8_view},
          {"db_schema_tables", tables_list_type},
        ])
      end

      def schemas_list_type : Columnar::DataType
        Columnar::DataType.list(schema_struct_type, "catalog_db_schemas_item")
      end

      def get_objects : Columnar::Schema
        Columnar::Schema.new([
          Columnar::Field.new("catalog_name", Columnar::DataType.utf8_view, nullable: false),
          Columnar::Field.new("catalog_db_schemas", schemas_list_type, nullable: true),
        ])
      end
    end

    # Owns an ordered array of `RecordBatch`es and streams them through the standard
    # `Querious::RecordBatchStream` protocol, deterministically releasing any unconsumed
    # batches on `#close`.
    class ArrayRecordBatchStream < Querious::RecordBatchStream
      getter schema : Columnar::Schema

      @batches : Array(Columnar::RecordBatch)
      @index = 0
      @wm_sent = false
      @closed = false

      def initialize(@schema : Columnar::Schema, batches : Array(Columnar::RecordBatch) = [] of Columnar::RecordBatch)
        @batches = batches
      end

      def self.single(schema : Columnar::Schema, batch : Columnar::RecordBatch?) : ArrayRecordBatchStream
        arr = [] of Columnar::RecordBatch
        arr << batch if batch
        new(schema, arr)
      end

      def next_message : StreamMessage
        return EndOfStream.new if @closed

        if @index < @batches.size
          b = @batches[@index]
          @index += 1
          return b
        end

        unless @wm_sent
          @wm_sent = true
          return Watermark::MAX
        end

        @closed = true
        EndOfStream.new
      end

      def each_batch(& : Columnar::RecordBatch ->) : Nil
        return if @closed
        begin
          while @index < @batches.size
            b = @batches[@index]
            @index += 1
            yield b
          end
        ensure
          close
        end
      end

      def collect_batches : Array(Columnar::RecordBatch)
        return [] of Columnar::RecordBatch if @closed
        drain_remaining_batches
      end

      # Exports all remaining unconsumed batches directly to an Arrow C Stream
      # via `CDataInterface.export_stream` and closes this stream deterministically.
      protected def export_to_c_stream(pool : Columnar::MemoryPool) : Columnar::ArrowCABI::ArrowArrayStream
        if @closed || @index >= @batches.size
          close
          return Columnar::CDataInterface.export_stream(@schema, [] of Columnar::RecordBatch, pool)
        end

        batches = @index == 0 ? @batches : @batches[@index..]
        begin
          Columnar::CDataInterface.export_stream(@schema, batches, pool)
        ensure
          close
        end
      end

      # Transfers ownership of all remaining unconsumed batches to the caller and
      # marks this stream closed without releasing the transferred batches.
      protected def drain_remaining_batches : Array(Columnar::RecordBatch)
        return [] of Columnar::RecordBatch if @closed
        @closed = true
        remaining = if @index == 0
                      out = @batches
                      @batches = [] of Columnar::RecordBatch
                      out
                    elsif @index < @batches.size
                      out = @batches[@index..]
                      @batches.clear
                      out
                    else
                      @batches.clear
                      [] of Columnar::RecordBatch
                    end
        @index = 0
        remaining
      end

      def close : Nil
        return if @closed
        @closed = true
        while @index < @batches.size
          @batches[@index].release
          @index += 1
        end
        @batches.clear
      end
    end

    # Builds and parses ADBC 1.1.0 Arrow metadata batches (`get_info`, `get_table_types`, `get_objects`).
    module MetadataCodec
      extend self

      def build_info_stream(
        info_map : Hash(UInt32, String),
        info_codes : Array(UInt32)?,
        pool : Columnar::MemoryPool,
      ) : RecordBatchStream
        schema = MetadataSchemas.get_info
        keys = [] of UInt32
        vals = [] of String

        if codes = info_codes
          if codes.empty?
            info_map.each do |k, v|
              keys << k
              vals << v
            end
          else
            codes.each do |code|
              if v = info_map[code]?
                keys << code
                vals << v
              end
            end
          end
        else
          info_map.each do |k, v|
            keys << k
            vals << v
          end
        end

        return ArrayRecordBatchStream.single(schema, nil) if keys.empty?

        cols = [] of Columnar::ColumnArray
        begin
          cols << Columnar::UInt32Array.from_values(keys, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(vals, pool: pool)
          batch = Columnar::RecordBatch.new(schema, cols)
          ArrayRecordBatchStream.single(schema, batch)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      def parse_info_stream(stream : RecordBatchStream) : Hash(UInt32, String)
        result = {} of UInt32 => String
        stream.each_batch do |batch|
          begin
            code_col = batch["info_name"].as(Columnar::UInt32Array)
            val_col = batch["info_value"].as(Columnar::Utf8ViewArray)
            batch.row_count.times do |i|
              if (code = code_col[i]) && (val = val_col[i])
                result[code] = val
              end
            end
          ensure
            batch.release
          end
        end
        result
      end

      def build_table_types_stream(
        types : Array(String),
        pool : Columnar::MemoryPool,
      ) : RecordBatchStream
        schema = MetadataSchemas.get_table_types
        return ArrayRecordBatchStream.single(schema, nil) if types.empty?

        col = Columnar::Utf8ViewArray.from_values(types, pool: pool)
        begin
          batch = Columnar::RecordBatch.new(schema, [col] of Columnar::ColumnArray)
          ArrayRecordBatchStream.single(schema, batch)
        rescue ex
          col.release
          raise ex
        end
      end

      def parse_table_types_stream(stream : RecordBatchStream) : Array(String)
        out = [] of String
        stream.each_batch do |batch|
          begin
            col = batch["table_type"].as(Columnar::Utf8ViewArray)
            batch.row_count.times do |i|
              if v = col[i]
                out << v
              end
            end
          ensure
            batch.release
          end
        end
        out
      end

      def build_objects_stream(
        catalogs : Array(CatalogObject),
        pool : Columnar::MemoryPool,
      ) : RecordBatchStream
        schema = MetadataSchemas.get_objects
        return ArrayRecordBatchStream.single(schema, nil) if catalogs.empty?

        cat_names = Columnar::Utf8ViewArrayBuilder.new(catalogs.size, pool: pool)
        cat_schemas_list = Columnar::ListArrayBuilder.new(catalogs.size, pool: pool)

        sch_struct = Columnar::StructArrayBuilder.new(["db_schema_name", "db_schema_tables"], 16, pool: pool)
        sch_names = Columnar::Utf8ViewArrayBuilder.new(16, pool: pool)
        sch_tables_list = Columnar::ListArrayBuilder.new(16, pool: pool)

        tbl_struct = Columnar::StructArrayBuilder.new(["table_name", "table_type", "table_columns"], 32, pool: pool)
        tbl_names = Columnar::Utf8ViewArrayBuilder.new(32, pool: pool)
        tbl_types = Columnar::Utf8ViewArrayBuilder.new(32, pool: pool)
        tbl_cols_list = Columnar::ListArrayBuilder.new(32, pool: pool)

        col_struct = Columnar::StructArrayBuilder.new(["column_name", "ordinal_position", "remarks", "xdbc_type_name"], 64, pool: pool)
        col_names = Columnar::Utf8ViewArrayBuilder.new(64, pool: pool)
        col_ordinals = Columnar::PrimitiveArrayBuilder(Int32).new(64, pool: pool)
        col_remarks = Columnar::Utf8ViewArrayBuilder.new(64, pool: pool)
        col_type_names = Columnar::Utf8ViewArrayBuilder.new(64, pool: pool)

        built = [] of Columnar::ColumnArray
        begin
          catalogs.each do |cat|
            cat_names.append(cat.name)
            if schemas = cat.db_schemas
              cat_schemas_list.append_list(schemas.size)
              schemas.each do |sch|
                sch_struct.append_valid
                sch_names.append(sch.name)
                if tables = sch.tables
                  sch_tables_list.append_list(tables.size)
                  tables.each do |tbl|
                    tbl_struct.append_valid
                    tbl_names.append(tbl.name)
                    tbl_types.append(tbl.table_type)
                    if cols = tbl.columns
                      tbl_cols_list.append_list(cols.size)
                      cols.each do |c|
                        col_struct.append_valid
                        col_names.append(c.name)
                        col_ordinals.append(c.ordinal_position)
                        if rem = c.remarks
                          col_remarks.append(rem)
                        else
                          col_remarks.append_null
                        end
                        col_type_names.append(c.xdbc_type_name)
                      end
                    else
                      tbl_cols_list.append_null
                    end
                  end
                else
                  sch_tables_list.append_null
                end
              end
            else
              cat_schemas_list.append_null
            end
          end

          col_children = [] of Columnar::ColumnArray
          begin
            col_children << col_names.finish
            col_children << col_ordinals.finish
            col_children << col_remarks.finish
            col_children << col_type_names.finish
            col_struct_arr = col_struct.finish(col_children.dup, MetadataSchemas.column_struct_type)
            col_children.clear
            built << col_struct_arr
          rescue ex
            col_children.each(&.release)
            raise ex
          end

          tbl_cols_arr = tbl_cols_list.finish(built.pop, MetadataSchemas.columns_list_type)
          built << tbl_cols_arr

          tbl_children = [] of Columnar::ColumnArray
          begin
            tbl_children << tbl_names.finish
            tbl_children << tbl_types.finish
            tbl_children << built.pop
            tbl_struct_arr = tbl_struct.finish(tbl_children.dup, MetadataSchemas.table_struct_type)
            tbl_children.clear
            built << tbl_struct_arr
          rescue ex
            tbl_children.each(&.release)
            raise ex
          end

          sch_tables_arr = sch_tables_list.finish(built.pop, MetadataSchemas.tables_list_type)
          built << sch_tables_arr

          sch_children = [] of Columnar::ColumnArray
          begin
            sch_children << sch_names.finish
            sch_children << built.pop
            sch_struct_arr = sch_struct.finish(sch_children.dup, MetadataSchemas.schema_struct_type)
            sch_children.clear
            built << sch_struct_arr
          rescue ex
            sch_children.each(&.release)
            raise ex
          end

          cat_schemas_arr = cat_schemas_list.finish(built.pop, MetadataSchemas.schemas_list_type)
          built << cat_schemas_arr

          cat_names_arr = cat_names.finish
          top_cols = [cat_names_arr, built.pop] of Columnar::ColumnArray
          begin
            batch = Columnar::RecordBatch.new(schema, top_cols)
            ArrayRecordBatchStream.single(schema, batch)
          rescue ex
            top_cols.each(&.release)
            raise ex
          end
        rescue ex
          built.each(&.release)
          cat_names.release
          cat_schemas_list.release
          sch_struct.release
          sch_names.release
          sch_tables_list.release
          tbl_struct.release
          tbl_names.release
          tbl_types.release
          tbl_cols_list.release
          col_struct.release
          col_names.release
          col_ordinals.release
          col_remarks.release
          col_type_names.release
          raise ex
        end
      end

      def parse_objects_stream(stream : RecordBatchStream) : Array(CatalogObject)
        catalogs = [] of CatalogObject
        stream.each_batch do |batch|
          begin
            cat_col = batch["catalog_name"].as(Columnar::Utf8ViewArray)
            sch_list_col = batch["catalog_db_schemas"].as(Columnar::ListArray)
            sch_struct = sch_list_col.values.as(Columnar::StructArray)
            sch_name_col = sch_struct.child("db_schema_name").as(Columnar::Utf8ViewArray)
            tbl_list_col = sch_struct.child("db_schema_tables").as(Columnar::ListArray)
            tbl_struct = tbl_list_col.values.as(Columnar::StructArray)
            tbl_name_col = tbl_struct.child("table_name").as(Columnar::Utf8ViewArray)
            tbl_type_col = tbl_struct.child("table_type").as(Columnar::Utf8ViewArray)
            col_list_col = tbl_struct.child("table_columns").as(Columnar::ListArray)
            col_struct = col_list_col.values.as(Columnar::StructArray)
            col_name_col = col_struct.child("column_name").as(Columnar::Utf8ViewArray)
            col_ord_col = col_struct.child("ordinal_position").as(Columnar::Int32Array)
            col_rem_col = col_struct.child("remarks").as(Columnar::Utf8ViewArray)
            col_type_col = col_struct.child("xdbc_type_name").as(Columnar::Utf8ViewArray)

            batch.row_count.times do |ci|
              cname = cat_col[ci] || ""
              if sch_list_col.null?(ci)
                catalogs << CatalogObject.new(cname, nil)
                next
              end

              s_start, s_end = sch_list_col.value_range(ci)
              schemas = Array(SchemaObject).new(s_end - s_start)
              (s_start...s_end).each do |si|
                sname = sch_name_col[si] || ""
                if tbl_list_col.null?(si)
                  schemas << SchemaObject.new(sname, nil)
                  next
                end

                t_start, t_end = tbl_list_col.value_range(si)
                tables = Array(TableObject).new(t_end - t_start)
                (t_start...t_end).each do |ti|
                  tname = tbl_name_col[ti] || ""
                  ttype = tbl_type_col[ti] || "TABLE"
                  if col_list_col.null?(ti)
                    tables << TableObject.new(tname, ttype, nil)
                    next
                  end

                  k_start, k_end = col_list_col.value_range(ti)
                  cols = Array(ColumnObject).new(k_end - k_start)
                  (k_start...k_end).each do |ki|
                    cols << ColumnObject.new(
                      name: col_name_col[ki] || "",
                      ordinal_position: col_ord_col[ki] || (ki - k_start + 1),
                      xdbc_type_name: col_type_col[ki] || "",
                      remarks: col_rem_col[ki],
                    )
                  end
                  tables << TableObject.new(tname, ttype, cols)
                end
                schemas << SchemaObject.new(sname, tables)
              end
              catalogs << CatalogObject.new(cname, schemas)
            end
          ensure
            batch.release
          end
        end
        catalogs
      end
    end

    # Shared SQL helper utilities (LIKE matching, placeholder binding, identifier quoting).
    module SqlUtils
      extend self

      def sql_like_match?(value : String, pattern : String) : Bool
        v = value.chars
        p_chars = pattern.chars
        tokens = [] of Char | Symbol
        i = 0
        while i < p_chars.size
          ch = p_chars[i]
          if ch == '\\' && i + 1 < p_chars.size
            tokens << p_chars[i + 1]
            i += 2
          elsif ch == '%'
            tokens << :any_seq unless tokens.last? == :any_seq
            i += 1
          elsif ch == '_'
            tokens << :any_char
            i += 1
          else
            tokens << ch
            i += 1
          end
        end

        vi = 0
        ti = 0
        star_ti = -1
        star_vi = 0

        while vi < v.size
          if ti < tokens.size && (tokens[ti] == :any_char || tokens[ti] == v[vi])
            vi += 1
            ti += 1
          elsif ti < tokens.size && tokens[ti] == :any_seq
            star_ti = ti
            star_vi = vi
            ti += 1
          elsif star_ti != -1
            ti = star_ti + 1
            star_vi += 1
            vi = star_vi
          else
            return false
          end
        end

        while ti < tokens.size && tokens[ti] == :any_seq
          ti += 1
        end

        ti == tokens.size
      end

      def count_placeholders(sql : String) : Int32
        return 0 if !sql.byte_index('?'.ord.to_u8) && !sql.byte_index('$'.ord.to_u8)

        max_pos = 0
        q_count = 0
        in_single = false
        in_double = false
        i = 0
        bytes = sql.to_slice
        while i < bytes.size
          b = bytes[i]
          if in_single
            if b == '\''.ord.to_u8
              if i + 1 < bytes.size && bytes[i + 1] == '\''.ord.to_u8
                i += 2
                next
              end
              in_single = false
            end
            i += 1
          elsif in_double
            if b == '"'.ord.to_u8
              if i + 1 < bytes.size && bytes[i + 1] == '"'.ord.to_u8
                i += 2
                next
              end
              in_double = false
            end
            i += 1
          elsif b == '\''.ord.to_u8
            in_single = true
            i += 1
          elsif b == '"'.ord.to_u8
            in_double = true
            i += 1
          elsif b == '?'.ord.to_u8
            q_count += 1
            max_pos = q_count if q_count > max_pos
            i += 1
          elsif b == '$'.ord.to_u8 && i + 1 < bytes.size && bytes[i + 1] >= '1'.ord.to_u8 && bytes[i + 1] <= '9'.ord.to_u8
            j = i + 1
            num = 0
            while j < bytes.size && bytes[j] >= '0'.ord.to_u8 && bytes[j] <= '9'.ord.to_u8
              num = num * 10 + (bytes[j] - '0'.ord.to_u8).to_i32
              j += 1
            end
            max_pos = num if num > max_pos
            i = j
          else
            i += 1
          end
        end
        max_pos
      end

      def substitute_parameters(sql : String, batch : Columnar::RecordBatch, row : Int32 = 0) : String
        if batch.row_count == 0 || row < 0 || row >= batch.row_count
          raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Parameter RecordBatch row #{row} out of bounds for #{batch.row_count} rows")
        end
        literals = Array(String).new(batch.column_count) do |col_idx|
          format_column_literal(batch[col_idx], row)
        end
        substitute_literals(sql, literals)
      end

      def substitute_literals(sql : String, literals : Array(String)) : String
        String.build(sql.bytesize + 32) do |io|
          q_idx = 0
          in_single = false
          in_double = false
          i = 0
          bytes = sql.to_slice
          while i < bytes.size
            b = bytes[i]
            if in_single
              io.write_byte(b)
              if b == '\''.ord.to_u8
                if i + 1 < bytes.size && bytes[i + 1] == '\''.ord.to_u8
                  io.write_byte(bytes[i + 1])
                  i += 2
                  next
                end
                in_single = false
              end
              i += 1
            elsif in_double
              io.write_byte(b)
              if b == '"'.ord.to_u8
                if i + 1 < bytes.size && bytes[i + 1] == '"'.ord.to_u8
                  io.write_byte(bytes[i + 1])
                  i += 2
                  next
                end
                in_double = false
              end
              i += 1
            elsif b == '\''.ord.to_u8
              in_single = true
              io.write_byte(b)
              i += 1
            elsif b == '"'.ord.to_u8
              in_double = true
              io.write_byte(b)
              i += 1
            elsif b == '?'.ord.to_u8
              if q_idx >= literals.size
                raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Missing bound parameter for placeholder ##{q_idx + 1}")
              end
              io << literals[q_idx]
              q_idx += 1
              i += 1
            elsif b == '$'.ord.to_u8 && i + 1 < bytes.size && bytes[i + 1] >= '1'.ord.to_u8 && bytes[i + 1] <= '9'.ord.to_u8
              j = i + 1
              num = 0
              while j < bytes.size && bytes[j] >= '0'.ord.to_u8 && bytes[j] <= '9'.ord.to_u8
                num = num * 10 + (bytes[j] - '0'.ord.to_u8).to_i32
                j += 1
              end
              if num < 1 || num > literals.size
                raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Missing bound parameter for placeholder $#{num}")
              end
              io << literals[num - 1]
              i = j
            else
              io.write_byte(b)
              i += 1
            end
          end
        end
      end

      def format_column_literal(col : Columnar::ColumnArray, row : Int32) : String
        return "NULL" if col.null?(row)
        case col
        when Columnar::BooleanArray
          col[row] ? "TRUE" : "FALSE"
        when Columnar::Int8Array   then col[row].not_nil!.to_s
        when Columnar::Int16Array  then col[row].not_nil!.to_s
        when Columnar::Int32Array  then col[row].not_nil!.to_s
        when Columnar::Int64Array  then col[row].not_nil!.to_s
        when Columnar::UInt8Array  then col[row].not_nil!.to_s
        when Columnar::UInt16Array then col[row].not_nil!.to_s
        when Columnar::UInt32Array then col[row].not_nil!.to_s
        when Columnar::UInt64Array then col[row].not_nil!.to_s
        when Columnar::Float32Array
          v = col[row].not_nil!
          raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Cannot bind NaN/Infinity float parameter") unless v.finite?
          v.to_s
        when Columnar::Float64Array
          v = col[row].not_nil!
          raise AdbcError.new(AdbcStatusCode::INVALID_ARGUMENT, "Cannot bind NaN/Infinity float parameter") unless v.finite?
          v.to_s
        when Columnar::Utf8ViewArray
          s = col[row].not_nil!
          "'#{s.gsub('\'', "''")}'"
        else
          raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Unsupported parameter column type: #{col.data_type}")
        end
      end

      def quote_identifier(ident : String, quote_char : Char = '"') : String
        q = quote_char.to_s
        "#{q}#{ident.gsub(q, q + q)}#{q}"
      end

      def format_table_ref(catalog : String?, db_schema : String?, table_name : String) : String
        parts = [] of String
        if c = catalog
          parts << c unless c.empty?
        end
        if s = db_schema
          parts << s unless s.empty?
        end
        parts << table_name
        parts.join('.')
      end

      def quote_table_ref(catalog : String?, db_schema : String?, table_name : String, quote_char : Char = '"') : String
        parts = [] of String
        if c = catalog
          parts << quote_identifier(c, quote_char) unless c.empty?
        end
        if s = db_schema
          parts << quote_identifier(s, quote_char) unless s.empty?
        end
        table_name.split('.').each do |seg|
          parts << quote_identifier(seg, quote_char)
        end
        parts.join('.')
      end
    end

    # Result of `Statement#execute_query`, pairing the result `RecordBatchStream`
    # with `rows_affected` (`-1` when unknown or not applicable).
    struct ExecuteResult
      getter stream : Querious::RecordBatchStream
      getter rows_affected : Int64

      def initialize(@stream : Querious::RecordBatchStream, @rows_affected : Int64 = -1_i64)
      end

      def schema : Columnar::Schema
        @stream.schema
      end

      def collect_batches : Array(Columnar::RecordBatch)
        @stream.collect_batches
      end

      def each_batch(&block : Columnar::RecordBatch ->) : Nil
        @stream.each_batch(&block)
      end

      def close : Nil
        @stream.close
      end
    end

    # ------------------------------------------------------------------
    # Idiomatic Crystal ADBC 1.1.0 Interfaces
    # ------------------------------------------------------------------

    # Top-level ADBC driver entry point.
    abstract class Driver
      abstract def open(options : Hash(String, String) = {} of String => String) : Database

      def open(options : Hash(String, String) = {} of String => String, &block : Database ->)
        db = open(options)
        begin
          yield db
        ensure
          db.close
        end
      end
    end

    # Shared ADBC database handle (owns driver-level configuration / connection pools).
    abstract class Database
      abstract def set_option(key : String, value : String) : Nil
      abstract def connect(options : Hash(String, String) = {} of String => String) : Connection
      abstract def close : Nil

      def connect(options : Hash(String, String) = {} of String => String, &block : Connection ->)
        conn = connect(options)
        begin
          yield conn
        ensure
          conn.close
        end
      end
    end

    # ADBC connection handle providing statements, metadata discovery, and transactions.
    abstract class Connection
      abstract def set_option(key : String, value : String) : Nil
      abstract def new_statement : Statement
      abstract def get_info(info_codes : Array(UInt32)? = nil) : Querious::RecordBatchStream
      abstract def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Querious::RecordBatchStream
      abstract def get_table_types : Querious::RecordBatchStream
      abstract def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Columnar::Schema
      abstract def close : Nil

      def autocommit? : Bool
        true
      end

      def autocommit=(enabled : Bool) : Nil
        set_option(Options::CONNECTION_AUTOCOMMIT, enabled ? Options::OPTION_VALUE_ENABLED : Options::OPTION_VALUE_DISABLED)
      end

      def commit : Nil
        if autocommit?
          raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Cannot commit when autocommit is enabled")
        end
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Transactions are not implemented by #{self.class}")
      end

      def rollback : Nil
        if autocommit?
          raise AdbcError.new(AdbcStatusCode::INVALID_STATE, "Cannot rollback when autocommit is enabled")
        end
        raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "Transactions are not implemented by #{self.class}")
      end

      def new_statement(&block : Statement ->)
        stmt = new_statement
        begin
          yield stmt
        ensure
          stmt.close
        end
      end

      # Convenience helper executing a one-shot SQL query and returning `{Schema, Array(RecordBatch)}`.
      # Caller owns the returned batches and must `#release` each.
      def query(sql : String) : {Columnar::Schema, Array(Columnar::RecordBatch)}
        stmt = new_statement
        begin
          stmt.sql_query = sql
          res = stmt.execute_query
          schema = res.schema
          batches = res.collect_batches
          {schema, batches}
        ensure
          stmt.close
        end
      end
    end

    # ADBC statement handle for SQL queries, prepared execution, parameter binding, and bulk ingestion.
    abstract class Statement
      abstract def set_option(key : String, value : String) : Nil
      abstract def sql_query=(sql : String) : Nil
      abstract def prepare : Columnar::Schema?
      abstract def bind(batch : Columnar::RecordBatch) : Nil
      abstract def bind_stream(stream : Querious::RecordBatchStream) : Nil
      abstract def execute_query : ExecuteResult
      abstract def execute_update : Int64
      abstract def close : Nil

      def set_sql_query(sql : String) : Nil
        self.sql_query = sql
      end

      def execute_schema : Columnar::Schema
        prepare || raise AdbcError.new(AdbcStatusCode::NOT_IMPLEMENTED, "execute_schema not supported by #{self.class}")
      end

      # Convenience helper configuring bulk-ingest options, binding data, and executing `execute_update`.
      def ingest(
        target_table : String,
        data : Columnar::RecordBatch | Querious::RecordBatchStream,
        mode : IngestMode = IngestMode::Create,
        catalog : String? = nil,
        db_schema : String? = nil,
      ) : Int64
        set_option(Options::INGEST_TARGET_TABLE, target_table)
        set_option(Options::INGEST_MODE, mode.option_value)
        set_option(Options::INGEST_TARGET_CATALOG, catalog) if catalog
        set_option(Options::INGEST_TARGET_DB_SCHEMA, db_schema) if db_schema
        case data
        when Columnar::RecordBatch
          bind(data)
        when Querious::RecordBatchStream
          bind_stream(data)
        end
        execute_update
      end
    end
  end
end
