require "sync"
require "arrow-ffi"
require "./status"

module Arrow
  # Pure-Crystal Apache Arrow ADBC 1.1.0 driver interfaces, Flight SQL driver,
  # pluggable C ABI bridge, and dynamic C driver client.
  #
  # ```
  # require "arrow-adbc"
  #
  # driver = Arrow::ADBC::FlightSqlDriver.new
  # driver.open({"uri" => "grpc://127.0.0.1:8815"}) do |db|
  #   db.connect do |conn|
  #     schema, batches = conn.query("SELECT 1 AS n")
  #     batches.each(&.release)
  #   end
  # end
  # ```
  module ADBC
    # Alias for `Arrow::BatchStream` representing a pull-based stream of Arrow record batches.
    alias BatchReader = Arrow::BatchStream

    # Column metadata node returned inside `TableObject#columns` when parsing `Connection#get_objects`.
    struct ColumnObject
      # Column name.
      getter name : String
      # 1-based ordinal position of the column within its table.
      getter ordinal_position : Int32
      # Optional human-readable column description or comment.
      getter remarks : String?
      # Data-source or Arrow type name for the column.
      getter xdbc_type_name : String

      # Creates a `ColumnObject` metadata descriptor.
      def initialize(
        @name : String,
        @ordinal_position : Int32,
        @xdbc_type_name : String = "",
        @remarks : String? = nil,
      )
      end
    end

    # Table metadata node returned inside `SchemaObject#tables` when parsing `Connection#get_objects`.
    struct TableObject
      # Table name.
      getter name : String
      # Table type (e.g. `"TABLE"`, `"VIEW"`).
      getter table_type : String
      # Columns belonging to the table, or `nil` when queried at a shallower `ObjectDepth`.
      getter columns : Array(ColumnObject)?

      # Creates a `TableObject` metadata descriptor.
      def initialize(
        @name : String,
        @table_type : String,
        @columns : Array(ColumnObject)? = nil,
      )
      end
    end

    # Database schema metadata node returned inside `CatalogObject#db_schemas` when parsing `Connection#get_objects`.
    struct SchemaObject
      # Database schema name.
      getter name : String
      # Tables belonging to the schema, or `nil` when queried at a shallower `ObjectDepth`.
      getter tables : Array(TableObject)?

      # Creates a `SchemaObject` metadata descriptor.
      def initialize(
        @name : String,
        @tables : Array(TableObject)? = nil,
      )
      end
    end

    # Top-level catalog metadata node returned by `MetadataCodec.parse_objects_stream`.
    struct CatalogObject
      # Catalog name.
      getter name : String
      # Schemas belonging to the catalog, or `nil` when queried at `ObjectDepth::Catalogs`.
      getter db_schemas : Array(SchemaObject)?

      # Creates a `CatalogObject` metadata descriptor.
      def initialize(
        @name : String,
        @db_schemas : Array(SchemaObject)? = nil,
      )
      end
    end

    # Arrow schemas for ADBC 1.1.0 metadata streams (`get_info`, `get_table_types`, `get_objects`).
    #
    # ```
    # schema = Arrow::ADBC::MetadataSchemas.get_info
    # schema.fields.map(&.name) # => ["info_name", "info_value"]
    # ```
    module MetadataSchemas
      extend self

      # Schema for `Connection#get_info` (`info_name`, `info_value`).
      GET_INFO = Arrow::Schema.new([
        Arrow::Field.new("info_name", Arrow::DataType.uint32, nullable: false),
        Arrow::Field.new("info_value", Arrow::DataType.utf8_view, nullable: true),
      ])

      # Schema for `Connection#get_table_types` (`table_type`).
      GET_TABLE_TYPES = Arrow::Schema.new([
        Arrow::Field.new("table_type", Arrow::DataType.utf8_view, nullable: false),
      ])

      # Struct `DataType` for individual column entries inside `GET_OBJECTS`.
      COLUMN_STRUCT_TYPE = Arrow::DataType.struct_type([
        {"column_name", Arrow::DataType.utf8_view},
        {"ordinal_position", Arrow::DataType.int32},
        {"remarks", Arrow::DataType.utf8_view},
        {"xdbc_type_name", Arrow::DataType.utf8_view},
      ])

      # List `DataType` of `COLUMN_STRUCT_TYPE` entries inside `TABLE_STRUCT_TYPE`.
      COLUMNS_LIST_TYPE = Arrow::DataType.list(COLUMN_STRUCT_TYPE, "table_columns_item")

      # Struct `DataType` for individual table entries inside `GET_OBJECTS`.
      TABLE_STRUCT_TYPE = Arrow::DataType.struct_type([
        {"table_name", Arrow::DataType.utf8_view},
        {"table_type", Arrow::DataType.utf8_view},
        {"table_columns", COLUMNS_LIST_TYPE},
      ])

      # List `DataType` of `TABLE_STRUCT_TYPE` entries inside `SCHEMA_STRUCT_TYPE`.
      TABLES_LIST_TYPE = Arrow::DataType.list(TABLE_STRUCT_TYPE, "db_schema_tables_item")

      # Struct `DataType` for individual database schema entries inside `GET_OBJECTS`.
      SCHEMA_STRUCT_TYPE = Arrow::DataType.struct_type([
        {"db_schema_name", Arrow::DataType.utf8_view},
        {"db_schema_tables", TABLES_LIST_TYPE},
      ])

      # List `DataType` of `SCHEMA_STRUCT_TYPE` entries inside `GET_OBJECTS`.
      SCHEMAS_LIST_TYPE = Arrow::DataType.list(SCHEMA_STRUCT_TYPE, "catalog_db_schemas_item")

      # Top-level schema for `Connection#get_objects` (`catalog_name`, `catalog_db_schemas`).
      GET_OBJECTS = Arrow::Schema.new([
        Arrow::Field.new("catalog_name", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("catalog_db_schemas", SCHEMAS_LIST_TYPE, nullable: true),
      ])

      # Returns `GET_INFO`.
      def get_info : Arrow::Schema
        GET_INFO
      end

      # Returns `GET_TABLE_TYPES`.
      def get_table_types : Arrow::Schema
        GET_TABLE_TYPES
      end

      # Returns `COLUMN_STRUCT_TYPE`.
      def column_struct_type : Arrow::DataType
        COLUMN_STRUCT_TYPE
      end

      # Returns `COLUMNS_LIST_TYPE`.
      def columns_list_type : Arrow::DataType
        COLUMNS_LIST_TYPE
      end

      # Returns `TABLE_STRUCT_TYPE`.
      def table_struct_type : Arrow::DataType
        TABLE_STRUCT_TYPE
      end

      # Returns `TABLES_LIST_TYPE`.
      def tables_list_type : Arrow::DataType
        TABLES_LIST_TYPE
      end

      # Returns `SCHEMA_STRUCT_TYPE`.
      def schema_struct_type : Arrow::DataType
        SCHEMA_STRUCT_TYPE
      end

      # Returns `SCHEMAS_LIST_TYPE`.
      def schemas_list_type : Arrow::DataType
        SCHEMAS_LIST_TYPE
      end

      # Returns `GET_OBJECTS`.
      def get_objects : Arrow::Schema
        GET_OBJECTS
      end
    end

    # Zero-copy bridge converting any `Arrow::BatchStream` into an Arrow C Stream
    # Interface `ArrowArrayStream` while guaranteeing deterministic `stream.close`
    # even if the C consumer releases the stream before EOF.
    module StreamBridge
      extend self

      private class StreamCloserState
        getter stream : Arrow::BatchStream
        property orig_release : Proc(Arrow::ArrowCABI::ArrowArrayStream*, Nil)
        @closed = Atomic(Bool).new(false)

        def initialize(@stream : Arrow::BatchStream)
          @orig_release = Proc(Arrow::ArrowCABI::ArrowArrayStream*, Nil).new(Pointer(Void).null, Pointer(Void).null)
        end

        @[AlwaysInline]
        def closed? : Bool
          @closed.get
        end

        def close_stream_once : Nil
          unless @closed.swap(true)
            @stream.close
          end
        end
      end

      @@mutex = Sync::Mutex.new
      @@closers = {} of UInt64 => StreamCloserState

      # Exports `stream` as an owned Arrow C Stream Interface `ArrowArrayStream`,
      # ensuring `stream.close` runs when the C stream is exhausted or released.
      def export_batch_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::ArrowCABI::ArrowArrayStream
        if stream.is_a?(Arrow::ArrayBatchStream)
          batches = stream.drain_remaining_batches
          begin
            return Arrow::CDataInterface.export_stream(stream.schema, batches, pool)
          ensure
            batches.each(&.release)
          end
        end

        schema = stream.schema
        state = StreamCloserState.new(stream)

        producer = -> : Arrow::RecordBatch? do
          return nil if state.closed?
          batch = state.stream.next_batch
          if batch.nil?
            state.close_stream_once
          end
          batch
        end

        c_stream = Arrow::CDataInterface.export_stream(schema, producer, pool)
        pin_id = c_stream.private_data.address
        state.orig_release = c_stream.release
        @@mutex.synchronize do
          @@closers[pin_id] = state
        end
        c_stream.release = ->(st : Arrow::ArrowCABI::ArrowArrayStream*) {
          StreamBridge.release_wrapped_stream(st)
        }
        c_stream
      end

      # :nodoc:
      protected def release_wrapped_stream(st : Arrow::ArrowCABI::ArrowArrayStream*) : Void
        return if st.null? || st.value.private_data.null?
        pin_id = st.value.private_data.address
        state = @@mutex.synchronize { @@closers.delete(pin_id) }
        if s = state
          begin
            s.close_stream_once
          rescue
            # Ensure C release always runs even if close raises.
          end
          orig_release = s.orig_release
          orig_release.call(st) unless orig_release.pointer.null?
        end
      end
    end

    # Builds and parses ADBC 1.1.0 Arrow metadata batches (`get_info`, `get_table_types`, `get_objects`).
    #
    # ```
    # stream = Arrow::ADBC::MetadataCodec.build_table_types_stream(["TABLE", "VIEW"], Arrow::MemoryPool.default)
    # types = Arrow::ADBC::MetadataCodec.parse_table_types_stream(stream)
    # types # => ["TABLE", "VIEW"]
    # ```
    module MetadataCodec
      extend self

      # Encodes `info_map` (optionally filtered to `info_codes`) into an `Arrow::BatchStream`
      # matching `MetadataSchemas::GET_INFO`.
      def build_info_stream(
        info_map : Hash(UInt32, String),
        info_codes : Array(UInt32)?,
        pool : Arrow::MemoryPool,
      ) : Arrow::BatchStream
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

        return Arrow::SingleBatchStream.new(schema, nil) if keys.empty?

        cols = [] of Arrow::ColumnArray
        begin
          cols << Arrow::UInt32Array.from_values(keys, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(vals, pool: pool)
          batch = Arrow::RecordBatch.new(schema, cols)
          Arrow::SingleBatchStream.new(schema, batch)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_INFO` into a `Hash(UInt32, String)`.
      def parse_info_stream(stream : Arrow::BatchStream) : Hash(UInt32, String)
        result = {} of UInt32 => String
        stream.each_batch do |batch|
          begin
            code_col = batch["info_name"].as(Arrow::UInt32Array)
            val_col = batch["info_value"].as(Arrow::Utf8ViewArray)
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

      # Encodes table `types` into an `Arrow::BatchStream` matching `MetadataSchemas::GET_TABLE_TYPES`.
      def build_table_types_stream(
        types : Array(String),
        pool : Arrow::MemoryPool,
      ) : Arrow::BatchStream
        schema = MetadataSchemas.get_table_types
        return Arrow::SingleBatchStream.new(schema, nil) if types.empty?

        col = Arrow::Utf8ViewArray.from_values(types, pool: pool)
        begin
          batch = Arrow::RecordBatch.new(schema, [col] of Arrow::ColumnArray)
          Arrow::SingleBatchStream.new(schema, batch)
        rescue ex
          col.release
          raise ex
        end
      end

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_TABLE_TYPES` into an `Array(String)`.
      def parse_table_types_stream(stream : Arrow::BatchStream) : Array(String)
        out = [] of String
        stream.each_batch do |batch|
          begin
            col = batch["table_type"].as(Arrow::Utf8ViewArray)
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

      # Encodes nested `catalogs` metadata into an `Arrow::BatchStream` matching `MetadataSchemas::GET_OBJECTS`.
      def build_objects_stream(
        catalogs : Array(CatalogObject),
        pool : Arrow::MemoryPool,
      ) : Arrow::BatchStream
        schema = MetadataSchemas.get_objects
        return Arrow::SingleBatchStream.new(schema, nil) if catalogs.empty?

        cat_names = Arrow::Utf8ViewArrayBuilder.new(catalogs.size, pool: pool)
        cat_schemas_list = Arrow::ListArrayBuilder.new(catalogs.size, pool: pool)

        sch_struct = Arrow::StructArrayBuilder.new(["db_schema_name", "db_schema_tables"], 16, pool: pool)
        sch_names = Arrow::Utf8ViewArrayBuilder.new(16, pool: pool)
        sch_tables_list = Arrow::ListArrayBuilder.new(16, pool: pool)

        tbl_struct = Arrow::StructArrayBuilder.new(["table_name", "table_type", "table_columns"], 32, pool: pool)
        tbl_names = Arrow::Utf8ViewArrayBuilder.new(32, pool: pool)
        tbl_types = Arrow::Utf8ViewArrayBuilder.new(32, pool: pool)
        tbl_cols_list = Arrow::ListArrayBuilder.new(32, pool: pool)

        col_struct = Arrow::StructArrayBuilder.new(["column_name", "ordinal_position", "remarks", "xdbc_type_name"], 64, pool: pool)
        col_names = Arrow::Utf8ViewArrayBuilder.new(64, pool: pool)
        col_ordinals = Arrow::PrimitiveArrayBuilder(Int32).new(64, pool: pool)
        col_remarks = Arrow::Utf8ViewArrayBuilder.new(64, pool: pool)
        col_type_names = Arrow::Utf8ViewArrayBuilder.new(64, pool: pool)

        built = [] of Arrow::ColumnArray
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

          col_children = [] of Arrow::ColumnArray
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

          tbl_children = [] of Arrow::ColumnArray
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

          sch_children = [] of Arrow::ColumnArray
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
          top_cols = [cat_names_arr, built.pop] of Arrow::ColumnArray
          begin
            batch = Arrow::RecordBatch.new(schema, top_cols)
            Arrow::SingleBatchStream.new(schema, batch)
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

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_OBJECTS` into `Array(CatalogObject)`.
      def parse_objects_stream(stream : Arrow::BatchStream) : Array(CatalogObject)
        catalogs = [] of CatalogObject
        stream.each_batch do |batch|
          begin
            cat_col = batch["catalog_name"].as(Arrow::Utf8ViewArray)
            sch_list_col = batch["catalog_db_schemas"].as(Arrow::ListArray)
            sch_struct = sch_list_col.values.as(Arrow::StructArray)
            sch_name_col = sch_struct.child("db_schema_name").as(Arrow::Utf8ViewArray)
            tbl_list_col = sch_struct.child("db_schema_tables").as(Arrow::ListArray)
            tbl_struct = tbl_list_col.values.as(Arrow::StructArray)
            tbl_name_col = tbl_struct.child("table_name").as(Arrow::Utf8ViewArray)
            tbl_type_col = tbl_struct.child("table_type").as(Arrow::Utf8ViewArray)
            col_list_col = tbl_struct.child("table_columns").as(Arrow::ListArray)
            col_struct = col_list_col.values.as(Arrow::StructArray)
            col_name_col = col_struct.child("column_name").as(Arrow::Utf8ViewArray)
            col_ord_col = col_struct.child("ordinal_position").as(Arrow::Int32Array)
            col_rem_col = col_struct.child("remarks").as(Arrow::Utf8ViewArray)
            col_type_col = col_struct.child("xdbc_type_name").as(Arrow::Utf8ViewArray)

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
    #
    # ```
    # Arrow::ADBC::SqlUtils.sql_like_match?("users_2026", "users_%") # => true
    # Arrow::ADBC::SqlUtils.quote_identifier("my table")             # => "\"my table\""
    # ```
    module SqlUtils
      extend self

      # Evaluates SQL `LIKE` pattern matching (`%`, `_`, and `\` escapes) against `value`.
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

      # Counts positional (`?`) or numbered (`$1`, `$2`, ...) parameter placeholders in `sql`,
      # ignoring occurrences inside single- or double-quoted strings.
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

      # Replaces `?` and `$N` placeholders in `sql` with SQL literals formatted from `row` of `batch`.
      def substitute_parameters(sql : String, batch : Arrow::RecordBatch, row : Int32 = 0) : String
        if batch.row_count == 0 || row < 0 || row >= batch.row_count
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Parameter RecordBatch row #{row} out of bounds for #{batch.row_count} rows")
        end
        literals = Array(String).new(batch.column_count) do |col_idx|
          format_column_literal(batch[col_idx], row)
        end
        substitute_literals(sql, literals)
      end

      # Replaces `?` and `$N` placeholders in `sql` with preformatted SQL `literals`.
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
                raise Error.new(StatusCode::INVALID_ARGUMENT, "Missing bound parameter for placeholder ##{q_idx + 1}")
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
                raise Error.new(StatusCode::INVALID_ARGUMENT, "Missing bound parameter for placeholder $#{num}")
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

      # Formats element `row` of Arrow column `col` as a SQL literal string.
      def format_column_literal(col : Arrow::ColumnArray, row : Int32) : String
        return "NULL" if col.null?(row)
        case col
        when Arrow::BooleanArray
          col[row] ? "TRUE" : "FALSE"
        when Arrow::Int8Array   then col[row].not_nil!.to_s
        when Arrow::Int16Array  then col[row].not_nil!.to_s
        when Arrow::Int32Array  then col[row].not_nil!.to_s
        when Arrow::Int64Array  then col[row].not_nil!.to_s
        when Arrow::UInt8Array  then col[row].not_nil!.to_s
        when Arrow::UInt16Array then col[row].not_nil!.to_s
        when Arrow::UInt32Array then col[row].not_nil!.to_s
        when Arrow::UInt64Array then col[row].not_nil!.to_s
        when Arrow::Float32Array
          v = col[row].not_nil!
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Cannot bind NaN/Infinity float parameter") unless v.finite?
          v.to_s
        when Arrow::Float64Array
          v = col[row].not_nil!
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Cannot bind NaN/Infinity float parameter") unless v.finite?
          v.to_s
        when Arrow::Utf8ViewArray
          s = col[row].not_nil!
          "'#{s.gsub('\'', "''")}'"
        else
          raise Error.new(StatusCode::NOT_IMPLEMENTED, "Unsupported parameter column type: #{col.data_type}")
        end
      end

      # Quotes SQL identifier `ident` using `quote_char`, doubling embedded quote characters.
      def quote_identifier(ident : String, quote_char : Char = '"') : String
        q = quote_char.to_s
        "#{q}#{ident.gsub(q, q + q)}#{q}"
      end

      # Formats an unquoted dot-separated table reference from optional `catalog`, `db_schema`, and `table_name`.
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

      # Formats a quoted dot-separated table reference from optional `catalog`, `db_schema`, and `table_name`.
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

    # Result of `Statement#execute_query`, pairing the result `Arrow::BatchStream`
    # with `rows_affected` (`-1` when unknown or not applicable).
    #
    # ```
    # res = stmt.execute_query
    # begin
    #   res.each_batch do |batch|
    #     puts batch.row_count
    #     batch.release
    #   end
    # ensure
    #   res.close
    # end
    # ```
    struct ExecuteResult
      # Pull-based Arrow result stream.
      getter stream : Arrow::BatchStream
      # Number of rows affected by the statement, or `-1` if unknown.
      getter rows_affected : Int64

      # Creates an `ExecuteResult` wrapping `stream` and `rows_affected`.
      def initialize(@stream : Arrow::BatchStream, @rows_affected : Int64 = -1_i64)
      end

      # Returns the result `Arrow::Schema` from `#stream`.
      def schema : Arrow::Schema
        @stream.schema
      end

      # Collects all remaining `Arrow::RecordBatch`es from `#stream`. Caller must `#release` each.
      def collect_batches : Array(Arrow::RecordBatch)
        @stream.collect_batches
      end

      # Yields each `Arrow::RecordBatch` from `#stream`. Caller must `#release` each yielded batch.
      def each_batch(&block : Arrow::RecordBatch ->) : Nil
        @stream.each_batch(&block)
      end

      # Closes the underlying `#stream`.
      def close : Nil
        @stream.close
      end
    end

    # Top-level ADBC driver entry point.
    #
    # ```
    # driver = Arrow::ADBC::FlightSqlDriver.new
    # driver.open({"uri" => "grpc://127.0.0.1:8815"}) do |db|
    #   db.connect do |conn|
    #     schema, batches = conn.query("SELECT 1")
    #     batches.each(&.release)
    #   end
    # end
    # ```
    abstract class Driver
      # Opens and initializes a `Database` with the supplied driver-specific `options`.
      abstract def open(options : Hash(String, String) = {} of String => String) : Database

      # Opens a `Database`, yields it to the block, and guarantees `#close` in `ensure`.
      def open(options : Hash(String, String) = {} of String => String, &block : Database ->)
        db = open(options)
        begin
          yield db
        ensure
          db.close
        end
      end

      # Allocates an uninitialized `Database` handle for C ABI `DatabaseNew`.
      # Override in drivers whose `open` requires deferred `set_option` + `init!`.
      def new_database : Database
        open
      end
    end

    # Shared ADBC database handle (owns driver-level configuration / connection pools).
    abstract class Database
      # Sets a string configuration option (`key => value`) on this database handle.
      abstract def set_option(key : String, value : String) : Nil

      # Opens a new `Connection` to this database with optional connection-level `options`.
      abstract def connect(options : Hash(String, String) = {} of String => String) : Connection

      # Closes this database handle and releases associated driver resources.
      abstract def close : Nil

      # Returns the value of option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        nil
      end

      # Finalizes database initialization after deferred `#set_option` calls.
      def init! : Nil
      end

      # Opens a `Connection`, yields it to the block, and guarantees `#close` in `ensure`.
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
      # Sets a string configuration option (`key => value`) on this connection.
      abstract def set_option(key : String, value : String) : Nil

      # Creates a new `Statement` bound to this connection.
      abstract def new_statement : Statement

      # Returns driver and vendor capability metadata as an `Arrow::BatchStream`.
      abstract def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream

      # Returns the catalog/schema/table/column hierarchy as an `Arrow::BatchStream`
      # up to `depth`, optionally filtered by SQL `LIKE` patterns and `table_types`.
      abstract def get_objects(
        depth : ObjectDepth,
        catalog : String?,
        db_schema : String?,
        table_name : String?,
        table_types : Array(String)?,
        column_name : String?,
      ) : Arrow::BatchStream

      # Convenience overload of `#get_objects` with default filter arguments.
      def get_objects(
        depth : ObjectDepth = ObjectDepth::All,
        catalog : String? = nil,
        db_schema : String? = nil,
        table_name : String? = nil,
        table_types : Array(String)? = nil,
        column_name : String? = nil,
      ) : Arrow::BatchStream
        get_objects(depth, catalog, db_schema, table_name, table_types, column_name)
      end

      # Returns supported table types (e.g. `"TABLE"`, `"VIEW"`) as an `Arrow::BatchStream`.
      abstract def get_table_types : Arrow::BatchStream

      # Returns the `Arrow::Schema` for the specified table.
      abstract def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema

      # Closes this connection and releases underlying resources.
      abstract def close : Nil

      # Returns the `Arrow::MemoryPool` used for allocations on this connection.
      def memory_pool : Arrow::MemoryPool
        Arrow::MemoryPool.default
      end

      # Returns the value of connection option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        nil
      end

      # Returns `true` when autocommit mode is enabled.
      def autocommit? : Bool
        true
      end

      # Enables or disables autocommit mode via `Options::CONNECTION_AUTOCOMMIT`.
      def autocommit=(enabled : Bool) : Nil
        set_option(Options::CONNECTION_AUTOCOMMIT, enabled ? Options::OPTION_VALUE_ENABLED : Options::OPTION_VALUE_DISABLED)
      end

      # Commits the current transaction when autocommit is disabled.
      def commit : Nil
        if autocommit?
          raise Error.new(StatusCode::INVALID_STATE, "Cannot commit when autocommit is enabled")
        end
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Transactions are not implemented by #{self.class}")
      end

      # Rolls back the current transaction when autocommit is disabled.
      def rollback : Nil
        if autocommit?
          raise Error.new(StatusCode::INVALID_STATE, "Cannot rollback when autocommit is enabled")
        end
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Transactions are not implemented by #{self.class}")
      end

      # Opens a `Statement`, yields it to the block, and guarantees `#close` in `ensure`.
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
      def query(sql : String) : {Arrow::Schema, Array(Arrow::RecordBatch)}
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
      # Sets a statement-level option such as `Options::INGEST_TARGET_TABLE` or `Options::INGEST_MODE`.
      abstract def set_option(key : String, value : String) : Nil

      # Sets the SQL query text to be prepared or executed by this statement.
      abstract def sql_query=(sql : String) : Nil

      # Prepares the current SQL query on the backend, optionally returning the result `Arrow::Schema`.
      abstract def prepare : Arrow::Schema?

      # Binds a single `Arrow::RecordBatch` as query parameters or bulk-ingestion input.
      abstract def bind(batch : Arrow::RecordBatch) : Nil

      # Binds an `Arrow::BatchStream` as query parameters or bulk-ingestion input.
      abstract def bind_stream(stream : Arrow::BatchStream) : Nil

      # Executes the statement and returns an `ExecuteResult` carrying the result stream and row count.
      abstract def execute_query : ExecuteResult

      # Executes a DDL/DML or bulk-ingestion statement and returns the number of affected rows (`-1` if unknown).
      abstract def execute_update : Int64

      # Closes this statement and releases any server-side prepared handles or bound buffers.
      abstract def close : Nil

      # Returns the value of statement option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        nil
      end

      # Returns the `Arrow::MemoryPool` used for allocations on this statement.
      def memory_pool : Arrow::MemoryPool
        Arrow::MemoryPool.default
      end

      # Returns the parameter `Arrow::Schema` for a prepared statement.
      def parameter_schema : Arrow::Schema
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "parameter_schema not supported by #{self.class}")
      end

      # Alias for `#sql_query=` matching the C ADBC naming convention.
      def set_sql_query(sql : String) : Nil
        self.sql_query = sql
      end

      # Returns the result `Arrow::Schema` of the statement without fetching rows.
      def execute_schema : Arrow::Schema
        prepare || raise Error.new(StatusCode::NOT_IMPLEMENTED, "execute_schema not supported by #{self.class}")
      end

      # Executes the query and exports the result as an Arrow C Stream Interface
      # `{ArrowArrayStream, rows_affected}` tuple.
      def execute_arrow_stream : {Arrow::ArrowCABI::ArrowArrayStream, Int64}
        res = execute_query
        {StreamBridge.export_batch_stream(res.stream, memory_pool), res.rows_affected}
      end

      # Convenience helper configuring bulk-ingest options, binding data, and executing `execute_update`.
      def ingest(
        target_table : String,
        data : Arrow::RecordBatch | Arrow::BatchStream,
        mode : IngestMode = IngestMode::Create,
        catalog : String? = nil,
        db_schema : String? = nil,
      ) : Int64
        set_option(Options::INGEST_TARGET_TABLE, target_table)
        set_option(Options::INGEST_MODE, mode.option_value)
        set_option(Options::INGEST_TARGET_CATALOG, catalog) if catalog
        set_option(Options::INGEST_TARGET_DB_SCHEMA, db_schema) if db_schema
        case data
        when Arrow::RecordBatch
          bind(data)
        when Arrow::BatchStream
          bind_stream(data)
        end
        execute_update
      end
    end
  end
end
