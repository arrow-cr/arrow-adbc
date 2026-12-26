require "arrow-ffi"
require "arrow-flight-sql"
require "./status"

module Arrow
  module ADBC
    # XDBC (ODBC/JDBC) properties of a column, as far as the driver knows them.
    struct ColumnXdbc
      # XDBC code of the data type.
      getter data_type : Int16?
      # Maximum length or precision.
      getter column_size : Int32?
      # Number of digits right of the decimal point.
      getter decimal_digits : Int16?
      # Base of `#column_size` and `#decimal_digits`.
      getter num_prec_radix : Int16?
      # 0 if the column has no nulls, 1 if it may, 2 if that is unknown.
      getter nullable : Int16?
      # Default value.
      getter column_def : String?
      # XDBC code of the SQL data type.
      getter sql_data_type : Int16?
      # Subtype code of date, time and interval types.
      getter datetime_sub : Int16?
      # Maximum length in bytes of character and binary types.
      getter char_octet_length : Int32?
      # `"YES"` or `"NO"`.
      getter is_nullable : String?
      # Catalog of the table a `REF` column refers to.
      getter scope_catalog : String?
      # Schema of the table a `REF` column refers to.
      getter scope_schema : String?
      # Table a `REF` column refers to.
      getter scope_table : String?
      # Whether values are assigned automatically.
      getter? autoincrement : Bool?
      # Whether values are computed.
      getter? generated : Bool?

      # Creates a `ColumnXdbc`.
      def initialize(
        *,
        @data_type : Int16? = nil,
        @column_size : Int32? = nil,
        @decimal_digits : Int16? = nil,
        @num_prec_radix : Int16? = nil,
        @nullable : Int16? = nil,
        @column_def : String? = nil,
        @sql_data_type : Int16? = nil,
        @datetime_sub : Int16? = nil,
        @char_octet_length : Int32? = nil,
        @is_nullable : String? = nil,
        @scope_catalog : String? = nil,
        @scope_schema : String? = nil,
        @scope_table : String? = nil,
        @autoincrement : Bool? = nil,
        @generated : Bool? = nil,
      )
      end
    end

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
      # Further properties of the column.
      getter xdbc : ColumnXdbc

      # Creates a `ColumnObject` metadata descriptor.
      def initialize(
        @name : String,
        @ordinal_position : Int32,
        @xdbc_type_name : String = "",
        @remarks : String? = nil,
        @xdbc : ColumnXdbc = ColumnXdbc.new,
      )
      end
    end

    # Column that a column of a foreign key refers to, inside `ConstraintObject#column_usage`.
    struct ConstraintUsage
      # Catalog of the referenced table.
      getter catalog : String?
      # Schema of the referenced table.
      getter db_schema : String?
      # Referenced table.
      getter table : String
      # Referenced column.
      getter column : String

      # Creates a `ConstraintUsage`.
      def initialize(@catalog : String?, @db_schema : String?, @table : String, @column : String)
      end
    end

    # Table constraint metadata node returned inside `TableObject#constraints`.
    struct ConstraintObject
      # Name of the constraint.
      getter name : String?
      # `"PRIMARY KEY"`, `"FOREIGN KEY"`, `"UNIQUE"` or `"CHECK"`.
      getter type : String
      # Columns of the table the constraint applies to.
      getter column_names : Array(String)
      # Referenced columns, in the order of `#column_names`, if this is a foreign key.
      getter column_usage : Array(ConstraintUsage)?

      # Creates a `ConstraintObject` metadata descriptor.
      def initialize(@name : String?, @type : String, @column_names : Array(String), @column_usage : Array(ConstraintUsage)? = nil)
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
      # Constraints of the table, or `nil` if they were not retrieved.
      getter constraints : Array(ConstraintObject)?

      # Creates a `TableObject` metadata descriptor.
      def initialize(
        @name : String,
        @table_type : String,
        @columns : Array(ColumnObject)? = nil,
        @constraints : Array(ConstraintObject)? = nil,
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

    # Statistic about a table or column, as returned by `Connection#get_statistics`.
    #
    # ```
    # Arrow::ADBC::Statistic.new("main", nil, "orders", Arrow::ADBC::StatisticKey::ROW_COUNT, 42_i64)
    # ```
    struct Statistic
      # Types of `#value`. Counts are `Int64` if exact and `Float64` if approximate.
      alias Value = Int64 | UInt64 | Float64 | Bytes

      # Catalog of the table.
      getter catalog : String?
      # Schema of the table.
      getter db_schema : String?
      # Name of the table.
      getter table_name : String
      # Name of the column, or `nil` if this is about the entire table.
      getter column_name : String?
      # What the value means: one of `StatisticKey`, or a driver-specific number from 1024 on.
      getter key : Int16
      # Value of the statistic.
      getter value : Value
      # Whether the value is an estimate.
      getter? approximate : Bool

      # Creates a `Statistic`.
      def initialize(
        @catalog : String?,
        @db_schema : String?,
        @table_name : String,
        @key : Int16,
        @value : Value,
        *,
        @column_name : String? = nil,
        @approximate : Bool = false,
      )
      end
    end

    # Arrow schemas for ADBC 1.1.0 metadata streams (`get_info`, `get_table_types`, `get_objects`,
    # `get_statistics`, `get_statistic_names`).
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
        Arrow::Field.new("info_value", Arrow::FlightSql::InfoValues.union_type("int64_value", nullable: true), nullable: true),
      ])

      # Schema for `Connection#get_table_types` (`table_type`).
      GET_TABLE_TYPES = Arrow::Schema.new([
        Arrow::Field.new("table_type", Arrow::DataType.utf8_view, nullable: false),
      ])

      # Struct `DataType` for individual column entries inside `GET_OBJECTS`.
      COLUMN_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("column_name", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("ordinal_position", Arrow::DataType.int32, nullable: true),
        Arrow::Field.new("remarks", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_data_type", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("xdbc_type_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_column_size", Arrow::DataType.int32, nullable: true),
        Arrow::Field.new("xdbc_decimal_digits", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("xdbc_num_prec_radix", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("xdbc_nullable", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("xdbc_column_def", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_sql_data_type", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("xdbc_datetime_sub", Arrow::DataType.int16, nullable: true),
        Arrow::Field.new("xdbc_char_octet_length", Arrow::DataType.int32, nullable: true),
        Arrow::Field.new("xdbc_is_nullable", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_scope_catalog", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_scope_schema", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_scope_table", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("xdbc_is_autoincrement", Arrow::DataType.boolean, nullable: true),
        Arrow::Field.new("xdbc_is_generatedcolumn", Arrow::DataType.boolean, nullable: true),
      ])

      # Struct `DataType` for the columns a foreign key refers to inside `CONSTRAINT_STRUCT_TYPE`.
      USAGE_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("fk_catalog", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("fk_db_schema", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("fk_table", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("fk_column_name", Arrow::DataType.utf8_view, nullable: false),
      ])

      # Struct `DataType` for individual constraint entries inside `GET_OBJECTS`.
      CONSTRAINT_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("constraint_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("constraint_type", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("constraint_column_names", Arrow::DataType.list(Arrow::DataType.utf8_view), nullable: false),
        Arrow::Field.new("constraint_column_usage", Arrow::DataType.list(USAGE_STRUCT_TYPE), nullable: true),
      ])

      # List `DataType` of `COLUMN_STRUCT_TYPE` entries inside `TABLE_STRUCT_TYPE`.
      COLUMNS_LIST_TYPE = Arrow::DataType.list(COLUMN_STRUCT_TYPE)

      # Struct `DataType` for individual table entries inside `GET_OBJECTS`.
      TABLE_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("table_name", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("table_type", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("table_columns", COLUMNS_LIST_TYPE, nullable: true),
        Arrow::Field.new("table_constraints", Arrow::DataType.list(CONSTRAINT_STRUCT_TYPE), nullable: true),
      ])

      # List `DataType` of `TABLE_STRUCT_TYPE` entries inside `SCHEMA_STRUCT_TYPE`.
      TABLES_LIST_TYPE = Arrow::DataType.list(TABLE_STRUCT_TYPE)

      # Struct `DataType` for individual database schema entries inside `GET_OBJECTS`.
      SCHEMA_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("db_schema_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("db_schema_tables", TABLES_LIST_TYPE, nullable: true),
      ])

      # List `DataType` of `SCHEMA_STRUCT_TYPE` entries inside `GET_OBJECTS`.
      SCHEMAS_LIST_TYPE = Arrow::DataType.list(SCHEMA_STRUCT_TYPE)

      # Top-level schema for `Connection#get_objects` (`catalog_name`, `catalog_db_schemas`).
      GET_OBJECTS = Arrow::Schema.new([
        Arrow::Field.new("catalog_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("catalog_db_schemas", SCHEMAS_LIST_TYPE, nullable: true),
      ])

      # `DataType` of the values inside `GET_STATISTICS`.
      STATISTIC_VALUE_TYPE = Arrow::DataType.union([
        Arrow::Field.new("int64", Arrow::DataType.int64, nullable: true),
        Arrow::Field.new("uint64", Arrow::DataType.uint64, nullable: true),
        Arrow::Field.new("float64", Arrow::DataType.float64, nullable: true),
        Arrow::Field.new("binary", Arrow::DataType.binary_view, nullable: true),
      ], Arrow::UnionMode::Dense)

      # Struct `DataType` for individual statistics inside `GET_STATISTICS`.
      STATISTIC_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("table_name", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("column_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("statistic_key", Arrow::DataType.int16, nullable: false),
        Arrow::Field.new("statistic_value", STATISTIC_VALUE_TYPE, nullable: false),
        Arrow::Field.new("statistic_is_approximate", Arrow::DataType.boolean, nullable: false),
      ])

      # Struct `DataType` for individual database schemas inside `GET_STATISTICS`.
      STATISTICS_SCHEMA_STRUCT_TYPE = Arrow::DataType.struct_type([
        Arrow::Field.new("db_schema_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("db_schema_statistics", Arrow::DataType.list(STATISTIC_STRUCT_TYPE), nullable: false),
      ])

      # Schema for `Connection#get_statistics` (`catalog_name`, `catalog_db_schemas`).
      GET_STATISTICS = Arrow::Schema.new([
        Arrow::Field.new("catalog_name", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("catalog_db_schemas", Arrow::DataType.list(STATISTICS_SCHEMA_STRUCT_TYPE), nullable: false),
      ])

      # Schema for `Connection#get_statistic_names` (`statistic_name`, `statistic_key`).
      GET_STATISTIC_NAMES = Arrow::Schema.new([
        Arrow::Field.new("statistic_name", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("statistic_key", Arrow::DataType.int16, nullable: false),
      ])

      # Returns `GET_STATISTICS`.
      def get_statistics : Arrow::Schema
        GET_STATISTICS
      end

      # Returns `GET_STATISTIC_NAMES`.
      def get_statistic_names : Arrow::Schema
        GET_STATISTIC_NAMES
      end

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
      #
      # The values may have any type of `Arrow::FlightSql::InfoValue`. Strings for standard codes
      # that have a boolean or integer value are converted.
      def build_info_stream(
        info_map : Hash(UInt32, _),
        info_codes : Array(UInt32)?,
        pool : Arrow::MemoryPool,
      ) : Arrow::BatchStream
        info = {} of UInt32 => Arrow::FlightSql::InfoValue
        info_map.each { |code, value| info[code] = standard_value(code, value) }
        Arrow::FlightSql::InfoValues.stream(MetadataSchemas.get_info, info, info_codes, pool)
      end

      private def standard_value(code : UInt32, value : Arrow::FlightSql::InfoValue) : Arrow::FlightSql::InfoValue
        return value unless value.is_a?(String)
        case code
        when InfoCode::VENDOR_SQL, InfoCode::VENDOR_SUBSTRAIT
          value.in?("true", "1")
        when InfoCode::DRIVER_ADBC_VERSION
          value.to_i64? || raise Error.new(StatusCode::INVALID_ARGUMENT, "Invalid ADBC version #{value.inspect}")
        else
          value
        end
      end

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_INFO` into a `Hash` of
      # the values by code, and closes it.
      def parse_info_values(stream : Arrow::BatchStream) : Hash(UInt32, Arrow::FlightSql::InfoValue)
        Arrow::FlightSql::InfoValues.read(stream)
      end

      # Like `#parse_info_values`, with all values converted to strings.
      def parse_info_stream(stream : Arrow::BatchStream) : Hash(UInt32, String)
        parse_info_values(stream).transform_values(&.to_s)
      end

      # Encodes `statistics` into an `Arrow::BatchStream` matching
      # `MetadataSchemas::GET_STATISTICS`.
      def build_statistics_stream(statistics : Array(Statistic), pool : Arrow::MemoryPool) : Arrow::BatchStream
        catalogs = statistics.group_by(&.catalog)
        schemas = catalogs.map do |_, entries|
          cells(entries.group_by(&.db_schema).to_a) do |(name, rows)|
            row(name, cells(rows) { |entry| row(entry.table_name, entry.column_name, entry.key, entry.value, entry.approximate?) })
          end
        end
        build_stream(MetadataSchemas.get_statistics, [catalogs.keys.map { |name| Cell.new(name) }, schemas], pool)
      end

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_STATISTICS`.
      def parse_statistics_stream(stream : Arrow::BatchStream) : Array(Statistic)
        statistics = [] of Statistic
        stream.each_batch do |batch|
          begin
            catalogs = batch["catalog_name"]
            schemas = batch["catalog_db_schemas"]
            batch.row_count.times do |i|
              catalog = string?(catalogs, i)
              list?(schemas, i) do |entries, j|
                db_schema = text?(entries, "db_schema_name", j)
                list?(field?(entries, "db_schema_statistics"), j) do |rows, k|
                  statistics << parse_statistic(catalog, db_schema, rows, k)
                end
              end
            end
          ensure
            batch.release
          end
        end
        statistics
      end

      private def parse_statistic(catalog : String?, db_schema : String?, rows : Arrow::StructArray, i : Int32) : Statistic
        Statistic.new(
          catalog, db_schema, text?(rows, "table_name", i) || "",
          int16?(rows, "statistic_key", i) || raise(Error.new(StatusCode::INVALID_DATA, "Statistic without key")),
          statistic_value?(field?(rows, "statistic_value"), i) || raise(Error.new(StatusCode::INVALID_DATA, "Statistic without value")),
          column_name: text?(rows, "column_name", i),
          approximate: bool?(rows, "statistic_is_approximate", i) || false,
        )
      end

      private def statistic_value?(array : Arrow::ColumnArray?, i : Int32) : Statistic::Value?
        return nil unless array.is_a?(Arrow::UnionArray)
        array, i = array.locate(i)
        case array
        when Arrow::Int64Array, Arrow::UInt64Array, Arrow::Float64Array then array[i]
        when Arrow::BinaryViewArray                                     then array[i].try(&.dup)
        end
      end

      # Encodes the `names` of driver-specific statistics by key into an `Arrow::BatchStream`
      # matching `MetadataSchemas::GET_STATISTIC_NAMES`.
      def build_statistic_names_stream(names : Hash(Int16, String), pool : Arrow::MemoryPool) : Arrow::BatchStream
        columns = [names.values.map { |name| Cell.new(name) }, names.keys.map { |key| Cell.new(key) }]
        build_stream(MetadataSchemas.get_statistic_names, columns, pool)
      end

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_STATISTIC_NAMES` into the
      # names by key.
      def parse_statistic_names_stream(stream : Arrow::BatchStream) : Hash(Int16, String)
        names = {} of Int16 => String
        stream.each_batch do |batch|
          begin
            keys = batch["statistic_key"].as?(Arrow::Int16Array)
            batch.row_count.times do |i|
              key, name = keys.try(&.[i]), string?(batch["statistic_name"], i)
              names[key] = name if key && name
            end
          ensure
            batch.release
          end
        end
        names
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
            col = batch["table_type"].as?(Arrow::Utf8ViewArray) ||
                  raise Error.new(StatusCode::INVALID_DATA, "Metadata has table_type of another type than string")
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
        names = catalogs.map { |catalog| Cell.new(catalog.name.presence) }
        schemas = catalogs.map { |catalog| cells(catalog.db_schemas) { |entry| schema_cell(entry) } }
        build_stream(MetadataSchemas.get_objects, [names, schemas], pool)
      end

      # Returns a stream of one batch with the cells of each column, or of none without rows.
      private def build_stream(schema : Arrow::Schema, cells : Array(Array(Cell)), pool : Arrow::MemoryPool) : Arrow::BatchStream
        return Arrow::SingleBatchStream.new(schema, nil) if cells.first.empty?
        columns = [] of Arrow::ColumnArray
        begin
          cells.each_with_index { |column, index| columns << build_array(schema[index].data_type, column, pool) }
          Arrow::SingleBatchStream.new(schema, Arrow::RecordBatch.new(schema, columns))
        rescue ex
          columns.each(&.release)
          raise ex
        end
      end

      # :nodoc:
      #
      # Value of any type inside `MetadataSchemas`; an array stands for a list or struct.
      struct Cell
        getter raw : String | Int32 | Int16 | Bool | Statistic::Value | Array(Cell) | Nil

        def initialize(@raw)
        end
      end

      private def cells(items : Array(T)?, & : T -> Cell) : Cell forall T
        Cell.new(items.try(&.map { |item| yield item }))
      end

      private def row(*values) : Cell
        Cell.new(values.to_a.map { |value| value.is_a?(Cell) ? value : Cell.new(value) })
      end

      private def schema_cell(schema : SchemaObject) : Cell
        row(schema.name.presence, cells(schema.tables) { |table| table_cell(table) })
      end

      private def table_cell(table : TableObject) : Cell
        row(
          table.name,
          table.table_type,
          cells(table.columns) { |column| column_cell(column) },
          cells(table.constraints) { |constraint| constraint_cell(constraint) },
        )
      end

      private def column_cell(column : ColumnObject) : Cell
        xdbc = column.xdbc
        row(
          column.name, column.ordinal_position, column.remarks, xdbc.data_type, column.xdbc_type_name,
          xdbc.column_size, xdbc.decimal_digits, xdbc.num_prec_radix, xdbc.nullable, xdbc.column_def,
          xdbc.sql_data_type, xdbc.datetime_sub, xdbc.char_octet_length, xdbc.is_nullable,
          xdbc.scope_catalog, xdbc.scope_schema, xdbc.scope_table, xdbc.autoincrement?, xdbc.generated?,
        )
      end

      private def constraint_cell(constraint : ConstraintObject) : Cell
        row(
          constraint.name,
          constraint.type,
          cells(constraint.column_names) { |name| Cell.new(name) },
          cells(constraint.column_usage) { |usage| row(usage.catalog, usage.db_schema, usage.table, usage.column) },
        )
      end

      # Builds a column of `type`, one element per cell.
      private def build_array(type : Arrow::DataType, cells : Array(Cell), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        case type
        when .list?       then build_list(type, cells, pool)
        when .struct?     then build_struct(type, cells, pool)
        when .union?      then build_statistic_values(type, cells, pool)
        when .boolean?    then Arrow::BooleanArray.from_nullable(cells.map(&.raw.as(Bool?)), pool: pool)
        when .signed_int? then build_int(type, cells, pool)
        else                   Arrow::Utf8ViewArray.from_nullable(cells.map(&.raw.as(String?)), pool: pool)
        end
      end

      private def build_statistic_values(type : Arrow::DataType, cells : Array(Cell), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        values = cells.map(&.raw.as(Statistic::Value))
        builder = Arrow::UnionArrayBuilder.new(type, values.size, pool)
        begin
          values.each do |value|
            builder.append(case value
            in Int64   then 0
            in UInt64  then 1
            in Float64 then 2
            in Bytes   then 3
            end)
          end
          Arrow::Handles.collect do |handles|
            children = [] of Arrow::ColumnArray
            children << handles.add(Arrow::Int64Array.from_values(values.select(Int64), pool: pool))
            children << handles.add(Arrow::UInt64Array.from_values(values.select(UInt64), pool: pool))
            children << handles.add(Arrow::Float64Array.from_values(values.select(Float64), pool: pool))
            children << handles.add(Arrow::BinaryViewArray.from_values(values.select(Bytes), pool: pool))
            builder.finish(children)
          end
        ensure
          builder.release
        end
      end

      private def build_int(type : Arrow::DataType, cells : Array(Cell), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        if type == Arrow::DataType.int16
          Arrow::Int16Array.from_nullable(cells.map(&.raw.as(Int16?)), pool: pool)
        else
          Arrow::Int32Array.from_nullable(cells.map(&.raw.as(Int32?)), pool: pool)
        end
      end

      private def build_list(type : Arrow::DataType, cells : Array(Cell), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        builder = Arrow::ListArrayBuilder.new(cells.size, pool: pool)
        begin
          elements = [] of Cell
          cells.each do |cell|
            if items = cell.raw.as(Array(Cell)?)
              builder.append_list(items.size)
              elements.concat(items)
            else
              builder.append_null
            end
          end
          values = build_array(type.list_element_type, elements, pool)
          begin
            builder.finish(values, type)
          rescue ex
            values.release
            raise ex
          end
        ensure
          builder.release
        end
      end

      private def build_struct(type : Arrow::DataType, cells : Array(Cell), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        fields = type.struct_fields
        children = Array(Arrow::ColumnArray).new(fields.size)
        begin
          fields.each_with_index do |(_, field_type), index|
            children << build_array(field_type, cells.map(&.raw.as(Array(Cell))[index]), pool)
          end
          Arrow::StructArray.new(fields.map(&.[0]), children, cells.size, nil, type)
        rescue ex
          children.each(&.release)
          raise ex
        end
      end

      # Consumes an `Arrow::BatchStream` matching `MetadataSchemas::GET_OBJECTS` into `Array(CatalogObject)`.
      # Fields the stream does not have are left out.
      def parse_objects_stream(stream : Arrow::BatchStream) : Array(CatalogObject)
        catalogs = [] of CatalogObject
        stream.each_batch do |batch|
          begin
            names = batch["catalog_name"]
            schemas = batch["catalog_db_schemas"]
            batch.row_count.times do |i|
              catalogs << CatalogObject.new(string?(names, i) || "", list?(schemas, i) { |entries, j| parse_schema(entries, j) })
            end
          ensure
            batch.release
          end
        end
        catalogs
      end

      private def parse_schema(entries : Arrow::StructArray, i : Int32) : SchemaObject
        SchemaObject.new(
          text?(entries, "db_schema_name", i) || "",
          list?(field?(entries, "db_schema_tables"), i) { |tables, j| parse_table(tables, j) },
        )
      end

      private def parse_table(entries : Arrow::StructArray, i : Int32) : TableObject
        TableObject.new(
          text?(entries, "table_name", i) || "",
          text?(entries, "table_type", i) || "TABLE",
          list?(field?(entries, "table_columns"), i) { |columns, j, first| parse_column(columns, j, j - first + 1) },
          list?(field?(entries, "table_constraints"), i) { |constraints, j| parse_constraint(constraints, j) },
        )
      end

      private def parse_column(entries : Arrow::StructArray, i : Int32, position : Int32) : ColumnObject
        ColumnObject.new(
          name: text?(entries, "column_name", i) || "",
          ordinal_position: int32?(entries, "ordinal_position", i) || position,
          xdbc_type_name: text?(entries, "xdbc_type_name", i) || "",
          remarks: text?(entries, "remarks", i),
          xdbc: ColumnXdbc.new(
            data_type: int16?(entries, "xdbc_data_type", i),
            column_size: int32?(entries, "xdbc_column_size", i),
            decimal_digits: int16?(entries, "xdbc_decimal_digits", i),
            num_prec_radix: int16?(entries, "xdbc_num_prec_radix", i),
            nullable: int16?(entries, "xdbc_nullable", i),
            column_def: text?(entries, "xdbc_column_def", i),
            sql_data_type: int16?(entries, "xdbc_sql_data_type", i),
            datetime_sub: int16?(entries, "xdbc_datetime_sub", i),
            char_octet_length: int32?(entries, "xdbc_char_octet_length", i),
            is_nullable: text?(entries, "xdbc_is_nullable", i),
            scope_catalog: text?(entries, "xdbc_scope_catalog", i),
            scope_schema: text?(entries, "xdbc_scope_schema", i),
            scope_table: text?(entries, "xdbc_scope_table", i),
            autoincrement: bool?(entries, "xdbc_is_autoincrement", i),
            generated: bool?(entries, "xdbc_is_generatedcolumn", i),
          ),
        )
      end

      private def parse_constraint(entries : Arrow::StructArray, i : Int32) : ConstraintObject
        usage = list?(field?(entries, "constraint_column_usage"), i) do |columns, j|
          ConstraintUsage.new(
            text?(columns, "fk_catalog", j), text?(columns, "fk_db_schema", j),
            text?(columns, "fk_table", j) || "", text?(columns, "fk_column_name", j) || "",
          )
        end
        names = [] of String
        if (lists = field?(entries, "constraint_column_names").as?(Arrow::ListArray)) && !lists.null?(i)
          first, last = lists.value_range(i)
          (first...last).each { |j| names << (string?(lists.values, j) || "") }
        end
        ConstraintObject.new(text?(entries, "constraint_name", i), text?(entries, "constraint_type", i) || "", names, usage)
      end

      private def field?(entries : Arrow::StructArray, name : String) : Arrow::ColumnArray?
        index = entries.field_names.index(name)
        entries.child(index) if index
      end

      # Maps the structs of list `i`, given their array, index and the index of the first one.
      private def list?(array : Arrow::ColumnArray?, i : Int32, & : Arrow::StructArray, Int32, Int32 -> T) : Array(T)? forall T
        return nil unless array.is_a?(Arrow::ListArray) && !array.null?(i)
        first, last = array.value_range(i)
        entries = array.values
        return [] of T if first == last
        raise Error.new(StatusCode::INVALID_DATA, "Metadata has a list of #{entries.data_type} instead of structs") unless entries.is_a?(Arrow::StructArray)
        Array(T).new(last - first) { |offset| yield entries, first + offset, first }
      end

      private def string?(array : Arrow::ColumnArray?, i : Int32) : String?
        array.as?(Arrow::Utf8ViewArray).try(&.[i])
      end

      private def text?(entries : Arrow::StructArray, name : String, i : Int32) : String?
        string?(field?(entries, name), i)
      end

      private def int32?(entries : Arrow::StructArray, name : String, i : Int32) : Int32?
        field?(entries, name).as?(Arrow::Int32Array).try(&.[i])
      end

      private def int16?(entries : Arrow::StructArray, name : String, i : Int32) : Int16?
        field?(entries, name).as?(Arrow::Int16Array).try(&.[i])
      end

      private def bool?(entries : Arrow::StructArray, name : String, i : Int32) : Bool?
        field?(entries, name).as?(Arrow::BooleanArray).try(&.[i])
      end
    end
  end
end
