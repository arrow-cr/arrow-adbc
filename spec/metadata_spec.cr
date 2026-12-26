require "./spec_helper"

private alias ADBC = Arrow::ADBC

private def nullability(type : Arrow::DataType) : Hash(String, Bool)
  type.child_fields.not_nil!.to_h { |field| {field.name, field.nullable?} }
end

describe "ADBC metadata" do
  it "round-trips statistics of all value types" do
    with_checked_pool do |pool|
      statistics = [
        ADBC::Statistic.new("c", "s", "t", ADBC::StatisticKey::ROW_COUNT, 5_i64),
        ADBC::Statistic.new("c", "s", "t", ADBC::StatisticKey::NULL_COUNT, 0.5, column_name: "a", approximate: true),
        ADBC::Statistic.new("c", nil, "u", ADBC::StatisticKey::MAX_VALUE, UInt64::MAX, column_name: "b"),
        ADBC::Statistic.new(nil, nil, "v", 1024_i16, "a rather long binary value".to_slice),
      ]
      stream = ADBC::MetadataCodec.build_statistics_stream(statistics, pool)
      stream.schema.should eq(ADBC::MetadataSchemas::GET_STATISTICS)
      ADBC::MetadataCodec.parse_statistics_stream(stream).should eq(statistics)
      ADBC::MetadataCodec.parse_statistics_stream(ADBC::MetadataCodec.build_statistics_stream([] of ADBC::Statistic, pool)).should be_empty

      names = {1024_i16 => "mine.histogram", 1025_i16 => "mine.other"}
      ADBC::MetadataCodec.parse_statistic_names_stream(ADBC::MetadataCodec.build_statistic_names_stream(names, pool)).should eq(names)
    end
  end

  it "raises Arrow::ADBC::Error for table types that are not strings" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("table_type", Arrow::DataType.int32)])
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int32Array.from_values([1], pool: pool)] of Arrow::ColumnArray)
      error = expect_raises(ADBC::Error, "table_type") do
        ADBC::MetadataCodec.parse_table_types_stream(Arrow::SingleBatchStream.new(schema, batch))
      end
      error.status.should eq(ADBC::StatusCode::INVALID_DATA)
    end
  end

  it "exports strings to C as utf8, not as views" do
    with_checked_pool do |pool|
      long = "a string that does not fit into a view"
      catalogs = [
        ADBC::CatalogObject.new("", nil),
        ADBC::CatalogObject.new(long, [ADBC::SchemaObject.new("é", [
          ADBC::TableObject.new(long * 2, "TABLE", [ADBC::ColumnObject.new("a", 1), ADBC::ColumnObject.new(long, 2, "INT", "")]),
          ADBC::TableObject.new("t", "VIEW", nil, [ADBC::ConstraintObject.new(nil, "UNIQUE", ["a", long])]),
        ])]),
      ]
      expected = ADBC::MetadataCodec.parse_objects_stream(ADBC::MetadataCodec.build_objects_stream(catalogs, pool))
      source = ADBC::MetadataCodec.build_objects_stream(catalogs, pool)
      stream = ADBC::StreamBridge.export_batch_stream(source, pool, plain_strings: true)
      schema = Arrow::ArrowCABI::ArrowSchema.new
      stream.get_schema.call(pointerof(stream), pointerof(schema)).should eq(0)
      String.new(schema.children[0].value.format).should eq("u")
      Arrow::CDataInterface.release_schema(pointerof(schema))
      reader = ADBC::StreamBridge.import_batch_stream(pointerof(stream), pool)
      ADBC::MetadataCodec.parse_objects_stream(reader).should eq(expected)
      reader.close
    end
  end

  it "splits batches whose strings exceed the offsets of utf8" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("s", Arrow::DataType.utf8_view), Arrow::Field.new("b", Arrow::DataType.binary_view)])
      split = ->(texts : Array(String?), blobs : Array(Bytes)) do
        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Utf8ViewArray.from_nullable(texts, pool: pool), Arrow::BinaryViewArray.from_values(blobs, pool: pool),
        ] of Arrow::ColumnArray)
        ADBC::PlainStrings.split(batch, 10_i64).map { |part| part.row_count.tap { part.release } }
      end
      none = Bytes.empty
      split.call(["12345", nil, "12345"], [none] * 3).should eq([3])
      split.call(["123456", nil, "12345", "x"], [none] * 4).should eq([2, 2])
      split.call(["1" * 40, "2"] of String?, [none] * 2).should eq([1, 1])
      split.call(["123456", "123456", nil], [none, Bytes.new(9), Bytes.new(2)]).should eq([1, 1, 1])
      split.call([] of String?, [] of Bytes).should eq([0])
    end
  end

  it "keeps a converted child that outlives its parent" do
    with_checked_pool do |pool|
      source = ADBC::MetadataCodec.build_table_types_stream(["TABLE", "a rather long table type"], pool)
      stream = ADBC::StreamBridge.export_batch_stream(source, pool, plain_strings: true)
      array = Arrow::ArrowCABI::ArrowArray.new
      stream.get_next.call(pointerof(stream), pointerof(array)).should eq(0)
      child = array.children[0].value
      array.children[0].value.release = Proc(Arrow::ArrowCABI::ArrowArray*, Void).new(Pointer(Void).null, Pointer(Void).null)
      Arrow::CDataInterface.release_array(pointerof(array))
      child.n_buffers.should eq(3)
      Slice.new(child.buffers[1].as(Int32*), 3).should eq(Slice[0, 5, 29])
      String.new(child.buffers[2].as(UInt8*), 29).should eq("TABLEa rather long table type")
      Arrow::CDataInterface.release_array(pointerof(child))
      stream.release.call(pointerof(stream))
    end
  end

  it "converts info given as strings to the standard types" do
    with_checked_pool do |pool|
      info = {ADBC::InfoCode::VENDOR_SQL => "true", ADBC::InfoCode::VENDOR_SUBSTRAIT => "false", ADBC::InfoCode::DRIVER_ADBC_VERSION => "1001000"}
      values = ADBC::MetadataCodec.parse_info_values(ADBC::MetadataCodec.build_info_stream(info, nil, pool))
      values.should eq({3_u32 => true, 4_u32 => false, 103_u32 => 1_001_000_i64})
    end
  end

  it "marks the same fields as not nullable as adbc.h" do
    ADBC::MetadataSchemas.get_info.fields.map(&.nullable?).should eq([false, true])
    union = ADBC::MetadataSchemas.get_info[1].data_type
    nullability(union).should eq({
      "string_value" => true, "bool_value" => true, "int64_value" => true, "int32_bitmask" => true,
      "string_list" => true, "int32_to_int32_list_map" => true,
    })
    union.union_type_ids.should eq([0, 1, 2, 3, 4, 5])
    nullability(ADBC::MetadataSchemas.table_struct_type).should eq({"table_name" => false, "table_type" => false, "table_columns" => true, "table_constraints" => true})
    nullability(ADBC::MetadataSchemas.column_struct_type).select { |_, nullable| !nullable }.keys.should eq(["column_name"])
    nullability(ADBC::MetadataSchemas::CONSTRAINT_STRUCT_TYPE).should eq({
      "constraint_name" => true, "constraint_type" => false, "constraint_column_names" => false, "constraint_column_usage" => true,
    })
    nullability(ADBC::MetadataSchemas::USAGE_STRUCT_TYPE).should eq({"fk_catalog" => true, "fk_db_schema" => true, "fk_table" => false, "fk_column_name" => false})
    nullability(ADBC::MetadataSchemas::STATISTIC_STRUCT_TYPE).should eq({
      "table_name" => false, "column_name" => true, "statistic_key" => false, "statistic_value" => false, "statistic_is_approximate" => false,
    })
  end

  it "maps every Arrow type to an XDBC type" do
    utf8 = Arrow::DataType.utf8_view
    int32 = Arrow::DataType.int32
    micro = Arrow::TimeUnit::Microsecond
    {
      Arrow::DataType.null => 0, Arrow::DataType.boolean => -7, Arrow::DataType.int8 => -6, Arrow::DataType.uint8 => -6,
      Arrow::DataType.int16 => 5, Arrow::DataType.uint16 => 5, int32 => 4, Arrow::DataType.uint32 => 4,
      Arrow::DataType.int64 => -5, Arrow::DataType.uint64 => -5, Arrow::DataType.float16 => 6, Arrow::DataType.float32 => 6,
      Arrow::DataType.float64 => 6, Arrow::DataType.decimal32(5, 1) => 3, Arrow::DataType.decimal64(5, 1) => 3,
      Arrow::DataType.decimal128(5, 1) => 3, Arrow::DataType.decimal256(5, 1) => 3, utf8 => 12, Arrow::DataType.binary_view => -2,
      Arrow::DataType.fixed_size_binary(4) => -2, Arrow::DataType.date32 => 91, Arrow::DataType.date64 => 91,
      Arrow::DataType.time64(micro) => 92, Arrow::DataType.timestamp(micro) => 93, Arrow::DataType.duration(micro) => 10,
      Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano) => 10, Arrow::DataType.list(int32) => -3,
      Arrow::DataType.list_view(int32) => -3, Arrow::DataType.fixed_size_list(int32, 2) => -3,
      Arrow::DataType.struct_type([{"a", int32}]) => -3, Arrow::DataType.map(utf8, int32) => -3,
      Arrow::DataType.union([Arrow::Field.new("a", int32)]) => -3, Arrow::DataType.dictionary(int32, utf8) => 12,
      Arrow::DataType.run_end_encoded(Arrow::DataType.date32, int32) => 91,
    }.each do |type, code|
      ADBC::XdbcTypes.data_type(type).should eq(code)
      ADBC::XdbcTypes.describe(Arrow::Field.new("x", type), 1).xdbc.data_type.should eq(code)
    end
  end
end
