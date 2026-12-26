require "./spec_helper"

private alias Dialect = Arrow::ADBC::SqlDialect

private def literal(array : Arrow::ColumnArray, row : Int32 = 0) : String
  Arrow::ADBC::SqlUtils.format_column_literal(array, row)
ensure
  array.release
end

private def typed(values : Array(T), type : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
  Arrow::PrimitiveArray(T).from_values(values, data_type: type, pool: pool)
end

private def substituted(sql : String, dialect : Dialect = Dialect::Standard, literals = ["P", "Q"]) : String
  Arrow::ADBC::SqlUtils.substitute_literals(sql, literals, dialect)
end

describe "SqlUtils.substitute_literals" do
  it "finds the parameters each dialect has" do
    {
      "SELECT ?2, ?1"                   => "SELECT Q, P",
      "SELECT $2,$1::int, x$1, $0"      => "SELECT Q,P::int, x$1, $0",
      "SELECT a ? 'k' AND b = $1"       => "SELECT a ? 'k' AND b = P",
      "SELECT $$ ? $1 $$, $t$ $$?$t$,?" => "SELECT $$ ? $1 $$, $t$ $$?$t$,P",
      "SELECT E'\\'?', 'x''?', ?"       => "SELECT E'\\'?', 'x''?', P",
      "SELECT '\\', ?, 'name''?'"       => "SELECT '\\', P, 'name''?'",
      "SELECT `a?`, \"b\"\"?\", ?"      => "SELECT `a?`, \"b\"\"?\", P",
      "SELECT * FROM t LIMIT? OFFSET ?" => "SELECT * FROM t LIMIT P OFFSET Q",
      "SELECT $ ?, 'unfinished ?"       => "SELECT $ P, 'unfinished ?",
    }.each { |sql, expected| substituted(sql).should eq(expected) }

    postgres = Dialect::PostgreSQL
    substituted("SELECT /* /* ? */ ? */ ?", postgres).should eq("SELECT /* /* ? */ ? */ P")
    substituted("SELECT a ?| b, a ?& b, ?||'x'", postgres).should eq("SELECT a ?| b, a ?& b, P||'x'")
    mysql = Dialect::MySQL
    substituted("SELECT '\\'?', \"\\\"?\", ? # isn't it?\n, ?", mysql).should eq("SELECT '\\'?', \"\\\"?\", P # isn't it?\n, Q")
  end

  it "keeps literals apart from what surrounds them" do
    substituted("SELECT 1-?, ?::bigint", literals: ["-1", "-9223372036854775808"]).should eq("SELECT 1-(-1), (-9223372036854775808)::bigint")
    expect_raises(Arrow::ADBC::Error, /placeholder 3/) { substituted("SELECT $3") }
    expect_raises(Arrow::ADBC::Error, /too large/) { substituted("SELECT $99999999999") }
  end

  it "recognizes servers by name" do
    {
      "db_name" => "Unknown", "PostgreSQL" => "PostgreSQL", "CockroachDB" => "PostgreSQL", "duckdb" => "Standard", "MariaDB" => "MySQL",
      "Apache Hive" => "Spark", "archived" => "Unknown", "Google BigQuery" => "BigQuery", "Dremio" => "Standard",
    }.each { |name, dialect| Dialect.of_server(name).to_s.should eq(dialect) }
  end
end

describe "SqlUtils.format_column_literal" do
  it "escapes text such that it cannot end early in any dialect" do
    with_checked_pool do |pool|
      text = ->(value : String, dialect : Dialect) do
        array = Arrow::Utf8ViewArray.from_values([value], pool: pool)
        begin
          Arrow::ADBC::SqlUtils.format_column_literal(array, 0, dialect)
        ensure
          array.release
        end
      end
      value = "a\\'b"
      text.call(value, Dialect::Standard).should eq("'a\\''b'")
      text.call(value, Dialect::PostgreSQL).should eq("E'a\\\\''b'")
      text.call(value, Dialect::MySQL).should eq("'a\\\\''b'")
      text.call(value, Dialect::Spark).should eq("'a\\\\\\'b'")
      text.call("a\n", Dialect::BigQuery).should eq("'a\\n'")
      expect_raises(Arrow::ADBC::Error, /backslash/) { text.call(value, Dialect::Unknown) }
      text.call("it's", Dialect::Unknown).should eq("'it''s'")
      Dialect.values.each do |dialect|
        expect_raises(Arrow::ADBC::Error, /NUL/) { text.call("a\0b", dialect) }
        expect_raises(Arrow::ADBC::Error, /UTF-8/) { text.call(String.new(Bytes[0x61, 0xbf, 0x27]), dialect) }
      end
      expect_raises(Arrow::ADBC::Error, /NUL/) { Arrow::ADBC::SqlUtils.quote_identifier("a\0") }
      blob = Arrow::BinaryViewArray.from_values([Bytes[0, 255]], pool: pool)
      Arrow::ADBC::SqlUtils.format_column_literal(blob, 0, :postgre_sql).should eq("decode('00ff', 'hex')")
      Arrow::ADBC::SqlUtils.format_column_literal(blob, 0, :big_query).should eq("FROM_HEX('00ff')")
      blob.release
    end
  end

  it "writes temporal values as what they are, not as numbers" do
    with_checked_pool do |pool|
      literal(typed([19_000], Arrow::DataType.date32, pool)).should eq("DATE '2022-01-08'")
      literal(typed([-1], Arrow::DataType.date32, pool)).should eq("DATE '1969-12-31'")
      literal(typed([86_400_000_i64], Arrow::DataType.date64, pool)).should eq("DATE '1970-01-02'")
      literal(typed([3_723], Arrow::DataType.time32(Arrow::TimeUnit::Second), pool)).should eq("TIME '01:02:03'")
      literal(typed([3_723_000_001_i64], Arrow::DataType.time64(Arrow::TimeUnit::Microsecond), pool)).should eq("TIME '01:02:03.000001'")
      literal(typed([-1_i64], Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond), pool)).should eq("TIMESTAMP '1969-12-31 23:59:59.999999999'")
      literal(typed([1_500_i64], Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "Europe/Paris"), pool)).should eq("TIMESTAMP WITH TIME ZONE '1970-01-01 00:00:01.500+00:00'")
      literal(typed([-1_500_i64], Arrow::DataType.duration(Arrow::TimeUnit::Millisecond), pool)).should eq("INTERVAL '-1.5 seconds'")
      interval = Arrow::IntervalArray.from_month_day_nano([Arrow::IntervalMonthDayNano.new(14, -3, 5_000_000_000_i64)], pool: pool)
      literal(interval).should eq("INTERVAL '14 months -3 days 5 seconds'")
      expect_raises(Arrow::ADBC::Error, /years 1 to 9999/) { literal(typed([Int32::MAX], Arrow::DataType.date32, pool)) }
      expect_raises(Arrow::ADBC::Error, /no time of day/) { literal(typed([86_400], Arrow::DataType.time32(Arrow::TimeUnit::Second), pool)) }
    end
  end

  it "writes numbers, text and binary data" do
    with_checked_pool do |pool|
      literal(typed([-1234], Arrow::DataType.decimal32(9, 2), pool)).should eq("-12.34")
      literal(typed([5_i64], Arrow::DataType.decimal64(9, 3), pool)).should eq("0.005")
      literal(Arrow::Decimal128Array.from_values([150_i128], 10, 1, pool: pool)).should eq("15.0")
      literal(Arrow::Float16Array.from_values([Arrow::Float16.new(1.5_f32)], pool: pool)).should eq("1.5")
      literal(Arrow::UInt64Array.from_values([UInt64::MAX], pool: pool)).should eq("18446744073709551615")
      literal(Arrow::Utf8ViewArray.from_values(["it's"], pool: pool)).should eq("'it''s'")
      literal(Arrow::BinaryViewArray.from_values([Bytes[0, 255]], pool: pool)).should eq("X'00ff'")
      literal(Arrow::BooleanArray.from_nullable([nil, true], pool: pool), 1).should eq("TRUE")
      literal(Arrow::BooleanArray.from_nullable([nil, true], pool: pool)).should eq("NULL")
      expect_raises(Arrow::ADBC::Error, /NaN/) { literal(Arrow::Float64Array.from_values([Float64::NAN], pool: pool)) }
    end
  end

  it "writes nested and encoded values" do
    with_checked_pool do |pool|
      builder = Arrow::ListArrayBuilder.new(2, pool: pool)
      builder.append_list(1)
      builder.append_list(2)
      list = builder.finish(Arrow::Int32Array.from_nullable([7, nil, 9], pool: pool))
      builder.release
      struct_array = Arrow::StructArray.new(["l", "s"], [list, Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool)] of Arrow::ColumnArray, 2)
      literal(struct_array, 1).should eq("ROW(ARRAY[NULL, 9], 'b')")

      map = Arrow::MapArrayBuilder.new(1, pool: pool)
      map.append_map(2)
      entries = Arrow::StructArray.new(["key", "value"], [
        Arrow::Utf8ViewArray.from_values(["x", "y"], pool: pool), Arrow::Int32Array.from_values([1, 2], pool: pool),
      ] of Arrow::ColumnArray, 2)
      literal(map.finish(entries)).should eq("MAP(ARRAY['x', 'y'], ARRAY[1, 2])")
      map.release

      keys = Arrow::Int32Array.from_nullable([1, nil], pool: pool)
      dictionary = Arrow::DictionaryArray.new(keys, Arrow::Utf8ViewArray.from_values(["p", "q"], pool: pool))
      literal(dictionary.retain).should eq("'q'")
      literal(dictionary, 1).should eq("NULL")

      runs = Arrow::RunEndEncodedArrayBuilder.new(pool: pool)
      runs.append_run(3)
      literal(runs.finish(Arrow::Int32Array.from_values([4], pool: pool)), 2).should eq("4")
      runs.release
    end
  end
end
