require "json"
require "../src/querious-adbc"

module AdbcBench
  struct BenchResult
    include JSON::Serializable

    getter name : String
    getter iterations : Int32
    getter min_ms : Float64
    getter median_ms : Float64
    getter p95_ms : Float64
    getter ops_per_sec : Float64
    getter items_per_sec : Float64
    getter unit : String

    def initialize(
      @name : String,
      @iterations : Int32,
      @min_ms : Float64,
      @median_ms : Float64,
      @p95_ms : Float64,
      @ops_per_sec : Float64,
      @items_per_sec : Float64,
      @unit : String,
    )
    end
  end

  struct BenchReport
    include JSON::Serializable

    getter shard : String
    getter benchmarks : Array(BenchResult)

    def initialize(@shard : String, @benchmarks : Array(BenchResult))
    end
  end

  def self.measure(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    &block : -> Nil
  ) : BenchResult
    warmup.times { block.call }

    times = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      block.call
      times << (Time.instant - t0).total_milliseconds
    end

    times.sort!
    min_ms = times.first
    mid = times.size // 2
    median_ms = times.size.odd? ? times[mid] : (times[mid - 1] + times[mid]) / 2.0
    p95_idx = ((times.size * 0.95).ceil.to_i - 1).clamp(0, times.size - 1)
    p95_ms = times[p95_idx]

    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    BenchResult.new(
      name: name,
      iterations: iterations,
      min_ms: min_ms.round(3),
      median_ms: median_ms.round(3),
      p95_ms: p95_ms.round(3),
      ops_per_sec: ops_per_sec.round(1),
      items_per_sec: items_per_sec.round(1),
      unit: unit,
    )
  end

  def self.print_table(report : BenchReport) : Nil
    puts "Benchmark: #{report.shard}"
    puts "-" * 96
    printf("%-34s %5s %9s %9s %9s %14s %s\n", "Name", "Iters", "Min(ms)", "Med(ms)", "P95(ms)", "Throughput", "Unit")
    puts "-" * 96
    report.benchmarks.each do |b|
      printf(
        "%-34s %5d %9.3f %9.3f %9.3f %14.1f %s\n",
        b.name, b.iterations, b.min_ms, b.median_ms, b.p95_ms, b.items_per_sec, b.unit
      )
    end
    puts "-" * 96
  end

  def self.run : Nil
    json_mode = ARGV.includes?("--json")
    results = [] of BenchResult

    pool = Querious::Columnar::MemoryPool.new
    session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

    schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
      Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: false),
    ])

    regions = ["us-east", "us-west", "eu-west", "ap-south", "sa-east"]
    row_count = 10_000
    batch = Querious::Columnar::RecordBatch.new(schema, [
      Querious::Columnar::Int64Array.from_values(Array(Int64).new(row_count) { |i| i.to_i64 }, pool: pool),
      Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(row_count) { |i| regions[i % regions.size] }, pool: pool),
      Querious::Columnar::Float64Array.from_values(Array(Float64).new(row_count) { |i| ((i % 250) + 1) * 1.5 }, pool: pool),
      Querious::Columnar::BooleanArray.from_values(Array(Bool).new(row_count) { |i| (i % 4) != 0 }, pool: pool),
    ] of Querious::Columnar::ColumnArray)
    sales_tbl = session.register_batches("sales", schema, [batch])

    uri = "querious://adbc-bench-#{session.object_id}"
    Querious::Adbc::LocalDriver.register_session(uri, session)

    local_db = Querious::Adbc::LocalDriver.new(session: session).open
    local_conn = local_db.connect

    c_client = Querious::Adbc::CDriverClient.querious_local(pool: pool)
    c_db = c_client.open({"uri" => uri})
    c_conn = c_db.connect

    fed_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
    fed_session.register_table("remote_sales", Querious::Adbc::AdbcTableProvider.new(local_conn, "sales"))

    begin
      agg_sql = "SELECT region, SUM(amount) AS total, COUNT(*) AS cnt FROM sales WHERE active = true GROUP BY region ORDER BY total DESC"

      # 1. LocalDriver SQL aggregation over 10k rows
      results << measure("adbc_local_query_10k", row_count.to_i64, "rows/s", warmup: 2, iterations: 12) do
        _s, batches = local_conn.query(agg_sql)
        begin
          raise "Unexpected groups" unless batches.sum(&.row_count) == 5
        ensure
          batches.each(&.release)
        end
      end

      # 2. C ABI round-trip (querious_adbc_driver_init -> CAdbcDriver -> ArrowArrayStream -> CDriverClient)
      results << measure("adbc_c_abi_roundtrip_10k", row_count.to_i64, "rows/s", warmup: 2, iterations: 12) do
        _s, batches = c_conn.query("SELECT id, region, amount FROM sales")
        begin
          raise "Unexpected row count" unless batches.sum(&.row_count) == row_count
        ensure
          batches.each(&.release)
        end
      end

      # 3. LocalDriver bulk ingest (Replace 10k rows)
      ingest_batch = batch.retain
      begin
        results << measure("adbc_local_ingest_10k", row_count.to_i64, "rows/s", warmup: 2, iterations: 12) do
          local_conn.new_statement do |stmt|
            n = stmt.ingest("bench_ingest", ingest_batch, mode: Querious::Adbc::IngestMode::Replace)
            raise "Unexpected ingest count: #{n}" unless n == row_count.to_i64
          end
        end
      ensure
        ingest_batch.release
        local_db.release_ingested
      end

      # 4. Federated AdbcTableProvider projection + WHERE pushdown over 10k rows
      results << measure("adbc_federated_scan_10k", row_count.to_i64, "rows/s", warmup: 2, iterations: 12) do
        batches = fed_session.collect(
          fed_session.sql("SELECT region, SUM(amount) AS total FROM remote_sales WHERE active = true AND amount > 100.0 GROUP BY region")
        )
        begin
          raise "Empty federated result" if batches.empty?
        ensure
          batches.each(&.release)
        end
      end
    ensure
      c_conn.close
      c_db.close
      c_client.close
      local_conn.close
      local_db.close
      Querious::Adbc::LocalDriver.unregister_session(uri)
      sales_tbl.release
      pool.trim_cache
    end

    report = BenchReport.new("querious-adbc", results)
    if json_mode
      puts report.to_json
    else
      print_table(report)
    end
  end
end

AdbcBench.run
