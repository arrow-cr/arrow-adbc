require "file_utils"
require "./spec_helper"
require "./ledger_service"

private alias ADBC = Arrow::ADBC
private alias Flight = Arrow::Flight
private alias Status = Arrow::ADBC::StatusCode
private alias Options = Arrow::ADBC::Options

# Runs the block with a connection of the driver itself, and once more through its C ABI.
private def each_connection(options = {} of String => String, *, conn_options = {} of String => String, server_options = NamedTuple.new, scheme = "grpc", &)
  [false, true].each do |c_abi|
    with_checked_pool do |pool|
      service = LedgerService.new(pool)
      ctx = Fiber::ExecutionContext::Parallel.new("adbc-spec", maximum: 4)
      server = Flight::FlightServer.new(service, **server_options, pool: pool, exec_ctx: ctx)
      server.start
      begin
        driver = c_abi ? ADBC::CDriverClient.flight_sql(pool: pool) : ADBC::FlightSqlDriver.new(pool: pool)
        driver.open({"uri" => "#{scheme}://127.0.0.1:#{server.port}"}.merge(options)) do |db|
          db.connect(conn_options) { |conn| yield conn, service, db, pool }
        end
        driver.close if driver.is_a?(ADBC::CDriverClient)
        ADBC::AdbcDriverBridge.live_handles.should eq(0)
      ensure
        server.stop
      end
    end
  end
end

private def status_of(& : -> _) : Status
  expect_raises(ADBC::Error) { yield }.status
end

private def rows_of(stream : Arrow::BatchStream) : Array(LedgerService::Row)
  rows = [] of LedgerService::Row
  while batch = stream.next_batch
    ids = batch["id"].as(Arrow::Int64Array)
    names = batch["name"].as(Arrow::Utf8ViewArray)
    batch.row_count.times { |i| rows << {ids[i].not_nil!, names[i]} }
    batch.release
  end
  rows
ensure
  stream.close
end

private def table_rows(conn : ADBC::Connection, table : String) : Array(LedgerService::Row)
  conn.new_statement do |stmt|
    stmt.sql_query = "SELECT * FROM #{table}"
    rows_of(stmt.execute_query.stream)
  end
end

private def update(conn : ADBC::Connection, sql : String) : Int64
  conn.new_statement do |stmt|
    stmt.sql_query = sql
    stmt.execute_update
  end
end

private def ledger_batch(ids : Array(Int64), pool : Arrow::MemoryPool) : Arrow::RecordBatch
  Arrow::RecordBatch.new(LedgerService::SCHEMA, [
    Arrow::Int64Array.from_values(ids, pool: pool),
    Arrow::Utf8ViewArray.from_values(ids.map { |id| "n#{id}" }, pool: pool),
  ] of Arrow::ColumnArray)
end

private def ingest(conn : ADBC::Connection, pool : Arrow::MemoryPool, table : String, ids : Array(Int64), **options) : Int64
  batch = ledger_batch(ids, pool)
  begin
    conn.new_statement(&.ingest(table, batch, **options))
  ensure
    batch.release
  end
end

# Makes its batches one by one, and counts them.
private class CountedStream
  include Arrow::BatchStream

  getter produced = 0
  getter? closed = false

  def initialize(@count : Int32, @pool : Arrow::MemoryPool, @fail_at : Int32? = nil, @rows : Int32 = 1)
  end

  def schema : Arrow::Schema
    LedgerService::SCHEMA
  end

  def next_batch : Arrow::RecordBatch?
    return nil if @produced == @count
    raise ArgumentError.new("source broke") if @produced == @fail_at
    @produced += 1
    ledger_batch(Array.new(@rows, @produced.to_i64), @pool)
  end

  def close : Nil
    @closed = true
  end
end

describe "ADBC Flight SQL driver" do
  describe "transactions" do
    it "hides changes from others until commit, and undoes them on rollback" do
      each_connection do |conn, service, db|
        conn.autocommit?.should be_true
        conn.get_option(Options::CONNECTION_AUTOCOMMIT).should eq("true")
        status_of { conn.commit }.should eq(Status::INVALID_STATE)
        status_of { conn.rollback }.should eq(Status::INVALID_STATE)

        conn.autocommit = false
        conn.autocommit?.should be_false
        conn.get_option(Options::CONNECTION_AUTOCOMMIT).should eq("false")
        update(conn, "INSERT INTO people VALUES (3)").should eq(1)
        table_rows(conn, "people").size.should eq(3)
        db.connect { |other| table_rows(other, "people").size.should eq(2) }
        conn.rollback
        table_rows(conn, "people").size.should eq(2)

        update(conn, "INSERT INTO people VALUES (4)")
        conn.commit
        service.rows("people").not_nil!.last.should eq({4_i64, nil})
        conn.rollback

        # Enabling autocommit commits
        update(conn, "INSERT INTO people VALUES (5)")
        conn.autocommit = true
        service.rows("people").not_nil!.last.should eq({5_i64, nil})
        update(conn, "INSERT INTO people VALUES (6)")
        service.rows("people").not_nil!.last.should eq({6_i64, nil})
        service.open_transactions.should eq(0)
      end
    end

    it "opens connections with autocommit disabled, and rolls back when they are closed" do
      each_connection(conn_options: {Options::CONNECTION_AUTOCOMMIT => "false"}) do |conn, service|
        conn.get_option(Options::CONNECTION_AUTOCOMMIT).should eq("false")
        update(conn, "DELETE FROM people").should eq(2)
        conn.close
        service.open_transactions.should eq(0)
        service.rows("people").not_nil!.size.should eq(2)
      end
    end

    it "prepares statements again in the next transaction" do
      each_connection(conn_options: {Options::CONNECTION_AUTOCOMMIT => "false"}) do |conn, service|
        conn.new_statement do |stmt|
          stmt.sql_query = "INSERT INTO people VALUES (7)"
          stmt.prepare
          stmt.execute_update.should eq(1)
          conn.commit
          stmt.execute_update.should eq(1)
          conn.rollback
          stmt.execute_update.should eq(1)
          conn.commit
        end
        service.rows("people").not_nil!.count { |row| row[0] == 7 }.should eq(2)
      end
    end

    it "starts afresh after a rollback of a transaction the server has lost" do
      each_connection(conn_options: {Options::CONNECTION_AUTOCOMMIT => "false"}) do |conn, service|
        update(conn, "INSERT INTO people VALUES (8)")
        service.lose_transactions
        expect_raises(ADBC::Error) { conn.commit }
        expect_raises(ADBC::Error) { conn.rollback }
        update(conn, "INSERT INTO people VALUES (9)")
        conn.commit
        service.rows("people").not_nil!.map(&.[0]).should eq([1, 2, 9])
      end
    end
  end

  describe "bulk ingest" do
    it "sends mode, catalog, schema and temporary to the server" do
      each_connection do |conn, service, _, pool|
        status_of { ingest(conn, pool, "new", [1_i64], mode: ADBC::IngestMode::Append) }.should_not eq(Status::OK)
        ingest(conn, pool, "new", [1_i64, 2_i64]).should eq(2)
        status_of { ingest(conn, pool, "new", [3_i64]) }.should eq(Status::ALREADY_EXISTS)
        ingest(conn, pool, "new", [3_i64], mode: ADBC::IngestMode::Append).should eq(1)
        service.rows("new").not_nil!.map(&.[0]).should eq([1, 2, 3])
        ingest(conn, pool, "new", [4_i64], mode: ADBC::IngestMode::Replace)
        ingest(conn, pool, "new", [5_i64], mode: ADBC::IngestMode::CreateAppend, catalog: "main", db_schema: "public", temporary: true)
        service.rows("new").not_nil!.should eq([{4_i64, "n4"}, {5_i64, "n5"}])

        last = service.ingests.last
        {last.catalog, last.schema, last.temporary?, last.transaction_id}.should eq({"main", "public", true, nil})
        first = service.ingests.first
        {first.catalog, first.schema, first.temporary?}.should eq({nil, nil, false})
      end
    end

    it "takes part in transactions" do
      each_connection(conn_options: {Options::CONNECTION_AUTOCOMMIT => "false"}) do |conn, service, _, pool|
        ingest(conn, pool, "people", [10_i64], mode: ADBC::IngestMode::Append)
        table_rows(conn, "people").size.should eq(3)
        service.rows("people").not_nil!.size.should eq(2)
        conn.rollback
        table_rows(conn, "people").size.should eq(2)
      end
    end

    it "uploads a stream without collecting it" do
      each_connection do |conn, service, _, pool|
        # About 100 MiB, more than flow control lets through before the server reads it
        stream = CountedStream.new(200, pool, rows: 20_000)
        produced = 0
        service.on_ingest_batch = ->(index : Int32) do
          if index == 0
            sleep 50.milliseconds
            produced = stream.produced
          end
          nil
        end
        conn.new_statement(&.ingest("streamed", stream)).should eq(4_000_000)
        stream.closed?.should be_true
        produced.should be < 190
      end
    end

    it "aborts the upload if its source fails" do
      each_connection do |conn, service, _, pool|
        stream = CountedStream.new(10, pool, fail_at: 4)
        error = expect_raises(ADBC::Error, /source broke/) { conn.new_statement(&.ingest("broken", stream)) }
        error.status.should_not eq(Status::OK)
        stream.closed?.should be_true
        service.rows("broken").should be_nil
      end
    end
  end

  describe "metadata" do
    it "returns the standard get_objects hierarchy with types and constraints" do
      each_connection do |conn|
        conn.get_objects.tap { |stream| stream.schema.should eq(ADBC::MetadataSchemas::GET_OBJECTS) }.close
        catalogs = ADBC::MetadataCodec.parse_objects_stream(conn.get_objects(table_name: "people"))
        catalogs.map(&.name).should eq(["main"])
        table = catalogs[0].db_schemas.not_nil![0].tables.not_nil![0]
        {table.name, table.table_type}.should eq({"people", "TABLE"})
        columns = table.columns.not_nil!
        columns.map(&.name).should eq(["id", "name"])
        columns.map(&.ordinal_position).should eq([1, 2])
        columns.map(&.xdbc.is_nullable).should eq(["YES", "YES"])
        constraints = table.constraints.not_nil!
        constraints.map(&.type).should eq(["PRIMARY KEY", "FOREIGN KEY"])
        constraints[0].column_names.should eq(["id"])
        usage = constraints[1].column_usage.not_nil![0]
        {usage.table, usage.column}.should eq({"people", "id"})
      end
    end

    it "describes server and driver with typed values" do
      each_connection do |conn, service|
        info = ->(codes : Array(UInt32)?) { ADBC::MetadataCodec.parse_info_values(conn.get_info(codes)) }
        # Nothing is made up about a server that tells nothing
        info.call(nil).keys.should eq([100_u32, 101_u32, 102_u32, 103_u32])
        service.sql_info = {
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME                  => "Ledger",
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SQL                   => true,
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT             => false,
          Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT_MAX_VERSION => "0.50",
        } of UInt32 => Arrow::FlightSql::InfoValue
        info.call([3_u32, 0_u32, 4_u32, 1_u32, 103_u32, 6_u32]).should eq({
          3_u32 => true, 0_u32 => "Ledger", 4_u32 => false, 103_u32 => 1_001_000_i64, 6_u32 => "0.50",
        })
        stream = conn.get_info
        stream.schema.should eq(ADBC::MetadataSchemas::GET_INFO)
        ADBC::MetadataCodec.parse_info_stream(stream).values_at(0_u32, 3_u32, 103_u32).should eq({"Ledger", "true", "1001000"})
      end
    end

    it "counts rows as statistics" do
      each_connection do |conn, service|
        stream = conn.get_statistics
        stream.schema.should eq(ADBC::MetadataSchemas::GET_STATISTICS)
        statistic = ADBC::MetadataCodec.parse_statistics_stream(stream).find!(&.table_name.==("people"))
        {statistic.key, statistic.value, statistic.approximate?, statistic.column_name}.should eq({ADBC::StatisticKey::ROW_COUNT, 2_i64, false, nil})
        statistic.catalog.should eq("main")
        estimate = ADBC::MetadataCodec.parse_statistics_stream(conn.get_statistics("m%", nil, "people", true))
        estimate.map { |entry| {entry.value, entry.approximate?} }.should eq([{2.0, true}])
        ADBC::MetadataCodec.parse_statistics_stream(conn.get_statistics("x%")).should be_empty
        planned = [] of String
        service.before_plan = ->(sql : String) { planned << sql; nil }
        {"`", " "}.each do |quote|
          service.sql_info = {Arrow::FlightSql::SqlInfo::SQL_IDENTIFIER_QUOTE_CHAR => quote} of UInt32 => Arrow::FlightSql::InfoValue
          conn.get_statistics(table_name: "people").close
        end
        planned.should eq(["SELECT COUNT(*) FROM `main`.`public`.`people`", "SELECT COUNT(*) FROM main.public.people"])
        # Names that cannot be quoted safely are not queried
        update(conn, "CREATE TABLE x")
        service.rename("x", "x; DROP TABLE people")
        planned.clear
        conn.get_statistics(table_name: "x%").close
        planned.should be_empty
        names = conn.get_statistic_names
        names.schema.should eq(ADBC::MetadataSchemas::GET_STATISTIC_NAMES)
        ADBC::MetadataCodec.parse_statistic_names_stream(names).should be_empty
      end
    end

    it "limits depth and applies filters" do
      each_connection do |conn|
        parse = ->(stream : Arrow::BatchStream) { ADBC::MetadataCodec.parse_objects_stream(stream) }
        parse.call(conn.get_objects(depth: ADBC::ObjectDepth::Catalogs))[0].db_schemas.should be_nil
        parse.call(conn.get_objects(depth: ADBC::ObjectDepth::DbSchemas))[0].db_schemas.not_nil![0].tables.should be_nil
        parse.call(conn.get_objects(depth: ADBC::ObjectDepth::Tables))[0].db_schemas.not_nil![0].tables.not_nil![0].columns.should be_nil
        parse.call(conn.get_objects(column_name: "na%"))[0].db_schemas.not_nil![0].tables.not_nil![0].columns.not_nil!.map(&.name).should eq(["name"])
        parse.call(conn.get_objects(catalog: "other")).should be_empty
      end
    end

    it "finds the schema of a table by its exact name" do
      each_connection do |conn|
        conn.get_table_schema(nil, "public", "people").should eq(LedgerService::SCHEMA)
        status_of { conn.get_table_schema(nil, nil, "p_ople") }.should eq(Status::NOT_FOUND)
      end
    end
  end

  describe "statements" do
    it "reads partitions on another connection" do
      each_connection do |conn, _, db|
        conn.new_statement do |stmt|
          stmt.sql_query = "SELECT * FROM people"
          result = stmt.execute_partitions
          result.schema.should eq(LedgerService::SCHEMA)
          result.partitions.size.should eq(1)
          db.connect do |other|
            rows_of(other.read_partition(result.partitions[0])).should eq([{1_i64, "ada"}, {2_i64, nil}])
            expect_raises(ADBC::Error) { other.read_partition("nonsense".to_slice) }
          end
        end
      end
    end

    it "prepares and executes Substrait plans" do
      each_connection do |conn|
        conn.new_statement do |stmt|
          stmt.substrait_plan = "people".to_slice
          stmt.prepare.should eq(LedgerService::SCHEMA)
          stmt.parameter_schema.fields.should be_empty
          rows_of(stmt.execute_query.stream).size.should eq(2)
          stmt.substrait_plan = "DELETE FROM people".to_slice
          stmt.execute_update.should eq(2)
        end
      end
    end

    it "keeps options, and rejects those it does not know" do
      each_connection do |conn, _, db|
        conn.set_option(Options::FLIGHT_SQL_TIMEOUT_QUERY, "12.5")
        conn.get_option(Options::FLIGHT_SQL_TIMEOUT_QUERY).should eq("12.5")
        status_of { conn.set_option(Options::FLIGHT_SQL_TIMEOUT_QUERY, "soon") }.should eq(Status::INVALID_ARGUMENT)
        status_of { conn.set_option("adbc.unheard.of", "1") }.should eq(Status::NOT_IMPLEMENTED)
        conn.get_option("adbc.unheard.of").should be_nil
        conn.new_statement do |stmt|
          stmt.set_option(Options::INGEST_TARGET_TABLE, "x" * 1000)
          stmt.get_option(Options::INGEST_TARGET_TABLE).should eq("x" * 1000)
          status_of { stmt.set_option("adbc.unheard.of", "1") }.should eq(Status::NOT_IMPLEMENTED)
        end
        status_of { db.set_option("adbc.unheard.of", "1") }.should eq(Status::NOT_IMPLEMENTED)
      end
    end

    it "cancels an execution, and can be used again" do
      each_connection do |conn, service|
        entered = Channel(Nil).new(1)
        service.before_plan = ->(sql : String) do
          if sql.includes?("slow")
            entered.send(nil)
            sleep 20.seconds
          end
          nil
        end
        conn.new_statement do |stmt|
          stmt.sql_query = "SELECT * FROM slow"
          outcome = Channel(Exception?).new
          started = Time.instant
          Fiber::ExecutionContext::Isolated.new("adbc-spec-query") do
            begin
              stmt.execute_query.close
              outcome.send(nil)
            rescue ex
              outcome.send(ex)
            end
          end
          entered.receive
          stmt.cancel
          outcome.receive.as(ADBC::Error).status.should eq(Status::CANCELLED)
          (Time.instant - started).should be < 10.seconds

          stmt.sql_query = "SELECT * FROM people"
          rows_of(stmt.execute_query.stream).size.should eq(2)
        end
      end
    end

    it "gives up after the query timeout" do
      each_connection do |conn, service|
        service.before_plan = ->(_sql : String) { sleep 20.seconds; nil }
        conn.set_option(Options::FLIGHT_SQL_TIMEOUT_QUERY, "0.05")
        status_of { table_rows(conn, "people") }.should eq(Status::TIMEOUT)
        service.before_plan = nil
        conn.set_option(Options::FLIGHT_SQL_TIMEOUT_QUERY, "0")
        table_rows(conn, "people").size.should eq(2)
      end
    end
  end

  it "connects with TLS and client certificates given as options" do
    with_certificates do |dir|
      context = OpenSSL::SSL::Context::Server.new
      context.certificate_chain = "#{dir}/server.crt"
      context.private_key = "#{dir}/server.key"
      context.ca_certificates = "#{dir}/ca.crt"
      context.verify_mode = OpenSSL::SSL::VerifyMode::PEER | OpenSSL::SSL::VerifyMode::FAIL_IF_NO_PEER_CERT
      client = {
        Options::FLIGHT_SQL_MTLS_CERT_CHAIN  => File.read("#{dir}/client.crt"),
        Options::FLIGHT_SQL_MTLS_PRIVATE_KEY => File.read("#{dir}/client.key"),
      }
      root = {Options::FLIGHT_SQL_TLS_ROOT_CERTS => File.read("#{dir}/ca.crt")}
      server = {tls_context: context}

      [client.merge(root), client.merge({Options::FLIGHT_SQL_TLS_SKIP_VERIFY => "true"})].each do |options|
        each_connection(options, scheme: "grpc+tls", server_options: server) { |conn| table_rows(conn, "people").size.should eq(2) }
      end
      each_connection(client.merge(root), scheme: "grpc+tls", server_options: server) do |_, _, db, pool|
        [client, root].each do |incomplete|
          uri = db.get_option("uri").not_nil!
          status_of do
            ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => uri}.merge(incomplete)) { |other| other.connect { |conn| table_rows(conn, "people") } }
          end.should eq(Status::IO)
        end
        expect_raises(ADBC::Error, /TLS/) do
          ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => "grpc+tls://127.0.0.1:1", Options::FLIGHT_SQL_TLS_ROOT_CERTS => "junk"})
        end
      end
    end
  end

  it "releases C streams of readers that were dropped, outside of the finalizer" do
    with_checked_pool do |pool|
      stream = CountedStream.new(3, pool)
      reader = ADBC::ArrowCStreamReader.new(ADBC::StreamBridge.export_batch_stream(stream, pool), pool)
      reader.next_batch.not_nil!.release
      # What the garbage collector does
      reader.finalize
      stream.closed?.should be_false
      ADBC::ArrowCStreamReader.release_abandoned.should be >= 1
      stream.closed?.should be_true
      reader.close
    end
  end

  it "can be called by threads Crystal does not know" do
    each_connection do |conn|
      next unless conn.is_a?(ADBC::CConnection)
      call = ForeignCall.new(conn.client.driver, conn.c_connection_ptr, Pointer(Int32).malloc(1))
      threads = Array.new(8) do
        LibC.pthread_create(out thread, nil, ->(argument : Void*) {
          # Runs without Crystal's thread state, so must not allocate
          shared = argument.as(ForeignCall*)
          100.times do
            stream = Arrow::ArrowCABI::ArrowArrayStream.new
            error = ADBC::AdbcCABI::CAdbcError.new
            code = shared.value.driver.connection_get_table_types.call(shared.value.connection, pointerof(stream), pointerof(error))
            Atomic::Ops.atomicrmw(:add, shared.value.succeeded, 1, :sequentially_consistent, false) if code == 0
            stream.release.call(pointerof(stream)) if code == 0
          end
          Pointer(Void).null
        }, pointerof(call).as(Void*)).should eq(0)
        thread
      end
      # Joined outside of the default context, whose fibers serve the connection
      joined = Channel(Nil).new
      Fiber::ExecutionContext::Isolated.new("adbc-spec-join") do
        threads.each { |thread| LibC.pthread_join(thread, nil) }
        joined.send(nil)
      end
      joined.receive
      call.succeeded.value.should eq(800)
    end
  end
end

private struct ForeignCall
  getter driver : Arrow::ADBC::AdbcCABI::CAdbcDriver
  getter connection : Arrow::ADBC::AdbcCABI::CAdbcConnection*

  getter succeeded : Int32*

  def initialize(@driver, @connection, @succeeded)
  end
end

private def with_certificates(&)
  dir = File.tempname("arrow_adbc_certs")
  Dir.mkdir_p(dir)
  openssl = ->(arguments : Array(String)) do
    error = IO::Memory.new
    raise "openssl failed: #{error}" unless Process.run("openssl", arguments, error: error).success?
  end
  File.write("#{dir}/ext.cnf", "subjectAltName=IP:127.0.0.1\n")
  openssl.call(["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", "#{dir}/ca.key", "-out", "#{dir}/ca.crt", "-days", "1", "-subj", "/CN=ArrowAdbcSpecCA"])
  %w[server client].each do |name|
    openssl.call(["req", "-newkey", "rsa:2048", "-nodes", "-keyout", "#{dir}/#{name}.key", "-out", "#{dir}/#{name}.csr", "-subj", "/CN=#{name}"])
    openssl.call(["x509", "-req", "-in", "#{dir}/#{name}.csr", "-CA", "#{dir}/ca.crt", "-CAkey", "#{dir}/ca.key", "-CAcreateserial",
                  "-out", "#{dir}/#{name}.crt", "-days", "1", "-extfile", "#{dir}/ext.cnf"])
  end
  yield dir
ensure
  FileUtils.rm_rf(dir) if dir
end
