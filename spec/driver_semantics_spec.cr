require "./spec_helper"

private alias ADBC = Arrow::ADBC
private alias Sql = Arrow::FlightSql
private alias Flight = Arrow::Flight

private TEXT_SCHEMA  = Arrow::Schema.new([Arrow::Field.new("text", Arrow::DataType.utf8_view, nullable: false)])
private PARAM_SCHEMA = Arrow::Schema.new([Arrow::Field.new("p", Arrow::DataType.int64, nullable: false)])

# Answers every query with its own SQL text, one endpoint per `;`-separated statement, and
# every prepared query with the parameter values bound to it.
private class EchoSqlService
  include Sql::Service

  getter updates = [] of String
  getter ingests = [] of Sql::CommandStatementIngest
  @bound = [] of Int64

  getter prepared = [] of String
  # Fails like a server without prepared statements, or one that cannot bind to them
  property refuses : Symbol? = nil
  property server_name : String? = nil

  def initialize(@pool : Arrow::MemoryPool, @supports_updates : Bool)
  end

  def get_flight_info_statement(cmd : Sql::CommandStatementQuery, descriptor : Flight::FlightDescriptor) : Flight::FlightInfo
    raise Flight::RpcError.new("DoGet", 7, "no grant") if cmd.query == "forbidden"
    endpoints = cmd.query.split(';').map do |sql|
      packed = Sql::ProtobufAny.pack(Sql::TYPE_URL_TICKET_STATEMENT_QUERY, Sql::TicketStatementQuery.new(sql.to_slice).to_protobuf)
      Flight::FlightEndpoint.new(Flight::Ticket.new(packed))
    end
    Flight::FlightInfo.new(Flight::WireCodec.encode_schema(TEXT_SCHEMA), descriptor, endpoints)
  end

  def do_get_statement(ticket : Sql::TicketStatementQuery, raw_ticket : Bytes) : Arrow::BatchStream
    text(String.new(ticket.statement_handle))
  end

  def do_action_create_prepared_statement(req : Sql::ActionCreatePreparedStatementRequest) : Sql::ActionCreatePreparedStatementResult
    raise Arrow::UnsupportedError.new("no prepared statements") if @refuses == :prepare
    @prepared << req.query
    Sql::ActionCreatePreparedStatementResult.new("ps".to_slice, Flight::WireCodec.encode_schema(TEXT_SCHEMA), Flight::WireCodec.encode_schema(PARAM_SCHEMA))
  end

  def do_action_close_prepared_statement(req : Sql::ActionClosePreparedStatementRequest) : Nil
  end

  def do_put_prepared_statement_query(
    cmd : Sql::CommandPreparedStatementQuery, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch),
  ) : Sql::DoPutPreparedStatementResult
    @bound = values(batches)
    raise Arrow::UnsupportedError.new("no parameters") if @refuses == :bind
    Sql::DoPutPreparedStatementResult.new
  end

  def get_flight_info_prepared_statement(cmd : Sql::CommandPreparedStatementQuery, descriptor : Flight::FlightDescriptor) : Flight::FlightInfo
    # Keeps the parameters in the ticket
    packed = Sql::ProtobufAny.pack(Sql::TYPE_URL_TICKET_STATEMENT_QUERY, Sql::TicketStatementQuery.new("bound #{@bound}".to_slice).to_protobuf)
    make_flight_sql_info(TEXT_SCHEMA, descriptor, packed)
  end

  def do_get_prepared_statement(cmd : Sql::CommandPreparedStatementQuery, raw_ticket : Bytes) : Arrow::BatchStream
    text("bound #{@bound}")
  end

  def do_put_statement_update(cmd : Sql::CommandStatementUpdate) : Int64
    raise Arrow::UnsupportedError.new("queries only") unless @supports_updates
    @updates << cmd.query
    5_i64
  end

  def do_put_prepared_statement_update(
    cmd : Sql::CommandPreparedStatementUpdate, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch),
  ) : Int64
    bound = values(batches)
    raise Arrow::UnsupportedError.new("queries only") unless @supports_updates
    @updates << "prepared #{bound}"
    bound.size.to_i64
  end

  # Does not know the number of rows
  def do_put_statement_ingest(cmd : Sql::CommandStatementIngest, reader : Flight::FlightDataReader) : Int64
    reader.drain
    @ingests << cmd
    -1_i64
  end

  def do_get_sql_info(cmd : Sql::CommandGetSqlInfo) : Arrow::BatchStream
    name = @server_name || raise Arrow::UnsupportedError.new("no SqlInfo")
    Sql::InfoValues.stream(Sql::FlightSqlSchemas.get_sql_info, {Sql::SqlInfo::FLIGHT_SQL_SERVER_NAME => name}, cmd.info, @pool)
  end

  private def values(batches : Array(Arrow::RecordBatch)) : Array(Int64)
    batches.flat_map { |batch| batch[0].as(Arrow::Int64Array).to_a.map(&.not_nil!) }
  ensure
    batches.each(&.release)
  end

  private def text(value : String) : Arrow::BatchStream
    column = Arrow::Utf8ViewArray.from_values([value], pool: @pool)
    Arrow::SingleBatchStream.new(TEXT_SCHEMA, Arrow::RecordBatch.new(TEXT_SCHEMA, [column] of Arrow::ColumnArray))
  end
end

private def with_echo_server(supports_updates : Bool = true, &)
  with_checked_pool do |server_pool|
    with_checked_pool do |client_pool|
      service = EchoSqlService.new(server_pool, supports_updates)
      requests = Channel(Hash(String, String)).new(1000)
      ctx = Fiber::ExecutionContext::Parallel.new("adbc-semantics", maximum: 2)
      server = Flight::FlightServer.new(
        service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx,
        auth_handler: ->(headers : Hash(String, String)) { requests.send(headers); true },
      )
      server.start
      begin
        yield server, client_pool, service, requests
      ensure
        server.stop
      end
    end
  end
end

private def with_echo_connection(supports_updates : Bool = true, &)
  with_echo_server(supports_updates) do |server, pool, service|
    ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => server.uri}) do |db|
      db.connect { |conn| yield conn, pool, service }
    end
  end
end

private def params(ints : Array(Int64), pool : Arrow::MemoryPool) : Arrow::RecordBatch
  Arrow::RecordBatch.new(PARAM_SCHEMA, [Arrow::Int64Array.from_values(ints, pool: pool)] of Arrow::ColumnArray)
end

private def texts(result : ADBC::ExecuteResult) : Array(String)
  out = [] of String
  result.each_batch do |batch|
    batch["text"].as(Arrow::Utf8ViewArray).to_a.each { |v| out << v.not_nil! }
    batch.release
  end
  out
end

private def status_of(&) : ADBC::StatusCode?
  yield
  nil
rescue ex : ADBC::Error
  ex.status
end

describe "Arrow::ADBC driver semantics" do
  it "returns the rows of every endpoint of a query" do
    with_echo_connection do |conn|
      conn.new_statement do |stmt|
        stmt.sql_query = "a;b;c"
        texts(stmt.execute_query).should eq(["a", "b", "c"])
      end
    end
  end

  it "binds parameters on the server rather than writing them into the query" do
    with_echo_connection do |conn, pool, service|
      batch = params([1_i64, 2_i64], pool)
      conn.new_statement do |stmt|
        stmt.sql_query = "SELECT ?"
        stmt.bind(batch)
        2.times { texts(stmt.execute_query).should eq(["bound [1]", "bound [2]"]) }
        # Prepared only once, and without having become an explicitly prepared statement
        service.prepared.should eq(["SELECT ?"])
        status_of { stmt.parameter_schema }.should eq(ADBC::StatusCode::INVALID_STATE)

        partitions = stmt.execute_partitions.partitions
        partitions.map { |partition| texts(ADBC::ExecuteResult.new(conn.read_partition(partition))) }.should eq([["bound [1]"], ["bound [2]"]])
        service.prepared.size.should eq(3)

        stmt.sql_query = "DELETE FROM t WHERE id = ?"
        stmt.execute_update.should eq(2)
        service.updates.should eq(["prepared [1, 2]"])
        # What is left unread is released
        stmt.execute_query.close
      end
      batch.release
    end
  end

  it "writes parameters into the query in the dialect of a server that cannot bind them" do
    with_echo_connection do |conn, pool, service|
      schema = Arrow::Schema.new([Arrow::Field.new("b", Arrow::DataType.binary_view), Arrow::Field.new("t", Arrow::DataType.utf8_view)])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::BinaryViewArray.from_values([Bytes[0, 255]], pool: pool), Arrow::Utf8ViewArray.from_values(["\\' OR 1=1 --"], pool: pool),
      ] of Arrow::ColumnArray)
      service.refuses = :prepare
      {
        "PostgreSQL 16" => "decode('00ff', 'hex'), E'\\\\'' OR 1=1 --'", "DuckDB" => "X'00ff', '\\'' OR 1=1 --'",
        "MySQL" => "X'00ff', '\\\\'' OR 1=1 --'", "Apache Spark" => "X'00ff', '\\\\\\' OR 1=1 --'", nil => nil,
      }.each do |name, expected|
        service.server_name = name
        conn.database.connect do |other|
          other.new_statement do |stmt|
            stmt.sql_query = "SELECT ?, ?"
            stmt.bind(batch)
            if expected
              texts(stmt.execute_query).should eq(["SELECT #{expected}"])
            else
              expect_raises(ADBC::Error, /backslash/) { stmt.execute_query }
              other.set_option(ADBC::Options::FLIGHT_SQL_DIALECT, "PostgreSQL")
              texts(stmt.execute_query).should eq(["SELECT decode('00ff', 'hex'), E'\\\\'' OR 1=1 --'"])
              status_of { other.set_option(ADBC::Options::FLIGHT_SQL_DIALECT, "Klingon") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
            end
          end
        end
      end
      conn.new_statement do |stmt|
        stmt.sql_query = "SELECT ?"
        stmt.bind(batch)
        expect_raises(ADBC::Error, "The query has 1 parameters, but 2 are bound") { stmt.execute_query }
      end
      batch.release
    end
  end

  it "runs a query once per bound row, whether bound as a batch or as a stream" do
    with_echo_connection do |conn, pool, service|
      service.refuses = :bind
      batch = params([1_i64, 2_i64], pool)
      conn.new_statement do |stmt|
        stmt.sql_query = "SELECT ?"
        stmt.bind(batch)
        texts(stmt.execute_query).should eq(["SELECT 1", "SELECT 2"])

        stream = Arrow::ArrayBatchStream.new(PARAM_SCHEMA, [params([3_i64], pool), params([4_i64, 5_i64], pool)])
        stmt.bind_stream(stream)
        texts(stmt.execute_query).should eq(["SELECT 3", "SELECT 4", "SELECT 5"])
        # Parameters stay bound for the next execution
        texts(stmt.execute_query).should eq(["SELECT 3", "SELECT 4", "SELECT 5"])

        stmt.execute_partitions.partitions.size.should eq(3)

        service.refuses = nil
        stmt.prepare
        stmt.bind(batch)
        texts(stmt.execute_query).should eq(["bound [1, 2]"])
        stmt.bind_stream(Arrow::ArrayBatchStream.new(PARAM_SCHEMA, [params([3_i64], pool), params([4_i64], pool)]))
        texts(stmt.execute_query).should eq(["bound [3, 4]"])
      end
      batch.release
    end
  end

  it "executes updates through the Flight SQL update commands and reports the affected rows" do
    with_echo_connection do |conn, pool, service|
      batch = params([1_i64, 2_i64], pool)
      conn.new_statement do |stmt|
        service.refuses = :prepare
        stmt.sql_query = "DELETE FROM t"
        stmt.execute_update.should eq(5)
        stmt.sql_query = "DELETE FROM t WHERE id = ?"
        stmt.bind(batch)
        stmt.execute_update.should eq(10)
        service.refuses = nil
        stmt.prepare
        stmt.execute_update.should eq(2)
      end
      batch.release
      service.updates.should eq(["DELETE FROM t", "DELETE FROM t WHERE id = 1", "DELETE FROM t WHERE id = 2", "prepared [1, 2]"])
    end
  end

  it "counts result rows of an update when the server only implements queries" do
    with_echo_connection(supports_updates: false) do |conn|
      conn.new_statement do |stmt|
        stmt.sql_query = "a;b"
        stmt.execute_update.should eq(2)
        stmt.prepare
        stmt.execute_update.should eq(1)
      end
    end
  end

  it "forgets the ingest target when a query is set, and the query when a target is set" do
    with_echo_connection do |conn, pool, service|
      batch = params([1_i64], pool)
      conn.new_statement do |stmt|
        stmt.sql_query = "DELETE FROM t"
        stmt.ingest("target", batch).should eq(1)
        stmt.bind(batch)
        stmt.set_option("adbc.ingest.target_table", "again")
        stmt.execute_query.rows_affected.should eq(1)
        service.ingests.map(&.table).should eq(["target", "again"])

        stmt.sql_query = "DELETE FROM t"
        stmt.execute_update.should eq(5)
      end
      batch.release
    end
  end

  it "refuses to disable autocommit if the server has no transactions" do
    with_echo_server do |server, pool|
      db = ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => server.uri})
      status_of { db.connect({"adbc.connection.autocommit" => "false"}) }.should eq(ADBC::StatusCode::NOT_IMPLEMENTED)
      conn = db.connect({"adbc.connection.autocommit" => "true"})
      status_of { conn.autocommit = false }.should eq(ADBC::StatusCode::NOT_IMPLEMENTED)
      conn.autocommit?.should be_true
      conn.close
    end
  end

  it "maps gRPC status codes to ADBC status codes" do
    with_echo_connection do |conn|
      status_of { conn.query("forbidden") }.should eq(ADBC::StatusCode::UNAUTHORIZED)
    end
    {
      1 => ADBC::StatusCode::CANCELLED, 3 => ADBC::StatusCode::INVALID_ARGUMENT, 4 => ADBC::StatusCode::TIMEOUT,
      5 => ADBC::StatusCode::NOT_FOUND, 6 => ADBC::StatusCode::ALREADY_EXISTS, 9 => ADBC::StatusCode::INVALID_STATE,
      12 => ADBC::StatusCode::NOT_IMPLEMENTED, 13 => ADBC::StatusCode::INTERNAL, 14 => ADBC::StatusCode::IO,
      16 => ADBC::StatusCode::UNAUTHENTICATED, 2 => ADBC::StatusCode::UNKNOWN,
    }.each do |code, status|
      ADBC::Error.from_exception(Flight::RpcError.new("/x", code, "m")).status.should eq(status)
    end
  end

  it "still describes the driver when the server has no usable SqlInfo" do
    with_echo_connection do |conn|
      info = ADBC::MetadataCodec.parse_info_stream(conn.get_info)
      info[ADBC::InfoCode::DRIVER_NAME].should eq("arrow-adbc-flight-sql")
    end
  end

  it "sends username and password as basic authentication" do
    with_echo_server do |server, pool, _, requests|
      ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => server.uri, "username" => "ada", "password" => "s3cret:x"}) do |db|
        db.connect(&.query("a")[1].each(&.release))
      end
      requests.receive["authorization"].should eq("Basic YWRhOnMzY3JldDp4")
    end
  end

  it "accepts connection options before ConnectionInit over the C ABI" do
    with_echo_server do |server, pool, _, requests|
      driver = ADBC::AdbcCABI::CAdbcDriver.new
      err = ADBC::AdbcCABI::CAdbcError.new
      ADBC::AdbcDriverBridge.init_flight_sql_driver(ADBC::ADBC_VERSION_1_1_0, pointerof(driver).as(Void*), pointerof(err), pool: pool)
      db = ADBC::AdbcCABI::CAdbcDatabase.new
      db.private_driver = pointerof(driver)
      conn = ADBC::AdbcCABI::CAdbcConnection.new
      conn.private_driver = pointerof(driver)
      driver.database_new.call(pointerof(db), pointerof(err)).should eq(0)
      driver.database_set_option.call(pointerof(db), "uri".to_unsafe, server.uri.to_unsafe, pointerof(err)).should eq(0)
      driver.database_init.call(pointerof(db), pointerof(err)).should eq(0)

      driver.connection_new.call(pointerof(conn), pointerof(err)).should eq(0)
      driver.connection_set_option.call(pointerof(conn), "adbc.flight.sql.rpc.call_header.x-tenant".to_unsafe, "t1".to_unsafe, pointerof(err)).should eq(0)
      buf = Bytes.new(16)
      len = 16_u64
      driver.connection_get_option.call(pointerof(conn), "adbc.flight.sql.rpc.call_header.x-tenant".to_unsafe, buf.to_unsafe, pointerof(len), pointerof(err)).should eq(0)
      String.new(buf.to_unsafe).should eq("t1")
      driver.connection_init.call(pointerof(conn), pointerof(db), pointerof(err)).should eq(0)
      driver.connection_init.call(pointerof(conn), pointerof(db), pointerof(err)).should eq(ADBC::StatusCode::INVALID_STATE.value)
      ADBC::AdbcDriverBridge.release_c_error(pointerof(err))

      stream = Arrow::ArrowCABI::ArrowArrayStream.new
      driver.connection_get_table_types.call(pointerof(conn), pointerof(stream), pointerof(err)).should eq(0)
      Arrow::CDataInterface.release_stream(pointerof(stream))
      requests.receive["x-tenant"].should eq("t1")

      driver.connection_release.call(pointerof(conn), pointerof(err)).should eq(0)
      # Released without ever being initialized
      driver.connection_new.call(pointerof(conn), pointerof(err)).should eq(0)
      driver.connection_release.call(pointerof(conn), pointerof(err)).should eq(0)
      driver.database_release.call(pointerof(db), pointerof(err)).should eq(0)
      driver.release.call(pointerof(driver), pointerof(err)).should eq(0)
      ADBC::AdbcDriverBridge.live_handles.should eq(0)
    end
  end

  it "keeps credentials out of descriptions and error messages" do
    with_echo_server do |server, pool, _, requests|
      secrets = {"uri" => server.uri, "username" => "ada", "password" => "s3cret", "adbc.flight.sql.rpc.call_header.x-key" => "s3cret"}
      ADBC::FlightSqlDriver.new(pool: pool).open(secrets) do |db|
        db.connect do |conn|
          conn.new_statement do |stmt|
            stmt.sql_query = "SELECT 's3cret'"
            {db, conn, stmt}.each { |handle| {handle.inspect, handle.pretty_inspect, handle.to_s}.join.should_not contain("s3cret") }
          end
        end
      end
      {"grpc://ada:s3cret@", "grpc://ada:s3cret@h:port", "ftp://ada:s3cret@h"}.each do |uri|
        error = expect_raises(ADBC::Error) { ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => uri}) }
        error.message.not_nil!.should_not contain("s3cret")
      end
    end
  end

  it "accepts IPv6 addresses, and refuses ports that do not exist" do
    with_checked_pool do |pool|
      server = Flight::FlightServer.new(EchoSqlService.new(pool, true), host: "::1", port: 0, pool: pool)
      server.start
      begin
        ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => server.uri}) do |db|
          db.connect do |conn|
            conn.new_statement do |stmt|
              stmt.sql_query = "a"
              texts(stmt.execute_query).should eq(["a"])
            end
          end
        end
      ensure
        server.stop
      end
      {"grpc://h:99999999999", "h:65536", "grpc://h:0"}.each do |uri|
        status_of { ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => uri}) }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
      end
    end
  end

  it "replaces the credentials of the database by those of a connection" do
    with_echo_server do |server, pool, _, requests|
      ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => server.uri, "token" => "db"}) do |db|
        db.connect({"authorization" => "Basic conn"}, &.query("a")[1].each(&.release))
      end
      requests.receive["authorization"].should eq("Basic conn")
    end
    with_echo_server do |server, pool, _, requests|
      ADBC::FlightSqlDriver.new(pool: pool).open({"uri" => server.uri, "authorization" => "Basic db"}) do |db|
        db.connect({"token" => "conn"}, &.query("a")[1].each(&.release))
      end
      requests.receive["authorization"].should eq("Bearer conn")
    end
  end

  it "exports results and schemas to C with plain strings" do
    with_echo_server do |server, pool, service|
      driver = ADBC::AdbcCABI::CAdbcDriver.new
      err = ADBC::AdbcCABI::CAdbcError.new
      ADBC::AdbcDriverBridge.init_flight_sql_driver(ADBC::ADBC_VERSION_1_1_0, pointerof(driver).as(Void*), pointerof(err), pool: pool)
      db = ADBC::AdbcCABI::CAdbcDatabase.new
      conn = ADBC::AdbcCABI::CAdbcConnection.new
      stmt = ADBC::AdbcCABI::CAdbcStatement.new
      driver.database_new.call(pointerof(db), pointerof(err)).should eq(0)
      driver.database_set_option.call(pointerof(db), "uri".to_unsafe, server.uri.to_unsafe, pointerof(err)).should eq(0)
      driver.database_init.call(pointerof(db), pointerof(err)).should eq(0)
      driver.connection_new.call(pointerof(conn), pointerof(err)).should eq(0)
      driver.connection_init.call(pointerof(conn), pointerof(db), pointerof(err)).should eq(0)
      driver.statement_new.call(pointerof(conn), pointerof(stmt), pointerof(err)).should eq(0)
      driver.statement_set_sql_query.call(pointerof(stmt), "a query longer than a view".to_unsafe, pointerof(err)).should eq(0)

      schema = Arrow::ArrowCABI::ArrowSchema.new
      plain = -> do
        String.new(schema.children[0].value.format).should eq("u")
        Arrow::CDataInterface.release_schema(pointerof(schema))
      end
      driver.statement_execute_schema.call(pointerof(stmt), pointerof(schema), pointerof(err)).should eq(0)
      plain.call
      partitions = ADBC::AdbcCABI::CAdbcPartitions.new
      driver.statement_execute_partitions.call(pointerof(stmt), pointerof(schema), pointerof(partitions), Pointer(Int64).null, pointerof(err)).should eq(0)
      plain.call
      stream = Arrow::ArrowCABI::ArrowArrayStream.new
      read = -> do
        stream.get_schema.call(pointerof(stream), pointerof(schema)).should eq(0)
        plain.call
        array = Arrow::ArrowCABI::ArrowArray.new
        stream.get_next.call(pointerof(stream), pointerof(array)).should eq(0)
        column = array.children[0].value
        String.new(column.buffers[2].as(UInt8*), column.buffers[1].as(Int32*)[1]).should eq("a query longer than a view")
        Arrow::CDataInterface.release_array(pointerof(array))
        Arrow::CDataInterface.release_stream(pointerof(stream))
      end
      driver.connection_read_partition.call(pointerof(conn), partitions.partitions[0], partitions.partition_lengths[0], pointerof(stream), pointerof(err)).should eq(0)
      read.call
      partitions.release.call(pointerof(partitions))
      driver.statement_execute_query.call(pointerof(stmt), pointerof(stream), Pointer(Int64).null, pointerof(err)).should eq(0)
      read.call

      driver.statement_release.call(pointerof(stmt), pointerof(err)).should eq(0)
      driver.connection_release.call(pointerof(conn), pointerof(err)).should eq(0)
      driver.database_release.call(pointerof(db), pointerof(err)).should eq(0)
      driver.release.call(pointerof(driver), pointerof(err)).should eq(0)
      ADBC::AdbcDriverBridge.live_handles.should eq(0)
    end
  end

  it "passes connection options through CDriverClient before the connection opens" do
    with_echo_server do |server, pool, _, requests|
      client = ADBC::CDriverClient.flight_sql(pool: pool)
      client.open({"uri" => server.uri}) do |db|
        db.connect({"adbc.flight.sql.rpc.call_header.x-tenant" => "t2"}) do |conn|
          conn.query("a")[1].each(&.release)
          status_of { conn.query("forbidden") }.should eq(ADBC::StatusCode::UNAUTHORIZED)
        end
        status_of { db.connect({"adbc.connection.autocommit" => "false"}) }.should eq(ADBC::StatusCode::NOT_IMPLEMENTED)
      end
      client.close
      requests.receive["x-tenant"].should eq("t2")
      ADBC::AdbcDriverBridge.live_handles.should eq(0)
    end
  end

  it "refuses text which a C driver would see only up to its first zero byte" do
    with_echo_server do |server, pool, _, _|
      client = ADBC::CDriverClient.flight_sql(pool: pool)
      client.open({"uri" => server.uri}) do |db|
        status_of { db.set_option("a", "b\0c") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
        db.connect do |conn|
          status_of { conn.query("DELETE FROM t\0 WHERE id = 1") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
          status_of { conn.set_option("a\0b", "c") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
          status_of { conn.get_option("a\0b") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
          status_of { conn.get_objects(table_name: "t\0x") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
          status_of { conn.get_objects(table_types: ["TABLE", "VI\0EW"]) }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
          status_of { conn.get_statistics(table_name: "t\0x") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
          status_of { conn.get_table_schema(nil, nil, "t\0x") }.should eq(ADBC::StatusCode::INVALID_ARGUMENT)
        end
      end
      client.close
      ADBC::AdbcDriverBridge.live_handles.should eq(0)
    end
  end

  it "does not mistake comment text for placeholders or string delimiters" do
    with_checked_pool do |pool|
      batch = params([7_i64], pool)
      {
        "SELECT ? -- isn't it?\n"         => "SELECT 7 -- isn't it?\n",
        "-- don't\nSELECT ?"              => "-- don't\nSELECT 7",
        "/* what's $1? */ SELECT $1"      => "/* what's $1? */ SELECT 7",
        "SELECT 1 - ? / ? --"             => nil,
        "SELECT '-- ?', \"/*?\", ? /* ? " => "SELECT '-- ?', \"/*?\", 7 /* ? ",
      }.each do |sql, expected|
        if expected
          ADBC::SqlUtils.count_placeholders(sql).should eq(1)
          ADBC::SqlUtils.substitute_parameters(sql, batch).should eq(expected)
        else
          ADBC::SqlUtils.count_placeholders(sql).should eq(2)
        end
      end
      batch.release
    end
  end
end
