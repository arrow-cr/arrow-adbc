require "./spec_helper"

# Lightweight in-memory Arrow Flight SQL service for standalone ADBC specs.
private class InMemoryFlightSqlService
  include Arrow::FlightSql::Service

  getter pool : Arrow::MemoryPool
  getter ingested_tables : Hash(String, {Arrow::Schema, Array(Arrow::RecordBatch)})

  @mutex = Sync::Mutex.new
  @prepared = {} of String => {String, Int64?}
  @next_prep_id = 0
  @orders_schema : Arrow::Schema

  def initialize(@pool : Arrow::MemoryPool)
    @ingested_tables = {} of String => {Arrow::Schema, Array(Arrow::RecordBatch)}
    @orders_schema = Arrow::Schema.new([
      Arrow::Field.new("order_id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
    ])
  end

  def get_flight_info_statement(
    cmd : Arrow::FlightSql::CommandStatementQuery,
    descriptor : Arrow::Flight::FlightDescriptor,
  ) : Arrow::Flight::FlightInfo
    ticket_msg = Arrow::FlightSql::TicketStatementQuery.new(cmd.query.to_slice)
    ticket_bytes = Arrow::FlightSql::ProtobufAny.pack(
      Arrow::FlightSql::TYPE_URL_TICKET_STATEMENT_QUERY,
      ticket_msg.to_protobuf
    )
    schema = if cmd.query.includes?("FROM uploaded")
               @mutex.synchronize { @ingested_tables["uploaded"]?.try(&.[0]) } || @orders_schema
             else
               @orders_schema
             end
    make_flight_sql_info(schema, descriptor, ticket_bytes)
  end

  def do_get_statement(
    ticket : Arrow::FlightSql::TicketStatementQuery,
    raw_ticket : Bytes,
  ) : Arrow::BatchStream
    sql = String.new(ticket.statement_handle)
    if sql.includes?("FROM uploaded")
      entry = @mutex.synchronize { @ingested_tables["uploaded"]? }
      raise Arrow::SchemaError.new("Table uploaded not found") unless entry
      return Arrow::ArrayBatchStream.from_retained(entry[0], entry[1])
    end
    if sql.includes?("FROM orders_multi")
      return build_multi_orders_stream
    end
    min_id = sql.includes?("order_id >= 2") ? 2_i64 : 1_i64
    build_orders_stream(min_id)
  end

  def do_action_create_prepared_statement(
    req : Arrow::FlightSql::ActionCreatePreparedStatementRequest,
  ) : Arrow::FlightSql::ActionCreatePreparedStatementResult
    handle = @mutex.synchronize do
      @next_prep_id += 1
      h = "adbc-ps-#{@next_prep_id}"
      @prepared[h] = {req.query, nil}
      h
    end
    param_schema = Arrow::Schema.new([Arrow::Field.new("$1", Arrow::DataType.int64, nullable: false)])
    Arrow::FlightSql::ActionCreatePreparedStatementResult.new(
      prepared_statement_handle: handle.to_slice,
      dataset_schema: Arrow::Flight::WireCodec.encode_schema(@orders_schema),
      parameter_schema: Arrow::Flight::WireCodec.encode_schema(param_schema),
    )
  end

  def do_action_close_prepared_statement(
    req : Arrow::FlightSql::ActionClosePreparedStatementRequest,
  ) : Nil
    @mutex.synchronize { @prepared.delete(String.new(req.prepared_statement_handle)) }
  end

  def do_put_prepared_statement_query(
    cmd : Arrow::FlightSql::CommandPreparedStatementQuery,
    schema : Arrow::Schema,
    batches : Array(Arrow::RecordBatch),
  ) : Arrow::FlightSql::DoPutPreparedStatementResult
    handle = String.new(cmd.prepared_statement_handle)
    min_id : Int64? = nil
    begin
      if !batches.empty? && batches[0].row_count > 0
        min_id = batches[0][0].as(Arrow::Int64Array)[0]
      end
    ensure
      batches.each(&.release)
    end
    @mutex.synchronize do
      entry = @prepared[handle]? || raise Arrow::Error.new("Unknown handle #{handle}")
      @prepared[handle] = {entry[0], min_id}
    end
    Arrow::FlightSql::DoPutPreparedStatementResult.new(cmd.prepared_statement_handle)
  end

  def get_flight_info_prepared_statement(
    cmd : Arrow::FlightSql::CommandPreparedStatementQuery,
    descriptor : Arrow::Flight::FlightDescriptor,
  ) : Arrow::Flight::FlightInfo
    make_flight_sql_info(@orders_schema, descriptor, descriptor.cmd)
  end

  def do_get_prepared_statement(
    cmd : Arrow::FlightSql::CommandPreparedStatementQuery,
    raw_ticket : Bytes,
  ) : Arrow::BatchStream
    handle = String.new(cmd.prepared_statement_handle)
    min_id = @mutex.synchronize { @prepared[handle]?.try(&.[1]) || 1_i64 }
    build_orders_stream(min_id)
  end

  def do_put_fallback(
    descriptor : Arrow::Flight::FlightDescriptor,
    schema : Arrow::Schema,
    batches : Array(Arrow::RecordBatch),
  ) : Arrow::Flight::PutResult
    tname = descriptor.path.empty? ? "uploaded" : descriptor.path.join(".")
    total_rows = batches.sum(&.row_count).to_i64
    @mutex.synchronize do
      if old = @ingested_tables[tname]?
        old[1].each(&.release)
      end
      @ingested_tables[tname] = {schema, batches}
    end
    Arrow::Flight::PutResult.new("rows=#{total_rows}".to_slice)
  end

  def do_get_catalogs(cmd : Arrow::FlightSql::CommandGetCatalogs) : Arrow::BatchStream
    schema = Arrow::FlightSql::FlightSqlSchemas.get_catalogs
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::Utf8ViewArray.from_values(["main"], pool: @pool).as(Arrow::ColumnArray),
    ])
    Arrow::SingleBatchStream.new(schema, batch)
  end

  def do_get_db_schemas(cmd : Arrow::FlightSql::CommandGetDbSchemas) : Arrow::BatchStream
    schema = Arrow::FlightSql::FlightSqlSchemas.get_db_schemas
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::Utf8ViewArray.from_values(["main"], pool: @pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(["public"], pool: @pool).as(Arrow::ColumnArray),
    ])
    Arrow::SingleBatchStream.new(schema, batch)
  end

  def do_get_tables(cmd : Arrow::FlightSql::CommandGetTables) : Arrow::BatchStream
    schema = Arrow::FlightSql::FlightSqlSchemas.get_tables(cmd.include_schema?)
    cols = [
      Arrow::Utf8ViewArray.from_values(["main"], pool: @pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(["public"], pool: @pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(["orders"], pool: @pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(["TABLE"], pool: @pool).as(Arrow::ColumnArray),
    ]
    if cmd.include_schema?
      cols << Arrow::BinaryViewArray.from_values([Arrow::Flight::WireCodec.encode_schema(@orders_schema)], pool: @pool).as(Arrow::ColumnArray)
    end
    Arrow::SingleBatchStream.new(schema, Arrow::RecordBatch.new(schema, cols))
  end

  def do_get_table_types(cmd : Arrow::FlightSql::CommandGetTableTypes) : Arrow::BatchStream
    schema = Arrow::FlightSql::FlightSqlSchemas.get_table_types
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::Utf8ViewArray.from_values(["TABLE", "VIEW"], pool: @pool).as(Arrow::ColumnArray),
    ])
    Arrow::SingleBatchStream.new(schema, batch)
  end

  def do_get_sql_info(cmd : Arrow::FlightSql::CommandGetSqlInfo) : Arrow::BatchStream
    schema = Arrow::FlightSql::FlightSqlSchemas.get_sql_info
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::UInt32Array.from_values([
        Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_NAME,
        Arrow::FlightSql::SqlInfo::FLIGHT_SQL_SERVER_VERSION,
      ], pool: @pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(["ArrowDemoSQL", "0.1.0"], pool: @pool).as(Arrow::ColumnArray),
    ])
    Arrow::SingleBatchStream.new(schema, batch)
  end

  def release : Nil
    @mutex.synchronize do
      @ingested_tables.each_value { |(_, bs)| bs.each(&.release) }
      @ingested_tables.clear
    end
  end

  private def build_orders_stream(min_id : Int64) : Arrow::BatchStream
    rows = [{1_i64, "us-east", 25.0}, {2_i64, "eu-west", 120.5}, {3_i64, "ap-south", 80.0}].select { |(id, _, _)| id >= min_id }
    return Arrow::SingleBatchStream.new(@orders_schema, nil) if rows.empty?
    batch = Arrow::RecordBatch.new(@orders_schema, [
      Arrow::Int64Array.from_values(rows.map(&.[0]), pool: @pool).as(Arrow::ColumnArray),
      Arrow::Utf8ViewArray.from_values(rows.map(&.[1]), pool: @pool).as(Arrow::ColumnArray),
      Arrow::Float64Array.from_values(rows.map(&.[2]), pool: @pool).as(Arrow::ColumnArray),
    ])
    Arrow::SingleBatchStream.new(@orders_schema, batch)
  end

  private def build_multi_orders_stream : Arrow::BatchStream
    rows = [{1_i64, "us-east", 25.0}, {2_i64, "eu-west", 120.5}, {3_i64, "ap-south", 80.0}]
    batches = rows.map do |(id, region, amount)|
      Arrow::RecordBatch.new(@orders_schema, [
        Arrow::Int64Array.from_values([id], pool: @pool).as(Arrow::ColumnArray),
        Arrow::Utf8ViewArray.from_values([region], pool: @pool).as(Arrow::ColumnArray),
        Arrow::Float64Array.from_values([amount], pool: @pool).as(Arrow::ColumnArray),
      ])
    end
    Arrow::ArrayBatchStream.new(@orders_schema, batches)
  end
end

# Custom pluggable driver to verify AdbcDriverBridge.register_driver works with any Arrow::ADBC::Driver.
private class EchoDatabase < Arrow::ADBC::Database
  getter pool : Arrow::MemoryPool
  @options = {} of String => String

  def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
  end

  def set_option(key : String, value : String) : Nil
    @options[key] = value
  end

  def get_option(key : String) : String?
    @options[key]?
  end

  def connect(options : Hash(String, String) = {} of String => String) : Arrow::ADBC::Connection
    EchoConnection.new(@pool, @options["tag"]? || "default")
  end

  def close : Nil
  end
end

private class EchoConnection < Arrow::ADBC::Connection
  getter memory_pool : Arrow::MemoryPool
  getter tag : String

  def initialize(@memory_pool : Arrow::MemoryPool, @tag : String)
  end

  def set_option(key : String, value : String) : Nil
  end

  def new_statement : Arrow::ADBC::Statement
    EchoStatement.new(self)
  end

  def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream
    Arrow::ADBC::MetadataCodec.build_info_stream(
      {Arrow::ADBC::InfoCode::DRIVER_NAME => "echo-#{@tag}"},
      info_codes,
      @memory_pool,
    )
  end

  def get_objects(
    depth : Arrow::ADBC::ObjectDepth = Arrow::ADBC::ObjectDepth::All,
    catalog : String? = nil,
    db_schema : String? = nil,
    table_name : String? = nil,
    table_types : Array(String)? = nil,
    column_name : String? = nil,
  ) : Arrow::BatchStream
    Arrow::ADBC::MetadataCodec.build_objects_stream([] of Arrow::ADBC::CatalogObject, @memory_pool)
  end

  def get_table_types : Arrow::BatchStream
    Arrow::ADBC::MetadataCodec.build_table_types_stream(["ECHO"], @memory_pool)
  end

  def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
    Arrow::Schema.new([Arrow::Field.new("msg", Arrow::DataType.utf8_view, nullable: false)])
  end

  def close : Nil
  end
end

private class EchoStatement < Arrow::ADBC::Statement
  @conn : EchoConnection
  @sql : String = ""

  def initialize(@conn : EchoConnection)
  end

  def memory_pool : Arrow::MemoryPool
    @conn.memory_pool
  end

  def set_option(key : String, value : String) : Nil
  end

  def sql_query=(sql : String) : Nil
    @sql = sql
  end

  def prepare : Arrow::Schema?
    Arrow::Schema.new([Arrow::Field.new("echo", Arrow::DataType.utf8_view, nullable: false)])
  end

  def bind(batch : Arrow::RecordBatch) : Nil
  end

  def bind_stream(stream : Arrow::BatchStream) : Nil
    stream.close
  end

  def execute_query : Arrow::ADBC::ExecuteResult
    schema = Arrow::Schema.new([Arrow::Field.new("echo", Arrow::DataType.utf8_view, nullable: false)])
    batch = Arrow::RecordBatch.new(schema, [
      Arrow::Utf8ViewArray.from_values(["#{@conn.tag}:#{@sql}"], pool: @conn.memory_pool).as(Arrow::ColumnArray),
    ])
    Arrow::ADBC::ExecuteResult.new(Arrow::SingleBatchStream.new(schema, batch), 1_i64)
  end

  def execute_update : Int64
    1_i64
  end

  def close : Nil
  end
end

describe "Arrow::ADBC" do
  describe "ADBC 1.1.0 Status Codes & Errors" do
    it "matches all 15 official ADBC 1.1.0 status codes" do
      Arrow::ADBC::StatusCode::OK.value.should eq(0_u8)
      Arrow::ADBC::StatusCode::UNKNOWN.value.should eq(1_u8)
      Arrow::ADBC::StatusCode::NOT_IMPLEMENTED.value.should eq(2_u8)
      Arrow::ADBC::StatusCode::NOT_FOUND.value.should eq(3_u8)
      Arrow::ADBC::StatusCode::ALREADY_EXISTS.value.should eq(4_u8)
      Arrow::ADBC::StatusCode::INVALID_ARGUMENT.value.should eq(5_u8)
      Arrow::ADBC::StatusCode::INVALID_STATE.value.should eq(6_u8)
      Arrow::ADBC::StatusCode::INVALID_DATA.value.should eq(7_u8)
      Arrow::ADBC::StatusCode::INTEGRITY.value.should eq(8_u8)
      Arrow::ADBC::StatusCode::INTERNAL.value.should eq(9_u8)
      Arrow::ADBC::StatusCode::IO.value.should eq(10_u8)
      Arrow::ADBC::StatusCode::CANCELLED.value.should eq(11_u8)
      Arrow::ADBC::StatusCode::TIMEOUT.value.should eq(12_u8)
      Arrow::ADBC::StatusCode::UNAUTHENTICATED.value.should eq(13_u8)
      Arrow::ADBC::StatusCode::UNAUTHORIZED.value.should eq(14_u8)
    end

    it "constructs rich Arrow::ADBC::Error with vendor_code, 5-byte SQLSTATE, and maps Arrow exceptions" do
      err = Arrow::ADBC::Error.new(
        Arrow::ADBC::StatusCode::NOT_FOUND,
        "Table missing",
        vendor_code: 404,
        sqlstate: "42P01",
      )
      err.should be_a(Arrow::Error)
      err.status.should eq(Arrow::ADBC::StatusCode::NOT_FOUND)
      err.vendor_code.should eq(404)
      err.sqlstate_string.should eq("42P01")

      mapped = Arrow::ADBC::Error.from_exception(Arrow::UnsupportedError.new("nope"))
      mapped.status.should eq(Arrow::ADBC::StatusCode::NOT_IMPLEMENTED)
      mapped.sqlstate_string.should eq("0A000")

      mapped_to = Arrow::ADBC::Error.from_exception(Arrow::TimeoutError.new("slow"))
      mapped_to.status.should eq(Arrow::ADBC::StatusCode::TIMEOUT)

      mapped_c = Arrow::ADBC::Error.from_exception(Arrow::CancelledError.new("stop"))
      mapped_c.status.should eq(Arrow::ADBC::StatusCode::CANCELLED)
    end
  end

  describe "FlightSqlDriver over live Arrow::Flight::FlightServer" do
    it "executes queries, prepared statements, metadata discovery, and DoPut bulk ingest with zero leaks" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("adbc-flight-sql", maximum: 2)
          service = InMemoryFlightSqlService.new(server_pool)
          server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
          server.start

          driver = Arrow::ADBC::FlightSqlDriver.new(pool: client_pool)
          db = driver.open({"uri" => server.uri})
          conn = db.connect
          begin
            # 1. One-shot SQL query
            schema, batches = conn.query("SELECT * FROM orders WHERE order_id >= 2")
            begin
              schema.column_names.should eq(["order_id", "region", "amount"])
              batches.sum(&.row_count).should eq(2)
              batches[0]["order_id"].as(Arrow::Int64Array).to_a.should eq([2_i64, 3_i64])
              batches[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["eu-west", "ap-south"])
            ensure
              batches.each(&.release)
            end

            # 2. Prepared statement with bound parameters
            conn.new_statement do |stmt|
              stmt.sql_query = "SELECT * FROM orders WHERE order_id >= $1"
              prep_schema = stmt.prepare
              prep_schema.not_nil!.column_names.should eq(["order_id", "region", "amount"])
              stmt.parameter_schema.column_names.should eq(["$1"])

              p_batch = Arrow::RecordBatch.new(stmt.parameter_schema, [
                Arrow::Int64Array.from_values([3_i64], pool: client_pool).as(Arrow::ColumnArray),
              ])
              begin
                stmt.bind(p_batch)
              ensure
                p_batch.release
              end

              res = stmt.execute_query
              got = res.collect_batches
              begin
                got.sum(&.row_count).should eq(1)
                got[0]["order_id"].as(Arrow::Int64Array).to_a.should eq([3_i64])
              ensure
                got.each(&.release)
              end
            end

            # 3. Metadata: get_info, get_table_types, get_table_schema, get_objects
            info = Arrow::ADBC::MetadataCodec.parse_info_stream(conn.get_info)
            info[Arrow::ADBC::InfoCode::VENDOR_NAME].should eq("ArrowDemoSQL")
            info[Arrow::ADBC::InfoCode::DRIVER_NAME].should eq("arrow-adbc-flight-sql")

            ttypes = Arrow::ADBC::MetadataCodec.parse_table_types_stream(conn.get_table_types)
            ttypes.should eq(["TABLE", "VIEW"])

            tschema = conn.get_table_schema("main", "public", "orders")
            tschema.column_names.should eq(["order_id", "region", "amount"])

            objs = Arrow::ADBC::MetadataCodec.parse_objects_stream(conn.get_objects(depth: Arrow::ADBC::ObjectDepth::All))
            objs.size.should eq(1)
            objs[0].name.should eq("main")
            objs[0].db_schemas.not_nil![0].name.should eq("public")
            objs[0].db_schemas.not_nil![0].tables.not_nil![0].name.should eq("orders")
            objs[0].db_schemas.not_nil![0].tables.not_nil![0].columns.not_nil!.map(&.name).should eq(["order_id", "region", "amount"])

            # 4. Bulk ingest via DoPut
            up_schema = Arrow::Schema.new([Arrow::Field.new("k", Arrow::DataType.int64, nullable: false)])
            up_batch = Arrow::RecordBatch.new(up_schema, [
              Arrow::Int64Array.from_values([100_i64, 200_i64], pool: client_pool).as(Arrow::ColumnArray),
            ])
            begin
              conn.new_statement do |stmt|
                rows = stmt.ingest("uploaded", up_batch)
                rows.should eq(2_i64)
              end
            ensure
              up_batch.release
            end

            u_schema, u_batches = conn.query("SELECT * FROM uploaded")
            begin
              u_schema.column_names.should eq(["k"])
              u_batches[0]["k"].as(Arrow::Int64Array).to_a.should eq([100_i64, 200_i64])
            ensure
              u_batches.each(&.release)
            end
          ensure
            conn.close
            db.close
            server.stop
            service.release
          end
        end
      end
    end
  end

  describe "AdbcDriverBridge & CDriverClient C ABI round-trip" do
    it "round-trips FlightSqlDriver through ADBC 1.1.0 C ABI with zero handle or memory leaks" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("adbc-cabi-flight", maximum: 2)
          service = InMemoryFlightSqlService.new(server_pool)
          server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
          server.start

          c_client = Arrow::ADBC::CDriverClient.flight_sql(version: Arrow::ADBC::ADBC_VERSION_1_1_0, pool: client_pool)
          db = c_client.open({"uri" => server.uri})
          conn = db.connect
          begin
            db.get_option("uri").should eq(server.uri)

            schema, batches = conn.query("SELECT * FROM orders")
            begin
              schema.column_names.should eq(["order_id", "region", "amount"])
              batches.sum(&.row_count).should eq(3)
              batches[0]["order_id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
            ensure
              batches.each(&.release)
            end

            info = Arrow::ADBC::MetadataCodec.parse_info_stream(conn.get_info)
            info[Arrow::ADBC::InfoCode::VENDOR_NAME].should eq("ArrowDemoSQL")

            tschema = conn.get_table_schema("main", "public", "orders")
            tschema.column_names.should eq(["order_id", "region", "amount"])
          ensure
            conn.close
            db.close
            c_client.close
            server.stop
            service.release
          end

          Arrow::ADBC::AdbcDriverBridge.live_handles.should eq(0)
          Arrow::ADBC::AdbcDriverBridge.live_drivers.should eq(0)
        end
      end
    end

    it "supports pluggable custom drivers via AdbcDriverBridge.register_driver over C ABI 1.1.0 & 1.0.0" do
      with_checked_pool do |pool|
        Arrow::ADBC::AdbcDriverBridge.register_driver("echo") { EchoDatabase.new(pool) }
        begin
          [Arrow::ADBC::ADBC_VERSION_1_1_0, Arrow::ADBC::ADBC_VERSION_1_0_0].each do |ver|
            c_client = Arrow::ADBC::CDriverClient.for_driver("echo", version: ver, pool: pool)
            db = c_client.open({"tag" => "v#{ver}"})
            conn = db.connect
            begin
              schema, batches = conn.query("HELLO")
              begin
                schema.column_names.should eq(["echo"])
                batches[0]["echo"].as(Arrow::Utf8ViewArray).to_a.should eq(["v#{ver}:HELLO"])
              ensure
                batches.each(&.release)
              end

              info = Arrow::ADBC::MetadataCodec.parse_info_stream(conn.get_info)
              info[Arrow::ADBC::InfoCode::DRIVER_NAME].should eq("echo-v#{ver}")

              ttypes = Arrow::ADBC::MetadataCodec.parse_table_types_stream(conn.get_table_types)
              ttypes.should eq(["ECHO"])
            ensure
              conn.close
              db.close
              c_client.close
            end
          end

          Arrow::ADBC::AdbcDriverBridge.live_handles.should eq(0)
          Arrow::ADBC::AdbcDriverBridge.live_drivers.should eq(0)
        ensure
          Arrow::ADBC::AdbcDriverBridge.unregister_driver("echo")
        end
      end
    end

    it "cleanly closes ADBC C stream on early-exit with_batches &.first(1) with zero leaks" do
      with_checked_pool do |server_pool|
        with_checked_pool do |client_pool|
          ctx = Fiber::ExecutionContext::Parallel.new("adbc-cabi-early-exit", maximum: 2)
          service = InMemoryFlightSqlService.new(server_pool)
          server = Arrow::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: server_pool, exec_ctx: ctx)
          server.start

          c_client = Arrow::ADBC::CDriverClient.flight_sql(version: Arrow::ADBC::ADBC_VERSION_1_1_0, pool: client_pool)
          db = c_client.open({"uri" => server.uri})
          conn = db.connect
          begin
            conn.new_statement do |stmt|
              stmt.sql_query = "SELECT * FROM orders_multi"
              res = stmt.execute_query
              first_ids = res.stream.with_batches do |batches|
                batches.first(1).map { |b| b["order_id"].as(Arrow::Int64Array).to_a }.to_a
              end
              first_ids.should eq([[1_i64]])
            end
          ensure
            conn.close
            db.close
            c_client.close
            server.stop
            service.release
          end

          Arrow::ADBC::AdbcDriverBridge.live_handles.should eq(0)
          Arrow::ADBC::AdbcDriverBridge.live_drivers.should eq(0)
        end
      end
    end
  end
end
