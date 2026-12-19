require "./spec_helper"
require "file_utils"

private def make_orders_schema : Querious::Columnar::Schema
  Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
  ])
end

private def make_orders_batch(pool : Querious::Columnar::MemoryPool, start_id : Int64 = 1_i64) : Querious::Columnar::RecordBatch
  schema = make_orders_schema
  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values([start_id, start_id + 1, start_id + 2, start_id + 3], pool: pool),
    Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 10_i64, 30_i64], pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(["us-east", "eu-west", "us-east", "ap-south"], pool: pool),
    Querious::Columnar::Float64Array.from_values([25.0, 120.5, 80.0, 45.0], pool: pool),
  ] of Querious::Columnar::ColumnArray)
end

private def make_users_schema : Querious::Columnar::Schema
  Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])
end

private def make_users_batch(pool : Querious::Columnar::MemoryPool) : Querious::Columnar::RecordBatch
  Querious::Columnar::RecordBatch.new(make_users_schema, [
    Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
    Querious::Columnar::Utf8ViewArray.from_values(["Alice", "Bob", "Carol"], pool: pool),
  ] of Querious::Columnar::ColumnArray)
end

describe "Querious::Adbc" do
  describe "ADBC 1.1.0 Status Codes & Errors" do
    it "matches all 15 official ADBC 1.1.0 status codes" do
      Querious::Adbc::AdbcStatusCode::OK.value.should eq(0_u8)
      Querious::Adbc::AdbcStatusCode::UNKNOWN.value.should eq(1_u8)
      Querious::Adbc::AdbcStatusCode::NOT_IMPLEMENTED.value.should eq(2_u8)
      Querious::Adbc::AdbcStatusCode::NOT_FOUND.value.should eq(3_u8)
      Querious::Adbc::AdbcStatusCode::ALREADY_EXISTS.value.should eq(4_u8)
      Querious::Adbc::AdbcStatusCode::INVALID_ARGUMENT.value.should eq(5_u8)
      Querious::Adbc::AdbcStatusCode::INVALID_STATE.value.should eq(6_u8)
      Querious::Adbc::AdbcStatusCode::INVALID_DATA.value.should eq(7_u8)
      Querious::Adbc::AdbcStatusCode::INTEGRITY.value.should eq(8_u8)
      Querious::Adbc::AdbcStatusCode::INTERNAL.value.should eq(9_u8)
      Querious::Adbc::AdbcStatusCode::IO.value.should eq(10_u8)
      Querious::Adbc::AdbcStatusCode::CANCELLED.value.should eq(11_u8)
      Querious::Adbc::AdbcStatusCode::TIMEOUT.value.should eq(12_u8)
      Querious::Adbc::AdbcStatusCode::UNAUTHENTICATED.value.should eq(13_u8)
      Querious::Adbc::AdbcStatusCode::UNAUTHORIZED.value.should eq(14_u8)
    end

    it "constructs rich AdbcError with vendor_code and 5-byte SQLSTATE" do
      err = Querious::Adbc::AdbcError.new(
        Querious::Adbc::AdbcStatusCode::NOT_FOUND,
        "Table missing",
        vendor_code: 404,
        sqlstate: "42P01",
      )
      err.should be_a(Querious::Error)
      err.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_FOUND)
      err.vendor_code.should eq(404)
      err.sqlstate_string.should eq("42P01")

      mapped = Querious::Adbc::AdbcError.from_exception(Querious::UnsupportedError.new("nope"))
      mapped.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_IMPLEMENTED)
      mapped.sqlstate_string.should eq("0A000")
    end
  end

  describe "LocalDriver" do
    it "executes SQL queries, prepared statements, parameter binding, and metadata with zero memory leaks" do
      with_checked_pool do |pool|
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        orders_tbl = session.register_batches("orders", make_orders_schema, [make_orders_batch(pool)])

        driver = Querious::Adbc::LocalDriver.new(session: session)
        db = driver.open
        conn = db.connect

        begin
          # 1. Ad-hoc SQL query
          schema, batches = conn.query("SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY total DESC")
          begin
            schema.column_names.should eq(["region", "total"])
            batches.sum(&.row_count).should eq(3)
            b = batches[0]
            b["region"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("eu-west")
            b["total"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(120.5, 1e-6)
          ensure
            batches.each(&.release)
          end

          # 2. Prepared statement + parameter binding
          stmt = conn.new_statement
          begin
            stmt.sql_query = "SELECT order_id, amount FROM orders WHERE region = $1 AND amount >= $2 ORDER BY order_id"
            prep_schema = stmt.prepare
            prep_schema.not_nil!.column_names.should eq(["order_id", "amount"])

            param_schema = Querious::Columnar::Schema.new([
              Querious::Columnar::Field.new("$1", Querious::Columnar::DataType.utf8_view, nullable: false),
              Querious::Columnar::Field.new("$2", Querious::Columnar::DataType.float64, nullable: false),
            ])
            params = Querious::Columnar::RecordBatch.new(param_schema, [
              Querious::Columnar::Utf8ViewArray.from_values(["us-east"], pool: pool),
              Querious::Columnar::Float64Array.from_values([50.0], pool: pool),
            ] of Querious::Columnar::ColumnArray)
            begin
              stmt.bind(params)
            ensure
              params.release
            end

            res = stmt.execute_query
            rows = res.collect_batches
            begin
              rows.sum(&.row_count).should eq(1)
              rows[0]["order_id"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
              rows[0]["amount"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(80.0, 1e-6)
            ensure
              rows.each(&.release)
            end
          ensure
            stmt.close
          end

          # 3. get_info (full and filtered)
          all_info = Querious::Adbc::MetadataCodec.parse_info_stream(conn.get_info)
          all_info[Querious::Adbc::InfoCode::VENDOR_NAME].should eq("Querious")
          all_info[Querious::Adbc::InfoCode::DRIVER_NAME].should eq("querious-adbc-local")
          all_info[Querious::Adbc::InfoCode::DRIVER_ADBC_VERSION].should eq(Querious::Adbc::ADBC_VERSION_1_1_0.to_s)

          filtered_info = Querious::Adbc::MetadataCodec.parse_info_stream(
            conn.get_info([Querious::Adbc::InfoCode::VENDOR_NAME, Querious::Adbc::InfoCode::DRIVER_VERSION])
          )
          filtered_info.size.should eq(2)
          filtered_info[Querious::Adbc::InfoCode::VENDOR_NAME].should eq("Querious")

          # 4. get_table_types & get_table_schema
          table_types = Querious::Adbc::MetadataCodec.parse_table_types_stream(conn.get_table_types)
          table_types.should contain("TABLE")
          table_types.should contain("STREAM")

          tschema = conn.get_table_schema("querious", "public", "orders")
          tschema.column_names.should eq(["order_id", "user_id", "region", "amount"])

          expect_raises(Querious::Adbc::AdbcError) do
            conn.get_table_schema(nil, nil, "does_not_exist")
          end.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_FOUND)

          # 5. get_objects at all depths
          cat_only = Querious::Adbc::MetadataCodec.parse_objects_stream(
            conn.get_objects(depth: Querious::Adbc::ObjectDepth::Catalogs)
          )
          cat_only.size.should eq(1)
          cat_only[0].name.should eq("querious")
          cat_only[0].db_schemas.should be_nil

          full_objs = Querious::Adbc::MetadataCodec.parse_objects_stream(
            conn.get_objects(depth: Querious::Adbc::ObjectDepth::All, table_name: "ord%")
          )
          full_objs.size.should eq(1)
          pub = full_objs[0].db_schemas.not_nil!.find { |s| s.name == "public" }.not_nil!
          tbls = pub.tables.not_nil!
          tbls.size.should eq(1)
          tbls[0].name.should eq("orders")
          tbls[0].columns.not_nil!.map(&.name).should eq(["order_id", "user_id", "region", "amount"])
          tbls[0].columns.not_nil!.map(&.ordinal_position).should eq([1, 2, 3, 4])

          # 6. Transaction stubs
          conn.autocommit?.should be_true
          expect_raises(Querious::Adbc::AdbcError) { conn.commit }.status.should eq(Querious::Adbc::AdbcStatusCode::INVALID_STATE)
          conn.autocommit = false
          conn.autocommit?.should be_false
          expect_raises(Querious::Adbc::AdbcError) { conn.commit }.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_IMPLEMENTED)
          expect_raises(Querious::Adbc::AdbcError) { conn.rollback }.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_IMPLEMENTED)

          # 7. Zero-copy ArrowArrayStream export + early release
          z_stmt = conn.new_statement
          begin
            z_stmt.sql_query = "SELECT order_id, region FROM orders ORDER BY order_id"
            c_stream, _rows = z_stmt.execute_arrow_stream
            begin
              imp_schema, imp_batches = Querious::Columnar::CDataInterface.import_stream(pointerof(c_stream), pool)
              begin
                imp_schema.column_names.should eq(["order_id", "region"])
                imp_batches.sum(&.row_count).should eq(4)
              ensure
                imp_batches.each(&.release)
              end
            ensure
              Querious::Columnar::CDataInterface.release_stream(pointerof(c_stream))
            end
          ensure
            z_stmt.close
          end
          Querious::Columnar::CDataInterface.live_export_pins.should eq(0)
        ensure
          conn.close
          db.close
          orders_tbl.release
        end
      end
    end

    it "supports bulk ingestion in create, append, replace, and create_append modes with zero leaks" do
      with_checked_pool do |pool|
        driver = Querious::Adbc::LocalDriver.new(pool: pool)
        driver.open do |db|
          db.connect do |conn|
            b1 = make_orders_batch(pool, start_id: 1_i64)
            b2 = make_orders_batch(pool, start_id: 100_i64)
            begin
              # Create
              conn.new_statement do |stmt|
                stmt.ingest("ingested_orders", b1, mode: Querious::Adbc::IngestMode::Create).should eq(4_i64)
              end

              # Duplicate Create -> ALREADY_EXISTS
              conn.new_statement do |stmt|
                expect_raises(Querious::Adbc::AdbcError) do
                  stmt.ingest("ingested_orders", b1, mode: Querious::Adbc::IngestMode::Create)
                end.status.should eq(Querious::Adbc::AdbcStatusCode::ALREADY_EXISTS)
              end

              # Append to missing -> NOT_FOUND
              conn.new_statement do |stmt|
                expect_raises(Querious::Adbc::AdbcError) do
                  stmt.ingest("missing_table", b1, mode: Querious::Adbc::IngestMode::Append)
                end.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_FOUND)
              end

              # Append
              conn.new_statement do |stmt|
                stmt.ingest("ingested_orders", b2, mode: Querious::Adbc::IngestMode::Append).should eq(4_i64)
              end

              _s, cnt_batches = conn.query("SELECT COUNT(*) AS cnt FROM ingested_orders")
              begin
                cnt_batches[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(8_i64)
              ensure
                cnt_batches.each(&.release)
              end

              # Replace
              conn.new_statement do |stmt|
                stmt.ingest("ingested_orders", b2, mode: Querious::Adbc::IngestMode::Replace).should eq(4_i64)
              end

              _s, min_batches = conn.query("SELECT MIN(order_id) AS min_id, COUNT(*) AS cnt FROM ingested_orders")
              begin
                min_batches[0]["min_id"].as(Querious::Columnar::Int64Array)[0].should eq(100_i64)
                min_batches[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(4_i64)
              ensure
                min_batches.each(&.release)
              end

              # CreateAppend on new table via bind_stream
              stream = Querious::Adbc::ArrayRecordBatchStream.new(b1.schema, [b1.retain, b2.retain])
              conn.new_statement do |stmt|
                stmt.ingest("stream_orders", stream, mode: Querious::Adbc::IngestMode::CreateAppend).should eq(8_i64)
              end

              _s, scnt = conn.query("SELECT COUNT(*) AS cnt FROM stream_orders")
              begin
                scnt[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(8_i64)
              ensure
                scnt.each(&.release)
              end
            ensure
              b1.release
              b2.release
            end
          end
        end
      end
    end
  end

  describe "FlightSqlDriver" do
    it "executes queries, prepared statements, and metadata RPCs against a live FlightSqlService" do
      with_checked_pool do |pool|
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        orders_tbl = session.register_batches("orders", make_orders_schema, [make_orders_batch(pool)])
        service = Querious::Flight::FlightSqlService.new(session)
        server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: pool)
        server.start

        driver = Querious::Adbc::FlightSqlDriver.new(pool: pool)
        db = driver.open({"uri" => "grpc://127.0.0.1:#{server.port}"})
        conn = db.connect

        begin
          # 1. Ad-hoc streaming SQL query
          schema, batches = conn.query("SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region")
          begin
            schema.column_names.should eq(["region", "total"])
            batches.sum(&.row_count).should eq(3)
            batches[0]["region"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("ap-south")
            batches[0]["total"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(45.0, 1e-6)
          ensure
            batches.each(&.release)
          end

          # 2. Prepared statement with bound parameters
          stmt = conn.new_statement
          begin
            stmt.sql_query = "SELECT order_id FROM orders WHERE user_id = $1 ORDER BY order_id"
            stmt.prepare
            p_schema = Querious::Columnar::Schema.new([
              Querious::Columnar::Field.new("$1", Querious::Columnar::DataType.int64, nullable: false),
            ])
            p_batch = Querious::Columnar::RecordBatch.new(p_schema, [
              Querious::Columnar::Int64Array.from_values([10_i64], pool: pool),
            ] of Querious::Columnar::ColumnArray)
            begin
              stmt.bind(p_batch)
            ensure
              p_batch.release
            end
            res = stmt.execute_query
            rows = res.collect_batches
            begin
              ids = [] of Int64
              rows.each do |rb|
                col = rb["order_id"].as(Querious::Columnar::Int64Array)
                col.length.times { |i| ids << col[i].not_nil! }
              end
              ids.should eq([1_i64, 3_i64])
            ensure
              rows.each(&.release)
            end
          ensure
            stmt.close
          end

          # 3. get_info, get_table_types, get_table_schema, get_objects
          info = Querious::Adbc::MetadataCodec.parse_info_stream(conn.get_info)
          info[Querious::Adbc::InfoCode::VENDOR_NAME].should eq("Querious")
          info[Querious::Adbc::InfoCode::DRIVER_NAME].should eq("querious-adbc-flight-sql")

          ttypes = Querious::Adbc::MetadataCodec.parse_table_types_stream(conn.get_table_types)
          ttypes.should contain("TABLE")

          tschema = conn.get_table_schema("querious", "public", "orders")
          tschema.column_names.should eq(["order_id", "user_id", "region", "amount"])

          objs = Querious::Adbc::MetadataCodec.parse_objects_stream(
            conn.get_objects(depth: Querious::Adbc::ObjectDepth::All)
          )
          objs.map(&.name).should contain("querious")
          pub = objs[0].db_schemas.not_nil!.find { |s| s.name == "public" }.not_nil!
          ord = pub.tables.not_nil!.find { |t| t.name == "orders" }.not_nil!
          ord.columns.not_nil!.map(&.name).should eq(["order_id", "user_id", "region", "amount"])
        ensure
          conn.close
          db.close
          server.stop
          service.release_ingested
          orders_tbl.release
        end
      end
    end
  end

  describe "ADBC 1.1.0 C ABI Exports & CDriverClient" do
    it "round-trips querious_adbc_driver_init -> CAdbcDriver -> CDriverClient for v1.1.0 and v1.0.0" do
      with_checked_pool do |pool|
        session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        orders_tbl = session.register_batches("orders", make_orders_schema, [make_orders_batch(pool)])
        uri = "querious://c-abi-spec-#{session.object_id}"
        Querious::Adbc::LocalDriver.register_session(uri, session)

        begin
          [Querious::Adbc::ADBC_VERSION_1_1_0, Querious::Adbc::ADBC_VERSION_1_0_0].each do |ver|
            client = Querious::Adbc::CDriverClient.querious_local(version: ver, pool: pool)
            begin
              client.version.should eq(ver)
              db = client.open({"uri" => uri})
              conn = db.connect

              begin
                # Query via C ABI
                schema, batches = conn.query("SELECT order_id, region, amount FROM orders WHERE amount > 50 ORDER BY order_id")
                begin
                  schema.column_names.should eq(["order_id", "region", "amount"])
                  batches.sum(&.row_count).should eq(2)
                  batches[0]["order_id"].as(Querious::Columnar::Int64Array)[0].should eq(2_i64)
                  batches[0]["order_id"].as(Querious::Columnar::Int64Array)[1].should eq(3_i64)
                ensure
                  batches.each(&.release)
                end

                # Metadata via C ABI
                info = Querious::Adbc::MetadataCodec.parse_info_stream(conn.get_info)
                info[Querious::Adbc::InfoCode::VENDOR_NAME].should eq("Querious")

                objs = Querious::Adbc::MetadataCodec.parse_objects_stream(
                  conn.get_objects(depth: Querious::Adbc::ObjectDepth::All)
                )
                objs[0].name.should eq("querious")
                objs[0].db_schemas.not_nil![0].tables.not_nil![0].columns.not_nil!.size.should eq(4)

                tschema = conn.get_table_schema("querious", "public", "orders")
                tschema.column_names.should eq(["order_id", "user_id", "region", "amount"])

                # Prepared statement & StatementBind via C ABI
                stmt = conn.new_statement
                begin
                  stmt.sql_query = "SELECT COUNT(*) AS cnt FROM orders WHERE region = $1"
                  prep_sch = stmt.prepare
                  if ver == Querious::Adbc::ADBC_VERSION_1_1_0
                    prep_sch.not_nil!.column_names.should eq(["cnt"])
                    stmt.execute_schema.column_names.should eq(["cnt"])
                  end

                  p_batch = Querious::Columnar::RecordBatch.new(
                    Querious::Columnar::Schema.new([
                      Querious::Columnar::Field.new("$1", Querious::Columnar::DataType.utf8_view, nullable: false),
                    ]),
                    [Querious::Columnar::Utf8ViewArray.from_values(["us-east"], pool: pool)] of Querious::Columnar::ColumnArray
                  )
                  begin
                    stmt.bind(p_batch)
                  ensure
                    p_batch.release
                  end

                  res = stmt.execute_query
                  rbatches = res.collect_batches
                  begin
                    rbatches[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(2_i64)
                  ensure
                    rbatches.each(&.release)
                  end
                ensure
                  stmt.close
                end

                # Error propagation across C ABI
                expect_raises(Querious::Adbc::AdbcError) do
                  conn.get_table_schema(nil, nil, "no_such_table")
                end.status.should eq(Querious::Adbc::AdbcStatusCode::NOT_FOUND)
              ensure
                conn.close
                db.close
              end
            ensure
              client.close
            end
          end

          Querious::Adbc::AdbcDriverBridge.live_handles.should eq(0)
          Querious::Columnar::CDataInterface.live_export_pins.should eq(0)
        ensure
          Querious::Adbc::LocalDriver.unregister_session(uri)
          orders_tbl.release
        end
      end
    end

    it "interoperates with real compiled C code (C consumer -> Crystal ADBC driver AND Crystal dlopen -> C ADBC driver)" do
      cc_path = Process.find_executable("cc")
      next unless cc_path

      with_checked_pool do |pool|
        tmp_dir = File.tempname("querious_adbc_c_test")
        Dir.mkdir_p(tmp_dir)
        ext = {% if flag?(:darwin) %} "dylib" {% else %} "so" {% end %}

        begin
          # ------------------------------------------------------------------
          # Part A: Real C consumer invoking Crystal's `querious_adbc_driver_init`
          # and reading ArrowArrayStream zero-copy in C!
          # ------------------------------------------------------------------
          consumer_c = File.join(tmp_dir, "c_consumer.c")
          consumer_lib = File.join(tmp_dir, "libc_consumer.#{ext}")
          File.write(consumer_c, <<-C)
            #include <stdint.h>
            #include <stddef.h>
            #include <string.h>

            struct ArrowSchema {
              const char* format;
              const char* name;
              const char* metadata;
              int64_t flags;
              int64_t n_children;
              struct ArrowSchema** children;
              struct ArrowSchema* dictionary;
              void (*release)(struct ArrowSchema*);
              void* private_data;
            };

            struct ArrowArray {
              int64_t length;
              int64_t null_count;
              int64_t offset;
              int64_t n_buffers;
              int64_t n_children;
              const void** buffers;
              struct ArrowArray** children;
              struct ArrowArray* dictionary;
              void (*release)(struct ArrowArray*);
              void* private_data;
            };

            struct ArrowArrayStream {
              int (*get_schema)(struct ArrowArrayStream*, struct ArrowSchema*);
              int (*get_next)(struct ArrowArrayStream*, struct ArrowArray*);
              const char* (*get_last_error)(struct ArrowArrayStream*);
              void (*release)(struct ArrowArrayStream*);
              void* private_data;
            };

            typedef uint8_t AdbcStatusCode;

            struct AdbcError {
              char* message;
              int32_t vendor_code;
              char sqlstate[5];
              void (*release)(struct AdbcError*);
              void* private_data;
              void* private_driver;
            };

            struct AdbcErrorDetail {
              const char* key;
              const uint8_t* value;
              size_t value_length;
            };

            struct AdbcDriver;

            struct AdbcDatabase {
              void* private_data;
              struct AdbcDriver* private_driver;
            };

            struct AdbcConnection {
              void* private_data;
              struct AdbcDriver* private_driver;
            };

            struct AdbcStatement {
              void* private_data;
              struct AdbcDriver* private_driver;
            };

            struct AdbcPartitions {
              size_t num_partitions;
              const uint8_t** partitions;
              const size_t* partition_lengths;
              void* private_data;
              void (*release)(struct AdbcPartitions*);
            };

            struct AdbcDriver {
              void* private_data;
              void* private_manager;
              AdbcStatusCode (*release)(struct AdbcDriver*, struct AdbcError*);
              AdbcStatusCode (*DatabaseInit)(struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*DatabaseNew)(struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*DatabaseSetOption)(struct AdbcDatabase*, const char*, const char*, struct AdbcError*);
              AdbcStatusCode (*DatabaseRelease)(struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*ConnectionCommit)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetInfo)(struct AdbcConnection*, const uint32_t*, size_t, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetObjects)(struct AdbcConnection*, int, const char*, const char*, const char*, const char**, const char*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetTableSchema)(struct AdbcConnection*, const char*, const char*, const char*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetTableTypes)(struct AdbcConnection*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionInit)(struct AdbcConnection*, struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*ConnectionNew)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionSetOption)(struct AdbcConnection*, const char*, const char*, struct AdbcError*);
              AdbcStatusCode (*ConnectionReadPartition)(struct AdbcConnection*, const uint8_t*, size_t, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionRelease)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionRollback)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*StatementBind)(struct AdbcStatement*, struct ArrowArray*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*StatementBindStream)(struct AdbcStatement*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*StatementExecuteQuery)(struct AdbcStatement*, struct ArrowArrayStream*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*StatementExecutePartitions)(struct AdbcStatement*, struct ArrowSchema*, struct AdbcPartitions*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*StatementGetParameterSchema)(struct AdbcStatement*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*StatementNew)(struct AdbcConnection*, struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementPrepare)(struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementRelease)(struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementSetOption)(struct AdbcStatement*, const char*, const char*, struct AdbcError*);
              AdbcStatusCode (*StatementSetSqlQuery)(struct AdbcStatement*, const char*, struct AdbcError*);
              AdbcStatusCode (*StatementSetSubstraitPlan)(struct AdbcStatement*, const uint8_t*, size_t, struct AdbcError*);
              int (*ErrorGetDetailCount)(const struct AdbcError*);
              struct AdbcErrorDetail (*ErrorGetDetail)(const struct AdbcError*, int);
              const struct AdbcError* (*ErrorFromArrayStream)(struct ArrowArrayStream*, AdbcStatusCode*);
              AdbcStatusCode (*DatabaseGetOption)(struct AdbcDatabase*, const char*, char*, size_t*, struct AdbcError*);
              AdbcStatusCode (*DatabaseGetOptionBytes)(struct AdbcDatabase*, const char*, uint8_t*, size_t*, struct AdbcError*);
              AdbcStatusCode (*DatabaseGetOptionDouble)(struct AdbcDatabase*, const char*, double*, struct AdbcError*);
              AdbcStatusCode (*DatabaseGetOptionInt)(struct AdbcDatabase*, const char*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*DatabaseSetOptionBytes)(struct AdbcDatabase*, const char*, const uint8_t*, size_t, struct AdbcError*);
              AdbcStatusCode (*DatabaseSetOptionDouble)(struct AdbcDatabase*, const char*, double, struct AdbcError*);
              AdbcStatusCode (*DatabaseSetOptionInt)(struct AdbcDatabase*, const char*, int64_t, struct AdbcError*);
              AdbcStatusCode (*ConnectionCancel)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetOption)(struct AdbcConnection*, const char*, char*, size_t*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetOptionBytes)(struct AdbcConnection*, const char*, uint8_t*, size_t*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetOptionDouble)(struct AdbcConnection*, const char*, double*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetOptionInt)(struct AdbcConnection*, const char*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetStatistics)(struct AdbcConnection*, const char*, const char*, const char*, char, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetStatisticNames)(struct AdbcConnection*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionSetOptionBytes)(struct AdbcConnection*, const char*, const uint8_t*, size_t, struct AdbcError*);
              AdbcStatusCode (*ConnectionSetOptionDouble)(struct AdbcConnection*, const char*, double, struct AdbcError*);
              AdbcStatusCode (*ConnectionSetOptionInt)(struct AdbcConnection*, const char*, int64_t, struct AdbcError*);
              AdbcStatusCode (*StatementCancel)(struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementExecuteSchema)(struct AdbcStatement*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*StatementGetOption)(struct AdbcStatement*, const char*, char*, size_t*, struct AdbcError*);
              AdbcStatusCode (*StatementGetOptionBytes)(struct AdbcStatement*, const char*, uint8_t*, size_t*, struct AdbcError*);
              AdbcStatusCode (*StatementGetOptionDouble)(struct AdbcStatement*, const char*, double*, struct AdbcError*);
              AdbcStatusCode (*StatementGetOptionInt)(struct AdbcStatement*, const char*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*StatementSetOptionBytes)(struct AdbcStatement*, const char*, const uint8_t*, size_t, struct AdbcError*);
              AdbcStatusCode (*StatementSetOptionDouble)(struct AdbcStatement*, const char*, double, struct AdbcError*);
              AdbcStatusCode (*StatementSetOptionInt)(struct AdbcStatement*, const char*, int64_t, struct AdbcError*);
            };

            typedef AdbcStatusCode (*AdbcDriverInitFunc)(int, void*, struct AdbcError*);

            int64_t run_c_consumer_test(AdbcDriverInitFunc init_fn, const char* uri, const char* sql) {
              struct AdbcDriver drv;
              memset(&drv, 0, sizeof(drv));
              struct AdbcError err;
              memset(&err, 0, sizeof(err));

              if (init_fn(1001000, &drv, &err) != 0) return -1;

              struct AdbcDatabase db = {0, 0};
              struct AdbcConnection conn = {0, 0};
              struct AdbcStatement stmt = {0, 0};
              struct ArrowArrayStream stream;
              memset(&stream, 0, sizeof(stream));

              if (drv.DatabaseNew(&db, &err) != 0) return -2;
              if (drv.DatabaseSetOption(&db, "uri", uri, &err) != 0) return -3;
              if (drv.DatabaseInit(&db, &err) != 0) return -4;
              if (drv.ConnectionNew(&conn, &err) != 0) return -5;
              if (drv.ConnectionInit(&conn, &db, &err) != 0) return -6;
              if (drv.StatementNew(&conn, &stmt, &err) != 0) return -7;
              if (drv.StatementSetSqlQuery(&stmt, sql, &err) != 0) return -8;

              int64_t rows_affected = -1;
              if (drv.StatementExecuteQuery(&stmt, &stream, &rows_affected, &err) != 0) return -9;

              struct ArrowSchema schema;
              memset(&schema, 0, sizeof(schema));
              if (stream.get_schema(&stream, &schema) != 0) return -10;
              if (strcmp(schema.format, "+s") != 0 || schema.n_children != 1 || strcmp(schema.children[0]->format, "l") != 0) {
                if (schema.release) schema.release(&schema);
                if (stream.release) stream.release(&stream);
                return -11;
              }
              if (schema.release) schema.release(&schema);

              int64_t total_sum = 0;
              for (;;) {
                struct ArrowArray batch;
                memset(&batch, 0, sizeof(batch));
                if (stream.get_next(&stream, &batch) != 0) return -12;
                if (!batch.release) break;
                const int64_t* vals = (const int64_t*)batch.children[0]->buffers[1];
                for (int64_t i = 0; i < batch.length; i++) {
                  total_sum += vals[batch.children[0]->offset + i];
                }
                batch.release(&batch);
              }

              if (stream.release) stream.release(&stream);
              drv.StatementRelease(&stmt, &err);
              drv.ConnectionRelease(&conn, &err);
              drv.DatabaseRelease(&db, &err);
              if (drv.release) drv.release(&drv, &err);
              return total_sum;
            }
          C

          status = Process.run(cc_path, ["-shared", "-fPIC", "-O2", "-o", consumer_lib, consumer_c])
          status.success?.should be_true

          session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
          orders_tbl = session.register_batches("orders", make_orders_schema, [make_orders_batch(pool)])
          uri = "querious://c-consumer-#{session.object_id}"
          Querious::Adbc::LocalDriver.register_session(uri, session)

          begin
            dl = Querious::Adbc::LibAdbcDL.dlopen(consumer_lib, Querious::Adbc::LibAdbcDL::RTLD_NOW)
            dl.null?.should be_false
            begin
              sym = Querious::Adbc::LibAdbcDL.dlsym(dl, "run_c_consumer_test")
              sym.null?.should be_false
              fn = Proc(Void*, LibC::Char*, LibC::Char*, Int64).new(sym, Pointer(Void).null)
              init_cb = ->(v : Int32, raw : Void*, e : Querious::Adbc::AdbcCABI::CAdbcError*) {
                Querious::Adbc::AdbcDriverBridge.init_local_driver(v, raw, e).value
              }
              # order_ids are 1, 2, 3, 4 => sum = 10
              sum = fn.call(init_cb.pointer, uri.to_unsafe, "SELECT order_id FROM orders".to_unsafe)
              sum.should eq(10_i64)
            ensure
              Querious::Adbc::LibAdbcDL.dlclose(dl)
            end

            Querious::Adbc::AdbcDriverBridge.live_handles.should eq(0)
            Querious::Columnar::CDataInterface.live_export_pins.should eq(0)
          ensure
            Querious::Adbc::LocalDriver.unregister_session(uri)
            orders_tbl.release
          end

          # ------------------------------------------------------------------
          # Part B: Real compiled C ADBC driver loaded via `CDriverClient.load` (`dlopen`)
          # ------------------------------------------------------------------
          driver_c = File.join(tmp_dir, "mock_c_driver.c")
          driver_lib = File.join(tmp_dir, "libmock_adbc.#{ext}")
          File.write(driver_c, <<-C)
            #include <stdint.h>
            #include <stddef.h>
            #include <stdlib.h>
            #include <string.h>

            struct ArrowSchema {
              const char* format;
              const char* name;
              const char* metadata;
              int64_t flags;
              int64_t n_children;
              struct ArrowSchema** children;
              struct ArrowSchema* dictionary;
              void (*release)(struct ArrowSchema*);
              void* private_data;
            };

            struct ArrowArray {
              int64_t length;
              int64_t null_count;
              int64_t offset;
              int64_t n_buffers;
              int64_t n_children;
              const void** buffers;
              struct ArrowArray** children;
              struct ArrowArray* dictionary;
              void (*release)(struct ArrowArray*);
              void* private_data;
            };

            struct ArrowArrayStream {
              int (*get_schema)(struct ArrowArrayStream*, struct ArrowSchema*);
              int (*get_next)(struct ArrowArrayStream*, struct ArrowArray*);
              const char* (*get_last_error)(struct ArrowArrayStream*);
              void (*release)(struct ArrowArrayStream*);
              void* private_data;
            };

            typedef uint8_t AdbcStatusCode;

            struct AdbcError {
              char* message;
              int32_t vendor_code;
              char sqlstate[5];
              void (*release)(struct AdbcError*);
              void* private_data;
              void* private_driver;
            };

            struct AdbcDatabase { void* private_data; void* private_driver; };
            struct AdbcConnection { void* private_data; void* private_driver; };
            struct AdbcStatement { void* private_data; void* private_driver; };

            struct AdbcDriver100 {
              void* private_data;
              void* private_manager;
              AdbcStatusCode (*release)(void*, struct AdbcError*);
              AdbcStatusCode (*DatabaseInit)(struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*DatabaseNew)(struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*DatabaseSetOption)(struct AdbcDatabase*, const char*, const char*, struct AdbcError*);
              AdbcStatusCode (*DatabaseRelease)(struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*ConnectionCommit)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetInfo)(struct AdbcConnection*, const uint32_t*, size_t, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetObjects)(struct AdbcConnection*, int, const char*, const char*, const char*, const char**, const char*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetTableSchema)(struct AdbcConnection*, const char*, const char*, const char*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*ConnectionGetTableTypes)(struct AdbcConnection*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionInit)(struct AdbcConnection*, struct AdbcDatabase*, struct AdbcError*);
              AdbcStatusCode (*ConnectionNew)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionSetOption)(struct AdbcConnection*, const char*, const char*, struct AdbcError*);
              AdbcStatusCode (*ConnectionReadPartition)(struct AdbcConnection*, const uint8_t*, size_t, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*ConnectionRelease)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*ConnectionRollback)(struct AdbcConnection*, struct AdbcError*);
              AdbcStatusCode (*StatementBind)(struct AdbcStatement*, struct ArrowArray*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*StatementBindStream)(struct AdbcStatement*, struct ArrowArrayStream*, struct AdbcError*);
              AdbcStatusCode (*StatementExecuteQuery)(struct AdbcStatement*, struct ArrowArrayStream*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*StatementExecutePartitions)(struct AdbcStatement*, struct ArrowSchema*, void*, int64_t*, struct AdbcError*);
              AdbcStatusCode (*StatementGetParameterSchema)(struct AdbcStatement*, struct ArrowSchema*, struct AdbcError*);
              AdbcStatusCode (*StatementNew)(struct AdbcConnection*, struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementPrepare)(struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementRelease)(struct AdbcStatement*, struct AdbcError*);
              AdbcStatusCode (*StatementSetOption)(struct AdbcStatement*, const char*, const char*, struct AdbcError*);
              AdbcStatusCode (*StatementSetSqlQuery)(struct AdbcStatement*, const char*, struct AdbcError*);
              AdbcStatusCode (*StatementSetSubstraitPlan)(struct AdbcStatement*, const uint8_t*, size_t, struct AdbcError*);
            };

            static void release_schema(struct ArrowSchema* s) {
              if (!s || !s->release) return;
              if (s->children) {
                for (int64_t i = 0; i < s->n_children; i++) {
                  if (s->children[i] && s->children[i]->release) s->children[i]->release(s->children[i]);
                  free(s->children[i]);
                }
                free(s->children);
              }
              s->release = NULL;
            }

            static void release_array(struct ArrowArray* a) {
              if (!a || !a->release) return;
              if (a->children) {
                for (int64_t i = 0; i < a->n_children; i++) {
                  if (a->children[i] && a->children[i]->release) a->children[i]->release(a->children[i]);
                  free(a->children[i]);
                }
                free(a->children);
              }
              if (a->private_data) free(a->private_data);
              if (a->buffers) free(a->buffers);
              a->release = NULL;
            }

            static int mock_get_schema(struct ArrowArrayStream* st, struct ArrowSchema* out) {
              (void)st;
              memset(out, 0, sizeof(*out));
              out->format = "+s";
              out->name = "";
              out->n_children = 1;
              out->children = (struct ArrowSchema**)calloc(1, sizeof(struct ArrowSchema*));
              struct ArrowSchema* c0 = (struct ArrowSchema*)calloc(1, sizeof(struct ArrowSchema));
              c0->format = "l";
              c0->name = "answer";
              c0->flags = 0;
              c0->release = release_schema;
              out->children[0] = c0;
              out->release = release_schema;
              return 0;
            }

            static int mock_get_next(struct ArrowArrayStream* st, struct ArrowArray* out) {
              int* emitted = (int*)st->private_data;
              memset(out, 0, sizeof(*out));
              if (*emitted) return 0;
              *emitted = 1;

              out->length = 3;
              out->null_count = 0;
              out->n_buffers = 1;
              out->buffers = (const void**)calloc(1, sizeof(void*));
              out->n_children = 1;
              out->children = (struct ArrowArray**)calloc(1, sizeof(struct ArrowArray*));

              struct ArrowArray* c0 = (struct ArrowArray*)calloc(1, sizeof(struct ArrowArray));
              int64_t* data = (int64_t*)malloc(3 * sizeof(int64_t));
              data[0] = 42; data[1] = 100; data[2] = 7;
              c0->length = 3;
              c0->null_count = 0;
              c0->n_buffers = 2;
              c0->buffers = (const void**)calloc(2, sizeof(void*));
              c0->buffers[0] = NULL;
              c0->buffers[1] = data;
              c0->private_data = data;
              c0->release = release_array;

              out->children[0] = c0;
              out->release = release_array;
              return 0;
            }

            static const char* mock_last_error(struct ArrowArrayStream* st) { (void)st; return NULL; }
            static void mock_release_stream(struct ArrowArrayStream* st) {
              if (!st || !st->release) return;
              free(st->private_data);
              st->private_data = NULL;
              st->release = NULL;
            }

            static AdbcStatusCode ok_db(struct AdbcDatabase* d, struct AdbcError* e) { (void)d; (void)e; return 0; }
            static AdbcStatusCode ok_conn(struct AdbcConnection* c, struct AdbcError* e) { (void)c; (void)e; return 0; }
            static AdbcStatusCode ok_conn_init(struct AdbcConnection* c, struct AdbcDatabase* d, struct AdbcError* e) { (void)c; (void)d; (void)e; return 0; }
            static AdbcStatusCode ok_stmt_new(struct AdbcConnection* c, struct AdbcStatement* s, struct AdbcError* e) { (void)c; (void)s; (void)e; return 0; }
            static AdbcStatusCode ok_stmt_sql(struct AdbcStatement* s, const char* q, struct AdbcError* e) { (void)s; (void)q; (void)e; return 0; }
            static AdbcStatusCode ok_stmt_rel(struct AdbcStatement* s, struct AdbcError* e) { (void)s; (void)e; return 0; }
            static AdbcStatusCode ok_drv_rel(void* d, struct AdbcError* e) { (void)d; (void)e; return 0; }

            static AdbcStatusCode mock_exec(struct AdbcStatement* s, struct ArrowArrayStream* out, int64_t* rows, struct AdbcError* e) {
              (void)s; (void)e;
              if (rows) *rows = -1;
              if (out) {
                int* state = (int*)calloc(1, sizeof(int));
                out->get_schema = mock_get_schema;
                out->get_next = mock_get_next;
                out->get_last_error = mock_last_error;
                out->release = mock_release_stream;
                out->private_data = state;
              }
              return 0;
            }

            AdbcStatusCode AdbcDriverInit(int version, void* raw_driver, struct AdbcError* error) {
              (void)error;
              if (version != 1000000) return 2; // NOT_IMPLEMENTED -> exercises 1.1.0 -> 1.0.0 fallback!
              struct AdbcDriver100* d = (struct AdbcDriver100*)raw_driver;
              memset(d, 0, sizeof(*d));
              d->release = ok_drv_rel;
              d->DatabaseNew = ok_db;
              d->DatabaseInit = ok_db;
              d->DatabaseRelease = ok_db;
              d->ConnectionNew = ok_conn;
              d->ConnectionInit = ok_conn_init;
              d->ConnectionRelease = ok_conn;
              d->StatementNew = ok_stmt_new;
              d->StatementSetSqlQuery = ok_stmt_sql;
              d->StatementExecuteQuery = mock_exec;
              d->StatementRelease = ok_stmt_rel;
              return 0;
            }
          C

          d_status = Process.run(cc_path, ["-shared", "-fPIC", "-O2", "-o", driver_lib, driver_c])
          d_status.success?.should be_true

          c_client = Querious::Adbc::CDriverClient.load(driver_lib, pool: pool)
          begin
            # Verify automatic 1.1.0 -> 1.0.0 version negotiation fallback
            c_client.version.should eq(Querious::Adbc::ADBC_VERSION_1_0_0)
            c_client.open do |db|
              db.connect do |conn|
                schema, batches = conn.query("SELECT answer")
                begin
                  schema.column_names.should eq(["answer"])
                  batches.size.should eq(1)
                  col = batches[0]["answer"].as(Querious::Columnar::Int64Array)
                  [col[0], col[1], col[2]].should eq([42_i64, 100_i64, 7_i64])
                ensure
                  batches.each(&.release)
                end
              end
            end
          ensure
            c_client.close
          end
        ensure
          FileUtils.rm_rf(tmp_dir)
        end
      end
    end
  end

  describe "Inbound Federation (AdbcTableProvider & AdbcCatalog)" do
    it "pushes projections and WHERE predicates down and federates JOINs across local and ADBC tables" do
      with_checked_pool do |pool|
        # Remote session exposed through ADBC
        remote_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        remote_orders = remote_session.register_batches("orders", make_orders_schema, [make_orders_batch(pool)])

        # Local session with local users table + federated ADBC table & catalog
        local_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        local_users = local_session.register_batches("users", make_users_schema, [make_users_batch(pool)])

        adbc_db = Querious::Adbc::LocalDriver.new(session: remote_session).open
        adbc_conn = adbc_db.connect

        begin
          # 1. Direct AdbcTableProvider with projection & filter pushdown
          orders_provider = Querious::Adbc::AdbcTableProvider.new(adbc_conn, "orders")
          local_session.register_table("adbc_orders", orders_provider)

          batches = local_session.collect(
            local_session.sql("SELECT order_id, amount FROM adbc_orders WHERE region = 'us-east' AND amount > 50 ORDER BY order_id")
          )
          begin
            batches.sum(&.row_count).should eq(1)
            batches[0]["order_id"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
            batches[0]["amount"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(80.0, 1e-6)
          ensure
            batches.each(&.release)
          end

          pushed = orders_provider.last_pushed_sql.not_nil!
          pushed.should contain("\"order_id\"")
          pushed.should contain("\"amount\"")
          pushed.should_not contain("\"user_id\"") # projection pushdown verified!
          pushed.should contain("WHERE")
          pushed.should contain("'us-east'")
          pushed.should contain("50")

          # COUNT(*) empty projection pushdown
          cnt_batches = local_session.collect(
            local_session.sql("SELECT COUNT(*) AS cnt FROM adbc_orders WHERE amount >= 45.0")
          )
          begin
            cnt_batches[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
          ensure
            cnt_batches.each(&.release)
          end

          # 2. Cross-source JOIN between local MemoryTable and AdbcTableProvider
          join_batches = local_session.collect(local_session.sql(<<-SQL))
            SELECT u.name, SUM(o.amount) AS total
            FROM users u
            JOIN adbc_orders o ON u.id = o.user_id
            GROUP BY u.name
            ORDER BY total DESC
          SQL
          begin
            join_batches.sum(&.row_count).should eq(3)
            names = [] of String
            totals = [] of Float64
            join_batches.each do |b|
              nc = b["name"].as(Querious::Columnar::Utf8ViewArray)
              tc = b["total"].as(Querious::Columnar::Float64Array)
              b.row_count.times do |i|
                names << nc[i].not_nil!
                totals << tc[i].not_nil!
              end
            end
            names.should eq(["Bob", "Alice", "Carol"])
            totals[0].should be_close(120.5, 1e-6)
            totals[1].should be_close(105.0, 1e-6)
            totals[2].should be_close(45.0, 1e-6)
          ensure
            join_batches.each(&.release)
          end

          # 3. AdbcCatalog auto-discovery via Connection#get_objects + cross-catalog JOIN
          adbc_cat = Querious::Adbc::AdbcCatalog.new(adbc_conn)
          adbc_cat.schema_names.should contain("public")
          adbc_cat.schema?("public").not_nil!.table_names.should eq(["orders"])

          local_session.register_catalog("warehouse", adbc_cat)
          cat_join = local_session.collect(local_session.sql(<<-SQL))
            SELECT u.name, o.order_id, o.amount
            FROM users u
            JOIN warehouse.public.orders o ON u.id = o.user_id
            WHERE o.region IN ('eu-west', 'ap-south')
            ORDER BY o.order_id
          SQL
          begin
            cat_join.sum(&.row_count).should eq(2)
            cat_join[0]["name"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("Bob")
            cat_join[0]["name"].as(Querious::Columnar::Utf8ViewArray)[1].should eq("Carol")
          ensure
            cat_join.each(&.release)
          end
        ensure
          adbc_conn.close
          adbc_db.close
          local_users.release
          remote_orders.release
        end
      end
    end

    it "federates queries against a remote FlightSqlDriver-backed AdbcCatalog" do
      with_checked_pool do |pool|
        remote_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        remote_orders = remote_session.register_batches("orders", make_orders_schema, [make_orders_batch(pool)])
        service = Querious::Flight::FlightSqlService.new(remote_session)
        server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: pool)
        server.start

        local_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        local_users = local_session.register_batches("users", make_users_schema, [make_users_batch(pool)])

        f_db = Querious::Adbc::FlightSqlDriver.new(pool: pool).open({"uri" => "grpc://127.0.0.1:#{server.port}"})
        f_conn = f_db.connect

        begin
          local_session.register_catalog("flight_adbc", Querious::Adbc::AdbcCatalog.new(f_conn))
          batches = local_session.collect(local_session.sql(<<-SQL))
            SELECT u.name, COUNT(*) AS order_cnt, SUM(o.amount) AS spend
            FROM users u
            JOIN flight_adbc.public.orders o ON u.id = o.user_id
            WHERE o.amount > 30.0
            GROUP BY u.name
            ORDER BY spend DESC
          SQL
          begin
            batches.sum(&.row_count).should eq(3)
            batches[0]["name"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("Bob")
            batches[0]["spend"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(120.5, 1e-6)
          ensure
            batches.each(&.release)
          end
        ensure
          f_conn.close
          f_db.close
          server.stop
          service.release_ingested
          local_users.release
          remote_orders.release
        end
      end
    end

    it "federates queries and INSERTs over CDriverClient (C ABI) and tests AdbcSqlPushdown escaping" do
      with_checked_pool do |pool|
        # Pushdown SQL escaping & safety checks
        esc_expr = Querious.col("name").eq("O'Brien")
        Querious::Adbc::AdbcSqlPushdown.can_push?(esc_expr).should be_true
        Querious::Adbc::AdbcSqlPushdown.translate_expr(esc_expr).should eq("(\"name\" = 'O''Brien')")

        nan_expr = Querious.col("amount").gt(Float64::NAN)
        Querious::Adbc::AdbcSqlPushdown.can_push?(nan_expr).should be_false

        null_expr = Querious.col("region").is_not_null
        Querious::Adbc::AdbcSqlPushdown.translate_expr(null_expr).should eq("(\"region\" IS NOT NULL)")

        # End-to-end C ABI bulk ingest + federated CConnection TableProvider + INSERT
        c_client = Querious::Adbc::CDriverClient.querious_local(pool: pool)
        c_db = c_client.open
        c_conn = c_db.connect
        local_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

        begin
          # Ingest via C ABI StatementBind + execute_update
          b1 = make_orders_batch(pool, start_id: 1_i64)
          begin
            c_conn.new_statement do |stmt|
              stmt.ingest("c_orders", b1, mode: Querious::Adbc::IngestMode::Create).should eq(4_i64)
            end
          ensure
            b1.release
          end

          # Ingest via C ABI StatementBindStream + append
          b2 = make_orders_batch(pool, start_id: 200_i64)
          stream = Querious::Adbc::ArrayRecordBatchStream.new(b2.schema, [b2])
          c_conn.new_statement do |stmt|
            stmt.ingest("c_orders", stream, mode: Querious::Adbc::IngestMode::Append).should eq(4_i64)
          end

          # Mount C ABI connection as federated AdbcTableProvider
          provider = Querious::Adbc::AdbcTableProvider.new(c_conn, "c_orders")
          local_session.register_table("c_fed_orders", provider)

          # INSERT INTO via AdbcTableProvider#insert_batches
          b3 = make_orders_batch(pool, start_id: 300_i64)
          begin
            provider.insert_batches([b3], pool).should eq(4_i64)
          ensure
            b3.release
          end

          # Query federated C ABI table with WHERE + LIMIT pushdown
          res = local_session.collect(
            local_session.sql("SELECT order_id, region FROM c_fed_orders WHERE region LIKE 'us-%' ORDER BY order_id LIMIT 3")
          )
          begin
            res.sum(&.row_count).should eq(3)
            res[0]["order_id"].as(Querious::Columnar::Int64Array)[0].should eq(1_i64)
            res[0]["order_id"].as(Querious::Columnar::Int64Array)[1].should eq(3_i64)
            res[0]["order_id"].as(Querious::Columnar::Int64Array)[2].should eq(200_i64)
          ensure
            res.each(&.release)
          end

          # Early close on ArrowCStreamReader releases underlying export pins cleanly
          early_stmt = c_conn.new_statement
          begin
            early_stmt.sql_query = "SELECT * FROM c_orders"
            er = early_stmt.execute_query
            er.close
          ensure
            early_stmt.close
          end
        ensure
          c_conn.close
          c_db.close
          c_client.close
        end

        Querious::Adbc::AdbcDriverBridge.live_handles.should eq(0)
        Querious::Columnar::CDataInterface.live_export_pins.should eq(0)
      end
    end

    it "supports FlightSqlDriver bulk ingest via DoPut and bearer token auth options" do
      with_checked_pool do |pool|
        remote_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
        service = Querious::Flight::FlightSqlService.new(remote_session)
        server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: pool)
        server.start

        driver = Querious::Adbc::FlightSqlDriver.new(pool: pool)
        db = driver.open({
          "uri"                                         => "grpc://127.0.0.1:#{server.port}",
          "token"                                       => "secret-dev-token",
          "adbc.flight.sql.rpc.call_header.x-tenant-id" => "acme",
        })
        conn = db.connect

        begin
          b = make_orders_batch(pool, start_id: 50_i64)
          begin
            conn.new_statement do |stmt|
              stmt.ingest("uploaded_orders", b, mode: Querious::Adbc::IngestMode::Create).should eq(4_i64)
            end
          ensure
            b.release
          end

          _s, batches = conn.query("SELECT MIN(order_id) AS lo, MAX(order_id) AS hi FROM uploaded_orders")
          begin
            batches[0]["lo"].as(Querious::Columnar::Int64Array)[0].should eq(50_i64)
            batches[0]["hi"].as(Querious::Columnar::Int64Array)[0].should eq(53_i64)
          ensure
            batches.each(&.release)
          end
        ensure
          conn.close
          db.close
          server.stop
          service.release_ingested
        end
      end
    end
  end
end
