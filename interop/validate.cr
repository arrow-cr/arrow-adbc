require "file_utils"
require "process"
require "../src/querious-adbc"

def assert_true(cond : Bool, msg : String) : Nil
  raise "ASSERTION FAILED: #{msg}" unless cond
end

def assert_eq(actual, expected, msg : String) : Nil
  unless actual == expected
    raise "ASSERTION FAILED: #{msg} (expected #{expected.inspect}, got #{actual.inspect})"
  end
end

def run_cmd(exe : String, args : Array(String)) : {Int32, String, String}
  out_io = IO::Memory.new
  err_io = IO::Memory.new
  status = Process.run(exe, args, output: out_io, error: err_io)
  {status.exit_code, out_io.to_s, err_io.to_s}
end

puts "=== querious-adbc External C ABI + Live Flight SQL Validation ==="

cc_path = Process.find_executable("cc") || raise "cc compiler not found"
ext = {% if flag?(:darwin) %} "dylib" {% else %} "so" {% end %}
work_dir = File.tempname("querious_adbc_interop")
Dir.mkdir_p(work_dir)

begin
  pool = Querious::Columnar::MemoryPool.new
  orders_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
  ])
  make_orders = ->(p : Querious::Columnar::MemoryPool) do
    Querious::Columnar::RecordBatch.new(orders_schema, [
      Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: p),
      Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 10_i64, 30_i64], pool: p),
      Querious::Columnar::Utf8ViewArray.from_values(["us-east", "eu-west", "us-east", "ap-south"], pool: p),
      Querious::Columnar::Float64Array.from_values([25.0, 120.5, 80.0, 45.0], pool: p),
    ] of Querious::Columnar::ColumnArray)
  end

  # --- Part A: cc-compiled C ADBC 1.1.0 consumer calling Crystal's AdbcDriverBridge ---
  consumer_c = File.join(work_dir, "c_consumer.c")
  consumer_lib = File.join(work_dir, "libc_consumer.#{ext}")
  File.write(consumer_c, <<-'C')
    #include <stdint.h>
    #include <stddef.h>
    #include <string.h>
    #include <math.h>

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
    struct AdbcDatabase { void* private_data; struct AdbcDriver* private_driver; };
    struct AdbcConnection { void* private_data; struct AdbcDriver* private_driver; };
    struct AdbcStatement { void* private_data; struct AdbcDriver* private_driver; };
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

    int64_t validate_c_consumer(AdbcDriverInitFunc init_fn, const char* uri, const char* sql, double* out_amount_sum) {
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
      if (strcmp(schema.format, "+s") != 0 || schema.n_children != 2 ||
          strcmp(schema.children[0]->format, "l") != 0 ||
          strcmp(schema.children[1]->format, "g") != 0) {
        if (schema.release) schema.release(&schema);
        if (stream.release) stream.release(&stream);
        return -11;
      }
      if (schema.release) schema.release(&schema);

      int64_t id_sum = 0;
      double amt_sum = 0.0;
      for (;;) {
        struct ArrowArray batch;
        memset(&batch, 0, sizeof(batch));
        if (stream.get_next(&stream, &batch) != 0) return -12;
        if (!batch.release) break;
        const int64_t* ids = (const int64_t*)batch.children[0]->buffers[1];
        const double* amts = (const double*)batch.children[1]->buffers[1];
        for (int64_t i = 0; i < batch.length; i++) {
          id_sum += ids[batch.children[0]->offset + i];
          amt_sum += amts[batch.children[1]->offset + i];
        }
        batch.release(&batch);
      }

      if (out_amount_sum) *out_amount_sum = amt_sum;
      if (stream.release) stream.release(&stream);
      drv.StatementRelease(&stmt, &err);
      drv.ConnectionRelease(&conn, &err);
      drv.DatabaseRelease(&db, &err);
      if (drv.release) drv.release(&drv, &err);
      return id_sum;
    }
  C

  cc_code, _cc_out, cc_err = run_cmd(cc_path, ["-shared", "-fPIC", "-O2", "-o", consumer_lib, consumer_c])
  assert_true(cc_code == 0, "Failed compiling C ADBC consumer: #{cc_err}")

  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
  orders_tbl = session.register_batches("orders", orders_schema, [make_orders.call(pool)])
  uri = "querious://c-val-#{session.object_id}"
  Querious::Adbc::LocalDriver.register_session(uri, session)

  begin
    dl = Querious::Adbc::LibAdbcDL.dlopen(consumer_lib, Querious::Adbc::LibAdbcDL::RTLD_NOW)
    assert_true(!dl.null?, "dlopen C ADBC consumer failed")
    begin
      sym = Querious::Adbc::LibAdbcDL.dlsym(dl, "validate_c_consumer")
      assert_true(!sym.null?, "dlsym validate_c_consumer failed")
      fn = Proc(Void*, LibC::Char*, LibC::Char*, Float64*, Int64).new(sym, Pointer(Void).null)
      init_cb = ->(v : Int32, raw : Void*, e : Querious::Adbc::AdbcCABI::CAdbcError*) {
        Querious::Adbc::AdbcDriverBridge.init_local_driver(v, raw, e).value
      }
      amt_sum = 0.0
      id_sum = fn.call(
        init_cb.pointer,
        uri.to_unsafe,
        "SELECT order_id, amount FROM orders ORDER BY order_id".to_unsafe,
        pointerof(amt_sum),
      )
      assert_eq(id_sum, 10_i64, "C consumer Int64 sum across ArrowArrayStream")
      assert_true((amt_sum - 270.5).abs < 1e-6, "C consumer Float64 sum expected 270.5, got #{amt_sum}")
    ensure
      Querious::Adbc::LibAdbcDL.dlclose(dl)
    end
    assert_eq(Querious::Adbc::AdbcDriverBridge.live_handles, 0, "zero leaked ADBC C handles")
    assert_eq(Querious::Columnar::CDataInterface.live_export_pins, 0, "zero leaked Arrow C export pins")
    puts "  [PASS] Part A: cc-compiled C ADBC 1.1.0 consumer -> Crystal AdbcDriverBridge + ArrowArrayStream (id_sum=10, amt_sum=270.5, 0 leaks)"

    # --- Part B: External compiled C ADBC driver loaded via CDriverClient.load (dlopen) ---
    driver_c = File.join(work_dir, "ext_c_driver.c")
    driver_lib = File.join(work_dir, "libext_adbc.#{ext}")
    File.write(driver_c, <<-'C')
      #include <stdint.h>
      #include <stddef.h>
      #include <stdlib.h>
      #include <string.h>

      struct ArrowSchema {
        const char* format; const char* name; const char* metadata;
        int64_t flags; int64_t n_children;
        struct ArrowSchema** children; struct ArrowSchema* dictionary;
        void (*release)(struct ArrowSchema*); void* private_data;
      };
      struct ArrowArray {
        int64_t length; int64_t null_count; int64_t offset;
        int64_t n_buffers; int64_t n_children;
        const void** buffers; struct ArrowArray** children; struct ArrowArray* dictionary;
        void (*release)(struct ArrowArray*); void* private_data;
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
        char* message; int32_t vendor_code; char sqlstate[5];
        void (*release)(struct AdbcError*); void* private_data; void* private_driver;
      };
      struct AdbcDatabase { void* private_data; void* private_driver; };
      struct AdbcConnection { void* private_data; void* private_driver; };
      struct AdbcStatement { void* private_data; void* private_driver; };
      struct AdbcDriver100 {
        void* private_data; void* private_manager;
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

      static void rel_schema(struct ArrowSchema* s) {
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
      static void rel_array(struct ArrowArray* a) {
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
      static int ext_get_schema(struct ArrowArrayStream* st, struct ArrowSchema* out) {
        (void)st;
        memset(out, 0, sizeof(*out));
        out->format = "+s"; out->name = ""; out->n_children = 1;
        out->children = (struct ArrowSchema**)calloc(1, sizeof(struct ArrowSchema*));
        struct ArrowSchema* c0 = (struct ArrowSchema*)calloc(1, sizeof(struct ArrowSchema));
        c0->format = "l"; c0->name = "val"; c0->release = rel_schema;
        out->children[0] = c0; out->release = rel_schema;
        return 0;
      }
      static int ext_get_next(struct ArrowArrayStream* st, struct ArrowArray* out) {
        int* done = (int*)st->private_data;
        memset(out, 0, sizeof(*out));
        if (*done) return 0;
        *done = 1;
        out->length = 3; out->n_buffers = 1; out->buffers = (const void**)calloc(1, sizeof(void*));
        out->n_children = 1; out->children = (struct ArrowArray**)calloc(1, sizeof(struct ArrowArray*));
        struct ArrowArray* c0 = (struct ArrowArray*)calloc(1, sizeof(struct ArrowArray));
        int64_t* vals = (int64_t*)malloc(3 * sizeof(int64_t));
        vals[0] = 11; vals[1] = 22; vals[2] = 33;
        c0->length = 3; c0->n_buffers = 2; c0->buffers = (const void**)calloc(2, sizeof(void*));
        c0->buffers[0] = NULL; c0->buffers[1] = vals; c0->private_data = vals; c0->release = rel_array;
        out->children[0] = c0; out->release = rel_array;
        return 0;
      }
      static const char* ext_last_err(struct ArrowArrayStream* st) { (void)st; return NULL; }
      static void ext_rel_stream(struct ArrowArrayStream* st) {
        if (!st || !st->release) return;
        free(st->private_data); st->private_data = NULL; st->release = NULL;
      }
      static AdbcStatusCode ok_db(struct AdbcDatabase* d, struct AdbcError* e) { (void)d; (void)e; return 0; }
      static AdbcStatusCode ok_conn(struct AdbcConnection* c, struct AdbcError* e) { (void)c; (void)e; return 0; }
      static AdbcStatusCode ok_conn_init(struct AdbcConnection* c, struct AdbcDatabase* d, struct AdbcError* e) { (void)c; (void)d; (void)e; return 0; }
      static AdbcStatusCode ok_stmt_new(struct AdbcConnection* c, struct AdbcStatement* s, struct AdbcError* e) { (void)c; (void)s; (void)e; return 0; }
      static AdbcStatusCode ok_stmt_sql(struct AdbcStatement* s, const char* q, struct AdbcError* e) { (void)s; (void)q; (void)e; return 0; }
      static AdbcStatusCode ok_stmt_rel(struct AdbcStatement* s, struct AdbcError* e) { (void)s; (void)e; return 0; }
      static AdbcStatusCode ok_drv_rel(void* d, struct AdbcError* e) { (void)d; (void)e; return 0; }
      static AdbcStatusCode ext_exec(struct AdbcStatement* s, struct ArrowArrayStream* out, int64_t* rows, struct AdbcError* e) {
        (void)s; (void)e;
        if (rows) *rows = -1;
        if (out) {
          out->get_schema = ext_get_schema; out->get_next = ext_get_next;
          out->get_last_error = ext_last_err; out->release = ext_rel_stream;
          out->private_data = calloc(1, sizeof(int));
        }
        return 0;
      }
      AdbcStatusCode AdbcDriverInit(int version, void* raw_driver, struct AdbcError* error) {
        (void)error;
        if (version != 1000000) return 2; // Exercises 1.1.0 -> 1.0.0 fallback
        struct AdbcDriver100* d = (struct AdbcDriver100*)raw_driver;
        memset(d, 0, sizeof(*d));
        d->release = ok_drv_rel; d->DatabaseNew = ok_db; d->DatabaseInit = ok_db; d->DatabaseRelease = ok_db;
        d->ConnectionNew = ok_conn; d->ConnectionInit = ok_conn_init; d->ConnectionRelease = ok_conn;
        d->StatementNew = ok_stmt_new; d->StatementSetSqlQuery = ok_stmt_sql;
        d->StatementExecuteQuery = ext_exec; d->StatementRelease = ok_stmt_rel;
        return 0;
      }
    C

    dc_code, _dc_out, dc_err = run_cmd(cc_path, ["-shared", "-fPIC", "-O2", "-o", driver_lib, driver_c])
    assert_true(dc_code == 0, "Failed compiling external C ADBC driver: #{dc_err}")

    c_client = Querious::Adbc::CDriverClient.load(driver_lib, pool: pool)
    begin
      assert_eq(c_client.version, Querious::Adbc::ADBC_VERSION_1_0_0, "ADBC 1.1.0 -> 1.0.0 fallback")
      c_client.open do |cdb|
        cdb.connect do |cconn|
          cschema, cbatches = cconn.query("SELECT val")
          begin
            assert_eq(cschema.column_names, ["val"], "C driver schema")
            col = cbatches[0]["val"].as(Querious::Columnar::Int64Array)
            assert_eq([col[0], col[1], col[2]], [11_i64, 22_i64, 33_i64], "C driver returned rows")
          ensure
            cbatches.each(&.release)
          end
        end
      end
    ensure
      c_client.close
    end
    puts "  [PASS] Part B: Crystal CDriverClient.load(dlopen) -> compiled C ADBC driver (rows=[11, 22, 33])"

    # --- Part C: FlightSqlDriver against live FlightSqlService + AdbcTableProvider federation ---
    service = Querious::Flight::FlightSqlService.new(session)
    server = Querious::Flight::FlightServer.new(service, host: "127.0.0.1", port: 0, pool: pool)
    server.start

    fdriver = Querious::Adbc::FlightSqlDriver.new(pool: pool)
    fdb = fdriver.open({"uri" => "grpc://127.0.0.1:#{server.port}"})
    fconn = fdb.connect

    local_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
    users_schema = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
    ])
    users_batch = Querious::Columnar::RecordBatch.new(users_schema, [
      Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
      Querious::Columnar::Utf8ViewArray.from_values(["Alice", "Bob", "Carol"], pool: pool),
    ] of Querious::Columnar::ColumnArray)
    users_tbl = local_session.register_batches("users", users_schema, [users_batch])

    begin
      # Direct FlightSqlDriver SQL query + metadata
      fs_schema, fs_batches = fconn.query("SELECT region, SUM(amount) AS total FROM orders GROUP BY region ORDER BY region")
      begin
        assert_eq(fs_schema.column_names, ["region", "total"], "FlightSqlDriver query schema")
        assert_eq(fs_batches.sum(&.row_count), 3, "FlightSqlDriver group count")
      ensure
        fs_batches.each(&.release)
      end
      info = Querious::Adbc::MetadataCodec.parse_info_stream(fconn.get_info)
      assert_eq(info[Querious::Adbc::InfoCode::VENDOR_NAME], "Querious", "FlightSqlDriver get_info VENDOR_NAME")

      # AdbcTableProvider federation over live FlightSqlConnection!
      fed_provider = Querious::Adbc::AdbcTableProvider.new(fconn, "orders")
      local_session.register_table("remote_orders", fed_provider)
      jbatches = local_session.collect(local_session.sql(<<-SQL))
        SELECT u.name, SUM(o.amount) AS total
        FROM users u
        JOIN remote_orders o ON u.id = o.user_id
        WHERE o.amount >= 45.0
        GROUP BY u.name
        ORDER BY total DESC
      SQL
      begin
        names = [] of String
        totals = [] of Float64
        jbatches.each do |b|
          nc = b["name"].as(Querious::Columnar::Utf8ViewArray)
          tc = b["total"].as(Querious::Columnar::Float64Array)
          b.row_count.times do |i|
            names << nc[i].not_nil!
            totals << tc[i].not_nil!
          end
        end
        assert_eq(names, ["Bob", "Alice", "Carol"], "Federated FlightSQL ADBC JOIN names")
        assert_true(
          (totals[0] - 120.5).abs < 1e-6 && (totals[1] - 80.0).abs < 1e-6 && (totals[2] - 45.0).abs < 1e-6,
          "Federated JOIN totals=#{totals}",
        )
      ensure
        jbatches.each(&.release)
      end
      pushed_sql = fed_provider.last_pushed_sql.not_nil!
      assert_true(pushed_sql.includes?("WHERE") && pushed_sql.includes?("45"), "AdbcTableProvider pushed WHERE filter: #{pushed_sql}")
      assert_true(pushed_sql.includes?("user_id") && pushed_sql.includes?("amount"), "AdbcTableProvider pushed projection: #{pushed_sql}")
      puts "  [PASS] Part C: FlightSqlDriver + live FlightSqlService + AdbcTableProvider federated JOIN (pushed: #{pushed_sql})"
    ensure
      fconn.close
      fdb.close
      server.stop
      service.release_ingested
      users_tbl.release
    end
  ensure
    Querious::Adbc::LocalDriver.unregister_session(uri)
    orders_tbl.release
  end

  assert_eq(Querious::Adbc::AdbcDriverBridge.live_handles, 0, "final 0 ADBC C handles")
  assert_eq(Querious::Columnar::CDataInterface.live_export_pins, 0, "final 0 Arrow C export pins")
  assert_eq(pool.used_bytes, 0_i64, "final 0 MemoryPool used_bytes")
  assert_eq(pool.live_allocations, 0_i64, "final 0 MemoryPool live_allocations")
  puts "  [PASS] Zero leaks (used_bytes=0, live_allocations=0, adbc_handles=0, export_pins=0)"
ensure
  FileUtils.rm_rf(work_dir)
end

puts "PASS: querious-adbc external validation succeeded!"
