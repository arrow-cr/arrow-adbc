# querious-adbc

Pure-Crystal + C ABI **Apache Arrow ADBC 1.1.0** driver, dynamic C driver loader, and federated `TableProvider` / `CatalogProvider` for Querious.

## Features

- **ADBC 1.1.0 Status Codes & Errors (`Querious::Adbc::AdbcStatusCode`, `AdbcError`):** Full 15-code status enum (`OK=0` through `UNAUTHORIZED=14`) plus vendor error code and 5-byte SQLSTATE propagation.
- **Idiomatic Crystal ADBC Interfaces:** `Driver`, `Database`, `Connection`, `Statement`, and `ExecuteResult` supporting `get_info`, `get_objects` (full nested Arrow `List<Struct<...>>` hierarchy), `get_table_types`, `get_table_schema`, `prepare`, `bind`, `bind_stream`, `execute_query`, `execute_update`, bulk `ingest` (`create`, `append`, `replace`, `create_append`), and transaction stubs (`autocommit`, `commit`, `rollback`).
- **Outbound Drivers:**
  - `LocalDriver`: Wraps an embedded `Querious::Session` with zero-copy `ArrowArrayStream` export and direct `MemoryTable` bulk ingestion.
  - `FlightSqlDriver`: Connects to remote Apache Arrow Flight SQL servers over HTTP/2 gRPC (`Querious::Flight::FlightSqlClient`).
- **Real ADBC 1.1.0 C ABI Exports & Dynamic C Driver Loader:**
  - Exact `adbc.h` v1.0.0 / v1.1.0 C struct layouts (`CAdbcError`, `CAdbcDatabase`, `CAdbcConnection`, `CAdbcStatement`, `CAdbcDriver`).
  - Exported `fun querious_adbc_driver_init(version, raw_driver, err)` entry point exposing Querious over the C ABI with zero-copy Arrow C Stream Interface (`ArrowArrayStream`) results.
  - `CDriverClient` for invoking any `CAdbcDriver` struct in-process or dynamically `dlopen`-ing external `.dylib`/`.so` ADBC drivers (with automatic 1.1.0 -> 1.0.0 version negotiation).
- **Inbound Federation (`AdbcTableProvider` & `AdbcCatalog`):**
  - Implements `Querious::TableProvider` with projection pushdown, safe `WHERE` predicate pushdown, `LIMIT` pushdown, and `INSERT` via bulk ingest.
  - `AdbcCatalog` implements `Querious::CatalogProvider` and auto-discovers schemas & tables via `Connection#get_objects` so `Session#sql` can `JOIN` local tables with any ADBC data source.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-adbc:
    github: querious-cr/adbc
    branch: main
```

## Quick Example

```crystal
require "querious-adbc"

# 1. Query an embedded Querious session via ADBC LocalDriver
driver = Querious::Adbc::LocalDriver.new
driver.open do |db|
  db.connect do |conn|
    schema, batches = conn.query("SELECT 42 AS answer")
    puts "#{schema.column_names}: #{batches.sum(&.row_count)} rows"
    batches.each(&.release)
  end
end

# 2. Federate any ADBC connection (Local, Flight SQL, or external C driver) into Querious SQL
# session.register_catalog("warehouse", Querious::Adbc::AdbcCatalog.new(adbc_conn))
# session.sql("SELECT u.name, o.amount FROM local_users u JOIN warehouse.public.orders o ON u.id = o.user_id")
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```
