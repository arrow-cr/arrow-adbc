# arrow-adbc

Pure-Crystal Apache Arrow ADBC 1.1.0 driver interfaces (`Arrow::ADBC::Driver`, `Database`, `Connection`, `Statement`), built-in Flight SQL ADBC driver (`Arrow::ADBC::FlightSqlDriver`), pluggable ADBC C ABI 1.0.0/1.1.0 bridge (`Arrow::ADBC::AdbcDriverBridge`), and dynamic C driver client (`Arrow::ADBC::CDriverClient`).

Part of the [arrow-cr](https://github.com/arrow-cr) workspace.

## Features

- **Idiomatic ADBC 1.1.0 Interfaces**: Abstract `Driver`, `Database`, `Connection`, and `Statement` classes with block-scoped resource cleanup, metadata discovery (`get_info`, `get_objects`, `get_statistics`, `get_table_types`, `get_table_schema`) with the schemas that `adbc.h` prescribes, prepared statements, parameter binding, transactions, and bulk ingestion (`Statement#ingest`).
- **Built-In Flight SQL Driver (`Arrow::ADBC::FlightSqlDriver`)**: Connects to any Apache Arrow Flight SQL endpoint (`grpc://`, `grpc+tls://`, `http://`, `https://`) with Bearer token / username and password (basic) / custom call headers, TLS and client certificates, streaming queries, updates, prepared statements, Substrait plans, transactions, partitioned results, cancellation and timeouts, catalog introspection including types and constraints, and streaming bulk ingest (`CommandStatementIngest`). Results are fetched from the locations their endpoints name.
- **Pluggable C ABI Bridge (`Arrow::ADBC::AdbcDriverBridge`)**: Exposes any Crystal `Arrow::ADBC::Driver` (defaulting to `"flight_sql"`) through the official `adbc.h` v1.0.0 and v1.1.0 C ABI (`CAdbcDriver`), with zero-copy Arrow C Data & C Stream Interface interchange (`StreamBridge`). Its functions can be called by any thread.
- **Shared Library (`scripts/build_driver.sh`)**: Compiles the Flight SQL driver, or a driver of your own, into a library for the ADBC driver managers of other languages.
- **Dynamic C Driver Client (`Arrow::ADBC::CDriverClient`)**: Loads external ADBC shared libraries (`.dylib`/`.so`) via `dlopen`/`dlsym` (`CDriverClient.load`) or attaches in-process via `AdbcDriverInitFunc` / `AdbcDriverBridge`, with automatic ADBC 1.1.0 → 1.0.0 fallback and lazy `ArrowCStreamReader` streaming.
- **Structured Metadata & Rich Errors**: `CatalogObject`, `SchemaObject`, `TableObject`, `ColumnObject`, `MetadataCodec`, `StatusCode`, and `Arrow::ADBC::Error` carrying official ADBC status codes, vendor codes, and 5-byte SQLSTATE values.

## Installation

### Native Prerequisites

`arrow-adbc` depends transitively on `compress-cr/zstd` (via `arrow-flight-sql` / `arrow-flight`), which links against `libzstd` via `pkg-config`:

- **macOS (Homebrew)**: `brew install zstd pkg-config`
- **Debian / Ubuntu**: `sudo apt-get install libzstd-dev pkg-config`

### Shard Dependency

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-adbc:
    github: arrow-cr/arrow-adbc
    version: ~> 1.0.0
```

Then run `shards install`.

## Quick Example

```crystal
require "arrow-adbc"

# 1. Query a Flight SQL server via the native Crystal ADBC driver
driver = Arrow::ADBC::FlightSqlDriver.new
driver.open({"uri" => "grpc://127.0.0.1:8815"}) do |db|
  db.connect do |conn|
    schema, batches = conn.query("SELECT 1 AS id, 'hello' AS msg")
    begin
      puts "Columns: #{schema.fields.map(&.name)}, rows: #{batches.sum(&.row_count)}"
    ensure
      batches.each(&.release)
    end

    # Inspect catalog hierarchy via ADBC get_objects
    objects = Arrow::ADBC::MetadataCodec.parse_objects_stream(
      conn.get_objects(depth: Arrow::ADBC::ObjectDepth::Tables)
    )
    puts "Catalogs: #{objects.map(&.name)}"
  end
end

# 2. Load any external C ADBC driver shared library (.so / .dylib)
# client = Arrow::ADBC::CDriverClient.load("/path/to/libadbc_driver_sqlite.dylib")
# begin
#   client.open({"uri" => ":memory:"}) do |db|
#     db.connect do |conn|
#       _schema, batches = conn.query("SELECT 42")
#       batches.each(&.release)
#     end
#   end
# ensure
#   client.close
# end
```

## Transactions and bulk ingest

```crystal
db.connect({"adbc.connection.autocommit" => "false"}) do |conn|
  conn.new_statement do |stmt|
    # Uploads the stream batch by batch
    stmt.ingest("measurements", stream, mode: Arrow::ADBC::IngestMode::CreateAppend, db_schema: "raw")
  end
  conn.commit # the next statement begins another transaction
end
```

The server has to support Flight SQL transactions; otherwise disabling autocommit raises `NOT_IMPLEMENTED`. Closing a connection rolls back.

## Options of the Flight SQL driver

The names are those of the drivers of the Apache Arrow project; constants are in `Arrow::ADBC::Options`. Unknown options starting with `adbc.` are refused with `NOT_IMPLEMENTED`.

| Database option | |
| --- | --- |
| `uri` | `grpc://host:port`, `grpc+tls://host:port` |
| `username`, `password` | Exchanged for a token, or sent as basic authentication if the server issues none |
| `token`, `adbc.flight.sql.authorization_header` | Bearer token, or the complete `Authorization` header |
| `adbc.flight.sql.rpc.call_header.<name>` | Header of all requests (also a connection option) |
| `adbc.flight.sql.client_option.tls_root_certs` | PEM certificates to trust |
| `adbc.flight.sql.client_option.tls_skip_verify` | `true` accepts any certificate |
| `adbc.flight.sql.client_option.tls_override_hostname` | Name expected in the certificate |
| `adbc.flight.sql.client_option.mtls_cert_chain`, `….mtls_private_key` | PEM client certificate and key |
| `adbc.flight.sql.client_option.authority` | `:authority` of requests |
| `adbc.flight.sql.client_option.with_max_msg_size` | Largest message accepted, in bytes |
| `adbc.flight.sql.rpc.timeout_seconds.connect`, `….query`, `….update`, `….fetch` | Time limits; the last three are connection options as well |

`Statement#cancel` may be called by another fiber or thread while a query executes or its result is read; it asks the server to cancel, too. `get_objects` includes constraints only if a `table_name` is given, as they take requests for every table. `get_statistics` counts rows: with a `SELECT COUNT(*)` per table, or, if `approximate`, by asking the server how many rows it expects. `get_info` returns only what the server tells about itself, besides the entries about the driver.

Parameters of any type can be bound. They are sent to the server as they are; without `Statement#prepare`, the driver prepares the query itself, which takes another request.

Only if the server answers that it implements no prepared statements, or no parameters for them, are the parameters written into the query as literals. How they have to be written depends on the SQL dialect, which the driver derives from the name in the server's `SqlInfo`. The connection option `arrow.flight_sql.dialect` overrides that: `standard`, `postgresql`, `mysql`, `spark` or `bigquery`. Text that cannot be written safely fails with `INVALID_ARGUMENT`: zero bytes, invalid UTF-8, and backslashes if the dialect is unknown, as some servers take them for escapes.

## Building a driver library

```bash
scripts/build_driver.sh libadbc_driver_crystal.dylib # or .so on Linux
```

```python
from adbc_driver_manager import dbapi
connection = dbapi.connect(driver="/path/to/libadbc_driver_crystal.dylib", db_kwargs={"uri": "grpc://127.0.0.1:8815"})
```

Strings and binaries are returned to C as `utf8` and `binary`, which every consumer can read, rather than as views; columns above 2 GiB are split into several batches.

To export a driver of your own, pass a program as the second argument that registers it:

```crystal
require "arrow-adbc"

Arrow::ADBC::AdbcDriverBridge.register_driver("mine", MyDriver.new)
Arrow::ADBC::AdbcDriverBridge.default_driver_name = "mine"
```

The library contains its own garbage collector (`libgc.a` is needed to build it, and on Linux `objcopy` of the binutils) and Crystal runtime, which starts with the first call on threads of its own, handles no signals, and stays until the process ends. As with any library that has threads, a process must not use it both before and after `fork` without `exec`; load it in the child instead.

## Testing

```bash
crystal spec
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
