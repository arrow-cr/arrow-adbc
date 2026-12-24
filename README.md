# arrow-adbc

Pure-Crystal Apache Arrow ADBC 1.1.0 driver interfaces (`Arrow::ADBC::Driver`, `Database`, `Connection`, `Statement`), built-in Flight SQL ADBC driver (`Arrow::ADBC::FlightSqlDriver`), pluggable ADBC C ABI 1.0.0/1.1.0 bridge (`Arrow::ADBC::AdbcDriverBridge`), and dynamic C driver client (`Arrow::ADBC::CDriverClient`).

Part of the [arrow-cr](https://github.com/arrow-cr) workspace.

## Features

- **Idiomatic ADBC 1.1.0 Interfaces**: Abstract `Driver`, `Database`, `Connection`, and `Statement` classes with block-scoped resource cleanup, metadata discovery (`get_info`, `get_objects`, `get_table_types`, `get_table_schema`), prepared statements, parameter binding, transactions, and bulk ingestion (`Statement#ingest`).
- **Built-In Flight SQL Driver (`Arrow::ADBC::FlightSqlDriver`)**: Connects to any Apache Arrow Flight SQL endpoint (`grpc://`, `grpc+tls://`, `http://`, `https://`) with Bearer token / custom call headers, streaming queries, prepared statements, catalog introspection, and `DoPut` bulk ingest.
- **Pluggable C ABI Bridge (`Arrow::ADBC::AdbcDriverBridge`)**: Exposes any Crystal `Arrow::ADBC::Driver` (defaulting to `"flight_sql"`) through the official `adbc.h` v1.0.0 and v1.1.0 C ABI (`CAdbcDriver`), with zero-copy Arrow C Data & C Stream Interface interchange (`StreamBridge`).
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

## Testing

```bash
crystal spec
```

## License

MIT
