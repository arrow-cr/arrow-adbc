require "../src/arrow-adbc"

# Small in-memory database with tables `(id int64, name utf8)`, transactions, savepoints and
# bulk ingestion.
class LedgerService
  include Arrow::FlightSql::Service

  alias SQL = Arrow::FlightSql
  alias Row = {Int64, String?}
  alias Tables = Hash(String, Array(Row))

  SCHEMA = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
    Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
  ])

  COUNT_SCHEMA = Arrow::Schema.new([Arrow::Field.new("count", Arrow::DataType.int64)])

  getter ingests = [] of SQL::CommandStatementIngest
  getter cancelled = [] of Arrow::Flight::FlightInfo
  # Called for every uploaded batch before the next one is read.
  property on_ingest_batch : Proc(Int32, Nil)?
  # Called with every query to be planned.
  property before_plan : Proc(String, Nil)?
  # Locations of query results.
  property result_locations : Array(Arrow::Flight::Location)?

  @mutex = Sync::Mutex.new
  @committed = Tables.new
  @transactions = {} of Bytes => Tables
  @savepoints = {} of Bytes => {Bytes, Tables}
  @prepared = {} of Bytes => {String, Bytes?}
  @next_id = 0

  def initialize(@pool : Arrow::MemoryPool)
    @committed["people"] = [{1_i64, "ada"}, {2_i64, nil}] of Row
  end

  def rows(table : String) : Array(Row)?
    @mutex.synchronize { @committed[table]?.try(&.dup) }
  end

  def rename(table : String, name : String) : Nil
    @mutex.synchronize { @committed[name] = @committed.delete(table).not_nil! }
  end

  def open_transactions : Int32
    @mutex.synchronize { @transactions.size }
  end

  # Forgets all transactions, as after a restart.
  def lose_transactions : Nil
    @mutex.synchronize { @transactions.clear }
  end

  private def new_id(prefix : String) : Bytes
    "#{prefix}-#{@next_id += 1}".to_slice
  end

  private def tables(transaction_id : Bytes?) : Tables
    return @committed unless transaction_id && !transaction_id.empty?
    @transactions[transaction_id]? || raise ArgumentError.new("Unknown transaction #{String.new(transaction_id)}")
  end

  private def copy(tables : Tables) : Tables
    tables.transform_values(&.dup)
  end

  # Descriptions

  property sql_info = {} of UInt32 => SQL::InfoValue

  # Statements

  def get_flight_info_statement(cmd : SQL::CommandStatementQuery, descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
    @before_plan.try(&.call(cmd.query))
    schema, total = SCHEMA, -1_i64
    if match = cmd.query.match(/SELECT (.*) FROM ("\w+"\.)*"(\w+)"/)
      schema = COUNT_SCHEMA if match[1] == "COUNT(*)"
      # Planning only knows what is committed
      total = rows(match[3]).try(&.size.to_i64) || raise KeyError.new("Unknown table #{match[3]}")
    end
    handle = "#{String.new(cmd.transaction_id || Bytes.empty)}|#{cmd.query}"
    ticket = SQL::ProtobufAny.pack(SQL::TYPE_URL_TICKET_STATEMENT_QUERY, SQL::TicketStatementQuery.new(handle.to_slice).to_protobuf)
    Arrow::Flight::FlightInfo.new(
      Arrow::Flight::WireCodec.encode_schema(schema), descriptor,
      [Arrow::Flight::FlightEndpoint.new(Arrow::Flight::Ticket.new(ticket), @result_locations || [] of Arrow::Flight::Location)],
      total, -1_i64
    )
  end

  def do_get_statement(ticket : SQL::TicketStatementQuery, raw_ticket : Bytes) : Arrow::BatchStream
    transaction, _, sql = String.new(ticket.statement_handle).partition('|')
    query(sql, transaction.to_slice)
  end

  private def query(sql : String, transaction : Bytes?) : Arrow::BatchStream
    name = sql[/FROM (?:"\w+"\.)*"?(\w+)/, 1]? || raise ArgumentError.new("Unsupported query #{sql.inspect}")
    rows = @mutex.synchronize do
      (tables(transaction)[name]? || raise KeyError.new("Unknown table #{name}")).dup
    end
    if sql.includes?("COUNT(*)")
      count = Arrow::Int64Array.from_values([rows.size.to_i64], pool: @pool)
      return Arrow::SingleBatchStream.new(COUNT_SCHEMA, Arrow::RecordBatch.new(COUNT_SCHEMA, [count] of Arrow::ColumnArray))
    end
    Arrow::SingleBatchStream.new(SCHEMA, Arrow::RecordBatch.new(SCHEMA, [
      Arrow::Int64Array.from_values(rows.map(&.[0]), pool: @pool),
      Arrow::Utf8ViewArray.from_nullable(rows.map(&.[1]), pool: @pool),
    ] of Arrow::ColumnArray))
  end

  def do_put_statement_update(cmd : SQL::CommandStatementUpdate) : Int64
    @mutex.synchronize { update(cmd.query, tables(cmd.transaction_id)) }
  end

  def do_put_statement_substrait_plan(cmd : SQL::CommandStatementSubstraitPlan) : Int64
    @mutex.synchronize { update(String.new(cmd.plan.not_nil!.plan), tables(cmd.transaction_id)) }
  end

  private def update(sql : String, tables : Tables) : Int64
    case sql
    when /\ACREATE TABLE (\w+)/i
      tables[$1] = [] of Row
      0_i64
    when /\AINSERT INTO (\w+) VALUES \((\d+)\)/i
      (tables[$1]? || raise KeyError.new("Unknown table #{$1}")) << {$2.to_i64, nil}
      1_i64
    when /\ADELETE FROM (\w+)/i
      count = tables[$1].size.to_i64
      tables[$1].clear
      count
    else
      raise ArgumentError.new("Unsupported statement #{sql.inspect}")
    end
  end

  # Prepared statements

  def do_action_create_prepared_statement(req : SQL::ActionCreatePreparedStatementRequest) : SQL::ActionCreatePreparedStatementResult
    prepare(req.query, req.transaction_id)
  end

  def do_action_create_prepared_substrait_plan(req : SQL::ActionCreatePreparedSubstraitPlanRequest) : SQL::ActionCreatePreparedStatementResult
    prepare("SELECT * FROM #{String.new(req.plan.plan)}", req.transaction_id)
  end

  private def prepare(sql : String, transaction : Bytes?) : SQL::ActionCreatePreparedStatementResult
    handle = @mutex.synchronize { new_id("stmt").tap { |id| @prepared[id] = {sql, transaction.try(&.dup)} } }
    schema = sql.starts_with?("SELECT") ? Arrow::Flight::WireCodec.encode_schema(SCHEMA) : Bytes.empty
    SQL::ActionCreatePreparedStatementResult.new(handle, schema, Bytes.empty)
  end

  def do_action_close_prepared_statement(req : SQL::ActionClosePreparedStatementRequest) : Nil
    @mutex.synchronize { @prepared.delete(req.prepared_statement_handle) }
  end

  private def prepared(handle : Bytes) : {String, Bytes?}
    @mutex.synchronize { @prepared[handle]? } || raise ArgumentError.new("Unknown prepared statement")
  end

  def get_flight_info_prepared_statement(cmd : SQL::CommandPreparedStatementQuery, descriptor : Arrow::Flight::FlightDescriptor) : Arrow::Flight::FlightInfo
    sql, _ = prepared(cmd.prepared_statement_handle)
    @before_plan.try(&.call(sql))
    make_flight_sql_info(SCHEMA, descriptor, descriptor.cmd)
  end

  def do_get_prepared_statement(cmd : SQL::CommandPreparedStatementQuery, raw_ticket : Bytes) : Arrow::BatchStream
    query(*prepared(cmd.prepared_statement_handle))
  end

  def do_put_prepared_statement_update(cmd : SQL::CommandPreparedStatementUpdate, schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Int64
    batches.each(&.release)
    sql, transaction = prepared(cmd.prepared_statement_handle)
    @mutex.synchronize { update(sql, tables(transaction)) }
  end

  # Transactions

  def do_action_begin_transaction : Bytes
    @mutex.synchronize { new_id("tx").tap { |id| @transactions[id] = copy(@committed) } }
  end

  def do_action_end_transaction(req : SQL::ActionEndTransactionRequest) : Nil
    @mutex.synchronize do
      tables = @transactions.delete(req.transaction_id) || raise ArgumentError.new("Unknown transaction")
      @committed = tables if req.action.commit?
      @savepoints.reject! { |_, savepoint| savepoint[0] == req.transaction_id }
    end
  end

  def do_action_begin_savepoint(req : SQL::ActionBeginSavepointRequest) : Bytes
    @mutex.synchronize do
      state = copy(tables(req.transaction_id))
      new_id("sp-#{req.name}").tap { |id| @savepoints[id] = {req.transaction_id.dup, state} }
    end
  end

  def do_action_end_savepoint(req : SQL::ActionEndSavepointRequest) : Nil
    @mutex.synchronize do
      transaction, state = @savepoints.delete(req.savepoint_id) || raise ArgumentError.new("Unknown savepoint")
      @transactions[transaction] = state if req.action.rollback?
    end
  end

  # Ingestion

  def do_put_statement_ingest(cmd : SQL::CommandStatementIngest, reader : Arrow::Flight::FlightDataReader) : Int64
    @mutex.synchronize { @ingests << cmd }
    rows = [] of Row
    index = 0
    while batch = reader.next_batch
      begin
        ids = batch["id"].as(Arrow::Int64Array)
        names = batch.schema.index_of?("name").try { |i| batch[i].as(Arrow::Utf8ViewArray) }
        batch.row_count.times { |i| rows << {ids[i] || 0_i64, names.try(&.[i])} }
      ensure
        batch.release
      end
      @on_ingest_batch.try(&.call(index))
      index += 1
    end
    @mutex.synchronize { load(cmd, tables(cmd.transaction_id), rows) }
    rows.size.to_i64
  end

  private def load(cmd : SQL::CommandStatementIngest, tables : Tables, rows : Array(Row)) : Nil
    existing = tables[cmd.table]?
    if existing.nil?
      raise KeyError.new("Table #{cmd.table} does not exist") unless cmd.if_not_exist.create?
      tables[cmd.table] = rows
    elsif cmd.if_exists.append?
      existing.concat(rows)
    elsif cmd.if_exists.replace?
      tables[cmd.table] = rows
    else
      raise Arrow::Flight::RpcError.new("DoPut", 6, "Table #{cmd.table} already exists")
    end
  end

  # Metadata

  def do_get_catalogs(cmd : SQL::CommandGetCatalogs) : Arrow::BatchStream
    single(SQL::FlightSqlSchemas.get_catalogs, strings("main"))
  end

  def do_get_db_schemas(cmd : SQL::CommandGetDbSchemas) : Arrow::BatchStream
    single(SQL::FlightSqlSchemas.get_db_schemas, strings("main"), strings("public"))
  end

  def do_get_tables(cmd : SQL::CommandGetTables) : Arrow::BatchStream
    names = @mutex.synchronize { @committed.keys }
    if pattern = cmd.table_name_filter_pattern
      expression = Regex.new("\\A#{Regex.escape(pattern).gsub('%', ".*").gsub('_', '.')}\\z")
      names.select!(expression)
    end
    columns = [
      Arrow::Utf8ViewArray.from_values(names.map { "main" }, pool: @pool),
      Arrow::Utf8ViewArray.from_values(names.map { "public" }, pool: @pool),
      Arrow::Utf8ViewArray.from_values(names, pool: @pool),
      Arrow::Utf8ViewArray.from_values(names.map { "TABLE" }, pool: @pool),
    ] of Arrow::ColumnArray
    if cmd.include_schema?
      schema = Arrow::Flight::WireCodec.encode_schema(SCHEMA)
      columns << Arrow::BinaryViewArray.from_values(names.map { schema }, pool: @pool)
    end
    single(SQL::FlightSqlSchemas.get_tables(cmd.include_schema?), columns)
  end

  def do_get_table_types(cmd : SQL::CommandGetTableTypes) : Arrow::BatchStream
    single(SQL::FlightSqlSchemas.get_table_types, strings("TABLE"))
  end

  def do_get_primary_keys(cmd : SQL::CommandGetPrimaryKeys) : Arrow::BatchStream
    single(SQL::FlightSqlSchemas.get_primary_keys, strings(cmd.catalog), strings(cmd.db_schema), strings(cmd.table),
      strings("id"), strings("#{cmd.table}_pk"), Arrow::Int32Array.from_values([1], pool: @pool))
  end

  def do_get_imported_keys(cmd : SQL::CommandGetImportedKeys) : Arrow::BatchStream
    foreign_key("people", cmd.table)
  end

  def do_get_exported_keys(cmd : SQL::CommandGetExportedKeys) : Arrow::BatchStream
    foreign_key(cmd.table, "orders")
  end

  def do_get_cross_reference(cmd : SQL::CommandGetCrossReference) : Arrow::BatchStream
    foreign_key(cmd.pk_table, cmd.fk_table, cmd.pk_catalog, cmd.fk_db_schema)
  end

  private def foreign_key(pk_table : String, fk_table : String, pk_catalog : String? = nil, fk_schema : String? = nil) : Arrow::BatchStream
    single(SQL::FlightSqlSchemas.get_imported_keys,
      strings(pk_catalog), strings(nil), strings(pk_table), strings("id"),
      strings(nil), strings(fk_schema), strings(fk_table), strings("person_id"),
      Arrow::Int32Array.from_values([1], pool: @pool), strings("fk"), strings("pk"),
      Arrow::UInt8Array.from_values([SQL::UpdateDeleteRules::Cascade.value], pool: @pool),
      Arrow::UInt8Array.from_values([SQL::UpdateDeleteRules::Restrict.value], pool: @pool))
  end

  private def strings(value : String?) : Arrow::ColumnArray
    Arrow::Utf8ViewArray.from_nullable([value] of String?, pool: @pool)
  end

  private def single(schema : Arrow::Schema, *columns : Arrow::ColumnArray) : Arrow::BatchStream
    single(schema, columns.to_a.map(&.as(Arrow::ColumnArray)))
  end

  private def single(schema : Arrow::Schema, columns : Array(Arrow::ColumnArray)) : Arrow::BatchStream
    Arrow::SingleBatchStream.new(schema, Arrow::RecordBatch.new(schema, columns))
  end

  # Lifecycle of results

  def do_action_cancel_query(req : SQL::ActionCancelQueryRequest) : SQL::ActionCancelQueryResult
    info = Arrow::Flight::FlightInfo.from_proto(req.info)
    @mutex.synchronize { @cancelled << info }
    SQL::ActionCancelQueryResult.new(SQL::CancelResult::Cancelled)
  end

  def do_action_renew_flight_endpoint(endpoint : Arrow::Flight::FlightEndpoint) : Arrow::Flight::FlightEndpoint
    Arrow::Flight::FlightEndpoint.new(endpoint.ticket, endpoint.locations, Time.utc(2100, 1, 1))
  end
end
