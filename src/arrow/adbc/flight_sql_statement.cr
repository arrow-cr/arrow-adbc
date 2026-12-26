require "sync"
require "arrow-flight-sql"
require "./driver"
require "./operations"

module Arrow
  module ADBC
    # ADBC statement handle executing queries, prepared statements, updates and bulk ingests
    # over an Arrow Flight SQL connection.
    class FlightSqlStatement < Statement
      # Parent `FlightSqlConnection`.
      getter connection : FlightSqlConnection

      # Options selecting bulk ingestion, which is exclusive with running a query.
      private INGEST_OPTIONS = {
        Options::INGEST_TARGET_TABLE, Options::INGEST_TARGET_CATALOG, Options::INGEST_TARGET_DB_SCHEMA,
        Options::INGEST_MODE, Options::INGEST_TEMPORARY,
      }

      private alias Query = String | Arrow::FlightSql::SubstraitPlan

      # Prepared statement of the server along with the transaction it belongs to. An `implicit`
      # one was made to bind parameters to.
      private record Prepared,
        statement : Arrow::FlightSql::Client::PreparedStatement,
        transaction_id : Bytes?,
        implicit : Bool = false

      # Query with its parameters filled in, or one row of parameters for a prepared query.
      private alias Execution = String | {Arrow::FlightSql::Client::PreparedStatement, Arrow::RecordBatch}

      @mutex = Sync::Mutex.new
      @options = {} of String => String
      @query : Query? = nil
      @prepared : Prepared? = nil
      # Bound parameters or ingest data: batches, or a stream until its first execution
      @bound_batches : {Arrow::Schema, Array(Arrow::RecordBatch)}? = nil
      @bound_stream : Arrow::BatchStream? = nil
      # Those that partitions depend on, one for every row of parameters
      @partitioned = [] of Prepared
      # Queries being executed, which the server can be asked to cancel
      @running = {} of UInt64 => Arrow::Flight::FlightInfo
      @operations = Operations.new
      @closed = Atomic(Bool).new(false)

      # Limit for the request to cancel a query.
      private CANCEL_TIMEOUT = 5.seconds

      # Creates a `FlightSqlStatement` bound to `connection`.
      def initialize(@connection : FlightSqlConnection)
      end

      # Leaves out the query and its parameters.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << @connection.inspect << '>'
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      # Returns the `Arrow::MemoryPool` from `#connection`.
      def memory_pool : Arrow::MemoryPool
        @connection.memory_pool
      end

      def sql_query=(sql : String) : Nil
        ensure_open!
        replace_query(sql)
      end

      # Sets a serialized Substrait plan to be executed instead of a SQL query. Its version is that
      # of `Options::FLIGHT_SQL_SUBSTRAIT_VERSION`.
      def substrait_plan=(plan : Bytes) : Nil
        ensure_open!
        version = @mutex.synchronize { @options[Options::FLIGHT_SQL_SUBSTRAIT_VERSION]? || "" }
        replace_query(Arrow::FlightSql::SubstraitPlan.new(plan.dup, version))
      end

      private def replace_query(query : Query) : Nil
        @mutex.synchronize do
          @query = query
          INGEST_OPTIONS.each { |option| @options.delete(option) }
        end
        replace_prepared(nil)
      end

      def set_option(key : String, value : String) : Nil
        ensure_open!
        case key
        when Options::INGEST_MODE
          IngestMode.parse(value)
        when Options::INGEST_TEMPORARY
          Options.boolean(key, value)
        when Options::FLIGHT_SQL_SUBSTRAIT_VERSION
          @mutex.synchronize do
            if plan = @query.as?(Arrow::FlightSql::SubstraitPlan)
              @query = Arrow::FlightSql::SubstraitPlan.new(plan.plan, value)
            end
          end
        when .in?(INGEST_OPTIONS)
          # Any value will do
        when .starts_with?("adbc.")
          raise Error.new(StatusCode::NOT_IMPLEMENTED, "Statement option #{key.inspect} is not supported by the Flight SQL driver")
        end
        selects_ingest = key == Options::INGEST_TARGET_TABLE && !value.empty?
        @mutex.synchronize do
          @options[key] = value
          @query = nil if selects_ingest
        end
        replace_prepared(nil) if selects_ingest
      end

      # Returns the value of statement option `key`, or `nil` if unset.
      def get_option(key : String) : String?
        ensure_open!
        @mutex.synchronize { @options[key]? }
      end

      def prepare : Arrow::Schema?
        ensure_open!
        prepared = @operations.run(query_timeout) { create_prepared(current_query, @connection.transaction_id) }
        replace_prepared(prepared)
        prepared.statement.dataset_schema
      end

      # Returns the schema of the result without executing the query.
      def execute_schema : Arrow::Schema
        ensure_open!
        if prepared = @mutex.synchronize { @prepared }
          return prepared.statement.dataset_schema
        end
        @operations.run(query_timeout) do
          prepared = create_prepared(current_query, @connection.transaction_id)
          close_prepared(prepared)
          prepared.statement.dataset_schema
        end
      end

      # Returns the bound-parameter `Arrow::Schema` for a prepared statement.
      def parameter_schema : Arrow::Schema
        ensure_open!
        if (prepared = @mutex.synchronize { @prepared }) && !prepared.implicit
          return prepared.statement.parameter_schema || Arrow::Schema.new([] of Arrow::Field)
        end
        raise Error.new(StatusCode::INVALID_STATE, "Statement must be prepared before querying parameter_schema")
      end

      # Binds `batch`, one parameter set per row, replacing previously bound parameters.
      # The caller keeps ownership of `batch`.
      def bind(batch : Arrow::RecordBatch) : Nil
        ensure_open!
        replace_bound({batch.schema, [batch.retain]}, nil)
      end

      # Binds the rows of `stream`, one parameter set per row, replacing previously bound
      # parameters. Takes ownership of `stream`, which is read by the next execution; a bulk
      # ingest uploads its batches one by one.
      def bind_stream(stream : Arrow::BatchStream) : Nil
        ensure_open!
        replace_bound(nil, stream)
      end

      # Runs the query, once per row of bound parameters, or the bulk ingest configured with
      # `Options::INGEST_TARGET_TABLE`.
      def execute_query : ExecuteResult
        ensure_open!
        if target_table = ingest_target
          rows = execute_ingest(target_table)
          return ExecuteResult.new(Arrow::SingleBatchStream.new(Arrow::Schema.new([] of Arrow::Field), nil), rows)
        end

        stream = @operations.stream(fetch_timeout) do |scope|
          first, rest = scope.run(query_timeout) { plan_executions }
          begin
            first_stream = scope.run(fetch_timeout) { @connection.client.stream(first) }
          rescue ex
            release_executions(rest)
            raise ex
          end
          QueryStream.new(self, first, first_stream, rest)
        end
        ExecuteResult.new(stream, -1_i64)
      end

      # Executes the query without fetching its result. The partitions can be read by other
      # processes, as long as they connect to the same server.
      def execute_partitions : PartitionedResult
        ensure_open!
        raise Error.new(StatusCode::INVALID_STATE, "A bulk ingest has no partitions") if ingest_target
        infos = @operations.run(query_timeout) { plan_partitions }
        partitions = infos.flat_map do |info|
          info.endpoints.map do |endpoint|
            Arrow::Flight::FlightInfo.new(info.schema_bytes, info.descriptor, [endpoint], -1_i64, -1_i64).to_proto
          end
        end
        schema_bytes = infos[0].schema_bytes
        schema = schema_bytes.empty? ? Arrow::Schema.new([] of Arrow::Field) : Arrow::Flight::WireCodec.decode_schema(schema_bytes)
        PartitionedResult.new(schema, partitions)
      end

      # Runs a DML/DDL statement, once per row of bound parameters, or the configured bulk
      # ingest, and returns the affected row count (`-1` if the server does not know it).
      # Servers without Flight SQL update support get a query instead; the rows of its result
      # are counted then.
      def execute_update : Int64
        ensure_open!
        if target_table = ingest_target
          return execute_ingest(target_table)
        end

        begin
          return @operations.run(timeout(Options::FLIGHT_SQL_TIMEOUT_UPDATE)) { execute_update_command }
        rescue ex : Error
          cause = ex.cause
          raise ex unless cause.is_a?(Arrow::Flight::RpcError) && cause.code == FlightSqlConnection::GRPC_UNIMPLEMENTED
        end
        rows = 0_i64
        result = execute_query
        begin
          while batch = result.stream.next_batch
            rows += batch.row_count
            batch.release
          end
        ensure
          result.close
        end
        rows
      end

      # Cancels the execution other fibers wait for or read the result of, also on the server.
      def cancel : Nil
        ensure_open!
        running = @mutex.synchronize { @running.values }
        @operations.cancel
        running.each do |info|
          begin
            Arrow::Flight::CallScope.new.run(CANCEL_TIMEOUT) { cancel_on_server(info) }
          rescue Arrow::Error | IO::Error | OpenSSL::Error
            # Nobody waits for the query any more; servers may well be unable to stop it
          end
        end
      end

      private def cancel_on_server(info : Arrow::Flight::FlightInfo) : Nil
        @connection.client.cancel_flight_info(info)
      rescue ex : Arrow::Flight::RpcError
        raise ex unless ex.code == FlightSqlConnection::GRPC_UNIMPLEMENTED
        @connection.client.cancel_query(info)
      end

      # Closes the statement: releases bound data and closes the server-side prepared statement.
      def close : Nil
        return if @closed.swap(true)
        replace_prepared(nil)
        replace_bound(nil, nil)
      end

      # Results of the same query with different parameters, each executed once the previous one is
      # read.
      private class QueryStream
        include Arrow::BatchStream

        getter schema : Arrow::Schema
        @current : Arrow::BatchStream?

        def initialize(
          @statement : FlightSqlStatement,
          info : Arrow::Flight::FlightInfo,
          first : Arrow::BatchStream,
          @executions : Array(Execution),
        )
          @current = first
          @schema = begin
            first.schema
          rescue ex
            first.close
            @statement.release_executions(@executions)
            raise ex
          end
          @statement.started(self, info)
        end

        def next_batch : Arrow::RecordBatch?
          while current = @current
            if batch = current.next_batch
              return batch
            end
            close_current
            if execution = @executions.shift?
              info = @statement.plan(execution)
              @current = @statement.connection.client.stream(info)
              @statement.started(self, info)
            end
          end
          nil
        end

        def close : Nil
          close_current
          @statement.release_executions(@executions)
        end

        private def close_current : Nil
          return unless current = @current
          @current = nil
          @statement.ended(self)
          current.close
        end
      end

      protected def started(stream : QueryStream, info : Arrow::Flight::FlightInfo) : Nil
        @mutex.synchronize { @running[stream.object_id] = info }
      end

      protected def ended(stream : QueryStream) : Nil
        @mutex.synchronize { @running.delete(stream.object_id) }
      end

      protected def plan(execution : Execution) : Arrow::Flight::FlightInfo
        return @connection.client.plan(execution, @connection.transaction_id) if execution.is_a?(String)
        prepared, row = execution
        prepared.bind_parameters(Arrow::SingleBatchStream.new(row.schema, row), memory_pool)
        prepared.plan
      end

      protected def release_executions(executions : Array(Execution)) : Nil
        while execution = executions.shift?
          execution[1].release unless execution.is_a?(String)
        end
      end

      # Plans the first execution, and returns those that remain for further rows of bound
      # parameters.
      private def plan_executions : {Arrow::Flight::FlightInfo, Array(Execution)}
        none = [] of Execution
        if prepared = current_prepared
          if bound = retain_bound
            prepared.bind_parameters(Arrow::ArrayBatchStream.new(*bound), memory_pool)
          end
          return {prepared.plan, none}
        end
        case query = current_query
        in String
          bound = retain_bound
          return {plan(query), none} unless bound
          begin
            first = @connection.with_binding do
              prepared = implicitly_prepared(query)
              executions = rows(bound).map { |row| {prepared, row}.as(Execution) }
              plan_first(executions)
            end
            first || plan_first(substituted(query, bound).map(&.as(Execution)))
          ensure
            bound[1].each(&.release)
          end
        in Arrow::FlightSql::SubstraitPlan
          check_unbound
          {@connection.client.plan_substrait(query, @connection.transaction_id), none}
        end
      end

      private def plan_first(executions : Array(Execution)) : {Arrow::Flight::FlightInfo, Array(Execution)}
        {plan(executions.shift), executions}
      rescue ex
        release_executions(executions)
        raise ex
      end

      # Plans all executions. Their results are read in any order, so that every row of parameters
      # needs its own prepared statement, for as long as the partitions are used.
      private def plan_partitions : Array(Arrow::Flight::FlightInfo)
        query = @mutex.synchronize { @query }
        if query.is_a?(String) && !explicitly_prepared? && (bound = retain_bound)
          begin
            infos = @connection.with_binding do
              transaction_id = @connection.transaction_id
              check_rows(bound)
              planned = [] of Arrow::Flight::FlightInfo
              bound[1].each do |batch|
                batch.row_count.times do |row|
                  prepared = create_prepared(query, transaction_id)
                  @mutex.synchronize { @partitioned << prepared }
                  planned << plan({prepared.statement, batch.slice(row, 1)})
                end
              end
              planned
            end
            return infos || substituted(query, bound).map { |sql| plan(sql) }
          ensure
            bound[1].each(&.release)
          end
        end
        [plan_executions[0]]
      end

      private def execute_update_command : Int64
        if prepared = current_prepared
          bound = retain_bound
          return prepared.execute_update(bound ? Arrow::ArrayBatchStream.new(*bound) : nil, memory_pool)
        end
        case query = current_query
        in String
          transaction_id = @connection.transaction_id
          bound = retain_bound
          return @connection.client.execute_update(query, transaction_id) unless bound
          begin
            count = @connection.with_binding do
              check_rows(bound)
              prepared = implicitly_prepared(query)
              prepared.execute_update(Arrow::ArrayBatchStream.new(bound[0], bound[1].map(&.retain)), memory_pool)
            end
            return count if count
            counts = substituted(query, bound).map { |sql| @connection.client.execute_update(sql, transaction_id) }
            counts.includes?(-1_i64) ? -1_i64 : counts.sum
          ensure
            bound[1].each(&.release)
          end
        in Arrow::FlightSql::SubstraitPlan
          check_unbound
          @connection.client.execute_substrait_update(query, @connection.transaction_id)
        end
      end

      private def check_unbound : Nil
        return unless @mutex.synchronize { @bound_batches || @bound_stream }
        raise Error.new(StatusCode::INVALID_STATE, "Substrait plans must be prepared to take parameters")
      end

      # Uploads the bound batches one after the other, without collecting a bound stream.
      private def execute_ingest(target_table : String) : Int64
        options = @mutex.synchronize { @options.dup }
        mode = options[Options::INGEST_MODE]?.try { |value| IngestMode.parse(value) } || IngestMode::Create
        if_not_exist, if_exists = mode.table_options
        stream = CountingStream.new(take_bound)
        @operations.run(timeout(Options::FLIGHT_SQL_TIMEOUT_UPDATE)) do
          command = begin
            Arrow::FlightSql::CommandStatementIngest.new(
              target_table,
              if_not_exist: if_not_exist,
              if_exists: if_exists,
              schema: options[Options::INGEST_TARGET_DB_SCHEMA]?.presence,
              catalog: options[Options::INGEST_TARGET_CATALOG]?.presence,
              temporary: Options.boolean(Options::INGEST_TEMPORARY, options[Options::INGEST_TEMPORARY]? || Options::OPTION_VALUE_DISABLED),
              transaction_id: @connection.transaction_id,
            )
          rescue ex
            stream.close
            raise ex
          end
          count = @connection.client.execute_ingest(command, stream)
          count < 0 ? stream.rows : count
        end
      end

      # Counts the rows of a stream passing by.
      private class CountingStream
        include Arrow::BatchStream

        getter rows = 0_i64

        def initialize(@stream : Arrow::BatchStream)
        end

        def schema : Arrow::Schema
          @stream.schema
        end

        def next_batch : Arrow::RecordBatch?
          batch = @stream.next_batch
          @rows += batch.row_count if batch
          batch
        end

        def close : Nil
          @stream.close
        end
      end

      # Moves the bound data out of the statement.
      private def take_bound : Arrow::BatchStream
        batches, stream = @mutex.synchronize do
          bound = {@bound_batches, @bound_stream}
          @bound_batches = nil
          @bound_stream = nil
          bound
        end
        return stream if stream
        return Arrow::ArrayBatchStream.new(*batches) if batches
        raise Error.new(StatusCode::INVALID_STATE, "No data bound for Flight SQL ingestion")
      end

      private def ingest_target : String?
        @mutex.synchronize { @options[Options::INGEST_TARGET_TABLE]? }.presence
      end

      private def timeout(key : String) : Time::Span?
        @connection.timeout(key)
      end

      private def query_timeout : Time::Span?
        timeout(Options::FLIGHT_SQL_TIMEOUT_QUERY)
      end

      private def fetch_timeout : Time::Span?
        timeout(Options::FLIGHT_SQL_TIMEOUT_FETCH)
      end

      private def current_query : Query
        @mutex.synchronize { @query } || raise Error.new(StatusCode::INVALID_STATE, "No query set on statement")
      end

      # The prepared statement, if any, for use in the current transaction.
      private def current_prepared : Arrow::FlightSql::Client::PreparedStatement?
        prepared = @mutex.synchronize { @prepared }
        return nil if prepared.nil? || prepared.implicit
        transaction_id = @connection.transaction_id
        unless prepared.transaction_id == transaction_id
          # It ended together with the transaction it was prepared in
          prepared = create_prepared(current_query, transaction_id)
          replace_prepared(prepared)
        end
        prepared.statement
      end

      private def explicitly_prepared? : Bool
        @mutex.synchronize { @prepared }.try { |prepared| !prepared.implicit } || false
      end

      # Prepares `query` to bind parameters to it, or returns what an earlier execution prepared.
      private def implicitly_prepared(query : String) : Arrow::FlightSql::Client::PreparedStatement
        transaction_id = @connection.transaction_id
        prepared = @mutex.synchronize { @prepared }
        unless prepared && prepared.transaction_id == transaction_id
          prepared = create_prepared(query, transaction_id).copy_with(implicit: true)
          replace_prepared(prepared)
        end
        prepared.statement
      end

      private def create_prepared(query : Query, transaction_id : Bytes?) : Prepared
        statement = case query
                    in String                          then @connection.client.prepare(query, transaction_id)
                    in Arrow::FlightSql::SubstraitPlan then @connection.client.prepare_substrait(query, transaction_id)
                    end
        Prepared.new(statement, transaction_id)
      end

      private def replace_prepared(prepared : Prepared?) : Nil
        old = @mutex.synchronize do
          previous = @partitioned
          @prepared.try { |replaced| previous << replaced }
          @partitioned = [] of Prepared
          @prepared = prepared
          previous
        end
        old.each { |replaced| close_prepared(replaced) }
      end

      private def close_prepared(prepared : Prepared) : Nil
        return if @connection.closed?
        prepared.statement.close
      rescue Arrow::Error | IO::Error | OpenSSL::Error
        # The server drops what is left when the session ends
      end

      private alias Bound = {Arrow::Schema, Array(Arrow::RecordBatch)}

      # Each row of parameters as a batch, which the caller must release.
      private def rows(bound : Bound) : Array(Arrow::RecordBatch)
        check_rows(bound)
        bound[1].flat_map { |batch| Array(Arrow::RecordBatch).new(batch.row_count) { |row| batch.slice(row, 1) } }
      end

      private def check_rows(bound : Bound) : Nil
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Bound parameters have no rows") if bound[1].sum(&.row_count) == 0
      end

      # `sql` with bound parameters written into it, once per row, for servers that cannot bind
      # any.
      private def substituted(sql : String, bound : Bound) : Array(String)
        check_rows(bound)
        dialect = @connection.sql_dialect
        expected = SqlUtils.count_placeholders(sql, dialect)
        unless expected == bound[0].fields.size
          raise Error.new(StatusCode::INVALID_ARGUMENT, "The query has #{expected} parameters, but #{bound[0].fields.size} are bound")
        end
        bound[1].flat_map do |batch|
          Array(String).new(batch.row_count) { |row| SqlUtils.substitute_parameters(sql, batch, row, dialect) }
        end
      end

      private def replace_bound(
        batches : {Arrow::Schema, Array(Arrow::RecordBatch)}?,
        stream : Arrow::BatchStream?,
      ) : Nil
        old_batches, old_stream = @mutex.synchronize do
          old = {@bound_batches, @bound_stream}
          @bound_batches = batches
          @bound_stream = stream
          old
        end
        old_batches.try(&.[1].each(&.release))
        old_stream.try(&.close)
      end

      # Returns the bound batches, each retained for the caller, or `nil` if nothing is bound.
      private def retain_bound : {Arrow::Schema, Array(Arrow::RecordBatch)}?
        stream = @mutex.synchronize do
          pending = @bound_stream
          @bound_stream = nil
          pending
        end
        if stream
          collected = begin
            {stream.schema, stream.collect_batches}
          ensure
            stream.close
          end
          replace_bound(collected, nil)
        end
        @mutex.synchronize do
          @bound_batches.try { |(schema, batches)| {schema, batches.map(&.retain)} }
        end
      end

      private def ensure_open! : Nil
        raise Error.new(StatusCode::INVALID_STATE, "Statement is closed") if @closed.get || @connection.closed?
      end
    end
  end
end
