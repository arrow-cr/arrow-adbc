require "./spec_helper"

private alias ADBC = Arrow::ADBC
private alias ABI = Arrow::ADBC::AdbcCABI

private NO_ERROR = Pointer(ABI::CAdbcError).null

private SCHEMA = Arrow::Schema.new([Arrow::Field.new("name", Arrow::DataType.utf8_view)])

private class CountingDriver
  class_property connections = 0
  class_property on_connect : Proc(Hash(String, String), Nil)?
  class_property! pool : Arrow::MemoryPool

  class Db < ADBC::Database
    @options = {} of String => String

    def set_option(key : String, value : String) : Nil
      @options[key] = value
    end

    def get_option(key : String) : String?
      @options[key]?
    end

    def connect(options : Hash(String, String) = {} of String => String) : ADBC::Connection
      CountingDriver.on_connect.try(&.call(options))
      Conn.new.tap { |connection| options.each { |key, value| connection.set_option(key, value) } }
    end

    def close : Nil
    end
  end

  class Conn < ADBC::Connection
    @options = {} of String => String

    def initialize
      CountingDriver.connections += 1
    end

    def set_option(key : String, value : String) : Nil
      @options[key] = value
    end

    def get_option(key : String) : String?
      @options[key]?
    end

    def new_statement : ADBC::Statement
      Stmt.new
    end

    def get_info(info_codes : Array(UInt32)? = nil) : Arrow::BatchStream
      CountingDriver.stream
    end

    def get_table_types : Arrow::BatchStream
      CountingDriver.stream
    end

    def get_table_schema(catalog : String?, db_schema : String?, table_name : String) : Arrow::Schema
      SCHEMA
    end

    def memory_pool : Arrow::MemoryPool
      CountingDriver.pool
    end

    def close : Nil
      CountingDriver.connections -= 1
    end
  end

  class Stmt < ADBC::Statement
    @query : String?
    @bound : Arrow::BatchStream?

    def set_option(key : String, value : String) : Nil
    end

    def sql_query=(sql : String) : Nil
      @query = sql
    end

    def prepare : Arrow::Schema?
      nil
    end

    def bind(batch : Arrow::RecordBatch) : Nil
    end

    def bind_stream(stream : Arrow::BatchStream) : Nil
      @bound.try(&.close)
      @bound = stream
    end

    def execute_query : ADBC::ExecuteResult
      raise ADBC::Error.new(ADBC::StatusCode::INVALID_STATE, "No query") unless @query
      ADBC::ExecuteResult.new(CountingDriver.stream, 2_i64)
    end

    def execute_update : Int64
      0_i64
    end

    def memory_pool : Arrow::MemoryPool
      CountingDriver.pool
    end

    def close : Nil
      @bound.try(&.close)
    end
  end

  def self.stream : Arrow::BatchStream
    names = Arrow::Utf8ViewArray.from_values(["a", "a name that does not fit into a view"], pool: pool)
    Arrow::SingleBatchStream.new(SCHEMA, Arrow::RecordBatch.new(SCHEMA, [names] of Arrow::ColumnArray))
  end
end

# The function table of `CountingDriver`, as a C program sees it.
private class CProgram
  getter driver = ABI::CAdbcDriver.new
  @error = ABI::CAdbcError.new
  getter message = ""

  def initialize
    factory = -> { CountingDriver::Db.new.as(ADBC::Database) }
    ADBC::AdbcDriverBridge.init_driver_with_factory(ADBC::ADBC_VERSION_1_1_0, pointerof(@driver).as(Void*), pointerof(@error), factory).should eq(ADBC::StatusCode::OK)
  end

  # A database for this driver, not yet allocated.
  def database : ABI::CAdbcDatabase
    database = ABI::CAdbcDatabase.new
    database.private_driver = pointerof(@driver)
    database
  end

  # Passes an error to the block, which returns a status.
  def call(& : ABI::CAdbcError* -> UInt8) : ADBC::StatusCode
    error = ABI::CAdbcError.new
    status = ADBC::StatusCode.new(yield pointerof(error))
    @message = error.message.null? ? "" : String.new(error.message)
    status.ok?.should eq(@message.empty?)
    ADBC::AdbcDriverBridge.release_c_error(pointerof(error))
    status
  end

  def open(database : ABI::CAdbcDatabase*, connection : ABI::CAdbcConnection*) : Nil
    call { |error| driver.database_new.call(database, error) }.ok?.should be_true
    call { |error| driver.database_init.call(database, error) }.ok?.should be_true
    call { |error| driver.connection_new.call(connection, error) }.ok?.should be_true
    call { |error| driver.connection_init.call(connection, database, error) }.ok?.should be_true
  end

  def close : Nil
    @driver.release.call(pointerof(@driver), pointerof(@error))
    ADBC::AdbcDriverBridge.live_handles.should eq(0)
    CountingDriver.connections.should eq(0)
  end
end

private def with_c_program(& : CProgram, Arrow::MemoryPool ->) : Nil
  with_checked_pool do |pool|
    CountingDriver.pool = pool
    CountingDriver.on_connect = nil
    program = CProgram.new
    yield program, pool
    program.close
  end
end

describe "Arrow::ADBC C ABI" do
  it "refuses to allocate a handle twice, which would leak the first one" do
    with_c_program do |c, _|
      database, connection, statement = c.database, ABI::CAdbcConnection.new, ABI::CAdbcStatement.new
      # As uninitialized memory may contain
      database.private_data = Pointer(Void).new(0xDEAD_BEEF_u64)
      c.open(pointerof(database), pointerof(connection))
      c.call { |error| c.driver.statement_new.call(pointerof(connection), pointerof(statement), error) }.ok?.should be_true
      live = ADBC::AdbcDriverBridge.live_handles

      c.call { |error| c.driver.database_new.call(pointerof(database), error) }.invalid_state?.should be_true
      c.call { |error| c.driver.connection_new.call(pointerof(connection), error) }.invalid_state?.should be_true
      c.call { |error| c.driver.statement_new.call(pointerof(connection), pointerof(statement), error) }.invalid_state?.should be_true
      pending = ABI::CAdbcConnection.new
      c.call { |error| c.driver.connection_new.call(pointerof(pending), error) }.ok?.should be_true
      c.call { |error| c.driver.connection_new.call(pointerof(pending), error) }.invalid_state?.should be_true
      ADBC::AdbcDriverBridge.live_handles.should eq(live + 1)

      c.driver.connection_release.call(pointerof(pending), NO_ERROR)
      c.driver.statement_release.call(pointerof(statement), NO_ERROR)
      c.driver.connection_release.call(pointerof(connection), NO_ERROR)
      c.driver.database_release.call(pointerof(database), NO_ERROR)
    end
  end

  it "opens one connection if several threads initialize it" do
    with_c_program do |c, _|
      database, connection = c.database, ABI::CAdbcConnection.new
      c.call { |error| c.driver.database_new.call(pointerof(database), error) }.ok?.should be_true
      c.call { |error| c.driver.connection_new.call(pointerof(connection), error) }.ok?.should be_true
      entered, proceed = Channel(Nil).new(2), Channel(Nil).new
      CountingDriver.on_connect = ->(_options : Hash(String, String)) { entered.send(nil); proceed.receive?; nil }
      first = Channel(UInt8).new(1)
      connection_pointer, database_pointer = pointerof(connection), pointerof(database)
      spawn { first.send(c.driver.connection_init.call(connection_pointer, database_pointer, NO_ERROR)) }
      entered.receive
      proceed.close
      c.call { |error| c.driver.connection_init.call(connection_pointer, database_pointer, error) }.invalid_state?.should be_true
      first.receive.should eq(ADBC::StatusCode::OK.value)
      CountingDriver.connections.should eq(1)
      c.driver.connection_release.call(connection_pointer, NO_ERROR)
      c.driver.database_release.call(database_pointer, NO_ERROR)
    end
  end

  it "closes a connection that was released while it was initialized" do
    with_c_program do |c, _|
      database, connection = c.database, ABI::CAdbcConnection.new
      c.call { |error| c.driver.database_new.call(pointerof(database), error) }.ok?.should be_true
      {false, true}.each do |failing|
        c.call { |error| c.driver.connection_new.call(pointerof(connection), error) }.ok?.should be_true
        connection_pointer = pointerof(connection)
        CountingDriver.on_connect = ->(_options : Hash(String, String)) do
          c.driver.connection_release.call(connection_pointer, NO_ERROR)
          raise "unreachable server" if failing
        end
        c.call { |error| c.driver.connection_init.call(pointerof(connection), pointerof(database), error) }.ok?.should be_false
        connection.private_data.null?.should be_true
      end
      c.driver.database_release.call(pointerof(database), NO_ERROR)
    end
  end

  it "keeps the options of a connection whose initialization failed" do
    with_c_program do |c, _|
      database, connection = c.database, ABI::CAdbcConnection.new
      c.call { |error| c.driver.database_new.call(pointerof(database), error) }.ok?.should be_true
      c.call { |error| c.driver.connection_new.call(pointerof(connection), error) }.ok?.should be_true
      c.call { |error| c.driver.connection_set_option.call(pointerof(connection), "key".to_unsafe, "value".to_unsafe, error) }.ok?.should be_true
      seen = [] of Hash(String, String)
      CountingDriver.on_connect = ->(options : Hash(String, String)) { seen << options; raise "unreachable server" if seen.size == 1 }
      c.call { |error| c.driver.connection_init.call(pointerof(connection), pointerof(database), error) }.ok?.should be_false
      c.message.should contain("unreachable server")
      c.call { |error| c.driver.connection_init.call(pointerof(connection), pointerof(database), error) }.ok?.should be_true
      seen.should eq([{"key" => "value"}, {"key" => "value"}])
      c.driver.connection_release.call(pointerof(connection), NO_ERROR)
      c.driver.database_release.call(pointerof(database), NO_ERROR)
    end
  end

  it "answers calls on released streams" do
    with_checked_pool do |pool|
      CountingDriver.pool = pool
      stream = ADBC::StreamBridge.export_batch_stream(CountingDriver.stream, pool)
      copy = stream
      stream.release.call(pointerof(stream))
      schema, array = Arrow::ArrowCABI::ArrowSchema.new, Arrow::ArrowCABI::ArrowArray.new
      copy.get_schema.call(pointerof(stream), pointerof(schema)).should eq(Errno::EINVAL.value)
      copy.get_next.call(pointerof(stream), pointerof(array)).should eq(Errno::EINVAL.value)
      copy.get_last_error.call(pointerof(stream)).null?.should be_true
      copy.release.call(pointerof(stream))
      expect_raises(ADBC::Error, "already been released") { ADBC::StreamBridge.import_batch_stream(pointerof(stream), pool) }
    end
  end

  it "keeps track of handles whatever the order of the calls" do
    with_c_program do |c, _|
      random = Random.new(7)
      databases = Pointer(ABI::CAdbcDatabase).malloc(2)
      databases.map!(2) { c.database }
      connections = Pointer(ABI::CAdbcConnection).malloc(3)
      statements = Pointer(ABI::CAdbcStatement).malloc(4)
      # Expected states: 0 is released, 1 allocated, 2 initialized
      database_states, connection_states, statement_states = [0] * 2, [0] * 3, [0] * 4
      queries = [false] * 4

      3000.times do
        d, n, s = random.rand(2), random.rand(3), random.rand(4)
        database, connection, statement = databases + d, connections + n, statements + s
        case random.rand(13)
        when 0
          c.call { |error| c.driver.database_new.call(database, error) }.ok?.should eq(database_states[d] == 0)
          database_states[d] = 2
        when 1
          c.call { |error| c.driver.database_release.call(database, error) }.ok?.should be_true if random.rand(4) == 0
          database_states[d] = 0 if database.value.private_data.null?
        when 2
          c.call { |error| c.driver.connection_new.call(connection, error) }.ok?.should eq(connection_states[n] == 0)
          connection_states[n] = 1 if connection_states[n] == 0
        when 3, 4
          connection_states[n] = 1 if connection_states[n] == 0 && c.driver.connection_new.call(connection, NO_ERROR) == 0
          expected = connection_states[n] == 1 && database_states[d] == 2
          c.call { |error| c.driver.connection_init.call(connection, database, error) }.ok?.should eq(expected)
          connection_states[n] = 2 if expected
        when 5
          next if random.rand(3) > 0
          c.call { |error| c.driver.connection_release.call(connection, error) }.ok?.should be_true
          connection_states[n] = 0
        when 6, 7
          expected = connection_states[n] == 2 && statement_states[s] == 0
          c.call { |error| c.driver.statement_new.call(connection, statement, error) }.ok?.should eq(expected)
          statement_states[s], queries[s] = 1, false if expected
        when 8
          c.call { |error| c.driver.statement_set_sql_query.call(statement, "SELECT 1".to_unsafe, error) }.ok?.should eq(statement_states[s] == 1)
          queries[s] ||= statement_states[s] == 1
        when 9, 10
          stream = Arrow::ArrowCABI::ArrowArrayStream.new
          expected = statement_states[s] == 1 && queries[s]
          c.call { |error| c.driver.statement_execute_query.call(statement, pointerof(stream), Pointer(Int64).null, error) }.ok?.should eq(expected)
          stream.release.pointer.null?.should eq(!expected)
          if expected
            array = Arrow::ArrowCABI::ArrowArray.new
            random.rand(3).times do
              stream.get_next.call(pointerof(stream), pointerof(array)).should eq(0)
              Arrow::CDataInterface.release_array(pointerof(array))
            end
            stream.release.call(pointerof(stream))
          end
        when 11
          bound = ADBC::StreamBridge.export_batch_stream(CountingDriver.stream, CountingDriver.pool)
          c.call { |error| c.driver.statement_bind_stream.call(statement, pointerof(bound), error) }.ok?.should eq(statement_states[s] == 1)
          bound.release.pointer.null?.should be_true
        else
          c.call { |error| c.driver.statement_release.call(statement, error) }.ok?.should be_true if random.rand(3) == 0
          statement_states[s] = 0 if statement.value.private_data.null?
        end
        live = {database_states, connection_states, statement_states}.sum(&.count(&.> 0))
        ADBC::AdbcDriverBridge.live_handles.should eq(live)
        CountingDriver.connections.should eq(connection_states.count(2))
      end

      4.times { |i| c.driver.statement_release.call(statements + i, NO_ERROR) }
      2.times { |i| c.driver.database_release.call(databases + i, NO_ERROR) }
      3.times { |i| c.driver.connection_release.call(connections + i, NO_ERROR) }
    end
  end
end
