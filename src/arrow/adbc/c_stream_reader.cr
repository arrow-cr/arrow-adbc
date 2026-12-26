require "arrow-ffi"
require "./adbc_h"
require "./status"

module Arrow
  module ADBC
    # Pull-based `Arrow::BatchStream` wrapping an owned Arrow C Stream
    # Interface `ArrowArrayStream`. Streams batches lazily via `CDataInterface`.
    #
    # The C stream is released when the reader reaches its end or is closed. If a reader is
    # dropped without either, the C stream is released later, by the next use of an
    # `ArrowCStreamReader` or by `.release_abandoned`.
    class ArrowCStreamReader
      include Arrow::BatchStream

      # `AdbcErrorFromArrayStream` of the driver a stream comes from.
      alias ErrorSource = Arrow::ArrowCABI::ArrowArrayStream*, UInt8* -> AdbcCABI::CAdbcError*

      # C stream outside of the GC heap, which remains valid after its reader was collected.
      private struct Node
        property stream : Arrow::ArrowCABI::ArrowArrayStream
        # Address of the next abandoned node.
        property next_address = 0_u64

        def initialize(@stream)
        end

        def self.stream(node : Pointer(Node)) : Arrow::ArrowCABI::ArrowArrayStream*
          (node.as(UInt8*) + offsetof(Node, @stream)).as(Arrow::ArrowCABI::ArrowArrayStream*)
        end
      end

      # Address of the newest node whose reader was collected, or 0.
      @@abandoned = Atomic(UInt64).new(0_u64)

      # Imported `Arrow::Schema` of the C stream.
      getter schema : Arrow::Schema

      @node : Pointer(Node)
      @stream : Arrow::ArrowCABI::ArrowArrayStream*
      @closed = Atomic(Bool).new(false)

      # Takes ownership of `c_stream`, imports its schema, and decodes batches into `pool`.
      # `error_source` provides the status of failed reads.
      def initialize(
        c_stream : Arrow::ArrowCABI::ArrowArrayStream,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @error_source : ErrorSource? = nil,
      )
        @node = LibC.malloc(sizeof(Node)).as(Node*)
        if @node.null?
          Arrow::CDataInterface.release_stream(pointerof(c_stream))
          raise Error.new(StatusCode::INTERNAL, "Out of memory")
        end
        @node.value = Node.new(c_stream)
        @stream = Node.stream(@node)
        ArrowCStreamReader.release_abandoned
        @schema = begin
          Arrow::CDataInterface.import_stream_schema(@stream)
        rescue ex
          error = read_error(ex)
          close
          raise error
        end
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed.get

        begin
          batch = Arrow::CDataInterface.import_stream_next(@stream, @schema, @pool)
          close unless batch
          batch
        rescue ex
          error = read_error(ex)
          close
          raise error
        end
      end

      def close : Nil
        return if @closed.swap(true)
        ArrowCStreamReader.release_node(@node)
      end

      # Releases the C streams of readers that were garbage-collected without having been closed,
      # and returns their number.
      def self.release_abandoned : Int32
        return 0 if @@abandoned.get(:relaxed) == 0
        address = @@abandoned.swap(0_u64)
        count = 0
        while address != 0
          node = Pointer(Node).new(address)
          address = node.value.next_address
          release_node(node)
          count += 1
        end
        count
      end

      protected def self.release_node(node : Pointer(Node)) : Nil
        Arrow::CDataInterface.release_stream(Node.stream(node))
      ensure
        LibC.free(node.as(Void*))
      end

      # Releasing a stream may take locks the interrupted fiber holds, or wait for the network,
      # neither of which a finalizer can do. It only puts the stream on a list instead.
      def finalize
        return if @closed.swap(true) || @node.null?
        head = @@abandoned.get
        loop do
          @node.value.next_address = head
          head, stored = @@abandoned.compare_and_set(head, @node.address)
          break if stored
        end
      end

      private def read_error(ex : Exception) : Error
        status = StatusCode::INTERNAL.value
        if (source = @error_source) && !(error = source.call(@stream, pointerof(status))).null?
          message = error.value.message.null? ? ex.message : String.new(error.value.message)
          code = StatusCode.from_value?(status) || StatusCode::UNKNOWN
          return Error.new(code, message || code.to_s, error.value.vendor_code, error.value.sqlstate, cause: ex)
        end
        Error.from_exception(ex)
      end
    end
  end
end
