require "arrow-ffi"
require "sync"
require "./adbc_h"
require "./c_stream_reader"
require "./foreign_calls"
require "./plain_strings"
require "./status"

module Arrow
  module ADBC
    # Zero-copy bridge between `Arrow::BatchStream` and the `ArrowArrayStream` of the Arrow C
    # Stream Interface.
    module StreamBridge
      extend self

      # What the C callbacks of an exported stream need beyond the stream itself.
      private class ExportState
        getter failure : Exception?
        @closed = Atomic(Bool).new(false)

        # Rest of a batch that had to be split
        @pending = [] of Arrow::RecordBatch

        def initialize(@stream : Arrow::BatchStream, @plain_strings : Bool)
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @closed.get
          if pending = @pending.shift?
            return pending
          end
          batch = begin
            @stream.next_batch
          rescue ex
            @failure = ex
            raise ex
          end
          if batch.nil?
            close
          elsif @plain_strings
            @pending = PlainStrings.split(batch)
            batch = @pending.shift
          end
          batch
        end

        # Closes the stream once, even if the consumer releases it before its end.
        def close : Nil
          return if @closed.swap(true)
          @pending.each(&.release)
          @pending.clear
          @stream.close
        end
      end

      # Private data of an exported stream.
      private struct ExportNode
        property stream : Arrow::ArrowCABI::ArrowArrayStream
        getter id : UInt64
        # Reason of the last failure, for `AdbcErrorFromArrayStream`.
        property error = AdbcCABI::CAdbcError.new
        property status = StatusCode::OK

        def initialize(@stream, @id)
        end
      end

      @@mutex = Sync::RWLock.new
      @@states = {} of UInt64 => ExportState
      @@next_id = Atomic(UInt64).new(1_u64)

      # Exports `stream` as an owned Arrow C Stream Interface `ArrowArrayStream`,
      # ensuring `stream.close` runs when the C stream is exhausted or released. It may be read
      # and released by any thread.
      #
      # Strings and binary data are exported as views, without copying them, unless
      # `plain_strings` asks for the `utf8` and `binary` types, which ADBC prescribes for metadata,
      # and which all consumers of results understand.
      def export_batch_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        *,
        plain_strings : Bool = false,
      ) : Arrow::ArrowCABI::ArrowArrayStream
        schema = stream.schema
        state = ExportState.new(stream, plain_strings)
        layout = plain_strings ? Arrow::CDataInterface::StringLayout::Offsets : Arrow::CDataInterface::StringLayout::Views
        inner = Arrow::CDataInterface.export_stream(schema, -> { state.next_batch }, pool, strings: layout)
        id = @@next_id.add(1_u64)
        @@mutex.write { @@states[id] = state }

        node = allocate(ExportNode.new(inner, id))
        exported = Arrow::ArrowCABI::ArrowArrayStream.new
        exported.private_data = node.as(Void*)
        exported.get_schema = GET_SCHEMA
        exported.get_next = GET_NEXT
        exported.get_last_error = GET_LAST_ERROR
        exported.release = RELEASE
        exported
      rescue ex
        stream.close
        raise ex
      end

      private GET_SCHEMA = ForeignCalls.callback(
        Int32, 5_i32, stream : Arrow::ArrowCABI::ArrowArrayStream*, out_schema : Arrow::ArrowCABI::ArrowSchema*
      ) do
        StreamBridge.schema(stream, out_schema)
      end

      private GET_NEXT = ForeignCalls.callback(
        Int32, 5_i32, stream : Arrow::ArrowCABI::ArrowArrayStream*, out_array : Arrow::ArrowCABI::ArrowArray*
      ) do
        StreamBridge.next_array(stream, out_array)
      end

      private GET_LAST_ERROR = ForeignCalls.callback(
        Pointer(LibC::Char), Pointer(LibC::Char).null, stream : Arrow::ArrowCABI::ArrowArrayStream*
      ) do
        inner = StreamBridge.inner(stream)
        inner.null? ? Pointer(LibC::Char).null : inner.value.get_last_error.call(inner)
      end

      private RELEASE = Proc(Arrow::ArrowCABI::ArrowArrayStream*, Void).new do |stream|
        released = ForeignCalls.callback(Int32, 0_i32, exported : Arrow::ArrowCABI::ArrowArrayStream*) do
          StreamBridge.release_exported(exported)
        end
        released.call(stream)
        nil
      end

      # :nodoc:
      def inner(stream : Arrow::ArrowCABI::ArrowArrayStream*) : Arrow::ArrowCABI::ArrowArrayStream*
        # `stream` is the first field of the node. Released streams have none.
        stream.value.private_data.as(Arrow::ArrowCABI::ArrowArrayStream*)
      end

      # :nodoc:
      def schema(stream : Arrow::ArrowCABI::ArrowArrayStream*, out_schema : Arrow::ArrowCABI::ArrowSchema*) : Int32
        inner = inner(stream)
        return Errno::EINVAL.value if inner.null?
        inner.value.get_schema.call(inner, out_schema)
      end

      # :nodoc:
      def next_array(stream : Arrow::ArrowCABI::ArrowArrayStream*, out_array : Arrow::ArrowCABI::ArrowArray*) : Int32
        inner = inner(stream)
        return Errno::EINVAL.value if inner.null?
        code = inner.value.get_next.call(inner, out_array)
        return 0 if code == 0
        node = stream.value.private_data.as(ExportNode*)
        state = @@mutex.read { @@states[node.value.id]? }
        return code unless failure = state.try(&.failure)
        error = node.value.error
        node.value.status = AdbcDriverBridge.set_exception(pointerof(error), failure)
        node.value.error = error
        errno_for(node.value.status).value
      rescue
        5_i32
      end

      private def errno_for(status : StatusCode) : Errno
        case status
        when .cancelled?       then Errno::ECANCELED
        when .timeout?         then Errno::ETIMEDOUT
        when .not_implemented? then Errno::ENOSYS
        when .invalid_argument?, .invalid_state?, .invalid_data?
          Errno::EINVAL
        when .unauthenticated?, .unauthorized? then Errno::EACCES
        else                                        Errno::EIO
        end
      end

      # :nodoc:
      def release_exported(stream : Arrow::ArrowCABI::ArrowArrayStream*) : Int32
        return 0_i32 if stream.null? || stream.value.private_data.null?
        node = stream.value.private_data.as(ExportNode*)
        stream.value.private_data = Pointer(Void).null
        stream.value.release = Proc(Arrow::ArrowCABI::ArrowArrayStream*, Void).new(Pointer(Void).null, Pointer(Void).null)
        begin
          state = @@mutex.write { @@states.delete(node.value.id) }
          state.try(&.close)
        rescue
          # The C interface has no way to report this
        end
        inner = node.as(Arrow::ArrowCABI::ArrowArrayStream*)
        inner.value.release.call(inner)
        error = node.value.error
        AdbcDriverBridge.release_c_error(pointerof(error))
        LibC.free(node.as(Void*))
        0_i32
      end

      # :nodoc:
      #
      # Reason why reading `stream`, if exported by this module, failed; valid until it is
      # read again or released. Callable from any thread.
      def error_from(stream : Arrow::ArrowCABI::ArrowArrayStream*, status : UInt8*) : AdbcCABI::CAdbcError*
        null = Pointer(AdbcCABI::CAdbcError).null
        return null if stream.null? || stream.value.release.pointer != RELEASE.pointer || stream.value.private_data.null?
        node = stream.value.private_data.as(ExportNode*)
        return null if node.value.status.ok?
        status.value = node.value.status.value unless status.null?
        (node.as(UInt8*) + offsetof(ExportNode, @error)).as(AdbcCABI::CAdbcError*)
      end

      # Moves the C stream at `source` into a lazily read `Arrow::BatchStream`, leaving `source`
      # released.
      #
      # If `source` was passed by a thread that Crystal did not create, its callbacks are run by
      # that thread, or by the one whose call reads or closes the stream later.
      def import_batch_stream(
        source : Arrow::ArrowCABI::ArrowArrayStream*,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : ArrowCStreamReader
        raise Error.new(StatusCode::INVALID_ARGUMENT, "The stream has already been released") if source.value.release.pointer.null?
        moved = source.value
        source.value.release = Proc(Arrow::ArrowCABI::ArrowArrayStream*, Void).new(Pointer(Void).null, Pointer(Void).null)
        source.value.private_data = Pointer(Void).null
        moved = CallerStream.wrap(moved) if ForeignCalls.foreign_caller?
        ArrowCStreamReader.new(moved, pool)
      end

      # :nodoc:
      def allocate(value : T) : T* forall T
        node = LibC.malloc(sizeof(T)).as(T*)
        raise Error.new(StatusCode::INTERNAL, "Out of memory") if node.null?
        node.value = value
        node
      end
    end

    # :nodoc:
    #
    # Wraps a C stream such that its callbacks run on the thread the calling fiber works for.
    module CallerStream
      private struct Next
        getter stream : Arrow::ArrowCABI::ArrowArrayStream*
        getter target : Void*
        property code = 0_i32
        property message = Pointer(LibC::Char).null

        def initialize(@stream, @target)
        end
      end

      def self.wrap(stream : Arrow::ArrowCABI::ArrowArrayStream) : Arrow::ArrowCABI::ArrowArrayStream
        wrapper = Arrow::ArrowCABI::ArrowArrayStream.new
        wrapper.private_data = StreamBridge.allocate(stream).as(Void*)
        wrapper.get_schema = ->(st : Arrow::ArrowCABI::ArrowArrayStream*, out_schema : Arrow::ArrowCABI::ArrowSchema*) {
          call = Next.new(StreamBridge.inner(st), out_schema.as(Void*))
          ForeignCalls.on_caller(->(raw : Void*, _unused : Void*) {
            request = raw.as(Next*)
            source = request.value.stream
            request.value.code = source.value.get_schema.call(source, request.value.target.as(Arrow::ArrowCABI::ArrowSchema*))
            nil
          }, pointerof(call).as(Void*))
          call.code == 0 && !CallerStream.wrap_schema(out_schema) ? 12_i32 : call.code
        }
        wrapper.get_next = ->(st : Arrow::ArrowCABI::ArrowArrayStream*, out_array : Arrow::ArrowCABI::ArrowArray*) {
          call = Next.new(StreamBridge.inner(st), out_array.as(Void*))
          ForeignCalls.on_caller(->(raw : Void*, _unused : Void*) {
            request = raw.as(Next*)
            source = request.value.stream
            request.value.code = source.value.get_next.call(source, request.value.target.as(Arrow::ArrowCABI::ArrowArray*))
            nil
          }, pointerof(call).as(Void*))
          call.code == 0 && !CallerStream.wrap_array(out_array) ? 12_i32 : call.code
        }
        wrapper.get_last_error = ->(st : Arrow::ArrowCABI::ArrowArrayStream*) {
          call = Next.new(StreamBridge.inner(st), Pointer(Void).null)
          ForeignCalls.on_caller(->(raw : Void*, _unused : Void*) {
            request = raw.as(Next*)
            source = request.value.stream
            request.value.message = source.value.get_last_error.call(source)
            nil
          }, pointerof(call).as(Void*))
          call.message
        }
        wrapper.release = ->(st : Arrow::ArrowCABI::ArrowArrayStream*) {
          source = StreamBridge.inner(st)
          st.value.release = Proc(Arrow::ArrowCABI::ArrowArrayStream*, Void).new(Pointer(Void).null, Pointer(Void).null)
          st.value.private_data = Pointer(Void).null
          ForeignCalls.on_caller(->(raw : Void*, _unused : Void*) {
            inner = raw.as(Arrow::ArrowCABI::ArrowArrayStream*)
            inner.value.release.call(inner)
            nil
          }, source.as(Void*))
          LibC.free(source.as(Void*))
          nil
        }
        wrapper
      end

      # Makes the release callback of `array` run on the caller's thread as well.
      def self.wrap_array(array : Arrow::ArrowCABI::ArrowArray*) : Bool
        return true if array.value.release.pointer.null?
        node = LibC.malloc(sizeof(Arrow::ArrowCABI::ArrowArray)).as(Arrow::ArrowCABI::ArrowArray*)
        if node.null?
          release_array(array)
          return false
        end
        node.value = array.value
        array.value.private_data = node.as(Void*)
        array.value.release = ->(wrapped : Arrow::ArrowCABI::ArrowArray*) {
          source = wrapped.value.private_data.as(Arrow::ArrowCABI::ArrowArray*)
          wrapped.value.private_data = Pointer(Void).null
          wrapped.value.release = Proc(Arrow::ArrowCABI::ArrowArray*, Void).new(Pointer(Void).null, Pointer(Void).null)
          CallerStream.release_array(source)
          LibC.free(source.as(Void*))
          nil
        }
        true
      end

      # Makes the release callback of `schema` run on the caller's thread as well.
      def self.wrap_schema(schema : Arrow::ArrowCABI::ArrowSchema*) : Bool
        return true if schema.value.release.pointer.null?
        node = LibC.malloc(sizeof(Arrow::ArrowCABI::ArrowSchema)).as(Arrow::ArrowCABI::ArrowSchema*)
        if node.null?
          release_schema(schema)
          return false
        end
        node.value = schema.value
        schema.value.private_data = node.as(Void*)
        schema.value.release = ->(wrapped : Arrow::ArrowCABI::ArrowSchema*) {
          source = wrapped.value.private_data.as(Arrow::ArrowCABI::ArrowSchema*)
          wrapped.value.private_data = Pointer(Void).null
          wrapped.value.release = Proc(Arrow::ArrowCABI::ArrowSchema*, Void).new(Pointer(Void).null, Pointer(Void).null)
          CallerStream.release_schema(source)
          LibC.free(source.as(Void*))
          nil
        }
        true
      end

      # Releases `array` on the caller's thread.
      def self.release_array(array : Arrow::ArrowCABI::ArrowArray*) : Nil
        ForeignCalls.on_caller(->(raw : Void*, _unused : Void*) {
          Arrow::CDataInterface.release_array(raw.as(Arrow::ArrowCABI::ArrowArray*))
          nil
        }, array.as(Void*))
      end

      # Releases `schema` on the caller's thread.
      def self.release_schema(schema : Arrow::ArrowCABI::ArrowSchema*) : Nil
        ForeignCalls.on_caller(->(raw : Void*, _unused : Void*) {
          Arrow::CDataInterface.release_schema(raw.as(Arrow::ArrowCABI::ArrowSchema*))
          nil
        }, schema.as(Void*))
      end
    end
  end
end
