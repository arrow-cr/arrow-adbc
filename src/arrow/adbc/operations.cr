require "sync"
require "arrow-flight"
require "./status"

module Arrow
  module ADBC
    # :nodoc:
    #
    # Operations of a connection or statement that are waiting for the server, or whose results are
    # being read, so that another fiber can cancel them.
    class Operations
      @mutex = Sync::Mutex.new
      @scopes = Set(Arrow::Flight::CallScope).new.compare_by_identity

      # Runs an operation which consists of the RPCs of the block, mapping its exceptions.
      def run(timeout : Time::Span? = nil, & : -> T) : T forall T
        scope = start
        begin
          scope.run(timeout) { yield }
        rescue ex
          raise Error.from_exception(ex)
        ensure
          finish(scope)
        end
      end

      # Runs an operation whose block starts a stream, which belongs to it until it is closed or
      # read completely. Each read may take up to `timeout`.
      def stream(timeout : Time::Span? = nil, & : Arrow::Flight::CallScope -> Arrow::BatchStream) : Arrow::BatchStream
        scope = start
        begin
          ResultStream.new(yield(scope), self, scope, timeout)
        rescue ex
          finish(scope)
          raise Error.from_exception(ex)
        end
      end

      # Cancels everything in progress.
      def cancel : Nil
        scopes = @mutex.synchronize { @scopes.to_a }
        raise Error.new(StatusCode::INVALID_STATE, "Nothing to cancel") if scopes.empty?
        scopes.each(&.cancel("cancelled by the application"))
      end

      private def start : Arrow::Flight::CallScope
        scope = Arrow::Flight::CallScope.new
        @mutex.synchronize { @scopes << scope }
        scope
      end

      protected def finish(scope : Arrow::Flight::CallScope) : Nil
        @mutex.synchronize { @scopes.delete(scope) }
      end

      # Result of an operation, with the exceptions of ADBC.
      private class ResultStream
        include Arrow::BatchStream

        getter schema : Arrow::Schema
        @ended = false

        def initialize(
          @stream : Arrow::BatchStream,
          @operations : Operations,
          @scope : Arrow::Flight::CallScope,
          @timeout : Time::Span?,
        )
          @schema = begin
            @scope.run(@timeout) { @stream.schema }
          rescue ex
            @stream.close
            raise ex
          end
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @ended
          batch = @scope.run(@timeout) { @stream.next_batch }
          finish unless batch
          batch
        rescue ex
          close
          raise Error.from_exception(ex)
        end

        def close : Nil
          @stream.close
        ensure
          finish
        end

        private def finish : Nil
          return if @ended
          @ended = true
          @operations.finish(@scope)
        end
      end
    end
  end
end
