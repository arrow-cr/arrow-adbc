require "c/pthread"
require "sync"

module Arrow
  module ADBC
    # :nodoc:
    lib LibForeignCalls
      fun usleep(microseconds : UInt32) : LibC::Int
    end

    # :nodoc:
    #
    # Lets threads that Crystal did not create call into Crystal.
    #
    # Such threads must not allocate, raise, or take a lock of the runtime: the garbage collector
    # does not know their stacks, and they have no fiber. They hand their calls to a fiber of a
    # context of its own instead, and wait. While waiting, a thread runs the C callbacks its call
    # needs, such as those of an `ArrowArrayStream` it passed: runtimes like Python's and Go's
    # expect to be called on the stack of a real thread, not on that of a fiber.
    module ForeignCalls
      # Function taking pointers to its arguments and to its result.
      alias Function = Proc(Void*, Void*, Nil)

      private enum State : Int32
        Running
        # The thread is asked to run `Job#callback`.
        Callback
        Done
      end

      # A call in progress, living on the stack of the thread that waits for it.
      private struct Job
        property mutex = LibC::PthreadMutexT.new
        property condition = LibC::PthreadCondT.new
        property state = State::Running
        property function : Function
        property arguments : Void*
        property result : Void*
        property callback : Function
        property callback_arguments : Void*
        # `Channel(Nil)` the fiber waits on during `callback`; it is referenced by that fiber.
        property callback_done : Void* = Pointer(Void).null

        def initialize(@function, @arguments, @result)
          @callback = @function
          @callback_arguments = @arguments
        end

        def self.mutex(job : Pointer(Job)) : LibC::PthreadMutexT*
          (job.as(UInt8*) + offsetof(Job, @mutex)).as(LibC::PthreadMutexT*)
        end

        def self.condition(job : Pointer(Job)) : LibC::PthreadCondT*
          (job.as(UInt8*) + offsetof(Job, @condition)).as(LibC::PthreadCondT*)
        end
      end

      # Marks the address of a job whose callback has returned.
      private CALLBACK_DONE = 1_u64
      private MAX_THREADS   =     8

      # Read by foreign threads, hence no lazily initialized variables.
      @@writer_fd = -1
      @@start_mutex = Sync::Mutex.new
      @@started = false
      @@callers_mutex = Sync::RWLock.new
      @@callers = {} of Fiber => Pointer(Job)

      # Whether the calling thread must use `.run`.
      @[AlwaysInline]
      def self.foreign_thread? : Bool
        Thread.current?.nil?
      end

      # Starts accepting calls.
      def self.start : Nil
        @@start_mutex.synchronize do
          return if @@started
          reader, writer = IO.pipe(read_blocking: false, write_blocking: true)
          # Not to be closed by a finalizer
          @@pipe = {reader, writer}
          context = Fiber::ExecutionContext::Parallel.new("adbc-foreign-calls", maximum: MAX_THREADS)
          context.spawn(name: "adbc-dispatcher") { dispatch(reader, context) }
          @@writer_fd = writer.fd
          @@started = true
        end
      end

      @@pipe : {IO::FileDescriptor, IO::FileDescriptor}?

      private def self.dispatch(reader : IO::FileDescriptor, context : Fiber::ExecutionContext::Parallel) : Nil
        while address = reader.read_bytes(UInt64)
          job = Pointer(Job).new(address & ~CALLBACK_DONE)
          if address & CALLBACK_DONE == 0
            start_job(job, context)
          else
            job.value.callback_done.as(Channel(Nil)).send(nil)
          end
        end
      end

      private def self.start_job(job : Pointer(Job), context : Fiber::ExecutionContext::Parallel) : Nil
        context.spawn(name: "adbc-call") do
          fiber = Fiber.current
          @@callers_mutex.write { @@callers[fiber] = job }
          begin
            job.value.function.call(job.value.arguments, job.value.result)
          ensure
            @@callers_mutex.write { @@callers.delete(fiber) }
            signal(job, State::Done)
          end
        end
      end

      private def self.signal(job : Pointer(Job), state : State) : Nil
        mutex = Job.mutex(job)
        LibC.pthread_mutex_lock(mutex)
        job.value.state = state
        # The job may be gone as soon as the mutex is unlocked
        LibC.pthread_cond_signal(Job.condition(job))
        LibC.pthread_mutex_unlock(mutex)
      end

      # Runs `function` on behalf of the calling foreign thread. Returns `false` if no calls are
      # accepted. Neither allocates nor raises.
      def self.run(function : Function, arguments : Void*, result : Void*) : Bool
        return false if @@writer_fd < 0
        job = Job.new(function, arguments, result)
        pointer = pointerof(job)
        mutex = Job.mutex(pointer)
        condition = Job.condition(pointer)
        LibC.pthread_mutex_init(mutex, nil)
        LibC.pthread_cond_init(condition, nil)
        post(pointer.address)
        LibC.pthread_mutex_lock(mutex)
        until pointer.value.state.done?
          if pointer.value.state.callback?
            pointer.value.state = State::Running
            LibC.pthread_mutex_unlock(mutex)
            pointer.value.callback.call(pointer.value.callback_arguments, Pointer(Void).null)
            post(pointer.address | CALLBACK_DONE)
            LibC.pthread_mutex_lock(mutex)
          else
            LibC.pthread_cond_wait(condition, mutex)
          end
        end
        LibC.pthread_mutex_unlock(mutex)
        LibC.pthread_cond_destroy(condition)
        LibC.pthread_mutex_destroy(mutex)
        true
      end

      private def self.post(message : UInt64) : Nil
        # Writes this small are atomic
        until LibC.write(@@writer_fd, pointerof(message).as(Void*), sizeof(UInt64)) == sizeof(UInt64)
          LibForeignCalls.usleep(100)
        end
      end

      # Whether the current fiber works for a foreign thread.
      def self.foreign_caller? : Bool
        !caller_job.nil?
      end

      private def self.caller_job : Pointer(Job)?
        @@callers_mutex.read { @@callers[Fiber.current]? }
      end

      # Runs `callback` on the thread the current fiber works for, or right here if it works for
      # none. The second argument of `callback` is unused.
      def self.on_caller(callback : Function, arguments : Void*) : Nil
        unless job = caller_job
          callback.call(arguments, Pointer(Void).null)
          return
        end
        done = Channel(Nil).new(1)
        job.value.callback = callback
        job.value.callback_arguments = arguments
        job.value.callback_done = done.as(Void*)
        signal(job, State::Callback)
        done.receive
      end

      # Defines a C callback that evaluates `body` with `parameters`, on any thread. It returns
      # `failure` if that is impossible.
      macro callback(return_type, failure, *parameters, &body)
        ->({% for parameter in parameters %} {{parameter}}, {% end %}) {
          # The parameters of this function hide those of the callback: a closure would have to be
          # allocated, which foreign threads must not do
          %body = ->({% for parameter in parameters %} {{parameter}}, {% end %}) { {{body.body}} }
          if Arrow::ADBC::ForeignCalls.foreign_thread?
            %arguments = { %body, {% for parameter in parameters %} {{parameter.var}}, {% end %} }
            %result = {{failure}}
            Arrow::ADBC::ForeignCalls.run(->(%raw : Void*, %out : Void*) {
              %call = %raw.as(Tuple(
                Proc({% for parameter in parameters %} {{parameter.type}}, {% end %} {{return_type}}),
                {% for parameter in parameters %} {{parameter.type}}, {% end %}
              )*).value
              %out.as({{return_type}}*).value = %call[0].call({% for parameter, index in parameters %} %call[{{index + 1}}], {% end %})
              nil
            }, pointerof(%arguments).as(Void*), pointerof(%result).as(Void*))
            %result
          else
            %body.call({% for parameter in parameters %} {{parameter.var}}, {% end %})
          end
        }
      end
    end
  end
end
