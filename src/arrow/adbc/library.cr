require "./c_abi"
require "./foreign_calls"

# C ABI entry points matching `AdbcDriverInitFunc` (`adbc.h` 1.1.0), compiled with
# `-Darrow_adbc_export`.
#
# In a shared library built with `-Dwithout_main` as well (see `scripts/build_driver.sh`), the first
# call starts the Crystal runtime on a thread of its own. The program compiled into the library runs
# there before the driver is used, so it can register another default driver.
{% if flag?(:arrow_adbc_export) %}
  require "c/dlfcn"
  require "c/fcntl"
  require "c/pthread"
  require "c/signal"

  module Arrow
    module ADBC
      # :nodoc:
      lib LibDriverLibrary
        {% if flag?(:darwin) %}
          RTLD_NOLOAD   =   0x10
          RTLD_NODELETE =   0x80
        {% else %}
          RTLD_NOLOAD   =    0x4
          RTLD_NODELETE = 0x1000
        {% end %}

        fun pthread_attr_init(attr : LibC::PthreadAttrT*) : LibC::Int
        fun pthread_attr_destroy(attr : LibC::PthreadAttrT*) : LibC::Int
        fun pthread_attr_setstacksize(attr : LibC::PthreadAttrT*, size : LibC::SizeT) : LibC::Int
        {% unless flag?(:darwin) %}
          $gc_stackbottom = GC_stackbottom : Void*
          fun gc_get_stack_base = GC_get_stack_base(base : LibGC::StackBase*) : LibC::Int
          fun gc_set_suspend_signal = GC_set_suspend_signal(signal : LibC::Int)
          fun gc_set_thr_restart_signal = GC_set_thr_restart_signal(signal : LibC::Int)
        {% end %}
      end

      # :nodoc:
      #
      # Runs Crystal inside a process whose `main` belongs to somebody else.
      #
      # Until the runtime is up, the methods of this module must not allocate, raise, or use class
      # variables and constants with an initializer other than a literal.
      module DriverLibrary
        private NEW      = 0
        private STARTING = 1
        private READY    = 2
        private FAILED   = 3

        private STACK_SIZE = 8_388_608

        @@state = 0
        # Signals by which the garbage collector stops and restarts threads, except on macOS
        @@suspend_signal = 0
        @@restart_signal = 0

        # Entry point for the calling thread, which may be any.
        def self.init(version : Int32, driver : Void*, error : AdbcCABI::CAdbcError*) : UInt8
          {% if flag?(:without_main) %}
            return StatusCode::INTERNAL.value unless start
          {% end %}
          entry = ForeignCalls.callback(
            UInt8, StatusCode::INTERNAL.value,
            version : Int32, driver : Pointer(Void), error : Pointer(AdbcCABI::CAdbcError)
          ) do
            AdbcDriverBridge.init_driver(version, driver, error).value
          end
          entry.call(version, driver, error)
        end

        # Starts the runtime once, and waits until it is ready.
        private def self.start : Bool
          state = pointerof(@@state)
          current = Atomic::Ops.load(state, :acquire, true)
          if current == NEW
            _, won = Atomic::Ops.cmpxchg(state, NEW, STARTING, :acquire_release, :acquire)
            Atomic::Ops.store(state, FAILED, :release, true) if won && !boot
          end
          while (current = Atomic::Ops.load(state, :acquire, true)) == STARTING
            LibForeignCalls.usleep(100)
          end
          current == READY
        end

        private def self.boot : Bool
          pin_library
          attributes = uninitialized LibC::PthreadAttrT
          return false unless LibDriverLibrary.pthread_attr_init(pointerof(attributes)) == 0
          LibDriverLibrary.pthread_attr_setstacksize(pointerof(attributes), STACK_SIZE)

          # The threads of the runtime leave signals to those of the application, except for faults
          # and what the garbage collector uses. In particular they get EPIPE instead of SIGPIPE.
          mask = uninitialized LibC::SigsetT
          previous = uninitialized LibC::SigsetT
          LibC.sigfillset(pointerof(mask))
          {% for signal in %w[SEGV BUS ILL FPE TRAP ABRT SYS] %}
            LibC.sigdelset(pointerof(mask), LibC::SIG{{signal.id}})
          {% end %}
          {% unless flag?(:darwin) %}
            @@suspend_signal = unused_signal(LAST_SIGNAL, LibC::SIGPWR)
            @@restart_signal = unused_signal(@@suspend_signal - 1, LibC::SIGXCPU)
            LibC.sigdelset(pointerof(mask), @@suspend_signal)
            LibC.sigdelset(pointerof(mask), @@restart_signal)
          {% end %}
          # A new thread inherits the mask
          LibC.pthread_sigmask(LibC::SIG_SETMASK, pointerof(mask), pointerof(previous))
          result = LibC.pthread_create(out thread, pointerof(attributes), ->(argument : Void*) {
            DriverLibrary.run_runtime
            argument
          }, Pointer(Void).null)
          LibC.pthread_sigmask(LibC::SIG_SETMASK, pointerof(previous), Pointer(LibC::SigsetT).null)
          LibDriverLibrary.pthread_attr_destroy(pointerof(attributes))
          return false unless result == 0
          LibC.pthread_detach(thread)
          true
        end

        {% unless flag?(:darwin) %}
          # Range of the real-time signals that no C library uses itself
          private FIRST_SIGNAL = 35
          private LAST_SIGNAL  = 64

          # Returns the last signal up to `from` that has no handler, or `default`.
          #
          # An application with a garbage collector of the same kind, such as another Crystal
          # program, already has handlers for the default signals, which must remain.
          private def self.unused_signal(from : Int32, default : Int32) : Int32
            signal = from
            while signal >= FIRST_SIGNAL
              action = uninitialized LibC::Sigaction
              if LibC.sigaction(signal, Pointer(LibC::Sigaction).null, pointerof(action)) == 0 && action.sa_sigaction.pointer.null?
                return signal
              end
              signal -= 1
            end
            default
          end
        {% end %}

        # The threads of the runtime execute code of the library as long as the process exists.
        private def self.pin_library : Nil
          info = uninitialized LibC::DlInfo
          code = ->DriverLibrary.run_runtime
          return if LibC.dladdr(code.pointer, pointerof(info)) == 0
          LibC.dlopen(info.dli_fname, 2 | LibDriverLibrary::RTLD_NOLOAD | LibDriverLibrary::RTLD_NODELETE)
        end

        # :nodoc:
        def self.run_runtime : Nil
          {% unless flag?(:darwin) %}
            # The garbage collector would look for the stack of the process's first thread
            base = uninitialized LibGC::StackBase
            if LibDriverLibrary.gc_get_stack_base(pointerof(base)) == 0
              LibDriverLibrary.gc_stackbottom = base.mem_base
            end
            LibDriverLibrary.gc_set_suspend_signal(@@suspend_signal)
            LibDriverLibrary.gc_set_thr_restart_signal(@@restart_signal)
          {% end %}

          # The runtime installs handlers for these, but the application's have to stay
          {% begin %}
            {% signals = %w[PIPE CHLD SEGV BUS] %}
            {% for signal in signals %}
              {{signal.downcase.id}} = uninitialized LibC::Sigaction
              LibC.sigaction(Signal::{{signal.id}}, Pointer(LibC::Sigaction).null, pointerof({{signal.downcase.id}}))
            {% end %}

            # Nor should the standard streams become non-blocking for the application
            stdio_flags = uninitialized LibC::Int[3]
            3.times { |fd| stdio_flags.to_unsafe[fd] = LibC.fcntl(fd, LibC::F_GETFL) }

            name = uninitialized UInt8[12]
            {% for char, index in "arrow-adbc".chars %}
              name.to_unsafe[{{index}}] = {{char}}.ord.to_u8!
            {% end %}
            name.to_unsafe[10] = 0_u8
            arguments = uninitialized UInt8*[2]
            arguments.to_unsafe[0] = name.to_unsafe
            arguments.to_unsafe[1] = Pointer(UInt8).null

            Crystal.main do
              Crystal.main_user_code(1, arguments.to_unsafe)
              {% for signal in signals %}
                LibC.sigaction(Signal::{{signal.id}}, pointerof({{signal.downcase.id}}), nil)
              {% end %}
              3.times { |fd| LibC.fcntl(fd, LibC::F_SETFL, stdio_flags.to_unsafe[fd]) if stdio_flags.to_unsafe[fd] != -1 }
              serve
            end
          {% end %}
          Atomic::Ops.store(pointerof(@@state), FAILED, :release, true)
        end

        private def self.serve : Nil
          ForeignCalls.start
          Atomic::Ops.store(pointerof(@@state), READY, :release, true)
          loop do
            sleep 1.second
            ArrowCStreamReader.release_abandoned
            Arrow::CDataInterface.live_export_pins
          end
        end
      end
    end
  end

  fun adbc_driver_init = AdbcDriverInit(version : Int32, driver : Void*, error : Arrow::ADBC::AdbcCABI::CAdbcError*) : UInt8
    Arrow::ADBC::DriverLibrary.init(version, driver, error)
  end

  fun arrow_adbc_driver_init(version : Int32, driver : Void*, error : Arrow::ADBC::AdbcCABI::CAdbcError*) : UInt8
    Arrow::ADBC::DriverLibrary.init(version, driver, error)
  end
{% end %}
