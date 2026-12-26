require "base64"
require "uri"
require "openssl"
require "sync"
require "arrow-flight-sql"
require "./status"
require "./driver"
require "./flight_sql_connection"
require "./flight_sql_statement"

module Arrow
  module ADBC
    # Pure-Crystal ADBC 1.1.0 driver backed by Apache Arrow Flight SQL over HTTP/2 gRPC
    # (`Arrow::FlightSql::Client`).
    #
    # Supported database options:
    # - `"uri"`: e.g. `"grpc://127.0.0.1:8815"`, `"grpc+tcp://..."`, `"grpc+tls://..."`, `"http://..."`, `"https://..."`
    # - `"token"`: Bearer authentication token
    # - `"authorization"` / `"adbc.flight.sql.authorization_header"`: raw `Authorization` header value
    # - `"username"` / `"password"`: exchanged for a token in a handshake, or sent as Basic
    #   authentication if the server does not support handshakes
    # - `"adbc.flight.sql.rpc.call_header.<name>"`: custom gRPC call headers
    # - `"adbc.flight.sql.client_option.*"`: TLS (root and client certificates, verification),
    #   authority and message size, see `Options`
    # - `"adbc.flight.sql.rpc.timeout_seconds.*"`: `connect`, `query`, `update` and `fetch` timeouts,
    #   none except for `connect` by default
    #
    # Results are fetched from the locations their endpoints name.
    #
    # ```
    # driver = Arrow::ADBC::FlightSqlDriver.new
    # driver.open({"uri" => "grpc://127.0.0.1:8815", "token" => "secret"}) do |db|
    #   db.connect do |conn|
    #     schema, batches = conn.query("SELECT 1 AS n")
    #     batches.each(&.release)
    #   end
    # end
    # ```
    class FlightSqlDriver < Driver
      # Memory pool passed to opened databases and connections.
      getter pool : Arrow::MemoryPool

      # Creates a `FlightSqlDriver` using `pool`.
      def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
      end

      def new_database : FlightSqlDatabase
        FlightSqlDatabase.new(pool: @pool)
      end

      def open(options : Hash(String, String) = {} of String => String) : FlightSqlDatabase
        db = FlightSqlDatabase.new(pool: @pool)
        options.each { |k, v| db.set_option(k, v) }
        db.init!
        db
      end
    end

    # ADBC database handle storing Arrow Flight SQL connection configuration.
    class FlightSqlDatabase < Database
      # Memory pool used by connections opened from this database.
      getter pool : Arrow::MemoryPool
      # Configured string options on this database handle.
      getter options : Hash(String, String)

      @mutex = Sync::RWLock.new
      @host : String = "127.0.0.1"
      @port : Int32 = 8815
      @use_tls : Bool = false
      @auth_token : String? = nil
      @headers = {} of String => String
      @basic_login : {String, String}? = nil
      @tls_context : OpenSSL::SSL::Context::Client? = nil
      @timeouts = {} of String => Time::Span?
      @connect_timeout : Time::Span? = nil
      @max_message_bytes : Int32? = nil
      @initialized = false
      @closed = false

      # Creates an uninitialized `FlightSqlDatabase` using `pool`.
      def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
        @options = {} of String => String
      end

      def set_option(key : String, value : String) : Nil
        FlightSqlDatabase.check_option(key, value)
        @mutex.write do
          raise Error.new(StatusCode::INVALID_STATE, "Database is closed") if @closed
          @options[key] = value
        end
      end

      # Rejects options that would otherwise be ignored silently.
      protected def self.check_option(key : String, value : String) : Nil
        return unless key.starts_with?("adbc.")
        return if key.starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF) || KNOWN_OPTIONS.includes?(key)
        if key.in?("adbc.flight.sql.client_option.with_block", "adbc.flight.sql.rpc.with_cookie_middleware")
          # Connecting always waits for the server, and cookies are never kept
          return if Options.boolean(key, value) == key.ends_with?("block") || value == Options::OPTION_VALUE_DISABLED
        end
        raise Error.new(StatusCode::NOT_IMPLEMENTED, "Unknown database option #{key.inspect}")
      end

      private KNOWN_OPTIONS = {
        Options::FLIGHT_SQL_AUTH_HEADER, Options::FLIGHT_SQL_TLS_ROOT_CERTS, Options::FLIGHT_SQL_TLS_SKIP_VERIFY,
        Options::FLIGHT_SQL_TLS_OVERRIDE_HOSTNAME, Options::FLIGHT_SQL_MTLS_CERT_CHAIN,
        Options::FLIGHT_SQL_MTLS_PRIVATE_KEY, Options::FLIGHT_SQL_AUTHORITY, Options::FLIGHT_SQL_MAX_MESSAGE_SIZE,
        Options::FLIGHT_SQL_TIMEOUT_CONNECT, Options::FLIGHT_SQL_TIMEOUT_FETCH, Options::FLIGHT_SQL_TIMEOUT_QUERY,
        Options::FLIGHT_SQL_TIMEOUT_UPDATE,
      }

      # Leaves the options out, which contain credentials.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << '>'
      end

      # :ditto:
      def pretty_print(pp : PrettyPrint) : Nil
        pp.text(inspect)
      end

      def get_option(key : String) : String?
        @mutex.read { @options[key]? }
      end

      def init! : Nil
        @mutex.write do
          raise Error.new(StatusCode::INVALID_STATE, "Database is closed") if @closed
          uri_str = @options[Options::URI]?
          unless uri_str && !uri_str.empty?
            raise Error.new(StatusCode::INVALID_ARGUMENT, "FlightSqlDriver requires the 'uri' option")
          end

          @host, @port, @use_tls = parse_uri(uri_str)
          @auth_token = nil
          @basic_login = nil
          @headers.clear
          @tls_context = @use_tls ? build_tls_context : nil
          @timeouts = FlightSqlConnection::TIMEOUT_OPTIONS.to_h { |key| {key, @options[key]?.try { |value| Options.seconds(key, value) }} }
          @connect_timeout = @options[Options::FLIGHT_SQL_TIMEOUT_CONNECT]?.try { |value| Options.seconds(Options::FLIGHT_SQL_TIMEOUT_CONNECT, value) }
          @max_message_bytes = message_size_option

          if tok = @options[Options::TOKEN]?
            @auth_token = tok unless tok.empty?
          end
          if auth = @options[Options::FLIGHT_SQL_AUTH_HEADER]? || @options[Options::AUTHORIZATION]?
            unless auth.empty?
              if auth.starts_with?("Bearer ") || auth.starts_with?("bearer ")
                @auth_token = auth[7..]
              else
                @headers["authorization"] = auth
              end
            end
          end

          if (user = @options[Options::USERNAME]?) && !@auth_token && !@headers.has_key?("authorization")
            @basic_login = {user, @options[Options::PASSWORD]? || ""}
          end

          @options.each do |k, v|
            if k.starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF)
              hdr_name = k.lchop(Options::FLIGHT_SQL_CALL_HEADER_PREF).downcase
              @headers[hdr_name] = v unless hdr_name.empty?
            end
          end

          @initialized = true
        end
      end

      def connect(options : Hash(String, String) = {} of String => String) : FlightSqlConnection
        init! unless @mutex.read { @initialized }
        auth_token, headers, basic_login = @mutex.read do
          raise Error.new(StatusCode::INVALID_STATE, "Database is closed") if @closed
          {@auth_token, @headers.dup, @basic_login}
        end

        options.each do |k, v|
          case k
          when Options::TOKEN
            unless v.empty?
              headers.delete("authorization")
              auth_token = v
              basic_login = nil
            end
          when Options::FLIGHT_SQL_AUTH_HEADER, Options::AUTHORIZATION
            basic_login = nil
            if v.starts_with?("Bearer ") || v.starts_with?("bearer ")
              auth_token = v[7..]
            else
              auth_token = nil
              headers["authorization"] = v
            end
          else
            if k.starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF)
              hdr_name = k.lchop(Options::FLIGHT_SQL_CALL_HEADER_PREF).downcase
              headers[hdr_name] = v unless hdr_name.empty?
            end
          end
        end

        begin
          client = Arrow::FlightSql::Client.new(open_transport(auth_token, headers), @pool)
          begin
            basic_login.try { |(user, password)| log_in(client.flight_client, user, password) }
            conn = FlightSqlConnection.new(self, client, @timeouts)
            options.each { |k, v| conn.set_option(k, v) unless transport_option?(k) }
            conn
          rescue ex
            client.close
            raise ex
          end
        rescue ex
          raise Error.from_exception(ex)
        end
      end

      private def open_transport(auth_token : String?, headers : Hash(String, String)) : Arrow::Flight::FlightClient
        max_message_bytes = @max_message_bytes
        Arrow::Flight::FlightClient.connect(
          @host,
          @port,
          tls_context: @tls_context,
          auth_token: auth_token,
          headers: headers,
          connect_timeout: @connect_timeout || Arrow::Flight::FlightClient::DEFAULT_CONNECT_TIMEOUT,
          max_message_bytes: max_message_bytes || Arrow::Flight::H2Grpc::DEFAULT_MAX_MESSAGE_BYTES,
          max_decompressed_bytes: max_message_bytes || Arrow::Flight::H2Grpc::DEFAULT_MAX_DECOMPRESSED_BYTES,
          tls_hostname: get_option(Options::FLIGHT_SQL_TLS_OVERRIDE_HOSTNAME).presence,
          authority: get_option(Options::FLIGHT_SQL_AUTHORITY).presence,
        )
      end

      # Exchanges user name and password for a token. A server that issues none gets them with every
      # request.
      private def log_in(client : Arrow::Flight::FlightClient, user : String, password : String) : Nil
        begin
          return if client.authenticate_basic_token?(user, password)
        rescue ex : Arrow::Flight::RpcError
          raise ex unless ex.code == FlightSqlConnection::GRPC_UNIMPLEMENTED
        end
        client.use_authorization("Basic #{Base64.strict_encode("#{user}:#{password}")}")
      end

      # Options that take effect while connecting, but are not state of the connection.
      private def transport_option?(key : String) : Bool
        key.in?(Options::TOKEN, Options::FLIGHT_SQL_AUTH_HEADER, Options::AUTHORIZATION) ||
          key.starts_with?(Options::FLIGHT_SQL_CALL_HEADER_PREF)
      end

      private def build_tls_context : OpenSSL::SSL::Context::Client
        Arrow::Flight::TlsContext.client(
          root_certificates: @options[Options::FLIGHT_SQL_TLS_ROOT_CERTS]?.presence,
          certificate_chain: @options[Options::FLIGHT_SQL_MTLS_CERT_CHAIN]?.presence,
          private_key: @options[Options::FLIGHT_SQL_MTLS_PRIVATE_KEY]?.presence,
          verify: !Options.boolean(Options::FLIGHT_SQL_TLS_SKIP_VERIFY, @options[Options::FLIGHT_SQL_TLS_SKIP_VERIFY]? || "false"),
        )
      rescue ex : OpenSSL::Error | ArgumentError
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Invalid TLS options: #{ex.message}", cause: ex)
      end

      private def message_size_option : Int32?
        return nil unless value = @options[Options::FLIGHT_SQL_MAX_MESSAGE_SIZE]?.presence
        bytes = value.to_i?
        unless bytes && bytes > 0
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Option #{Options::FLIGHT_SQL_MAX_MESSAGE_SIZE} is not a size: #{value.inspect}")
        end
        bytes
      end

      def close : Nil
        @mutex.write { @closed = true }
      end

      # Returns `true` if this database handle has been closed.
      def closed? : Bool
        @mutex.read { @closed }
      end

      private def parse_uri(raw : String) : {String, Int32, Bool}
        normalized = raw.includes?("://") ? raw : "grpc://#{raw}"
        uri = URI.parse(normalized)
        scheme = (uri.scheme || "grpc").downcase
        use_tls = case scheme
                  when "grpc+tls", "https"
                    true
                  when "grpc", "grpc+tcp", "http"
                    false
                  else
                    raise Error.new(StatusCode::INVALID_ARGUMENT, "Unsupported Flight SQL URI scheme: #{scheme.inspect}")
                  end

        host = uri.hostname
        unless host && !host.empty?
          raise Error.new(StatusCode::INVALID_ARGUMENT, "Missing host in Flight SQL URI")
        end
        port = uri.port || (use_tls ? 443 : 8815)
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Port #{port} in Flight SQL URI is out of range") unless 1 <= port <= 65_535
        {host, port, use_tls}
      rescue ex : URI::Error | OverflowError
        # Without the URI, which may contain a password
        raise Error.new(StatusCode::INVALID_ARGUMENT, "Invalid Flight SQL URI: #{ex.message}")
      end
    end
  end
end
