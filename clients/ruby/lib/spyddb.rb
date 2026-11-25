# The official Ruby driver for SpydDB.
#
# Speaks SpydWire v2 (SPD2 canonical big-endian binary fast path) with
# transparent SPD1 JSON fallback, OpenSSL TLS 1.2+ with CA & hostname
# verification, prepared statements, and interactive transactions.

require "socket"
require "openssl"
require "json"
require "date"
require "uri"
require "ipaddr"

module SpydDB
  # What a statement or a connection reported.
  class Error < StandardError; end

  # One cell of a result.
  class Value
    attr_reader :kind, :text

    def initialize(kind, text)
      @kind = kind
      @text = text
    end

    def null?
      @kind == "Null" || @text.nil?
    end

    def to_s
      @text.to_s
    end

    def to_i
      return nil if null? || @text !~ /\A-?\d+\z/

      Integer(@text, 10)
    end

    def to_f
      return nil if null? || !%w[F32 F64].include?(@kind)

      @text.to_f
    end

    def to_bool
      return nil unless @kind == "Bool"

      @text == "true"
    end

    def to_time
      return nil unless @kind == "Timestamp" && !null?

      micros = Integer(@text, 10)
      Time.at(micros / 1_000_000, micros % 1_000_000, :usec).utc
    end
  end

  PreparedStatement = Struct.new(:id, :read_only, :columns, :sql)

  # One row, addressed by position or by column name.
  class Row
    def initialize(values, by_name)
      @values = values
      @by_name = by_name
    end

    def [](key)
      case key
      when Integer then @values.fetch(key, Value.new("Null", nil))
      else
        index = @by_name[key]
        index.nil? ? Value.new("Null", nil) : @values.fetch(index, Value.new("Null", nil))
      end
    end

    def size
      @values.size
    end

    def to_a
      @values
    end
  end

  # A result: the rows, the columns they were read with, and the affected count.
  class Result
    include Enumerable

    attr_reader :column_names, :column_types, :affected

    def initialize(column_names, column_types, rows, affected)
      @column_names = column_names
      @column_types = column_types
      @rows = rows
      @affected = affected
    end

    def each(&block)
      @rows.each(&block)
    end

    def [](index)
      @rows[index]
    end

    def size
      @rows.size
    end
    alias length size

    def empty?
      @rows.empty?
    end

    def first
      @rows.first
    end

    def scalar
      @rows.first&.[](0)
    end
  end

  # One connection.
  class Client
    DEFAULT_PORT = 5433
    DEFAULT_MAX_FRAME = 64 * 1024 * 1024
    MAX_BINARY_DEPTH = 32
    MAX_DECIMAL_SCALE = 38

    REQ_AUTH = 0x01
    REQ_AUTH_PASS = 0x02
    REQ_PING = 0x10
    REQ_CANCEL = 0x11
    REQ_QUERY = 0x12
    REQ_PREPARE = 0x13
    REQ_EXEC_PREPARED = 0x14
    REQ_CLOSE_PREPARED = 0x15
    REQ_USE_DB = 0x16
    REQ_BEGIN_TX = 0x17
    REQ_COMMIT_TX = 0x18
    REQ_ROLLBACK_TX = 0x19

    RESP_AUTHENTICATED = 0x81
    RESP_SCRAM_CHALLENGE = 0x82
    RESP_SCRAM_AUTHENTICATED = 0x83
    RESP_PONG = 0x84
    RESP_CANCELLED = 0x85
    RESP_ERROR = 0x86
    RESP_RESULT = 0x87
    RESP_STMT_PREPARED = 0x88
    RESP_STMT_CLOSED = 0x89
    RESP_DB_SELECTED = 0x8A
    RESP_TX_STATE = 0x8B

    VAL_NULL = 0x00
    VAL_BOOL = 0x01
    VAL_U8 = 0x02
    VAL_U16 = 0x03
    VAL_U32 = 0x04
    VAL_U64 = 0x05
    VAL_I8 = 0x06
    VAL_I16 = 0x07
    VAL_I32 = 0x08
    VAL_I64 = 0x09
    VAL_F32 = 0x0A
    VAL_F64 = 0x0B
    VAL_DECIMAL = 0x0C
    VAL_STRING = 0x0D
    VAL_TEXT = 0x0E
    VAL_BYTES = 0x0F
    VAL_TIMESTAMP = 0x10
    VAL_DATE = 0x11
    VAL_UUID = 0x12
    VAL_JSON = 0x13
    VAL_VECTOR = 0x14
    VAL_GEO_POINT = 0x15
    VAL_ENUM = 0x16
    VAL_ARRAY = 0x17
    VAL_JSON_FALLBACK = 0x18

    attr_reader :dsn, :broken

    def initialize(dsn, timeout: 30, max_frame_bytes: DEFAULT_MAX_FRAME)
      @dsn = dsn
      @timeout = timeout
      @max_frame = max_frame_bytes
      @next_id = 1
      @read_buf = +""
      @broken = false
      connect
    end

    def close
      @socket&.close unless @socket&.closed?
      @socket = nil
      @tcp_socket&.close unless @tcp_socket&.closed?
      @tcp_socket = nil
    end

    def to_s
      "#<SpydDB::Client #{@dsn}>"
    end

    def query(sql, parameters = [])
      payload = +""
      payload << REQ_QUERY
      payload << [next_id].pack("Q>")
      pack_str(payload, sql)
      payload << [parameters.size].pack("N")
      parameters.each { |v| pack_binary_value(payload, v) }

      response = exchange_binary(payload)
      raise Error, response["message"] || "the statement failed" if response["type"] == "error"

      response["result"]
    end

    def execute(sql, parameters = [])
      query(sql, parameters).affected
    end

    def prepare(sql)
      payload = +""
      payload << REQ_PREPARE
      payload << [next_id].pack("Q>")
      pack_str(payload, sql)
      response = exchange_binary(payload)
      raise Error, response["message"] || "prepare failed" if response["type"] == "error"

      PreparedStatement.new(response["statement_id"], response["read_only"], response["columns"], sql)
    end

    def query_prepared(stmt, parameters = [])
      payload = +""
      payload << REQ_EXEC_PREPARED
      payload << [next_id].pack("Q>")
      payload << [stmt.id].pack("Q>")
      payload << [parameters.size].pack("N")
      parameters.each { |v| pack_binary_value(payload, v) }
      response = exchange_binary(payload)
      raise Error, response["message"] || "execute_prepared failed" if response["type"] == "error"

      response["result"]
    end

    def execute_prepared(stmt, parameters = [])
      query_prepared(stmt, parameters).affected
    end

    def close_prepared(stmt)
      payload = +""
      payload << REQ_CLOSE_PREPARED
      payload << [next_id].pack("Q>")
      payload << [stmt.id].pack("Q>")
      response = exchange_binary(payload)
      raise Error, response["message"] || "close_prepared failed" if response["type"] == "error"

      response["closed"] == true
    end

    def use_database(database)
      payload = +""
      payload << REQ_USE_DB
      payload << [next_id].pack("Q>")
      pack_str(payload, database)
      response = exchange_binary(payload)
      raise Error, response["message"] || "use_database failed" if response["type"] == "error"

      response["database"]
    end

    def begin
      tx_cmd(REQ_BEGIN_TX, 1)
    end

    def commit
      tx_cmd(REQ_COMMIT_TX, 2)
    end

    def rollback
      tx_cmd(REQ_ROLLBACK_TX, 3)
    end

    def transaction
      self.begin
      result = yield
      commit
      result
    rescue Exception
      begin
        rollback
      rescue StandardError
        nil
      end
      raise
    end

    def ping
      response = exchange_binary([REQ_PING].pack("C"))
      raise Error, "ping answered #{response['type']}" unless response["type"] == "pong"

      true
    end

    def cancel(id)
      response = exchange_binary([REQ_CANCEL, id].pack("CQ>"))
      response["found"] == true
    end

    def self.parse_dsn(dsn)
      text = if dsn.start_with?("spyddb://")
               dsn.sub(/\Aspyddb:\/\//, "")
             else
               dsn.sub(/\Aspydwire:\/\//, "")
             end
      options = {
        host: "127.0.0.1",
        port: DEFAULT_PORT,
        user: "",
        password: "",
        database: "",
        tls: false,
        ca: nil,
        server_name: nil,
        timeout: nil,
      }
      endpoint, query_str = text.split("?", 2)
      before_slash = endpoint.split("/", 2).first || ""
      at = before_slash.rindex("@")
      authority = endpoint
      if at
        credentials = endpoint[0...at]
        authority = endpoint[(at + 1)..]
        colon = credentials.index(":")
        if colon
          options[:user] = URI.decode_www_form_component(credentials[0...colon])
          options[:password] = URI.decode_www_form_component(credentials[(colon + 1)..])
        else
          options[:password] = URI.decode_www_form_component(credentials)
        end
      end
      slash = authority.index("/")
      if slash
        options[:database] = URI.decode_www_form_component(authority[(slash + 1)..])
        authority = authority[0...slash]
      end
      if authority.start_with?("[")
        rbracket = authority.index("]")
        raise Error, "invalid IPv6 host in DSN" if rbracket.nil?

        options[:host] = authority[1...rbracket]
        if authority[rbracket + 1] == ":"
          options[:port] = authority[(rbracket + 2)..].to_i
        end
      else
        colon = authority.rindex(":")
        if colon
          options[:host] = authority[0...colon]
          options[:port] = authority[(colon + 1)..].to_i
        elsif !authority.empty?
          options[:host] = authority
        end
      end
      options[:port] = DEFAULT_PORT if options[:port] <= 0

      explicit_tls_false = false
      if query_str && !query_str.empty?
        query_str.split("&").each do |pair|
          next if pair.empty?

          k, v = pair.split("=", 2)
          raise Error, "malformed DSN option #{pair}" if k.nil? || v.nil?

          key = URI.decode_www_form_component(k)
          val = URI.decode_www_form_component(v)
          case key
          when "tls"
            case val.downcase
            when "true", "1", "yes", "require" then options[:tls] = true
            when "false", "0", "no"
              explicit_tls_false = true
              options[:tls] = false
            else
              raise Error, "invalid tls value #{val}"
            end
          when "ca", "ca_cert"
            raise Error, "ca cannot be empty" if val.empty?

            options[:ca] = val
            options[:tls] = true
          when "server_name"
            raise Error, "server_name cannot be empty" if val.empty?

            options[:server_name] = val
          when "token"
            options[:user] = ""
            options[:password] = val
          when "user"
            options[:user] = val
          when "password"
            options[:password] = val
          when "timeout"
            options[:timeout] = Float(val)
          else
            raise Error, "unknown DSN query option #{key}"
          end
        end
      end
      if explicit_tls_false && (options[:ca] || options[:server_name])
        raise Error, "cannot set ca or server_name when tls=false"
      end
      options
    end

    # Fixed JSON null bug (`"Null"`, never `{"Null" => nil}`).
    def self.encode_value(value)
      case value
      when nil then "Null"
      when Value then value.null? ? "Null" : { value.kind => value.text }
      when true, false then { "Bool" => value }
      when Integer then value >= 0 ? { "U64" => value } : { "I64" => value }
      when Float then { "F64" => value }
      when String then { "Text" => value }
      when Time then { "Timestamp" => value.to_i * 1_000_000 + value.usec }
      when DateTime
        time = value.to_time
        { "Timestamp" => time.to_i * 1_000_000 + time.usec }
      else
        raise Error, "cannot bind a #{value.class}"
      end
    end

    def self.crc32c(data)
      @crc_table ||= Array.new(256) do |index|
        value = index
        8.times { value = (value & 1) == 1 ? (value >> 1) ^ 0x82f63b78 : value >> 1 }
        value
      end
      crc = 0xFFFFFFFF
      data.each_byte { |byte| crc = @crc_table[(crc ^ byte) & 0xFF] ^ (crc >> 8) }
      crc ^ 0xFFFFFFFF
    end

    private

    def next_id
      id = @next_id
      @next_id += 1
      id
    end

    def tx_cmd(opcode, expected_state)
      payload = [opcode, next_id].pack("CQ>")
      response = exchange_binary(payload)
      raise Error, response["message"] || "tx error" if response["type"] == "error"
      unless response["type"] == "transaction_state" && response["state"] == expected_state
        raise Error, "unexpected transaction response"
      end
      true
    end

    def connect
      options = self.class.parse_dsn(@dsn)
      timeout = options[:timeout] || @timeout
      @tcp_socket = Socket.tcp(options[:host], options[:port], connect_timeout: timeout)
      @tcp_socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      if options[:tls] || options[:ca]
        ctx = OpenSSL::SSL::SSLContext.new
        ctx.min_version = OpenSSL::SSL::TLS1_2_VERSION
        ctx.verify_mode = OpenSSL::SSL::VERIFY_PEER
        if options[:ca]
          raise Error, "CA certificate not found: #{options[:ca]}" unless File.file?(options[:ca])

          ctx.ca_file = options[:ca]
        else
          ctx.set_params
        end
        target_host = options[:server_name] || options[:host]
        ssl = OpenSSL::SSL::SSLSocket.new(@tcp_socket, ctx)
        ssl.sync_close = true
        begin
          IPAddr.new(target_host)
        rescue IPAddr::InvalidAddressError
          ssl.hostname = target_host
        end
        ssl.connect
        ssl.post_connection_check(target_host)
        @socket = ssl
      else
        @socket = @tcp_socket
      end

      payload = +""
      if options[:user].empty?
        payload << REQ_AUTH
        pack_str(payload, options[:password])
      else
        payload << REQ_AUTH_PASS
        pack_str(payload, options[:user])
        pack_str(payload, options[:password])
      end
      response = exchange_binary(payload)
      raise Error, "authentication refused: #{response['message']}" if response["type"] == "error"
    end

    def pack_str(buf, s)
      bytes = s.to_s.encode("UTF-8").b
      buf << [bytes.bytesize].pack("N")
      buf << bytes
    end

    def pack_binary_value(buf, val)
      case val
      when nil
        buf << VAL_NULL
      when Value
        if val.null?
          buf << VAL_NULL
        else
          buf << VAL_TEXT
          pack_str(buf, val.text)
        end
      when true
        buf << VAL_BOOL << 1
      when false
        buf << VAL_BOOL << 0
      when Integer
        if val >= 0
          buf << VAL_U64 << [val].pack("Q>")
        else
          buf << VAL_I64 << [val].pack("q>")
        end
      when Float
        buf << VAL_F64 << [val].pack("G")
      when String
        buf << VAL_TEXT
        pack_str(buf, val)
      when Time
        buf << VAL_TIMESTAMP << [val.to_i * 1_000_000 + val.usec].pack("q>")
      when DateTime
        t = val.to_time
        buf << VAL_TIMESTAMP << [t.to_i * 1_000_000 + t.usec].pack("q>")
      else
        raise Error, "cannot bind a #{val.class}"
      end
    end

    def exchange_binary(body)
      frame = ("SPD2".b << [body.bytesize, self.class.crc32c(body)].pack("NN") << body)
      begin
        @socket.write(frame)
        @socket.flush
        is_v2, frame_body = read_frame_versioned
      rescue StandardError
        @broken = true
        raise
      end
      return decode_binary_response(frame_body) if is_v2

      decoded = JSON.parse(frame_body)
      raise Error, "a response is not an object" unless decoded.is_a?(Hash)

      decoded["type"] == "result" ? { "type" => "result", "result" => to_result_json(decoded) } : decoded
    end

    def read_frame_versioned
      header = read_exactly(12)
      magic = header.byteslice(0, 4)
      is_v2 = (magic == "SPD2")
      is_v1 = !is_v2 && (magic == "SPD1")
      raise Error, "the server did not send a SpydWire frame" unless is_v2 || is_v1

      length, crc = header.byteslice(4, 8).unpack("NN")
      raise Error, "a frame of #{length} bytes is over the #{@max_frame} limit" if length > @max_frame

      body = length.zero? ? "".b : read_exactly(length)
      actual = self.class.crc32c(body)
      raise Error, format("checksum mismatch: %08x vs %08x", actual, crc) unless actual == crc

      [is_v2, body]
    end

    def read_exactly(length)
      while @read_buf.bytesize < length
        chunk = @socket.readpartial(65536)
        raise Error, "the server closed the connection" if chunk.nil? || chunk.empty?

        @read_buf << chunk
      end
      out = @read_buf.byteslice(0, length)
      @read_buf = @read_buf.bytesize == length ? +"".b : @read_buf.byteslice(length..-1)
      out
    end

    def decode_binary_response(body)
      pos = 0
      len = body.bytesize
      need = lambda { |n| raise Error, "truncated SPD2 frame" if n < 0 || pos + n > len }
      u8 = lambda { need.call(1); v = body.getbyte(pos); pos += 1; v }
      bool = lambda { b = u8.call; raise Error, "invalid bool byte #{b}" unless b == 0 || b == 1; b == 1 }
      u16 = lambda { need.call(2); v = body.byteslice(pos, 2).unpack1("n"); pos += 2; v }
      i16 = lambda { need.call(2); v = body.byteslice(pos, 2).unpack1("s>"); pos += 2; v }
      u32 = lambda { need.call(4); v = body.byteslice(pos, 4).unpack1("N"); pos += 4; v }
      i32 = lambda { need.call(4); v = body.byteslice(pos, 4).unpack1("l>"); pos += 4; v }
      u64 = lambda { need.call(8); v = body.byteslice(pos, 8).unpack1("Q>"); pos += 8; v }
      i64 = lambda { need.call(8); v = body.byteslice(pos, 8).unpack1("q>"); pos += 8; v }
      count = lambda { |min_b| c = u32.call; raise Error, "count exceeds remaining" if c * min_b > (len - pos); c }
      str = lambda { n = count.call(1); need.call(n); s = body.byteslice(pos, n).force_encoding("UTF-8"); pos += n; s }
      cols = lambda { n = count.call(8); Array.new(n) { { "name" => str.call, "data_type" => str.call } } }

      read_val = lambda do |depth|
        raise Error, "depth exceeds #{MAX_BINARY_DEPTH}" if depth > MAX_BINARY_DEPTH

        tag = u8.call
        case tag
        when VAL_NULL then Value.new("Null", nil)
        when VAL_BOOL then Value.new("Bool", bool.call.to_s)
        when VAL_U8 then Value.new("U8", u8.call.to_s)
        when VAL_U16 then Value.new("U16", u16.call.to_s)
        when VAL_U32 then Value.new("U32", u32.call.to_s)
        when VAL_U64 then Value.new("U64", u64.call.to_s)
        when VAL_I8
          b = u8.call
          Value.new("I8", (b >= 128 ? b - 256 : b).to_s)
        when VAL_I16 then Value.new("I16", i16.call.to_s)
        when VAL_I32 then Value.new("I32", i32.call.to_s)
        when VAL_I64 then Value.new("I64", i64.call.to_s)
        when VAL_F32 then need.call(4); v = body.byteslice(pos, 4).unpack1("g"); pos += 4; Value.new("F32", v.to_s)
        when VAL_F64 then need.call(8); v = body.byteslice(pos, 8).unpack1("G"); pos += 8; Value.new("F64", v.to_s)
        when VAL_DECIMAL
          need.call(16)
          raw = body.byteslice(pos, 16)
          pos += 16
          scale = u8.call
          raise Error, "decimal scale #{scale} > #{MAX_DECIMAL_SCALE}" if scale > MAX_DECIMAL_SCALE

          hi, lo = raw.unpack("q>Q>")
          mantissa = (hi << 64) | lo
          neg = mantissa.negative?
          digits = mantissa.abs.to_s
          if scale.zero?
            Value.new("Decimal", (neg ? "-" : "") + digits)
          else
            digits = digits.rjust(scale + 1, "0")
            cut = digits.length - scale
            Value.new("Decimal", "#{neg ? '-' : ''}#{digits[0...cut]}.#{digits[cut..]}")
          end
        when VAL_STRING then Value.new("String", str.call)
        when VAL_TEXT then Value.new("Text", str.call)
        when VAL_BYTES then Value.new("Bytes", [str.call].pack("m0"))
        when VAL_TIMESTAMP then Value.new("Timestamp", i64.call.to_s)
        when VAL_DATE then Value.new("Date", i32.call.to_s)
        when VAL_UUID
          need.call(16)
          h = body.byteslice(pos, 16).unpack1("H*")
          pos += 16
          Value.new("UUID", "#{h[0, 8]}-#{h[8, 4]}-#{h[12, 4]}-#{h[16, 4]}-#{h[20, 12]}")
        when VAL_JSON, VAL_JSON_FALLBACK then Value.new("Json", str.call)
        when VAL_VECTOR
          d = count.call(4)
          need.call(d * 4)
          arr = body.byteslice(pos, d * 4).unpack("g#{d}")
          pos += d * 4
          Value.new("Vector", JSON.generate(arr))
        when VAL_GEO_POINT
          need.call(16)
          lat, lng = body.byteslice(pos, 16).unpack("GG")
          pos += 16
          Value.new("GeoPoint", JSON.generate({ lat: lat, lng: lng }))
        when VAL_ENUM then Value.new("Enum", u16.call.to_s)
        when VAL_ARRAY
          c = count.call(1)
          parts = Array.new(c) { elem = read_val.call(depth + 1); elem.null? ? "null" : elem.text }
          Value.new("Array", "[#{parts.join(',')}]")
        else
          raise Error, format("unknown binary tag 0x%02x", tag)
        end
      end

      opcode = u8.call
      out = case opcode
            when RESP_AUTHENTICATED then { "type" => "authenticated", "user" => str.call }
            when RESP_SCRAM_CHALLENGE then { "type" => "scram_challenge", "server_first" => str.call }
            when RESP_SCRAM_AUTHENTICATED then { "type" => "scram_authenticated", "user" => str.call, "server_final" => str.call }
            when RESP_PONG then { "type" => "pong" }
            when RESP_CANCELLED then _ = u64.call; { "type" => "cancelled", "found" => bool.call }
            when RESP_ERROR
              has_id = bool.call
              _ = u64.call if has_id
              code = str.call
              msg = str.call
              { "type" => "error", "code" => code, "message" => msg }
            when RESP_RESULT
              _ = u64.call
              affected = u64.call
              _ = str.call if bool.call
              c_list = cols.call
              names = c_list.map { |c| c["name"] }
              types = c_list.map { |c| c["data_type"] }
              by_name = names.each_with_index.to_h
              rc = count.call(4)
              rows = Array.new(rc) do
                cc = count.call(1)
                Row.new(Array.new(cc) { read_val.call(0) }, by_name)
              end
              { "type" => "result", "result" => Result.new(names, types, rows, affected) }
            when RESP_STMT_PREPARED
              _ = u64.call
              { "type" => "statement_prepared", "statement_id" => u64.call, "read_only" => bool.call, "columns" => cols.call }
            when RESP_STMT_CLOSED
              _ = u64.call
              { "type" => "statement_closed", "closed" => bool.call }
            when RESP_DB_SELECTED
              _ = u64.call
              { "type" => "database_selected", "database" => str.call }
            when RESP_TX_STATE
              _ = u64.call
              { "type" => "transaction_state", "state" => u8.call }
            else
              raise Error, format("unknown binary opcode 0x%02x", opcode)
            end
      raise Error, "trailing bytes at end of SPD2 frame" unless pos == len

      out
    end

    def to_result_json(response)
      columns = response["columns"] || []
      names = columns.map { |column| column["name"].to_s }
      types = columns.map { |column| column["data_type"].to_s }
      by_name = names.each_with_index.to_h
      rows = (response["rows"] || []).map do |cells|
        Row.new(cells.map { |cell| self.class.decode_value(cell) }, by_name)
      end
      Result.new(names, types, rows, (response["affected"] || 0).to_i)
    end

    def self.decode_value(cell)
      return Value.new("Null", nil) if cell == "Null"
      return Value.new("Text", cell.to_s) unless cell.is_a?(Hash) && cell.size == 1

      kind, payload = cell.first
      text = case payload
             when nil then nil
             when true, false then payload.to_s
             when Hash, Array then JSON.generate(payload)
             else payload.to_s
             end
      Value.new(kind, text)
    end
  end

  # A pool of connections, for a caller that runs statements concurrently.
  class Pool
    def initialize(dsn, max_open: 8, max_idle: 4)
      @dsn = dsn
      @max_open = max_open
      @max_idle = max_idle
      @idle = []
      @open = 0
      @lock = Mutex.new
    end

    def query(sql, parameters = [])
      client = acquire
      begin
        client.query(sql, parameters)
      ensure
        release(client)
      end
    end

    def execute(sql, parameters = [])
      client = acquire
      begin
        client.execute(sql, parameters)
      ensure
        release(client)
      end
    end

    def idle_count
      @lock.synchronize { @idle.size }
    end

    def open_count
      @lock.synchronize { @open }
    end

    def close
      @lock.synchronize do
        @idle.each(&:close)
        @idle.clear
        @open = 0
      end
    end

    private

    def acquire
      @lock.synchronize do
        return @idle.pop unless @idle.empty?
        raise Error, "the pool is full at #{@max_open} connections" if @max_open.positive? && @open >= @max_open

        @open += 1
      end
      begin
        Client.new(@dsn)
      rescue StandardError
        @lock.synchronize { @open -= 1 }
        raise
      end
    end

    def release(client)
      @lock.synchronize do
        if !client.broken && @idle.size < @max_idle
          @idle.push(client)
        else
          @open -= 1
          client.close
        end
      end
    end
  end
end
