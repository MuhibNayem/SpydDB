# The official Ruby driver for SonicDB.
#
# It speaks the SonicWire frame protocol directly: a 12-byte header of magic,
# body length and CRC32C, then a JSON body. It uses only Ruby's standard
# library, so `gem install sonicdb` is the whole installation.
#
#   client = SonicDB::Client.new("sonicdb://bench:token@127.0.0.1:5433/bench")
#   result = client.query("users | where age > $1", [30])
#   result.each { |row| puts row["name"].text }
#
# A value keeps the type the engine reported. A `u64` above Ruby's integer range
# is still exact, because JSON is read with `bigdecimal` disabled and the digits
# kept as their text.

require "socket"
require "json"
require "date"

module SonicDB
  # What a statement or a connection reported.
  class Error < StandardError; end

  # One cell of a result.
  class Value
    attr_reader :kind, :text

    def initialize(kind, text)
      @kind = kind
      @text = text
    end

    # Whether it is SQL NULL.
    def null?
      @kind == "Null" || @text.nil?
    end

    # The value as text, which is the engine's own digits.
    def to_s
      @text.to_s
    end

    # The value as an Integer, when it fits one. Ruby's Integer is arbitrary
    # precision, so a `u64` above 2^63 is still exact.
    def to_i
      return nil if null? || @text !~ /\A-?\d+\z/

      Integer(@text, 10)
    end

    # The value as a Float, when the kind is one.
    def to_f
      return nil if null? || !%w[F32 F64].include?(@kind)

      @text.to_f
    end

    # The value as a bool, when the kind is `Bool`.
    def to_bool
      return nil unless @kind == "Bool"

      @text == "true"
    end

    # A `Timestamp` as a `Time`, from microseconds since the epoch.
    def to_time
      return nil unless @kind == "Timestamp" && !null?

      micros = Integer(@text, 10)
      Time.at(micros / 1_000_000, micros % 1_000_000, :usec).utc
    end
  end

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

    # One value from the first row, which is what `agg count()` answers.
    def scalar
      @rows.first&.[](0)
    end
  end

  # One connection.
  class Client
    DEFAULT_PORT = 5433
    DEFAULT_MAX_FRAME = 8 * 1024 * 1024

    attr_reader :dsn

    def initialize(dsn, timeout: 30, max_frame_bytes: DEFAULT_MAX_FRAME)
      @dsn = dsn
      @timeout = timeout
      @max_frame = max_frame_bytes
      @next_id = 1
      connect
    end

    def close
      return if @socket.nil?

      @socket.close unless @socket.closed?
      @socket = nil
    end

    def to_s
      "#<SonicDB::Client #{@dsn}>"
    end

    # Run a statement and answer its rows.
    def query(sql, parameters = [])
      response = exchange(
        type: "query",
        id: next_id,
        sql: sql,
        parameters: parameters.map { |value| self.class.encode_value(value) }
      )
      if response["type"] == "error"
        raise Error, response["message"] || "the statement failed"
      end

      to_result(response)
    end

    # Run a statement and answer how many rows it changed.
    def execute(sql, parameters = [])
      query(sql, parameters).affected
    end

    # Check that the server is alive.
    def ping
      response = exchange(type: "ping")
      raise Error, "ping answered #{response['type']}" unless response["type"] == "pong"

      true
    end

    # Ask the server to stop the statement with this identifier.
    def cancel(id)
      exchange(type: "cancel", id: id)["found"] == true
    end

    # A connection string, read the way it is written.
    def self.parse_dsn(dsn)
      text = dsn.sub(/\Asonicdb:\/\//, "")
      options = { host: "127.0.0.1", port: DEFAULT_PORT, user: "", password: "", database: "" }
      # The credentials end at the last `@`, so a password holding one parses.
      at = text.rindex("@")
      authority = text
      if at
        credentials = text[0...at]
        authority = text[(at + 1)..]
        colon = credentials.index(":")
        if colon
          options[:user] = credentials[0...colon]
          options[:password] = credentials[(colon + 1)..]
        else
          options[:password] = credentials
        end
      end
      slash = authority.index("/")
      if slash
        options[:database] = authority[(slash + 1)..]
        authority = authority[0...slash]
      end
      colon = authority.rindex(":")
      if colon
        options[:host] = authority[0...colon]
        options[:port] = authority[(colon + 1)..].to_i
      elsif !authority.empty?
        options[:host] = authority
      end
      options[:port] = DEFAULT_PORT if options[:port] <= 0
      options
    end

    # One parameter as the one-key object the wire carries.
    def self.encode_value(value)
      case value
      when nil then { "Null" => nil }
      when Value then { value.kind => value.text }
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

    private

    def next_id
      id = @next_id
      @next_id += 1
      id
    end

    def connect
      options = self.class.parse_dsn(@dsn)
      @socket = Socket.tcp(options[:host], options[:port], connect_timeout: @timeout)
      @socket.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
      request = if options[:user].empty?
                  { type: "authenticate", token: options[:password] }
                else
                  { type: "authenticate_password", user: options[:user], password: options[:password] }
                end
      response = exchange(request)
      raise Error, "authentication refused: #{response['message']}" if response["type"] == "error"
    end

    def exchange(request)
      body = JSON.generate(request)
      write_frame(body)
      frame = read_frame
      decoded = JSON.parse(frame)
      raise Error, "a response is not an object" unless decoded.is_a?(Hash)

      decoded
    end

    def write_frame(body)
      header = "SNC1" + [body.bytesize].pack("N") + [self.class.crc32c(body)].pack("N")
      @socket.write(header + body)
      @socket.flush
    end

    def read_frame
      header = read_exactly(12)
      raise Error, "the server did not send a SonicWire frame" unless header[0, 4] == "SNC1"

      length, crc = header[4, 8].unpack("NN")
      raise Error, "a frame of #{length} bytes is over the #{@max_frame} limit" if length > @max_frame

      body = read_exactly(length)
      actual = self.class.crc32c(body)
      unless actual == crc
        raise Error, format("a frame's checksum is %08x and its header says %08x", actual, crc)
      end

      body
    end

    def read_exactly(length)
      buffer = +""
      while buffer.bytesize < length
        chunk = @socket.read(length - buffer.bytesize)
        raise Error, "the server closed the connection" if chunk.nil? || chunk.empty?

        buffer << chunk
      end
      buffer
    end

    # CRC32C, the polynomial the frame header carries.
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

    def to_result(response)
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
      unless cell.is_a?(Hash) && cell.size == 1
        return Value.new("Text", cell.to_s)
      end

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
        if @idle.size < @max_idle
          @idle.push(client)
        else
          @open -= 1
          client.close
        end
      end
    end
  end
end
