require "json"
require "queryflow-engine"
require "./variant"
require "./helpers"
require "./math_functions"
require "./string_functions"
require "./datetime_functions"
require "./nested_functions"
require "./crypto_functions"
require "./observability"

module QueryFlow
  # Standard SQL, JSON, Variant, String, Date/Time, Math, Nested (Array/List/Struct/Map),
  # Crypto/Hash, Observability, and Streaming Approximate Sketch library for QueryFlow.
  #
  # Call `Session#register_builtin_functions` (or `Functions.register_all(session)`)
  # to wire every vectorized SQL UDF into a `QueryFlow::Session`.
  #
  # ```
  # require "queryflow-functions"
  #
  # session = QueryFlow::Session.new
  # QueryFlow::Functions.register_all(session)
  # batches = session.collect(session.sql("SELECT json_get_int('{\"a\":7}', '$.a') AS a"))
  # batches.each(&.release)
  # ```
  module Functions
    # Streaming approximate distinct-count sketch (HyperLogLog, precision `p = 12`,
    # 4096 registers) using the Ertl (2017) unbiased cardinality estimator.
    #
    # ```
    # hll = QueryFlow::Functions::HyperLogLog.new
    # 1_000.times { |i| hll.add("user-#{i}") }
    # puts hll.estimate.round
    # ```
    class HyperLogLog
      # Register-index bit precision `p` (`12`, yielding `4096` registers).
      PRECISION = 12
      # Total number of 8-bit HyperLogLog registers (`1 << PRECISION`, i.e. `4096`).
      REGISTERS = 1 << PRECISION # 4096
      # Remaining hash bits after the register index (`64 - PRECISION`, i.e. `52`).
      Q_BITS = 64 - PRECISION # 52
      # Asymptotic HyperLogLog bias-correction constant (`0.5 / ln(2)`).
      ALPHA_INF = 0.5 / Math.log(2.0)

      # Raw slice of `REGISTERS` 8-bit maximum leading-zero counts.
      getter registers : Slice(UInt8)

      # Allocates an empty `HyperLogLog` sketch with all registers zeroed.
      def initialize
        @registers = Slice(UInt8).new(REGISTERS, 0_u8)
      end

      # Records a pre-computed 64-bit `hash` value into the sketch.
      def add_hash(hash : UInt64) : Nil
        idx = (hash >> (64 - PRECISION)).to_i32
        # Place a sentinel 1-bit after the 52 remaining bits so rho <= 53
        w = (hash << PRECISION) | (1_u64 << (PRECISION - 1))
        rho = (w.leading_zeros_count + 1).to_u8
        @registers[idx] = rho if rho > @registers[idx]
      end

      # Hashes and inserts a `String` value into the sketch.
      def add(value : String) : Nil
        add_hash(Functions.xxhash64(value.to_slice))
      end

      # Hashes and inserts a raw `Bytes` slice into the sketch.
      def add(value : Bytes) : Nil
        add_hash(Functions.xxhash64(value))
      end

      # Hashes and inserts an `Int64` value into the sketch.
      def add(value : Int64) : Nil
        v = value
        add_hash(Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int64))))
      end

      # Hashes and inserts an `Int32` value (widened to `Int64`) into the sketch.
      def add(value : Int32) : Nil
        add(value.to_i64)
      end

      # Hashes and inserts a `UInt64` value into the sketch.
      def add(value : UInt64) : Nil
        v = value
        add_hash(Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(UInt64))))
      end

      # Hashes and inserts a `Float64` value into the sketch.
      def add(value : Float64) : Nil
        v = value
        add_hash(Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Float64))))
      end

      # Merges `other` into `self` by taking the element-wise maximum of registers and returns `self`.
      def merge(other : HyperLogLog) : self
        other_regs = other.registers
        REGISTERS.times do |i|
          ov = other_regs[i]
          @registers[i] = ov if ov > @registers[i]
        end
        self
      end

      # Improved HyperLogLog cardinality estimator (Ertl 2017):
      # unbiased across all cardinalities with zero threshold discontinuities.
      def estimate : Float64
        counts = StaticArray(Int32, 54).new(0)
        REGISTERS.times do |i|
          r = @registers[i].to_i32
          counts[r] += 1 if r < 54
        end

        m = REGISTERS.to_f64
        return 0.0 if counts[0] == REGISTERS

        z = m * ertl_tau(1.0 - counts[Q_BITS + 1].to_f64 / m)
        Q_BITS.downto(1) do |k|
          z = (z + counts[k].to_f64) * 0.5
        end
        z += m * ertl_sigma(counts[0].to_f64 / m)
        ALPHA_INF * m * m / z
      end

      # Resets all HyperLogLog registers back to `0` so the sketch can be reused.
      def reset : Nil
        @registers.fill(0_u8)
      end

      # Evaluates Ertl's `sigma(x)` series used for small-cardinality bias correction.
      private def ertl_sigma(x : Float64) : Float64
        return Float64::INFINITY if x == 1.0
        y = 1.0
        z = x
        loop do
          x *= x
          z_prev = z
          z += x * y
          y += y
          break if z_prev == z
        end
        z
      end

      # Evaluates Ertl's `tau(x)` series used for large-cardinality bias correction.
      private def ertl_tau(x : Float64) : Float64
        return 0.0 if x == 0.0 || x == 1.0
        y = 1.0
        z = 1.0 - x
        loop do
          x = Math.sqrt(x)
          z_prev = z
          y *= 0.5
          z -= (1.0 - x) * (1.0 - x) * y
          break if z_prev == z
        end
        z / 3.0
      end
    end

    # Streaming approximate quantile sketch based on a merging-centroid T-Digest.
    #
    # ```
    # td = QueryFlow::Functions::TDigest.new(compression: 100.0)
    # (1..1_000).each { |v| td.add(v.to_f64) }
    # puts "p95=#{td.quantile(0.95)}"
    # ```
    class TDigest
      # Weighted mean cluster inside a `TDigest` sketch.
      struct Centroid
        # Arithmetic mean of values merged into this centroid.
        property mean : Float64
        # Total weight (sample count) represented by this centroid.
        property weight : Float64

        # Creates a centroid with `mean` and `weight` (default `1.0`).
        def initialize(@mean : Float64, @weight : Float64 = 1.0)
        end
      end

      # Compression parameter controlling accuracy vs. centroid count (higher is more accurate).
      getter compression : Float64
      # Minimum finite sample value observed so far (`Float64::INFINITY` when empty).
      getter min : Float64 = Float64::INFINITY
      # Maximum finite sample value observed so far (`-Float64::INFINITY` when empty).
      getter max : Float64 = -Float64::INFINITY

      @centroids : Array(Centroid)
      @buffer : Array(Centroid)
      @total_weight : Float64 = 0.0
      @max_buffer_size : Int32

      # Creates a new `TDigest` sketch with the given `compression` factor (must be `> 0.0`).
      def initialize(@compression : Float64 = 100.0)
        raise ArgumentError.new("TDigest compression must be > 0") if @compression <= 0.0
        @centroids = [] of Centroid
        @buffer = [] of Centroid
        @max_buffer_size = Math.max(500, (@compression * 5.0).to_i32)
      end

      # Returns the total accumulated sample weight added to this digest.
      def count : Float64
        @total_weight
      end

      # Returns `true` if no samples have been added to this digest.
      def empty? : Bool
        @total_weight == 0.0
      end

      # Inserts a `Float64` `value` with optional positive `weight` (ignores `NaN` and non-positive weights).
      def add(value : Float64, weight : Float64 = 1.0) : Nil
        return if value.nan? || weight <= 0.0
        @min = value if value < @min
        @max = value if value > @max
        @total_weight += weight
        @buffer << Centroid.new(value, weight)
        compress! if @buffer.size >= @max_buffer_size
      end

      # Inserts an integer `value` with optional positive `weight`.
      def add(value : Int64 | Int32, weight : Float64 = 1.0) : Nil
        add(value.to_f64, weight)
      end

      # Merges all centroids from `other` into `self`, compresses the result, and returns `self`.
      def merge(other : TDigest) : self
        return self if other.empty?
        other.compress!
        @min = other.min if other.min < @min
        @max = other.max if other.max > @max
        other.centroids_internal.each do |c|
          @buffer << c
          @total_weight += c.weight
        end
        compress!
        self
      end

      # Flushes buffered samples into sorted, scale-bounded centroids.
      def compress! : Nil
        return if @buffer.empty?

        all = Array(Centroid).new(@centroids.size + @buffer.size)
        all.concat(@centroids)
        all.concat(@buffer)
        @buffer.clear
        @centroids.clear
        return if all.empty?

        all.sort_by!(&.mean)

        total = 0.0
        all.each { |c| total += c.weight }
        @total_weight = total

        cur_mean = all[0].mean
        cur_weight = all[0].weight
        weight_so_far = 0.0
        k_limit = scale_k(0.0) + 1.0
        q_limit = scale_q(k_limit)

        i = 1
        while i < all.size
          c = all[i]
          proposed = weight_so_far + cur_weight + c.weight
          if proposed / total <= q_limit
            new_weight = cur_weight + c.weight
            cur_mean = cur_mean + (c.mean - cur_mean) * (c.weight / new_weight)
            cur_weight = new_weight
          else
            @centroids << Centroid.new(cur_mean, cur_weight)
            weight_so_far += cur_weight
            k_limit = scale_k(weight_so_far / total) + 1.0
            q_limit = scale_q(k_limit)
            cur_mean = c.mean
            cur_weight = c.weight
          end
          i += 1
        end
        @centroids << Centroid.new(cur_mean, cur_weight)
      end

      # Estimates the value at quantile `q` in `[0.0, 1.0]` (returns `Float64::NAN` if empty).
      def quantile(q : Float64) : Float64
        compress!
        return Float64::NAN if @centroids.empty?
        return @min if q <= 0.0
        return @max if q >= 1.0
        return @centroids[0].mean if @centroids.size == 1

        index = q * @total_weight

        first = @centroids[0]
        if index < first.weight * 0.5
          return @min if first.weight <= 1.0
          return @min + (first.mean - @min) * (index / (first.weight * 0.5))
        end

        last = @centroids[-1]
        if index > @total_weight - last.weight * 0.5
          return @max if last.weight <= 1.0
          rem = @total_weight - index
          return @max - (@max - last.mean) * (rem / (last.weight * 0.5))
        end

        weight_so_far = first.weight * 0.5
        i = 0
        while i < @centroids.size - 1
          c1 = @centroids[i]
          c2 = @centroids[i + 1]
          dw = (c1.weight + c2.weight) * 0.5
          if weight_so_far + dw >= index
            frac = dw > 0.0 ? (index - weight_so_far) / dw : 0.5
            return c1.mean + (c2.mean - c1.mean) * frac
          end
          weight_so_far += dw
          i += 1
        end

        last.mean
      end

      # Clears all centroids, buffered samples, and min/max bounds so the digest can be reused.
      def reset : Nil
        @centroids.clear
        @buffer.clear
        @total_weight = 0.0
        @min = Float64::INFINITY
        @max = -Float64::INFINITY
      end

      # :nodoc:
      protected def centroids_internal : Array(Centroid)
        @centroids
      end

      # Maps quantile `q` in `[0, 1]` to T-Digest scale index `k` using the `k1` arcsine scale function.
      private def scale_k(q : Float64) : Float64
        clamped = q < 0.0 ? 0.0 : (q > 1.0 ? 1.0 : q)
        (@compression / (2.0 * Math::PI)) * Math.asin(2.0 * clamped - 1.0)
      end

      # Inverse of `#scale_k`: maps scale index `k` back to quantile `q` in `[0, 1]`.
      private def scale_q(k : Float64) : Float64
        max_k = @compression * 0.25
        return 1.0 if k >= max_k
        return 0.0 if k <= -max_k
        (Math.sin(2.0 * Math::PI * k / @compression) + 1.0) * 0.5
      end
    end

    # ------------------------------------------------------------------
    # JSON Path Parsing & Zero-DOM Streaming Byte Navigation
    # ------------------------------------------------------------------
    # Single navigation step inside a parsed JSONPath expression (object key or array index).
    private struct JsonPathStep
      # Object member name to match, or `nil` for array index steps.
      getter key : String?
      # Pre-sliced UTF-8 bytes of `#key` for zero-allocation byte comparison.
      getter key_bytes : Bytes?
      # Zero-based array element index to match, or `nil` for object key steps.
      getter index : Int32?

      # Creates a JSONPath step matching either object `@key` or array `@index`.
      def initialize(@key : String? = nil, @index : Int32? = nil)
        @key_bytes = @key.try(&.to_slice)
      end
    end

    # Compiled JSONPath navigation plan with optional literal dotted-key fallback.
    private struct ParsedJsonPath
      # Primary sequence of object/array navigation steps.
      getter steps : Array(JsonPathStep)
      # Optional single-key fallback when a bare dotted path matches a literal object key.
      getter literal_fallback : Array(JsonPathStep)?

      # Creates a `ParsedJsonPath` with primary `@steps` and optional `@literal_fallback`.
      def initialize(@steps : Array(JsonPathStep), @literal_fallback : Array(JsonPathStep)? = nil)
      end
    end

    # Compiles `path` into a `ParsedJsonPath` with literal dotted-key fallback when applicable.
    private def self.parse_json_path_spec(path : String) : ParsedJsonPath
      steps = parse_json_path(path)
      fallback = if steps.size > 1 && !path.starts_with?('$') && !path.includes?('[')
                   [JsonPathStep.new(key: path)]
                 end
      ParsedJsonPath.new(steps, fallback)
    end

    # Extracts the raw JSON value slice matched by `spec` from `doc_bytes`, trying
    # `spec.literal_fallback` if primary path navigation yields `nil`.
    @[AlwaysInline]
    private def self.extract_json_slice(doc_bytes : Bytes, spec : ParsedJsonPath) : Bytes?
      if s = fast_json_extract_slice(doc_bytes, spec.steps)
        return s
      end
      if fb = spec.literal_fallback
        fast_json_extract_slice(doc_bytes, fb)
      else
        nil
      end
    end

    # Parses a JSONPath string (e.g. `$.a.b[0]`, `a.b`, `$['k']`) into `JsonPathStep`s.
    private def self.parse_json_path(path : String) : Array(JsonPathStep)
      steps = [] of JsonPathStep
      p = path
      if p.starts_with?('$')
        p = p[1..]
      end
      if p.starts_with?('.')
        p = p[1..]
      end
      return steps if p.empty?

      i = 0
      n = p.bytesize
      while i < n
        ch = p.byte_at(i)
        if ch == '.'.ord.to_u8
          i += 1
          next
        elsif ch == '['.ord.to_u8
          close = p.index(']', i + 1)
          return [JsonPathStep.new(index: -1)] unless close
          inner = p[(i + 1)...close].strip
          if (inner.starts_with?('"') && inner.ends_with?('"')) || (inner.starts_with?('\'') && inner.ends_with?('\''))
            steps << JsonPathStep.new(key: inner[1...-1])
          elsif idx = inner.to_i32?
            steps << JsonPathStep.new(index: idx)
          else
            return [JsonPathStep.new(index: -1)]
          end
          i = close + 1
        else
          start = i
          while i < n && p.byte_at(i) != '.'.ord.to_u8 && p.byte_at(i) != '['.ord.to_u8
            i += 1
          end
          steps << JsonPathStep.new(key: p.byte_slice(start, i - start))
        end
      end
      steps
    end

    # Returns `true` if `b` is RFC 8259 JSON whitespace (` `, `\t`, `\n`, or `\r`).
    @[AlwaysInline]
    private def self.json_is_ws?(b : UInt8) : Bool
      b == 0x20_u8 || b == 0x09_u8 || b == 0x0A_u8 || b == 0x0D_u8
    end

    # Advances `pos` past any RFC 8259 JSON whitespace bytes within `[0, len)`.
    @[AlwaysInline]
    private def self.json_skip_ws(ptr : Pointer(UInt8), len : Int32, pos : Int32) : Int32
      while pos < len && json_is_ws?(ptr[pos])
        pos += 1
      end
      pos
    end

    # Scans a JSON string starting at opening `"` at `pos`.
    # Returns `{next_pos_after_closing_quote, has_escape}` or `{-1, false}` if invalid.
    private def self.json_scan_string_end(ptr : Pointer(UInt8), len : Int32, pos : Int32) : {Int32, Bool}
      i = pos + 1
      has_escape = false
      while i < len
        b = ptr[i]
        if b == 0x22_u8 # '"'
          return {i + 1, has_escape}
        elsif b == 0x5C_u8 # '\\'
          has_escape = true
          i += 2
          return {-1, false} if i > len
          next
        elsif b < 0x20_u8
          return {-1, false}
        end
        i += 1
      end
      {-1, false}
    end

    # Scans a valid JSON number starting at `pos`. Returns end position or `-1`.
    private def self.json_skip_number(ptr : Pointer(UInt8), len : Int32, pos : Int32) : Int32
      i = pos
      if i < len && ptr[i] == 0x2D_u8 # '-'
        i += 1
      end
      return -1 if i >= len

      b = ptr[i]
      if b == 0x30_u8 # '0'
        i += 1
      elsif b >= 0x31_u8 && b <= 0x39_u8 # '1'..'9'
        i += 1
        while i < len
          d = ptr[i]
          break unless d >= 0x30_u8 && d <= 0x39_u8
          i += 1
        end
      else
        return -1
      end

      if i < len && ptr[i] == 0x2E_u8 # '.'
        i += 1
        return -1 if i >= len
        d = ptr[i]
        return -1 unless d >= 0x30_u8 && d <= 0x39_u8
        i += 1
        while i < len
          d = ptr[i]
          break unless d >= 0x30_u8 && d <= 0x39_u8
          i += 1
        end
      end

      if i < len && (ptr[i] == 0x65_u8 || ptr[i] == 0x45_u8) # 'e' | 'E'
        i += 1
        if i < len && (ptr[i] == 0x2B_u8 || ptr[i] == 0x2D_u8) # '+' | '-'
          i += 1
        end
        return -1 if i >= len
        d = ptr[i]
        return -1 unless d >= 0x30_u8 && d <= 0x39_u8
        i += 1
        while i < len
          d = ptr[i]
          break unless d >= 0x30_u8 && d <= 0x39_u8
          i += 1
        end
      end

      i
    end

    # Iteratively skips any JSON value starting at `pos` (whitespace already skipped).
    # Returns end position right after the value, or `-1` on malformed/truncated JSON.
    private def self.json_skip_value(ptr : Pointer(UInt8), len : Int32, pos : Int32) : Int32
      return -1 if pos >= len
      b = ptr[pos]
      case b
      when 0x22_u8 # '"'
        end_pos, _ = json_scan_string_end(ptr, len, pos)
        end_pos
      when 0x7B_u8, 0x5B_u8 # '{' or '['
        depth = 0
        i = pos
        while i < len
          c = ptr[i]
          if c == 0x22_u8 # '"'
            next_i, _ = json_scan_string_end(ptr, len, i)
            return -1 if next_i < 0
            i = next_i
            next
          elsif c == 0x7B_u8 || c == 0x5B_u8 # '{' or '['
            depth += 1
          elsif c == 0x7D_u8 || c == 0x5D_u8 # '}' or ']'
            depth -= 1
            return i + 1 if depth == 0
            return -1 if depth < 0
          end
          i += 1
        end
        -1
      when 0x74_u8 # 't' -> true
        if pos + 4 <= len && ptr[pos + 1] == 0x72_u8 && ptr[pos + 2] == 0x75_u8 && ptr[pos + 3] == 0x65_u8
          pos + 4
        else
          -1
        end
      when 0x66_u8 # 'f' -> false
        if pos + 5 <= len && ptr[pos + 1] == 0x61_u8 && ptr[pos + 2] == 0x6C_u8 && ptr[pos + 3] == 0x73_u8 && ptr[pos + 4] == 0x65_u8
          pos + 5
        else
          -1
        end
      when 0x6E_u8 # 'n' -> null
        if pos + 4 <= len && ptr[pos + 1] == 0x75_u8 && ptr[pos + 2] == 0x6C_u8 && ptr[pos + 3] == 0x6C_u8
          pos + 4
        else
          -1
        end
      when 0x2D_u8, 0x30_u8..0x39_u8 # '-' or '0'..'9'
        json_skip_number(ptr, len, pos)
      else
        -1
      end
    end

    # Zero-DOM streaming UTF-8 JSON byte navigator.
    # Walks objects and arrays directly over raw UTF-8 bytes skipping unmatched
    # sibling keys/values in O(bytes) with zero `JSON::Any`, `Hash`, `Array`,
    # or intermediate `String` allocations.
    private def self.fast_json_extract_slice(bytes : Bytes, steps : Array(JsonPathStep)) : Bytes?
      len = bytes.size
      return nil if len == 0
      ptr = bytes.to_unsafe
      pos = json_skip_ws(ptr, len, 0)
      return nil if pos >= len

      steps.each do |step|
        pos = json_skip_ws(ptr, len, pos)
        return nil if pos >= len

        if key_bytes = step.key_bytes
          return nil unless ptr[pos] == 0x7B_u8 # '{'
          pos = json_skip_ws(ptr, len, pos + 1)
          return nil if pos >= len || ptr[pos] == 0x7D_u8 # '}'

          klen = key_bytes.size
          kptr = key_bytes.to_unsafe
          found = false

          loop do
            return nil unless ptr[pos] == 0x22_u8 # '"'
            key_start = pos + 1
            after_quote, has_esc = json_scan_string_end(ptr, len, pos)
            return nil if after_quote < 0

            matched = if !has_esc
                        raw_klen = (after_quote - 1) - key_start
                        raw_klen == klen && (klen == 0 || LibC.memcmp((ptr + key_start).as(Void*), kptr.as(Void*), klen) == 0)
                      else
                        if unescaped = json_unescape_string_slice(Bytes.new(ptr + pos, after_quote - pos))
                          unescaped == step.key
                        else
                          return nil
                        end
                      end

            pos = json_skip_ws(ptr, len, after_quote)
            return nil if pos >= len || ptr[pos] != 0x3A_u8 # ':'
            pos = json_skip_ws(ptr, len, pos + 1)
            return nil if pos >= len

            if matched
              found = true
              break
            end

            pos = json_skip_value(ptr, len, pos)
            return nil if pos < 0
            pos = json_skip_ws(ptr, len, pos)
            return nil if pos >= len
            if ptr[pos] == 0x2C_u8 # ','
              pos = json_skip_ws(ptr, len, pos + 1)
              return nil if pos >= len
            elsif ptr[pos] == 0x7D_u8 # '}'
              return nil
            else
              return nil
            end
          end

          return nil unless found
        elsif target_idx = step.index
          return nil if target_idx < 0
          return nil unless ptr[pos] == 0x5B_u8 # '['
          pos = json_skip_ws(ptr, len, pos + 1)
          return nil if pos >= len || ptr[pos] == 0x5D_u8 # ']'

          cur_idx = 0
          loop do
            break if cur_idx == target_idx
            pos = json_skip_value(ptr, len, pos)
            return nil if pos < 0
            pos = json_skip_ws(ptr, len, pos)
            return nil if pos >= len
            if ptr[pos] == 0x2C_u8 # ','
              pos = json_skip_ws(ptr, len, pos + 1)
              return nil if pos >= len
              cur_idx += 1
            else
              return nil
            end
          end
        end
      end

      val_start = json_skip_ws(ptr, len, pos)
      val_end = json_skip_value(ptr, len, val_start)
      return nil if val_end < 0

      if steps.empty?
        trailing = json_skip_ws(ptr, len, val_end)
        return nil unless trailing == len
      end

      Bytes.new(ptr + val_start, val_end - val_start)
    end

    # Returns `true` if `bytes` contains a backslash (`\`) escape character.
    @[AlwaysInline]
    private def self.json_bytes_has_escape?(bytes : Bytes) : Bool
      return false if bytes.empty?
      !LibC.memchr(bytes.to_unsafe.as(Void*), 0x5C, bytes.size).null?
    end

    # Returns `true` if numeric slice `bytes` contains an exponent indicator (`e` or `E`).
    @[AlwaysInline]
    private def self.json_bytes_has_exponent?(bytes : Bytes) : Bool
      return false if bytes.empty?
      ptr = bytes.to_unsafe
      !LibC.memchr(ptr.as(Void*), 0x65, bytes.size).null? || !LibC.memchr(ptr.as(Void*), 0x45, bytes.size).null?
    end

    # Returns `true` if a JSON object or array slice contains unquoted whitespace
    # (meaning it requires normalization before compact JSON emission).
    private def self.json_compound_has_unquoted_ws?(bytes : Bytes) : Bool
      ptr = bytes.to_unsafe
      len = bytes.size
      i = 0
      while i < len
        b = ptr[i]
        if b == 0x22_u8 # '"'
          next_i, _ = json_scan_string_end(ptr, len, i)
          return true if next_i < 0
          i = next_i
          next
        elsif json_is_ws?(b)
          return true
        end
        i += 1
      end
      false
    end

    # Decodes a quoted JSON string slice with escapes into a Crystal `String`, or `nil` if invalid.
    private def self.json_unescape_string_slice(quoted_slice : Bytes) : String?
      JSON.parse(String.new(quoted_slice)).as_s?
    rescue JSON::ParseException
      nil
    end

    # Parses and re-serializes a raw JSON slice into compact canonical JSON, or `nil` if invalid.
    private def self.json_normalize_slice(slice : Bytes) : String?
      JSON.parse(String.new(slice)).to_json
    rescue JSON::ParseException
      nil
    end

    # Zero-allocation strict ASCII base-10 Int64 parser (handles Int64::MIN..Int64::MAX).
    private def self.parse_i64_ascii_bytes(bytes : Bytes) : Int64?
      len = bytes.size
      return nil if len == 0
      ptr = bytes.to_unsafe
      i = 0
      neg = false
      b0 = ptr[0]
      if b0 == 0x2D_u8 # '-'
        neg = true
        i = 1
      elsif b0 == 0x2B_u8 # '+'
        i = 1
      end
      return nil if i >= len

      max_abs = neg ? 9223372036854775808_u64 : 9223372036854775807_u64
      acc = 0_u64
      while i < len
        b = ptr[i]
        return nil unless b >= 0x30_u8 && b <= 0x39_u8
        d = (b - 0x30_u8).to_u64
        return nil if acc > (max_abs - d) // 10_u64
        acc = acc * 10_u64 + d
        i += 1
      end

      if neg
        acc == 9223372036854775808_u64 ? Int64::MIN : -(acc.to_i64)
      else
        acc.to_i64
      end
    end

    # Zero-allocation ASCII Float64 parser via stack buffer + LibC.strtod.
    private def self.parse_f64_ascii_bytes(bytes : Bytes) : Float64?
      len = bytes.size
      return nil if len == 0
      ptr = bytes.to_unsafe

      # Validate strictly decimal/exponent float characters (reject whitespace, hex floats, nan/inf).
      has_digit = false
      i = 0
      while i < len
        b = ptr[i]
        if b >= 0x30_u8 && b <= 0x39_u8
          has_digit = true
        elsif b == 0x2E_u8 || b == 0x2D_u8 || b == 0x2B_u8 || b == 0x65_u8 || b == 0x45_u8
          # '.', '-', '+', 'e', 'E'
        else
          return nil
        end
        i += 1
      end
      return nil unless has_digit

      if len < 64
        buf = uninitialized StaticArray(UInt8, 64)
        Intrinsics.memcpy(buf.to_unsafe.as(Void*), ptr.as(Void*), len.to_u64, false)
        buf[len] = 0_u8
        end_ptr = Pointer(UInt8).null
        val = LibC.strtod(buf.to_unsafe, pointerof(end_ptr))
        return nil unless (end_ptr - buf.to_unsafe) == len
        return nil if val.nan?
        val
      else
        String.new(bytes).to_f64?
      end
    end

    # Fast streaming element/key count over a JSON array or object slice.
    private def self.fast_json_length(bytes : Bytes) : Int64?
      len = bytes.size
      return nil if len == 0
      ptr = bytes.to_unsafe
      pos = json_skip_ws(ptr, len, 0)
      return nil if pos >= len

      first = ptr[pos]
      if first == 0x5B_u8 # '['
        pos = json_skip_ws(ptr, len, pos + 1)
        return nil if pos >= len
        return 0_i64 if ptr[pos] == 0x5D_u8 && json_skip_ws(ptr, len, pos + 1) == len # ']'
        return nil if ptr[pos] == 0x5D_u8
        count = 0_i64
        loop do
          pos = json_skip_value(ptr, len, pos)
          return nil if pos < 0
          count += 1_i64
          pos = json_skip_ws(ptr, len, pos)
          return nil if pos >= len
          if ptr[pos] == 0x2C_u8 # ','
            pos = json_skip_ws(ptr, len, pos + 1)
            return nil if pos >= len
          elsif ptr[pos] == 0x5D_u8 # ']'
            return json_skip_ws(ptr, len, pos + 1) == len ? count : nil
          else
            return nil
          end
        end
      elsif first == 0x7B_u8 # '{'
        pos = json_skip_ws(ptr, len, pos + 1)
        return nil if pos >= len
        return 0_i64 if ptr[pos] == 0x7D_u8 && json_skip_ws(ptr, len, pos + 1) == len # '}'
        return nil if ptr[pos] == 0x7D_u8
        count = 0_i64
        loop do
          return nil unless ptr[pos] == 0x22_u8 # '"'
          after_quote, _ = json_scan_string_end(ptr, len, pos)
          return nil if after_quote < 0
          pos = json_skip_ws(ptr, len, after_quote)
          return nil if pos >= len || ptr[pos] != 0x3A_u8 # ':'
          pos = json_skip_ws(ptr, len, pos + 1)
          return nil if pos >= len
          pos = json_skip_value(ptr, len, pos)
          return nil if pos < 0
          count += 1_i64
          pos = json_skip_ws(ptr, len, pos)
          return nil if pos >= len
          if ptr[pos] == 0x2C_u8 # ','
            pos = json_skip_ws(ptr, len, pos + 1)
            return nil if pos >= len
          elsif ptr[pos] == 0x7D_u8 # '}'
            return json_skip_ws(ptr, len, pos + 1) == len ? count : nil
          else
            return nil
          end
        end
      else
        nil
      end
    end

    # Fast streaming top-level key extractor over a JSON object slice.
    # Writes compact JSON array `["k1","k2"]` into `io` without parsing nested values.
    # Returns `false` if not an object or if malformed/escaped (caller can fallback/null).
    private def self.fast_json_keys_into(bytes : Bytes, io : IO::Memory) : Bool
      len = bytes.size
      return false if len == 0
      ptr = bytes.to_unsafe
      pos = json_skip_ws(ptr, len, 0)
      return false if pos >= len || ptr[pos] != 0x7B_u8 # '{'

      pos = json_skip_ws(ptr, len, pos + 1)
      return false if pos >= len
      io.clear
      io.write_byte(0x5B_u8) # '['
      if ptr[pos] == 0x7D_u8 # '}'
        return false unless json_skip_ws(ptr, len, pos + 1) == len
        io.write_byte(0x5D_u8) # ']'
        return true
      end

      first_key = true
      loop do
        return false unless ptr[pos] == 0x22_u8 # '"'
        after_quote, has_esc = json_scan_string_end(ptr, len, pos)
        return false if after_quote < 0

        io.write_byte(0x2C_u8) unless first_key # ','
        first_key = false
        if !has_esc
          io.write(Bytes.new(ptr + pos, after_quote - pos))
        else
          unesc = json_unescape_string_slice(Bytes.new(ptr + pos, after_quote - pos))
          return false unless unesc
          unesc.to_json(io)
        end

        pos = json_skip_ws(ptr, len, after_quote)
        return false if pos >= len || ptr[pos] != 0x3A_u8 # ':'
        pos = json_skip_ws(ptr, len, pos + 1)
        return false if pos >= len
        pos = json_skip_value(ptr, len, pos)
        return false if pos < 0
        pos = json_skip_ws(ptr, len, pos)
        return false if pos >= len
        if ptr[pos] == 0x2C_u8 # ','
          pos = json_skip_ws(ptr, len, pos + 1)
          return false if pos >= len
        elsif ptr[pos] == 0x7D_u8 # '}'
          return false unless json_skip_ws(ptr, len, pos + 1) == len
          io.write_byte(0x5D_u8) # ']'
          return true
        else
          return false
        end
      end
    end

    # Zero-copy helper to read UTF-8 JSON bytes for row `i` without allocating `String`.
    @[AlwaysInline]
    private def self.read_json_bytes(arr : Arrow::ColumnArray, row : Int32) : Bytes?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Arrow::NullColumnArray) || arr.null?(row)
      case arr
      when Arrow::Utf8ViewArray
        arr.raw_bytes(row)
      when Arrow::DictionaryArray
        arr.value_string_at?(row).try(&.to_slice)
      else
        raise TypeError.new("Expected Utf8ViewArray, got #{arr.data_type}")
      end
    end

    # Resolves constant vs per-row JSON path arguments once before the row loop.
    private def self.resolve_constant_json_path(path_arg : Arrow::ColumnArray) : {Bool, ParsedJsonPath?}
      if path_arg.is_a?(Arrow::ConstantArray)
        p = read_string(path_arg, 0)
        {true, p ? parse_json_path_spec(p) : nil}
      elsif path_arg.is_a?(Arrow::NullColumnArray)
        {true, nil}
      else
        {false, nil}
      end
    end

    # Registers all vectorized built-in SQL UDFs (JSON, string, date/time, math,
    # nested, crypto/hash, observability, and Variant) on `session`.
    def self.register_all(session : Session) : Nil
      register_json_functions(session)
      register_string_functions(session)
      register_datetime_functions(session)
      register_math_functions(session)
      register_nested_functions(session)
      register_crypto_functions(session)
      register_observability_functions(session)
      register_variant_functions(session)
    end

    # ------------------------------------------------------------------
    # JSON Functions (Zero-DOM Streaming UTF-8 Byte Navigator)
    # ------------------------------------------------------------------
    private def self.register_json_functions(session : Session) : Nil
      session.register_udf("json_get", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("json_get expects 2 arguments (json_str, path)") unless args.size == 2
        doc_arg = args[0]
        path_arg = args[1]
        len = doc_arg.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        const_path, const_spec = resolve_constant_json_path(path_arg)
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        begin
          if const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              unless const_path
                path = read_string(path_arg, i)
                if path.nil?
                  builder.append_null
                  next
                end
                if path != last_path
                  last_path = path
                  cached_spec = parse_json_path_spec(path)
                end
              end

              if slice = extract_json_slice(doc_bytes, cached_spec)
                b0 = slice[0]
                if b0 == 0x22_u8 # '"'
                  if json_bytes_has_escape?(slice[1, slice.size - 2])
                    if norm = json_normalize_slice(slice)
                      builder.append(norm)
                    else
                      builder.append_null
                    end
                  else
                    builder.append_bytes(slice)
                  end
                elsif b0 == 0x7B_u8 || b0 == 0x5B_u8 # '{' or '['
                  if json_compound_has_unquoted_ws?(slice)
                    if norm = json_normalize_slice(slice)
                      builder.append(norm)
                    else
                      builder.append_null
                    end
                  else
                    builder.append_bytes(slice)
                  end
                elsif (b0 == 0x2D_u8 || (b0 >= 0x30_u8 && b0 <= 0x39_u8)) && json_bytes_has_exponent?(slice)
                  if norm = json_normalize_slice(slice)
                    builder.append(norm)
                  else
                    builder.append_null
                  end
                else
                  builder.append_bytes(slice)
                end
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_str", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("json_get_str expects 2 arguments (json_str, path)") unless args.size == 2
        doc_arg = args[0]
        path_arg = args[1]
        len = doc_arg.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        const_path, const_spec = resolve_constant_json_path(path_arg)
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        begin
          if const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              unless const_path
                path = read_string(path_arg, i)
                if path.nil?
                  builder.append_null
                  next
                end
                if path != last_path
                  last_path = path
                  cached_spec = parse_json_path_spec(path)
                end
              end

              if slice = extract_json_slice(doc_bytes, cached_spec)
                b0 = slice[0]
                if b0 == 0x22_u8 # '"'
                  inner = slice[1, slice.size - 2]
                  if json_bytes_has_escape?(inner)
                    if unesc = json_unescape_string_slice(slice)
                      builder.append(unesc)
                    else
                      builder.append_null
                    end
                  else
                    builder.append_bytes(inner)
                  end
                elsif b0 == 0x74_u8 || b0 == 0x66_u8 # 't' or 'f'
                  builder.append_bytes(slice)
                elsif b0 == 0x2D_u8 || (b0 >= 0x30_u8 && b0 <= 0x39_u8)
                  if json_bytes_has_exponent?(slice)
                    if f = parse_f64_ascii_bytes(slice)
                      builder.append(f.to_s)
                    else
                      builder.append_null
                    end
                  else
                    builder.append_bytes(slice)
                  end
                else
                  builder.append_null
                end
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_int", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("json_get_int expects 2 arguments (json_str, path)") unless args.size == 2
        doc_arg = args[0]
        path_arg = args[1]
        len = doc_arg.length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        const_path, const_spec = resolve_constant_json_path(path_arg)
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        begin
          if const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              unless const_path
                path = read_string(path_arg, i)
                if path.nil?
                  builder.append_null
                  next
                end
                if path != last_path
                  last_path = path
                  cached_spec = parse_json_path_spec(path)
                end
              end

              if slice = extract_json_slice(doc_bytes, cached_spec)
                b0 = slice[0]
                if b0 == 0x2D_u8 || (b0 >= 0x30_u8 && b0 <= 0x39_u8)
                  if v = parse_i64_ascii_bytes(slice)
                    builder.append(v)
                  elsif f = parse_f64_ascii_bytes(slice)
                    builder.append(f.to_i64)
                  else
                    builder.append_null
                  end
                elsif b0 == 0x22_u8 # '"'
                  inner = slice[1, slice.size - 2]
                  parsed = if json_bytes_has_escape?(inner)
                             json_unescape_string_slice(slice).try(&.to_i64?)
                           else
                             parse_i64_ascii_bytes(inner)
                           end
                  if parsed
                    builder.append(parsed)
                  else
                    builder.append_null
                  end
                else
                  builder.append_null
                end
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_float", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("json_get_float expects 2 arguments (json_str, path)") unless args.size == 2
        doc_arg = args[0]
        path_arg = args[1]
        len = doc_arg.length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        const_path, const_spec = resolve_constant_json_path(path_arg)
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        begin
          if const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              unless const_path
                path = read_string(path_arg, i)
                if path.nil?
                  builder.append_null
                  next
                end
                if path != last_path
                  last_path = path
                  cached_spec = parse_json_path_spec(path)
                end
              end

              if slice = extract_json_slice(doc_bytes, cached_spec)
                b0 = slice[0]
                if b0 == 0x2D_u8 || (b0 >= 0x30_u8 && b0 <= 0x39_u8)
                  if f = parse_f64_ascii_bytes(slice)
                    builder.append(f)
                  else
                    builder.append_null
                  end
                elsif b0 == 0x22_u8 # '"'
                  inner = slice[1, slice.size - 2]
                  parsed = if json_bytes_has_escape?(inner)
                             json_unescape_string_slice(slice).try(&.to_f64?)
                           else
                             parse_f64_ascii_bytes(inner)
                           end
                  if parsed
                    builder.append(parsed)
                  else
                    builder.append_null
                  end
                else
                  builder.append_null
                end
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_get_bool", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("json_get_bool expects 2 arguments (json_str, path)") unless args.size == 2
        doc_arg = args[0]
        path_arg = args[1]
        len = doc_arg.length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        const_path, const_spec = resolve_constant_json_path(path_arg)
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        begin
          if const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              unless const_path
                path = read_string(path_arg, i)
                if path.nil?
                  builder.append_null
                  next
                end
                if path != last_path
                  last_path = path
                  cached_spec = parse_json_path_spec(path)
                end
              end

              if slice = extract_json_slice(doc_bytes, cached_spec)
                b0 = slice[0]
                if b0 == 0x74_u8 # 't'
                  builder.append(true)
                elsif b0 == 0x66_u8 # 'f'
                  builder.append(false)
                elsif b0 == 0x22_u8 # '"'
                  inner = slice[1, slice.size - 2]
                  if inner.size == 4 && inner == "true".to_slice
                    builder.append(true)
                  elsif inner.size == 5 && inner == "false".to_slice
                    builder.append(false)
                  else
                    builder.append_null
                  end
                else
                  builder.append_null
                end
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_length", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("json_length expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        doc_arg = args[0]
        len = doc_arg.length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        has_path = args.size == 2
        const_path, const_spec = has_path ? resolve_constant_json_path(args[1]) : {true, ParsedJsonPath.new([] of JsonPathStep)}
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        begin
          if has_path && const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              target = if has_path
                         unless const_path
                           path = read_string(args[1], i)
                           if path.nil?
                             builder.append_null
                             next
                           end
                           if path != last_path
                             last_path = path
                             cached_spec = parse_json_path_spec(path)
                           end
                         end
                         extract_json_slice(doc_bytes, cached_spec)
                       else
                         doc_bytes
                       end
              if target && (n = fast_json_length(target))
                builder.append(n)
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      session.register_udf("json_keys", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("json_keys expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        doc_arg = args[0]
        len = doc_arg.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        has_path = args.size == 2
        const_path, const_spec = has_path ? resolve_constant_json_path(args[1]) : {true, ParsedJsonPath.new([] of JsonPathStep)}
        last_path : String? = nil
        cached_spec = const_spec || ParsedJsonPath.new([] of JsonPathStep)
        fast_doc = doc_arg.is_a?(Arrow::Utf8ViewArray) ? doc_arg : nil
        key_io = IO::Memory.new(128)
        begin
          if has_path && const_path && const_spec.nil?
            len.times { builder.append_null }
          else
            len.times do |i|
              doc_bytes = if fd = fast_doc
                            fd.null?(i) ? nil : fd.raw_bytes(i)
                          else
                            read_json_bytes(doc_arg, i)
                          end
              if doc_bytes.nil?
                builder.append_null
                next
              end
              target = if has_path
                         unless const_path
                           path = read_string(args[1], i)
                           if path.nil?
                             builder.append_null
                             next
                           end
                           if path != last_path
                             last_path = path
                             cached_spec = parse_json_path_spec(path)
                           end
                         end
                         extract_json_slice(doc_bytes, cached_spec)
                       else
                         doc_bytes
                       end
              if target && fast_json_keys_into(target, key_io)
                builder.append_bytes(key_io.to_slice)
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end
  end
end
