require "queryflow-engine"

module QueryFlow
  module Functions
    # ------------------------------------------------------------------
    # Observability Time-Series Functions (PromQL & OpenTelemetry)
    # ------------------------------------------------------------------

    # Fill policy used by `Functions.time_bucket_gapfill` for missing time buckets.
    #
    # ```
    # strategy = QueryFlow::Functions::GapfillStrategy.parse("locf")
    # series = QueryFlow::Functions.time_bucket_gapfill(
    #   [0_i64, 20_i64],
    #   [1.0_f64.as(Float64?), 3.0_f64.as(Float64?)],
    #   0_i64,
    #   20_i64,
    #   10_i64,
    #   strategy,
    # )
    # series.values # => [1.0, 1.0, 3.0]
    # ```
    enum GapfillStrategy : UInt8
      # Emit `nil` (`NULL`) for missing buckets.
      Null
      # Emit `0.0` for missing buckets.
      Zero
      # Last Observation Carried Forward (`locf` / `ffill`).
      Locf

      # Parses `"null"`/`"none"`, `"zero"`/`"0"`, or `"locf"`/`"carry"`/`"ffill"`.
      def self.parse(s : String) : GapfillStrategy
        case s.strip.downcase
        when "null", "none" then Null
        when "zero", "0"    then Zero
        when "locf", "carry", "ffill"
          Locf
        else
          raise ArgumentError.new("Unsupported gapfill strategy #{s.inspect}; expected 'null', 'zero', or 'locf'")
        end
      end
    end

    # Result of `Functions.time_bucket_gapfill` holding aligned bucket
    # timestamps and gap-filled nullable values.
    struct GapfillSeries
      # Regular bucket start timestamps in nanoseconds.
      getter timestamps : Array(Int64)
      # Gap-filled values corresponding element-for-element to `#timestamps`.
      getter values : Array(Float64?)

      # Creates a `GapfillSeries` pairing aligned bucket `timestamps` with gap-filled `values`.
      def initialize(@timestamps : Array(Int64), @values : Array(Float64?))
      end
    end

    # Computes total counter increase over `(values, timestamps_ns)` with PromQL
    # counter-reset detection: whenever `curr < prev`, `curr` is treated as the
    # post-reset delta from 0.
    def self.prom_increase(values : Array(Float64), timestamps_ns : Array(Int64)) : Float64?
      n = Math.min(values.size, timestamps_ns.size)
      return nil if n < 2

      total = 0.0
      prev = values[0]
      i = 1
      while i < n
        curr = values[i]
        if curr < prev
          # Counter reset detected: count value accumulated since reset at 0
          total += curr
        else
          total += (curr - prev)
        end
        prev = curr
        i += 1
      end
      total
    end

    # Computes per-second average counter increase (`increase / duration_seconds`)
    # with counter-reset detection.
    def self.prom_rate(values : Array(Float64), timestamps_ns : Array(Int64)) : Float64?
      n = Math.min(values.size, timestamps_ns.size)
      return nil if n < 2

      dt_ns = timestamps_ns[n - 1] - timestamps_ns[0]
      return nil if dt_ns <= 0_i64

      inc = prom_increase(values, timestamps_ns)
      return nil unless inc
      inc / (dt_ns.to_f64 / 1_000_000_000.0)
    end

    # Computes instantaneous per-second counter rate using the last two points,
    # handling counter resets cleanly.
    def self.prom_irate(values : Array(Float64), timestamps_ns : Array(Int64)) : Float64?
      n = Math.min(values.size, timestamps_ns.size)
      return nil if n < 2

      dt_ns = timestamps_ns[n - 1] - timestamps_ns[n - 2]
      return nil if dt_ns <= 0_i64

      prev = values[n - 2]
      curr = values[n - 1]
      diff = curr < prev ? curr : (curr - prev)
      diff / (dt_ns.to_f64 / 1_000_000_000.0)
    end

    # Computes gauge delta (`last - first`) without counter-reset adjustment.
    def self.prom_delta(values : Array(Float64), timestamps_ns : Array(Int64)) : Float64?
      n = Math.min(values.size, timestamps_ns.size)
      return nil if n < 2
      values[n - 1] - values[0]
    end

    # Computes quantile `q` from an explicit-bucket histogram using linear
    # interpolation. Supports both:
    # - Prometheus cumulative format (`bounds.size == counts.size`, typically ending with `+Inf`)
    # - OTel explicit bucket counts (`counts.size == bounds.size + 1`, non-cumulative per-bucket counts)
    def self.histogram_quantile(q : Float64, bounds : Array(Float64), counts : Array(Float64)) : Float64?
      return Float64::NAN if q.nan?
      return -Float64::INFINITY if q < 0.0
      return Float64::INFINITY if q > 1.0
      return nil if counts.empty?

      eff_bounds : Array(Float64)
      cum_counts : Array(Float64)

      if counts.size == bounds.size + 1
        # OpenTelemetry explicit histogram: convert per-bucket counts to cumulative counts with +Inf top bound
        eff_bounds = bounds.dup
        eff_bounds << Float64::INFINITY
        cum_counts = Array(Float64).new(counts.size)
        acc = 0.0
        counts.each do |c|
          acc += Math.max(0.0, c)
          cum_counts << acc
        end
      elsif counts.size == bounds.size
        eff_bounds = bounds
        # Enforce monotonic cumulative counts (PromQL spec)
        cum_counts = Array(Float64).new(counts.size)
        prev_c = 0.0
        counts.each do |c|
          m = c > prev_c ? c : prev_c
          cum_counts << m
          prev_c = m
        end
      else
        raise ArgumentError.new("histogram_quantile expects counts.size == bounds.size or bounds.size + 1, got bounds=#{bounds.size}, counts=#{counts.size}")
      end

      total = cum_counts.last
      return nil if total <= 0.0

      # Find first bucket whose cumulative count >= rank
      rank = q * total
      idx = 0
      while idx < cum_counts.size - 1 && cum_counts[idx] < rank
        idx += 1
      end

      # If landed in the +Inf overflow bucket, return highest finite bound (PromQL behavior)
      if eff_bounds[idx].infinite?
        return idx > 0 ? eff_bounds[idx - 1] : Float64::NAN
      end

      if idx == 0
        # First bucket: interpolate from 0.0 if upper bound > 0, else return upper bound
        upper = eff_bounds[0]
        return upper if upper <= 0.0
        b_cnt = cum_counts[0]
        return upper if b_cnt <= 0.0
        return upper * (rank / b_cnt)
      end

      lower = eff_bounds[idx - 1]
      upper = eff_bounds[idx]
      prev_cnt = cum_counts[idx - 1]
      bucket_cnt = cum_counts[idx] - prev_cnt
      return lower if bucket_cnt <= 0.0

      lower + (upper - lower) * ((rank - prev_cnt) / bucket_cnt)
    end

    # Computes quantile `q` from an OpenTelemetry ExponentialHistogram.
    #
    # Bucket base is `b = 2^(2^(-scale))`:
    # - Positive bucket `i` (`k = pos_offset + i`) covers `(b^k, b^(k+1)]`
    # - Zero bucket covers `[-zero_threshold, +zero_threshold]`
    # - Negative bucket `i` (`k = neg_offset + i`) covers `[-b^(k+1), -b^k)`
    def self.exp_histogram_quantile(
      q : Float64,
      scale : Int32,
      zero_count : Int64 | UInt64 | Float64,
      zero_threshold : Float64,
      pos_offset : Int32,
      pos_counts : Array(Float64),
      neg_offset : Int32 = 0,
      neg_counts : Array(Float64) = [] of Float64,
    ) : Float64?
      return Float64::NAN if q.nan?
      return -Float64::INFINITY if q < 0.0
      return Float64::INFINITY if q > 1.0

      zc = Math.max(0.0, zero_count.to_f64)
      total = zc
      neg_counts.each { |c| total += Math.max(0.0, c) }
      pos_counts.each { |c| total += Math.max(0.0, c) }
      return nil if total <= 0.0

      # Compute base = 2^(2^(-scale)) using log2 for numerical stability across positive/negative scales
      inv_factor = Math.exp2(-scale.to_f64)
      rank = q * total
      cum = 0.0

      # 1. Negative buckets in ascending numeric order (highest index = most negative -> index 0 = closest to 0)
      (neg_counts.size - 1).downto(0) do |i|
        c = Math.max(0.0, neg_counts[i])
        next if c == 0.0
        if cum + c >= rank
          k = neg_offset + i
          lo = -Math.exp2((k + 1).to_f64 * inv_factor)
          hi = -Math.exp2(k.to_f64 * inv_factor)
          frac = (rank - cum) / c
          return lo + (hi - lo) * frac
        end
        cum += c
      end

      # 2. Zero bucket: [-zero_threshold, +zero_threshold]
      if zc > 0.0
        if cum + zc >= rank
          return 0.0 if zero_threshold <= 0.0
          lo = -zero_threshold
          hi = zero_threshold
          frac = (rank - cum) / zc
          return lo + (hi - lo) * frac
        end
        cum += zc
      end

      # 3. Positive buckets in ascending numeric order (index 0 -> pos_counts.size - 1)
      pos_counts.each_with_index do |raw_c, i|
        c = Math.max(0.0, raw_c)
        next if c == 0.0
        if cum + c >= rank || i == pos_counts.size - 1
          k = pos_offset + i
          lo = Math.exp2(k.to_f64 * inv_factor)
          hi = Math.exp2((k + 1).to_f64 * inv_factor)
          frac = ((rank - cum) / c).clamp(0.0, 1.0)
          return lo + (hi - lo) * frac
        end
        cum += c
      end

      0.0
    end

    # Gap-fills missing time buckets in `[start_ts, end_ts]` stepping by `step_ns`
    # using `GapfillStrategy::Null`, `GapfillStrategy::Zero`, or `GapfillStrategy::Locf`.
    def self.time_bucket_gapfill(
      timestamps : Array(Int64),
      values : Array(Float64?),
      start_ts : Int64,
      end_ts : Int64,
      step_ns : Int64,
      strategy : GapfillStrategy = GapfillStrategy::Null,
    ) : GapfillSeries
      raise ArgumentError.new("time_bucket_gapfill step_ns must be > 0, got #{step_ns}") if step_ns <= 0_i64
      return GapfillSeries.new([] of Int64, [] of Float64?) if end_ts < start_ts

      n_buckets = ((end_ts - start_ts) // step_ns + 1_i64)
      raise ArgumentError.new("time_bucket_gapfill exceeds maximum bucket limit (1_000_000)") if n_buckets > 1_000_000_i64

      lookup = Hash(Int64, Float64?).new
      m = Math.min(timestamps.size, values.size)
      m.times do |i|
        ts = timestamps[i]
        # Snap timestamp to its bucket grid offset relative to start_ts
        next if ts < start_ts || ts > end_ts
        bucket = start_ts + ((ts - start_ts) // step_ns) * step_ns
        lookup[bucket] = values[i]
      end

      out_ts = Array(Int64).new(n_buckets.to_i32)
      out_vals = Array(Float64?).new(n_buckets.to_i32)
      last_seen : Float64? = nil

      t = start_ts
      while t <= end_ts
        out_ts << t
        if lookup.has_key?(t)
          v = lookup[t]
          if v.nil?
            case strategy
            when .zero? then out_vals << 0.0
            when .locf? then out_vals << last_seen
            else             out_vals << nil
            end
          else
            last_seen = v
            out_vals << v
          end
        else
          case strategy
          when .zero? then out_vals << 0.0
          when .locf? then out_vals << last_seen
          else             out_vals << nil
          end
        end
        t += step_ns
      end

      GapfillSeries.new(out_ts, out_vals)
    end

    # Default maximum regex pattern byte length accepted by ReDoS-guarded regex helpers (`1_024` bytes).
    DEFAULT_MAX_REGEX_PATTERN_LEN = 1_024
    # Default maximum input string byte length accepted by ReDoS-guarded regex helpers (`65_536` bytes).
    DEFAULT_MAX_REGEX_INPUT_LEN = 65_536
    # Default maximum bounded quantifier repetition count `{n,m}` permitted by `validate_safe_regex!` (`100`).
    DEFAULT_MAX_REGEX_REPEAT = 100

    # Validates that `pattern` is free of common catastrophic-backtracking (ReDoS)
    # constructs: oversized patterns, backreferences, huge bounded repetitions,
    # nested quantifiers `(a+)+`, and quantified alternations `(a|ab)+`.
    def self.validate_safe_regex!(
      pattern : String,
      max_pattern_len : Int32 = DEFAULT_MAX_REGEX_PATTERN_LEN,
      max_repeat : Int32 = DEFAULT_MAX_REGEX_REPEAT,
    ) : Nil
      if pattern.bytesize > max_pattern_len
        raise ArgumentError.new("Unsafe regex pattern: length #{pattern.bytesize} exceeds limit #{max_pattern_len}")
      end

      # Track per-group state: {has_quantifier, has_alternation}
      group_stack = [] of {Bool, Bool}
      in_char_class = false
      chars = pattern.chars
      i = 0
      n = chars.size

      while i < n
        ch = chars[i]
        if ch == '\\'
          if i + 1 < n
            nxt = chars[i + 1]
            # Reject backreferences `\1`..`\9` or `\k<name>` (NP-complete matching!)
            if !in_char_class && ((nxt >= '1' && nxt <= '9') || nxt == 'k')
              raise ArgumentError.new("Unsafe regex pattern: backreferences are disallowed (ReDoS guard)")
            end
          end
          i += 2
          next
        end

        if in_char_class
          in_char_class = false if ch == ']'
          i += 1
          next
        end

        case ch
        when '['
          in_char_class = true
        when '('
          group_stack << {false, false}
          if group_stack.size > 16
            raise ArgumentError.new("Unsafe regex pattern: nesting depth exceeds 16 (ReDoS guard)")
          end
        when '|'
          if !group_stack.empty?
            q, _ = group_stack[-1]
            group_stack[-1] = {q, true}
          end
        when ')'
          unless group_stack.empty?
            inner_quant, inner_alt = group_stack.pop
            # Check if a quantifier immediately follows this closing parenthesis
            next_i = i + 1
            if next_i < n && quantifier_start?(chars[next_i])
              if inner_quant
                raise ArgumentError.new("Unsafe regex pattern: nested quantifier detected (ReDoS guard)")
              end
              if inner_alt
                raise ArgumentError.new("Unsafe regex pattern: quantified alternation detected (ReDoS guard)")
              end
              unless group_stack.empty?
                _, pa = group_stack[-1]
                group_stack[-1] = {true, pa}
              end
            elsif inner_quant && !group_stack.empty?
              _, pa = group_stack[-1]
              group_stack[-1] = {true, pa}
            end
          end
        when '*', '+', '?'
          # Reject adjacent unescaped quantifiers like `++` / `*+` (except lazy `?` after `*`/`+`)
          if !group_stack.empty? && !(ch == '?' && i > 0 && (chars[i - 1] == '*' || chars[i - 1] == '+' || chars[i - 1] == '}'))
            _, pa = group_stack[-1]
            group_stack[-1] = {true, pa}
          end
        when '{'
          close = pattern.index('}', i + 1)
          if close
            body = pattern[(i + 1)...close]
            parts = body.split(',', 2)
            parts.each do |p|
              s = p.strip
              next if s.empty?
              if num = s.to_i32?
                if num > max_repeat
                  raise ArgumentError.new("Unsafe regex pattern: repetition count #{num} exceeds limit #{max_repeat} (ReDoS guard)")
                end
              end
            end
            unless group_stack.empty?
              _, pa = group_stack[-1]
              group_stack[-1] = {true, pa}
            end
            i = close
          end
        end
        i += 1
      end
    end

    # Returns `true` if `ch` starts a regex repetition quantifier (`*`, `+`, or `{`).
    private def self.quantifier_start?(ch : Char) : Bool
      ch == '*' || ch == '+' || ch == '{'
    end

    # ReDoS-guarded regex match helper.
    def self.safe_regexp_match(
      input : String,
      pattern : String,
      max_pattern_len : Int32 = DEFAULT_MAX_REGEX_PATTERN_LEN,
      max_input_len : Int32 = DEFAULT_MAX_REGEX_INPUT_LEN,
    ) : Bool
      if input.bytesize > max_input_len
        raise ArgumentError.new("safe_regexp_match input length #{input.bytesize} exceeds limit #{max_input_len}")
      end
      validate_safe_regex!(pattern, max_pattern_len: max_pattern_len)
      Regex.new(pattern).matches?(input)
    end

    # ------------------------------------------------------------------
    # List-Element Readers for SQL UDF Registration
    # ------------------------------------------------------------------
    # Reads non-null numeric elements of a `ListArray` at `row` as `Array(Float64)`, or `nil` if the list is NULL.
    private def self.read_float_list(arr : Arrow::ColumnArray, row : Int32) : Array(Float64)?
      if arr.is_a?(Arrow::ConstantArray)
        return read_float_list(arr.value, 0)
      end
      return nil if arr.null?(row)
      la = arr.as(Arrow::ListArray)
      s, e = la.value_range(row)
      vals = Array(Float64).new(e - s)
      k = s
      while k < e
        if v = read_float64(la.values, k)
          vals << v
        end
        k += 1
      end
      vals
    end

    # Reads nullable numeric elements of a `ListArray` at `row` as `Array(Float64?)`, or `nil` if the list is NULL.
    private def self.read_nullable_float_list(arr : Arrow::ColumnArray, row : Int32) : Array(Float64?)?
      if arr.is_a?(Arrow::ConstantArray)
        return read_nullable_float_list(arr.value, 0)
      end
      return nil if arr.null?(row)
      la = arr.as(Arrow::ListArray)
      s, e = la.value_range(row)
      vals = Array(Float64?).new(e - s)
      k = s
      while k < e
        vals << read_float64(la.values, k)
        k += 1
      end
      vals
    end

    # Reads non-null integer elements of a `ListArray` at `row` as `Array(Int64)`, or `nil` if the list is NULL.
    private def self.read_int64_list(arr : Arrow::ColumnArray, row : Int32) : Array(Int64)?
      if arr.is_a?(Arrow::ConstantArray)
        return read_int64_list(arr.value, 0)
      end
      return nil if arr.null?(row)
      la = arr.as(Arrow::ListArray)
      s, e = la.value_range(row)
      vals = Array(Int64).new(e - s)
      k = s
      while k < e
        if v = read_int64(la.values, k)
          vals << v
        end
        k += 1
      end
      vals
    end

    # ------------------------------------------------------------------
    # SQL UDF Registration for All Observability Functions
    # ------------------------------------------------------------------
    # Registers PromQL, OpenTelemetry histogram, gapfill, and ReDoS-safe regex
    # SQL UDFs on `session`.
    private def self.register_observability_functions(session : Session) : Nil
      # rate(values_list, timestamps_list) -> Float64
      session.register_udf("rate", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("rate expects 2 arguments (values, timestamps)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            vals = read_float_list(args[0], i)
            ts = read_int64_list(args[1], i)
            if vals && ts && (res = prom_rate(vals, ts))
              builder.append(res)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # irate(values_list, timestamps_list) -> Float64
      session.register_udf("irate", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("irate expects 2 arguments (values, timestamps)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            vals = read_float_list(args[0], i)
            ts = read_int64_list(args[1], i)
            if vals && ts && (res = prom_irate(vals, ts))
              builder.append(res)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # increase(values_list, timestamps_list) -> Float64
      session.register_udf("increase", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("increase expects 2 arguments (values, timestamps)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            vals = read_float_list(args[0], i)
            ts = read_int64_list(args[1], i)
            if vals && ts && (res = prom_increase(vals, ts))
              builder.append(res)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # delta(values_list, timestamps_list) -> Float64
      session.register_udf("delta", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("delta expects 2 arguments (values, timestamps)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            vals = read_float_list(args[0], i)
            ts = read_int64_list(args[1], i)
            if vals && ts && (res = prom_delta(vals, ts))
              builder.append(res)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # histogram_quantile(q, bounds_list, counts_list) -> Float64
      session.register_udf("histogram_quantile", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("histogram_quantile expects 3 arguments (q, bounds, counts)") unless args.size == 3
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            q = read_float64(args[0], i)
            bounds = read_float_list(args[1], i)
            counts = read_float_list(args[2], i)
            if q && bounds && counts && (res = histogram_quantile(q, bounds, counts))
              builder.append(res)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # exp_histogram_quantile(q, scale, zero_count, zero_threshold, pos_offset, pos_counts, neg_offset, neg_counts) -> Float64
      session.register_udf("exp_histogram_quantile", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("exp_histogram_quantile expects 8 arguments (q, scale, zero_count, zero_threshold, pos_offset, pos_counts, neg_offset, neg_counts)") unless args.size == 8
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            q = read_float64(args[0], i)
            scale = read_int64(args[1], i)
            zero_cnt = read_float64(args[2], i)
            zero_thr = read_float64(args[3], i)
            pos_off = read_int64(args[4], i)
            pos_cnts = read_float_list(args[5], i) || [] of Float64
            neg_off = read_int64(args[6], i) || 0_i64
            neg_cnts = read_float_list(args[7], i) || [] of Float64
            if q && scale && zero_cnt && zero_thr && pos_off &&
               (res = exp_histogram_quantile(q, scale.to_i32, zero_cnt, zero_thr, pos_off.to_i32, pos_cnts, neg_off.to_i32, neg_cnts))
              builder.append(res)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # time_bucket_gapfill(timestamps_list, values_list, start_ts, end_ts, step_ns, strategy?) -> List<Float64>
      session.register_udf("time_bucket_gapfill", Arrow::DataType.list(Arrow::DataType.float64)) do |args, pool|
        unless args.size == 5 || args.size == 6
          raise ArgumentError.new("time_bucket_gapfill expects 5 or 6 arguments (timestamps, values, start_ts, end_ts, step_ns, strategy?)")
        end
        len = args[0].length
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        vb = Arrow::PrimitiveArrayBuilder(Float64).new(len * 4, pool: pool)
        begin
          len.times do |i|
            ts = read_int64_list(args[0], i)
            vals = read_nullable_float_list(args[1], i)
            s_ts = read_int64(args[2], i)
            e_ts = read_int64(args[3], i)
            step = read_int64(args[4], i)
            strat_str = args.size == 6 ? (read_string(args[5], i) || "null") : "null"

            if ts && vals && s_ts && e_ts && step
              strat = GapfillStrategy.parse(strat_str)
              series = time_bucket_gapfill(ts, vals, s_ts, e_ts, step, strat)
              series.values.each do |v|
                v.nil? ? vb.append_null : vb.append(v)
              end
              lb.append_list(series.values.size)
            else
              lb.append_null
            end
          end
          child = vb.finish
          begin
            lb.finish(child, Arrow::DataType.list(Arrow::DataType.float64))
          rescue ex
            child.release
            raise ex
          end
        rescue ex
          lb.release
          vb.release
          raise ex
        end
      end

      # safe_regexp_match(str, pattern) -> Boolean (ReDoS-guarded)
      session.register_udf("safe_regexp_match", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("safe_regexp_match expects 2 arguments (str, pattern)") unless args.size == 2
        len = args[0].length
        words = Arrow::ValidityBitmap.words_for_bits(len)
        val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)
        last_pat : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            if s.nil? || pat.nil?
              vb.append(false)
              next
            end
            if s.bytesize > DEFAULT_MAX_REGEX_INPUT_LEN
              raise ArgumentError.new("safe_regexp_match input length #{s.bytesize} exceeds limit #{DEFAULT_MAX_REGEX_INPUT_LEN}")
            end
            if pat != last_pat
              validate_safe_regex!(pat)
              last_pat = pat
              cached_re = Regex.new(pat)
            end
            if cached_re.not_nil!.matches?(s)
              val_ptr[i >> 3] |= (1_u8 << (i & 7))
            end
            vb.append(true)
          end
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
        rescue ex
          val_buf.release
          vb.release
          raise ex
        end
      end
    end
  end
end
