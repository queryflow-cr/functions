require "./helpers"
require "./calendar"

module QueryFlow
  module Functions
    # ------------------------------------------------------------------
    # Date / Time Constants & Conversion Helpers
    # ------------------------------------------------------------------
    # Nanoseconds per microsecond (`1_000`).
    private NS_PER_MICRO = 1_000_i64
    # Nanoseconds per millisecond (`1_000_000`).
    private NS_PER_MILLI = 1_000_000_i64
    # Nanoseconds per second (`1_000_000_000`).
    private NS_PER_SEC = 1_000_000_000_i64
    # Nanoseconds per minute (`60 * NS_PER_SEC`).
    private NS_PER_MIN = 60_i64 * NS_PER_SEC
    # Nanoseconds per hour (`3_600 * NS_PER_SEC`).
    private NS_PER_HOUR = 3_600_i64 * NS_PER_SEC
    # Nanoseconds per 24-hour day (`86_400 * NS_PER_SEC`).
    private NS_PER_DAY = 86_400_i64 * NS_PER_SEC
    # Seconds per 24-hour day (`86_400`).
    private SECS_PER_DAY = 86_400_i64

    # Converts a raw `Int64` epoch timestamp in `unit` to a UTC `Time`.
    private def self.timestamp_int64_to_time(raw : Int64, unit : Arrow::TimeUnit) : Time
      case unit
      when .second?
        Time.unix(raw)
      when .millisecond?
        Time.unix_ms(raw)
      when .microsecond?
        secs = raw // 1_000_000_i64
        rem_us = raw % 1_000_000_i64
        Time.unix(secs) + (rem_us * 1_000_i64).nanoseconds
      when .nanosecond?
        Time.unix_ns(raw)
      else
        Time.unix_ns(raw)
      end
    end

    # Converts a `Time` into an `Int64` epoch value scaled to `unit`, raising
    # `ArithmeticError` on `Int64` nanosecond overflow.
    private def self.time_to_timestamp_int64(t : Time, unit : Arrow::TimeUnit) : Int64
      case unit
      when .second?
        t.to_unix
      when .millisecond?
        t.to_unix_ms
      when .microsecond?
        t.to_unix * 1_000_000_i64 + (t.nanosecond // 1_000).to_i64
      when .nanosecond?
        ns = t.to_unix_ns
        if ns < Int64::MIN || ns > Int64::MAX
          raise ArithmeticError.new("Timestamp #{t} out of Int64 nanosecond range")
        end
        ns.to_i64
      else
        ns = t.to_unix_ns
        if ns < Int64::MIN || ns > Int64::MAX
          raise ArithmeticError.new("Timestamp #{t} out of Int64 nanosecond range")
        end
        ns.to_i64
      end
    end

    # Converts a `Time` into a `Date32` (`Int32` days since 1970-01-01).
    private def self.time_to_date32(t : Time) : Int32
      (t.to_unix // SECS_PER_DAY).to_i32
    end

    # Reads row `row` of `arr` (Timestamp, Date32, numeric epoch, or ISO-8601
    # string) as a nullable UTC `Time`.
    private def self.read_time(
      arr : Arrow::ColumnArray,
      row : Int32,
      int_default_unit : Arrow::TimeUnit = Arrow::TimeUnit::Nanosecond,
    ) : Time?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Arrow::NullColumnArray) || arr.null?(row)

      dt = arr.data_type
      if dt.kind.date32?
        days = arr.as(Arrow::Int32Array).raw_value(row).to_i64
        return Time.unix(days * SECS_PER_DAY)
      elsif dt.kind.timestamp?
        raw = arr.as(Arrow::Int64Array).raw_value(row)
        return timestamp_int64_to_time(raw, dt.time_unit || Arrow::TimeUnit::Nanosecond)
      end

      case arr
      when Arrow::Int64Array
        timestamp_int64_to_time(arr.raw_value(row), int_default_unit)
      when Arrow::Int32Array
        timestamp_int64_to_time(arr.raw_value(row).to_i64, int_default_unit)
      when Arrow::Float64Array
        v = arr.raw_value(row)
        secs = v.floor.to_i64
        nanos = ((v - secs.to_f64) * 1_000_000_000.0).round.to_i64
        Time.unix(secs) + nanos.nanoseconds
      when Arrow::Float32Array
        v = arr.raw_value(row).to_f64
        secs = v.floor.to_i64
        nanos = ((v - secs.to_f64) * 1_000_000_000.0).round.to_i64
        Time.unix(secs) + nanos.nanoseconds
      when Arrow::Utf8ViewArray
        parse_timestamp_string(String.new(arr.raw_bytes(row)))
      else
        raise TypeError.new("Expected Timestamp, Date32, numeric, or string array, got #{dt}")
      end
    end

    # Regular expression matching ISO-8601 / SQL date and timestamp strings with
    # optional fractional seconds and timezone offsets.
    private ISO_TS_REGEX = /\A(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?(Z|[+-]\d{2}:?\d{2})?\z/

    # Translates Chrono/PostgreSQL `%f` microsecond specifiers into Crystal's `%6N`.
    private def self.normalize_strftime_format(fmt : String) : String
      # Chrono/PostgreSQL/Python '%f' (microseconds) -> Crystal '%6N'
      fmt.gsub("%f", "%6N")
    end

    # Parses `s` into a UTC `Time` using explicit `formats` (when given) or
    # standard ISO-8601 / RFC-3339 parsing.
    private def self.parse_timestamp_string(s : String, formats : Array(String)? = nil) : Time
      trimmed = s.strip
      if fmts = formats
        fmts.each do |fmt|
          begin
            return Time.parse_utc(trimmed, normalize_strftime_format(fmt))
          rescue Time::Format::Error
          end
        end
        raise ArgumentError.new("Failed to parse timestamp #{s.inspect} with formats #{fmts.inspect}")
      end

      if md = ISO_TS_REGEX.match(trimmed)
        year = md[1].to_i32
        month = md[2].to_i32
        day = md[3].to_i32
        hour = md[4]?.try(&.to_i32) || 0
        min = md[5]?.try(&.to_i32) || 0
        sec = md[6]?.try(&.to_i32) || 0
        nanos = if frac = md[7]?
                  padded = frac.ljust(9, '0')[0, 9]
                  padded.to_i32
                else
                  0
                end
        t = Time.utc(year, month, day, hour, min, sec, nanosecond: nanos)
        if tz = md[8]?
          if tz != "Z"
            sign = tz[0] == '-' ? -1 : 1
            tz_clean = tz[1..].delete(':')
            tz_h = tz_clean[0, 2].to_i32
            tz_m = tz_clean[2, 2].to_i32
            offset_sec = sign * (tz_h * 3600 + tz_m * 60)
            t = t - offset_sec.seconds
          end
        end
        return t
      end

      begin
        Time.parse_rfc3339(trimmed).to_utc
      rescue Time::Format::Error
        raise ArgumentError.new("Invalid timestamp string: #{s.inspect}")
      end
    end

    # Parses the unit argument of `function`, for each row.
    private def self.time_parts(units : Arrow::ColumnArray, function : String, truncate : Bool = false) : ParsedArgument(TimePart)
      ParsedArgument(TimePart).new(units) do |name|
        part = TimePart.from_name?(name)
        raise ArgumentError.new("Unsupported #{function}: #{name.inspect}") if part.nil? || (truncate && !part.truncatable?)
        part
      end
    end

    # Returns the date or timestamp in `row` as ticks since 1970, of which there
    # are `ticks_per_day`. Returns `nil` for other values, which `read_time` handles.
    private def self.read_ticks(column : Arrow::ColumnArray, row : Int32, ticks_per_day : Int64) : Int64?
      column, row = unwrap_row(column, row)
      return nil if column.null?(row) || Calendar.ticks_per_day?(column.data_type) != ticks_per_day
      ticks = case column
              when Arrow::Int64Array then column.raw_value(row)
              when Arrow::Int32Array then column.raw_value(row).to_i64
              end
      ticks if ticks && Calendar.in_range?(ticks, ticks_per_day)
    end

    # Returns the time in `row` as its day since 1970 and the nanoseconds into
    # that day, or `nil` if it is NULL.
    private def self.read_day(column : Arrow::ColumnArray, row : Int32, ticks_per_day : Int64) : {Int64, Int64}?
      if ticks = read_ticks(column, row, ticks_per_day)
        return Calendar.split(ticks, ticks_per_day)
      end
      read_time(column, row).try { |time| {time.to_unix // SECS_PER_DAY, time_of_day_ns(time.to_utc)} }
    end

    # Builds a column of `length` rows from the block's results, where `nil` is NULL.
    private def self.build_time_column(type : T.class, data_type : Arrow::DataType, length : Int32, pool : Arrow::MemoryPool, & : Int32 -> T?) : Arrow::ColumnArray forall T
      builder = Arrow::PrimitiveArrayBuilder(T).new(length, pool: pool, data_type: data_type)
      begin
        length.times do |i|
          if value = yield i
            builder.append(value)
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

    # Parses a human-readable `date_bin` stride string (e.g. `"5 minutes"`, `"1d 2h"`)
    # into a total nanosecond duration.
    private def self.parse_stride_string_ns(s : String) : Int64
      total = 0_i64
      matched = false
      s.scan(/([+-]?\d+)\s*([a-zA-Z]+)/) do |md|
        matched = true
        qty = md[1].to_i64
        unit = md[2].downcase
        mult = case unit
               when "ns", "nsec", "nsecs", "nanosecond", "nanoseconds"   then 1_i64
               when "us", "usec", "usecs", "microsecond", "microseconds" then NS_PER_MICRO
               when "ms", "msec", "msecs", "millisecond", "milliseconds" then NS_PER_MILLI
               when "s", "sec", "secs", "second", "seconds"              then NS_PER_SEC
               when "m", "min", "mins", "minute", "minutes"              then NS_PER_MIN
               when "h", "hr", "hrs", "hour", "hours"                    then NS_PER_HOUR
               when "d", "day", "days"                                   then NS_PER_DAY
               when "w", "wk", "wks", "week", "weeks"                    then 7_i64 * NS_PER_DAY
               else
                 raise ArgumentError.new("Unsupported date_bin stride unit: #{unit.inspect}")
               end
        total += qty * mult
      end
      raise ArgumentError.new("Invalid date_bin stride: #{s.inspect}") unless matched
      total
    end

    # Reads a `date_bin` stride value at `row` from an `IntervalArray`, `Duration`,
    # or integer column as nanoseconds, returning `nil` for SQL NULL.
    private def self.read_stride_ns(arr : Arrow::ColumnArray, row : Int32) : Int64?
      arr, row = unwrap_row(arr, row)
      return nil if arr.is_a?(Arrow::NullColumnArray) || arr.null?(row)
      case arr
      when Arrow::IntervalArray
        case arr.unit
        when .day_time?
          dt = arr.raw_day_time(row)
          dt.days.to_i64 * NS_PER_DAY + dt.milliseconds.to_i64 * NS_PER_MILLI
        when .month_day_nano?
          mdn = arr.raw_month_day_nano(row)
          raise ArgumentError.new("date_bin does not support month-based stride intervals") if mdn.months != 0
          mdn.days.to_i64 * NS_PER_DAY + mdn.nanoseconds
        else
          raise ArgumentError.new("date_bin does not support YearMonth stride intervals")
        end
      when Arrow::Int64Array
        raw = arr.raw_value(row)
        if arr.data_type.kind.duration?
          case arr.data_type.time_unit || Arrow::TimeUnit::Nanosecond
          when .second?      then raw * NS_PER_SEC
          when .millisecond? then raw * NS_PER_MILLI
          when .microsecond? then raw * NS_PER_MICRO
          else                    raw
          end
        else
          raw
        end
      else
        if iv = read_int64(arr, row)
          iv
        else
          nil
        end
      end
    end

    # Returns the elapsed nanoseconds since midnight (`00:00:00`) for `t`.
    private def self.time_of_day_ns(t : Time) : Int64
      ((t.hour.to_i64 * 3600_i64 + t.minute.to_i64 * 60_i64 + t.second.to_i64) * NS_PER_SEC) + t.nanosecond.to_i64
    end

    # Computes the calendar difference `t1 - t2` as an `Arrow::IntervalMonthDayNano`
    # matching PostgreSQL `age(t1, t2)` semantics.
    private def self.compute_calendar_age(t1 : Time, t2 : Time) : Arrow::IntervalMonthDayNano
      if t1 < t2
        return -compute_calendar_age(t2, t1)
      end
      years = t1.year - t2.year
      months = t1.month - t2.month
      days = t1.day - t2.day
      nanos = time_of_day_ns(t1) - time_of_day_ns(t2)

      if nanos < 0
        nanos += NS_PER_DAY
        days -= 1
      end
      if days < 0
        prev_y = t1.month == 1 ? t1.year - 1 : t1.year
        prev_m = t1.month == 1 ? 12 : t1.month - 1
        days += Time.days_in_month(prev_y, prev_m)
        months -= 1
      end
      if months < 0
        months += 12
        years -= 1
      end
      Arrow::IntervalMonthDayNano.new((years * 12 + months).to_i32, days.to_i32, nanos)
    end

    # Registers a `to_timestamp*` SQL UDF named `name` producing `Timestamp(unit)` values.
    private def self.register_to_timestamp_variant(
      session : Session,
      name : String,
      unit : Arrow::TimeUnit,
    ) : Nil
      out_dt = Arrow::DataType.timestamp(unit)
      session.register_udf(name, out_dt) do |args, pool|
        raise ArgumentError.new("#{name} expects at least 1 argument") if args.empty?
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: out_dt)
        begin
          len.times do |i|
            src_arr, src_idx = unwrap_row(args[0], i)
            if src_arr.is_a?(Arrow::NullColumnArray) || src_arr.null?(src_idx)
              builder.append_null
              next
            end

            t = if args.size > 1 && src_arr.is_a?(Arrow::Utf8ViewArray)
                  fmts = [] of String
                  any_null_fmt = false
                  (1...args.size).each do |f_idx|
                    if f = read_string(args[f_idx], i)
                      fmts << f
                    else
                      any_null_fmt = true
                      break
                    end
                  end
                  if any_null_fmt
                    builder.append_null
                    next
                  end
                  parse_timestamp_string(String.new(src_arr.raw_bytes(src_idx)), fmts)
                elsif src_arr.data_type.kind.timestamp? || src_arr.data_type.kind.date32?
                  read_time(src_arr, src_idx).not_nil!
                elsif src_arr.is_a?(Arrow::Int64Array) || src_arr.is_a?(Arrow::Int32Array) ||
                      src_arr.is_a?(Arrow::Int16Array) || src_arr.is_a?(Arrow::Int8Array) ||
                      src_arr.is_a?(Arrow::UInt64Array) || src_arr.is_a?(Arrow::UInt32Array) ||
                      src_arr.is_a?(Arrow::UInt16Array) || src_arr.is_a?(Arrow::UInt8Array)
                  # DataFusion convention: to_timestamp(int) treats int as seconds,
                  # to_timestamp_millis(int) as millis, to_timestamp_micros(int) as micros,
                  # to_timestamp_seconds(int) as seconds.
                  int_unit = name == "to_timestamp" ? Arrow::TimeUnit::Second : unit
                  timestamp_int64_to_time(read_int64(src_arr, src_idx).not_nil!, int_unit)
                else
                  read_time(src_arr, src_idx, Arrow::TimeUnit::Second).not_nil!
                end
            builder.append(time_to_timestamp_int64(t, unit))
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end

    # Registers all date and timestamp SQL UDFs (`date_trunc`, `extract`, `date_part`,
    # `now`, `now_ns`, `current_timestamp`, `current_date`, `to_timestamp*`, `to_date`,
    # `to_char`, `strftime`, `make_date`, `date_bin`, `age`) on `session`.
    private def self.register_datetime_functions(session : Session) : Nil
      # date_trunc(unit, ts) — honors Timestamp TimeUnit AND supports Date32
      date_trunc_udf = DynamicScalarUDF.new(
        "date_trunc",
        ->(arg_types : Array(Arrow::DataType)) do
          arg_types.size >= 2 ? arg_types[1] : Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        end
      ) do |args, pool|
        raise ArgumentError.new("date_trunc expects 2 arguments (unit, ts)") unless args.size == 2
        len = args[1].length
        out_dt = args[1].data_type

        ticks_per_day = Calendar.ticks_per_day?(out_dt) || Calendar::NS_PER_DAY
        parts = time_parts(args[0], "date_trunc unit", truncate: true)

        if out_dt.kind.date32?
          build_time_column(Int32, out_dt, len, pool) do |i|
            if (ticks = read_ticks(args[1], i, ticks_per_day)) && (part = parts[i])
              Calendar.truncate(part, ticks, ticks_per_day).to_i32
            end
          end
        else
          unit = out_dt.kind.timestamp? ? (out_dt.time_unit || Arrow::TimeUnit::Nanosecond) : Arrow::TimeUnit::Nanosecond
          build_time_column(Int64, out_dt, len, pool) do |i|
            ticks = read_ticks(args[1], i, ticks_per_day)
            ticks ||= read_time(args[1], i).try { |time| time_to_timestamp_int64(time, unit) }
            if ticks && (part = parts[i])
              Calendar.truncate(part, ticks, ticks_per_day)
            end
          end
        end
      end
      session.register_udf(date_trunc_udf)

      # extract(part, ts) / date_part(part, ts) — honors Timestamp TimeUnit AND Date32
      extract_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("extract expects 2 arguments (part, ts)") unless args.size == 2
        ticks_per_day = Calendar.ticks_per_day?(args[1].data_type) || Calendar::NS_PER_DAY
        parts = time_parts(args[0], "extract part")
        build_time_column(Int64, Arrow::DataType.int64, args[1].length, pool) do |i|
          if (time = read_day(args[1], i, ticks_per_day)) && (part = parts[i])
            Calendar.extract(part, *time)
          end
        end
      end
      session.register_udf(BlockScalarUDF.new("extract", Arrow::DataType.int64, &extract_fn))
      session.register_udf(BlockScalarUDF.new("date_part", Arrow::DataType.int64, &extract_fn))

      # now_ns() -> Int64 (nanoseconds since epoch)
      session.register_udf("now_ns", Arrow::DataType.int64, nullable: false) do |args, pool|
        raise ArgumentError.new("now_ns expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        now = Time.utc.to_unix_ns.to_i64
        buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
        ptr = buf.as_ptr(Int64)
        len.times { |i| ptr[i] = now }
        Arrow::Int64Array.new(buf, len, nil)
      end

      # now() / current_timestamp() -> Timestamp(Nanosecond)
      now_ts_dt = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
      now_ts_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("now/current_timestamp expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        now = Time.utc.to_unix_ns.to_i64
        buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
        ptr = buf.as_ptr(Int64)
        len.times { |i| ptr[i] = now }
        Arrow::Int64Array.new(buf, len, nil, now_ts_dt)
      end
      session.register_udf(BlockScalarUDF.new("now", now_ts_dt, nullable: false, &now_ts_fn))
      session.register_udf(BlockScalarUDF.new("current_timestamp", now_ts_dt, nullable: false, &now_ts_fn))

      # current_date() -> Date32
      session.register_udf("current_date", Arrow::DataType.date32, nullable: false) do |args, pool|
        raise ArgumentError.new("current_date expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        today = time_to_date32(Time.utc)
        buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int32), pool: pool, zero: false)
        ptr = buf.as_ptr(Int32)
        len.times { |i| ptr[i] = today }
        Arrow::Int32Array.new(buf, len, nil, Arrow::DataType.date32)
      end

      # to_timestamp / to_timestamp_seconds / to_timestamp_millis / to_timestamp_micros
      register_to_timestamp_variant(session, "to_timestamp", Arrow::TimeUnit::Nanosecond)
      register_to_timestamp_variant(session, "to_timestamp_seconds", Arrow::TimeUnit::Second)
      register_to_timestamp_variant(session, "to_timestamp_millis", Arrow::TimeUnit::Millisecond)
      register_to_timestamp_variant(session, "to_timestamp_micros", Arrow::TimeUnit::Microsecond)

      # to_date(val [, fmt, ...]) -> Date32
      session.register_udf("to_date", Arrow::DataType.date32) do |args, pool|
        raise ArgumentError.new("to_date expects at least 1 argument") if args.empty?
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: Arrow::DataType.date32)
        begin
          len.times do |i|
            src_arr, src_idx = unwrap_row(args[0], i)
            if src_arr.is_a?(Arrow::NullColumnArray) || src_arr.null?(src_idx)
              builder.append_null
              next
            end

            if src_arr.data_type.kind.date32?
              builder.append(src_arr.as(Arrow::Int32Array).raw_value(src_idx))
            elsif src_arr.data_type.kind.timestamp?
              t = read_time(src_arr, src_idx).not_nil!
              builder.append(time_to_date32(t))
            elsif src_arr.is_a?(Arrow::Int64Array) || src_arr.is_a?(Arrow::Int32Array)
              builder.append(read_int64(src_arr, src_idx).not_nil!.to_i32)
            elsif src_arr.is_a?(Arrow::Utf8ViewArray)
              fmts = if args.size > 1
                       list = [] of String
                       any_null_fmt = false
                       (1...args.size).each do |f_idx|
                         if f = read_string(args[f_idx], i)
                           list << f
                         else
                           any_null_fmt = true
                           break
                         end
                       end
                       if any_null_fmt
                         builder.append_null
                         next
                       end
                       list
                     else
                       nil
                     end
              t = parse_timestamp_string(String.new(src_arr.raw_bytes(src_idx)), fmts)
              builder.append(time_to_date32(t))
            else
              raise TypeError.new("to_date does not support #{src_arr.data_type}")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # to_char(ts, fmt) / strftime(ts, fmt) -> Utf8View
      to_char_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("to_char/strftime expects 2 arguments (ts, format)") unless args.size == 2
        len = args[0].length
        formats = ParsedArgument(String).new(args[1]) { |format| normalize_strftime_format(format) }
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            t = read_time(args[0], i)
            format = formats[i]
            if t.nil? || format.nil?
              builder.append_null
            else
              builder.append(t.to_s(format))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("to_char", Arrow::DataType.utf8_view, &to_char_fn))
      session.register_udf(BlockScalarUDF.new("strftime", Arrow::DataType.utf8_view, &to_char_fn))

      # make_date(year, month, day) -> Date32
      session.register_udf("make_date", Arrow::DataType.date32) do |args, pool|
        raise ArgumentError.new("make_date expects 3 arguments (year, month, day)") unless args.size == 3
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: Arrow::DataType.date32)
        begin
          len.times do |i|
            y = read_int64(args[0], i)
            m = read_int64(args[1], i)
            d = read_int64(args[2], i)
            if y.nil? || m.nil? || d.nil?
              builder.append_null
            else
              t = Time.utc(y.to_i32, m.to_i32, d.to_i32)
              builder.append(time_to_date32(t))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # date_bin(stride, source [, origin]) -> Timestamp
      date_bin_udf = DynamicScalarUDF.new(
        "date_bin",
        ->(arg_types : Array(Arrow::DataType)) do
          if arg_types.size >= 2 && arg_types[1].kind.timestamp?
            arg_types[1]
          else
            Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
          end
        end
      ) do |args, pool|
        raise ArgumentError.new("date_bin expects 2 or 3 arguments (stride, source [, origin])") unless args.size == 2 || args.size == 3
        len = args[1].length
        out_dt = args[1].data_type.kind.timestamp? ? args[1].data_type : Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        out_unit = out_dt.time_unit || Arrow::TimeUnit::Nanosecond
        strides = ParsedArgument(Int64).new(args[0]) { |text| parse_stride_string_ns(text) } if args[0].data_type.kind.utf8_view?
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: out_dt)
        begin
          len.times do |i|
            stride_ns = strides ? strides[i] : read_stride_ns(args[0], i)
            src_t = read_time(args[1], i)
            orig_t = args.size == 3 ? read_time(args[2], i) : Time.unix(0)
            if stride_ns.nil? || src_t.nil? || (args.size == 3 && orig_t.nil?)
              builder.append_null
              next
            end
            raise ArgumentError.new("date_bin stride must be > 0, got #{stride_ns}") if stride_ns <= 0
            orig_ns = orig_t.not_nil!.to_unix_ns.to_i64
            src_ns = src_t.to_unix_ns.to_i64
            diff = src_ns - orig_ns
            binned_ns = orig_ns + (diff // stride_ns) * stride_ns
            binned_t = Time.unix_ns(binned_ns)
            builder.append(time_to_timestamp_int64(binned_t, out_unit))
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(date_bin_udf)

      # age(ts1 [, ts2]) -> Interval(MonthDayNano)
      age_dt = Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano)
      session.register_udf("age", age_dt) do |args, pool|
        raise ArgumentError.new("age expects 1 or 2 arguments (ts1 [, ts2])") unless args.size == 1 || args.size == 2
        len = args[0].length
        items = Array(Arrow::IntervalMonthDayNano?).new(len, nil)
        today_midnight = begin
          now = Time.utc
          Time.utc(now.year, now.month, now.day)
        end
        len.times do |i|
          t1 = read_time(args[0], i)
          if args.size == 1
            items[i] = t1 ? compute_calendar_age(today_midnight, t1) : nil
          else
            t2 = read_time(args[1], i)
            items[i] = (t1 && t2) ? compute_calendar_age(t1, t2) : nil
          end
        end
        Arrow::IntervalArray.from_month_day_nano(items, pool: pool)
      end
    end
  end
end
