require "base64"
require "./helpers"

module QueryFlow
  module Functions
    # ------------------------------------------------------------------
    # String & Regexp Functions (Apache DataFusion datafusion-functions parity)
    # ------------------------------------------------------------------

    # Compiles `pattern` into a `Regex` honoring SQL flag characters (`i`, `m`, `s`, `x`, `g`, `c`).
    private def self.compile_regex_with_flags(pattern : String, flags : String? = nil) : Regex
      opts = Regex::Options::None
      if f = flags
        f.each_char do |c|
          case c
          when 'i' then opts |= Regex::Options::IGNORE_CASE
          when 'm' then opts |= Regex::Options::MULTILINE_ONLY
          when 's' then opts |= Regex::Options::DOTALL
          when 'x' then opts |= Regex::Options::EXTENDED
          when 'g', 'c'
            # 'g' (global) and 'c' (case-sensitive default) handled at call site
          else
            raise ArgumentError.new("Unsupported regex flag: #{c.inspect}")
          end
        end
      end
      Regex.new(pattern, opts)
    end

    # Left-pads or truncates `s` to `target_len` characters using repeating `fill`.
    private def self.lpad_string(s : String, target_len : Int32, fill : String) : String
      return "" if target_len <= 0
      slen = s.size
      return s[0, target_len] if slen >= target_len
      return s if fill.empty?
      need = target_len - slen
      flen = fill.size
      String.build do |io|
        full = need // flen
        rem = need % flen
        full.times { io << fill }
        io << fill[0, rem] if rem > 0
        io << s
      end
    end

    # Right-pads or truncates `s` to `target_len` characters using repeating `fill`.
    private def self.rpad_string(s : String, target_len : Int32, fill : String) : String
      return "" if target_len <= 0
      slen = s.size
      return s[0, target_len] if slen >= target_len
      return s if fill.empty?
      need = target_len - slen
      flen = fill.size
      String.build do |io|
        io << s
        full = need // flen
        rem = need % flen
        full.times { io << fill }
        io << fill[0, rem] if rem > 0
      end
    end

    # Replaces characters in `s` matching `from` with corresponding characters in `to`
    # (or deletes them if `to` is shorter), matching PostgreSQL `translate`.
    private def self.translate_string(s : String, from : String, to : String) : String
      return s if from.empty?
      from_chars = from.chars
      to_chars = to.chars
      map = Hash(Char, Char?).new(initial_capacity: from_chars.size)
      from_chars.each_with_index do |ch, idx|
        next if map.has_key?(ch) # first occurrence wins per PostgreSQL/DataFusion
        map[ch] = idx < to_chars.size ? to_chars[idx] : nil
      end
      String.build(s.bytesize) do |io|
        s.each_char do |ch|
          if map.has_key?(ch)
            if repl = map[ch]
              io << repl
            end
          else
            io << ch
          end
        end
      end
    end

    # Capitalizes the first alphanumeric character of each word in `s` and lowercases the rest.
    private def self.initcap_string(s : String) : String
      new_word = true
      String.build(s.bytesize) do |io|
        s.each_char do |ch|
          if ch.alphanumeric?
            if new_word
              io << ch.upcase
              new_word = false
            else
              io << ch.downcase
            end
          else
            io << ch
            new_word = true
          end
        end
      end
    end

    # Computes the Unicode character-level Levenshtein edit distance between `a` and `b`.
    private def self.levenshtein_distance(a : String, b : String) : Int64
      return b.size.to_i64 if a.empty?
      return a.size.to_i64 if b.empty?
      ac = a.chars
      bc = b.chars
      if ac.size < bc.size
        ac, bc = bc, ac
      end
      n = bc.size
      prev = Array(Int32).new(n + 1) { |j| j }
      curr = Array(Int32).new(n + 1, 0)
      ac.each_with_index do |ca, i|
        curr[0] = i + 1
        bc.each_with_index do |cb, j|
          cost = ca == cb ? 0 : 1
          del = prev[j + 1] + 1
          ins = curr[j] + 1
          sub = prev[j] + cost
          best = del < ins ? del : ins
          best = sub if sub < best
          curr[j + 1] = best
        end
        prev, curr = curr, prev
      end
      prev[n].to_i64
    end

    # Returns the substring of `s` before (positive `count`) or after (negative `count`)
    # the `|count|`-th occurrence of `delim`.
    private def self.substr_index_string(s : String, delim : String, count : Int64) : String
      return "" if count == 0 || delim.empty?
      if count > 0
        pos = 0
        found = 0_i64
        while found < count
          idx = s.index(delim, pos)
          return s unless idx
          found += 1
          if found == count
            return s[0, idx]
          end
          pos = idx + delim.size
        end
        s
      else
        target = -count
        pos = s.size
        found = 0_i64
        while found < target
          break if pos == 0
          idx = s.rindex(delim, pos - 1)
          return s unless idx
          found += 1
          if found == target
            return s[(idx + delim.size)..]
          end
          pos = idx
        end
        s
      end
    end

    # Returns `true` if all `len` bytes at `ptr` are 7-bit ASCII (`< 0x80`) using SWAR 8-byte checks.
    @[AlwaysInline]
    private def self.bytes_all_ascii?(ptr : Pointer(UInt8), len : Int32) : Bool
      i = 0
      while i + 8 <= len
        w = 0_u64
        Intrinsics.memcpy(pointerof(w).as(Void*), (ptr + i).as(Void*), 8_u64, false)
        return false if (w & 0x8080_8080_8080_8080_u64) != 0_u64
        i += 8
      end
      while i < len
        return false if ptr[i] >= 0x80_u8
        i += 1
      end
      true
    end

    # Counts the number of UTF-8 code points in `byte_len` bytes at `ptr`.
    @[AlwaysInline]
    private def self.utf8_char_length(ptr : Pointer(UInt8), byte_len : Int32) : Int64
      return byte_len.to_i64 if bytes_all_ascii?(ptr, byte_len)
      chars = 0_i64
      i = 0
      while i < byte_len
        chars += 1_i64 if (ptr[i] & 0xC0_u8) != 0x80_u8
        i += 1
      end
      chars
    end

    # Returns the `count` characters of `text` after the first `start`, or fewer
    # if there are not as many.
    private def self.character_range(text : Bytes, start : Int64, count : Int64) : Bytes
      return Bytes.empty if count <= 0
      if bytes_all_ascii?(text.to_unsafe, text.size)
        return Bytes.empty if start >= text.size
        return text[start.to_i32, Math.min(count, text.size - start).to_i32]
      end
      from = character_offset(text, 0, start)
      text[from...character_offset(text, from, count)]
    end

    # Returns the position of the byte that is `count` characters after `offset`.
    private def self.character_offset(text : Bytes, offset : Int32, count : Int64) : Int32
      while offset < text.size
        # All but the first byte of a character start with the bits 10.
        if text.unsafe_fetch(offset) & 0xC0_u8 != 0x80_u8
          return offset if count == 0
          count -= 1
        end
        offset += 1
      end
      offset
    end

    # Builds an array from the bytes returned for each row, or `nil` for nulls.
    private def self.build_strings(length : Int32, pool : Arrow::MemoryPool, & : Int32 -> Bytes?) : Arrow::ColumnArray
      builder = Arrow::Utf8ViewArrayBuilder.new(length, pool: pool)
      begin
        length.times do |row|
          bytes = yield row
          bytes ? builder.append_bytes(bytes) : builder.append_null
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Builds an array from what is returned for the bytes of `args`, two strings.
    private def self.compare_strings(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool, & : Bytes, Bytes -> Bool) : Arrow::ColumnArray
      builder = Arrow::BooleanArrayBuilder.new(args[0].length, pool: pool)
      begin
        args[0].length.times do |row|
          a, b = read_string_bytes(args[0], row), read_string_bytes(args[1], row)
          a && b ? builder.append(yield a, b) : builder.append_null
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Returns `true` if byte slice `text` contains the contiguous subslice `part`.
    private def self.includes_bytes?(text : Bytes, part : Bytes) : Bool
      return true if part.empty?
      first = part[0]
      last = text.size - part.size
      from = 0
      while from <= last && (at = text.index(first, from)) && at <= last
        return true if text[at, part.size] == part
        from = at + 1
      end
      false
    end

    # Fast SIMD/SWAR-friendly ASCII case transform (`lower`/`upper`) over a
    # `Utf8ViewArray`, falling back to Unicode `String#downcase`/`#upcase` per non-ASCII row.
    private def self.ascii_case_transform(
      arr : Arrow::Utf8ViewArray,
      pool : Arrow::MemoryPool,
      to_lower : Bool,
    ) : Arrow::Utf8ViewArray
      len = arr.length
      vptr = arr.views_ptr
      valid = arr.validity
      has_nulls = !valid.nil? && arr.null_count > 0
      lo_bound = to_lower ? 'A'.ord.to_u8 : 'a'.ord.to_u8
      hi_bound = to_lower ? 'Z'.ord.to_u8 : 'z'.ord.to_u8

      builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
      begin
        i = 0
        while i < len
          if has_nulls && valid.not_nil!.null?(i)
            builder.append_null
          else
            sv = vptr[i]
            blen = sv.length
            if blen == 0
              builder.append_bytes(Bytes.empty)
            elsif blen <= Arrow::StringView::INLINE_MAX_LEN
              if ((sv.prefix | sv.word_a.to_u32! | sv.word_b.to_u32!) & 0x8080_8080_u32) == 0_u32
                src = (vptr + i).as(Pointer(UInt8)) + 4
                builder.append_with_bytes(blen) do |dst|
                  k = 0
                  while k < blen
                    b = src[k]
                    if b >= lo_bound && b <= hi_bound
                      b = to_lower ? (b | 0x20_u8) : (b & ~0x20_u8)
                    end
                    dst[k] = b
                    k += 1
                  end
                end
              else
                raw = arr.raw_bytes(i)
                builder.append(to_lower ? String.new(raw).downcase : String.new(raw).upcase)
              end
            else
              raw = arr.raw_bytes(i)
              src = raw.to_unsafe
              if bytes_all_ascii?(src, blen)
                builder.append_with_bytes(blen) do |dst|
                  k = 0
                  while k < blen
                    b = src[k]
                    if b >= lo_bound && b <= hi_bound
                      b = to_lower ? (b | 0x20_u8) : (b & ~0x20_u8)
                    end
                    dst[k] = b
                    k += 1
                  end
                end
              else
                builder.append(to_lower ? String.new(raw).downcase : String.new(raw).upcase)
              end
            end
          end
          i += 1
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Registers all string and regular-expression SQL UDFs (case transforms, trimming,
    # padding, substring/split/replace, Levenshtein, Base64/hex encoding, and `regexp_*`) on `session`.
    private def self.register_string_functions(session : Session) : Nil
      # lower(s)
      lower_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("lower expects 1 argument") unless args.size == 1
        arg0 = args[0]
        if arg0.is_a?(Arrow::Utf8ViewArray)
          return ascii_case_transform(arg0, pool, to_lower: true)
        end
        len = arg0.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(arg0, i)
              builder.append(s.downcase)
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
      session.register_udf(BlockScalarUDF.new("lower", Arrow::DataType.utf8_view, accepts_constants: true, &lower_fn))

      # upper(s)
      upper_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("upper expects 1 argument") unless args.size == 1
        arg0 = args[0]
        if arg0.is_a?(Arrow::Utf8ViewArray)
          return ascii_case_transform(arg0, pool, to_lower: false)
        end
        len = arg0.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(arg0, i)
              builder.append(s.upcase)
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
      session.register_udf(BlockScalarUDF.new("upper", Arrow::DataType.utf8_view, accepts_constants: true, &upper_fn))

      # char_length(s) / character_length(s) / length(s)
      char_length_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("char_length expects 1 argument") unless args.size == 1
        arg0 = args[0]
        len = arg0.length
        if arg0.is_a?(Arrow::Utf8ViewArray)
          out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
          begin
            out_ptr = out_buf.as_ptr(Int64)
            vptr = arg0.views_ptr
            valid = arg0.validity
            has_nulls = !valid.nil? && arg0.null_count > 0
            i = 0
            while i < len
              if has_nulls && valid.not_nil!.null?(i)
                out_ptr[i] = 0_i64
              else
                sv = vptr[i]
                blen = sv.length
                if blen <= Arrow::StringView::INLINE_MAX_LEN
                  if ((sv.prefix | sv.word_a.to_u32! | sv.word_b.to_u32!) & 0x8080_8080_u32) == 0_u32
                    out_ptr[i] = blen.to_i64
                  else
                    out_ptr[i] = utf8_char_length((vptr + i).as(Pointer(UInt8)) + 4, blen)
                  end
                else
                  raw = arg0.raw_bytes(i)
                  out_ptr[i] = utf8_char_length(raw.to_unsafe, blen)
                end
              end
              i += 1
            end
            return Arrow::Int64Array.new(out_buf, len, valid.try(&.retain))
          rescue ex
            out_buf.release
            raise ex
          end
        end
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(arg0, i)
              builder.append(s.size.to_i64)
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
      session.register_udf(BlockScalarUDF.new("char_length", Arrow::DataType.int64, accepts_constants: true, &char_length_fn))
      session.register_udf(BlockScalarUDF.new("character_length", Arrow::DataType.int64, accepts_constants: true, &char_length_fn))
      session.register_udf(BlockScalarUDF.new("length", Arrow::DataType.int64, accepts_constants: true, &char_length_fn))

      # trim(s [, chars]) / btrim(s [, chars])
      btrim_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("trim expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            if s.nil?
              builder.append_null
            elsif args.size == 2
              chars = read_string(args[1], i)
              if chars.nil?
                builder.append_null
              else
                builder.append(s.strip(chars))
              end
            else
              builder.append(s.strip)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("trim", Arrow::DataType.utf8_view, &btrim_fn))
      session.register_udf(BlockScalarUDF.new("btrim", Arrow::DataType.utf8_view, &btrim_fn))

      # ltrim(s [, chars])
      session.register_udf("ltrim", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("ltrim expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            if s.nil?
              builder.append_null
            elsif args.size == 2
              chars = read_string(args[1], i)
              chars.nil? ? builder.append_null : builder.append(s.lstrip(chars))
            else
              builder.append(s.lstrip)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # rtrim(s [, chars])
      session.register_udf("rtrim", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("rtrim expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            if s.nil?
              builder.append_null
            elsif args.size == 2
              chars = read_string(args[1], i)
              chars.nil? ? builder.append_null : builder.append(s.rstrip(chars))
            else
              builder.append(s.rstrip)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # lpad(s, length [, fill])
      session.register_udf("lpad", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("lpad expects 2 or 3 arguments (str, length [, fill])") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            tlen = read_int64(args[1], i)
            fill = args.size == 3 ? read_string(args[2], i) : " "
            if s.nil? || tlen.nil? || fill.nil?
              builder.append_null
            else
              builder.append(lpad_string(s, tlen.to_i32, fill))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # rpad(s, length [, fill])
      session.register_udf("rpad", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("rpad expects 2 or 3 arguments (str, length [, fill])") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            tlen = read_int64(args[1], i)
            fill = args.size == 3 ? read_string(args[2], i) : " "
            if s.nil? || tlen.nil? || fill.nil?
              builder.append_null
            else
              builder.append(rpad_string(s, tlen.to_i32, fill))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # left(s, n)
      session.register_udf("left", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("left expects 2 arguments (str, n)") unless args.size == 2
        build_strings(args[0].length, pool) do |row|
          text = read_string_bytes(args[0], row)
          size = read_int64(args[1], row)
          next nil if text.nil? || size.nil?
          length = utf8_char_length(text.to_unsafe, text.size)
          # Negative sizes leave out as many characters.
          size = size < 0 ? Math.max(0_i64, length &+ size) : Math.min(size, length)
          character_range(text, 0_i64, size)
        end
      end

      # right(s, n)
      session.register_udf("right", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("right expects 2 arguments (str, n)") unless args.size == 2
        build_strings(args[0].length, pool) do |row|
          text = read_string_bytes(args[0], row)
          size = read_int64(args[1], row)
          next nil if text.nil? || size.nil?
          length = utf8_char_length(text.to_unsafe, text.size)
          # Negative sizes leave out as many characters.
          size = size < 0 ? Math.max(0_i64, length &+ size) : Math.min(size, length)
          character_range(text, length - size, size)
        end
      end

      # repeat(s, n)
      session.register_udf("repeat", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("repeat expects 2 arguments (str, count)") unless args.size == 2
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            n = read_int64(args[1], i)
            if s.nil? || n.nil?
              builder.append_null
            elsif n <= 0
              builder.append("")
            else
              builder.append(s * n.to_i32)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # reverse(s)
      session.register_udf("reverse", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("reverse expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(args[0], i)
              builder.append(s.reverse)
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

      # replace(s, from, to)
      session.register_udf("replace", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("replace expects 3 arguments (str, from, to)") unless args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            from = read_string(args[1], i)
            to = read_string(args[2], i)
            if s.nil? || from.nil? || to.nil?
              builder.append_null
            elsif from.empty?
              builder.append(s)
            else
              builder.append(s.gsub(from, to))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # translate(s, from, to)
      session.register_udf("translate", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("translate expects 3 arguments (str, from, to)") unless args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            from = read_string(args[1], i)
            to = read_string(args[2], i)
            if s.nil? || from.nil? || to.nil?
              builder.append_null
            else
              builder.append(translate_string(s, from, to))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # strpos(s, sub) / instr(s, sub) / position(s, sub) -> 1-based char index or 0
      strpos_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("strpos expects 2 arguments (str, substr)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            sub = read_string(args[1], i)
            if s.nil? || sub.nil?
              builder.append_null
            elsif sub.empty?
              builder.append(1_i64)
            elsif idx = s.index(sub)
              builder.append((idx + 1).to_i64)
            else
              builder.append(0_i64)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("strpos", Arrow::DataType.int64, &strpos_fn))
      session.register_udf(BlockScalarUDF.new("instr", Arrow::DataType.int64, &strpos_fn))
      session.register_udf(BlockScalarUDF.new("position", Arrow::DataType.int64, &strpos_fn))

      # starts_with(s, prefix) -> Boolean
      session.register_udf("starts_with", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("starts_with expects 2 arguments (str, prefix)") unless args.size == 2
        compare_strings(args, pool) { |text, part| text.size >= part.size && text[0, part.size] == part }
      end

      # ends_with(s, suffix) -> Boolean
      session.register_udf("ends_with", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("ends_with expects 2 arguments (str, suffix)") unless args.size == 2
        compare_strings(args, pool) { |text, part| text.size >= part.size && text[text.size - part.size, part.size] == part }
      end

      # contains(s, sub) -> Boolean
      session.register_udf("contains", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("contains expects 2 arguments (str, substr)") unless args.size == 2
        compare_strings(args, pool) { |text, part| includes_bytes?(text, part) }
      end

      # ascii(s) -> Int64 (Unicode code point of first character, or 0 for empty string)
      session.register_udf("ascii", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("ascii expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(args[0], i)
              builder.append(s.empty? ? 0_i64 : s[0].ord.to_i64)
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

      # chr(codepoint) -> Utf8View
      session.register_udf("chr", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("chr expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if cp = read_int64(args[0], i)
              if cp < 0 || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)
                raise ArgumentError.new("chr codepoint out of valid Unicode range: #{cp}")
              end
              builder.append(cp.to_i32.chr.to_s)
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

      # initcap(s) -> Utf8View
      session.register_udf("initcap", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("initcap expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if s = read_string(args[0], i)
              builder.append(initcap_string(s))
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

      # octet_length(s_or_bin) -> Int64
      session.register_udf("octet_length", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("octet_length expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            if b = read_bytes(args[0], i)
              builder.append(b.size.to_i64)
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

      # bit_length(s_or_bin) -> Int64
      session.register_udf("bit_length", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("bit_length expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            if b = read_bytes(args[0], i)
              builder.append(b.size.to_i64 * 8_i64)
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

      # substr(s, start [, len]) / substring(s, start [, len])
      substr_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("substr expects 2 or 3 arguments") unless args.size == 2 || args.size == 3
        build_strings(args[0].length, pool) do |row|
          text = read_string_bytes(args[0], row)
          start = read_int64(args[1], row)
          count = args.size == 3 ? read_int64(args[2], row) : Int64::MAX
          next nil if text.nil? || start.nil? || count.nil?
          if start > 0
            start -= 1
          elsif start < 0
            # Negative positions count from the end.
            start = Math.max(0_i64, utf8_char_length(text.to_unsafe, text.size) &+ start)
          elsif args.size == 3 && count > 0
            # Position 0 is before the first character.
            count -= 1
          end
          character_range(text, start, count)
        end
      end
      session.register_udf(BlockScalarUDF.new("substr", Arrow::DataType.utf8_view, &substr_fn))
      session.register_udf(BlockScalarUDF.new("substring", Arrow::DataType.utf8_view, &substr_fn))

      # split_part(s, delim, idx)
      session.register_udf("split_part", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("split_part expects 3 arguments (str, delim, idx)") unless args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            delim = read_string(args[1], i)
            idx = read_int64(args[2], i)
            if s.nil? || delim.nil? || idx.nil?
              builder.append_null
              next
            end
            parts = delim.empty? ? [s] : s.split(delim)
            pos = idx.to_i32
            result = if pos > 0
                       parts[pos - 1]? || ""
                     elsif pos < 0
                       neg = parts.size + pos
                       (neg >= 0 && neg < parts.size) ? parts[neg] : ""
                     else
                       ""
                     end
            builder.append(result)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # concat(a, b, ...)
      concat_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("concat expects at least 1 argument") if args.empty?
        len = args[0].length
        nargs = args.size

        # Zero-GC fast path when all arguments are Utf8ViewArray / ConstantArray(Utf8ViewArray) / NullColumnArray
        all_utf8 = true
        utf8_arrs = Array(Arrow::Utf8ViewArray?).new(nargs)
        is_const = Array(Bool).new(nargs)
        any_null = false
        args.each do |a|
          cur = a
          const_flag = false
          while cur.is_a?(Arrow::ConstantArray)
            cur = cur.value
            const_flag = true
          end
          if cur.is_a?(Arrow::NullColumnArray)
            utf8_arrs << nil
            is_const << true
            any_null = true
          elsif cur.is_a?(Arrow::Utf8ViewArray)
            utf8_arrs << cur
            is_const << const_flag
            any_null = true if cur.null_count > 0
          else
            all_utf8 = false
            break
          end
        end

        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          if all_utf8
            u_ptr = utf8_arrs.to_unsafe
            c_ptr = is_const.to_unsafe
            if !any_null && nargs == 3 && !c_ptr[0] && c_ptr[1] && !c_ptr[2]
              # Very common 3-arg pattern: CONCAT(col0, 'const_sep', col2)
              a0 = u_ptr[0].not_nil!
              sep_bytes = u_ptr[1].not_nil!.raw_bytes(0)
              sep_ptr = sep_bytes.to_unsafe
              sep_len = sep_bytes.size
              a2 = u_ptr[2].not_nil!
              i = 0
              while i < len
                b0 = a0.raw_bytes(i)
                b2 = a2.raw_bytes(i)
                tot = b0.size + sep_len + b2.size
                builder.append_with_bytes(tot) do |dst|
                  Arrow::AlignedLibC.memcpy(dst.as(Void*), b0.to_unsafe.as(Void*), b0.size.to_u64) if b0.size > 0
                  Arrow::AlignedLibC.memcpy((dst + b0.size).as(Void*), sep_ptr.as(Void*), sep_len.to_u64) if sep_len > 0
                  Arrow::AlignedLibC.memcpy((dst + b0.size + sep_len).as(Void*), b2.to_unsafe.as(Void*), b2.size.to_u64) if b2.size > 0
                end
                i += 1
              end
            else
              i = 0
              while i < len
                tot = 0
                k = 0
                while k < nargs
                  if ua = u_ptr[k]
                    row = c_ptr[k] ? 0 : i
                    unless any_null && ua.null?(row)
                      tot += ua.views_ptr[row].length
                    end
                  end
                  k += 1
                end
                builder.append_with_bytes(tot) do |dst|
                  off = 0
                  k2 = 0
                  while k2 < nargs
                    if ua = u_ptr[k2]
                      row = c_ptr[k2] ? 0 : i
                      unless any_null && ua.null?(row)
                        raw = ua.raw_bytes(row)
                        if raw.size > 0
                          Arrow::AlignedLibC.memcpy((dst + off).as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64)
                          off += raw.size
                        end
                      end
                    end
                    k2 += 1
                  end
                end
                i += 1
              end
            end
          else
            len.times do |i|
              str = String.build do |io|
                args.each do |arg|
                  if piece = read_as_string(arg, i)
                    io << piece
                  end
                end
              end
              builder.append(str)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("concat", Arrow::DataType.utf8_view, nullable: false, accepts_constants: true, &concat_fn))

      # concat_ws(sep, a, b, ...)
      session.register_udf("concat_ws", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("concat_ws expects at least 2 arguments (separator, val1, ...)") if args.size < 2
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            sep = read_string(args[0], i)
            if sep.nil?
              builder.append_null
              next
            end
            first = true
            str = String.build do |io|
              (1...args.size).each do |a|
                if piece = read_as_string(args[a], i)
                  io << sep unless first
                  io << piece
                  first = false
                end
              end
            end
            builder.append(str)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # overlay(str, placing, from [, count])
      session.register_udf("overlay", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("overlay expects 3 or 4 arguments (str, placing, from [, count])") unless args.size == 3 || args.size == 4
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            placing = read_string(args[1], i)
            from_1 = read_int64(args[2], i)
            cnt = args.size == 4 ? read_int64(args[3], i) : nil
            if s.nil? || placing.nil? || from_1.nil? || (args.size == 4 && cnt.nil?)
              builder.append_null
              next
            end
            raise ArgumentError.new("overlay start position must be >= 1, got #{from_1}") if from_1 < 1
            start0 = (from_1 - 1).to_i32
            replace_len = (cnt || placing.size.to_i64).to_i32
            replace_len = 0 if replace_len < 0
            slen = s.size
            prefix = start0 >= slen ? s : s[0, start0]
            tail_start = start0 + replace_len
            suffix = tail_start >= slen ? "" : s[tail_start, slen - tail_start]
            builder.append(prefix + placing + suffix)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # encode(data, encoding) -> Utf8View ('hex', 'base64', 'base64pad')
      session.register_udf("encode", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("encode expects 2 arguments (data, encoding)") unless args.size == 2
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            data = read_bytes(args[0], i)
            enc = read_string(args[1], i)
            if data.nil? || enc.nil?
              builder.append_null
              next
            end
            case enc.downcase
            when "hex"
              builder.append(data.hexstring)
            when "base64", "base64pad"
              builder.append(Base64.strict_encode(data))
            else
              raise ArgumentError.new("Unsupported encode format: #{enc.inspect} (expected 'hex' or 'base64')")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # decode(str, encoding) -> BinaryView ('hex', 'base64', 'base64pad')
      session.register_udf("decode", Arrow::DataType.binary_view) do |args, pool|
        raise ArgumentError.new("decode expects 2 arguments (str, encoding)") unless args.size == 2
        len = args[0].length
        builder = Arrow::BinaryViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            enc = read_string(args[1], i)
            if s.nil? || enc.nil?
              builder.append_null
              next
            end
            case enc.downcase
            when "hex"
              builder.append(s.hexbytes)
            when "base64", "base64pad"
              builder.append(Base64.decode(s))
            else
              raise ArgumentError.new("Unsupported decode format: #{enc.inspect} (expected 'hex' or 'base64')")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # to_hex(int) -> Utf8View (lowercase hexadecimal)
      session.register_udf("to_hex", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("to_hex expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_int64(args[0], i)
              builder.append(v.to_u64!.to_s(16))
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

      # levenshtein(s1, s2) -> Int64
      session.register_udf("levenshtein", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("levenshtein expects 2 arguments (s1, s2)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            a = read_string(args[0], i)
            b = read_string(args[1], i)
            if a.nil? || b.nil?
              builder.append_null
            else
              builder.append(levenshtein_distance(a, b))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # substr_index(str, delim, count) -> Utf8View
      session.register_udf("substr_index", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("substr_index expects 3 arguments (str, delim, count)") unless args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            delim = read_string(args[1], i)
            cnt = read_int64(args[2], i)
            if s.nil? || delim.nil? || cnt.nil?
              builder.append_null
            else
              builder.append(substr_index_string(s, delim, cnt))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # find_in_set(str, strlist) -> Int64 (1-based index in comma-separated list, or 0)
      session.register_udf("find_in_set", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("find_in_set expects 2 arguments (str, strlist)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            needle = read_string(args[0], i)
            haystack = read_string(args[1], i)
            if needle.nil? || haystack.nil?
              builder.append_null
            elsif needle.includes?(',') || haystack.empty?
              builder.append(0_i64)
            else
              idx = 0_i64
              haystack.split(',').each_with_index do |item, pos|
                if item == needle
                  idx = (pos + 1).to_i64
                  break
                end
              end
              builder.append(idx)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # regexp_match(str, pattern [, flags]) -> Boolean
      # NOTE: Kept returning Boolean for 100% backward compatibility with QueryFlow specs
      # and sequins-core (`SeQL` `matches` operator). Use `regexp_like` for explicit
      # DataFusion boolean matching and `regexp_extract` / `regexp_substr` for capture extraction.
      regexp_bool_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("regexp_like/regexp_match expects 2 or 3 arguments (str, pattern [, flags])") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        last_pat : String? = nil
        last_flags : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            flags = args.size == 3 ? read_string(args[2], i) : nil
            if s.nil? || pat.nil? || (args.size == 3 && flags.nil?)
              builder.append_null
              next
            end
            if pat != last_pat || flags != last_flags || cached_re.nil?
              last_pat = pat
              last_flags = flags
              cached_re = compile_regex_with_flags(pat, flags)
            end
            builder.append(cached_re.not_nil!.matches?(s))
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("regexp_match", Arrow::DataType.boolean, &regexp_bool_fn))
      session.register_udf(BlockScalarUDF.new("regexp_like", Arrow::DataType.boolean, &regexp_bool_fn))

      # regexp_extract(str, pattern [, group]) / regexp_substr(str, pattern [, group]) -> Utf8View
      regexp_extract_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("regexp_extract expects 2 or 3 arguments (str, pattern [, group])") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        last_pat : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            group = args.size == 3 ? read_int64(args[2], i) : 0_i64
            if s.nil? || pat.nil? || group.nil?
              builder.append_null
              next
            end
            if pat != last_pat || cached_re.nil?
              last_pat = pat
              cached_re = Regex.new(pat)
            end
            if md = cached_re.not_nil!.match(s)
              g = group.to_i32
              if g >= 0 && g < md.size && (captured = md[g]?)
                builder.append(captured)
              else
                builder.append_null
              end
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
      session.register_udf(BlockScalarUDF.new("regexp_extract", Arrow::DataType.utf8_view, &regexp_extract_fn))
      session.register_udf(BlockScalarUDF.new("regexp_substr", Arrow::DataType.utf8_view, &regexp_extract_fn))

      # regexp_count(str, pattern [, start [, flags]]) -> Int64
      session.register_udf("regexp_count", Arrow::DataType.int64) do |args, pool|
        unless args.size >= 2 && args.size <= 4
          raise ArgumentError.new("regexp_count expects 2 to 4 arguments (str, pattern [, start [, flags]])")
        end
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        last_pat : String? = nil
        last_flags : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            start_1 = args.size >= 3 ? read_int64(args[2], i) : 1_i64
            flags = args.size == 4 ? read_string(args[3], i) : nil
            if s.nil? || pat.nil? || start_1.nil? || (args.size == 4 && flags.nil?)
              builder.append_null
              next
            end
            raise ArgumentError.new("regexp_count start position must be >= 1, got #{start_1}") if start_1 < 1
            if pat != last_pat || flags != last_flags || cached_re.nil?
              last_pat = pat
              last_flags = flags
              cached_re = compile_regex_with_flags(pat, flags)
            end
            start0 = (start_1 - 1).to_i32
            if start0 > s.size
              builder.append(0_i64)
            else
              target = start0 == 0 ? s : s[start0..]
              cnt = 0_i64
              target.scan(cached_re.not_nil!) { cnt += 1 }
              builder.append(cnt)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # regexp_replace(str, pattern, repl [, flags]) -> Utf8View
      session.register_udf("regexp_replace", Arrow::DataType.utf8_view) do |args, pool|
        unless args.size == 3 || args.size == 4
          raise ArgumentError.new("regexp_replace expects 3 or 4 arguments (str, pattern, repl [, flags])")
        end
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        last_pat : String? = nil
        last_flags : String? = nil
        cached_re : Regex? = nil

        begin
          len.times do |i|
            s = read_string(args[0], i)
            pat = read_string(args[1], i)
            repl = read_string(args[2], i)
            flags = args.size == 4 ? read_string(args[3], i) : nil
            if s.nil? || pat.nil? || repl.nil? || (args.size == 4 && flags.nil?)
              builder.append_null
              next
            end
            if pat != last_pat || flags != last_flags || cached_re.nil?
              last_pat = pat
              last_flags = flags
              cached_re = compile_regex_with_flags(pat, flags)
            end
            re = cached_re.not_nil!
            # 3-arg form uses global replacement for backward compat; 4-arg respects 'g' flag
            if flags.nil? || flags.includes?('g')
              builder.append(s.gsub(re, repl))
            else
              builder.append(s.sub(re, repl))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # string_to_array(str, delim [, null_str]) -> List<Utf8View>
      session.register_udf("string_to_array", Arrow::DataType.list(Arrow::DataType.utf8_view)) do |args, pool|
        unless args.size == 2 || args.size == 3
          raise ArgumentError.new("string_to_array expects 2 or 3 arguments (str, delim [, null_str])")
        end
        len = args[0].length
        list_builder = Arrow::ListArrayBuilder.new(len, pool: pool)
        val_builder = Arrow::Utf8ViewArrayBuilder.new(len * 2, pool: pool)
        begin
          len.times do |i|
            s = read_string(args[0], i)
            if s.nil?
              list_builder.append_null
              next
            end
            delim = read_string(args[1], i)
            null_str = args.size == 3 ? read_string(args[2], i) : nil
            if s.empty?
              list_builder.append_list(0)
            elsif delim.nil?
              # PostgreSQL/DataFusion: NULL delimiter splits into individual characters
              count = 0
              s.each_char do |ch|
                cs = ch.to_s
                if null_str && cs == null_str
                  val_builder.append_null
                else
                  val_builder.append(cs)
                end
                count += 1
              end
              list_builder.append_list(count)
            elsif delim.empty?
              if null_str && s == null_str
                val_builder.append_null
              else
                val_builder.append(s)
              end
              list_builder.append_list(1)
            else
              parts = s.split(delim)
              parts.each do |p|
                if null_str && p == null_str
                  val_builder.append_null
                else
                  val_builder.append(p)
                end
              end
              list_builder.append_list(parts.size)
            end
          end
          values = val_builder.finish
          begin
            list_builder.finish(values, Arrow::DataType.list(Arrow::DataType.utf8_view))
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          list_builder.release
          val_builder.release
          raise ex
        end
      end
    end
  end
end
