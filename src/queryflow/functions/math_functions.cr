require "./helpers"

module QueryFlow
  module Functions
    # ------------------------------------------------------------------
    # Math Functions (Apache DataFusion datafusion-functions::math parity)
    # ------------------------------------------------------------------

    # Computes element-wise absolute value for a signed integer `PrimitiveArray(T)`,
    # raising `ArithmeticError` on `T::MIN` overflow.
    private def self.abs_signed_primitive(
      arr : Arrow::PrimitiveArray(T),
      pool : Arrow::MemoryPool,
    ) : Arrow::PrimitiveArray(T) forall T
      len = arr.length
      out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(T), pool: pool, zero: false)
      out_ptr = out_buf.as_ptr(T)
      src_ptr = arr.values_ptr
      valid = arr.validity

      begin
        if valid
          len.times do |i|
            if valid.valid?(i)
              v = src_ptr[i]
              if v == T::MIN
                raise ArithmeticError.new("abs overflow for #{T}::MIN")
              end
              out_ptr[i] = v < 0 ? -v : v
            else
              out_ptr[i] = T.zero
            end
          end
        else
          len.times do |i|
            v = src_ptr[i]
            if v == T::MIN
              raise ArithmeticError.new("abs overflow for #{T}::MIN")
            end
            out_ptr[i] = v < 0 ? -v : v
          end
        end
        Arrow::PrimitiveArray(T).new(out_buf, len, valid.try(&.retain), arr.data_type)
      rescue ex
        out_buf.release
        raise ex
      end
    end

    # Computes element-wise absolute value for a floating-point `PrimitiveArray(T)`.
    private def self.abs_float_primitive(
      arr : Arrow::PrimitiveArray(T),
      pool : Arrow::MemoryPool,
    ) : Arrow::PrimitiveArray(T) forall T
      len = arr.length
      out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(T), pool: pool, zero: false)
      out_ptr = out_buf.as_ptr(T)
      src_ptr = arr.values_ptr
      valid = arr.validity

      begin
        if valid
          len.times do |i|
            out_ptr[i] = valid.valid?(i) ? src_ptr[i].abs : T.zero
          end
        else
          len.times do |i|
            out_ptr[i] = src_ptr[i].abs
          end
        end
        Arrow::PrimitiveArray(T).new(out_buf, len, valid.try(&.retain), arr.data_type)
      rescue ex
        out_buf.release
        raise ex
      end
    end

    # Copies an unsigned integer `PrimitiveArray(T)` into a new buffer (absolute value is identity).
    private def self.abs_unsigned_primitive(
      arr : Arrow::PrimitiveArray(T),
      pool : Arrow::MemoryPool,
    ) : Arrow::PrimitiveArray(T) forall T
      len = arr.length
      out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(T), pool: pool, zero: false)
      if len > 0
        Arrow::AlignedLibC.memcpy(
          out_buf.data_ptr.as(Void*),
          arr.values_ptr.as(Void*),
          (len.to_i64 * sizeof(T)).to_u64
        )
      end
      Arrow::PrimitiveArray(T).new(out_buf, len, arr.validity.try(&.retain), arr.data_type)
    end

    # Registers a 1-argument `Float64 -> Float64` math SQL UDF named `name` on `session`.
    private def self.register_unary_f64_math(
      session : Session,
      name : String,
      &op : Float64 -> Float64
    ) : Nil
      session.register_udf(name, Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("#{name} expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              builder.append(op.call(v))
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
    end

    # Returns the unsigned magnitude `|v|` of any `Int64`, handling `Int64::MIN` without overflow.
    private def self.u64_abs_i64(v : Int64) : UInt64
      if v == Int64::MIN
        0x8000_0000_0000_0000_u64
      elsif v < 0
        (-v).to_u64
      else
        v.to_u64
      end
    end

    # Computes the greatest common divisor of two `UInt64` values via Euclid's algorithm.
    private def self.gcd_u64(a : UInt64, b : UInt64) : UInt64
      x = a
      y = b
      while y != 0_u64
        x, y = y, x % y
      end
      x
    end

    # Truncates `v` toward zero to `digits` decimal places (negative `digits` truncates left of the decimal point).
    private def self.trunc_f64(v : Float64, digits : Int32) : Float64
      return v if v.nan? || v.infinite? || v == 0.0
      return v.trunc if digits == 0
      if digits > 0
        return v if digits > 308
        factor = 10.0 ** digits
        return v if factor.infinite?
        (v * factor).trunc / factor
      else
        neg = -digits
        return 0.0 if neg > 308
        factor = 10.0 ** neg
        return 0.0 if factor.infinite?
        (v / factor).trunc * factor
      end
    end

    # Registers all math SQL UDFs (`abs`, `round`, `ceil`/`ceiling`, `floor`, `sqrt`,
    # trig/hyperbolic, logs, `pow`/`power`, `trunc`, `pi`, `random`, `isnan`, `iszero`,
    # `nanvl`, `greatest`, `least`, `gcd`, `lcm`, `factorial`) on `session`.
    private def self.register_math_functions(session : Session) : Nil
      # abs(x): unwraps ConstantArray, supports signed/unsigned ints & floats, guards Int::MIN safely
      abs_udf = DynamicScalarUDF.new(
        "abs",
        ->(arg_types : Array(Arrow::DataType)) do
          arg_types.empty? ? Arrow::DataType.float64 : arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("abs expects 1 argument") unless args.size == 1
        raw = args[0]
        arr : Arrow::ColumnArray = raw
        owned_mat = false
        if raw.is_a?(Arrow::ConstantArray)
          arr = QueryFlow.materialize_if_constant(raw, pool)
          owned_mat = true
        end
        begin
          case arr
          when Arrow::Int64Array      then abs_signed_primitive(arr, pool)
          when Arrow::Int32Array      then abs_signed_primitive(arr, pool)
          when Arrow::Int16Array      then abs_signed_primitive(arr, pool)
          when Arrow::Int8Array       then abs_signed_primitive(arr, pool)
          when Arrow::UInt64Array     then abs_unsigned_primitive(arr, pool)
          when Arrow::UInt32Array     then abs_unsigned_primitive(arr, pool)
          when Arrow::UInt16Array     then abs_unsigned_primitive(arr, pool)
          when Arrow::UInt8Array      then abs_unsigned_primitive(arr, pool)
          when Arrow::Float64Array    then abs_float_primitive(arr, pool)
          when Arrow::Float32Array    then abs_float_primitive(arr, pool)
          when Arrow::NullColumnArray then Arrow::NullColumnArray.new(arr.length)
          else
            raise TypeError.new("abs not supported for #{arr.data_type}")
          end
        ensure
          arr.release if owned_mat
        end
      end
      session.register_udf(abs_udf)

      # round(x [, digits])
      session.register_udf("round", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("round expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            v = read_float64(args[0], i)
            if v.nil?
              builder.append_null
            elsif args.size == 2
              digits = read_int64(args[1], i)
              if digits.nil?
                builder.append_null
              else
                builder.append(v.round(digits.to_i32, mode: :ties_away))
              end
            else
              builder.append(v.round(mode: :ties_away))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # ceil(x) / ceiling(x)
      ceil_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("ceil expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              builder.append(v.ceil)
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
      session.register_udf(BlockScalarUDF.new("ceil", Arrow::DataType.float64, &ceil_fn))
      session.register_udf(BlockScalarUDF.new("ceiling", Arrow::DataType.float64, &ceil_fn))

      # floor(x)
      register_unary_f64_math(session, "floor") { |v| v.floor }

      # sqrt(x)
      session.register_udf("sqrt", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("sqrt expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              if v < 0.0
                builder.append_null
              else
                builder.append(Math.sqrt(v))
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

      # Trig & Hyperbolic
      register_unary_f64_math(session, "sin") { |v| Math.sin(v) }
      register_unary_f64_math(session, "cos") { |v| Math.cos(v) }
      register_unary_f64_math(session, "tan") { |v| Math.tan(v) }
      register_unary_f64_math(session, "cot") { |v| 1.0 / Math.tan(v) }
      register_unary_f64_math(session, "asin") { |v| Math.asin(v) }
      register_unary_f64_math(session, "acos") { |v| Math.acos(v) }
      register_unary_f64_math(session, "atan") { |v| Math.atan(v) }
      register_unary_f64_math(session, "sinh") { |v| Math.sinh(v) }
      register_unary_f64_math(session, "cosh") { |v| Math.cosh(v) }
      register_unary_f64_math(session, "tanh") { |v| Math.tanh(v) }

      # Exponential, Logarithms, Roots, Sign, Angle conversion
      register_unary_f64_math(session, "exp") { |v| Math.exp(v) }
      register_unary_f64_math(session, "ln") { |v| Math.log(v) }
      register_unary_f64_math(session, "log2") { |v| Math.log2(v) }
      register_unary_f64_math(session, "log10") { |v| Math.log10(v) }
      register_unary_f64_math(session, "cbrt") { |v| Math.cbrt(v) }
      register_unary_f64_math(session, "signum") do |v|
        v.nan? ? Float64::NAN : (v > 0.0 ? 1.0 : (v < 0.0 ? -1.0 : 0.0))
      end
      register_unary_f64_math(session, "degrees") { |v| v * (180.0 / Math::PI) }
      register_unary_f64_math(session, "radians") { |v| v * (Math::PI / 180.0) }

      # atan2(y, x)
      session.register_udf("atan2", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("atan2 expects 2 arguments (y, x)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            y = read_float64(args[0], i)
            x = read_float64(args[1], i)
            if y.nil? || x.nil?
              builder.append_null
            else
              builder.append(Math.atan2(y, x))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # log(x) -> base-10 log; log(base, x) -> log_base(x)
      session.register_udf("log", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("log expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          if args.size == 1
            len.times do |i|
              if v = read_float64(args[0], i)
                builder.append(Math.log10(v))
              else
                builder.append_null
              end
            end
          else
            len.times do |i|
              base = read_float64(args[0], i)
              x = read_float64(args[1], i)
              if base.nil? || x.nil?
                builder.append_null
              else
                builder.append(Math.log(x) / Math.log(base))
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # pow(base, exp) / power(base, exp)
      pow_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("pow expects 2 arguments (base, exponent)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            b = read_float64(args[0], i)
            e = read_float64(args[1], i)
            if b.nil? || e.nil?
              builder.append_null
            else
              builder.append(b ** e)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("pow", Arrow::DataType.float64, &pow_fn))
      session.register_udf(BlockScalarUDF.new("power", Arrow::DataType.float64, &pow_fn))

      # trunc(x [, digits])
      session.register_udf("trunc", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("trunc expects 1 or 2 arguments") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            v = read_float64(args[0], i)
            if v.nil?
              builder.append_null
            elsif args.size == 2
              d = read_int64(args[1], i)
              if d.nil?
                builder.append_null
              else
                builder.append(trunc_f64(v, d.to_i32))
              end
            else
              builder.append(v.trunc)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # pi() — returns 1-element array with 0 args, or matches input length with 1 dummy arg
      session.register_udf("pi", Arrow::DataType.float64, nullable: false) do |args, pool|
        raise ArgumentError.new("pi expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Float64), pool: pool, zero: false)
        ptr = buf.as_ptr(Float64)
        len.times { |i| ptr[i] = Math::PI }
        Arrow::Float64Array.new(buf, len, nil)
      end

      # random() — returns 1-element array with 0 args, or matches input length with 1 dummy arg
      session.register_udf("random", Arrow::DataType.float64, nullable: false) do |args, pool|
        raise ArgumentError.new("random expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Float64), pool: pool, zero: false)
        ptr = buf.as_ptr(Float64)
        len.times { |i| ptr[i] = Random.rand }
        Arrow::Float64Array.new(buf, len, nil)
      end

      # isnan(x) -> Boolean
      session.register_udf("isnan", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("isnan expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              builder.append(v.nan?)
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

      # iszero(x) -> Boolean
      session.register_udf("iszero", Arrow::DataType.boolean) do |args, pool|
        raise ArgumentError.new("iszero expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if v = read_float64(args[0], i)
              builder.append(v == 0.0)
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

      # nanvl(x, y) -> returns y if x is NaN, otherwise x
      session.register_udf("nanvl", Arrow::DataType.float64) do |args, pool|
        raise ArgumentError.new("nanvl expects 2 arguments (x, y)") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            x = read_float64(args[0], i)
            if x.nil?
              builder.append_null
            elsif x.nan?
              y = read_float64(args[1], i)
              y.nil? ? builder.append_null : builder.append(y)
            else
              builder.append(x)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # greatest(a, b, ...) — skips NULLs, returns NULL only if all arguments are NULL
      greatest_udf = DynamicScalarUDF.new(
        "greatest",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("greatest expects at least 1 argument") if arg_types.empty?
          common_element_type(arg_types)
        end
      ) do |args, pool|
        raise ArgumentError.new("greatest expects at least 1 argument") if args.empty?
        out_dt = common_element_type(args.map(&.data_type))
        len = args[0].length
        refs = Array(ArrayRef?).new(len, nil)
        len.times do |i|
          best : ArrayRef? = nil
          args.each do |arg|
            u_arr, u_idx = unwrap_row(arg, i)
            next if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
            if cur = best
              if compare_elements(u_arr, u_idx, cur[0], cur[1]) > 0
                best = {u_arr, u_idx}
              end
            else
              best = {u_arr, u_idx}
            end
          end
          refs[i] = best
        end
        build_array_from_refs(refs, out_dt, pool)
      end
      session.register_udf(greatest_udf)

      # least(a, b, ...) — skips NULLs, returns NULL only if all arguments are NULL
      least_udf = DynamicScalarUDF.new(
        "least",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("least expects at least 1 argument") if arg_types.empty?
          common_element_type(arg_types)
        end
      ) do |args, pool|
        raise ArgumentError.new("least expects at least 1 argument") if args.empty?
        out_dt = common_element_type(args.map(&.data_type))
        len = args[0].length
        refs = Array(ArrayRef?).new(len, nil)
        len.times do |i|
          best : ArrayRef? = nil
          args.each do |arg|
            u_arr, u_idx = unwrap_row(arg, i)
            next if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
            if cur = best
              if compare_elements(u_arr, u_idx, cur[0], cur[1]) < 0
                best = {u_arr, u_idx}
              end
            else
              best = {u_arr, u_idx}
            end
          end
          refs[i] = best
        end
        build_array_from_refs(refs, out_dt, pool)
      end
      session.register_udf(least_udf)

      # gcd(a, b) -> Int64
      session.register_udf("gcd", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("gcd expects 2 arguments") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            a = read_int64(args[0], i)
            b = read_int64(args[1], i)
            if a.nil? || b.nil?
              builder.append_null
            else
              g = gcd_u64(u64_abs_i64(a), u64_abs_i64(b))
              if g > Int64::MAX.to_u64
                raise ArithmeticError.new("gcd overflow for (#{a}, #{b})")
              end
              builder.append(g.to_i64)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # lcm(a, b) -> Int64
      session.register_udf("lcm", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("lcm expects 2 arguments") unless args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            a = read_int64(args[0], i)
            b = read_int64(args[1], i)
            if a.nil? || b.nil?
              builder.append_null
            elsif a == 0_i64 || b == 0_i64
              builder.append(0_i64)
            else
              ua = u64_abs_i64(a)
              ub = u64_abs_i64(b)
              g = gcd_u64(ua, ub)
              q = ua // g
              # Checked multiplication in UInt128 to prevent overflow
              prod = q.to_u128 * ub.to_u128
              if prod > Int64::MAX.to_u128
                raise ArithmeticError.new("lcm overflow for (#{a}, #{b})")
              end
              builder.append(prod.to_i64)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # factorial(n) -> Int64 (0! = 1, negative -> 1 per DataFusion/PostgreSQL, > 20 raises ArithmeticError)
      session.register_udf("factorial", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("factorial expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            n = read_int64(args[0], i)
            if n.nil?
              builder.append_null
            elsif n <= 1_i64
              builder.append(1_i64)
            elsif n > 20_i64
              raise ArithmeticError.new("factorial overflow for #{n} (max supported is 20)")
            else
              acc = 1_i64
              (2_i64..n).each { |k| acc *= k }
              builder.append(acc)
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
