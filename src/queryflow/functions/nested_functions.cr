require "./helpers"

module QueryFlow
  module Functions
    # ------------------------------------------------------------------
    # Nested Functions: Array / List / Struct / Map
    # (Apache DataFusion datafusion-functions-nested parity)
    # ------------------------------------------------------------------

    # Unwraps `ConstantArray` wrappers around a `ListArray` at `row`, returning `{nil, 0}` if NULL.
    private def self.unwrap_list_row(arr : Arrow::ColumnArray, row : Int32) : {Arrow::ListArray?, Int32}
      u_arr, u_idx = unwrap_row(arr, row)
      return {nil, 0} if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
      {u_arr.as(Arrow::ListArray), u_idx}
    end

    # Unwraps `ConstantArray` wrappers around a `MapArray` at `row`, returning `{nil, 0}` if NULL.
    private def self.unwrap_map_row(arr : Arrow::ColumnArray, row : Int32) : {Arrow::MapArray?, Int32}
      u_arr, u_idx = unwrap_row(arr, row)
      return {nil, 0} if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
      {u_arr.as(Arrow::MapArray), u_idx}
    end

    # Returns the innermost non-`List` element `Arrow::DataType` of a possibly nested list type `dt`.
    private def self.flatten_leaf_type(dt : Arrow::DataType) : Arrow::DataType
      cur = dt
      while cur.list?
        cur = cur.list_element_type
      end
      cur
    end

    # Recursively appends leaf element `ArrayRef`s from nested `ListArray` `la` at `row` into `out_refs`.
    private def self.collect_flattened_refs(
      la : Arrow::ListArray,
      row : Int32,
      out_refs : Array(ArrayRef?),
    ) : Nil
      s, e = la.value_range(row)
      vals = la.values
      if vals.is_a?(Arrow::ListArray)
        (s...e).each do |k|
          next if vals.null?(k)
          collect_flattened_refs(vals, k, out_refs)
        end
      else
        (s...e).each do |k|
          out_refs << {vals, k}
        end
      end
    end

    # Recursively counts the total number of leaf elements in a `ListArray` (or entries in a `MapArray`) at `row`.
    private def self.recursive_cardinality(arr : Arrow::ColumnArray, row : Int32) : Int64
      u_arr, u_idx = unwrap_row(arr, row)
      return 0_i64 if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
      case u_arr
      when Arrow::ListArray
        s, e = u_arr.value_range(u_idx)
        vals = u_arr.values
        if vals.is_a?(Arrow::ListArray)
          total = 0_i64
          (s...e).each do |k|
            total += recursive_cardinality(vals, k) unless vals.null?(k)
          end
          total
        else
          (e - s).to_i64
        end
      when Arrow::MapArray
        u_arr.map_length(u_idx).to_i64
      else
        raise TypeError.new("cardinality expects List or Map, got #{u_arr.data_type}")
      end
    end

    # Returns `true` if `la` at `row` contains an element equal to `{needle_arr, needle_idx}`.
    private def self.list_contains_element?(
      la : Arrow::ListArray,
      row : Int32,
      needle_arr : Arrow::ColumnArray,
      needle_idx : Int32,
    ) : Bool
      s, e = la.value_range(row)
      vals = la.values
      (s...e).each do |k|
        return true if elements_equal?(vals, k, needle_arr, needle_idx)
      end
      false
    end

    # Builds an `Int64` `ListArray` of arithmetic progressions for `range` (`inclusive: false`)
    # or `generate_series` (`inclusive: true`).
    private def self.build_series_list(
      args : Array(Arrow::ColumnArray),
      inclusive : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::ListArray
      len = args[0].length
      list_builder = Arrow::ListArrayBuilder.new(len, pool: pool)
      val_builder = Arrow::PrimitiveArrayBuilder(Int64).new(len * 4, pool: pool)
      begin
        len.times do |i|
          start_v : Int64?
          stop_v : Int64?
          step_v : Int64?

          if args.size == 1
            start_v = 0_i64
            stop_v = read_int64(args[0], i)
            step_v = 1_i64
          elsif args.size == 2
            start_v = read_int64(args[0], i)
            stop_v = read_int64(args[1], i)
            step_v = 1_i64
          else
            start_v = read_int64(args[0], i)
            stop_v = read_int64(args[1], i)
            step_v = read_int64(args[2], i)
          end

          if start_v.nil? || stop_v.nil? || step_v.nil?
            list_builder.append_null
            next
          end
          raise ArgumentError.new("range/generate_series step cannot be 0") if step_v == 0_i64

          count = 0
          cur = start_v
          if step_v > 0
            while inclusive ? (cur <= stop_v) : (cur < stop_v)
              val_builder.append(cur)
              count += 1
              break if stop_v - cur < step_v
              cur += step_v
            end
          else
            while inclusive ? (cur >= stop_v) : (cur > stop_v)
              val_builder.append(cur)
              count += 1
              break if cur - stop_v < -step_v
              cur += step_v
            end
          end
          list_builder.append_list(count)
        end

        values = val_builder.finish
        begin
          list_builder.finish(values, Arrow::DataType.list(Arrow::DataType.int64))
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

    # Registers all nested-type SQL UDFs (`make_array`, `array_*`, `cardinality`, `flatten`,
    # `range`, `generate_series`, `named_struct`, `struct`, `map`, `map_keys`, `map_values`,
    # `map_entries`, `map_extract`) on `session`.
    private def self.register_nested_functions(session : Session) : Nil
      # ------------------------------------------------------------------
      # 1. make_array(e1, e2, ...) -> List<T>
      # ------------------------------------------------------------------
      make_array_udf = DynamicScalarUDF.new(
        "make_array",
        ->(arg_types : Array(Arrow::DataType)) do
          elem_dt = arg_types.empty? ? Arrow::DataType.null : common_element_type(arg_types)
          Arrow::DataType.list(elem_dt)
        end,
        nullable: false
      ) do |args, pool|
        if args.empty?
          lb = Arrow::ListArrayBuilder.new(1, pool: pool)
          begin
            lb.append_list(0)
            lb.finish(Arrow::NullColumnArray.new(0), Arrow::DataType.list(Arrow::DataType.null))
          rescue ex
            lb.release
            raise ex
          end
        else
          elem_dt = common_element_type(args.map(&.data_type))
          out_dt = Arrow::DataType.list(elem_dt)
          len = args[0].length
          lb = Arrow::ListArrayBuilder.new(len, pool: pool)
          refs = Array(ArrayRef?).new(len * args.size)
          begin
            len.times do |i|
              args.each { |arg| refs << {arg, i} }
              lb.append_list(args.size)
            end
            values = build_array_from_refs(refs, elem_dt, pool)
            begin
              lb.finish(values, out_dt)
            rescue ex
              values.release
              raise ex
            end
          rescue ex
            lb.release
            raise ex
          end
        end
      end
      session.register_udf(make_array_udf)

      # ------------------------------------------------------------------
      # 2. array_length(arr [, dim]) & cardinality(arr_or_map) -> Int64
      # ------------------------------------------------------------------
      session.register_udf("array_length", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("array_length expects 1 or 2 arguments (arr [, dim])") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            la, idx = unwrap_list_row(args[0], i)
            if la.nil?
              builder.append_null
              next
            end
            dim = args.size == 2 ? read_int64(args[1], i) : 1_i64
            if dim.nil? || dim < 1
              builder.append_null
              next
            end
            cur_la : Arrow::ListArray? = la
            cur_idx = idx
            d = 1_i64
            while d < dim && cur_la
              s, e = cur_la.value_range(cur_idx)
              if s >= e || !cur_la.values.is_a?(Arrow::ListArray)
                cur_la = nil
                break
              end
              inner = cur_la.values.as(Arrow::ListArray)
              if inner.null?(s)
                cur_la = nil
                break
              end
              cur_la = inner
              cur_idx = s
              d += 1
            end
            if target = cur_la
              builder.append(target.list_length(cur_idx).to_i64)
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

      session.register_udf("cardinality", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("cardinality expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            u_arr, u_idx = unwrap_row(args[0], i)
            if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
              builder.append_null
            else
              builder.append(recursive_cardinality(u_arr, u_idx))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # ------------------------------------------------------------------
      # 3. array_element(arr, idx) / element_at(arr_or_map, idx_or_key)
      # ------------------------------------------------------------------
      element_at_return_type = ->(arg_types : Array(Arrow::DataType)) do
        raise ArgumentError.new("array_element/element_at expects 2 arguments") unless arg_types.size == 2
        if arg_types[0].list?
          arg_types[0].list_element_type
        elsif arg_types[0].map?
          arg_types[0].map_value_type
        elsif arg_types[0].null?
          Arrow::DataType.null
        else
          raise TypeError.new("array_element/element_at expects List or Map, got #{arg_types[0]}")
        end
      end

      element_at_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("array_element/element_at expects 2 arguments") unless args.size == 2
        len = args[0].length
        dt0 = args[0].data_type
        if dt0.null?
          return Arrow::NullColumnArray.new(len)
        elsif dt0.map?
          val_dt = dt0.map_value_type
          refs = Array(ArrayRef?).new(len, nil)
          len.times do |i|
            ma, m_idx = unwrap_map_row(args[0], i)
            k_arr, k_idx = unwrap_row(args[1], i)
            next if ma.nil? || k_arr.is_a?(Arrow::NullColumnArray) || k_arr.null?(k_idx)
            s, e = ma.entry_range(m_idx)
            found : Int32? = nil
            (s...e).each do |pos|
              if elements_equal?(ma.keys, pos, k_arr, k_idx)
                found = pos
                break
              end
            end
            refs[i] = found ? {ma.values, found} : nil
          end
          return build_array_from_refs(refs, val_dt, pool)
        elsif dt0.list?
          elem_dt = dt0.list_element_type
          refs = Array(ArrayRef?).new(len, nil)
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            pos = read_int64(args[1], i)
            next if la.nil? || pos.nil? || pos == 0_i64
            s, e = la.value_range(l_idx)
            n = e - s
            zero_idx = pos > 0 ? (pos - 1).to_i32 : (n + pos.to_i32)
            if zero_idx >= 0 && zero_idx < n
              refs[i] = {la.values, s + zero_idx}
            end
          end
          return build_array_from_refs(refs, elem_dt, pool)
        else
          raise TypeError.new("array_element/element_at expects List or Map, got #{dt0}")
        end
      end
      session.register_udf(DynamicScalarUDF.new("array_element", element_at_return_type, &element_at_fn))
      session.register_udf(DynamicScalarUDF.new("element_at", element_at_return_type, &element_at_fn))

      # ------------------------------------------------------------------
      # 4. array_slice(arr, begin, end [, stride]) -> List<T>
      # ------------------------------------------------------------------
      array_slice_udf = DynamicScalarUDF.new(
        "array_slice",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_slice expects 3 or 4 arguments") unless arg_types.size == 3 || arg_types.size == 4
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_slice expects 3 or 4 arguments (arr, begin, end [, stride])") unless args.size == 3 || args.size == 4
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            b_arg = read_int64(args[1], i)
            e_arg = read_int64(args[2], i)
            stride = args.size == 4 ? read_int64(args[3], i) : 1_i64
            if la.nil? || b_arg.nil? || e_arg.nil? || stride.nil?
              lb.append_null
              next
            end
            raise ArgumentError.new("array_slice stride cannot be 0") if stride == 0_i64

            s, e = la.value_range(l_idx)
            n = e - s
            if n == 0
              lb.append_list(0)
              next
            end

            # 1-based inclusive bounds, negative counts from end
            b0 = b_arg > 0 ? (b_arg - 1).to_i64 : (b_arg < 0 ? n.to_i64 + b_arg : 0_i64)
            e0 = e_arg > 0 ? (e_arg - 1).to_i64 : (e_arg < 0 ? n.to_i64 + e_arg : -1_i64)

            count = 0
            if stride > 0
              b0 = 0_i64 if b0 < 0
              e0 = (n - 1).to_i64 if e0 >= n
              if b0 <= e0
                k = b0
                while k <= e0
                  refs << {la.values, s + k.to_i32}
                  count += 1
                  k += stride
                end
              end
            else
              b0 = (n - 1).to_i64 if b0 >= n
              e0 = 0_i64 if e0 < 0
              if b0 >= e0 && b0 >= 0 && e0 < n
                k = b0
                while k >= e0
                  refs << {la.values, s + k.to_i32}
                  count += 1
                  k += stride
                end
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end
      session.register_udf(array_slice_udf)

      # ------------------------------------------------------------------
      # 5. array_append(arr, elem) & array_prepend(elem, arr) -> List<T>
      # ------------------------------------------------------------------
      array_append_udf = DynamicScalarUDF.new(
        "array_append",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_append expects 2 arguments (arr, elem)") unless arg_types.size == 2
          if arg_types[0].list?
            Arrow::DataType.list(common_element_type([arg_types[0].list_element_type, arg_types[1]]))
          else
            Arrow::DataType.list(arg_types[1])
          end
        end,
        nullable: false
      ) do |args, pool|
        raise ArgumentError.new("array_append expects 2 arguments (arr, elem)") unless args.size == 2
        len = args[0].length
        elem_dt = if args[0].data_type.list?
                    common_element_type([args[0].data_type.list_element_type, args[1].data_type])
                  else
                    args[1].data_type
                  end
        out_dt = Arrow::DataType.list(elem_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            if la.nil?
              refs << {args[1], i}
              lb.append_list(1)
            else
              s, e = la.value_range(l_idx)
              (s...e).each { |k| refs << {la.values, k} }
              refs << {args[1], i}
              lb.append_list((e - s) + 1)
            end
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end
      session.register_udf(array_append_udf)

      array_prepend_udf = DynamicScalarUDF.new(
        "array_prepend",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_prepend expects 2 arguments (elem, arr)") unless arg_types.size == 2
          if arg_types[1].list?
            Arrow::DataType.list(common_element_type([arg_types[0], arg_types[1].list_element_type]))
          else
            Arrow::DataType.list(arg_types[0])
          end
        end,
        nullable: false
      ) do |args, pool|
        raise ArgumentError.new("array_prepend expects 2 arguments (elem, arr)") unless args.size == 2
        len = args[1].length
        elem_dt = if args[1].data_type.list?
                    common_element_type([args[0].data_type, args[1].data_type.list_element_type])
                  else
                    args[0].data_type
                  end
        out_dt = Arrow::DataType.list(elem_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[1], i)
            if la.nil?
              refs << {args[0], i}
              lb.append_list(1)
            else
              refs << {args[0], i}
              s, e = la.value_range(l_idx)
              (s...e).each { |k| refs << {la.values, k} }
              lb.append_list((e - s) + 1)
            end
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end
      session.register_udf(array_prepend_udf)

      # ------------------------------------------------------------------
      # 6. array_concat(arr1, arr2, ...) -> List<T>
      # ------------------------------------------------------------------
      array_concat_udf = DynamicScalarUDF.new(
        "array_concat",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_concat expects at least 1 argument") if arg_types.empty?
          elem_types = arg_types.compact_map { |dt| dt.list? ? dt.list_element_type : nil }
          Arrow::DataType.list(common_element_type(elem_types))
        end
      ) do |args, pool|
        raise ArgumentError.new("array_concat expects at least 1 argument") if args.empty?
        len = args[0].length
        elem_types = args.compact_map { |a| a.data_type.list? ? a.data_type.list_element_type : nil }
        elem_dt = common_element_type(elem_types)
        out_dt = Arrow::DataType.list(elem_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            any_non_null = false
            count = 0
            args.each do |arg|
              la, l_idx = unwrap_list_row(arg, i)
              next if la.nil?
              any_non_null = true
              s, e = la.value_range(l_idx)
              (s...e).each { |k| refs << {la.values, k} }
              count += (e - s)
            end
            if any_non_null
              lb.append_list(count)
            else
              lb.append_null
            end
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end
      session.register_udf(array_concat_udf)

      # ------------------------------------------------------------------
      # 7. array_contains / has / array_has / has_all / has_any -> Boolean
      # ------------------------------------------------------------------
      array_has_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("array_contains/has expects 2 arguments (arr, elem)") unless args.size == 2
        len = args[0].length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            n_arr, n_idx = unwrap_row(args[1], i)
            if la.nil? || n_arr.is_a?(Arrow::NullColumnArray) || n_arr.null?(n_idx)
              builder.append_null
            else
              builder.append(list_contains_element?(la, l_idx, n_arr, n_idx))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("array_contains", Arrow::DataType.boolean, &array_has_fn))
      session.register_udf(BlockScalarUDF.new("has", Arrow::DataType.boolean, &array_has_fn))
      session.register_udf(BlockScalarUDF.new("array_has", Arrow::DataType.boolean, &array_has_fn))

      has_all_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("has_all expects 2 arguments (arr1, arr2)") unless args.size == 2
        len = args[0].length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            la1, idx1 = unwrap_list_row(args[0], i)
            la2, idx2 = unwrap_list_row(args[1], i)
            if la1.nil? || la2.nil?
              builder.append_null
              next
            end
            s2, e2 = la2.value_range(idx2)
            all_found = true
            (s2...e2).each do |k|
              unless list_contains_element?(la1, idx1, la2.values, k)
                all_found = false
                break
              end
            end
            builder.append(all_found)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("has_all", Arrow::DataType.boolean, &has_all_fn))
      session.register_udf(BlockScalarUDF.new("array_has_all", Arrow::DataType.boolean, &has_all_fn))

      has_any_fn = ->(args : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        raise ArgumentError.new("has_any expects 2 arguments (arr1, arr2)") unless args.size == 2
        len = args[0].length
        builder = Arrow::BooleanArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            la1, idx1 = unwrap_list_row(args[0], i)
            la2, idx2 = unwrap_list_row(args[1], i)
            if la1.nil? || la2.nil?
              builder.append_null
              next
            end
            s2, e2 = la2.value_range(idx2)
            any_found = false
            (s2...e2).each do |k|
              if list_contains_element?(la1, idx1, la2.values, k)
                any_found = true
                break
              end
            end
            builder.append(any_found)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
      session.register_udf(BlockScalarUDF.new("has_any", Arrow::DataType.boolean, &has_any_fn))
      session.register_udf(BlockScalarUDF.new("array_has_any", Arrow::DataType.boolean, &has_any_fn))

      # ------------------------------------------------------------------
      # 8. array_position(arr, elem [, start_idx]) -> Int64 (1-based or NULL)
      # ------------------------------------------------------------------
      session.register_udf("array_position", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("array_position expects 2 or 3 arguments (arr, elem [, start])") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            n_arr, n_idx = unwrap_row(args[1], i)
            start_1 = args.size == 3 ? read_int64(args[2], i) : 1_i64
            if la.nil? || n_arr.is_a?(Arrow::NullColumnArray) || n_arr.null?(n_idx) || start_1.nil?
              builder.append_null
              next
            end
            s, e = la.value_range(l_idx)
            n = e - s
            start0 = Math.max(0, (start_1 - 1).to_i32)
            found : Int64? = nil
            k = start0
            while k < n
              if elements_equal?(la.values, s + k, n_arr, n_idx)
                found = (k + 1).to_i64
                break
              end
              k += 1
            end
            found ? builder.append(found) : builder.append_null
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # ------------------------------------------------------------------
      # 9. array_remove / array_remove_all / array_remove_n -> List<T>
      # ------------------------------------------------------------------
      array_remove_impl = ->(args : Array(Arrow::ColumnArray), max_removals_default : Int64, pool : Arrow::MemoryPool) : Arrow::ColumnArray do
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            if la.nil?
              lb.append_null
              next
            end
            limit = args.size == 3 ? (read_int64(args[2], i) || 0_i64) : max_removals_default
            n_arr, n_idx = unwrap_row(args[1], i)
            n_is_null = n_arr.is_a?(Arrow::NullColumnArray) || n_arr.null?(n_idx)
            s, e = la.value_range(l_idx)
            removed = 0_i64
            count = 0
            (s...e).each do |k|
              if !n_is_null && removed < limit && elements_equal?(la.values, k, n_arr, n_idx)
                removed += 1
              else
                refs << {la.values, k}
                count += 1
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end

      session.register_udf(DynamicScalarUDF.new(
        "array_remove",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_remove expects 2 arguments (arr, elem)") unless arg_types.size == 2
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_remove expects 2 arguments (arr, elem)") unless args.size == 2
        array_remove_impl.call(args, 1_i64, pool)
      end)

      session.register_udf(DynamicScalarUDF.new(
        "array_remove_all",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_remove_all expects 2 arguments (arr, elem)") unless arg_types.size == 2
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_remove_all expects 2 arguments (arr, elem)") unless args.size == 2
        array_remove_impl.call(args, Int64::MAX, pool)
      end)

      session.register_udf(DynamicScalarUDF.new(
        "array_remove_n",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_remove_n expects 3 arguments (arr, elem, n)") unless arg_types.size == 3
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_remove_n expects 3 arguments (arr, elem, n)") unless args.size == 3
        array_remove_impl.call(args, 0_i64, pool)
      end)

      # ------------------------------------------------------------------
      # 10. array_distinct(arr) -> List<T>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "array_distinct",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_distinct expects 1 argument") unless arg_types.size == 1
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_distinct expects 1 argument") unless args.size == 1
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            if la.nil?
              lb.append_null
              next
            end
            s, e = la.value_range(l_idx)
            seen = Set(HashKey).new
            count = 0
            (s...e).each do |k|
              key = element_hash_key(la.values, k)
              unless seen.includes?(key)
                seen << key
                refs << {la.values, k}
                count += 1
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 11. array_sort(arr [, desc_str [, nulls_str]]) -> List<T>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "array_sort",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_sort expects 1 to 3 arguments") unless arg_types.size >= 1 && arg_types.size <= 3
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_sort expects 1 to 3 arguments") unless args.size >= 1 && args.size <= 3
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            if la.nil?
              lb.append_null
              next
            end
            desc = false
            if args.size >= 2
              if ord = read_string(args[1], i)
                case ord.strip.upcase
                when "DESC", "DESCENDING" then desc = true
                when "ASC", "ASCENDING"   then desc = false
                else
                  raise ArgumentError.new("Invalid array_sort order: #{ord.inspect}")
                end
              end
            end
            nulls_first = false
            if args.size == 3
              if nf = read_string(args[2], i)
                case nf.strip.upcase
                when "NULLS FIRST" then nulls_first = true
                when "NULLS LAST"  then nulls_first = false
                else
                  raise ArgumentError.new("Invalid array_sort nulls order: #{nf.inspect}")
                end
              end
            end

            s, e = la.value_range(l_idx)
            vals = la.values
            non_null_indices = [] of Int32
            null_indices = [] of Int32
            (s...e).each do |k|
              if vals.null?(k)
                null_indices << k
              else
                non_null_indices << k
              end
            end

            non_null_indices.sort! do |a, b|
              c = compare_elements(vals, a, vals, b)
              desc ? -c : c
            end

            if nulls_first
              null_indices.each { |k| refs << {vals, k} }
              non_null_indices.each { |k| refs << {vals, k} }
            else
              non_null_indices.each { |k| refs << {vals, k} }
              null_indices.each { |k| refs << {vals, k} }
            end
            lb.append_list(e - s)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 12. array_reverse(arr) -> List<T>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "array_reverse",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_reverse expects 1 argument") unless arg_types.size == 1
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_reverse expects 1 argument") unless args.size == 1
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            if la.nil?
              lb.append_null
              next
            end
            s, e = la.value_range(l_idx)
            (e - 1).downto(s) { |k| refs << {la.values, k} }
            lb.append_list(e - s)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 13. array_repeat(elem, count) -> List<T>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "array_repeat",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_repeat expects 2 arguments (elem, count)") unless arg_types.size == 2
          Arrow::DataType.list(arg_types[0])
        end
      ) do |args, pool|
        raise ArgumentError.new("array_repeat expects 2 arguments (elem, count)") unless args.size == 2
        len = args[0].length
        elem_dt = args[0].data_type
        out_dt = Arrow::DataType.list(elem_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            cnt = read_int64(args[1], i)
            if cnt.nil?
              lb.append_null
              next
            end
            n = cnt > 0 ? cnt.to_i32 : 0
            n.times { refs << {args[0], i} }
            lb.append_list(n)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 14. array_union / array_intersect / array_except -> List<T>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "array_union",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_union expects 2 arguments") unless arg_types.size == 2
          elem_types = arg_types.compact_map { |dt| dt.list? ? dt.list_element_type : nil }
          Arrow::DataType.list(common_element_type(elem_types))
        end
      ) do |args, pool|
        raise ArgumentError.new("array_union expects 2 arguments") unless args.size == 2
        len = args[0].length
        elem_types = args.compact_map { |a| a.data_type.list? ? a.data_type.list_element_type : nil }
        elem_dt = common_element_type(elem_types)
        out_dt = Arrow::DataType.list(elem_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la1, idx1 = unwrap_list_row(args[0], i)
            la2, idx2 = unwrap_list_row(args[1], i)
            if la1.nil? && la2.nil?
              lb.append_null
              next
            end
            seen = Set(HashKey).new
            count = 0
            if la1
              s1, e1 = la1.value_range(idx1)
              (s1...e1).each do |k|
                key = element_hash_key(la1.values, k)
                unless seen.includes?(key)
                  seen << key
                  refs << {la1.values, k}
                  count += 1
                end
              end
            end
            if la2
              s2, e2 = la2.value_range(idx2)
              (s2...e2).each do |k|
                key = element_hash_key(la2.values, k)
                unless seen.includes?(key)
                  seen << key
                  refs << {la2.values, k}
                  count += 1
                end
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      session.register_udf(DynamicScalarUDF.new(
        "array_intersect",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_intersect expects 2 arguments") unless arg_types.size == 2
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_intersect expects 2 arguments") unless args.size == 2
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la1, idx1 = unwrap_list_row(args[0], i)
            la2, idx2 = unwrap_list_row(args[1], i)
            if la1.nil? || la2.nil?
              lb.append_null
              next
            end
            s2, e2 = la2.value_range(idx2)
            right_set = Set(HashKey).new
            (s2...e2).each { |k| right_set << element_hash_key(la2.values, k) }

            s1, e1 = la1.value_range(idx1)
            emitted = Set(HashKey).new
            count = 0
            (s1...e1).each do |k|
              key = element_hash_key(la1.values, k)
              if right_set.includes?(key) && !emitted.includes?(key)
                emitted << key
                refs << {la1.values, k}
                count += 1
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      session.register_udf(DynamicScalarUDF.new(
        "array_except",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("array_except expects 2 arguments") unless arg_types.size == 2
          arg_types[0]
        end
      ) do |args, pool|
        raise ArgumentError.new("array_except expects 2 arguments") unless args.size == 2
        len = args[0].length
        out_dt = args[0].data_type
        elem_dt = out_dt.list_element_type
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la1, idx1 = unwrap_list_row(args[0], i)
            la2, idx2 = unwrap_list_row(args[1], i)
            if la1.nil? || la2.nil?
              lb.append_null
              next
            end
            s2, e2 = la2.value_range(idx2)
            right_set = Set(HashKey).new
            (s2...e2).each { |k| right_set << element_hash_key(la2.values, k) }

            s1, e1 = la1.value_range(idx1)
            emitted = Set(HashKey).new
            count = 0
            (s1...e1).each do |k|
              key = element_hash_key(la1.values, k)
              if !right_set.includes?(key) && !emitted.includes?(key)
                emitted << key
                refs << {la1.values, k}
                count += 1
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, elem_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 15. flatten(nested_list) -> 1D List<LeafT>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "flatten",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("flatten expects 1 argument") unless arg_types.size == 1
          Arrow::DataType.list(flatten_leaf_type(arg_types[0]))
        end
      ) do |args, pool|
        raise ArgumentError.new("flatten expects 1 argument") unless args.size == 1
        len = args[0].length
        leaf_dt = flatten_leaf_type(args[0].data_type)
        out_dt = Arrow::DataType.list(leaf_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            if la.nil?
              lb.append_null
              next
            end
            before = refs.size
            collect_flattened_refs(la, l_idx, refs)
            lb.append_list(refs.size - before)
          end
          values = build_array_from_refs(refs, leaf_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 16. range(stop) / range(start, stop [, step]) & generate_series(start, stop [, step])
      # ------------------------------------------------------------------
      session.register_udf("range", Arrow::DataType.list(Arrow::DataType.int64)) do |args, pool|
        raise ArgumentError.new("range expects 1 to 3 arguments ([start,] stop [, step])") unless args.size >= 1 && args.size <= 3
        build_series_list(args, inclusive: false, pool: pool)
      end

      session.register_udf("generate_series", Arrow::DataType.list(Arrow::DataType.int64)) do |args, pool|
        raise ArgumentError.new("generate_series expects 1 to 3 arguments (start, stop [, step])") unless args.size >= 1 && args.size <= 3
        build_series_list(args, inclusive: true, pool: pool)
      end

      # ------------------------------------------------------------------
      # 17. array_to_string(arr, delim [, null_str]) -> Utf8View
      # ------------------------------------------------------------------
      session.register_udf("array_to_string", Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("array_to_string expects 2 or 3 arguments (arr, delim [, null_str])") unless args.size == 2 || args.size == 3
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            la, l_idx = unwrap_list_row(args[0], i)
            delim = read_string(args[1], i)
            if la.nil? || delim.nil?
              builder.append_null
              next
            end
            null_str = args.size == 3 ? read_string(args[2], i) : nil
            s, e = la.value_range(l_idx)
            first = true
            joined = String.build do |io|
              (s...e).each do |k|
                piece = read_as_string(la.values, k)
                if piece.nil?
                  next unless null_str
                  io << delim unless first
                  io << null_str
                  first = false
                else
                  io << delim unless first
                  io << piece
                  first = false
                end
              end
            end
            builder.append(joined)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # ------------------------------------------------------------------
      # 18. struct(v1, v2, ...) & named_struct(k1, v1, k2, v2, ...)
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "struct",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("struct expects at least 1 argument") if arg_types.empty?
          fields = Array({String, Arrow::DataType}).new(arg_types.size) { |i| {"c#{i}", arg_types[i]} }
          Arrow::DataType.struct_type(fields)
        end,
        nullable: false
      ) do |args, pool|
        raise ArgumentError.new("struct expects at least 1 argument") if args.empty?
        len = args[0].length
        names = Array(String).new(args.size) { |i| "c#{i}" }
        children = Array(Arrow::ColumnArray).new(args.size)
        begin
          args.each do |arg|
            if arg.is_a?(Arrow::ConstantArray)
              children << QueryFlow.materialize_if_constant(arg, pool)
            else
              children << arg.retain
            end
          end
          Arrow::StructArray.new(names, children, len)
        rescue ex
          children.each(&.release)
          raise ex
        end
      end)

      session.register_udf(DynamicScalarUDF.new(
        "named_struct",
        ->(arg_types : Array(Arrow::DataType)) do
          unless arg_types.size >= 2 && arg_types.size.even?
            raise ArgumentError.new("named_struct expects an even number of arguments >= 2 (k1, v1, ...)")
          end
          pair_count = arg_types.size // 2
          fields = Array({String, Arrow::DataType}).new(pair_count) { |i| {"c#{i}", arg_types[i * 2 + 1]} }
          Arrow::DataType.struct_type(fields)
        end,
        nullable: false,
        args_return_type_fn: ->(args : Array(LogicalExpr), schema : Arrow::Schema) do
          unless args.size >= 2 && args.size.even?
            raise ArgumentError.new("named_struct expects an even number of arguments >= 2 (k1, v1, ...)")
          end
          pair_count = args.size // 2
          fields = Array({String, Arrow::DataType}).new(pair_count) do |i|
            key_expr = args[i * 2]
            kname = if key_expr.is_a?(LiteralExpr) && (ks = key_expr.value.value).is_a?(String)
                      ks
                    else
                      "c#{i}"
                    end
            {kname, args[i * 2 + 1].data_type(schema)}
          end
          Arrow::DataType.struct_type(fields)
        end
      ) do |args, pool|
        unless args.size >= 2 && args.size.even?
          raise ArgumentError.new("named_struct expects an even number of arguments >= 2 (k1, v1, ...)")
        end
        pair_count = args.size // 2
        len = args[1].length
        names = Array(String).new(pair_count)
        children = Array(Arrow::ColumnArray).new(pair_count)
        begin
          pair_count.times do |p|
            key_name = len > 0 ? read_string(args[p * 2], 0) : "c#{p}"
            raise ArgumentError.new("named_struct field name at position #{p * 2} cannot be NULL") if key_name.nil?
            names << key_name
            val_arg = args[p * 2 + 1]
            child = val_arg.is_a?(Arrow::ConstantArray) ? QueryFlow.materialize_if_constant(val_arg, pool) : val_arg.retain
            children << child
          end
          Arrow::StructArray.new(names, children, len)
        rescue ex
          children.each(&.release)
          raise ex
        end
      end)

      # ------------------------------------------------------------------
      # 19. struct_extract(struct, field_name_or_index)
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "struct_extract",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("struct_extract expects 2 arguments (struct, field)") unless arg_types.size == 2
          unless arg_types[0].struct?
            raise TypeError.new("struct_extract expects Struct as first argument, got #{arg_types[0]}")
          end
          fields = arg_types[0].struct_fields
          fields.empty? ? Arrow::DataType.null : fields[0][1]
        end,
        args_return_type_fn: ->(args : Array(LogicalExpr), schema : Arrow::Schema) do
          raise ArgumentError.new("struct_extract expects 2 arguments (struct, field)") unless args.size == 2
          struct_dt = args[0].data_type(schema)
          unless struct_dt.struct?
            raise TypeError.new("struct_extract expects Struct as first argument, got #{struct_dt}")
          end
          fields = struct_dt.struct_fields
          return Arrow::DataType.null if fields.empty?
          field_arg = args[1]
          if field_arg.is_a?(LiteralExpr)
            raw = field_arg.value.value
            case raw
            when String
              if found = fields.find { |(fname, _)| fname == raw }
                return found[1]
              end
              raise SchemaError.new("Struct has no field #{raw.inspect} (available: #{fields.map(&.[0]).join(", ")})")
            when Int64, Int32, Int16, Int8, UInt64, UInt32, UInt16, UInt8
              idx0 = raw.to_i32 - 1
              if idx0 < 0 || idx0 >= fields.size
                raise IndexOutOfBoundsError.new("struct_extract index #{raw} out of bounds for #{fields.size} fields")
              end
              return fields[idx0][1]
            end
          end
          fields[0][1]
        end
      ) do |args, pool|
        raise ArgumentError.new("struct_extract expects 2 arguments (struct, field)") unless args.size == 2
        raw_s = args[0]
        sa_owned = false
        sa : Arrow::StructArray = if raw_s.is_a?(Arrow::ConstantArray)
          sa_owned = true
          QueryFlow.materialize_if_constant(raw_s, pool).as(Arrow::StructArray)
        else
          raw_s.as(Arrow::StructArray)
        end
        begin
          len = sa.length
          if len == 0
            fields = sa.data_type.struct_fields
            dt = fields.empty? ? Arrow::DataType.null : fields[0][1]
            QueryFlow::ScalarValue.null(dt).to_array(0, pool)
          else
            # Determine target child column from field name or 1-based index
            f_arr, f_idx = unwrap_row(args[1], 0)
            target_child : Arrow::ColumnArray = if f_arr.is_a?(Arrow::Utf8ViewArray)
              fname = read_string(args[1], 0)
              raise ArgumentError.new("struct_extract field name cannot be NULL") if fname.nil?
              sa.child(fname)
            else
              fpos = read_int64(args[1], 0)
              raise ArgumentError.new("struct_extract field index cannot be NULL") if fpos.nil?
              idx0 = (fpos - 1).to_i32
              if idx0 < 0 || idx0 >= sa.field_count
                raise IndexOutOfBoundsError.new("struct_extract index #{fpos} out of bounds for #{sa.field_count} fields")
              end
              sa.child(idx0)
            end
            if sa.validity.nil?
              target_child.retain
            else
              refs = Array(ArrayRef?).new(len) { |i| sa.null?(i) ? nil : {target_child, i} }
              build_array_from_refs(refs, target_child.data_type, pool)
            end
          end
        ensure
          sa.release if sa_owned
        end
      end)

      # ------------------------------------------------------------------
      # 20. map(keys_list, vals_list) OR map(k1, v1, k2, v2, ...) -> MapArray
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "map",
        ->(arg_types : Array(Arrow::DataType)) do
          if arg_types.empty?
            Arrow::DataType.map(Arrow::DataType.utf8_view, Arrow::DataType.null)
          elsif arg_types.size == 2 && arg_types[0].list? && arg_types[1].list?
            Arrow::DataType.map(arg_types[0].list_element_type, arg_types[1].list_element_type)
          elsif arg_types.size >= 2 && arg_types.size.even?
            pair_count = arg_types.size // 2
            k_types = Array(Arrow::DataType).new(pair_count) { |p| arg_types[p * 2] }
            v_types = Array(Arrow::DataType).new(pair_count) { |p| arg_types[p * 2 + 1] }
            Arrow::DataType.map(common_element_type(k_types), common_element_type(v_types))
          else
            raise ArgumentError.new("map expects (keys_list, values_list) or an even number of (k, v) arguments")
          end
        end
      ) do |args, pool|
        if args.empty?
          mb = Arrow::MapArrayBuilder.new(1, pool: pool)
          begin
            mb.append_map(0)
            keys = Arrow::Utf8ViewArray.from_values([] of String, pool: pool)
            vals = Arrow::NullColumnArray.new(0)
            begin
              mb.finish(keys, vals, Arrow::DataType.map(Arrow::DataType.utf8_view, Arrow::DataType.null))
            rescue ex
              keys.release
              vals.release
              raise ex
            end
          rescue ex
            mb.release
            raise ex
          end
        elsif args.size == 2 && args[0].data_type.list? && args[1].data_type.list?
          len = args[0].length
          key_dt = args[0].data_type.list_element_type
          val_dt = args[1].data_type.list_element_type
          out_dt = Arrow::DataType.map(key_dt, val_dt)
          mb = Arrow::MapArrayBuilder.new(len, pool: pool)
          k_refs = [] of ArrayRef?
          v_refs = [] of ArrayRef?
          begin
            len.times do |i|
              kla, k_idx = unwrap_list_row(args[0], i)
              vla, v_idx = unwrap_list_row(args[1], i)
              if kla.nil? || vla.nil?
                mb.append_null
                next
              end
              ks, ke = kla.value_range(k_idx)
              vs, ve = vla.value_range(v_idx)
              klen = ke - ks
              vlen = ve - vs
              unless klen == vlen
                raise ArgumentError.new("map keys length (#{klen}) != values length (#{vlen}) at row #{i}")
              end
              klen.times do |j|
                k_refs << {kla.values, ks + j}
                v_refs << {vla.values, vs + j}
              end
              mb.append_map(klen)
            end
            keys_arr = build_array_from_refs(k_refs, key_dt, pool)
            vals_arr = begin
              build_array_from_refs(v_refs, val_dt, pool)
            rescue ex
              keys_arr.release
              raise ex
            end
            begin
              mb.finish(keys_arr, vals_arr, out_dt)
            rescue ex
              keys_arr.release
              vals_arr.release
              raise ex
            end
          rescue ex
            mb.release
            raise ex
          end
        elsif args.size >= 2 && args.size.even?
          pair_count = args.size // 2
          len = args[0].length
          k_types = Array(Arrow::DataType).new(pair_count) { |p| args[p * 2].data_type }
          v_types = Array(Arrow::DataType).new(pair_count) { |p| args[p * 2 + 1].data_type }
          key_dt = common_element_type(k_types)
          val_dt = common_element_type(v_types)
          out_dt = Arrow::DataType.map(key_dt, val_dt)
          mb = Arrow::MapArrayBuilder.new(len, pool: pool)
          k_refs = Array(ArrayRef?).new(len * pair_count)
          v_refs = Array(ArrayRef?).new(len * pair_count)
          begin
            len.times do |i|
              pair_count.times do |p|
                k_refs << {args[p * 2], i}
                v_refs << {args[p * 2 + 1], i}
              end
              mb.append_map(pair_count)
            end
            keys_arr = build_array_from_refs(k_refs, key_dt, pool)
            vals_arr = begin
              build_array_from_refs(v_refs, val_dt, pool)
            rescue ex
              keys_arr.release
              raise ex
            end
            begin
              mb.finish(keys_arr, vals_arr, out_dt)
            rescue ex
              keys_arr.release
              vals_arr.release
              raise ex
            end
          rescue ex
            mb.release
            raise ex
          end
        else
          raise ArgumentError.new("map expects (keys_list, values_list) or an even number of (k, v) arguments")
        end
      end)

      # ------------------------------------------------------------------
      # 21. map_keys(m) -> List<K>, map_values(m) -> List<V>, map_extract(m, k) -> List<V>
      # ------------------------------------------------------------------
      session.register_udf(DynamicScalarUDF.new(
        "map_keys",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("map_keys expects 1 argument") unless arg_types.size == 1
          Arrow::DataType.list(arg_types[0].map_key_type)
        end
      ) do |args, pool|
        raise ArgumentError.new("map_keys expects 1 argument") unless args.size == 1
        raw = args[0]
        owned = false
        ma : Arrow::MapArray = if raw.is_a?(Arrow::ConstantArray)
          owned = true
          QueryFlow.materialize_if_constant(raw, pool).as(Arrow::MapArray)
        else
          raw.as(Arrow::MapArray)
        end
        begin
          Arrow::ListArray.new(
            ma.offsets.retain,
            ma.keys.retain,
            ma.length,
            ma.validity.try(&.retain),
            ma.offset,
            Arrow::DataType.list(ma.data_type.map_key_type)
          )
        ensure
          ma.release if owned
        end
      end)

      session.register_udf(DynamicScalarUDF.new(
        "map_values",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("map_values expects 1 argument") unless arg_types.size == 1
          Arrow::DataType.list(arg_types[0].map_value_type)
        end
      ) do |args, pool|
        raise ArgumentError.new("map_values expects 1 argument") unless args.size == 1
        raw = args[0]
        owned = false
        ma : Arrow::MapArray = if raw.is_a?(Arrow::ConstantArray)
          owned = true
          QueryFlow.materialize_if_constant(raw, pool).as(Arrow::MapArray)
        else
          raw.as(Arrow::MapArray)
        end
        begin
          Arrow::ListArray.new(
            ma.offsets.retain,
            ma.values.retain,
            ma.length,
            ma.validity.try(&.retain),
            ma.offset,
            Arrow::DataType.list(ma.data_type.map_value_type)
          )
        ensure
          ma.release if owned
        end
      end)

      session.register_udf(DynamicScalarUDF.new(
        "map_extract",
        ->(arg_types : Array(Arrow::DataType)) do
          raise ArgumentError.new("map_extract expects 2 arguments (map, key)") unless arg_types.size == 2
          Arrow::DataType.list(arg_types[0].map_value_type)
        end
      ) do |args, pool|
        raise ArgumentError.new("map_extract expects 2 arguments (map, key)") unless args.size == 2
        len = args[0].length
        val_dt = args[0].data_type.map_value_type
        out_dt = Arrow::DataType.list(val_dt)
        lb = Arrow::ListArrayBuilder.new(len, pool: pool)
        refs = [] of ArrayRef?
        begin
          len.times do |i|
            ma, m_idx = unwrap_map_row(args[0], i)
            k_arr, k_idx = unwrap_row(args[1], i)
            if ma.nil? || k_arr.is_a?(Arrow::NullColumnArray) || k_arr.null?(k_idx)
              lb.append_null
              next
            end
            s, e = ma.entry_range(m_idx)
            count = 0
            (s...e).each do |pos|
              if elements_equal?(ma.keys, pos, k_arr, k_idx)
                refs << {ma.values, pos}
                count += 1
              end
            end
            lb.append_list(count)
          end
          values = build_array_from_refs(refs, val_dt, pool)
          begin
            lb.finish(values, out_dt)
          rescue ex
            values.release
            raise ex
          end
        rescue ex
          lb.release
          raise ex
        end
      end)
    end
  end
end
