require "arrow-variant"
require "queryflow-engine"

module QueryFlow
  module Functions
    # Registers the 9 vectorized binary Variant SQL UDFs (backed by `arrow-variant`)
    # on `session`:
    # - `to_variant(json_str)` -> `BinaryView`
    # - `variant_get(v, path)` -> `BinaryView`
    # - `variant_get_str(v, path)` -> `Utf8View`
    # - `variant_get_int(v, path)` -> `Int64`
    # - `variant_get_float(v, path)` -> `Float64`
    # - `variant_get_bool(v, path)` -> `Boolean`
    # - `variant_type(v [, path])` -> `Utf8View`
    # - `variant_to_json(v)` -> `Utf8View`
    # - `is_variant_null(v [, path])` -> `Boolean`
    #
    # ```
    # session = QueryFlow::Session.new
    # QueryFlow::Functions.register_variant_functions(session)
    # sql = "SELECT variant_get_str(to_variant('{\"env\":\"prod\"}'), '$.env') AS env"
    # batches = session.collect(session.sql(sql))
    # batches.each(&.release)
    # ```
    def self.register_variant_functions(session : Session) : Nil
      VariantFunctions.register_all(session)
    end

    # Vectorized SQL UDF registrations for binary semi-structured `Arrow::Variant` values.
    module VariantFunctions
      extend self

      # Registers all 9 Variant SQL UDFs on `session`.
      def register_all(session : ::QueryFlow::Session) : Nil
        register_to_variant(session)
        register_variant_get(session)
        register_variant_get_str(session)
        register_variant_get_int(session)
        register_variant_get_float(session)
        register_variant_get_bool(session)
        register_variant_type(session)
        register_variant_to_json(session)
        register_is_variant_null(session)
      end

      # Registers `to_variant(json_str)` encoding JSON text into binary Variant blobs.
      private def register_to_variant(session : ::QueryFlow::Session) : Nil
        session.register_udf("to_variant", Arrow::DataType.binary_view) do |args, pool|
          unless args.size == 1
            raise ArgumentError.new("to_variant expects 1 argument (json_str), got #{args.size}")
          end
          arr = args[0]
          n = arr.length
          builder = Arrow::BinaryViewArrayBuilder.new(n, pool: pool)
          begin
            if arr.is_a?(Arrow::Utf8ViewArray)
              n.times do |i|
                if arr.null?(i)
                  builder.append_null
                else
                  builder.append(Arrow::Variant::VariantEncoder.encode_json_blob(arr.raw_bytes(i)))
                end
              end
            else
              n.times do |i|
                s = read_string_arg(arr, i)
                if s.nil?
                  builder.append_null
                else
                  builder.append(Arrow::Variant::VariantEncoder.encode_json_blob(s))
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

      # Registers `variant_get(variant, path)` extracting a nested Variant sub-value as a binary blob.
      private def register_variant_get(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_get", Arrow::DataType.binary_view) do |args, pool|
          unless args.size == 2
            raise ArgumentError.new("variant_get expects 2 arguments (variant, path), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args[1]
          n = v_arr.length
          builder = Arrow::BinaryViewArrayBuilder.new(n, pool: pool)
          begin
            n.times do |i|
              ref = resolve_variant_path(v_arr, p_arr, i)
              if ref.nil?
                builder.append_null
              else
                builder.append(ref.to_blob)
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      end

      # Registers `variant_get_str(variant, path)` extracting a string, date, or timestamp as `Utf8View`.
      private def register_variant_get_str(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_get_str", Arrow::DataType.utf8_view) do |args, pool|
          unless args.size == 2
            raise ArgumentError.new("variant_get_str expects 2 arguments (variant, path), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args[1]
          n = v_arr.length
          builder = Arrow::Utf8ViewArrayBuilder.new(n, pool: pool)
          begin
            n.times do |i|
              ref = resolve_variant_path(v_arr, p_arr, i)
              if ref.nil?
                builder.append_null
              elsif b = ref.as_str_bytes
                builder.append_bytes(b)
              elsif d = ref.as_date
                builder.append(d.to_s)
              elsif us = ref.as_timestamp_us
                builder.append(Arrow::Variant::VariantTimestamp.new(us).to_s)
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

      # Registers `variant_get_int(variant, path)` extracting an integer field as `Int64`.
      private def register_variant_get_int(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_get_int", Arrow::DataType.int64) do |args, pool|
          unless args.size == 2
            raise ArgumentError.new("variant_get_int expects 2 arguments (variant, path), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args[1]
          n = v_arr.length
          builder = Arrow::PrimitiveArrayBuilder(Int64).new(n, pool: pool)
          begin
            n.times do |i|
              ref = resolve_variant_path(v_arr, p_arr, i)
              if val = ref.try(&.as_i64)
                builder.append(val)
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

      # Registers `variant_get_float(variant, path)` extracting a numeric field as `Float64`.
      private def register_variant_get_float(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_get_float", Arrow::DataType.float64) do |args, pool|
          unless args.size == 2
            raise ArgumentError.new("variant_get_float expects 2 arguments (variant, path), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args[1]
          n = v_arr.length
          builder = Arrow::PrimitiveArrayBuilder(Float64).new(n, pool: pool)
          begin
            n.times do |i|
              ref = resolve_variant_path(v_arr, p_arr, i)
              if val = ref.try(&.as_f64)
                builder.append(val)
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

      # Registers `variant_get_bool(variant, path)` extracting a boolean field as `Boolean`.
      private def register_variant_get_bool(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_get_bool", Arrow::DataType.boolean) do |args, pool|
          unless args.size == 2
            raise ArgumentError.new("variant_get_bool expects 2 arguments (variant, path), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args[1]
          n = v_arr.length
          builder = Arrow::BooleanArrayBuilder.new(n, pool: pool)
          begin
            n.times do |i|
              ref = resolve_variant_path(v_arr, p_arr, i)
              b = ref.try(&.as_bool)
              if b.nil?
                builder.append_null
              else
                builder.append(b)
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      end

      # Registers `variant_type(variant [, path])` returning the Variant type name as `Utf8View`.
      private def register_variant_type(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_type", Arrow::DataType.utf8_view) do |args, pool|
          unless args.size == 1 || args.size == 2
            raise ArgumentError.new("variant_type expects 1 or 2 arguments (variant[, path]), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args.size == 2 ? args[1] : nil
          n = v_arr.length
          builder = Arrow::Utf8ViewArrayBuilder.new(n, pool: pool)
          begin
            n.times do |i|
              ref = p_arr ? resolve_variant_path(v_arr, p_arr, i) : read_variant_ref(v_arr, i)
              if ref.nil?
                builder.append_null
              else
                builder.append(ref.type_name)
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      end

      # Registers `variant_to_json(variant)` serializing a binary Variant blob back to JSON text.
      private def register_variant_to_json(session : ::QueryFlow::Session) : Nil
        session.register_udf("variant_to_json", Arrow::DataType.utf8_view) do |args, pool|
          unless args.size == 1
            raise ArgumentError.new("variant_to_json expects 1 argument (variant), got #{args.size}")
          end
          v_arr = args[0]
          n = v_arr.length
          builder = Arrow::Utf8ViewArrayBuilder.new(n, pool: pool)
          begin
            n.times do |i|
              ref = read_variant_ref(v_arr, i)
              if ref.nil?
                builder.append_null
              else
                builder.append(ref.to_json)
              end
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      end

      # Registers `is_variant_null(variant [, path])` returning `true` for SQL NULL, missing paths, or Variant null.
      private def register_is_variant_null(session : ::QueryFlow::Session) : Nil
        session.register_udf("is_variant_null", Arrow::DataType.boolean, nullable: false) do |args, pool|
          unless args.size == 1 || args.size == 2
            raise ArgumentError.new("is_variant_null expects 1 or 2 arguments (variant[, path]), got #{args.size}")
          end
          v_arr = args[0]
          p_arr = args.size == 2 ? args[1] : nil
          n = v_arr.length
          builder = Arrow::BooleanArrayBuilder.new(n, pool: pool)
          begin
            n.times do |i|
              ref = p_arr ? resolve_variant_path(v_arr, p_arr, i) : read_variant_ref(v_arr, i)
              builder.append(ref.nil? || ref.null?)
            end
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      end

      # Unwraps nested `Arrow::ConstantArray` wrappers and returns `{underlying_array, effective_row}`.
      private def unwrap_row(arr : Arrow::ColumnArray, row : Int32) : {Arrow::ColumnArray, Int32}
        while arr.is_a?(Arrow::ConstantArray)
          arr = arr.value
          row = 0
        end
        {arr, row}
      end

      # Reads a nullable UTF-8 string argument at `row` from a `Utf8ViewArray` or `DictionaryArray`.
      private def read_string_arg(arr : Arrow::ColumnArray, row : Int32) : String?
        arr, row = unwrap_row(arr, row)
        return nil if arr.is_a?(Arrow::NullColumnArray) || arr.null?(row)
        case arr
        when Arrow::Utf8ViewArray
          String.new(arr.raw_bytes(row))
        when Arrow::DictionaryArray
          arr.value_string_at?(row)
        else
          raise TypeError.new("Expected Utf8View string argument, got #{arr.data_type}")
        end
      end

      # Reads a nullable `Arrow::Variant::VariantRef` at `row` from a `BinaryViewArray`.
      private def read_variant_ref(arr : Arrow::ColumnArray, row : Int32) : Arrow::Variant::VariantRef?
        arr, row = unwrap_row(arr, row)
        return nil if arr.is_a?(Arrow::NullColumnArray) || arr.null?(row)
        case arr
        when Arrow::BinaryViewArray
          Arrow::Variant::VariantRef.from_blob(arr.raw_bytes(row))
        else
          raise TypeError.new("Expected BinaryView Variant argument, got #{arr.data_type}")
        end
      end

      # Resolves JSON-style `path` at `row` against the Variant blob in `v_arr`,
      # returning `nil` if either input is NULL or the path does not match.
      private def resolve_variant_path(
        v_arr : Arrow::ColumnArray,
        p_arr : Arrow::ColumnArray,
        row : Int32,
      ) : Arrow::Variant::VariantRef?
        ref = read_variant_ref(v_arr, row)
        return nil unless ref
        path = read_string_arg(p_arr, row)
        return nil unless path
        ref.get_path(path)
      end
    end
  end

  # Compatibility namespace re-exporting semi-structured `Variant` SQL helpers.
  module Variant
    # Alias for `QueryFlow::Functions::VariantFunctions`.
    alias VariantFunctions = Functions::VariantFunctions
  end
end
