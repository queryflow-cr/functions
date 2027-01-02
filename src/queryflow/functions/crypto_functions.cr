require "digest/md5"
require "digest/sha1"
require "digest/sha256"
require "digest/sha512"
require "openssl/digest"
require "uuid"
require "./helpers"

module QueryFlow
  module Functions
    # ------------------------------------------------------------------
    # Pure-Crystal XXHash64 (canonical specification, zero dependencies)
    # ------------------------------------------------------------------
    # XXHash64 canonical mixing prime 1.
    private XXH_PRIME64_1 = 0x9E3779B185EBCA87_u64
    # XXHash64 canonical mixing prime 2.
    private XXH_PRIME64_2 = 0xC2B2AE3D27D4EB4F_u64
    # XXHash64 canonical mixing prime 3.
    private XXH_PRIME64_3 = 0x165667B19E3779F9_u64
    # XXHash64 canonical mixing prime 4.
    private XXH_PRIME64_4 = 0x85EBCA77C2B2AE63_u64
    # XXHash64 canonical mixing prime 5.
    private XXH_PRIME64_5 = 0x27D4EB2F165667C5_u64

    # Rotates 64-bit unsigned integer `x` left by `r` bits.
    @[AlwaysInline]
    private def self.rotl64(x : UInt64, r : Int32) : UInt64
      (x << r) | (x >> (64 - r))
    end

    # Performs a single XXHash64 stripe accumulation round on `acc` with lane `input`.
    @[AlwaysInline]
    private def self.xxh64_round(acc : UInt64, input : UInt64) : UInt64
      acc = acc &+ (input &* XXH_PRIME64_2)
      acc = rotl64(acc, 31)
      acc &* XXH_PRIME64_1
    end

    # Merges an individual XXHash64 lane accumulator `val` into the combined state `acc`.
    @[AlwaysInline]
    private def self.xxh64_merge_round(acc : UInt64, val : UInt64) : UInt64
      v = xxh64_round(0_u64, val)
      acc ^= v
      (acc &* XXH_PRIME64_1) &+ XXH_PRIME64_4
    end

    # Reads a little-endian `UInt64` from `ptr` at byte offset `off`.
    @[AlwaysInline]
    private def self.read_u64_le(ptr : Pointer(UInt8), off : Int32) : UInt64
      ptr[off].to_u64 |
        (ptr[off + 1].to_u64 << 8) |
        (ptr[off + 2].to_u64 << 16) |
        (ptr[off + 3].to_u64 << 24) |
        (ptr[off + 4].to_u64 << 32) |
        (ptr[off + 5].to_u64 << 40) |
        (ptr[off + 6].to_u64 << 48) |
        (ptr[off + 7].to_u64 << 56)
    end

    # Reads a little-endian `UInt32` from `ptr` at byte offset `off`.
    @[AlwaysInline]
    private def self.read_u32_le(ptr : Pointer(UInt8), off : Int32) : UInt32
      ptr[off].to_u32 |
        (ptr[off + 1].to_u32 << 8) |
        (ptr[off + 2].to_u32 << 16) |
        (ptr[off + 3].to_u32 << 24)
    end

    # Computes the canonical 64-bit XXH64 hash of `bytes` with optional `seed`.
    def self.xxhash64(bytes : Bytes, seed : UInt64 = 0_u64) : UInt64
      ptr = bytes.to_unsafe
      len = bytes.size
      p = 0

      if len >= 32
        v1 = seed &+ XXH_PRIME64_1 &+ XXH_PRIME64_2
        v2 = seed &+ XXH_PRIME64_2
        v3 = seed
        v4 = seed &- XXH_PRIME64_1
        limit = len - 32

        while p <= limit
          v1 = xxh64_round(v1, read_u64_le(ptr, p))
          p += 8
          v2 = xxh64_round(v2, read_u64_le(ptr, p))
          p += 8
          v3 = xxh64_round(v3, read_u64_le(ptr, p))
          p += 8
          v4 = xxh64_round(v4, read_u64_le(ptr, p))
          p += 8
        end

        h64 = rotl64(v1, 1) &+ rotl64(v2, 7) &+ rotl64(v3, 12) &+ rotl64(v4, 18)
        h64 = xxh64_merge_round(h64, v1)
        h64 = xxh64_merge_round(h64, v2)
        h64 = xxh64_merge_round(h64, v3)
        h64 = xxh64_merge_round(h64, v4)
      else
        h64 = seed &+ XXH_PRIME64_5
      end

      h64 = h64 &+ len.to_u64

      while p + 8 <= len
        k1 = xxh64_round(0_u64, read_u64_le(ptr, p))
        h64 ^= k1
        h64 = (rotl64(h64, 27) &* XXH_PRIME64_1) &+ XXH_PRIME64_4
        p += 8
      end

      if p + 4 <= len
        h64 ^= read_u32_le(ptr, p).to_u64 &* XXH_PRIME64_1
        h64 = (rotl64(h64, 23) &* XXH_PRIME64_2) &+ XXH_PRIME64_3
        p += 4
      end

      while p < len
        h64 ^= ptr[p].to_u64 &* XXH_PRIME64_5
        h64 = rotl64(h64, 11) &* XXH_PRIME64_1
        p += 1
      end

      h64 ^= h64 >> 33
      h64 = h64 &* XXH_PRIME64_2
      h64 ^= h64 >> 29
      h64 = h64 &* XXH_PRIME64_3
      h64 ^= h64 >> 32
      h64
    end

    # Computes a 64-bit XXHash64 digest over the UTF-8 bytes of `str` with optional `seed`.
    #
    # ```
    # hash = QueryFlow::Functions.xxhash64("queryflow", seed: 42_u64)
    # ```
    def self.xxhash64(str : String, seed : UInt64 = 0_u64) : UInt64
      xxhash64(str.to_slice, seed)
    end

    # ------------------------------------------------------------------
    # Cryptographic Digest & Misc Helpers
    # ------------------------------------------------------------------
    # Computes the raw digest bytes of `data` using the named cryptographic hash
    # algorithm (`md5`, `sha1`, `sha224`, `sha256`, `sha384`, `sha512`, `blake2s`, `blake2b`).
    private def self.compute_digest_bytes(data : Bytes, algo : String) : Bytes
      case algo.downcase
      when "md5"
        Digest::MD5.digest(data)
      when "sha1"
        Digest::SHA1.digest(data)
      when "sha224"
        OpenSSL::Digest.new("SHA224").update(data).final
      when "sha256"
        Digest::SHA256.digest(data)
      when "sha384"
        OpenSSL::Digest.new("SHA384").update(data).final
      when "sha512"
        Digest::SHA512.digest(data)
      when "blake2s", "blake2s256"
        OpenSSL::Digest.new("BLAKE2s256").update(data).final
      when "blake2b", "blake2b512"
        OpenSSL::Digest.new("BLAKE2b512").update(data).final
      else
        raise ArgumentError.new(
          "Unsupported digest algorithm: #{algo.inspect} " \
          "(expected md5, sha1, sha224, sha256, sha384, sha512, blake2s, or blake2b)"
        )
      end
    end

    # Registers a 1-argument hex-encoded cryptographic digest UDF named `name`
    # backed by `algo` on `session`.
    private def self.register_hex_digest_udf(
      session : Session,
      name : String,
      algo : String,
    ) : Nil
      session.register_udf(name, Arrow::DataType.utf8_view) do |args, pool|
        raise ArgumentError.new("#{name} expects 1 argument") unless args.size == 1
        len = args[0].length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if b = read_bytes(args[0], i)
              builder.append(compute_digest_bytes(b, algo).hexstring)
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

    # Registers all cryptographic digest, `xxhash64`, and `uuid` SQL UDFs on `session`.
    private def self.register_crypto_functions(session : Session) : Nil
      register_hex_digest_udf(session, "md5", "md5")
      register_hex_digest_udf(session, "sha224", "sha224")
      register_hex_digest_udf(session, "sha256", "sha256")
      register_hex_digest_udf(session, "sha384", "sha384")
      register_hex_digest_udf(session, "sha512", "sha512")

      # digest(data, algo) -> BinaryView (raw digest bytes)
      session.register_udf("digest", Arrow::DataType.binary_view) do |args, pool|
        raise ArgumentError.new("digest expects 2 arguments (data, algo)") unless args.size == 2
        len = args[0].length
        builder = Arrow::BinaryViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            data = read_bytes(args[0], i)
            algo = read_string(args[1], i)
            if data.nil? || algo.nil?
              builder.append_null
            else
              builder.append(compute_digest_bytes(data, algo))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # xxhash64(value [, seed]) -> Int64
      session.register_udf("xxhash64", Arrow::DataType.int64) do |args, pool|
        raise ArgumentError.new("xxhash64 expects 1 or 2 arguments (value, seed?)") unless args.size == 1 || args.size == 2
        len = args[0].length
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            seed = if args.size == 2
                     sv = read_int64(args[1], i)
                     if sv.nil?
                       builder.append_null
                       next
                     end
                     sv.to_u64!
                   else
                     0_u64
                   end

            u_arr, u_idx = unwrap_row(args[0], i)
            if u_arr.is_a?(Arrow::NullColumnArray) || u_arr.null?(u_idx)
              builder.append_null
              next
            end

            h = case u_arr
                when Arrow::Utf8ViewArray
                  Functions.xxhash64(u_arr.raw_bytes(u_idx), seed)
                when Arrow::BinaryViewArray
                  Functions.xxhash64(u_arr.raw_bytes(u_idx), seed)
                when Arrow::Int64Array
                  v = u_arr.raw_value(u_idx)
                  Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int64)), seed)
                when Arrow::Int32Array
                  v = u_arr.raw_value(u_idx)
                  Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int32)), seed)
                when Arrow::Float64Array
                  v = u_arr.raw_value(u_idx)
                  Functions.xxhash64(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Float64)), seed)
                else
                  if s = read_as_string(u_arr, u_idx)
                    Functions.xxhash64(s.to_slice, seed)
                  else
                    builder.append_null
                    next
                  end
                end
            builder.append(h.to_i64!)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # uuid() -> Utf8View (UUIDv4, 1 element with 0 args or args[0].length unique UUIDs)
      session.register_udf("uuid", Arrow::DataType.utf8_view, nullable: false) do |args, pool|
        raise ArgumentError.new("uuid expects 0 or 1 arguments") if args.size > 1
        len = zero_arg_length(args)
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times { builder.append(UUID.random.to_s) }
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end
    end
  end
end
