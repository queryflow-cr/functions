require "queryflow-engine"
require "arrow-variant"
require "./queryflow/functions/variant"
require "./queryflow/functions/builtin_functions"

module QueryFlow
  # Extends `QueryFlow::Session` with the built-in vectorized SQL scalar function pack.
  class Session
    # Registers the full built-in vectorized SQL scalar function pack
    # (JSON, Variant, strings, date/time, math, nested, crypto/hashing, and
    # observability time-series UDFs) on this session.
    #
    # ```
    # require "queryflow-functions"
    #
    # session = QueryFlow::Session.new
    # session.register_builtin_functions
    # batches = session.collect(session.sql("SELECT UPPER('queryflow') AS name, SHA256('hello') AS digest"))
    # batches.each(&.release)
    # ```
    def register_builtin_functions : Nil
      Functions.register_all(self)
    end
  end
end
