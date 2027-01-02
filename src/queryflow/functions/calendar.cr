require "arrow"

module QueryFlow
  module Functions
    # Unit of time named by the first argument of `extract` and `date_trunc`.
    #
    # :nodoc:
    enum TimePart
      # Nanosecond component (0–999,999,999).
      Nanosecond
      # Microsecond component (0–999,999).
      Microsecond
      # Millisecond component (0–999).
      Millisecond
      # Second component (0–59).
      Second
      # Minute component (0–59).
      Minute
      # Hour component (0–23).
      Hour
      # Day of month (1–31).
      Day
      # ISO-8601 week of year (1–53).
      Week
      # Calendar month (1–12).
      Month
      # Calendar quarter (1–4).
      Quarter
      # Calendar year.
      Year
      # Decade (`year // 10`).
      Decade
      # Century (`(year - 1) // 100 + 1`).
      Century
      # Millennium (`(year - 1) // 1000 + 1`).
      Millennium
      # ISO-8601 week-numbering year.
      IsoYear
      # Day of week with Sunday = 0 through Saturday = 6.
      DayOfWeek
      # ISO-8601 day of week with Monday = 1 through Sunday = 7.
      IsoDayOfWeek
      # Day of year (1–366).
      DayOfYear
      # Whole seconds since Unix epoch (1970-01-01T00:00:00Z).
      Epoch

      # Parses a case-insensitive SQL date/time field name into a `TimePart`,
      # returning `nil` if unrecognized.
      def self.from_name?(name : String) : TimePart?
        case name.downcase
        when "nanosecond", "nanoseconds"   then Nanosecond
        when "microsecond", "microseconds" then Microsecond
        when "millisecond", "milliseconds" then Millisecond
        when "second", "seconds"           then Second
        when "minute", "minutes"           then Minute
        when "hour", "hours"               then Hour
        when "day", "days"                 then Day
        when "week", "weeks"               then Week
        when "month", "months"             then Month
        when "quarter", "quarters"         then Quarter
        when "year", "years"               then Year
        when "decade", "decades"           then Decade
        when "century", "centuries"        then Century
        when "millennium", "millennia"     then Millennium
        when "isoyear"                     then IsoYear
        when "dow", "dayofweek"            then DayOfWeek
        when "isodow"                      then IsoDayOfWeek
        when "doy", "dayofyear"            then DayOfYear
        when "epoch"                       then Epoch
        end
      end

      # Whether timestamps can be truncated to this unit.
      def truncatable? : Bool
        value <= Millennium.value
      end
    end

    # Calendar arithmetic on timestamps held as integers, counted in ticks since
    # 1970 of which there are `ticks_per_day`. Dates have one tick per day.
    #
    # Unlike `Time`, this only computes what is asked for.
    #
    # :nodoc:
    module Calendar
      extend self

      # Number of nanoseconds in a standard 24-hour day.
      NS_PER_DAY = 86_400_000_000_000_i64

      # Minimum day offset from 1970-01-01 representable by `Time` (`0001-01-01`).
      MIN_DAY = -719_162_i64
      # Maximum day offset from 1970-01-01 representable by `Time` (`9999-12-31`).
      MAX_DAY = 2_932_896_i64

      # Returns the ticks per day of `type`, or `nil` unless it is a date or timestamp.
      def ticks_per_day?(type : Arrow::DataType) : Int64?
        return 1_i64 if type.kind.date32?
        return nil unless type.kind.timestamp?
        case type.time_unit || Arrow::TimeUnit::Nanosecond
        when .second?      then 86_400_i64
        when .millisecond? then 86_400_000_i64
        when .microsecond? then 86_400_000_000_i64
        else                    NS_PER_DAY
        end
      end

      # Whether `Time` could represent the timestamp too.
      def in_range?(ticks : Int64, ticks_per_day : Int64) : Bool
        MIN_DAY <= ticks // ticks_per_day <= MAX_DAY
      end

      # Returns the year, month, and day of `day`, counted from 1970.
      def civil(day : Int64) : {Int64, Int64, Int64}
        # Years start in March here, so that a leap day comes last.
        shifted = day + 719_468
        era = shifted // 146_097
        day_of_era = shifted - era * 146_097
        year_of_era = (day_of_era - day_of_era // 1_460 + day_of_era // 36_524 - day_of_era // 146_096) // 365
        day_of_year = day_of_era - (year_of_era * 365 + year_of_era // 4 - year_of_era // 100)
        month = (day_of_year * 5 + 2) // 153
        date = day_of_year - (month * 153 + 2) // 5 + 1
        month = month < 10 ? month + 3 : month - 9
        year = year_of_era + era * 400
        {month <= 2 ? year + 1 : year, month, date}
      end

      # Returns the number of days from 1970 to the first day of `month`.
      def first_of_month(year : Int64, month : Int64) : Int64
        year -= 1 if month <= 2
        era = year // 400
        year_of_era = year - era * 400
        day_of_year = ((month > 2 ? month - 3 : month + 9) * 153 + 2) // 5
        day_of_era = year_of_era * 365 + year_of_era // 4 - year_of_era // 100 + day_of_year
        era * 146_097 + day_of_era - 719_468
      end

      # Returns the day of the week, from 0 for Monday.
      def weekday(day : Int64) : Int64
        (day + 3) % 7
      end

      # Returns `part` of the time `ns` nanoseconds into `day`.
      def extract(part : TimePart, day : Int64, ns : Int64) : Int64
        case part
        in .year?            then civil(day)[0]
        in .month?           then civil(day)[1]
        in .day?             then civil(day)[2]
        in .quarter?         then (civil(day)[1] - 1) // 3 + 1
        in .decade?          then civil(day)[0] // 10
        in .century?         then (civil(day)[0] - 1) // 100 + 1
        in .millennium?      then (civil(day)[0] - 1) // 1000 + 1
        in .day_of_week?     then (weekday(day) + 1) % 7
        in .iso_day_of_week? then weekday(day) + 1
        in .day_of_year?     then day - first_of_month(civil(day)[0], 1_i64) + 1
        in .iso_year?        then civil(thursday(day))[0]
        in .week?            then (extract(:day_of_year, thursday(day), 0_i64) - 1) // 7 + 1
        in .epoch?           then day * 86_400 + ns // 1_000_000_000
        in .hour?            then ns // 3_600_000_000_000
        in .minute?          then ns // 60_000_000_000 % 60
        in .second?          then ns // 1_000_000_000 % 60
        in .millisecond?     then ns // 1_000_000 % 1_000
        in .microsecond?     then ns // 1_000 % 1_000_000
        in .nanosecond?      then ns % 1_000_000_000
        end
      end

      # Returns the start of the `part` that contains `ticks`.
      def truncate(part : TimePart, ticks : Int64, ticks_per_day : Int64) : Int64
        case part
        when .nanosecond?  then return ticks
        when .microsecond? then return floor(ticks, 1_000_i64, ticks_per_day)
        when .millisecond? then return floor(ticks, 1_000_000_i64, ticks_per_day)
        when .second?      then return floor(ticks, 1_000_000_000_i64, ticks_per_day)
        when .minute?      then return floor(ticks, 60_000_000_000_i64, ticks_per_day)
        when .hour?        then return floor(ticks, 3_600_000_000_000_i64, ticks_per_day)
        end

        day = ticks // ticks_per_day
        start = case part
                when .day?  then day
                when .week? then day - weekday(day)
                else
                  year, month, _ = civil(day)
                  case part
                  when .month?      then first_of_month(year, month)
                  when .quarter?    then first_of_month(year, (month - 1) // 3 * 3 + 1)
                  when .year?       then first_of_month(year, 1_i64)
                  when .decade?     then first_of_month(Math.max(year // 10 * 10, 1_i64), 1_i64)
                  when .century?    then first_of_month((year - 1) // 100 * 100 + 1, 1_i64)
                  when .millennium? then first_of_month((year - 1) // 1000 * 1000 + 1, 1_i64)
                  else                   raise ArgumentError.new("Cannot truncate a timestamp to #{part}")
                  end
                end
        result = start.to_i128 * ticks_per_day
        raise ArithmeticError.new("Start of #{part.to_s.downcase} out of Int64 nanosecond range") if result < Int64::MIN
        result.to_i64
      end

      # Returns the Thursday of the same week, whose year the week belongs to.
      private def thursday(day : Int64) : Int64
        day - weekday(day) + 3
      end

      # Returns the day of a timestamp and the nanoseconds into it.
      def split(ticks : Int64, ticks_per_day : Int64) : {Int64, Int64}
        day, rest = ticks.divmod(ticks_per_day)
        {day, rest * (NS_PER_DAY // ticks_per_day)}
      end

      # Floors `ticks` down to the nearest multiple of `step_ns` expressed in `ticks_per_day` units.
      private def floor(ticks : Int64, step_ns : Int64, ticks_per_day : Int64) : Int64
        step = step_ns // (NS_PER_DAY // ticks_per_day)
        step <= 1 ? ticks : ticks &- ticks % step
      end
    end

    # Parses the strings of an argument column, reusing the result while they
    # stay the same, as they do for literals.
    #
    # :nodoc:
    class ParsedArgument(T)
      @text : Bytes?
      @value : T?

      # Wraps `@column` with a parser callback `@parse` that caches the last
      # parsed string value across consecutive identical rows.
      def initialize(@column : Arrow::ColumnArray, &@parse : String -> T)
      end

      # Returns the parsed string of `row`, or `nil` if it is NULL.
      def [](row : Int32) : T?
        column = @column
        while column.is_a?(Arrow::ConstantArray)
          column = column.value
          row = 0
        end
        return nil if column.is_a?(Arrow::NullColumnArray) || column.null?(row)
        text = case column
               when Arrow::Utf8ViewArray   then column.raw_bytes(row)
               when Arrow::DictionaryArray then column.value_string_at?(row).try(&.to_slice)
               else                             raise TypeError.new("Expected Utf8ViewArray, got #{column.data_type}")
               end
        return nil unless text
        return @value if text == @text
        name = String.new(text)
        value = @parse.call(name)
        @text = name.to_slice
        @value = value
      end
    end
  end
end
