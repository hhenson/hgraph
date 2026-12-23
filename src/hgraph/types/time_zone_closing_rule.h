#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <istream>
#include <limits>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

namespace hgraph::detail
{
    /** One stretch of constant offset, in UTC seconds: ``[begin, end)``. */
    struct ZoneOffsetPeriod
    {
        static constexpr std::int64_t unbounded_begin = std::numeric_limits<std::int64_t>::min();
        static constexpr std::int64_t unbounded_end   = std::numeric_limits<std::int64_t>::max();

        std::int32_t offset_seconds{0};
        std::int64_t begin{unbounded_begin};
        std::int64_t end{unbounded_end};

        friend bool operator==(const ZoneOffsetPeriod &, const ZoneOffsetPeriod &) noexcept = default;
    };

    /**
     * The rule a compiled zone file (TZif, RFC 9636) ends with. It governs
     * every instant from the last change the file lists. The text is a POSIX TZ
     * string with the TZif extension that a change may be up to 167 hours
     * either side of its day, for example ``EET-2EEST,M3.4.4/50,M10.4.4/50``.
     */
    class ZoneClosingRule
    {
      public:
        [[nodiscard]] static ZoneClosingRule parse(std::string_view text) { return Parser{text}.rule(); }

        /** The stretch containing ``utc_seconds``. Allocates nothing. */
        [[nodiscard]] ZoneOffsetPeriod at(std::int64_t utc_seconds) const noexcept
        {
            if (!daylight_) { return {standard_offset_}; }

            // The calendar repeats every 400 years, a whole number of weeks.
            // Work in the cycle from 1970 so any instant has an ordinary year.
            constexpr std::int64_t cycle = std::int64_t{146'097} * seconds_per_day;
            std::int64_t           base  = utc_seconds / cycle;
            if (utc_seconds % cycle < 0) { --base; }
            base *= cycle;
            const std::int64_t local = utc_seconds - base;

            using namespace std::chrono;
            const int year = static_cast<int>(
                year_month_day{sys_days{days{local / seconds_per_day}}}.year());

            struct Change
            {
                std::int64_t when;
                std::int32_t offset;
            };
            // A change can fall in the year next to its own, so start a year
            // early; the last year only completes the pairs before it.
            constexpr int                 years = 4;
            std::array<Change, 2 * years> changes{};
            for (int index = 0; index < years; ++index)
            {
                const auto slot   = static_cast<std::size_t>(index) * 2;
                changes[slot]     = {daylight_->begin.local_seconds(year - 1 + index) - standard_offset_,
                                     daylight_->offset};
                changes[slot + 1] = {daylight_->end.local_seconds(year - 1 + index) - daylight_->offset,
                                     standard_offset_};
            }
            // Insertion sort keeps equal instants in rule order: where summer
            // time ends as the next one begins, it never lapses.
            for (std::size_t index = 1; index < changes.size(); ++index)
            {
                for (std::size_t slot = index; slot > 0 && changes[slot].when < changes[slot - 1].when; --slot)
                {
                    std::swap(changes[slot], changes[slot - 1]);
                }
            }

            std::size_t current = 0;
            while (current + 1 < changes.size() && changes[current + 1].when <= local) { ++current; }
            ZoneOffsetPeriod result{changes[current].offset};
            for (std::size_t index = current; index > 0; --index)
            {
                if (changes[index - 1].offset != result.offset_seconds &&
                    changes[index - 1].when != changes[index].when)
                {
                    result.begin = base + changes[index].when;
                    break;
                }
            }
            for (std::size_t index = current + 1; index + 1 < changes.size(); ++index)
            {
                if (changes[index + 1].when != changes[index].when &&
                    changes[index].offset != result.offset_seconds)
                {
                    result.end = base + changes[index].when;
                    break;
                }
            }
            return result;
        }

      private:
        static constexpr std::int64_t seconds_per_day = 86'400;

        struct YearlyChange
        {
            enum class Form : std::uint8_t
            {
                MonthWeekDay,     // Mm.w.d
                DayWithoutLeap,   // Jn, 1..365, 29 February never counted
                DayWithLeap,      // n, 0..365
            };

            Form         form{Form::MonthWeekDay};
            int          month{1};
            int          week{1};
            int          day{0};
            std::int32_t time{7200};

            [[nodiscard]] std::int64_t local_seconds(int year_number) const noexcept
            {
                using namespace std::chrono;
                const year y{year_number};
                sys_days   date{y / January / 1};
                switch (form)
                {
                case Form::MonthWeekDay: {
                    const std::chrono::month m{static_cast<unsigned>(month)};
                    const std::chrono::weekday w{static_cast<unsigned>(day)};
                    date = week == 5 ? sys_days{y / m / w[last]}
                                     : sys_days{y / m / w[static_cast<unsigned>(week)]};
                    break;
                }
                case Form::DayWithoutLeap:
                    date += days{day - 1 + (y.is_leap() && day >= 60 ? 1 : 0)};
                    break;
                case Form::DayWithLeap:
                    date += days{day};
                    break;
                }
                return static_cast<std::int64_t>(date.time_since_epoch().count()) * seconds_per_day + time;
            }
        };

        struct Daylight
        {
            std::int32_t offset{0};
            YearlyChange begin{};
            YearlyChange end{};
        };

        class Parser
        {
          public:
            explicit Parser(std::string_view text) noexcept : text_(text), rest_(text) {}

            [[nodiscard]] ZoneClosingRule rule()
            {
                ZoneClosingRule result;
                name();
                // POSIX writes offsets west of Greenwich as positive.
                result.standard_offset_ = -time(24);
                if (rest_.empty()) { return result; }

                Daylight daylight;
                name();
                daylight.offset = result.standard_offset_ + 3600;
                if (!rest_.empty() && rest_.front() != ',') { daylight.offset = -time(24); }
                expect(',');
                daylight.begin = change();
                expect(',');
                daylight.end = change();
                if (!rest_.empty()) { fail(); }
                result.daylight_ = daylight;
                return result;
            }

          private:
            [[noreturn]] void fail() const
            {
                throw std::runtime_error("invalid closing rule in time-zone file: '" + std::string{text_} + "'");
            }

            [[nodiscard]] bool accept(char expected) noexcept
            {
                if (rest_.empty() || rest_.front() != expected) { return false; }
                rest_.remove_prefix(1);
                return true;
            }

            void expect(char expected)
            {
                if (!accept(expected)) { fail(); }
            }

            void name()
            {
                std::size_t length = 0;
                if (accept('<'))
                {
                    length = rest_.find('>');
                    if (length == std::string_view::npos || length < 3) { fail(); }
                    rest_.remove_prefix(length + 1);
                    return;
                }
                const auto letter = [](char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z'); };
                while (length < rest_.size() && letter(rest_[length])) { ++length; }
                if (length < 3) { fail(); }
                rest_.remove_prefix(length);
            }

            [[nodiscard]] int number(int minimum, int maximum)
            {
                std::size_t length = 0;
                int         value  = 0;
                while (length < rest_.size() && rest_[length] >= '0' && rest_[length] <= '9')
                {
                    value = value * 10 + (rest_[length++] - '0');
                    if (value > maximum) { fail(); }
                }
                if (length == 0 || value < minimum) { fail(); }
                rest_.remove_prefix(length);
                return value;
            }

            [[nodiscard]] std::int32_t time(int maximum_hours)
            {
                const bool negative = accept('-');
                if (!negative) { static_cast<void>(accept('+')); }
                std::int32_t value = number(0, maximum_hours) * 3600;
                if (accept(':'))
                {
                    value += number(0, 59) * 60;
                    if (accept(':')) { value += number(0, 59); }
                }
                return negative ? -value : value;
            }

            [[nodiscard]] YearlyChange change()
            {
                YearlyChange result;
                if (accept('M'))
                {
                    result.month = number(1, 12);
                    expect('.');
                    result.week = number(1, 5);
                    expect('.');
                    result.day = number(0, 6);
                }
                else if (accept('J'))
                {
                    result.form = YearlyChange::Form::DayWithoutLeap;
                    result.day  = number(1, 365);
                }
                else
                {
                    result.form = YearlyChange::Form::DayWithLeap;
                    result.day  = number(0, 365);
                }
                if (accept('/')) { result.time = time(167); }
                return result;
            }

            std::string_view text_;
            std::string_view rest_;
        };

        std::int32_t            standard_offset_{0};
        std::optional<Daylight> daylight_{};
    };

    /** What a compiled zone file says about the time after its listed changes. */
    struct ZoneFileClosing
    {
        ZoneClosingRule rule{};
        /** The last listed change, from which ``rule`` applies. */
        std::int64_t    from{ZoneOffsetPeriod::unbounded_begin};
    };

    /**
     * Read the closing rule of a TZif stream. Empty when the file has none: a
     * version-1 file, or a zone whose future the data leaves unstated.
     */
    [[nodiscard]] inline std::optional<ZoneFileClosing> read_zone_file_closing(std::istream &input)
    {
        const auto fail = [] { throw std::runtime_error("malformed compiled time-zone file"); };
        const auto big_endian = [&]<std::size_t Size>(std::array<char, Size> bytes) {
            input.read(bytes.data(), static_cast<std::streamsize>(Size));
            std::uint64_t value = 0;
            for (const char byte : bytes) { value = value << 8U | static_cast<unsigned char>(byte); }
            return value;
        };

        struct Header
        {
            char          version{};
            std::uint64_t utc_flags{}, standard_flags{}, leaps{}, changes{}, types{}, characters{};

            [[nodiscard]] std::uint64_t after_changes(std::uint64_t time_size) const noexcept
            {
                return changes + types * 6 + characters + leaps * (time_size + 4) + standard_flags + utc_flags;
            }
        };
        const auto header = [&] {
            std::array<char, 20> start{};
            input.read(start.data(), static_cast<std::streamsize>(start.size()));
            if (!input || std::string_view{start.data(), 4} != "TZif") { fail(); }
            Header result{.version = start[4]};
            for (auto *count : {&result.utc_flags, &result.standard_flags, &result.leaps, &result.changes,
                                &result.types, &result.characters})
            {
                *count = big_endian(std::array<char, 4>{});
            }
            if (!input) { fail(); }
            return result;
        };
        const auto skip = [&](std::uint64_t count) { input.ignore(static_cast<std::streamsize>(count)); };

        const Header first = header();
        if (first.version == '\0') { return std::nullopt; }
        skip(first.changes * 4 + first.after_changes(4));

        const Header    second = header();
        ZoneFileClosing result;
        if (second.changes != 0)
        {
            skip((second.changes - 1) * 8);
            result.from = static_cast<std::int64_t>(big_endian(std::array<char, 8>{}));
        }
        skip(second.after_changes(8));

        std::string text;
        if (input.get() != '\n' || !std::getline(input, text) || input.eof()) { fail(); }
        if (text.empty()) { return std::nullopt; }
        result.rule = ZoneClosingRule::parse(text);
        return result;
    }
}  // namespace hgraph::detail
