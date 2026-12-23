// The shared Python-style format string of format_, print_, log_ and assert_
// (hgraph#2291). Every expected text is what CPython 3.12's str.format gives;
// python/tests/test_format_specs.py compares a wider table with it directly.

#include <hgraph/lib/std/operators/impl/format_string.h>
#include <hgraph/lib/std/operators/impl/io_impl.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_exception.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace
{
    using namespace hgraph;
    using namespace hgraph::testing;
    using Catch::Matchers::ContainsSubstring;
    using Catch::Matchers::MessageMatches;

    template <typename T>
    [[nodiscard]] std::string one(std::string_view format, T value)
    {
        const Value                                 held{std::move(value)};
        const std::array<stdlib::FormatArgument, 1> arguments{{{{}, held.view()}}};
        return stdlib::render_format_string(format, arguments, 1);
    }

    template <typename Call>
    void check_refused(Call &&call, const std::string &text)
    {
        INFO("expected: " << text);
        CHECK_THROWS_MATCHES(call(), std::invalid_argument, MessageMatches(ContainsSubstring(text)));
    }

    inline std::vector<std::string> printed_lines{};

    struct CapturedPrint
    {
        stdlib::IoWriteFn previous{stdlib::io_write_slot()};
        CapturedPrint()
        {
            printed_lines.clear();
            stdlib::io_write_slot() = [](std::string_view line, bool) { printed_lines.emplace_back(line); };
        }
        ~CapturedPrint() { stdlib::io_write_slot() = previous; }
    };

    /** The examples documented in string.h and io.h. */
    struct DocumentedExamples
    {
        static constexpr auto name = "format_string_documented_examples";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> symbol, Port<TS<Float>> price)
        {
            wire<stdlib::print_>(w, Str{"{}: {:.2f}"}, symbol, price);
            wire<stdlib::print_>(w, Str{"{{x}} {1} {0}"}, symbol, price);
            wire<stdlib::log_>(w, Str{"price={:.2f}"}, price);
            return wire<stdlib::format_>(w, Str{"{symbol}: {price:.2f}"}, arg<"symbol">(symbol), arg<"price">(price))
                .as<TS<Str>>();
        }
    };

    struct AssertWithSpec
    {
        static constexpr auto name = "format_string_assert_with_spec";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> ok, Port<TS<Float>> price)
        {
            wire<stdlib::assert_>(w, ok, Str{"bad {:.2f}"}, price);
            return ok;
        }
    };

    enum class Sink
    {
        Format,
        Print,
        Log,
        Assert,
    };

    /** ``{:.2f}`` over a string, which never ticks: only wiring can refuse it. */
    template <Sink Which>
    struct BadConstantFormat
    {
        static constexpr auto name = "format_string_bad_constant";

        static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> ok, Port<TS<Str>> text)
        {
            const Str format{"{:.2f}"};
            if constexpr (Which == Sink::Format)
            {
                wire<stdlib::null_sink>(w, wire<stdlib::format_>(w, format, text).template as<TS<Str>>());
            }
            else if constexpr (Which == Sink::Print) { wire<stdlib::print_>(w, format, text); }
            else if constexpr (Which == Sink::Log) { wire<stdlib::log_>(w, format, text); }
            else { wire<stdlib::assert_>(w, ok, format, text); }
            return ok;
        }
    };

    struct TickingFormat
    {
        static constexpr auto name = "format_string_ticking_format";

        static Port<TS<Str>> compose(Wiring &w, Port<TS<Str>> format, Port<TS<Float>> value)
        {
            return wire<stdlib::format_>(w, format, value).as<TS<Str>>();
        }
    };
}  // namespace

TEST_CASE("format string: number specs")
{
    CHECK(one("{:.2f}", Float{1.23456}) == "1.23");
    CHECK(one("{0:.2f}|{0}", Float{1.5}) == "1.50|1.5");
    CHECK(one("{:>8.3f}|", Float{1.0}) == "   1.000|");
    CHECK(one("{:.1%}", Float{0.256}) == "25.6%");
    CHECK(one("{:g}", Float{1e-7}) == "1e-07");
    CHECK(one("{:.3}", Float{123.0}) == "1.23e+02");
    CHECK(one("{:.4}", Float{123.0}) == "123.0");
    CHECK(one("{:>9}", Float{1e16}) == "    1e+16");
    CHECK(one("{:#.3g}", Float{0.0}) == "0.00");
    CHECK(one("{:010,}", Float{1234.0}) == "0,001,234.0");
    CHECK(one("{:z.1f}", Float{-0.001}) == "0.0");
    CHECK(one("{:010.2f}", std::numeric_limits<Float>::infinity()) == "0000000inf");
    CHECK(one("{:.2f}", float{1.5F}) == "1.50");

    CHECK(one("{:,}", Int{1234567}) == "1,234,567");
    CHECK(one("{:05d}", Int{-42}) == "-0042");
    CHECK(one("{:+d}", Int{3}) == "+3");
    CHECK(one("{:x}", Int{255}) == "ff");
    CHECK(one("{:#012_x}", Int{-255}) == "-0x0000_00ff");
    CHECK(one("{:c}", Int{0x20AC}) == "\xE2\x82\xAC");
    CHECK(one("{:.1f}", Int{2}) == "2.0");
    CHECK(one("{:d}", std::numeric_limits<Int>::min()) == "-9223372036854775808");
    CHECK(one("{:d}", std::numeric_limits<std::uint64_t>::max()) == "18446744073709551615");
}

TEST_CASE("format string: text, bool and date specs")
{
    CHECK(one("{:*^7}", Str{"abc"}) == "**abc**");
    CHECK(one("{:.2}", Str{"abc"}) == "ab");
    CHECK(one("{:05}", Str{"a"}) == "a0000");
    // Widths and precisions count characters, not bytes.
    CHECK(one("{:\xC3\xA9>3}", Str{"\xC3\xA9"}) == "\xC3\xA9\xC3\xA9\xC3\xA9");
    CHECK(one("{:.1}", Str{"\xC3\xA9x"}) == "\xC3\xA9");
    CHECK(one("{0} {0:}", Bool{true}) == "True True");
    CHECK(one("{:>5}", Bool{true}) == "    1");

    const DateTime when{std::chrono::sys_days{std::chrono::year{2024} / 1 / 2} + std::chrono::hours{15} +
                        std::chrono::microseconds{60}};
    CHECK(one("{:%Y-%m-%d %H:%M:%S.%f}", when) == "2024-01-02 15:00:00.000060");
    CHECK(one("{:%a %d %b, %I %p, %j %U %W %G-%V-%u}", when) == "Tue 02 Jan, 03 PM, 002 00 01 2024-01-2");
    CHECK(one("{:%d/%m/%y}", Date{std::chrono::year{2024} / 12 / 31}) == "31/12/24");
    CHECK(one("{:%H%%}", time_of_day(9, 30)) == "09%");
}

TEST_CASE("format string: fields, conversions and literal braces")
{
    CHECK(one("{{x}} {}", Int{1}) == "{x} 1");
    CHECK(one("{!r}", Str{"a"}) == "'a'");
    CHECK(one("{!s:>3}", Str{"a"}) == "  a");
    CHECK(one("{!r:>5}", Int{7}) == "    7");
    CHECK(one("{!a}", Str{"\xC3\xA9\xE2\x82\xAC\xF0\x9F\x98\x80"}) == "'\\xe9\\u20ac\\U0001f600'");

    const Value                                 number{Float{2.5}};
    const Value                                 text{Str{"b"}};
    const std::array<stdlib::FormatArgument, 4> arguments{
        {{"0", number.view()}, {"1", text.view()}, {"name", number.view()}, {"none", ValueView{}}}};
    CHECK(stdlib::render_format_string("{1}{0:.0f}{name:.1f}", arguments, 2) == "b22.5");
    // A missing value has no type to apply a spec to.
    CHECK(stdlib::render_format_string("{none} {none:.2f}", arguments, 2) == "None None");
    check_refused([&] { return stdlib::render_format_string("{2}", arguments, 2); }, "positional");
    check_refused([&] { return stdlib::render_format_string("{other}", arguments, 2); }, "'other'");
}

TEST_CASE("format string: what is refused names the field")
{
    check_refused([] { return one("{:.2f}", Str{"a"}); }, "{:.2f}");
    check_refused([] { return one("{:d}", Float{1.5}); }, "{:d}");
    check_refused([] { return one("{:.2d}", Int{1}); }, "precision");
    check_refused([] { return one("{:,x}", Int{1}); }, "','");
    check_refused([] { return one("{:n}", Int{1}); }, "locale");
    check_refused([] { return one("{:5q5}", Int{1}); }, "invalid format spec");
    check_refused([] { return one("{:99999999999}", Int{1}); }, "too many digits");
    check_refused([] { return one("{:%Q}", Date{std::chrono::year{2024} / 1 / 1}); }, "%Q");
    check_refused([] { return one("{:>5}", TimeDelta{1}); }, "timedelta");
    check_refused([] { return one("{0} {}", Int{1}); }, "numbering");
    check_refused([] { return one("{} {0}", Int{1}); }, "numbering");
    check_refused([] { return one("{0.real}", Int{1}); }, "{0.real}");
    check_refused([] { return one("{0[1]}", Int{1}); }, "{0[1]}");
    check_refused([] { return one("{:{0}}", Int{1}); }, "inside a format spec");
    check_refused([] { return one("{!x}", Int{1}); }, "conversion");
    check_refused([] { return one("{", Int{1}); }, "'}'");
    check_refused([] { return one("a } b", Int{1}); }, "'}'");
}

TEST_CASE("format string: the documented examples of format_, print_ and log_ run")
{
    stdlib::register_standard_operators();
    const CapturedPrint capture;
    CHECK_OUTPUT(eval_node<DocumentedExamples>(values<Str>(Str{"A"}), values<Float>(1.23456)),
                 values<Str>(Str{"A: 1.23"}));
    // The two sinks print in no fixed order.
    std::ranges::sort(printed_lines);
    CHECK(printed_lines == std::vector<std::string>{"A: 1.23", "{x} 1.23456 A"});
}

TEST_CASE("format string: a failing assert_ raises its formatted message")
{
    stdlib::register_standard_operators();
    CHECK_THROWS_MATCHES(eval_node<AssertWithSpec>(values<Bool>(false), values<Float>(1.23456)), std::exception,
                         MessageMatches(ContainsSubstring("bad 1.23")));
}

TEST_CASE("format string: an unusable constant format fails at wiring")
{
    stdlib::register_standard_operators();
    // Neither input ticks, so nothing is formatted when the graph runs.
    const auto refuses = [](auto graph) {
        using Graph = decltype(graph);
        CHECK_THROWS_MATCHES(eval_node<Graph>(values<Bool>(none), values<Str>(none)), std::exception,
                             MessageMatches(ContainsSubstring("{:.2f}")));
    };
    refuses(BadConstantFormat<Sink::Format>{});
    refuses(BadConstantFormat<Sink::Print>{});
    refuses(BadConstantFormat<Sink::Log>{});
    refuses(BadConstantFormat<Sink::Assert>{});
}

TEST_CASE("format string: a ticking format is read on each tick")
{
    stdlib::register_standard_operators();
    CHECK_OUTPUT(eval_node<TickingFormat>(values<Str>(Str{"{:.1f}"}, Str{"{:.3f}"}, Str{"{}"}),
                                          values<Float>(2.0, none, none)),
                 values<Str>(Str{"2.0"}, Str{"2.000"}, Str{"2.0"}));
}
