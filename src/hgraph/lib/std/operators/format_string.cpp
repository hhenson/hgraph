#include <hgraph/lib/std/operators/impl/format_string.h>

#include <hgraph/lib/std/value_util.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/primitive_types.h>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <optional>
#include <stdexcept>
#include <typeindex>
#include <utility>

namespace hgraph::stdlib
{
    namespace
    {
        // ----- the format string ---------------------------------------------

        struct FormatField
        {
            std::string_view text{};  ///< the whole field, braces included, for errors
            std::string_view name{};
            std::string_view spec{};
            char             conversion{0};
        };

        [[noreturn]] void reject(std::string_view field, std::string_view why)
        {
            throw std::invalid_argument(fmt::format("format string: {} in '{}'", why, field));
        }

        /** Read the field that opens at ``open``; ``open`` moves past it. */
        [[nodiscard]] FormatField read_field(std::string_view format, std::size_t &open)
        {
            const std::size_t start = open;
            std::size_t       at    = start + 1;
            const auto        rest  = format.substr(start);

            FormatField field;
            while (at < format.size() && std::string_view{"!:{}"}.find(format[at]) == std::string_view::npos) { ++at; }
            if (at == format.size()) { reject(rest, "expected '}' before the end"); }
            if (format[at] == '{') { reject(rest, "unexpected '{' in a field name"); }
            field.name = format.substr(start + 1, at - start - 1);
            if (format[at] == '!')
            {
                if (at + 2 >= format.size()) { reject(rest, "expected '}' before the end"); }
                field.conversion = format[at + 1];
                at += 2;
                if (std::string_view{"sra"}.find(field.conversion) == std::string_view::npos ||
                    (format[at] != ':' && format[at] != '}'))
                {
                    reject(rest, "the conversion is not one of !s, !r and !a");
                }
            }
            if (format[at] == ':')
            {
                const std::size_t spec  = at + 1;
                const std::size_t close = format.find_first_of("{}", spec);
                if (close == std::string_view::npos) { reject(rest, "expected '}' before the end"); }
                if (format[close] == '{') { reject(rest, "a field inside a format spec is not supported"); }
                field.spec = format.substr(spec, close - spec);
                at         = close;
            }
            field.text = format.substr(start, at + 1 - start);
            if (field.name.find_first_of(".[") != std::string_view::npos)
            {
                reject(field.text, "attribute and index access is not supported");
            }
            open = at + 1;
            return field;
        }

        /** Walk the string: literal text to ``literal``, and each field to
            ``value`` with the index of the argument it names. */
        template <typename Argument, typename Literal, typename Field>
        void walk_format_string(std::string_view format, std::span<const Argument> arguments,
                                std::size_t positional_count, Literal &&literal, Field &&value)
        {
            positional_count = std::min(positional_count, arguments.size());
            std::size_t next_automatic = 0;
            bool        numbered       = false;

            const auto argument_of = [&](const FormatField &field) -> std::size_t {
                const bool automatic = field.name.empty();
                if (!automatic && !std::ranges::all_of(field.name, [](char c) { return c >= '0' && c <= '9'; }))
                {
                    for (std::size_t index = positional_count; index < arguments.size(); ++index)
                    {
                        if (arguments[index].name == field.name) { return index; }
                    }
                    reject(field.text, fmt::format("missing keyword argument '{}'", field.name));
                }
                if (automatic ? numbered : next_automatic != 0)
                {
                    reject(field.text, "cannot mix automatic and manual field numbering");
                }
                std::size_t index = 0;
                if (automatic) { index = next_automatic++; }
                else
                {
                    numbered = true;
                    for (const char digit : field.name)
                    {
                        index = std::min(index * 10 + static_cast<std::size_t>(digit - '0'), arguments.size());
                    }
                }
                if (index >= positional_count)
                {
                    reject(field.text, fmt::format("not enough positional arguments ({} given)", positional_count));
                }
                return index;
            };

            for (std::size_t at = 0; at < format.size();)
            {
                const std::size_t brace = std::min(format.find_first_of("{}", at), format.size());
                if (brace != at) { literal(format.substr(at, brace - at)); }
                if (brace == format.size()) { return; }
                if (brace + 1 < format.size() && format[brace + 1] == format[brace])
                {
                    literal(format.substr(brace, 1));
                    at = brace + 2;
                    continue;
                }
                if (format[brace] == '}') { reject(format, "single '}'"); }
                at = brace;
                const FormatField field = read_field(format, at);
                value(field, argument_of(field));
            }
        }

        // ----- UTF-8 -----------------------------------------------------------

        // Widths and precisions count code points, as Python's do.
        [[nodiscard]] constexpr bool continues_code_point(char c) noexcept
        {
            return (static_cast<unsigned char>(c) & 0xC0U) == 0x80U;
        }

        /** The offset just past the first ``count`` code points of ``text``. */
        [[nodiscard]] std::size_t code_point_offset(std::string_view text, std::size_t count) noexcept
        {
            std::size_t at = 0;
            while (at < text.size() && count != 0)
            {
                ++at;
                while (at < text.size() && continues_code_point(text[at])) { ++at; }
                --count;
            }
            return at;
        }

        [[nodiscard]] std::size_t code_point_count(std::string_view text) noexcept
        {
            return static_cast<std::size_t>(
                std::ranges::count_if(text, [](char c) { return !continues_code_point(c); }));
        }

        void append_utf8(std::string &out, std::uint32_t code_point)
        {
            const auto put = [&out](std::uint32_t byte) { out.push_back(static_cast<char>(byte)); };
            if (code_point < 0x80) { put(code_point); }
            else if (code_point < 0x800)
            {
                put(0xC0U | (code_point >> 6U));
                put(0x80U | (code_point & 0x3FU));
            }
            else if (code_point < 0x10000)
            {
                put(0xE0U | (code_point >> 12U));
                put(0x80U | ((code_point >> 6U) & 0x3FU));
                put(0x80U | (code_point & 0x3FU));
            }
            else
            {
                put(0xF0U | (code_point >> 18U));
                put(0x80U | ((code_point >> 12U) & 0x3FU));
                put(0x80U | ((code_point >> 6U) & 0x3FU));
                put(0x80U | (code_point & 0x3FU));
            }
        }

        /** Python's ``ascii()`` over a repr, which is well-formed UTF-8. */
        [[nodiscard]] std::string ascii_escaped(std::string_view text)
        {
            std::string out;
            for (std::size_t at = 0; at < text.size();)
            {
                const auto lead = static_cast<unsigned char>(text[at]);
                if (lead < 0x80)
                {
                    out.push_back(text[at++]);
                    continue;
                }
                const std::size_t end        = at + code_point_offset(text.substr(at), 1);
                std::uint32_t     code_point = lead & (0xFFU >> (end - at + 1));
                for (++at; at < end; ++at)
                {
                    code_point = (code_point << 6U) | (static_cast<unsigned char>(text[at]) & 0x3FU);
                }
                if (code_point <= 0xFF) { out += fmt::format("\\x{:02x}", code_point); }
                else if (code_point <= 0xFFFF) { out += fmt::format("\\u{:04x}", code_point); }
                else { out += fmt::format("\\U{:08x}", code_point); }
            }
            return out;
        }

        // ----- the standard format spec ----------------------------------------

        enum class SpecKind : std::uint8_t
        {
            Integer,
            Float,
            Text,
            Temporal,
            /** Known only from the value: an ``Any`` box, or no schema. */
            Dynamic,
            None,
        };

        struct TypeCategory
        {
            SpecKind         kind{SpecKind::None};
            std::string_view type{};  ///< for errors
        };

        [[nodiscard]] TypeCategory category_of(const ValueTypeMetaData *schema)
        {
            if (schema == nullptr) { return {SpecKind::Dynamic, {}}; }
            if (schema->is_optional()) { return category_of(schema->element_type); }
            const auto name = schema->name();
            const auto kind = schema->try_value_kind();
            if (kind == ValueTypeKind::Any) { return {SpecKind::Dynamic, name}; }
            if (kind != ValueTypeKind::Atomic) { return {SpecKind::None, name}; }
            if (schema->is_enum()) { return {SpecKind::Text, name}; }
            constexpr std::array<std::string_view, 9> integers{"bool",  "int",    "int8",   "int16", "int32",
                                                               "uint8", "uint16", "uint32", "uint64"};
            if (std::ranges::find(integers, name) != integers.end()) { return {SpecKind::Integer, name}; }
            if (name == "float" || name == "float32") { return {SpecKind::Float, name}; }
            if (name == "str") { return {SpecKind::Text, name}; }
            if (name == "date" || name == "datetime" || name == "time") { return {SpecKind::Temporal, name}; }
            return {SpecKind::None, name};
        }

        struct Spec
        {
            std::string_view           fill{" "};
            char                       align{0};
            char                       sign{'-'};
            bool                       no_negative_zero{false};
            bool                       alternate{false};
            std::size_t                width{0};
            char                       grouping{0};
            std::optional<std::size_t> precision{};
            char                       type{0};
        };

        [[nodiscard]] constexpr bool is_alignment(char c) noexcept
        {
            return c == '<' || c == '>' || c == '=' || c == '^';
        }

        [[nodiscard]] constexpr bool is_float_type(char type) noexcept
        {
            return std::string_view{"eEfFgG%"}.find(type) != std::string_view::npos;
        }

        /** Parse a spec and refuse what Python refuses for ``category``. */
        [[nodiscard]] Spec parse_spec(const FormatField &field, const TypeCategory &category)
        {
            const std::string_view text = field.spec;
            Spec                   spec;
            std::size_t            at  = 0;
            const auto peek = [&](std::size_t ahead = 0) { return at + ahead < text.size() ? text[at + ahead] : '\0'; };
            const auto take = [&](char c) {
                if (at == text.size() || text[at] != c) { return false; }
                ++at;
                return true;
            };
            const auto number = [&]() -> std::optional<std::size_t> {
                if (peek() < '0' || peek() > '9') { return std::nullopt; }
                std::size_t value = 0;
                for (; peek() >= '0' && peek() <= '9'; ++at)
                {
                    value = value * 10 + static_cast<std::size_t>(peek() - '0');
                    if (value > static_cast<std::size_t>(std::numeric_limits<int>::max()))
                    {
                        reject(field.text, "too many digits in the format spec");
                    }
                }
                return value;
            };

            bool explicit_fill = false;
            if (const std::size_t fill = code_point_offset(text, 1); fill < text.size() && is_alignment(text[fill]))
            {
                spec.fill     = text.substr(0, fill);
                spec.align    = text[fill];
                at            = fill + 1;
                explicit_fill = true;
            }
            else if (is_alignment(peek())) { spec.align = text[at++]; }
            const bool explicit_sign = peek() == '+' || peek() == '-' || peek() == ' ';
            if (explicit_sign) { spec.sign = text[at++]; }
            spec.no_negative_zero = take('z');
            spec.alternate        = take('#');
            const bool numeric    = category.kind != SpecKind::Text;
            if (!explicit_fill && take('0'))
            {
                spec.fill = "0";
                if (spec.align == 0 && numeric) { spec.align = '='; }
            }
            if (const auto width = number()) { spec.width = *width; }
            if (peek() == ',' || peek() == '_')
            {
                spec.grouping = text[at++];
                if (peek() == ',' || peek() == '_') { reject(field.text, "more than one grouping character"); }
            }
            if (take('.'))
            {
                spec.precision = number();
                if (!spec.precision) { reject(field.text, "the format spec has no precision after '.'"); }
            }
            if (at != text.size())
            {
                if (at + 1 != text.size()) { reject(field.text, "invalid format spec"); }
                spec.type = text[at];
            }

            const auto unknown_type = [&] {
                reject(field.text, fmt::format("unknown format code '{}' for type '{}'", spec.type, category.type));
            };
            if (!numeric)
            {
                if (spec.type != 0 && spec.type != 's') { unknown_type(); }
                if (explicit_sign) { reject(field.text, "a sign is not allowed for a string"); }
                if (spec.no_negative_zero) { reject(field.text, "'z' is not allowed for a string"); }
                if (spec.alternate) { reject(field.text, "'#' is not allowed for a string"); }
                if (spec.align == '=') { reject(field.text, "'=' alignment is not allowed for a string"); }
                if (spec.grouping != 0) { reject(field.text, "grouping is not allowed for a string"); }
                return spec;
            }
            const bool integral =
                category.kind == SpecKind::Integer && (spec.type == 0 || !is_float_type(spec.type));
            if (spec.type == 'n') { reject(field.text, "the locale-dependent type 'n' is not supported"); }
            if (integral)
            {
                if (spec.type != 0 && std::string_view{"bcdoxX"}.find(spec.type) == std::string_view::npos)
                {
                    unknown_type();
                }
                if (spec.precision) { reject(field.text, "a precision is not allowed for an integer"); }
                if (spec.no_negative_zero) { reject(field.text, "'z' is not allowed for an integer"); }
                if (spec.type == 'c' && (explicit_sign || spec.alternate))
                {
                    reject(field.text, "a sign or '#' is not allowed with the type 'c'");
                }
                if (spec.grouping != 0 && spec.type != 0 && spec.type != 'd' &&
                    (spec.grouping == ',' || spec.type == 'c'))
                {
                    reject(field.text, fmt::format("cannot use '{}' with the type '{}'", spec.grouping, spec.type));
                }
            }
            else if (spec.type != 0 && !is_float_type(spec.type)) { unknown_type(); }
            return spec;
        }

        /** Pad ``body`` to the width; ``prefix`` is what '=' keeps leftmost. */
        [[nodiscard]] std::string pad(const Spec &spec, char default_align, std::string_view prefix,
                                      std::string_view body)
        {
            const std::size_t used    = code_point_count(prefix) + code_point_count(body);
            const std::size_t missing = spec.width > used ? spec.width - used : 0;
            const char        align   = spec.align != 0 ? spec.align : default_align;
            std::size_t       before  = 0;
            if (align == '>') { before = missing; }
            else if (align == '^') { before = missing / 2; }

            std::string out;
            out.reserve(prefix.size() + body.size() + missing * spec.fill.size());
            const auto fill = [&](std::size_t count) {
                for (; count != 0; --count) { out.append(spec.fill); }
            };
            fill(before);
            out.append(prefix);
            if (align == '=') { fill(missing); }
            out.append(body);
            if (align != '=') { fill(missing - before); }
            return out;
        }

        /** Integer digits, grouped, and widened by zeros to ``min_width``. */
        [[nodiscard]] std::string group_digits(std::string_view digits, char separator, std::size_t every,
                                               std::size_t min_width)
        {
            const auto grouped = [&](std::size_t count) {
                return separator == 0 || count == 0 ? count : count + (count - 1) / every;
            };
            // Python does not group the zeros before ``inf`` and ``nan``.
            if (digits.empty()) { separator = 0; }
            std::size_t count = digits.size();
            while (grouped(count) < min_width) { ++count; }

            std::string out;
            out.reserve(grouped(count));
            for (std::size_t left = count; left != 0; --left)
            {
                out.push_back(left > digits.size() ? '0' : digits[digits.size() - left]);
                if (separator != 0 && left != 1 && (left - 1) % every == 0) { out.push_back(separator); }
            }
            return out;
        }

        /** Sign, base prefix, grouping and padding, shared by every number. */
        [[nodiscard]] std::string layout_number(const Spec &spec, bool negative, std::string_view base_prefix,
                                                std::string_view digits, std::string_view tail, std::size_t every)
        {
            std::string prefix;
            if (negative) { prefix.push_back('-'); }
            else if (spec.sign != '-') { prefix.push_back(spec.sign); }
            prefix.append(base_prefix);
            const std::size_t fixed = prefix.size() + tail.size();
            const bool        zeros = spec.fill == "0" && spec.align == '=';
            std::string       body =
                group_digits(digits, spec.grouping, every, zeros && spec.width > fixed ? spec.width - fixed : 0);
            body.append(tail);
            return pad(spec, '>', prefix, body);
        }

        [[nodiscard]] std::string format_integer(const FormatField &field, const Spec &spec, bool negative,
                                                 std::uint64_t magnitude)
        {
            const auto based = [&](std::string_view prefix, std::string_view digits) {
                return layout_number(spec, negative, spec.alternate ? prefix : std::string_view{}, digits, {}, 4);
            };
            switch (spec.type)
            {
                case 'b': return based("0b", fmt::format("{:b}", magnitude));
                case 'o': return based("0o", fmt::format("{:o}", magnitude));
                case 'x': return based("0x", fmt::format("{:x}", magnitude));
                case 'X': return based("0X", fmt::format("{:X}", magnitude));
                case 'c':
                {
                    // A surrogate is a Python code point but has no UTF-8 text.
                    if (negative || magnitude > 0x10FFFF || (magnitude >= 0xD800 && magnitude <= 0xDFFF))
                    {
                        reject(field.text, "the value is not a character code");
                    }
                    std::string text;
                    append_utf8(text, static_cast<std::uint32_t>(magnitude));
                    return pad(spec, '>', {}, text);
                }
                default: return layout_number(spec, negative, {}, fmt::format("{}", magnitude), {}, 3);
            }
        }

        /** The significant digits of a finite value and where its point falls:
            ``0.<digits> * 10^point``. */
        struct Significant
        {
            std::string digits{};
            int         point{0};
        };

        [[nodiscard]] Significant significant_digits(std::string_view text)
        {
            Significant out;
            const auto  exponent_at = text.find('e');
            const auto  mantissa    = text.substr(0, exponent_at);
            const auto  dot         = std::min(mantissa.find('.'), mantissa.size());
            for (const char c : mantissa)
            {
                if (c != '.') { out.digits.push_back(c); }
            }
            out.point = static_cast<int>(dot);
            if (exponent_at != std::string_view::npos)
            {
                int        exponent = 0;
                const bool negative = text[exponent_at + 1] == '-';
                for (const char c : text.substr(exponent_at + 2)) { exponent = exponent * 10 + (c - '0'); }
                out.point += negative ? -exponent : exponent;
            }
            const auto leading = std::min(out.digits.find_first_not_of('0'), out.digits.size() - 1);
            out.digits.erase(0, leading);
            out.point = out.digits == "0" ? 1 : out.point - static_cast<int>(leading);
            return out;
        }

        /** ``repr`` and the ``g`` types: exponent or plain, by magnitude.
            ``precision`` is empty for the shortest text that reads back. */
        [[nodiscard]] std::string general_float(double magnitude, std::optional<std::size_t> precision,
                                                bool alternate, bool point_zero)
        {
            constexpr int repr_precision = 17;
            int           threshold      = repr_precision;
            Significant   value;
            if (precision)
            {
                threshold = std::max(1, static_cast<int>(*precision));
                value     = significant_digits(fmt::format("{:.{}e}", magnitude, threshold - 1));
                // Zero loses its padding in significant_digits; ``#`` keeps it.
                if (alternate) { value.digits.resize(static_cast<std::size_t>(threshold), '0'); }
            }
            else { value = significant_digits(fmt::format("{}", magnitude)); }
            if (!(precision && alternate))
            {
                value.digits.erase(std::max<std::size_t>(value.digits.find_last_not_of('0') + 1, 1));
            }

            const auto &[digits, point] = value;
            std::string out;
            if (point <= -4 || point > threshold - (point_zero ? 1 : 0))
            {
                out.push_back(digits.front());
                if (digits.size() > 1 || alternate) { out.push_back('.'); }
                out.append(digits, 1);
                const int exponent = point - 1;
                return out + fmt::format("e{}{:02}", exponent < 0 ? '-' : '+', std::abs(exponent));
            }
            if (point <= 0) { return "0." + std::string(static_cast<std::size_t>(-point), '0') + digits; }
            const auto whole = static_cast<std::size_t>(point);
            if (digits.size() > whole) { return digits.substr(0, whole) + "." + digits.substr(whole); }
            out = digits + std::string(whole - digits.size(), '0');
            if (point_zero) { out += ".0"; }
            else if (alternate) { out += "."; }
            return out;
        }

        [[nodiscard]] std::string format_float(const Spec &spec, double value)
        {
            const bool percent   = spec.type == '%';
            bool       negative  = std::signbit(value) && !std::isnan(value);
            double     magnitude = std::fabs(value);
            if (percent) { magnitude *= 100.0; }

            std::string text;
            if (std::isnan(magnitude)) { text = "nan"; }
            else if (std::isinf(magnitude)) { text = "inf"; }
            else
            {
                const auto precision = static_cast<int>(spec.precision.value_or(6));
                switch (spec.type)
                {
                    case 'f':
                    case 'F':
                    case '%':
                        text = fmt::format("{:.{}f}", magnitude, precision);
                        if (spec.alternate && precision == 0) { text.push_back('.'); }
                        break;
                    case 'e':
                    case 'E':
                        text = fmt::format("{:.{}e}", magnitude, precision);
                        if (spec.alternate && precision == 0) { text.insert(1, "."); }
                        break;
                    case 'g':
                    case 'G': text = general_float(magnitude, spec.precision.value_or(6), spec.alternate, false); break;
                    default: text = general_float(magnitude, spec.precision, spec.alternate, true); break;
                }
                if (spec.no_negative_zero &&
                    text.substr(0, text.find('e')).find_first_of("123456789") == std::string::npos)
                {
                    negative = false;
                }
            }
            if (spec.type == 'E' || spec.type == 'F' || spec.type == 'G')
            {
                std::ranges::transform(text, text.begin(),
                                       [](char c) { return c >= 'a' && c <= 'z' ? static_cast<char>(c - 'a' + 'A') : c; });
            }
            if (percent) { text.push_back('%'); }
            const auto digits = std::min(text.find_first_not_of("0123456789"), text.size());
            return layout_number(spec, negative, {}, std::string_view{text}.substr(0, digits),
                                 std::string_view{text}.substr(digits), 3);
        }

        [[nodiscard]] std::string format_text(const Spec &spec, std::string_view text)
        {
            if (spec.precision) { text = text.substr(0, code_point_offset(text, *spec.precision)); }
            return pad(spec, '<', {}, text);
        }

        // ----- strftime ----------------------------------------------------------

        constexpr std::string_view strftime_directives{"aAbBcCdDeFfGHIjmMpRSTuUVwWxXyYzZ%"};

        /** Refuse a directive this formatter does not write. */
        void check_strftime(const FormatField &field)
        {
            for (std::size_t at = 0; at < field.spec.size(); ++at)
            {
                if (field.spec[at] != '%') { continue; }
                if (++at == field.spec.size()) { reject(field.text, "a trailing '%' in the date pattern"); }
                if (strftime_directives.find(field.spec[at]) == std::string_view::npos)
                {
                    reject(field.text, fmt::format("unsupported date directive '%{}'", field.spec[at]));
                }
            }
        }

        /** ``strftime`` in the C locale over a value with no time zone. */
        void append_strftime(std::string &out, std::string_view pattern, std::chrono::year_month_day date, Time time)
        {
            using namespace std::chrono;
            static constexpr std::array<std::string_view, 7> day_names{
                "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"};
            static constexpr std::array<std::string_view, 12> month_names{
                "January", "February", "March",     "April",   "May",      "June",
                "July",    "August",   "September", "October", "November", "December"};

            const sys_days day{date};
            const int      year         = static_cast<int>(date.year());
            const auto     month        = static_cast<unsigned>(date.month());
            const auto     day_of_month = static_cast<unsigned>(date.day());
            const auto     weekday_no   = weekday{day}.c_encoding();  // Sunday is 0
            const auto     day_of_year  = (day - sys_days{date.year() / January / 1}).count() + 1;
            const auto     seconds      = time.microseconds / 1'000'000;
            const auto     hour         = seconds / 3600;
            const auto     minute       = seconds / 60 % 60;
            const auto     second       = seconds % 60;
            const auto     hour_12      = hour % 12 == 0 ? 12 : hour % 12;
            const auto     day_name     = day_names[weekday_no];
            const auto     month_name   = month_names[month - 1];

            const auto iso_week = [&] {
                // A week belongs to the year that holds its Thursday.
                const auto thursday = day + days{4 - static_cast<int>(weekday{day}.iso_encoding())};
                const auto of_year  = year_month_day{thursday}.year();
                return std::pair{static_cast<int>(of_year),
                                 (thursday - sys_days{of_year / January / 1}).count() / 7 + 1};
            };
            const auto put = [&out]<typename... Parts>(fmt::format_string<Parts...> layout, Parts &&...parts) {
                fmt::format_to(std::back_inserter(out), layout, std::forward<Parts>(parts)...);
            };
            for (std::size_t at = 0; at < pattern.size(); ++at)
            {
                if (pattern[at] != '%')
                {
                    out.push_back(pattern[at]);
                    continue;
                }
                switch (pattern[++at])
                {
                    case 'a': out.append(day_name.substr(0, 3)); break;
                    case 'A': out.append(day_name); break;
                    case 'b': out.append(month_name.substr(0, 3)); break;
                    case 'B': out.append(month_name); break;
                    case 'c':
                        put("{} {} {:2} {:02}:{:02}:{:02} {:04}", day_name.substr(0, 3), month_name.substr(0, 3),
                            day_of_month, hour, minute, second, year);
                        break;
                    case 'C': put("{:02}", year / 100); break;
                    case 'd': put("{:02}", day_of_month); break;
                    case 'D':
                    case 'x': put("{:02}/{:02}/{:02}", month, day_of_month, year % 100); break;
                    case 'e': put("{:2}", day_of_month); break;
                    case 'F': put("{:04}-{:02}-{:02}", year, month, day_of_month); break;
                    case 'f': put("{:06}", time.microseconds % 1'000'000); break;
                    case 'G': put("{:04}", iso_week().first); break;
                    case 'H': put("{:02}", hour); break;
                    case 'I': put("{:02}", hour_12); break;
                    case 'j': put("{:03}", day_of_year); break;
                    case 'm': put("{:02}", month); break;
                    case 'M': put("{:02}", minute); break;
                    case 'p': out.append(hour < 12 ? "AM" : "PM"); break;
                    case 'R': put("{:02}:{:02}", hour, minute); break;
                    case 'S': put("{:02}", second); break;
                    case 'T':
                    case 'X': put("{:02}:{:02}:{:02}", hour, minute, second); break;
                    case 'u': put("{}", weekday_no == 0 ? 7U : weekday_no); break;
                    case 'U': put("{:02}", (day_of_year + 6 - static_cast<int>(weekday_no)) / 7); break;
                    case 'V': put("{:02}", iso_week().second); break;
                    case 'w': put("{}", weekday_no); break;
                    case 'W': put("{:02}", (day_of_year + 6 - static_cast<int>((weekday_no + 6) % 7)) / 7); break;
                    case 'y': put("{:02}", year % 100); break;
                    case 'Y': put("{:04}", year); break;
                    case 'z':
                    case 'Z': break;  // no time zone: empty, as for a naive datetime
                    default: out.push_back('%'); break;
                }
            }
        }

        // ----- one field ---------------------------------------------------------

        /** What a spec needs to know, from the type alone. */
        [[nodiscard]] Spec check_spec(const FormatField &field, const TypeCategory &category)
        {
            switch (category.kind)
            {
                case SpecKind::Dynamic: return {};
                case SpecKind::None:
                    reject(field.text, fmt::format("type '{}' takes no format spec", category.type));
                case SpecKind::Temporal: check_strftime(field); return {};
                default: return parse_spec(field, category);
            }
        }

        constexpr TypeCategory text_category{SpecKind::Text, "str"};

        template <typename... Integers>
        [[nodiscard]] std::string format_any_integer(const FormatField &field, const Spec &spec, const ValueView &value)
        {
            std::string out;
            const auto  attempt = [&]<typename T>(const T *number) {
                if (number == nullptr) { return false; }
                const bool negative  = *number < T{0};
                const auto magnitude = static_cast<std::uint64_t>(*number);
                if (is_float_type(spec.type)) { out = format_float(spec, static_cast<double>(*number)); }
                else { out = format_integer(field, spec, negative, negative ? std::uint64_t{0} - magnitude : magnitude); }
                return true;
            };
            if (const Bool *flag = value.try_as<Bool>())
            {
                const Int number = *flag ? 1 : 0;
                static_cast<void>(attempt(&number));
            }
            else if (!(attempt(value.try_as<Integers>()) || ...))
            {
                throw std::logic_error("format string: an integer value has no known representation");
            }
            return out;
        }

        void append_field(std::string &out, const FormatField &field, const ValueView &argument)
        {
            // An argument with no value is printed as None, whatever its spec.
            if (!argument.valid())
            {
                out.append("None");
                return;
            }
            if (field.conversion != 0)
            {
                std::string text = field.conversion == 's' ? python_str(argument) : argument.to_string();
                if (field.conversion == 'a') { text = ascii_escaped(text); }
                out.append(field.spec.empty() ? text : format_text(parse_spec(field, text_category), text));
                return;
            }
            if (field.spec.empty())
            {
                out.append(python_str(argument));
                return;
            }

            // A box is formatted as what it holds.
            if (argument.is_any()) { return append_field(out, field, argument.as_any().get()); }
            if (argument.is_optional()) { return append_field(out, field, argument.as_optional().value()); }

            const ValueView    value    = argument.concrete();
            const TypeCategory category = category_of(value.schema());
            const Spec         spec     = check_spec(field, category);
            switch (category.kind)
            {
                case SpecKind::Integer:
                    out.append(format_any_integer<Int, std::int8_t, std::int16_t, std::int32_t, std::uint8_t,
                                                  std::uint16_t, std::uint32_t, std::uint64_t>(field, spec, value));
                    return;
                case SpecKind::Float:
                {
                    const Float *number = value.try_as<Float>();
                    out.append(format_float(
                        spec, number != nullptr ? *number : static_cast<double>(value.checked_as<float>())));
                    return;
                }
                case SpecKind::Text: out.append(format_text(spec, python_str(value))); return;
                default: break;
            }
            // A date has no time of day, and a time is on Python's epoch date.
            constexpr Date time_date{std::chrono::year{1900} / std::chrono::January / 1};
            if (const auto *when = value.try_as<DateTime>())
            {
                append_strftime(out, field.spec, Date{std::chrono::floor<std::chrono::days>(*when)}, time_of_day(*when));
            }
            else if (const auto *date = value.try_as<Date>()) { append_strftime(out, field.spec, *date, Time{}); }
            else { append_strftime(out, field.spec, time_date, value.checked_as<Time>()); }
        }

        /** The value category an argument of time-series type ``schema`` ticks. */
        [[nodiscard]] TypeCategory category_of(const TSValueTypeMetaData *schema)
        {
            while (schema != nullptr && schema->kind == TSTypeKind::REF) { schema = schema->referenced_ts(); }
            if (schema == nullptr) { return {SpecKind::Dynamic, {}}; }
            if (schema->kind == TSTypeKind::TS) { return category_of(schema->value_schema); }
            if (schema->kind == TSTypeKind::SIGNAL) { return {SpecKind::Dynamic, schema->name()}; }
            return {SpecKind::None, schema->name()};
        }
    }  // namespace

    std::string render_format_string(std::string_view format, std::span<const FormatArgument> arguments,
                                     std::size_t positional_count)
    {
        std::string out;
        out.reserve(format.size());
        walk_format_string(
            format, arguments, positional_count, [&](std::string_view text) { out.append(text); },
            [&](const FormatField &field, std::size_t index) { append_field(out, field, arguments[index].value); });
        return out;
    }

    void check_format_string(std::string_view format, std::span<const FormatArgumentType> arguments,
                             std::size_t positional_count)
    {
        walk_format_string(
            format, arguments, positional_count, [](std::string_view) {},
            [&](const FormatField &field, std::size_t index) {
                if (field.spec.empty()) { return; }
                static_cast<void>(check_spec(field, field.conversion != 0 ? text_category
                                                                          : category_of(arguments[index].schema)));
            });
    }

    void check_constant_format_string(const WiringPortRef &format, std::span<const FormatArgumentType> arguments,
                                      std::size_t positional_count)
    {
        const WiringInstance *source = format.peered_node_or_null();
        if (source == nullptr ||
            source->definition != std::type_index(typeid(operator_dispatch_detail::operator_auto_const)))
        {
            return;
        }
        const auto  scalars = source->builder.scalars().view();
        const auto  value   = scalars.as_bundle().at("value");
        if (const Str *text = value.try_as<Str>()) { check_format_string(*text, arguments, positional_count); }
    }
}  // namespace hgraph::stdlib
