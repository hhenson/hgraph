#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_FORMAT_STRING_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_FORMAT_STRING_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/graph_wiring_core.h>
#include <hgraph/types/value/value_view.h>

#include <cstddef>
#include <span>
#include <string>
#include <string_view>

namespace hgraph::stdlib
{
    /**
     * The one reader of Python-style format strings, shared by ``format_``,
     * ``print_``, ``log_`` and the formatting ``assert_``.
     *
     * A field is ``{}``, ``{0}`` or ``{name}``, optionally followed by a
     * conversion (``!s``, ``!r`` or ``!a``) and a format spec (``:.2f``);
     * ``{{`` and ``}}`` are literal braces. With no spec a value renders as
     * ``python_str``. A spec follows Python's rules for the value's type:
     * ``bool``, the integers, the floats, ``str`` and enums take the standard
     * mini-language, and ``date``, ``datetime`` and ``time`` take a
     * ``strftime`` pattern.
     *
     * Everything else throws ``std::invalid_argument`` naming the field:
     * attribute and index access (``{a.b}``, ``{a[0]}``), a field inside a
     * spec, the locale-dependent ``n`` type, and a spec on any other type.
     */

    /** One argument: the leading ones are positional, the rest are named. */
    struct FormatArgument
    {
        std::string_view name{};
        /** Not ``valid()`` for an argument with no value; it renders ``None``. */
        ValueView value{};
    };

    [[nodiscard]] HGRAPH_EXPORT std::string render_format_string(std::string_view                format,
                                                                 std::span<const FormatArgument> arguments,
                                                                 std::size_t                     positional_count);

    /** The wiring-time half: the same errors, from the argument types alone.
        ``arguments`` is ordered as the render call orders them. */
    struct FormatArgumentType
    {
        std::string_view           name{};
        const TSValueTypeMetaData *schema{nullptr};
    };

    HGRAPH_EXPORT void check_format_string(std::string_view format, std::span<const FormatArgumentType> arguments,
                                           std::size_t positional_count);

    /** ``check_format_string`` when ``format`` is a constant lifted from a
        scalar argument; any other source is read when it ticks. */
    HGRAPH_EXPORT void check_constant_format_string(const WiringPortRef                &format,
                                                    std::span<const FormatArgumentType> arguments,
                                                    std::size_t                         positional_count);
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_FORMAT_STRING_H
