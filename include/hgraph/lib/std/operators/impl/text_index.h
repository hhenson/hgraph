#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_TEXT_INDEX_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_TEXT_INDEX_H

#include <algorithm>
#include <cstddef>
#include <string_view>

/** Positions in a ``Str``. ``Str`` holds UTF-8; its length and its indexes
    count code points, as Python's ``str`` does, never bytes. */
namespace hgraph::stdlib::text_index
{
    /** True for a byte that starts a code point, false for one that continues it. */
    [[nodiscard]] constexpr bool starts_code_point(char byte) noexcept
    {
        return (static_cast<unsigned char>(byte) & 0xC0U) != 0x80U;
    }

    [[nodiscard]] constexpr std::size_t code_point_count(std::string_view text) noexcept
    {
        return static_cast<std::size_t>(std::ranges::count_if(text, starts_code_point));
    }

    /** The code points ``[first, last)`` of ``text``. ``count`` is
        ``code_point_count(text)``, and ``first <= last <= count``. */
    [[nodiscard]] constexpr std::string_view code_point_slice(
        std::string_view text, std::size_t count, std::size_t first, std::size_t last)
    {
        if (count == text.size()) { return text.substr(first, last - first); }  // all ASCII
        const auto advance = [text](std::size_t offset, std::size_t code_points) {
            for (; code_points != 0; --code_points)
            {
                do { ++offset; } while (offset < text.size() && !starts_code_point(text[offset]));
            }
            return offset;
        };
        const std::size_t begin = advance(0, first);
        return text.substr(begin, advance(begin, last - first) - begin);
    }
}  // namespace hgraph::stdlib::text_index

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_TEXT_INDEX_H
