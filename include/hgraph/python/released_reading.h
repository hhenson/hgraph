#ifndef HGRAPH_PYTHON_RELEASED_READING_H
#define HGRAPH_PYTHON_RELEASED_READING_H

#include <hgraph/hgraph_export.h>

#include <cstdint>
#include <utility>
#include <vector>

namespace hgraph::python_bridge
{
    /**
     * How the Python scalars of a wiring call are read while the scope lives.
     *
     * A checkpoint signs a scalar itself, so an image of 0.9.41 loads only
     * where it is signed as 0.9.41 read it (hgraph#2650). Two
     * readings have changed since (hgraph#2590): a duration in float seconds
     * was truncated and is rounded, and a mapping with nothing but ``None``
     * under one of its positions was an empty child and is a quiet one.
     *
     * Wiring only, on the wiring thread. Outside a scope the present reading
     * applies.
     */
    class HGRAPH_CLASS_EXPORT ReleasedReadingScope
    {
      public:
        /** ``released``: read as 0.9.41 did. Otherwise only note a difference. */
        explicit ReleasedReadingScope(bool released) noexcept;
        ~ReleasedReadingScope();
        ReleasedReadingScope(const ReleasedReadingScope &) = delete;
        ReleasedReadingScope &operator=(const ReleasedReadingScope &) = delete;

        /** Whether the two readings of something in this scope were different. */
        [[nodiscard]] bool differs() const noexcept { return differs_; }
        /** The durations that differ, in microseconds: present, released. */
        [[nodiscard]] const std::vector<std::pair<std::int64_t, std::int64_t>> &durations() const noexcept
        {
            return durations_;
        }

      private:
        friend HGRAPH_EXPORT bool read_as_released() noexcept;
        friend HGRAPH_EXPORT bool read_duration_as_released(std::int64_t present, std::int64_t released);

        ReleasedReadingScope *enclosing_;
        bool                  released_;
        bool                  differs_{false};
        std::vector<std::pair<std::int64_t, std::int64_t>> durations_{};
    };

    /** Call where the two readings of a source DIFFER: notes that they do, and
        says whether the released one is wanted. */
    [[nodiscard]] HGRAPH_EXPORT bool read_as_released() noexcept;
    /** The same for a duration, in microseconds. */
    [[nodiscard]] HGRAPH_EXPORT bool read_duration_as_released(std::int64_t present, std::int64_t released);
}  // namespace hgraph::python_bridge

#endif  // HGRAPH_PYTHON_RELEASED_READING_H
