#ifndef HGRAPH_MANIFEST_RELEASED_FORMS_H
#define HGRAPH_MANIFEST_RELEASED_FORMS_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/value/value.h>

#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace hgraph::manifest
{
    /**
     * Scalars that 0.9.41 read from the same source as another value.
     *
     * A checkpoint signs the scalars of its nodes, so an image of 0.9.41 loads
     * only where a scalar is signed as 0.9.41 read it (hgraph#2650). Whoever
     * reads one another way now records both forms here, and keeps them active
     * (``ReleasedFormsScope``) for the wiring call that the scalar is for. In a
     * component, a node wired by that call then signs the released form, at any
     * depth of its scalars.
     *
     * Wiring only.
     */
    class HGRAPH_CLASS_EXPORT ReleasedForms
    {
      public:
        /** ``present`` was ``released``. What is recorded first is kept. Two
            forms that are signed alike are recorded too: only an enclosing
            scope then has a say in such a scalar and its parts. A scalar that
            cannot be signed is in no image and is left out. */
        void add(const ValueView &present, const ValueView &released);
        /** A duration of this many microseconds, wherever a scalar holds it. */
        void add_duration(std::int64_t present, std::int64_t released);
        void merge(const ReleasedForms &other);

        [[nodiscard]] bool empty() const noexcept { return forms_.empty(); }
        [[nodiscard]] const std::vector<std::pair<std::int64_t, std::int64_t>> &durations() const noexcept
        {
            return durations_;
        }

        /** Whether a scalar of ``schema`` is recorded at all. */
        [[nodiscard]] bool covers(const ValueTypeMetaData *schema) const { return schemas_.contains(schema); }
        /** What the scalar signs that signs ``present`` now; null if not recorded. */
        [[nodiscard]] const std::string *find(const ValueTypeMetaData *schema, std::string_view present) const;

      private:
        // By the schema and the bytes that the present form signs. The bytes
        // tell apart what ``equals`` does not, such as -0.0.
        std::unordered_map<std::string, std::string>       forms_{};
        std::unordered_set<const ValueTypeMetaData *>      schemas_{};
        std::vector<std::pair<std::int64_t, std::int64_t>> durations_{};
    };

    /** Keeps ``forms``, which it borrows, active on this thread. An inner scope
        goes first. */
    class HGRAPH_CLASS_EXPORT ReleasedFormsScope
    {
      public:
        explicit ReleasedFormsScope(const ReleasedForms &forms) noexcept;
        ~ReleasedFormsScope();
        ReleasedFormsScope(const ReleasedFormsScope &) = delete;
        ReleasedFormsScope &operator=(const ReleasedFormsScope &) = delete;

        [[nodiscard]] const ReleasedForms &forms() const noexcept { return forms_; }
        [[nodiscard]] const ReleasedFormsScope *enclosing() const noexcept { return enclosing_; }

      private:
        const ReleasedForms      &forms_;
        const ReleasedFormsScope *enclosing_;
    };

    /** The innermost scope with any forms; null where nothing was read another way. */
    [[nodiscard]] HGRAPH_EXPORT const ReleasedFormsScope *active_released_forms() noexcept;

    /** While it lives, ``encode_manifest_scalar`` writes the released forms. */
    class HGRAPH_CLASS_EXPORT ReleasedSigningScope
    {
      public:
        ReleasedSigningScope() noexcept;
        ~ReleasedSigningScope();
        ReleasedSigningScope(const ReleasedSigningScope &) = delete;
        ReleasedSigningScope &operator=(const ReleasedSigningScope &) = delete;

      private:
        bool enclosing_;
    };
}  // namespace hgraph::manifest

#endif  // HGRAPH_MANIFEST_RELEASED_FORMS_H
