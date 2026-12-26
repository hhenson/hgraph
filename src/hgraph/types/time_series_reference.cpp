#include <hgraph/types/time_series_reference.h>

#include "detail/field_pairing.h"
#include "time_series/ts_data/ownership.h"

#include <hgraph/runtime/executor.h>
#include <hgraph/runtime/graph.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <utility>

namespace hgraph
{
    namespace
    {
        constexpr std::size_t kHashMix = 0x9e3779b97f4a7c15ULL;

        std::size_t hash_combine(std::size_t seed, std::size_t value) noexcept
        {
            return seed ^ (value + kHashMix + (seed << 6U) + (seed >> 2U));
        }

        std::size_t hash_output_handle(const TSOutputHandle &handle) noexcept
        {
            std::size_t seed = std::hash<const void *>{}(static_cast<const void *>(handle.output()));
            seed = hash_combine(seed, std::hash<const TypeRecord *>{}(handle.storage_type().record()));
            seed = hash_combine(seed, std::hash<const void *>{}(handle.data_view().data()));
            return seed;
        }

    }  // namespace

    struct TimeSeriesReference::PeerLifetime final : Notifiable
    {
        explicit PeerLifetime(const TSOutputHandle &target_) : target(target_)
        {
            target.data_view().subscribe(this);
        }
        ~PeerLifetime() override
        {
            if (alive) { target.data_view().unsubscribe(this); }
        }
        void notify(DateTime) override {}
        void source_invalidated(const TSDataTracking *) noexcept override { alive = false; }

        /**
         * Whether the target still exists (TS-23). Reclaiming its storage clears
         * ``alive``, but a removed container slot is reclaimed lazily, on the
         * container's next write. The slot expires earlier: from the first
         * cycle after the one that removed it, if it was still removed at that
         * cycle's end. A target whose enclosing slots are all live needs no
         * clock. Otherwise the target's executor gives the current cycle,
         * found through its data path or, when that reaches no graph (an
         * adapter's own root, a projection), through the owning output.
         * Without one (a free-standing output) only reclamation expires it.
         * An adapter's own root has no enclosing slots, so an adapter also
         * expires with the ``source`` it was made for (hgraph#2563).
         */
        [[nodiscard]] bool designates() const noexcept
        {
            if (!alive || (source && !source->designates())) { return false; }
            const auto data = target.data_view();
            if (detail::ts_data_enclosing_slots_alive(data, MAX_DT)) { return true; }
            return fallback_on_exception(true, [&] {
                auto graph = data.owner_graph();
                if (!graph.valid() && target.output() != nullptr) { graph = target.output()->owner_graph(); }
                if (!graph.valid()) { return true; }
                const DateTime now = graph.executor().evaluation_clock().evaluation_time();
                return now == MIN_DT || detail::ts_data_enclosing_slots_alive(data, now);
            });
        }

        TSOutputHandle target;
        /** The peer that ``target`` adapts, when the reference was made from one. */
        std::shared_ptr<const PeerLifetime> source;
        bool alive{true};
    };

    TimeSeriesReference::TimeSeriesReference() noexcept = default;

    TimeSeriesReference::TimeSeriesReference(const TSValueTypeMetaData *target_schema) noexcept
        : kind_{Kind::EMPTY}, target_schema_{target_schema}
    {
    }

    TimeSeriesReference::TimeSeriesReference(TSOutputHandle target)
    {
        if (!target.bound())
        {
            throw std::invalid_argument("TimeSeriesReference peered construction requires a bound output handle");
        }
        target_schema_ = target.schema();
        if (target_schema_ == nullptr)
        {
            throw std::invalid_argument("TimeSeriesReference peered construction requires a typed output handle");
        }
        std::construct_at(&storage_.target, std::make_shared<PeerLifetime>(target));
        kind_ = Kind::PEERED;
    }

    TimeSeriesReference::TimeSeriesReference(const TSOutputView &target)
        : TimeSeriesReference{target.handle()}
    {
    }

    TimeSeriesReference::TimeSeriesReference(const TSInputView &source)
        : TimeSeriesReference{source.reference()}
    {
    }

    TimeSeriesReference::TimeSeriesReference(const TSValueTypeMetaData    *target_schema,
                                              std::vector<TimeSeriesReference> items)
        : target_schema_{target_schema}
    {
        std::construct_at(&storage_.items, std::move(items));
        kind_ = Kind::NON_PEERED;
    }

    TimeSeriesReference::TimeSeriesReference(const TimeSeriesReference &other)
    {
        copy_from(other);
    }

    TimeSeriesReference &TimeSeriesReference::operator=(const TimeSeriesReference &other)
    {
        if (this != &other)
        {
            TimeSeriesReference copy{other};
            *this = std::move(copy);
        }
        return *this;
    }

    TimeSeriesReference::TimeSeriesReference(TimeSeriesReference &&other) noexcept
    {
        move_from(std::move(other));
    }

    TimeSeriesReference &TimeSeriesReference::operator=(TimeSeriesReference &&other) noexcept
    {
        if (this != &other)
        {
            destroy();
            move_from(std::move(other));
        }
        return *this;
    }

    TimeSeriesReference::~TimeSeriesReference() noexcept
    {
        destroy();
    }

    void TimeSeriesReference::destroy() noexcept
    {
        switch (kind_)
        {
            case Kind::PEERED:
                std::destroy_at(&storage_.target);
                break;
            case Kind::NON_PEERED:
                std::destroy_at(&storage_.items);
                break;
            case Kind::EMPTY:
                break;
        }
        kind_ = Kind::EMPTY;
        target_schema_ = nullptr;
    }

    void TimeSeriesReference::copy_from(const TimeSeriesReference &other)
    {
        target_schema_ = other.target_schema_;
        switch (other.kind_)
        {
            case Kind::PEERED:
                std::construct_at(&storage_.target, other.storage_.target);
                kind_ = Kind::PEERED;
                break;
            case Kind::NON_PEERED:
                std::construct_at(&storage_.items, other.storage_.items);
                kind_ = Kind::NON_PEERED;
                break;
            case Kind::EMPTY:
                kind_ = Kind::EMPTY;
                break;
        }
    }

    void TimeSeriesReference::move_from(TimeSeriesReference &&other) noexcept
    {
        target_schema_ = other.target_schema_;
        switch (other.kind_)
        {
            case Kind::PEERED:
                std::construct_at(&storage_.target, std::move(other.storage_.target));
                kind_ = Kind::PEERED;
                break;
            case Kind::NON_PEERED:
                std::construct_at(&storage_.items, std::move(other.storage_.items));
                kind_ = Kind::NON_PEERED;
                break;
            case Kind::EMPTY:
                kind_ = Kind::EMPTY;
                break;
        }
        other.destroy();
    }

    TimeSeriesReference TimeSeriesReference::empty(const TSValueTypeMetaData *target_schema) noexcept
    {
        return TimeSeriesReference{target_schema};
    }

    TimeSeriesReference TimeSeriesReference::peered(TSOutputHandle target)
    {
        return TimeSeriesReference{target};
    }

    TimeSeriesReference TimeSeriesReference::peered(const TSOutputView &target)
    {
        return TimeSeriesReference{target};
    }

    TimeSeriesReference TimeSeriesReference::peered_as(const TSValueTypeMetaData *target_schema,
                                                       TSOutputHandle target)
    {
        TimeSeriesReference result{std::move(target)};
        result.target_schema_ = target_schema;
        return result;
    }

    TimeSeriesReference TimeSeriesReference::non_peered(const TSValueTypeMetaData       *target_schema,
                                                        std::vector<TimeSeriesReference> items)
    {
        return TimeSeriesReference{target_schema, std::move(items)};
    }

    bool TimeSeriesReference::has_output() const noexcept
    {
        return kind_ == Kind::PEERED && storage_.target && storage_.target->designates();
    }

    bool TimeSeriesReference::is_valid(DateTime evaluation_time) const
    {
        switch (kind_)
        {
            case Kind::EMPTY: return false;
            case Kind::PEERED: return has_output() && storage_.target->target.view(evaluation_time).valid();
            case Kind::NON_PEERED:
                // A designated non-peered composite is valid while some child
                // is valid (runtime spec time_series.md "Common state", TS-9):
                // ask each leaf at the requested time, not whether it is set.
                return std::ranges::any_of(storage_.items, [evaluation_time](const TimeSeriesReference &item) {
                    return item.is_valid(evaluation_time);
                });
        }
        return false;
    }

    const TSOutputHandle &TimeSeriesReference::target_output() const
    {
        if (!has_output())
        {
            throw std::logic_error("TimeSeriesReference::target_output() requires a PEERED reference with output");
        }
        return storage_.target->target;
    }

    const std::vector<TimeSeriesReference> &TimeSeriesReference::items() const
    {
        if (kind_ != Kind::NON_PEERED)
        {
            throw std::logic_error("TimeSeriesReference::items() requires a NON_PEERED reference");
        }
        return storage_.items;
    }

    const TimeSeriesReference &TimeSeriesReference::operator[](size_t index) const
    {
        if (kind_ != Kind::NON_PEERED)
        {
            throw std::logic_error("TimeSeriesReference::operator[] requires a NON_PEERED reference");
        }
        if (index >= storage_.items.size())
        {
            throw std::out_of_range("TimeSeriesReference::operator[] index out of range");
        }
        return storage_.items[index];
    }

    TimeSeriesReference TimeSeriesReference::with_target_schema_unchecked(
        const TSValueTypeMetaData *target_schema) const
    {
        TimeSeriesReference result{*this};
        result.target_schema_ = target_schema;
        return result;
    }

    TimeSeriesReference TimeSeriesReference::with_fields_paired_by_name(const TSValueTypeMetaData *declared,
                                                                        DateTime evaluation_time) const
    {
        while (declared != nullptr && declared->kind == TSTypeKind::REF) { declared = declared->referenced_ts(); }
        if (declared == nullptr) { return *this; }

        if (is_empty()) { return target_schema_ != nullptr ? *this : empty(declared); }
        if (is_peered())
        {
            // The peer's own type decides: a relabelled reference still names
            // storage in the peer's field order.
            const TSOutputHandle &target = target_output();
            if (!time_series_reorders_bundle_fields(target.schema(), declared)) { return *this; }
            const auto *values = TypeRegistry::instance().dereference(declared);
            auto result = peered(target.view(evaluation_time).binding_for(*values));
            result.storage_.target->source = storage_.target;
            return result;
        }
        if (!is_non_peered()) { return *this; }

        const auto *source = target_schema_;
        while (source != nullptr && source->kind == TSTypeKind::REF) { source = source->referenced_ts(); }
        if (source == nullptr || source->kind != declared->kind) { return *this; }

        const auto &children = storage_.items;
        std::vector<TimeSeriesReference> paired;
        paired.reserve(children.size());
        bool reordered = false;
        if (declared->kind == TSTypeKind::TSB)
        {
            const bool same_size =
                source->field_count() == children.size() && declared->field_count() == children.size();
            if (!same_size && !time_series_reorders_bundle_fields(source, declared)) { return *this; }
            const bool complete = same_size && detail::pair_fields_by_name(
                declared->field_count(), [&](std::size_t i) { return detail::tsb_field_name(*declared, i); },
                source->field_count(), [&](std::size_t i) { return detail::tsb_field_name(*source, i); },
                [&](std::size_t index, std::size_t other) {
                    reordered = reordered || index != other;
                    paired.push_back(children[other].with_fields_paired_by_name(
                        declared->fields()[index].type, evaluation_time));
                    return true;
                });
            if (!complete)
            {
                throw std::invalid_argument("reference to '" + std::string{source->name()} +
                                            "' does not have the fields of '" + std::string{declared->name()} + "'");
            }
        }
        else if (declared->kind == TSTypeKind::TSL)
        {
            for (const auto &child : children)
            {
                paired.push_back(child.with_fields_paired_by_name(declared->element_ts(), evaluation_time));
            }
        }
        else { return *this; }
        return !reordered && paired == children ? *this : non_peered(declared, std::move(paired));
    }

    bool TimeSeriesReference::release_expired_peers() noexcept
    {
        if (kind_ == Kind::PEERED && !has_output())
        {
            const auto *target_schema = target_schema_;
            destroy();
            target_schema_ = target_schema;
            return true;
        }
        bool released = false;
        if (kind_ == Kind::NON_PEERED)
        {
            for (auto &item : storage_.items) { released = item.release_expired_peers() || released; }
        }
        return released;
    }

    bool TimeSeriesReference::holds_expired_peer() const noexcept
    {
        if (kind_ == Kind::PEERED) { return !has_output(); }
        return kind_ == Kind::NON_PEERED &&
               std::ranges::any_of(storage_.items, [](const auto &item) { return item.holds_expired_peer(); });
    }

    bool TimeSeriesReference::repeats(const TimeSeriesReference &written) const noexcept
    {
        return *this == written && !holds_expired_peer();
    }

    bool TimeSeriesReference::operator==(const TimeSeriesReference &other) const noexcept
    {
        if (target_schema_ != other.target_schema_) { return false; }
        const auto designation_kind = kind();
        if (designation_kind != other.kind()) { return false; }
        if (designation_kind == Kind::PEERED) { return storage_.target->target.same_as(other.storage_.target->target); }
        if (designation_kind == Kind::NON_PEERED) { return storage_.items == other.storage_.items; }
        return true;
    }

    std::size_t TimeSeriesReference::hash() const noexcept
    {
        const auto designation_kind = kind();
        std::size_t seed = static_cast<std::size_t>(designation_kind);
        seed = hash_combine(seed, std::hash<const void *>{}(static_cast<const void *>(target_schema_)));
        if (designation_kind == Kind::PEERED) { seed = hash_combine(seed, hash_output_handle(storage_.target->target)); }
        if (designation_kind == Kind::NON_PEERED)
        {
            for (const auto &item : storage_.items) { seed = hash_combine(seed, item.hash()); }
        }
        return seed;
    }

    std::string TimeSeriesReference::to_string() const
    {
        switch (kind_)
        {
            case Kind::EMPTY:  return "TimeSeriesReference{empty}";
            case Kind::PEERED: return "TimeSeriesReference{peered}";
            case Kind::NON_PEERED:
            {
                std::ostringstream out;
                out << "TimeSeriesReference{[";
                for (size_t i = 0; i < storage_.items.size(); ++i)
                {
                    if (i != 0) { out << ", "; }
                    out << storage_.items[i].to_string();
                }
                out << "]}";
                return out.str();
            }
        }
        return "TimeSeriesReference{?}";
    }

    const TimeSeriesReference &TimeSeriesReference::empty_reference() noexcept
    {
        static const TimeSeriesReference empty{};
        return empty;
    }
}  // namespace hgraph
