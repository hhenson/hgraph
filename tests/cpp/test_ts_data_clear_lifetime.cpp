// Clearing a dictionary slot in place records the clear against the slot's
// publication (hgraph#2220). Clear observers run under the write-path contract
// in Notifiable::notify (hgraph#2222): none may destroy or restructure the
// tree being cleared, so this file has no destroy-during-dispatch fixtures.

#include <hgraph/types/generated.h>
#include <hgraph/types/node_delta_builders.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/ts_output/apply_value.h>
#include <hgraph/types/type_resolution.h>

#include <catch2/catch_test_macros.hpp>

namespace
{
    using namespace hgraph;

    using N       = TS<Int>;
    using DynList = TSL<N>;

    Value key(Int value) { return Value{value}; }

    TEST_CASE("Clearing a vacant growing-list dictionary slot records only its dropped extent",
              "[ts-data][invalidate]")
    {
        TSOutput out{ts_type<TSD<Int, DynList>>()};
        apply_delta(out.view(MIN_ST), dict_delta<Int, DynList>({{7, dynamic_list_delta<N>({{0, 4}}, {}, 1)}}).view());
        const DateTime vacated = MIN_ST + MIN_TD;

        /** Clear ``position`` of the list at key 7, or the whole list when null. */
        const auto clear = [&](DateTime time, const std::size_t *position) {
            auto view  = out.view(time);
            auto dict  = view.as_dict();
            auto slot  = dict.at(key(7).view());
            if (position == nullptr) { return slot.begin_mutation(time).invalidate(); }
            auto items = slot.as_list();
            auto item  = items.at(*position);
            return item.begin_mutation(time).invalidate();
        };
        /** The dictionary's value-publication delta at key 7, beside the
            list's remaining extent. ``added`` / ``removed`` report the
            child's value, not key membership. */
        struct SlotState
        {
            bool        modified, removed, added;
            std::size_t size;
        };
        const auto state = [&](DateTime time) {
            auto view = out.view(time);
            auto dict = view.as_dict();
            const auto data = dict.data_view();
            const auto has_key = [](const auto &keys) {
                for (const auto &k : keys)
                {
                    if (k.equals(key(7).view())) { return true; }
                }
                return false;
            };
            auto list  = dict.at(key(7).view());
            auto items = list.as_list();
            return SlotState{dict.slot_modified(dict.find_slot(key(7).view())), has_key(data.removed_keys()),
                             has_key(data.added_keys()), items.size()};
        };

        const std::size_t first = 0;
        REQUIRE(clear(vacated, &first));
        {
            const auto vacant = state(vacated);
            REQUIRE(vacant.removed);
            REQUIRE(vacant.size == 1);
        }

        SECTION("in the cycle it became vacant")
        {
            REQUIRE(clear(vacated, nullptr));
            const auto cleared = state(vacated);
            CHECK(cleared.modified);
            CHECK(cleared.removed);
            CHECK_FALSE(cleared.added);
            CHECK(cleared.size == 0);
        }

        SECTION("in a later cycle")
        {
            const DateTime later = vacated + MIN_TD;
            REQUIRE(clear(later, nullptr));
            const auto cleared = state(later);
            CHECK(out.view(later).modified());
            CHECK(cleared.modified);
            CHECK_FALSE(cleared.removed);
            CHECK_FALSE(cleared.added);
            CHECK(cleared.size == 0);
        }
    }
}  // namespace
