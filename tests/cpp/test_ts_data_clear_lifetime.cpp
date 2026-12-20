// Clearing a time series wakes its observers synchronously. One of them may
// erase the dictionary slot holding the cleared value, or destroy the root
// output; the clear must not touch the destroyed record afterwards
// (hgraph#2220). The native ASan lane reports any read of the freed record.

#include <hgraph/types/generated.h>
#include <hgraph/types/node_delta_builders.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series/ts_output/apply_value.h>
#include <hgraph/types/type_resolution.h>

#include <catch2/catch_test_macros.hpp>

#include <functional>
#include <memory>
#include <utility>

namespace
{
    using namespace hgraph;

    using N       = TS<Int>;
    using DynList = TSL<N>;

    /** Runs ``action`` on its first wake. Declared before the outputs it
        watches, so a surviving source can still invalidate it. */
    struct Destroyer final : Notifiable
    {
        void notify(DateTime) override
        {
            ++calls;
            if (action)
            {
                auto run = std::move(action);
                action   = nullptr;
                run();
            }
        }
        void source_invalidated(const TSDataTracking *) noexcept override { invalidated = true; }

        std::function<void()> action;
        int                   calls{0};
        bool                  invalidated{false};
    };

    const DateTime now = MIN_ST + MIN_TD;

    Value key(Int value) { return Value{value}; }

    /** Erase ``k`` from the root dictionary of ``out`` at ``time``. */
    void erase_key(TSOutput &out, Int k, DateTime time)
    {
        auto view = out.view(time);
        auto dict = view.as_dict();
        REQUIRE(dict.begin_mutation(time).erase(key(k).view()));
    }

    /** True when the root dictionary of ``out`` holds ``k``. */
    bool holds_key(TSOutput &out, Int k, DateTime time)
    {
        auto view = out.view(time);
        auto dict = view.as_dict();
        return dict.contains(key(k).view());
    }

    TEST_CASE("Clearing a value survives an observer that erases its dictionary slot",
              "[ts-data][invalidate][lifetime]")
    {
        Destroyer eraser;

        SECTION("the slot itself")
        {
            TSOutput out{ts_type<TSD<Int, N>>()};
            apply_delta(out.view(MIN_ST), dict_delta<Int, N>({{1, 1}}).view());
            apply_delta(out.view(now), dict_delta<Int, N>({{7, 5}}).view());
            auto view = out.view(now);
            auto dict = view.as_dict();
            auto slot = dict.at(key(7).view());
            eraser.action = [&] { erase_key(out, 7, now); };
            slot.subscribe(&eraser);

            REQUIRE(slot.begin_mutation(now).invalidate());

            CHECK(eraser.calls == 1);
            CHECK(eraser.invalidated);
            CHECK_FALSE(holds_key(out, 7, now));
            CHECK(holds_key(out, 1, now));
            // The key came and went this cycle: the dictionary must stay quiet.
            CHECK_FALSE(out.view(now).modified());
        }

        SECTION("an enclosing dictionary slot")
        {
            using Inner = TSD<Int, N>;
            TSOutput out{ts_type<TSD<Int, Inner>>()};
            apply_delta(out.view(MIN_ST), dict_delta<Int, Inner>({{1, dict_delta<Int, N>({{1, 1}})}}).view());
            apply_delta(out.view(now), dict_delta<Int, Inner>({{7, dict_delta<Int, N>({{2, 5}})}}).view());
            auto view  = out.view(now);
            auto dict  = view.as_dict();
            auto inner = dict.at(key(7).view());
            auto inner_dict = inner.as_dict();
            auto leaf  = inner_dict.at(key(2).view());
            eraser.action = [&] { erase_key(out, 7, now); };
            leaf.subscribe(&eraser);

            REQUIRE(leaf.begin_mutation(now).invalidate());

            CHECK(eraser.calls == 1);
            CHECK(eraser.invalidated);
            CHECK_FALSE(holds_key(out, 7, now));
            CHECK_FALSE(out.view(now).modified());
        }

        SECTION("an enclosing dictionary slot through a bundle")
        {
            using Holder = UnNamedTSB<Field<"v", N>, Field<"w", N>>;
            TSOutput out{ts_type<TSD<Int, Holder>>()};
            apply_delta(out.view(MIN_ST), dict_delta<Int, Holder>({{1, tsb_delta<Holder>(Int{1}, Int{1})}}).view());
            apply_delta(out.view(now), dict_delta<Int, Holder>({{7, tsb_delta<Holder>(Int{5}, Int{6})}}).view());
            auto view   = out.view(now);
            auto dict   = view.as_dict();
            auto holder = dict.at(key(7).view());
            auto fields = holder.as_bundle();
            auto field  = fields.at("v");
            eraser.action = [&] { erase_key(out, 7, now); };
            field.subscribe(&eraser);

            REQUIRE(field.begin_mutation(now).invalidate());

            CHECK(eraser.calls == 1);
            CHECK(eraser.invalidated);
            CHECK_FALSE(holds_key(out, 7, now));
            CHECK_FALSE(out.view(now).modified());
        }
    }

    TEST_CASE("Clearing a root output survives an observer that destroys it", "[ts-data][invalidate][lifetime]")
    {
        Destroyer destroyer;

        SECTION("a scalar root")
        {
            auto out = std::make_unique<TSOutput>(ts_type<N>());
            apply_delta(out->view(MIN_ST), Value{Int{5}}.view());
            auto view = out->view(now);
            view.subscribe(&destroyer);
            destroyer.action = [&] { out.reset(); };

            REQUIRE(view.begin_mutation(now).invalidate());

            CHECK(out == nullptr);
            CHECK(destroyer.calls == 1);
            CHECK(destroyer.invalidated);
        }

        SECTION("a dictionary root")
        {
            auto out = std::make_unique<TSOutput>(ts_type<TSD<Int, N>>());
            apply_delta(out->view(MIN_ST), dict_delta<Int, N>({{1, 1}, {2, 2}}).view());
            auto view = out->view(now);
            view.subscribe(&destroyer);
            destroyer.action = [&] { out.reset(); };

            REQUIRE(view.begin_mutation(now).invalidate());

            CHECK(out == nullptr);
            CHECK(destroyer.calls == 1);
            CHECK(destroyer.invalidated);
        }

        SECTION("a field observer, before the remaining fields clear")
        {
            using Holder = UnNamedTSB<Field<"a", N>, Field<"b", N>>;
            auto out = std::make_unique<TSOutput>(ts_type<Holder>());
            apply_delta(out->view(MIN_ST), tsb_delta<Holder>(Int{1}, Int{2}).view());
            auto view   = out->view(now);
            auto fields = view.as_bundle();
            auto first  = fields.at("a");
            first.subscribe(&destroyer);
            destroyer.action = [&] { out.reset(); };

            REQUIRE(view.begin_mutation(now).invalidate());

            CHECK(out == nullptr);
            CHECK(destroyer.calls == 1);
            CHECK(destroyer.invalidated);
        }
    }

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
