// Membership edges of the native collections: an insert whose slot observer
// throws, keys that are unequal to themselves, a member that leaves and
// returns in one cycle, and the hash of an incremental delta.

#include <hgraph/lib/std/value_util.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/node_delta_builders.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_delta.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>
#include <hgraph/util/scope.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <algorithm>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace
{
    using namespace hgraph;
    using testing::none;
    using testing::values;

    using Quote = TSB<"MembershipQuote", Field<"bid", TS<Int>>, Field<"ask", TS<Int>>>;

    using KeyRecord = Bundle<"MembershipKeyRecord", Field<"id", Int>>;

    [[nodiscard]] DateTime at(int step) { return MIN_ST + step * MIN_TD; }

    [[nodiscard]] Value nan_key() { return Value{std::numeric_limits<Float>::quiet_NaN()}; }

    [[nodiscard]] std::vector<Int> ints(const Range<ValueView> &range)
    {
        std::vector<Int> result;
        for (const auto &value : range) { result.push_back(value.checked_as<Int>()); }
        std::ranges::sort(result);
        return result;
    }

    // A data view of an endpoint outlives the view it is taken from.
    [[nodiscard]] TSDDataView dict_of(const TSDataView &view) { return view.as_dict(); }
    [[nodiscard]] TSSDataView set_of(const TSDataView &view) { return view.as_set(); }

    struct ThrowOnce final : SlotObserver
    {
        bool armed{false};
        void on_capacity(std::size_t, std::size_t) override {}
        void on_insert(std::size_t) override
        {
            if (std::exchange(armed, false)) { throw std::runtime_error("injected insert observer failure"); }
        }
        void on_remove(std::size_t) override {}
        void on_erase(std::size_t) override {}
        void on_clear() override {}
    };

    struct KeyObserver final : Notifiable
    {
        std::vector<DateTime> times{};
        bool                  armed{false};
        void                  notify(DateTime time) override
        {
            times.push_back(time);
            if (std::exchange(armed, false)) { throw std::runtime_error("injected key observer failure"); }
        }
    };

    void set_entry(TSOutput &out, DateTime time, Int key, Int value)
    {
        auto view = out.view(time);
        view.as_dict().begin_mutation(time).set(Value{key}.view(), Value{value}.view());
    }
}

TEST_CASE("a dictionary key whose slot observer throws is published once", "[membership][interrupted-insert]")
{
    const Value second{Int{2}};
    const bool  move = GENERATE(false, true);
    CAPTURE(move);
    TSOutput  source{ts_type<TSD<Int, TS<Int>>>()};
    ThrowOnce observer;
    auto      keys = dict_of(source.data_view()).key_set();
    keys.subscribe_slot_observer(&observer);
    auto detach = make_scope_exit([&] { keys.unsubscribe_slot_observer(&observer); });
    KeyObserver watcher;
    keys.base().subscribe_key(second.view(), &watcher);
    auto unwatch = make_scope_exit([&] { keys.base().unsubscribe_key(second.view(), &watcher); });

    set_entry(source, at(0), 1, 10);
    observer.armed = true;
    {
        auto view     = source.view(at(0));
        auto mutation = view.as_dict().begin_mutation(at(0));
        if (move)
        {
            Value moved = stdlib::make_map<Int, Int>({{1, 10}, {2, 20}});
            REQUIRE_THROWS_AS(mutation.move_value_from(moved.view()), std::runtime_error);
        }
        else { REQUIRE_THROWS_AS(mutation.at(second.view()), std::runtime_error); }
        auto child = mutation.at(second.view());
        REQUIRE(child.begin_mutation(at(0)).copy_value_from(Value{Int{20}}.view()));
    }
    const auto dict = dict_of(source.data_view());
    CHECK(dict.contains(second.view()));
    CHECK(ints(dict.key_set().added()) == std::vector<Int>{1, 2});
    CHECK(dict.at(second.view()).value().checked_as<Int>() == 20);
    CHECK(watcher.times == std::vector<DateTime>{at(0)});
}

TEST_CASE("an interrupted insert that is not retried still publishes its key", "[membership][interrupted-insert]")
{
    TSOutput source{ts_type<TSD<Int, TS<Int>>>()};
    set_entry(source, at(0), 1, 10);
    ThrowOnce observer;
    auto      keys = dict_of(source.data_view()).key_set();
    keys.subscribe_slot_observer(&observer);
    auto        detach = make_scope_exit([&] { keys.unsubscribe_slot_observer(&observer); });
    KeyObserver whole;
    source.data_view().subscribe(&whole);
    auto unwatch = make_scope_exit([&] { source.data_view().unsubscribe(&whole); });

    observer.armed = true;
    {
        auto view = source.view(at(1));
        REQUIRE_THROWS_AS(view.as_dict().begin_mutation(at(1)).at(Value{Int{2}}.view()), std::runtime_error);
    }
    CHECK(source.view(at(1)).modified());
    CHECK(keys.base().last_modified_time() == at(1));
    CHECK(ints(keys.added()) == std::vector<Int>{2});
    CHECK(whole.times == std::vector<DateTime>{at(1)});
}

TEST_CASE("a set member whose slot observer throws is published once", "[membership][interrupted-insert]")
{
    TSOutput source{ts_type<TSS<Int>>()};
    {
        auto view = source.view(at(0));
        REQUIRE(view.as_set().begin_mutation(at(0)).add(Value{Int{1}}.view()));
    }
    ThrowOnce observer;
    auto      set = set_of(source.data_view());
    set.subscribe_slot_observer(&observer);
    auto detach = make_scope_exit([&] { set.unsubscribe_slot_observer(&observer); });
    observer.armed = true;
    {
        auto view     = source.view(at(1));
        auto mutation = view.as_set().begin_mutation(at(1));
        REQUIRE_THROWS_AS(mutation.add(Value{Int{2}}.view()), std::runtime_error);
        CHECK_FALSE(mutation.add(Value{Int{2}}.view()));
    }
    CHECK(source.view(at(1)).modified());
    CHECK(ints(set.values()) == std::vector<Int>{1, 2});
    CHECK(ints(set.added()) == std::vector<Int>{2});
}

TEST_CASE("a key observer that throws does not hide the key from the others", "[membership][interrupted-insert]")
{
    TSOutput    source{ts_type<TSD<Int, TS<Int>>>()};
    auto        keys = dict_of(source.data_view()).key_set();
    const Value key{Int{2}};
    KeyObserver first, second;
    first.armed = true;
    keys.base().subscribe_key(key.view(), &first);
    keys.base().subscribe_key(key.view(), &second);
    auto detach = make_scope_exit([&] {
        keys.base().unsubscribe_key(key.view(), &first);
        keys.base().unsubscribe_key(key.view(), &second);
    });
    {
        auto view     = source.view(at(0));
        auto mutation = view.as_dict().begin_mutation(at(0));
        REQUIRE_THROWS_AS(mutation.at(key.view()), std::runtime_error);
        REQUIRE(mutation.at(key.view()).begin_mutation(at(0)).copy_value_from(Value{Int{20}}.view()));
    }
    CHECK(first.times == std::vector<DateTime>{at(0)});
    CHECK(second.times == std::vector<DateTime>{at(0)});
    CHECK(ints(keys.added()) == std::vector<Int>{2});
    CHECK(keys.base().last_modified_time() == at(0));
}

TEST_CASE("a reference proxy builds a key whose source insert was interrupted",
          "[membership][interrupted-insert][proxy]")
{
    const auto *plain = ts_type<TSD<Int, TS<Int>>>();
    const auto *refs  = ts_type<TSD<Int, REF<TS<Int>>>>();
    const bool  retry = GENERATE(true, false);
    CAPTURE(retry);
    TSOutput source{plain};
    TSOutput references{TSEndpointSchema::peered(refs)};
    TSOutput result{TSEndpointSchema::peered(plain)};
    references.view(MIN_DT).bind_forwarding_target(source.view(MIN_DT));
    result.view(MIN_DT).bind_forwarding_target(references.view(MIN_DT));
    ThrowOnce observer;
    auto      keys = dict_of(source.data_view()).key_set();
    keys.subscribe_slot_observer(&observer);
    auto        detach = make_scope_exit([&] { keys.unsubscribe_slot_observer(&observer); });
    const Value second{Int{2}};

    set_entry(source, at(0), 1, 10);
    observer.armed = true;
    {
        auto view     = source.view(at(0));
        auto mutation = view.as_dict().begin_mutation(at(0));
        REQUIRE_THROWS_AS(mutation.at(second.view()), std::runtime_error);
        if (retry) { REQUIRE(mutation.at(second.view()).begin_mutation(at(0)).copy_value_from(Value{Int{20}}.view())); }
    }
    if (!retry) { set_entry(source, at(1), 1, 11); }
    const auto now    = retry ? at(0) : at(1);
    auto       middle = references.view(now);
    auto       output = result.view(now);
    auto       middle_dict = middle.as_dict();
    auto       output_dict = output.as_dict();
    REQUIRE(middle_dict.contains(second.view()));
    REQUIRE(output_dict.contains(second.view()));
    auto child = output_dict.at(second.view());
    CHECK(child.valid() == retry);
    if (retry)
    {
        CHECK(child.value().checked_as<Int>() == 20);
        CHECK(child.last_modified_time() == at(0));
        CHECK(middle_dict.at(second.view()).last_modified_time() == at(0));
    }
}

TEST_CASE("clearing or replacing a collection drops a NaN member", "[membership][nan]")
{
    const Value nan = nan_key();
    const Value one{Float{1.0}};
    const bool  forwarded = GENERATE(false, true);
    CAPTURE(forwarded);
    const auto run = [&](const TSValueTypeMetaData *schema, const auto &fill, const auto &write, std::size_t left) {
        TSOutput producer{schema};
        TSOutput relay{TSEndpointSchema::peered(schema)};
        relay.view(at(0)).bind_forwarding_target(producer.view(at(0)));
        auto &out = forwarded ? relay : producer;
        fill(out.view(at(0)));
        write(out.view(at(1)));
        const auto data = producer.data_view();
        const auto data_keys = schema->kind == TSTypeKind::TSD ? dict_of(data).key_set() : set_of(data);
        CHECK(data_keys.size() == left);
        CHECK(std::ranges::distance(data_keys.removed()) == 1);
        CHECK(producer.view(at(1)).modified());
        CHECK(out.view(at(1)).modified());
    };
    const auto *dict = ts_type<TSD<Float, TS<Int>>>();
    const auto *set  = ts_type<TSS<Float>>();
    const auto  fill_dict = [&](TSOutputView view) {
        view.as_dict().begin_mutation(at(0)).set(nan.view(), Value{Int{5}}.view());
    };
    const auto fill_set = [&](TSOutputView view) { REQUIRE(view.as_set().begin_mutation(at(0)).add(nan.view())); };
    const auto map_of_one = [&] {
        TSOutput other{dict};
        auto     view = other.view(at(0));
        view.as_dict().begin_mutation(at(0)).set(one.view(), Value{Int{6}}.view());
        return Value{other.data_view().value()};
    };

    SECTION("dictionary clear")
    {
        run(dict, fill_dict, [&](TSOutputView view) { view.as_dict().begin_mutation(at(1)).clear(); }, 0);
    }
    SECTION("dictionary clear with a live reference")
    {
        const auto *refs = ts_type<TSD<Float, REF<TS<Int>>>>();
        TSOutput target{ts_type<TS<Int>>()};
        REQUIRE(target.view(at(0)).begin_mutation(at(0)).copy_value_from(Value{Int{5}}.view()));
        const Value reference{TimeSeriesReference{target.view(at(0))}};
        run(refs,
            [&](TSOutputView view) {
                view.as_dict().begin_mutation(at(0)).set(nan.view(), reference.view());
                REQUIRE(view.as_dict().size() == 1);
            },
            [&](TSOutputView view) { view.as_dict().begin_mutation(at(1)).clear(); }, 0);
    }
    SECTION("dictionary copy")
    {
        const Value replacement = map_of_one();
        run(dict, fill_dict,
            [&](TSOutputView view) {
                REQUIRE(view.as_dict().begin_mutation(at(1)).copy_value_from(replacement.view()));
            },
            1);
    }
    SECTION("dictionary move")
    {
        // A link has no move of a whole dictionary.
        if (forwarded) { return; }
        Value replacement = map_of_one();
        run(dict, fill_dict,
            [&](TSOutputView view) {
                REQUIRE(view.as_dict().begin_mutation(at(1)).move_value_from(replacement.view()));
            },
            1);
    }
    SECTION("set clear")
    {
        run(set, fill_set, [&](TSOutputView view) { view.as_set().begin_mutation(at(1)).clear(); }, 0);
    }
}

TEST_CASE("a path kept by slot reads and releases what its slot holds after a retarget", "[membership][nan]")
{
    const Value nan = nan_key();
    const Value seven{Float{7.0}}, eight{Float{8.0}};

    SECTION("the sampled delta of a held path is the one of the key now in the slot")
    {
        const auto *schema   = ts_type<TSD<Float, UnNamedTSB<Field<"window", TSW<Int, 2, 1>>, Field<"last", TS<Int>>>>>();
        const auto  endpoint = TSEndpointSchema::peered(schema);
        const auto  push     = [](TSOutput &out, DateTime time, const Value &key, Int value) {
            auto view  = out.view(time);
            auto child = view.as_dict().begin_mutation(time).at(key.view());
            auto window = child.indexed_child_at(0);
            window.as_window().begin_mutation(time).push(Value{value}.view());
            REQUIRE(child.indexed_child_at(1).begin_mutation(time).copy_value_from(Value{value}.view()));
        };
        TSOutput first{schema}, second{schema}, relay{endpoint};
        push(first, at(0), nan, 1);
        push(second, at(0), seven, 7);
        relay.view(at(0)).bind_forwarding_target(first.view(at(0)));
        KeyObserver recorder;
        TSInput     input{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
        input.view().bind_output(relay.view(at(0)));
        auto root    = input.view(&recorder, at(0));
        auto entries = root.as_dict();
        auto held    = entries.at_slot(0);
        held.make_active();
        relay.view(at(1)).bind_forwarding_target_sampled(second.view(at(1)));
        auto        later         = input.view(&recorder, at(1));
        auto        later_entries = later.as_dict();
        const Value expected{later_entries.at(seven.view()).delta_value()};
        const Value actual{held.borrowed_ref(at(1)).delta_value()};
        CHECK(expected.has_value());
        CHECK(actual.equals(expected));
    }

    SECTION("a path kept by slot is released without a view of it")
    {
        const auto *schema   = ts_type<TSD<Float, TS<Int>>>();
        const auto  endpoint = TSEndpointSchema::peered(schema);
        const auto  put      = [](TSOutput &out, DateTime time, const Value &key, Int value) {
            auto view = out.view(time);
            view.as_dict().begin_mutation(time).set(key.view(), Value{value}.view());
        };
        TSOutput first{schema}, second{schema};
        put(first, at(0), nan, 1);
        put(first, at(0), seven, 70);
        put(second, at(0), seven, 71);
        put(second, at(0), eight, 80);
        KeyObserver recorder;
        TSInput     input{TSInputBuilderFactory::checked_builder_for(*schema, endpoint)};
        input.view().bind_output(first.view(at(0)));
        const auto entry = [&](int step) {
            auto root    = input.view(&recorder, at(step));
            auto entries = root.as_dict();
            return entries.at_slot(0);
        };
        entry(0).make_active();
        input.view(&recorder, at(1)).bind_output(second.view(at(1)));
        entry(1).make_active();
        recorder.times.clear();

        // The ordinary key's own path stays active: the two are independent.
        {
            auto root = input.view(&recorder, at(1));
            root.as_dict().make_passive_at_slot(0);
        }
        CHECK(entry(1).active());
        put(second, at(2), seven, 72);
        CHECK(recorder.times == std::vector<DateTime>{at(2)});

        entry(2).make_passive();
        recorder.times.clear();
        put(second, at(3), seven, 73);
        CHECK(recorder.times.empty());
    }
}

TEST_CASE("a member that leaves and returns in one cycle holds none of its old values", "[membership][return]")
{
    const auto seed = [](TSOutput &out, TSOutput &before, const Value &first) {
        apply_delta(out.view(at(0)), first.view());
        apply_delta(before.view(at(0)), first.view());
    };
    const auto round_trip = [](TSOutput &changed, TSOutput &before) {
        const Value delta{changed.view(at(1)).delta_value()};
        apply_delta(before.view(at(1)), delta.view());
        CHECK(Value{before.data_view().value()}.equals(Value{changed.data_view().value()}));
        return delta;
    };

    SECTION("a dictionary of bundles")
    {
        TSOutput out{ts_type<TSD<Int, Quote>>()}, before{ts_type<TSD<Int, Quote>>()};
        seed(out, before, dict_delta<Int, Quote>({{1, tsb_delta<Quote>(Int{1}, Int{2})}}));
        auto now = out.view(at(1));
        apply_delta(now, dict_delta<Int, Quote>({}, {1}).view());
        apply_delta(now, dict_delta<Int, Quote>({{1, tsb_delta<Quote>(Int{3}, std::nullopt)}}).view());
        auto dict   = now.as_dict();
        auto child  = dict.at(Value{Int{1}}.view());
        auto fields = child.as_bundle();
        CHECK(fields.at(0).value().checked_as<Int>() == 3);
        CHECK_FALSE(fields.at(1).valid());
        CHECK(fields.at(1).invalidated());
        // A bundle delta has no form for a field that lost its value yet
        // (hgraph#2232), so the entry names bid alone.
        CHECK(Value{now.delta_value()}.equals(
            dict_delta<Int, Quote>({{1, tsb_delta<Quote>(Int{3}, std::nullopt)}})));
    }
    SECTION("a dictionary of scalars")
    {
        TSOutput out{ts_type<TSD<Int, TS<Int>>>()}, before{ts_type<TSD<Int, TS<Int>>>()};
        seed(out, before, dict_delta<Int, TS<Int>>({{1, 1}, {2, 2}}));
        auto now           = out.view(at(1));
        apply_delta(now, dict_delta<Int, TS<Int>>({}, {1}).view());
        apply_delta(now, dict_delta<Int, TS<Int>>({{1, 3}}).view());
        const auto delta = round_trip(out, before);
        CHECK(delta.equals(dict_delta<Int, TS<Int>>({{1, 3}})));
    }
    SECTION("a list grown again with one position set")
    {
        TSOutput out{ts_type<TSL<TS<Int>>>()}, before{ts_type<TSL<TS<Int>>>()};
        seed(out, before, dynamic_list_delta<TS<Int>>({{0, 1}, {1, 2}, {2, 3}}, {}, 3));
        auto now = out.view(at(1));
        apply_delta(now, dynamic_list_delta<TS<Int>>({}, {}, 1).view());
        apply_delta(now, dynamic_list_delta<TS<Int>>({{2, 9}}, {}, 3).view());
        auto list = now.as_list();
        CHECK(list.at(0).value().checked_as<Int>() == 1);
        CHECK_FALSE(list.at(1).valid());
        CHECK(list.at(1).invalidated());
        CHECK(list.at(2).value().checked_as<Int>() == 9);
        round_trip(out, before);
    }
    SECTION("a list grown again with nothing set")
    {
        TSOutput out{ts_type<TSL<TS<Int>>>()}, before{ts_type<TSL<TS<Int>>>()};
        seed(out, before, dynamic_list_delta<TS<Int>>({{0, 11}, {1, 22}, {2, 33}, {3, 44}, {4, 55}}, {}, 5));
        auto now = out.view(at(1));
        apply_delta(now, dynamic_list_delta<TS<Int>>({}, {}, 3).view());
        apply_delta(now, dynamic_list_delta<TS<Int>>({}, {}, 4).view());
        auto list = now.as_list();
        CHECK(list.size() == 4);
        CHECK_FALSE(list.at(3).valid());
        round_trip(out, before);
    }
}

TEST_CASE("an incremental membership delta hashes like its detached copy", "[membership][hash]")
{
    const auto check = [](const ValueView &borrowed) {
        const Value detached{borrowed};
        REQUIRE(borrowed.equals(detached.view()));
        REQUIRE(detached.view().equals(borrowed));
        CHECK(borrowed.hash() == detached.hash());
    };
    SECTION("set, dictionary, dictionary key set and their key projections")
    {
        const auto keyed = [&]<typename Stored, typename Read>(const Value &plain) {
            const Value key{ValuePlanFactory::instance().type_for(scalar_descriptor<Stored>::value_meta()), plain.view()};
            TSOutput    set{ts_type<TSS<Stored>>()};
            auto        members = set.view(at(0));
            REQUIRE(members.as_set().begin_mutation(at(0)).add(key.view()));
            check(set.data_view().delta_value(at(0)));
            const auto projected_set = members.binding_for(*ts_type<TSS<Read>>());
            check(projected_set.data_view().delta_value(at(0)));

            TSOutput out{ts_type<TSD<Stored, TS<Int>>>()};
            auto     view = out.view(at(0));
            view.as_dict().begin_mutation(at(0)).set(key.view(), Value{Int{4}}.view());
            check(out.data_view().delta_value(at(0)));
            check(dict_of(out.data_view()).key_set().base().delta_value(at(0)));
            const auto projected = view.binding_for(*ts_type<TSD<Read, TS<Int>>>());
            check(projected.data_view().delta_value(at(0)));
            check(dict_of(projected.data_view()).key_set().base().delta_value(at(0)));
        };
        const Value one{Int{1}};
        keyed.operator()<Int, Int>(one);
        keyed.operator()<Int, Owned<Int>>(one);
        keyed.operator()<Owned<Int>, Int>(one);
        BundleBuilder builder{ValuePlanFactory::instance().type_for(scalar_descriptor<KeyRecord>::value_meta())};
        builder.set(0, one.view());
        const Value record = builder.build();
        keyed.operator()<Shared<KeyRecord>, KeyRecord>(record);
        keyed.operator()<Owned<KeyRecord>, Shared<KeyRecord>>(record);
    }
    SECTION("dictionary seen through references")
    {
        TSOutput source{ts_type<TSD<Int, TS<Int>>>()};
        TSOutput references{TSEndpointSchema::peered(ts_type<TSD<Int, REF<TS<Int>>>>())};
        TSOutput result{TSEndpointSchema::peered(ts_type<TSD<Int, TS<Int>>>())};
        references.view(at(0)).bind_forwarding_target(source.view(at(0)));
        result.view(at(0)).bind_forwarding_target(references.view(at(0)));
        set_entry(source, at(0), 1, 4);
        const auto seen = result.view(at(0));
        check(seen.delta_value());
    }
}

namespace
{
    using Items = TSD<Int, TS<Int>>;

    struct CancellingWriter
    {
        static constexpr auto name = "membership_cancelling_writer";
        static void           eval(In<"step", TS<Int>> step, Out<Items> out)
        {
            const auto pair = [&] {
                out.set(Int{9}, Int{90});
                REQUIRE(out.erase(Int{9}));
            };
            switch (step.value())
            {
                case 2: out.set(Int{1}, Int{12}); pair(); return;
                case 3: pair(); return;
                case 6: pair(); out.set(Int{2}, Int{20}); return;
                case 7: pair(); REQUIRE(out.erase(Int{2})); return;
                default: out.set(Int{1}, Int{10} + step.value()); return;
            }
        }
    };

    template <typename Read>
    struct MembershipWakes
    {
        static constexpr auto name = "membership_wakes";
        static void eval(In<"items", Read, InputActivity::Structural, InputValidity::Unchecked> items, Out<TS<Int>> out)
        {
            const auto keys = items.data_view().key_set();
            out.set(Int{std::ranges::distance(keys.added())} * 10 + Int{std::ranges::distance(keys.removed())});
        }
    };

    template <typename Read>
    struct MembershipWakesGraph
    {
        static constexpr auto name = "membership_wakes_graph";
        static Port<TS<Int>>  compose(Wiring &w, Port<TS<Int>> step)
        {
            return wire<MembershipWakes<Read>>(w, wire<CancellingWriter>(w, step));
        }
    };
}

TEST_CASE("a cancelled key does not wake the readers of a key set seen through a proxy", "[membership][proxy]")
{
    const auto steps    = values<Int>(1, 2, 3, 4, 5, 6, 7);
    const auto expected = values<Int>(10, none, none, none, none, 10, 1);
    CHECK_OUTPUT(testing::eval_node<MembershipWakesGraph<Items>>(steps), expected);
    CHECK_OUTPUT((testing::eval_node<MembershipWakesGraph<TSD<Int, REF<TS<Int>>>>>(steps)), expected);
}
