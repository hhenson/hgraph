// hgraph#2062: projected access through a target-link alias is non-owning.
//
// A peered collection input is a target-link alias over the producer's output
// storage. The child memory it projects belongs to the producer, so the
// producer's own TSParentLink (its container) is the only route modification
// propagation may use. These tests pin the parent identity and the
// propagation through the indexed (TSL) and dictionary (TSD) projections, for
// read-only and mutable access, and across unbind, rebind and destruction of
// the consumer. A peered collection terminal exposes its raw alias only while
// unbound (see alias_field), so the tests take the alias first and keep it.

#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/ts_data/base_view.h>
#include <hgraph/types/time_series/ts_data/dict_view.h>
#include <hgraph/types/time_series/ts_data/indexed_view.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_input/target_link.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>

#include <cstdint>
#include <memory>

namespace
{
    using namespace hgraph;

    struct ParentIdentity
    {
        const void *data{nullptr};
        std::size_t child_id{TS_DATA_NO_CHILD_ID};
        bool        ts_data_parent{false};

        bool operator==(const ParentIdentity &) const = default;
    };

    [[nodiscard]] ParentIdentity parent_identity(const TSDataView &child)
    {
        const auto &link = child.tracking().parent;
        return ParentIdentity{link.parent_data(), link.child_id, link.has_ts_data_parent()};
    }

    void write_int(const TSDataView &child, std::int32_t value, DateTime time)
    {
        Value wrapped{value};
        auto  mutation = child.begin_mutation(time);
        REQUIRE(mutation.copy_value_from(wrapped.view()));
    }

    [[nodiscard]] DateTime tick(int n) { return MIN_ST + TimeDelta{n}; }

    // The input is a non-peered bundle with one peered ``items`` terminal, so
    // the field's data position is the raw target-link alias while the
    // terminal is unbound (a bound peered terminal resolves straight through
    // to its producer). Tests take the alias before binding and keep it: its
    // ops and memory are stable across bind, unbind and rebind.
    [[nodiscard]] TSEndpointSchema items_schema(const TSValueTypeMetaData *root, const TSValueTypeMetaData *items)
    {
        return TSEndpointSchema::non_peered(root, {TSEndpointSchema::peered(items)});
    }

    void bind_field(TSInput &input, DateTime time, const TSOutputView &output)
    {
        auto root   = input.view(nullptr, time);
        auto bundle = root.as_bundle();
        auto items  = bundle.field("items");
        items.bind_output(output);
    }

    void unbind_field(TSInput &input, DateTime time)
    {
        auto root   = input.view(nullptr, time);
        auto bundle = root.as_bundle();
        auto items  = bundle.field("items");
        items.unbind_output();
    }

    [[nodiscard]] TSDataView alias_field(TSInput &input, DateTime time)
    {
        auto root   = input.view(nullptr, time);
        auto bundle = root.as_bundle();
        auto items  = bundle.field("items");
        auto alias  = items.input_data_view();
        REQUIRE(alias.ops().is_target_link);
        return alias;
    }
}  // namespace

TEST_CASE("target-link indexed (dynamic list) projection leaves the producer child's parent in place", "[target-link][parent]")
{
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *list     = registry.tsl(ts_int);
    const auto *root     = registry.tsb("TargetLinkProjectionListRoot", {{"items", list}});

    TSOutput first{*list};
    TSOutput second{*list};
    auto     input = std::make_unique<TSInput>(
        TSInputBuilderFactory::checked_builder_for(*root, items_schema(root, list)));

    const auto t1 = tick(10);
    const auto t2 = tick(11);
    const auto t3 = tick(12);
    const auto t4 = tick(13);
    for (TSOutput *source : {&first, &second})
    {
        auto source_data = source->view(t1).data_view().borrowed_ref();
        const auto grown_0 = source_data.ensure_indexed_child_at(0, t1);
        const auto grown_1 = source_data.ensure_indexed_child_at(1, t1);
        write_int(grown_0, 1, t1);
        write_int(grown_1, 2, t1);
    }

    auto       first_data     = first.view(t1).data_view().borrowed_ref();
    auto       first_list     = first_data.as_list();
    auto       producer_child = first_list[1];
    const auto expected       = parent_identity(producer_child);
    REQUIRE(expected.ts_data_parent);
    REQUIRE(expected.data == first_data.data());
    REQUIRE(expected.child_id == 1);

    // Take the alias while unbound and keep it; see alias_field.
    auto alias_data = alias_field(*input, t1);
    bind_field(*input, t1, first.view(t1));

    SECTION("read-only projection")
    {
        auto alias_list  = alias_data.as_list();
        auto alias_child = alias_list[1];
        REQUIRE(alias_child.data() == producer_child.data());
        CHECK(parent_identity(producer_child) == expected);
    }

    SECTION("mutable projection propagates through the producer container")
    {
        auto alias_list = alias_data.as_list();
        auto child      = alias_list[1];
        REQUIRE(child.data() == producer_child.data());
        CHECK(parent_identity(producer_child) == expected);

        write_int(child, 20, t2);
        CHECK(parent_identity(producer_child) == expected);
        CHECK(first_data.tracking().last_modified_time == t2);

        auto observer_top    = input->view(nullptr, t2);
        auto observer_bundle = observer_top.as_bundle();
        auto observer_root   = observer_bundle.field("items");
        auto observer_list = observer_root.as_list();
        auto observed      = observer_list[1];
        CHECK(observed.modified());
        CHECK(observed.value().checked_as<std::int32_t>() == 20);
    }

    SECTION("unbind then rebind to another producer")
    {
        {
            auto alias_list = alias_data.as_list();
            auto child      = alias_list[1];
            REQUIRE(child.data() == producer_child.data());
        }
        unbind_field(*input, t2);
        CHECK(parent_identity(producer_child) == expected);

        auto       second_data  = second.view(t2).data_view().borrowed_ref();
        auto       second_list  = second_data.as_list();
        auto       second_child = second_list[1];
        const auto second_id    = parent_identity(second_child);
        REQUIRE(second_id.data == second_data.data());

        bind_field(*input, t2, second.view(t2));
        {
            auto &rebound_alias = alias_data;
            auto alias_list    = rebound_alias.as_list();
            auto child         = alias_list[1];
            REQUIRE(child.data() == second_child.data());
            write_int(child, 200, t3);
        }
        CHECK(parent_identity(second_child) == second_id);
        CHECK(parent_identity(producer_child) == expected);
        CHECK(second_data.tracking().last_modified_time == t3);
        // The first producer did not see the write made through the rebound alias.
        CHECK(first_data.tracking().last_modified_time == t1);
    }

    SECTION("the producer outlives a destroyed consumer")
    {
        {
            auto alias_list = alias_data.as_list();
            auto child      = alias_list[1];
            REQUIRE(child.data() == producer_child.data());
        }
        input.reset();

        // A child re-parented onto the destroyed alias would bubble through
        // freed storage here.
        CHECK(parent_identity(producer_child) == expected);
        write_int(producer_child, 30, t4);
        CHECK(first_data.tracking().last_modified_time == t4);
    }
}

TEST_CASE("target-link dictionary projection leaves the producer child's parent in place", "[target-link][parent]")
{
    auto       &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<std::int32_t>("int32");
    const auto *ts_int   = registry.ts(int_meta);
    const auto *dict     = registry.tsd(int_meta, ts_int);
    const auto *root     = registry.tsb("TargetLinkProjectionDictRoot", {{"items", dict}});

    TSOutput first{*dict};
    TSOutput second{*dict};
    auto     input = std::make_unique<TSInput>(
        TSInputBuilderFactory::checked_builder_for(*root, items_schema(root, dict)));

    const auto t1 = tick(20);
    const auto t2 = tick(21);
    const auto t3 = tick(22);
    const auto t4 = tick(23);
    Value      key{std::int32_t{7}};
    Value      initial{std::int32_t{1}};
    for (TSOutput *source : {&first, &second})
    {
        auto source_data = source->view(t1).data_view().borrowed_ref();
        auto source_dict = source_data.as_dict();
        auto mutation    = source_dict.begin_mutation(t1);
        mutation.set(key.view(), initial.view());
    }

    auto first_data = first.view(t1).data_view().borrowed_ref();
    auto first_dict = first_data.as_dict();
    auto producer_child = first_dict.at(key.view());
    REQUIRE(producer_child.valid());
    const auto expected = parent_identity(producer_child);
    REQUIRE(expected.ts_data_parent);
    REQUIRE(expected.data == first_data.data());

    auto alias_data = alias_field(*input, t1);
    bind_field(*input, t1, first.view(t1));

    SECTION("read-only projection by key and by slot")
    {
        auto alias_dict = alias_data.as_dict();

        auto by_key = alias_dict.at(key.view());
        REQUIRE(by_key.data() == producer_child.data());
        CHECK(parent_identity(producer_child) == expected);

        const auto slot = alias_dict.find_slot(key.view());
        REQUIRE(slot != TS_DATA_NO_CHILD_ID);
        auto by_slot = alias_dict.at_slot(slot);
        REQUIRE(by_slot.data() == producer_child.data());
        CHECK(parent_identity(producer_child) == expected);
    }

    SECTION("mutable projection propagates through the producer container")
    {
        auto alias_dict = alias_data.as_dict();
        auto child      = alias_dict.at(key.view());
        REQUIRE(child.data() == producer_child.data());

        write_int(child, 20, t2);
        CHECK(parent_identity(producer_child) == expected);
        CHECK(first_data.tracking().last_modified_time == t2);

        auto observer_top    = input->view(nullptr, t2);
        auto observer_bundle = observer_top.as_bundle();
        auto observer_root   = observer_bundle.field("items");
        auto observer_dict = observer_root.as_dict();
        auto observed      = observer_dict.at(key.view());
        CHECK(observed.modified());
        CHECK(observed.value().checked_as<std::int32_t>() == 20);
    }

    SECTION("unbind then rebind to another producer")
    {
        {
            auto alias_dict = alias_data.as_dict();
            REQUIRE(alias_dict.at(key.view()).data() == producer_child.data());
        }
        unbind_field(*input, t2);
        CHECK(parent_identity(producer_child) == expected);

        auto       second_data  = second.view(t2).data_view().borrowed_ref();
        auto       second_dict  = second_data.as_dict();
        auto       second_child = second_dict.at(key.view());
        const auto second_id    = parent_identity(second_child);
        REQUIRE(second_id.data == second_data.data());

        bind_field(*input, t2, second.view(t2));
        {
            auto &rebound_alias = alias_data;
            auto alias_dict    = rebound_alias.as_dict();
            auto child         = alias_dict.at(key.view());
            REQUIRE(child.data() == second_child.data());
            write_int(child, 200, t3);
        }
        CHECK(parent_identity(second_child) == second_id);
        CHECK(parent_identity(producer_child) == expected);
        CHECK(second_data.tracking().last_modified_time == t3);
        CHECK(first_data.tracking().last_modified_time == t1);
    }

    SECTION("the producer outlives a destroyed consumer")
    {
        {
            auto alias_dict = alias_data.as_dict();
            REQUIRE(alias_dict.at(key.view()).data() == producer_child.data());
        }
        input.reset();

        CHECK(parent_identity(producer_child) == expected);
        write_int(producer_child, 30, t4);
        CHECK(first_data.tracking().last_modified_time == t4);
    }
}
