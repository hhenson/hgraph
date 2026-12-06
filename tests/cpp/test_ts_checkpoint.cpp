#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/time_series/ts_data/checkpoint.h>
#include <hgraph/types/time_series/ts_data/storage.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>
#include <hgraph/types/value/value_builder.h>

#include <catch2/catch_test_macros.hpp>

#include <cstdint>

namespace
{
    using namespace hgraph;

    struct CheckpointObserver final : Notifiable
    {
        std::size_t notifications{0};
        void notify(DateTime) override { ++notifications; }
    };

    const TSValueTypeMetaData *checkpoint_int_schema()
    {
        auto &registry = TypeRegistry::instance();
        return registry.ts(registry.register_scalar<std::int32_t>("int32"));
    }

    void assign(const TSDataView &view, std::int32_t value, DateTime time)
    {
        Value payload{value};
        auto mutation = view.begin_mutation(time);
        (void)mutation.copy_value_from(payload.view());
    }
}

TEST_CASE("TS checkpoint: atomic import preserves timestamps and never notifies", "[checkpoint]")
{
    const auto *schema = checkpoint_int_schema();
    TSOutput source{schema};
    TSOutput target{schema};
    CheckpointObserver observer;
    target.subscribe(&observer);
    const auto t1 = MIN_ST + TimeDelta{2};
    assign(source.data_view(), 42, t1);
    const auto image = capture_ts_checkpoint(source.data_view());
    const auto owned_copy = image;
    assign(source.data_view(), 99, t1 + TimeDelta{1});

    restore_ts_checkpoint(target.data_view(), owned_copy);
    CHECK(target.data_view().value().checked_as<std::int32_t>() == 42);
    CHECK(target.data_view().last_modified_time() == t1);
    CHECK_FALSE(target.data_view().modified(t1 + TimeDelta{1}));
    CHECK(observer.notifications == 0);
    assign(target.data_view(), 43, t1 + TimeDelta{1});
    CHECK(observer.notifications == 1);
    CHECK_THROWS_AS(restore_ts_checkpoint(target.data_view(), image), std::invalid_argument);
    target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: restoring an invalid scalar does not replay a clear", "[checkpoint][invalidation]")
{
    const auto *schema = checkpoint_int_schema();
    TSOutput source{schema}, fresh{schema}, previously_cleared{schema};
    const auto now = MIN_ST + MIN_TD;
    for (auto *output : {&source, &previously_cleared})
    {
        assign(output->data_view(), 42, MIN_ST);
        REQUIRE(output->view(now).begin_mutation(now).invalidate());
        REQUIRE(output->view(now).invalidated());
        REQUIRE_FALSE(output->view(now).modified());
    }

    const auto image = capture_ts_checkpoint(source.data_view());
    for (auto *target : {&fresh, &previously_cleared})
    {
        restore_ts_checkpoint(target->data_view(), image);
        CHECK_FALSE(target->view(now).valid());
        CHECK_FALSE(target->view(now).modified());
        CHECK_FALSE(target->view(now).invalidated());
    }
}

TEST_CASE("TS checkpoint: fixed structures retain partial validity and each child clock", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    const auto *list = registry.tsl(ts, 2);
    const auto *schema = registry.tsb("CheckpointPartialBundle", {{"early", ts}, {"late", list}, {"absent", ts}});
    TSOutput source{schema};
    TSOutput target{schema};
    const auto t1 = MIN_ST + TimeDelta{1};
    const auto t2 = t1 + TimeDelta{1};
    assign(source.data_view().indexed_child_at(0), 10, t1);
    assign(source.data_view().indexed_child_at(1).indexed_child_at(1), 20, t2);
    CheckpointObserver root_observer;
    CheckpointObserver child_observer;
    target.subscribe(&root_observer);
    auto child = target.data_view().indexed_child_at(0);
    child.subscribe(&child_observer);

    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    CHECK(target.data_view().last_modified_time() == t2);
    CHECK(child.last_modified_time() == t1);
    CHECK(child.value().checked_as<std::int32_t>() == 10);
    auto recovered_list = target.data_view().indexed_child_at(1);
    CHECK(recovered_list.last_modified_time() == t2);
    CHECK_FALSE(recovered_list.indexed_child_at(0).has_current_value());
    CHECK(recovered_list.indexed_child_at(1).value().checked_as<std::int32_t>() == 20);
    CHECK_FALSE(target.data_view().indexed_child_at(2).has_current_value());
    CHECK_FALSE(target.data_view().all_valid());
    // Whole-value projection must honor imported child validity as well.
    CHECK(target.data_view().value().as_indexed_view().at(0).has_value());
    CHECK_FALSE(target.data_view().value().as_indexed_view().at(2).has_value());
    CHECK(root_observer.notifications == 0);
    CHECK(child_observer.notifications == 0);
    child.unsubscribe(&child_observer);
    target.unsubscribe(&root_observer);
}

TEST_CASE("TS checkpoint: signal import retains its last tick without producing a new one", "[checkpoint]")
{
    const auto *schema = TypeRegistry::instance().signal();
    TSOutput source{schema};
    TSOutput target{schema};
    source.data_view().begin_mutation(MIN_ST).mark_modified();
    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    CHECK(target.data_view().has_current_value());
    CHECK(target.data_view().last_modified_time() == MIN_ST);
    CHECK_FALSE(target.data_view().modified(MIN_ST + TimeDelta{1}));
}

TEST_CASE("TS checkpoint: atomic polymorphic payload preserves its concrete leaf", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = checkpoint_int_schema()->value_schema;
    const auto *base = registry.bundle("tests.checkpoint", "Event", {{"id", integer}}, {}, true);
    const auto *leaf = registry.bundle("tests.checkpoint", "FilledEvent", {{"id", integer}, {"amount", integer}}, {base});
    const auto *schema = registry.ts(base);
    const auto realization = TypeRealizationSnapshot::capture(registry);
    TypeRealizationScope realization_scope{realization.get()};
    TSOutput source{schema};
    TSOutput target{schema};
    BundleBuilder builder{ValuePlanFactory::instance().type_for(leaf)};
    builder.set("id", Value{std::int32_t{7}});
    builder.set("amount", Value{std::int32_t{50}});
    const Value value = builder.build();
    {
        auto mutation = source.data_view().begin_mutation(MIN_ST);
        REQUIRE(mutation.copy_value_from(value.view()));
    }
    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    CHECK(target.data_view().value().concrete().schema() == leaf);
    CHECK(target.data_view().value().equals(source.data_view().value()));
}

TEST_CASE("TS checkpoint: validation is complete before any fixed child is imported", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tsl(checkpoint_int_schema(), 2);
    TSOutput source{schema};
    TSOutput target{schema};
    assign(source.data_view().indexed_child_at(0), 1, MIN_ST);
    assign(source.data_view().indexed_child_at(1), 2, MIN_ST);
    auto image = capture_ts_checkpoint(source.data_view());
    image.children[1].payload = Value{std::string{"bad schema"}};
    CHECK_THROWS_AS(restore_ts_checkpoint(target.data_view(), image), std::invalid_argument);
    CHECK_FALSE(target.data_view().has_current_value());
    CHECK_FALSE(target.data_view().indexed_child_at(0).has_current_value());
    CHECK_FALSE(target.data_view().indexed_child_at(1).has_current_value());
}

TEST_CASE("TS checkpoint: dictionaries restore membership slots partial values and future removal", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    const auto *child_schema = registry.tsb("CheckpointDictValue", {{"x", ts}, {"y", ts}});
    const auto *schema = registry.tsd(ts->value_schema, child_schema);
    TSOutput source{schema};
    TSOutput target{schema};
    auto source_view = source.data_view();
    auto source_dict = source_view.as_dict();
    const Value one{std::int32_t{1}}, two{std::int32_t{2}}, three{std::int32_t{3}}, four{std::int32_t{4}};
    const auto t1 = MIN_ST;
    const auto t2 = t1 + TimeDelta{1};
    {
        auto mutation = source_dict.begin_mutation(t1);
        assign(mutation.at(one.view()).indexed_child_at(0), 11, t1);
        assign(mutation.at(two.view()).indexed_child_at(1), 22, t1);
        (void)mutation.at(three.view()); // A live key with an invalid child.
    }
    {
        auto mutation = source_dict.begin_mutation(t2);
        REQUIRE(mutation.erase(one.view()));
    }
    const auto image = capture_ts_checkpoint(source.data_view());
    CheckpointObserver root_observer, key_observer;
    target.subscribe(&root_observer);
    auto target_view = target.data_view();
    auto target_dict = target_view.as_dict();
    target_dict.key_set().subscribe(&key_observer);
    restore_ts_checkpoint(target.data_view(), image);
    CHECK(root_observer.notifications == 0);
    CHECK(key_observer.notifications == 0);
    CHECK(target_dict.size() == 2);
    CHECK(target_dict.find_slot(two.view()) == source_dict.find_slot(two.view()));
    CHECK(target_dict.find_slot(three.view()) == source_dict.find_slot(three.view()));
    CHECK(target_dict.key_set().last_modified_time() == source_dict.key_set().last_modified_time());
    CHECK_FALSE(target_dict.at(three.view()).has_current_value());
    CHECK_FALSE(target_dict.at(two.view()).indexed_child_at(0).has_current_value());
    CHECK(target_dict.at(two.view()).indexed_child_at(1).last_modified_time() == t1);
    CHECK(target_dict.at(two.view()).indexed_child_at(1).value().checked_as<std::int32_t>() == 22);
    CHECK_FALSE(target_dict.structural_delta_current(t2));

    const auto t3 = t2 + TimeDelta{1};
    {
        auto mutation = source_dict.begin_mutation(t3);
        assign(mutation.at(four.view()).indexed_child_at(0), 44, t3);
    }
    {
        auto mutation = target_dict.begin_mutation(t3);
        assign(mutation.at(four.view()).indexed_child_at(0), 44, t3);
        REQUIRE(mutation.erase(two.view()));
    }
    CHECK(target_dict.find_slot(four.view()) == source_dict.find_slot(four.view()));
    CHECK(target_dict.slot_removed(image.slots[0]));
    CHECK(root_observer.notifications == 1);
    CHECK(key_observer.notifications == 1);
    target_dict.key_set().unsubscribe(&key_observer);
    target.unsubscribe(&root_observer);
}

TEST_CASE("TS checkpoint: a dictionary reserved ahead of its first mutation keeps its key order", "[checkpoint]")
{
    // The recovery campaign's minimal stream (tools/recovery): a slot freed
    // before the cut is still pending at it, and the first delta after the cut
    // is larger than the capacity. The Python result path reserves for a delta
    // before it mutates, so capacity grows BEFORE the lazy flush returns the
    // freed slot; a restored dictionary had that slot free already. Keys
    // iterate in slot order, so an order-sensitive consumer saw (3, 0) where
    // the uninterrupted run gave (0, 3).
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    const auto *schema = registry.tsd(ts->value_schema, ts);
    const Value zero{std::int32_t{0}}, one{std::int32_t{1}}, two{std::int32_t{2}}, three{std::int32_t{3}};
    const auto t0 = MIN_ST, t1 = t0 + TimeDelta{1}, t2 = t1 + TimeDelta{1};

    TSOutput source{schema};
    auto source_view = source.data_view();
    auto source_dict = source_view.as_dict();
    {
        auto mutation = source_dict.begin_mutation(t0);
        mutation.reserve(1);
        assign(mutation.at(two.view()), 2, t0);
    }
    {
        auto mutation = source_dict.begin_mutation(t1);
        mutation.reserve(2);
        REQUIRE(mutation.erase(two.view()));
        assign(mutation.at(one.view()), 4, t1);
    }
    TSOutput target{schema};
    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    auto target_view = target.data_view();
    auto target_dict = target_view.as_dict();

    for (auto *dict : {&source_dict, &target_dict})
    {
        auto mutation = dict->begin_mutation(t2);
        mutation.reserve(3);
        assign(mutation.at(zero.view()), 7, t2);
        REQUIRE(mutation.erase(one.view()));
        assign(mutation.at(three.view()), 3, t2);
    }
    CHECK(target_dict.find_slot(zero.view()) == source_dict.find_slot(zero.view()));
    CHECK(target_dict.find_slot(three.view()) == source_dict.find_slot(three.view()));
}

TEST_CASE("TS checkpoint: keyed preflight rejects a malformed later child before adding membership", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    const auto *schema = registry.tsd(ts->value_schema, ts);
    TSOutput source{schema};
    TSOutput target{schema};
    const Value one{std::int32_t{1}}, two{std::int32_t{2}};
    auto source_view = source.data_view();
    auto source_dict = source_view.as_dict();
    {
        auto mutation = source_dict.begin_mutation(MIN_ST);
        assign(mutation.at(one.view()), 11, MIN_ST);
        assign(mutation.at(two.view()), 22, MIN_ST);
    }
    auto image = capture_ts_checkpoint(source.data_view());
    image.children.back().payload = Value{std::string{"incompatible"}};
    CheckpointObserver observer;
    target.subscribe(&observer);
    CHECK_THROWS_AS(restore_ts_checkpoint(target.data_view(), image), std::invalid_argument);
    auto target_view = target.data_view();
    CHECK(target_view.as_dict().size() == 0);
    CHECK_FALSE(target.data_view().has_current_value());
    CHECK(observer.notifications == 0);
    target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: slot capacity and publication inconsistencies fail before importing members", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    const auto *schema = registry.tsd(ts->value_schema, ts);
    TSOutput source{schema};
    TSOutput target{schema};
    auto source_view = source.data_view();
    auto source_dict = source_view.as_dict();
    const Value one{std::int32_t{1}}, two{std::int32_t{2}};
    {
        auto mutation = source_dict.begin_mutation(MIN_ST);
        assign(mutation.at(one.view()), 11, MIN_ST);
        assign(mutation.at(two.view()), 22, MIN_ST);
    }
    auto image = capture_ts_checkpoint(source.data_view());
    auto target_view = target.data_view();
    auto target_dict = target_view.as_dict();
    CheckpointObserver observer;
    target.subscribe(&observer);

    SECTION("an empty preallocated target cannot retain excess slots")
    {
        {
            auto mutation = target_dict.begin_mutation(MIN_ST);
            mutation.reserve(image.slot_capacity + 1);
        }
        REQUIRE_FALSE(target_view.has_current_value());
        REQUIRE(target_dict.slot_capacity() > image.slot_capacity);
        CHECK_THROWS_AS(restore_ts_checkpoint(target_view, image), std::invalid_argument);
        CHECK(target_dict.slot_capacity() == image.slot_capacity + 1);
    }
    SECTION("a valid later child cannot omit its publication marker")
    {
        REQUIRE(image.published.back());
        image.published.back() = false;
        CHECK_THROWS_AS(restore_ts_checkpoint(target_view, image), std::invalid_argument);
        CHECK(target_dict.slot_capacity() == 0);
    }
    CHECK(target_dict.size() == 0);
    CHECK_FALSE(target_view.has_current_value());
    CHECK(observer.notifications == 0);
    target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: empty valid sets differ from invalid sets", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tss(checkpoint_int_schema()->value_schema);
    TSOutput invalid{schema};
    TSOutput empty{schema};
    TSOutput restored_invalid{schema};
    TSOutput restored_empty{schema};
    auto empty_view = empty.data_view();
    empty_view.as_set().begin_mutation(MIN_ST).touch();
    restore_ts_checkpoint(restored_invalid.data_view(), capture_ts_checkpoint(invalid.data_view()));
    restore_ts_checkpoint(restored_empty.data_view(), capture_ts_checkpoint(empty.data_view()));
    CHECK_FALSE(restored_invalid.data_view().has_current_value());
    CHECK(restored_empty.data_view().has_current_value());
    CHECK(restored_empty.data_view().last_modified_time() == MIN_ST);
}

TEST_CASE("TS checkpoint: set import preserves holes without publishing membership ticks", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tss(checkpoint_int_schema()->value_schema);
    TSOutput source{schema};
    TSOutput target{schema};
    auto source_view = source.data_view();
    auto source_set = source_view.as_set();
    const Value one{std::int32_t{1}}, two{std::int32_t{2}};
    {
        auto mutation = source_set.begin_mutation(MIN_ST);
        REQUIRE(mutation.add(one.view()));
        REQUIRE(mutation.add(two.view()));
    }
    {
        auto mutation = source_set.begin_mutation(MIN_ST + TimeDelta{1});
        REQUIRE(mutation.remove(one.view()));
    }
    CheckpointObserver observer;
    target.subscribe(&observer);
    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    auto target_view = target.data_view();
    auto target_set = target_view.as_set();
    CHECK(target_set.size() == 1);
    CHECK(target_set.find_slot(two.view()) == source_set.find_slot(two.view()));
    CHECK(target_set.last_modified_time() == source_set.last_modified_time());
    CHECK(observer.notifications == 0);
    CHECK(target_set.next_added_slot() == TS_DATA_NO_CHILD_ID);
    CHECK(target_set.next_removed_slot() == TS_DATA_NO_CHILD_ID);
    target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: an invalidated dictionary restores with no keys", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    const auto *schema = registry.tsd(ts->value_schema, ts);
    TSOutput source{schema};
    TSOutput target{schema};
    auto source_view = source.data_view();
    const Value key{std::int32_t{1}}, payload{std::int32_t{10}};
    {
        auto mutation = source_view.as_dict().begin_mutation(MIN_ST);
        mutation.set(key.view(), payload.view());
    }
    const auto now = MIN_ST + MIN_TD;
    REQUIRE(source_view.begin_mutation(now).invalidate());
    CHECK_FALSE(source_view.has_current_value());
    CHECK_FALSE(source.view(now).invalidated());
    CHECK(source_view.as_dict().size() == 0);
    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    auto target_view = target.data_view();
    CHECK_FALSE(target_view.has_current_value());
    CHECK(target_view.as_dict().size() == 0);
    CHECK_FALSE(target_view.as_dict().contains(key.view()));
}

TEST_CASE("TS checkpoint: unsupported state fails closed through nested structures", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *ts = checkpoint_int_schema();
    for (const auto *schema : {registry.ref(ts)})
    {
        TSOutput output{schema};
        CHECK_FALSE(ts_checkpoint_eligible(output.data_view()));
        CHECK_THROWS_AS(capture_ts_checkpoint(output.data_view()), std::invalid_argument);
    }
    const auto *nested = registry.tsb("CheckpointUnsupportedNested", {{"reference", registry.ref(ts)}});
    TSOutput output{nested};
    CHECK_FALSE(ts_checkpoint_eligible(output.data_view()));
    CHECK_THROWS_AS(capture_ts_checkpoint(output.data_view()), std::invalid_argument);
}

TEST_CASE("TS checkpoint: dynamic lists normalize a removed tail and resume quietly", "[checkpoint]")
{
    const auto *schema = TypeRegistry::instance().tsl(checkpoint_int_schema());
    TSOutput source{schema};
    TSOutput target{schema};
    auto source_view = source.data_view();
    auto source_list = source_view.as_list();
    source_list.resize(3, MIN_ST);
    assign(source_view.indexed_child_at(0), 1, MIN_ST);
    assign(source_view.indexed_child_at(2), 3, MIN_ST);
    const auto cut = MIN_ST + TimeDelta{1};
    source_list.resize(2, cut);
    source_view.begin_mutation(cut).mark_modified();
    CheckpointObserver observer;
    target.subscribe(&observer);
    restore_ts_checkpoint(target.data_view(), capture_ts_checkpoint(source.data_view()));
    auto target_view = target.data_view();
    auto target_list = target_view.as_list();
    CHECK(target_list.size() == 2);
    CHECK(target_view.last_modified_time() == cut);
    CHECK(target_view.indexed_child_at(0).value().checked_as<std::int32_t>() == 1);
    CHECK_FALSE(target_view.indexed_child_at(1).has_current_value());
    CHECK(observer.notifications == 0);
    target_list.resize(3, cut + TimeDelta{1});
    CHECK_FALSE(target_view.indexed_child_at(2).has_current_value());
    assign(target_view.indexed_child_at(2), 4, cut + TimeDelta{1});
    CHECK(target_view.indexed_child_at(2).value().checked_as<std::int32_t>() == 4);
    CHECK(observer.notifications == 1);
    target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: REF uses owned locators and defers quiet binding", "[checkpoint]")
{
    const auto *schema = checkpoint_int_schema();
    const auto *ref_schema = TypeRegistry::instance().ref(schema);
    TSOutput referent{schema};
    TSOutput source{ref_schema};
    TSOutput restored{ref_schema};
    const auto cut = MIN_ST + TimeDelta{3};
    const Value reference{TimeSeriesReference::peered(referent.view(cut))};
    (void)source.data_view().begin_mutation(cut).copy_value_from(reference.view());

    TSReferenceCheckpointImage saved{
        .kind = TSReferenceCheckpointKind::Peered,
        .target_schema = schema,
        .target = TSCheckpointLocator{.graph_path = {2, 7}, .node = 3, .endpoint_path = {1}},
    };
    std::size_t queued = 0;
    TSCheckpointContext context{
        .capture_reference = [&](const TimeSeriesReference &value) {
            CHECK(value.target_output().same_as(referent.view().handle()));
            return saved;
        },
        .restore_reference = [&](const TSDataView &target, const TSReferenceCheckpointImage &image) {
            CHECK(target.data() == restored.data_view().data());
            CHECK(image == saved);
            ++queued;
        },
    };
    CHECK_FALSE(ts_checkpoint_eligible(source.data_view()));
    CHECK(ts_checkpoint_eligible(source.data_view(), &context));
    const auto image = capture_ts_checkpoint(source.data_view(), &context);
    REQUIRE(image.reference);
    CHECK_FALSE(image.payload.has_value());
    CHECK(image.last_modified_time == cut);
    CheckpointObserver observer;
    restored.subscribe(&observer);
    restore_ts_checkpoint(restored.data_view(), image, &context);
    CHECK(queued == 1);
    CHECK(restored.data_view().last_modified_time() == cut);
    CHECK(observer.notifications == 0);

    // The owner resolves the queued locator only once every target exists.
    auto target = restored.data_view();
    const auto &ops = target.ops();
    (void)ops.copy_value_from_impl(ops.context, target.mutable_data(), reference.view(), cut);
    CHECK(target.value().checked_as<TimeSeriesReference>().target_output().same_as(referent.view().handle()));
    CHECK_FALSE(target.modified(cut + TimeDelta{1}));
    CHECK(observer.notifications == 0);
    restored.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: malformed REF is rejected before queueing or mutation", "[checkpoint]")
{
    const auto *schema = checkpoint_int_schema();
    const auto *ref_schema = TypeRegistry::instance().ref(schema);
    TSCheckpointImage valid;
    valid.schema = ref_schema;
    valid.last_modified_time = MIN_ST;
    valid.reference = TSReferenceCheckpointImage{
        .kind = TSReferenceCheckpointKind::Peered,
        .target_schema = schema,
        .target = TSCheckpointLocator{},
    };
    std::size_t queued = 0;
    TSCheckpointContext context{
        .restore_reference = [&](const TSDataView &, const TSReferenceCheckpointImage &) { ++queued; },
    };
    for (int malformed = 0; malformed < 7; ++malformed)
    {
        auto image = valid;
        switch (malformed)
        {
            case 0: image.reference->kind = static_cast<TSReferenceCheckpointKind>(99); break;
            case 1: image.reference->target.reset(); break;
            case 2: image.reference->target_schema = nullptr; break;
            case 3: image.reference->target->graph_path = {1}; break;
            case 4: image.reference->target->endpoint = 5; break;
            case 5: image.payload = Value{std::int32_t{4}}; break;
            case 6: image.last_modified_time = MIN_DT; break;
        }
        TSOutput target{ref_schema};
        CHECK_THROWS_AS(restore_ts_checkpoint(target.data_view(), image, &context), std::invalid_argument);
        CHECK(target.data_view().last_modified_time() == MIN_DT);
        CHECK(queued == 0);
    }
}

TEST_CASE("TS checkpoint: structured REF preserves typed empty and never-ticked states", "[checkpoint]")
{
    const auto *schema = checkpoint_int_schema();
    auto &registry = TypeRegistry::instance();
    const auto *list_schema = registry.tsl(registry.ref(schema), 2);
    TSOutput source{list_schema};
    TSOutput target{list_schema};
    const Value empty{TimeSeriesReference::empty(schema)};
    (void)source.data_view().indexed_child_at(0).begin_mutation(MIN_ST).copy_value_from(empty.view());
    std::size_t queued = 0;
    TSCheckpointContext context{
        .capture_reference = [&](const TimeSeriesReference &value) {
            CHECK(value.is_empty());
            return TSReferenceCheckpointImage{.target_schema = value.target_schema()};
        },
        .restore_reference = [&](const TSDataView &, const TSReferenceCheckpointImage &image) {
            CHECK(image.kind == TSReferenceCheckpointKind::Empty);
            CHECK(image.target_schema == schema);
            ++queued;
        },
    };
    CHECK(ts_checkpoint_schema_contains_reference(list_schema));
    const auto image = capture_ts_checkpoint(source.data_view(), &context);
    REQUIRE(image.children.size() == 2);
    CHECK(image.children[0].reference.has_value());
    CHECK_FALSE(image.children[1].reference.has_value());
    restore_ts_checkpoint(target.data_view(), image, &context);
    CHECK(queued == 1);
    CHECK(target.data_view().indexed_child_at(0).last_modified_time() == MIN_ST);
    CHECK(target.data_view().indexed_child_at(1).last_modified_time() == MIN_DT);
}

TEST_CASE("TS checkpoint: REF image retains an explicitly adapted declaration", "[checkpoint]")
{
    auto &registry = TypeRegistry::instance();
    const auto *actual = checkpoint_int_schema();
    const auto *declared = registry.ts(registry.register_scalar<double>("double"));
    TSOutput referent{actual};
    TSOutput source{registry.ref(declared)};
    const Value reference{TimeSeriesReference::peered(referent.view()).with_target_schema_unchecked(declared)};
    (void)source.data_view().begin_mutation(MIN_ST).copy_value_from(reference.view());
    TSCheckpointContext context{
        .capture_reference = [&](const TimeSeriesReference &value) {
            CHECK(value.target_schema() == declared);
            CHECK(value.target_output().schema() == actual);
            return TSReferenceCheckpointImage{
                .kind = TSReferenceCheckpointKind::Peered,
                .target_schema = value.target_schema(),
                .target = TSCheckpointLocator{},
            };
        },
    };
    const auto image = capture_ts_checkpoint(source.data_view(), &context);
    REQUIRE(image.reference);
    CHECK(image.reference->target_schema == declared);
    // The reference constructor also permits an adapted non-peered declaration.
    TSReferenceCheckpointImage aggregate{
        .kind = TSReferenceCheckpointKind::NonPeered,
        .target_schema = declared,
        .items = {*image.reference, TSReferenceCheckpointImage{.target_schema = actual}},
    };
    CHECK_NOTHROW(validate_ts_reference_checkpoint(aggregate));
}

TEST_CASE("TS checkpoint: fixed size-0 list round-trips invalid and valid empty states", "[checkpoint][tsl]")
{
    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.tsl(checkpoint_int_schema(), 0);
    TSOutput source{schema};
    TSOutput invalid_target{schema};
    TSOutput valid_target{schema};
    TSOutput cleared_target{schema};
    CheckpointObserver observer;
    invalid_target.subscribe(&observer);
    valid_target.subscribe(&observer);

    // Invalid fixed-empty list round-trip.
    const auto invalid_image = capture_ts_checkpoint(source.data_view());
    CHECK(invalid_image.children.empty());
    CHECK(invalid_image.last_modified_time == MIN_DT);
    CHECK_NOTHROW(validate_ts_checkpoint(invalid_target.data_view(), invalid_image));
    restore_ts_checkpoint(invalid_target.data_view(), invalid_image);
    CHECK_FALSE(invalid_target.data_view().has_current_value());
    CHECK_FALSE(invalid_target.view(MIN_ST).valid());
    CHECK(invalid_target.data_view().last_modified_time() == MIN_DT);
    {
        auto target_data = invalid_target.data_view();
        CHECK(target_data.as_list().size() == 0);
    }
    CHECK_THROWS_AS(invalid_target.data_view().indexed_child_at(0), std::out_of_range);
    CHECK(observer.notifications == 0);

    // Valid empty-published fixed-empty list round-trip.
    const auto t1 = MIN_ST + TimeDelta{3};
    source.data_view().begin_mutation(t1).mark_empty_delta();
    REQUIRE(source.data_view().has_current_value());
    const auto valid_image = capture_ts_checkpoint(source.data_view());
    CHECK(valid_image.children.empty());
    CHECK(valid_image.last_modified_time == t1);
    restore_ts_checkpoint(valid_target.data_view(), valid_image);
    CHECK(valid_target.data_view().has_current_value());
    CHECK(valid_target.view(t1 + TimeDelta{1}).valid());
    CHECK(valid_target.data_view().all_valid());
    CHECK(valid_target.data_view().last_modified_time() == t1);
    CHECK_FALSE(valid_target.data_view().modified(t1 + TimeDelta{1}));
    {
        auto target_data = valid_target.data_view();
        CHECK(target_data.as_list().size() == 0);
    }
    CHECK(observer.notifications == 0);

    // Restoring an invalid image over a previously invalidated fixed-empty target clears
    // last_empty_delta_time quietly without replaying a modification or clear.
    const auto t2 = t1 + TimeDelta{1};
    cleared_target.data_view().begin_mutation(t1).mark_empty_delta();
    REQUIRE(cleared_target.view(t2).begin_mutation(t2).invalidate());
    REQUIRE_FALSE(cleared_target.view(t2).valid());
    REQUIRE(cleared_target.data_view().tracking().last_empty_delta_time == t2);
    restore_ts_checkpoint(cleared_target.data_view(), invalid_image);
    CHECK_FALSE(cleared_target.view(t2).valid());
    CHECK_FALSE(cleared_target.view(t2).modified());
    CHECK(cleared_target.data_view().tracking().last_empty_delta_time == MIN_DT);
    valid_target.unsubscribe(&observer);
    invalid_target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: dynamic list of zero-sized elements round-trips empty, partial, and full states", "[checkpoint][tsl]")
{
    auto &registry = TypeRegistry::instance();
    const auto *fixed_empty = registry.tsl(checkpoint_int_schema(), 0);
    const auto *growing_empty = registry.tsl(fixed_empty);
    const auto *zero_field_tsb = registry.un_named_tsb({});
    const auto *growing_zero_tsb = registry.tsl(zero_field_tsb);

    const auto t1 = MIN_ST + TimeDelta{2};
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};

    // 1. Dynamic list of TSL<int32, 0>: empty valid, partially valid (slot 0 valid, slot 1 invalid), and all valid.
    TSOutput source{growing_empty};
    TSOutput empty_target{growing_empty};
    TSOutput partial_target{growing_empty};
    TSOutput full_target{growing_empty};
    TSOutput cleared_target{growing_empty};
    CheckpointObserver observer;
    empty_target.subscribe(&observer);
    partial_target.subscribe(&observer);
    full_target.subscribe(&observer);

    {
        auto src_v = source.view(t1);
        src_v.as_list().resize(0);
        REQUIRE(src_v.valid());
    }
    const auto empty_image = capture_ts_checkpoint(source.data_view());
    CHECK(empty_image.children.empty());
    CHECK(empty_image.last_modified_time == t1);
    restore_ts_checkpoint(empty_target.data_view(), empty_image);
    {
        auto v = empty_target.view(t2);
        CHECK(v.valid());
        CHECK(v.as_list().size() == 0);
    }
    CHECK(empty_target.data_view().last_modified_time() == t1);
    CHECK(observer.notifications == 0);

    {
        auto src_v = source.view(t2);
        auto src_list = src_v.as_list();
        src_list.resize(2);
        src_list[0].data_view().begin_mutation(t2).mark_empty_delta();
        REQUIRE(src_v.valid());
        REQUIRE(src_list[0].valid());
        REQUIRE_FALSE(src_list[1].valid());
    }
    const auto partial_image = capture_ts_checkpoint(source.data_view());
    CHECK(partial_image.children.size() == 2);
    restore_ts_checkpoint(partial_target.data_view(), partial_image);
    {
        auto v = partial_target.view(t3);
        auto list = v.as_list();
        CHECK(v.valid());
        CHECK_FALSE(partial_target.data_view().all_valid());
        CHECK(list.size() == 2);
        CHECK(list[0].valid());
        CHECK(list[0].last_modified_time() == t2);
        CHECK_FALSE(list[1].valid());
    }
    CHECK(observer.notifications == 0);

    {
        auto src_v = source.view(t3);
        auto src_list = src_v.as_list();
        src_list[1].data_view().begin_mutation(t3).mark_empty_delta();
    }
    REQUIRE(source.data_view().all_valid());
    const auto full_image = capture_ts_checkpoint(source.data_view());
    restore_ts_checkpoint(full_target.data_view(), full_image);
    {
        auto v = full_target.view(t3 + TimeDelta{1});
        auto list = v.as_list();
        CHECK(v.valid());
        CHECK(full_target.data_view().all_valid());
        CHECK(list.size() == 2);
        CHECK(list[0].valid());
        CHECK(list[1].valid());
    }
    CHECK(observer.notifications == 0);

    // Restoring an invalid image over a previously invalidated dynamic list clears last_empty_delta_time quietly.
    TSOutput fresh_invalid{growing_empty};
    const auto invalid_image = capture_ts_checkpoint(fresh_invalid.data_view());
    {
        auto v1 = cleared_target.view(t1);
        v1.as_list().resize(0);
    }
    REQUIRE(cleared_target.view(t2).begin_mutation(t2).invalidate());
    REQUIRE(cleared_target.data_view().tracking().last_empty_delta_time == t2);
    restore_ts_checkpoint(cleared_target.data_view(), invalid_image);
    CHECK_FALSE(cleared_target.view(t2).valid());
    CHECK(cleared_target.data_view().tracking().last_empty_delta_time == MIN_DT);

    // 2. Dynamic list of zero-field TSB elements round-trips cleanly.
    TSOutput tsb_source{growing_zero_tsb};
    TSOutput tsb_target{growing_zero_tsb};
    {
        auto v1 = tsb_source.view(t1);
        auto list1 = v1.as_list();
        list1.resize(2);
        list1[0].data_view().begin_mutation(t1).mark_empty_delta();
    }
    {
        auto v2 = tsb_source.view(t2);
        auto list2 = v2.as_list();
        list2[1].data_view().begin_mutation(t2).mark_empty_delta();
    }
    const auto tsb_image = capture_ts_checkpoint(tsb_source.data_view());
    restore_ts_checkpoint(tsb_target.data_view(), tsb_image);
    {
        auto v = tsb_target.view(t3);
        auto list = v.as_list();
        CHECK(v.valid());
        CHECK(tsb_target.data_view().all_valid());
        CHECK(list.size() == 2);
        CHECK(list[0].last_modified_time() == t1);
        CHECK(list[1].last_modified_time() == t2);
    }

    empty_target.unsubscribe(&observer);
    partial_target.unsubscribe(&observer);
    full_target.unsubscribe(&observer);
}

TEST_CASE("TS checkpoint: TSD of zero-sized elements round-trips published, unpublished, removed, and invalidated states", "[checkpoint][tsd]")
{
    auto &registry = TypeRegistry::instance();
    const auto *str_meta = registry.register_scalar<Str>("str");
    const auto *fixed_empty = registry.tsl(checkpoint_int_schema(), 0);
    const auto *tsd_fixed_empty = registry.tsd(str_meta, fixed_empty);
    const auto *zero_field_tsb = registry.un_named_tsb({});
    const auto *tsd_zero_tsb = registry.tsd(str_meta, zero_field_tsb);

    const auto t1 = MIN_ST + TimeDelta{2};
    const auto t2 = t1 + TimeDelta{1};
    const auto t3 = t2 + TimeDelta{1};
    const auto t4 = t3 + TimeDelta{1};

    TSOutput source{tsd_fixed_empty};
    TSOutput target{tsd_fixed_empty};
    TSOutput cleared_target{tsd_fixed_empty};
    CheckpointObserver observer;
    target.subscribe(&observer);
    cleared_target.subscribe(&observer);

    const Value key_a{Str{"a"}};
    const Value key_b{Str{"b"}};
    const Value key_c{Str{"c"}};

    // Publish "a", allocate unpublished "b", publish and then erase "c" so free slots are exercised.
    {
        auto data = source.data_view();
        auto dict = data.as_dict();
        auto mutation = dict.begin_mutation(t1);
        mutation[key_a.view()].begin_mutation(t1).mark_empty_delta();
        static_cast<void>(mutation[key_b.view()]);
        mutation[key_c.view()].begin_mutation(t1).mark_empty_delta();
    }
    {
        auto data = source.data_view();
        auto dict = data.as_dict();
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.erase(key_c.view()));
    }

    const auto image = capture_ts_checkpoint(source.data_view());
    CHECK(image.keys.size() == 2);
    restore_ts_checkpoint(target.data_view(), image);
    {
        auto v = target.view(t3);
        auto dict = v.as_dict();
        CHECK(v.valid());
        CHECK(target.data_view().last_modified_time() == t2);
        CHECK(dict.size() == 2);
        CHECK(dict.contains(key_a.view()));
        CHECK(dict.contains(key_b.view()));
        CHECK_FALSE(dict.contains(key_c.view()));
        CHECK(dict[key_a.view()].valid());
        CHECK(dict[key_a.view()].last_modified_time() == t1);
        CHECK_FALSE(dict[key_b.view()].valid());
    }
    CHECK(observer.notifications == 0);

    // Invalidated dictionary of fixed-empty elements restores with no keys and stays quiet.
    REQUIRE(source.data_view().begin_mutation(t3).invalidate());
    CHECK_FALSE(source.data_view().has_current_value());
    const auto cleared_image = capture_ts_checkpoint(source.data_view());
    restore_ts_checkpoint(cleared_target.data_view(), cleared_image);
    {
        auto v = cleared_target.view(t4);
        CHECK_FALSE(v.valid());
        CHECK(v.as_dict().size() == 0);
        CHECK_FALSE(v.as_dict().contains(key_a.view()));
    }
    CHECK(observer.notifications == 0);

    // TSD<Str, zero-field TSB> round-trips published state cleanly.
    TSOutput tsb_source{tsd_zero_tsb};
    TSOutput tsb_target{tsd_zero_tsb};
    {
        auto data = tsb_source.data_view();
        auto dict = data.as_dict();
        auto mutation = dict.begin_mutation(t1);
        mutation[key_a.view()].begin_mutation(t1).mark_empty_delta();
    }
    const auto tsb_image = capture_ts_checkpoint(tsb_source.data_view());
    restore_ts_checkpoint(tsb_target.data_view(), tsb_image);
    {
        auto v = tsb_target.view(t2);
        auto dict = v.as_dict();
        CHECK(v.valid());
        CHECK(dict.size() == 1);
        CHECK(dict[key_a.view()].valid());
        CHECK(dict[key_a.view()].last_modified_time() == t1);
    }

    target.unsubscribe(&observer);
    cleared_target.unsubscribe(&observer);
}
