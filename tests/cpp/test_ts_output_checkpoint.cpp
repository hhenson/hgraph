#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/time_series/endpoint_schema.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/time_series_reference.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <chrono>
#include <iostream>
#include <unordered_map>

namespace
{
    using namespace hgraph;

    struct CheckpointCursor
    {
        const void *data;
        const TypeRecord *type;
        bool operator==(const CheckpointCursor &) const = default;
    };
    struct CheckpointCursorHash
    {
        std::size_t operator()(const CheckpointCursor &cursor) const noexcept
        {
            return std::hash<const void *>{}(cursor.data) ^ (std::hash<const void *>{}(cursor.type) << 1);
        }
    };
    CheckpointCursor cursor(const TSOutputHandle &handle)
    {
        return {handle.data_view().data(), handle.storage_type().record()};
    }

    struct AdapterObserver : Notifiable
    {
        std::size_t notifications{0};
        void notify(DateTime) override { ++notifications; }
    };

    void write(const TSOutputView &output, Value value, DateTime time)
    {
        auto mutation = output.begin_mutation(time);
        static_cast<void>(mutation.copy_value_from(value.view()));
    }

    // The coordinator imports raw references after every owning endpoint is
    // allocated, without publishing them as new source events.
    void import_reference(TSOutput &output, const TimeSeriesReference &reference, DateTime time)
    {
        auto data = output.data_view();
        const auto &ops = data.ops();
        const Value value{reference};
        static_cast<void>(ops.copy_value_from_impl(ops.context, data.mutable_data(), value.view(), time));
        ops.mutable_tracking_impl(ops.context, data.mutable_data())->last_modified_time = time;
    }
}

TEST_CASE("REF adapter checkpoint rejects malformed restoration cursors", "[checkpoint][reference]")
{
    const auto *scalar = TypeRegistry::instance().ts(scalar_descriptor<Int>::value_meta());
    TSOutput output{scalar};
    const TSCheckpointImage clocks{};
    CHECK_THROWS_WITH(output.restore_checkpoint_alternative(output.view(), *scalar, clocks, MIN_ST),
                      Catch::Matchers::ContainsSubstring("schema adaptation"));
    CHECK_THROWS_WITH(output.restore_checkpoint_alternative(TSOutputView{}, *scalar, clocks, MIN_ST),
                      Catch::Matchers::ContainsSubstring("typed source"));
    TSOutput other{scalar};
    CHECK_THROWS_WITH(output.restore_checkpoint_alternative(other.view(), *scalar, clocks, MIN_ST),
                      Catch::Matchers::ContainsSubstring("typed source"));
}

TEST_CASE("REF adapter checkpoint retains alias identity and historical clocks without notifications", "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *reference = registry.ref(scalar);
    const auto first = MIN_ST, retarget = MIN_ST + MIN_TD, resume = MIN_ST + 2 * MIN_TD;
    TSOutput value{scalar};
    TSOutput selected{reference};
    write(value.view(first), Value{Int{7}}, first);
    write(selected.view(retarget), Value{TimeSeriesReference::peered(value.view(retarget))}, retarget);
    const auto adapted = selected.binding_for(selected.view(retarget), *scalar);
    const auto descriptor = selected.checkpoint_alternative(adapted);
    REQUIRE(descriptor);
    CHECK(descriptor->source.same_as(selected.view().handle()));
    CHECK(descriptor->requested_schema == scalar);
    CHECK(descriptor->path.empty());
    const auto images = selected.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);

    TSOutput new_value{scalar};
    restore_ts_checkpoint(new_value.data_view(), capture_ts_checkpoint(value.data_view()));
    TSOutput new_selected{reference};
    const auto new_adapter = new_selected.checkpoint_binding_for(new_selected.view(resume), *scalar);
    AdapterObserver observer;
    new_adapter.data_view().subscribe(&observer);
    import_reference(new_selected, TimeSeriesReference::peered(new_value.view(resume)), retarget);
    new_selected.restore_checkpoint_alternative(new_selected.view(resume), *scalar, images[0].clocks, resume);
    CHECK(observer.notifications == 0);
    CHECK(new_adapter.view(resume).last_modified_time() == adapted.view(resume).last_modified_time());
    CHECK_FALSE(new_adapter.view(resume).modified());
    CHECK(new_adapter.view(resume).value().checked_as<Int>() == 7);
    write(new_value.view(resume), Value{Int{9}}, resume);
    CHECK(observer.notifications == 1);
    CHECK(new_adapter.view(resume).value().checked_as<Int>() == 9);
    new_adapter.data_view().unsubscribe(&observer);
}

TEST_CASE("root REF bundle adapters preserve their own projection and restored target",
          "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *xy = registry.tsb("RootRefXY", {{"x", scalar}, {"y", scalar}});
    const auto *yx = registry.tsb("RootRefYX", {{"y", scalar}, {"x", scalar}});
    const auto *requested = registry.un_named_tsb({{"x", scalar}, {"y", scalar}});
    const auto *ref_xy = registry.ref(xy);
    const auto *ref_yx = registry.ref(yx);
    const auto snapshot = TypeRealizationSnapshot::capture(registry);
    const TypeRealizationScope scope{snapshot.get()};
    const auto retarget = MIN_ST + MIN_TD;
    const auto resume = retarget + MIN_TD;

    TSOutput first{xy}, second{yx};
    write(first.view(MIN_ST).indexed_child_at(0), Value{Int{11}}, MIN_ST);
    write(first.view(MIN_ST).indexed_child_at(1), Value{Int{12}}, MIN_ST);
    write(second.view(MIN_ST).indexed_child_at(0), Value{Int{22}}, MIN_ST);
    write(second.view(MIN_ST).indexed_child_at(1), Value{Int{21}}, MIN_ST);

    const bool assembled = GENERATE(false, true);
    CAPTURE(assembled);
    const auto designation = TimeSeriesReference::peered(first.view(MIN_ST));
    TSOutput surviving{ref_xy};
    write(surviving.view(MIN_ST), Value{designation}, MIN_ST);
    auto surviving_adapter = surviving.binding_for(surviving.view(MIN_ST), *requested);
    {
        const auto reversed = assembled
            ? TimeSeriesReference::non_peered(yx, {TimeSeriesReference{second.view(MIN_ST).indexed_child_at(0)},
                                                   TimeSeriesReference{second.view(MIN_ST).indexed_child_at(1)}})
            : TimeSeriesReference::peered(second.view(MIN_ST));
        TSOutput selected{ref_yx};
        write(selected.view(MIN_ST), Value{reversed}, MIN_ST);
        auto adapter = selected.binding_for(selected.view(MIN_ST), *requested);
        CHECK(adapter.view(MIN_ST).indexed_child_at(0).value().checked_as<Int>() == 21);
        CHECK(adapter.view(MIN_ST).indexed_child_at(1).value().checked_as<Int>() == 22);
        CHECK(surviving_adapter.view(MIN_ST).indexed_child_at(0).value().checked_as<Int>() == 11);
        write(selected.view(retarget), Value{TimeSeriesReference::empty(yx)}, retarget);
        CHECK_FALSE(adapter.view(retarget).valid());
    }
    CHECK(surviving_adapter.view(retarget).indexed_child_at(1).value().checked_as<Int>() == 12);

    const auto images = surviving.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);
    TSOutput restored{ref_xy};
    auto restored_adapter = restored.checkpoint_binding_for(restored.view(resume), *requested);
    import_reference(restored, designation, MIN_ST);
    restored.restore_checkpoint_alternative(restored.view(resume), *requested, images.front().clocks, resume);
    CHECK_FALSE(restored_adapter.same_as(surviving_adapter));
    CHECK(restored_adapter.view(resume).indexed_child_at(0).value().checked_as<Int>() == 11);
    CHECK_FALSE(restored_adapter.view(resume).indexed_child_at(0).modified());
    write(first.view(resume).indexed_child_at(1), Value{Int{13}}, resume);
    CHECK(restored_adapter.view(resume).indexed_child_at(1).value().checked_as<Int>() == 13);
    CHECK(restored_adapter.view(resume).indexed_child_at(1).modified());
    CHECK_FALSE(restored_adapter.view(resume).indexed_child_at(0).modified());
}

TEST_CASE("REF adapter checkpoint describes chained adapters and fixed interior cursors", "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *bundle = registry.tsb("adapter_checkpoint_pair", {{"a", scalar}, {"b", scalar}});
    const auto *reference = registry.ref(bundle);
    TSOutput source{bundle};
    const auto first = source.binding_for(source.view(MIN_ST), *reference);
    const auto second = source.binding_for(first.view(MIN_ST), *bundle);
    const auto child = second.view(MIN_ST).indexed_child_at(1).handle();
    const auto descriptor = source.checkpoint_alternative(child);
    REQUIRE(descriptor);
    CHECK(descriptor->source.same_as(first));
    CHECK(descriptor->requested_schema == bundle);
    CHECK(descriptor->path == std::vector<std::size_t>{1});
    const auto parent = source.checkpoint_alternative(descriptor->source);
    REQUIRE(parent);
    CHECK(parent->source.same_as(source.view().handle()));
    CHECK(parent->requested_schema == reference);
    CHECK_FALSE(source.checkpoint_alternative(source.view(MIN_ST).indexed_child_at(1).handle()));
    std::unordered_map<CheckpointCursor, TSOutputAlternativeDescriptor, CheckpointCursorHash> indexed;
    source.visit_checkpoint_alternative_endpoints([&](const auto &handle, const auto &entry) {
        CHECK(indexed.emplace(cursor(handle), entry).second);
    });
    REQUIRE(indexed.contains(cursor(child)));
    CHECK(indexed.at(cursor(child)).source.same_as(descriptor->source));
    CHECK(indexed.at(cursor(child)).path == descriptor->path);
    CHECK(indexed.at(cursor(first)).source.same_as(source.view().handle()));

    const auto images = source.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 2);
    TSOutput restored{bundle};
    const auto restored_first = restored.checkpoint_binding_for(restored.view(MIN_ST), *reference);
    const auto restored_second = restored.checkpoint_binding_for(restored_first.view(MIN_ST), *bundle);
    AdapterObserver observer;
    restored_second.data_view().subscribe(&observer);
    restored.restore_checkpoint_alternative(restored.view(MIN_ST), *reference, images[0].clocks, MIN_ST + MIN_TD);
    restored.restore_checkpoint_alternative(restored_first.view(MIN_ST), *bundle, images[1].clocks, MIN_ST + MIN_TD);
    CHECK(observer.notifications == 0);
    restored_second.data_view().unsubscribe(&observer);
}

TEST_CASE("a saved nullable designation expires when its plain producer is destroyed", "[reference]")
{
    const auto *plain = schema_descriptor<TS<Int>>::ts_meta();
    const auto *reference = schema_descriptor<REF<TS<Optional<Int>>>>::ts_meta();
    TimeSeriesReference saved;
    {
        TSOutput producer{plain};
        const auto adapter = producer.view(MIN_ST).binding_for(*reference);
        saved = adapter.view(MIN_ST).value().checked_as<TimeSeriesReference>();
        REQUIRE(saved.is_peered());
        CHECK_FALSE(saved.is_valid(MIN_ST));
        write(producer.view(MIN_ST), Value{Int{5}}, MIN_ST);
        CHECK(saved.is_valid(MIN_ST));
    }
    CHECK(saved.is_empty());
}

TEST_CASE("REF adapter checkpoint preserves the nullable target of a plain output", "[checkpoint][reference]")
{
    const auto *plain = schema_descriptor<TS<Int>>::ts_meta();
    const auto *nullable = schema_descriptor<TS<Optional<Int>>>::ts_meta();
    const auto *reference = schema_descriptor<REF<TS<Optional<Int>>>>::ts_meta();
    TSOutput source{plain};
    const auto time = MIN_ST + MIN_TD;
    write(source.view(time), Value{Int{5}}, time);
    const auto ref = source.view(time).binding_for(*reference);
    const auto borrowed = source.view(time).binding_for(*nullable);
    const auto descriptor = source.checkpoint_alternative(ref);
    REQUIRE(descriptor);
    CHECK(descriptor->source.same_as(borrowed));
    CHECK(descriptor->requested_schema == reference);
    CHECK(borrowed.view(time).binding_for(*reference).same_as(ref));
    const auto images = source.capture_checkpoint_alternatives({});
    REQUIRE(images.size() == 1);

    TSOutput restored{plain};
    write(restored.view(time), Value{Int{7}}, time);
    const auto target = restored.view(time).binding_for(*nullable);
    const auto recovered = restored.checkpoint_binding_for(restored.view(time), *reference);
    restored.restore_checkpoint_alternative(restored.view(time), *reference, images.front().clocks, time);
    const auto saved = recovered.view(time).value().checked_as<TimeSeriesReference>();
    CHECK(saved.target_schema() == nullable);
    CHECK(saved.target_output().same_as(target));
    CHECK(saved.target_output().view(time).value().as_optional().value().checked_as<Int>() == 7);
    CHECK_THROWS(target.view(time).begin_mutation(time));
}

TEST_CASE("REF adapter checkpoint index visits each scalar adapter once", "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *reference = registry.ref(scalar);
    constexpr std::size_t count = 512;
    TSOutput source{registry.tsl(scalar, count)};
    std::unordered_map<CheckpointCursor, TSOutputHandle, CheckpointCursorHash> expected;
    for (std::size_t index = 0; index < count; ++index)
    {
        const auto child = source.view(MIN_ST).indexed_child_at(index);
        const auto adapter = source.binding_for(child, *reference);
        expected.emplace(cursor(adapter), child.handle());
    }
    std::size_t visits = 0;
    source.visit_checkpoint_alternative_endpoints([&](const auto &handle, const auto &entry) {
        const auto found = expected.find(cursor(handle));
        REQUIRE(found != expected.end());
        CHECK(entry.source.same_as(found->second));
        CHECK(entry.requested_schema == reference);
        CHECK(entry.path.empty());
        expected.erase(found);
        ++visits;
    });
    CHECK(visits == count);
    CHECK(expected.empty());
}

TEST_CASE("REF adapter checkpoint index scaling", "[.][checkpoint-scaling]")
{
    auto &registry = TypeRegistry::instance();
    const auto *scalar = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *reference = registry.ref(scalar);
    for (const std::size_t count : {1000, 2000, 4000, 8000})
    {
        TSOutput source{registry.tsl(scalar, count)};
        std::vector<TSOutputHandle> handles;
        for (std::size_t index = 0; index < count; ++index)
            handles.push_back(source.binding_for(source.view(MIN_ST).indexed_child_at(index), *reference));
        const auto start = std::chrono::steady_clock::now();
        std::unordered_map<CheckpointCursor, TSOutputAlternativeDescriptor, CheckpointCursorHash> indexed;
        source.visit_checkpoint_alternative_endpoints([&](const auto &handle, const auto &entry) {
            indexed.emplace(cursor(handle), entry);
        });
        std::size_t found = 0;
        for (const auto &handle : handles) { found += indexed.contains(cursor(handle)); }
        const auto elapsed = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
        REQUIRE(found == count);
        std::cout << "checkpoint_adapter_index count=" << count << " ms=" << elapsed << '\n';
    }
}

TEST_CASE("REF adapter checkpoint refuses keyed interior proxy state", "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *scalar = registry.ts(integer);
    const auto *source_schema = registry.tsd(integer, registry.ref(scalar));
    const auto *target_schema = registry.tsd(integer, scalar);
    TSOutput source{source_schema};
    const auto adapter = source.binding_for(source.view(MIN_ST), *target_schema);
    REQUIRE(source.checkpoint_alternative(adapter));
    CHECK_THROWS_WITH(source.capture_checkpoint_alternatives(),
        Catch::Matchers::ContainsSubstring("keyed interior REF adapter is unsupported"));
    CHECK(source.capture_checkpoint_alternatives([](const TSOutputHandle &) { return false; }).empty());
}

TEST_CASE("REF adapter checkpoint excludes cached adapters for removed source keys", "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *scalar = registry.ts(integer);
    const auto *reference = registry.ref(scalar);
    TSOutput source{registry.tsd(integer, scalar)};
    const Value removed_key{Int{1}}, retained_key{Int{2}};
    {
        auto view = source.view(MIN_ST);
        auto mutation = view.as_dict().begin_mutation(MIN_ST);
        static_cast<void>(mutation.at(removed_key.view()));
        static_cast<void>(mutation.at(retained_key.view()));
    }
    auto view = source.view(MIN_ST);
    const auto removed = view.as_dict().at(removed_key.view()).handle();
    const auto retained = view.as_dict().at(retained_key.view()).handle();
    static_cast<void>(source.binding_for(removed.view(MIN_ST), *reference));
    static_cast<void>(source.binding_for(retained.view(MIN_ST), *reference));
    {
        auto mutation = view.as_dict().begin_mutation(MIN_ST + MIN_TD);
        REQUIRE(mutation.erase(removed_key.view()));
    }
    std::size_t inspected = 0;
    const auto images = source.capture_checkpoint_alternatives([&](const TSOutputHandle &handle) {
        ++inspected;
        return handle.same_as(retained);
    });
    CHECK(inspected == 2);
    REQUIRE(images.size() == 1);
    CHECK(images[0].binding.source.same_as(retained));
}

TEST_CASE("REF adapter checkpoint quietly restores a whole keyed target and its structural clock", "[checkpoint][reference]")
{
    auto &registry = TypeRegistry::instance();
    const auto *integer = scalar_descriptor<Int>::value_meta();
    const auto *dictionary = registry.tsd(integer, registry.ts(integer));
    const auto *reference = registry.ref(dictionary);
    const auto first = MIN_ST, retarget = MIN_ST + MIN_TD, resume = MIN_ST + 2 * MIN_TD;
    TSOutput values{dictionary};
    {
        auto output = values.view(first);
        auto mutation = output.as_dict().begin_mutation(first);
        auto child = mutation.at(Value{Int{1}}.view());
        static_cast<void>(child.begin_mutation(first).copy_value_from(Value{Int{7}}.view()));
    }
    TSOutput selected{reference};
    write(selected.view(retarget), Value{TimeSeriesReference::peered(values.view(retarget))}, retarget);
    const auto adapter = selected.binding_for(selected.view(retarget), *dictionary);
    const auto images = selected.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);
    CHECK(images[0].clocks.key_set_last_modified_time == retarget);

    TSOutput restored_values{dictionary};
    restore_ts_checkpoint(restored_values.data_view(), capture_ts_checkpoint(values.data_view()));
    TSOutput restored_selected{reference};
    const auto restored = restored_selected.checkpoint_binding_for(restored_selected.view(resume), *dictionary);
    AdapterObserver observer;
    restored.data_view().subscribe(&observer);
    import_reference(restored_selected, TimeSeriesReference::peered(restored_values.view(resume)), retarget);
    restored_selected.restore_checkpoint_alternative(restored_selected.view(resume), *dictionary, images[0].clocks, resume);
    CHECK(observer.notifications == 0);
    CHECK(restored.view(resume).value().equals(adapter.view(resume).value()));
    CHECK(restored_selected.capture_checkpoint_alternatives()[0].clocks.key_set_last_modified_time == retarget);
    {
        auto output = restored_values.view(resume);
        auto mutation = output.as_dict().begin_mutation(resume);
        auto child = mutation.at(Value{Int{2}}.view());
        static_cast<void>(child.begin_mutation(resume).copy_value_from(Value{Int{9}}.view()));
    }
    CHECK(observer.notifications == 1);
    auto view = restored.view(resume);
    CHECK(view.as_dict().size() == 2);
    restored.data_view().unsubscribe(&observer);
}

// hgraph#2053: a fixed interior adapter over an unbound forwarding list
// restores as unbound instead of projecting children the list does not have.
TEST_CASE("REF adapter checkpoint restores an interior adapter over an unbound forwarding list",
          "[checkpoint][reference]")
{
    auto       &registry  = TypeRegistry::instance();
    const auto *scalar    = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *ref_list  = registry.tsl(registry.ref(scalar), 2);
    const auto *val_list  = registry.tsl(scalar, 2);
    const auto  resume    = MIN_ST + MIN_TD;

    TSOutput source{TSEndpointSchema::peered(ref_list)};
    REQUIRE_FALSE(source.view(MIN_ST).forwarding_bound());
    const auto adapted = source.view(MIN_ST).binding_for(*val_list);
    const auto images  = source.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);

    TSOutput restored{TSEndpointSchema::peered(ref_list)};
    const auto recovered = restored.checkpoint_binding_for(restored.view(resume), *val_list);
    REQUIRE_NOTHROW(restored.restore_checkpoint_alternative(restored.view(resume), *val_list, images[0].clocks,
                                                           resume));
    auto view = recovered.view(resume);
    for (std::size_t index = 0; index < 2; ++index) { CHECK_FALSE(view.indexed_child_at(index).valid()); }
    static_cast<void>(adapted);
}

TEST_CASE("REF adapter checkpoint preserves direct and nested fixed-empty interior REF adapters",
          "[checkpoint][reference][empty]")
{
    auto       &registry  = TypeRegistry::instance();
    const auto *scalar    = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *reference = registry.ref(scalar);
    const auto *ref_empty = registry.tsl(reference, 0);
    const auto *val_empty = registry.tsl(scalar, 0);
    const auto  first     = MIN_ST;
    const auto  resume    = MIN_ST + MIN_TD;

    SECTION("direct fixed-empty interior REF")
    {
        TSOutput source{ref_empty};
        source.data_view().begin_mutation(first).mark_empty_delta();
        const auto adapted    = source.view(first).binding_for(*val_empty);
        const auto descriptor = source.checkpoint_alternative(adapted);
        REQUIRE(descriptor);
        CHECK(descriptor->requested_schema == val_empty);
        CHECK(source.capture_checkpoint_alternatives().empty());

        TSOutput restored{ref_empty};
        restore_ts_checkpoint(restored.data_view(), capture_ts_checkpoint(source.data_view()));
        const auto recovered = restored.checkpoint_binding_for(restored.view(resume), *val_empty);
        auto recovered_view = recovered.view(resume);
        CHECK(recovered_view.valid());
        CHECK(recovered_view.last_modified_time() == first);
        CHECK_FALSE(recovered_view.modified());
        CHECK(recovered_view.as_list().size() == 0);
    }

    SECTION("nested fixed-empty interior REF inside TSB")
    {
        const auto *src_bundle =
            registry.tsb("CheckpointNestedEmptyRefSrc", {{"a", reference}, {"empty", ref_empty}});
        const auto *dst_bundle =
            registry.tsb("CheckpointNestedEmptyRefDst", {{"a", scalar}, {"empty", val_empty}});

        TSOutput target{scalar};
        TSOutput source{src_bundle};
        write(target.view(first), Value{Int{42}}, first);
        {
            auto data   = source.data_view();
            auto bundle = data.as_bundle();
            static_cast<void>(bundle.field("a").begin_mutation(first).copy_value_from(
                Value{TimeSeriesReference::peered(target.view(first))}.view()));
            bundle.field("empty").begin_mutation(first).mark_empty_delta();
        }
        const auto adapted = source.view(first).binding_for(*dst_bundle);
        const auto images  = source.capture_checkpoint_alternatives();
        REQUIRE(images.size() == 1);

        TSOutput restored_target{scalar};
        restore_ts_checkpoint(restored_target.data_view(), capture_ts_checkpoint(target.data_view()));
        TSOutput restored_source{src_bundle};
        {
            auto src_data   = source.data_view();
            auto src_bundle_view = src_data.as_bundle();
            auto data       = restored_source.data_view();
            auto bundle     = data.as_bundle();
            restore_ts_checkpoint(bundle.field("empty"), capture_ts_checkpoint(src_bundle_view.field("empty")));
            static_cast<void>(bundle.field("a").begin_mutation(first).copy_value_from(
                Value{TimeSeriesReference::peered(restored_target.view(first))}.view()));
        }
        const auto recovered = restored_source.checkpoint_binding_for(restored_source.view(resume), *dst_bundle);
        restored_source.restore_checkpoint_alternative(
            restored_source.view(resume), *dst_bundle, images[0].clocks, resume);
        {
            auto view = recovered.view(resume);
            auto b    = view.as_bundle();
            CHECK(b.field("a").valid());
            CHECK(b.field("a").value().checked_as<Int>() == 42);
            auto empty_field = b.field("empty");
            CHECK(empty_field.valid());
            CHECK(empty_field.last_modified_time() == first);
            CHECK(empty_field.as_list().size() == 0);
        }
        CHECK(recovered.view(resume).value().equals(adapted.view(resume).value()));
    }
}

// hgraph#2100: a requested bundle pairs its fields with the source by name, so
// restoring an interior adapter whose requested TSB lists the fields in another
// order must project each child from its own source field, not its plan position.
TEST_CASE("REF adapter checkpoint restores an interior adapter over a reordered requested bundle",
          "[checkpoint][reference]")
{
    auto       &registry  = TypeRegistry::instance();
    const auto *scalar    = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *reference = registry.ref(scalar);
    const auto *source_ab = registry.tsb("CheckpointReorderedRefSrc", {{"a", reference}, {"b", reference}});
    const auto *requested = registry.tsb("CheckpointReorderedRefDst", {{"b", scalar}, {"a", scalar}});
    const auto  first     = MIN_ST;
    const auto  resume    = MIN_ST + MIN_TD;

    const auto point = [&](TSOutput &source, TSOutput &a, TSOutput &b) {
        auto data   = source.data_view();
        auto bundle = data.as_bundle();
        static_cast<void>(bundle.field("a").begin_mutation(first).copy_value_from(
            Value{TimeSeriesReference::peered(a.view(first))}.view()));
        static_cast<void>(bundle.field("b").begin_mutation(first).copy_value_from(
            Value{TimeSeriesReference::peered(b.view(first))}.view()));
    };

    TSOutput a{scalar}, b{scalar}, source{source_ab};
    write(a.view(first), Value{Int{1}}, first);
    write(b.view(first), Value{Int{2}}, first);
    point(source, a, b);
    const auto adapted = source.view(first).binding_for(*requested);
    {
        auto whole = adapted.view(first);
        auto view  = whole.as_bundle();
        REQUIRE(view.field("a").value().checked_as<Int>() == 1);
        REQUIRE(view.field("b").value().checked_as<Int>() == 2);
    }
    const auto images = source.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);

    TSOutput restored_a{scalar}, restored_b{scalar}, restored_source{source_ab};
    restore_ts_checkpoint(restored_a.data_view(), capture_ts_checkpoint(a.data_view()));
    restore_ts_checkpoint(restored_b.data_view(), capture_ts_checkpoint(b.data_view()));
    point(restored_source, restored_a, restored_b);
    const auto recovered = restored_source.checkpoint_binding_for(restored_source.view(resume), *requested);
    AdapterObserver observer;
    recovered.data_view().subscribe(&observer);
    REQUIRE_NOTHROW(restored_source.restore_checkpoint_alternative(
        restored_source.view(resume), *requested, images[0].clocks, resume));
    CHECK(observer.notifications == 0);
    {
        auto whole = recovered.view(resume);
        auto view  = whole.as_bundle();
        CHECK(view.field("a").value().checked_as<Int>() == 1);
        CHECK(view.field("b").value().checked_as<Int>() == 2);
        CHECK_FALSE(view.field("a").modified());
        CHECK_FALSE(view.field("b").modified());
    }
    // Each child stays bound to its own restored target.
    write(restored_b.view(resume), Value{Int{3}}, resume);
    {
        auto whole = recovered.view(resume);
        auto view  = whole.as_bundle();
        CHECK(view.field("b").value().checked_as<Int>() == 3);
        CHECK(view.field("b").modified());
        CHECK(view.field("a").value().checked_as<Int>() == 1);
        CHECK_FALSE(view.field("a").modified());
    }
    recovered.data_view().unsubscribe(&observer);
}

// hgraph#2169: the from-REF expander pairs requested bundle fields with the
// designated output (or non-peered reference items) by name. Checkpoint
// restore must project each plan child from its recorded source index rather
// than its plan position, for a peered designation and a non-peered reference.
TEST_CASE("REF adapter checkpoint restores a reordered from-REF bundle from a peered designation",
          "[checkpoint][reference]")
{
    auto       &registry  = TypeRegistry::instance();
    const auto *scalar    = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *source_ab = registry.tsb("CheckpointFromRefReorderSrc2169", {{"a", scalar}, {"b", scalar}});
    const auto *requested = registry.tsb("CheckpointFromRefReorderDst2169", {{"b", scalar}, {"a", scalar}});
    const auto *reference_schema = registry.ref(source_ab);
    const auto  first     = MIN_ST;
    const auto  resume    = MIN_ST + MIN_TD;
    const auto  tick_a    = MIN_ST + 2 * MIN_TD;
    const auto  tick_b    = MIN_ST + 3 * MIN_TD;

    TSOutput source{source_ab};
    write(source.view(first).indexed_child_at(0), Value{Int{1}}, first);
    write(source.view(first).indexed_child_at(1), Value{Int{2}}, first);
    TSOutput selected{reference_schema};
    const auto designation = TimeSeriesReference::peered(source.view(first));
    write(selected.view(first), Value{designation}, first);
    const auto adapted = selected.view(first).binding_for(*requested);
    {
        auto whole = adapted.view(first);
        auto view  = whole.as_bundle();
        REQUIRE(view.field("b").value().checked_as<Int>() == 2);
        REQUIRE(view.field("a").value().checked_as<Int>() == 1);
    }
    const auto images = selected.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);

    TSOutput restored{reference_schema};
    const auto recovered = restored.checkpoint_binding_for(restored.view(resume), *requested);
    import_reference(restored, designation, first);
    restored.restore_checkpoint_alternative(restored.view(resume), *requested, images[0].clocks, resume);
    {
        auto whole = recovered.view(resume);
        auto view  = whole.as_bundle();
        CHECK(view.field("b").value().checked_as<Int>() == 2);
        CHECK(view.field("a").value().checked_as<Int>() == 1);
        CHECK_FALSE(view.field("b").modified());
        CHECK_FALSE(view.field("a").modified());
    }

    write(source.view(tick_a).indexed_child_at(0), Value{Int{11}}, tick_a);
    {
        auto whole = recovered.view(tick_a);
        auto view  = whole.as_bundle();
        CHECK(view.field("a").value().checked_as<Int>() == 11);
        CHECK(view.field("a").modified());
        CHECK(view.field("b").value().checked_as<Int>() == 2);
        CHECK_FALSE(view.field("b").modified());
    }
    write(source.view(tick_b).indexed_child_at(1), Value{Int{22}}, tick_b);
    {
        auto whole = recovered.view(tick_b);
        auto view  = whole.as_bundle();
        CHECK(view.field("b").value().checked_as<Int>() == 22);
        CHECK(view.field("b").modified());
        CHECK(view.field("a").value().checked_as<Int>() == 11);
        CHECK_FALSE(view.field("a").modified());
    }
}

TEST_CASE("REF adapter checkpoint restores a reordered from-REF bundle from a non-peered reference",
          "[checkpoint][reference]")
{
    auto       &registry  = TypeRegistry::instance();
    const auto *scalar    = registry.ts(scalar_descriptor<Int>::value_meta());
    const auto *source_ab = registry.tsb("CheckpointFromRefNonPeeredSrc2169", {{"a", scalar}, {"b", scalar}});
    const auto *requested = registry.tsb("CheckpointFromRefNonPeeredDst2169", {{"b", scalar}, {"a", scalar}});
    const auto *reference_schema = registry.ref(source_ab);
    const auto  first     = MIN_ST;
    const auto  resume    = MIN_ST + MIN_TD;
    const auto  tick_a    = MIN_ST + 2 * MIN_TD;
    const auto  tick_b    = MIN_ST + 3 * MIN_TD;

    TSOutput target_a{scalar}, target_b{scalar};
    write(target_a.view(first), Value{Int{1}}, first);
    write(target_b.view(first), Value{Int{2}}, first);
    const auto reference = TimeSeriesReference::non_peered(
        source_ab,
        {TimeSeriesReference::peered(target_a.view(first)),
         TimeSeriesReference::peered(target_b.view(first))});
    TSOutput selected{reference_schema};
    write(selected.view(first), Value{reference}, first);
    const auto adapted = selected.view(first).binding_for(*requested);
    {
        auto whole = adapted.view(first);
        auto view  = whole.as_bundle();
        REQUIRE(view.field("b").value().checked_as<Int>() == 2);
        REQUIRE(view.field("a").value().checked_as<Int>() == 1);
    }
    const auto images = selected.capture_checkpoint_alternatives();
    REQUIRE(images.size() == 1);

    TSOutput restored{reference_schema};
    const auto recovered = restored.checkpoint_binding_for(restored.view(resume), *requested);
    import_reference(restored, reference, first);
    restored.restore_checkpoint_alternative(restored.view(resume), *requested, images[0].clocks, resume);
    {
        auto whole = recovered.view(resume);
        auto view  = whole.as_bundle();
        CHECK(view.field("b").value().checked_as<Int>() == 2);
        CHECK(view.field("a").value().checked_as<Int>() == 1);
        CHECK_FALSE(view.field("b").modified());
        CHECK_FALSE(view.field("a").modified());
    }

    write(target_a.view(tick_a), Value{Int{11}}, tick_a);
    {
        auto whole = recovered.view(tick_a);
        auto view  = whole.as_bundle();
        CHECK(view.field("a").value().checked_as<Int>() == 11);
        CHECK(view.field("a").modified());
        CHECK(view.field("b").value().checked_as<Int>() == 2);
        CHECK_FALSE(view.field("b").modified());
    }
    write(target_b.view(tick_b), Value{Int{22}}, tick_b);
    {
        auto whole = recovered.view(tick_b);
        auto view  = whole.as_bundle();
        CHECK(view.field("b").value().checked_as<Int>() == 22);
        CHECK(view.field("b").modified());
        CHECK(view.field("a").value().checked_as<Int>() == 11);
        CHECK_FALSE(view.field("a").modified());
    }
}
