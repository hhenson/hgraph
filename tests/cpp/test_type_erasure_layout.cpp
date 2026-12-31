#include <hgraph/runtime/runtime.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_meta_data.h>
#include <hgraph/types/metadata/type_realization.h>
#include <hgraph/types/subgraph_wiring.h>
#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_input.h>
#include <hgraph/types/time_series/ts_output.h>
#include <hgraph/types/type_pointer.h>
#include <hgraph/types/utils/memory_utils.h>
#include <hgraph/types/value/polymorphic_value_type.h>
#include <hgraph/types/value/value.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers.hpp>

#include <array>
#include <bit>
#include <cstddef>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace
{
    template <typename View>
    concept HasNoArgumentRemovedValue = requires(const View &view) {
        view.has_removed_value();
        view.removed_value();
    };
}  // namespace

TEST_CASE("current type-erasure records retain their baseline layouts")
{
    using namespace hgraph;

    static_assert(sizeof(ValueTypeRef) == sizeof(void *));
    static_assert(alignof(ValueTypeRef) == alignof(void *));
    static_assert(std::is_standard_layout_v<ValueTypeRef>);
    static_assert(std::is_trivially_copyable_v<ValueTypeRef>);
    static_assert(sizeof(NodeTypeRef) == sizeof(void *));
    static_assert(std::is_trivially_copyable_v<NodeTypeRef>);
    // ABI 10 adds declarative wiring input activity inspection.
    static_assert(NODE_OPS_ABI_VERSION == 10);
    static_assert(std::is_standard_layout_v<ChildGraphInspectionOps>);
    static_assert(std::is_trivially_copyable_v<ChildGraphInspectionOps>);
    static_assert(sizeof(GraphTypeRef) == sizeof(void *));
    static_assert(std::is_trivially_copyable_v<GraphTypeRef>);
    static_assert(GRAPH_OPS_ABI_VERSION == 11);
    static_assert(sizeof(ExecutorTypeRef) == sizeof(void *));
    static_assert(std::is_trivially_copyable_v<ExecutorTypeRef>);
    // ABI 6 adds external_start/step/stop for the ExternallyDriven mode.
    static_assert(EXECUTOR_OPS_ABI_VERSION == 7);
    static_assert(sizeof(ClockTypeRef) == sizeof(void *));
    static_assert(std::is_trivially_copyable_v<ClockTypeRef>);
    static_assert(sizeof(ValueView) == sizeof(void *) * 2);
    static_assert(sizeof(Value) == sizeof(void *) * 3);
    static_assert(sizeof(PolymorphicValueType) == sizeof(void *) * 2);
    static_assert(std::is_standard_layout_v<PolymorphicValueType>);
    static_assert(sizeof(AnyPtr) == sizeof(void *) * 2);
    static_assert(sizeof(TypedPtr<TypeFamily::Value>) == sizeof(void *) * 2);
    static_assert(sizeof(NodePtr) == sizeof(void *) * 2);
    static_assert(sizeof(GraphPtr) == sizeof(void *) * 2);
    static_assert(sizeof(ExecutorPtr) == sizeof(void *) * 2);
    static_assert(sizeof(ClockPtr) == sizeof(void *) * 2);
    static_assert(sizeof(NodeView) == sizeof(void *) * 2);
    static_assert(sizeof(GraphView) == sizeof(void *) * 2);
    static_assert(sizeof(GraphExecutorView) == sizeof(void *) * 2);
    static_assert(sizeof(EvaluationClockView) == sizeof(void *) * 2);
    static_assert(sizeof(NodeValue) == sizeof(void *) * 3);
    static_assert(sizeof(GraphValue) == sizeof(void *) * 5);
    static_assert(sizeof(GraphExecutorValue) == sizeof(void *) * 3);
    static_assert(GraphValue::debug_pointer_offset() == 0);

    // Every borrowed TSData cursor is the common two-word type/data pointer.
    static_assert(sizeof(TSDataStorageRef<>) == sizeof(void *) * 2);
    static_assert(sizeof(IndexedTSDataStorageRef) == sizeof(void *) * 2);
    static_assert(sizeof(TSSDataStorageRef) == sizeof(void *) * 2);
    static_assert(sizeof(TSDDataStorageRef) == sizeof(void *) * 2);
    static_assert(sizeof(TSWDataStorageRef) == sizeof(void *) * 2);
    static_assert(!HasNoArgumentRemovedValue<TSWDataView>);
    static_assert(HasNoArgumentRemovedValue<TSWInputView>);
    static_assert(sizeof(TSDataView) == sizeof(void *) * 2);
    // ABI 18 extends the checkpoint image with compact window timestamps.
    // ABI 16: TSDataLayout records the portable delta type
    // (canonical_delta_binding) beside the storage's delta surface, so delta
    // capture builds without the realization snapshot. ABI 15 (RFC 0035):
    // the Python-authoring table pointer is gone; a strategy records only its
    // family (python_family, ABI 14) and the bridge maps it to the table.
    // ABI 13 made the Python slots unconditional and opaque.
    // ABI 24 distinguishes explicit empty sparse publications from child notifications.
    // ABI 28 adds sparse range cursors and bounds dictionary modified-slot searches.
    // ABI 29 adds the list removal range, including invalidations in place.
    // ABI 30 adds duration-window expiry and canonical change projections.
    // ABI 31 adds the producer current-state delta view.
    // ABI 32 adds sample_has_delta (a window's sample has no delta).
    // ABI 33 adds the set removal lookup by key.
    // ABI 34 adds moved_delta_to_python_impl (hgraph#2620).
    // ABI 35 changes the indexed resize callback without changing its size.
    // ABI 36 changes the target-link record, not this table.
    static_assert(TS_DATA_OPS_ABI_VERSION == 36);
    using ResizeFn = void (*)(const void *, void *, std::size_t, DateTime, TSLRegrowth);
    static_assert(std::is_same_v<decltype(IndexedTSDataOps::resize_impl), ResizeFn>);
    static_assert(sizeof(TSWDataOps) == sizeof(TSDataOps) + 18 * sizeof(void *),
                  "TSWDataOps changed shape: update the TSData ABI ledger");
    static_assert(sizeof(TSDataOps) == 304,
                  "TSDataOps changed shape: bump TS_DATA_OPS_ABI_VERSION and this size");
    static_assert(std::is_same_v<decltype(TSDataLayout::canonical_delta_binding), ValueTypeRef>);
    static_assert(std::is_same_v<decltype(TSDataOps::python_family), PythonTSDataFamily>);
    static_assert(std::is_same_v<decltype(TSDataOps::to_python_impl), PyNewRef (*)(const void *, const void *)>);
    // ABI 12: keyed and window TSData projections keep binding and memory together.
    using KeyAtSlotFn = ValueView (*)(const void *, const void *, std::size_t);
    using WindowElementFn = ValueView (*)(const void *, const void *, std::size_t);
    static_assert(std::is_same_v<decltype(TSSDataOps::key_at_slot_impl), KeyAtSlotFn>);
    static_assert(std::is_same_v<decltype(TSWDataOps::element_at_impl), WindowElementFn>);
    static_assert(std::is_same_v<decltype(TSWDataOps::time_element_at_impl), WindowElementFn>);
    static_assert(sizeof(TSRoleTypeRef) == sizeof(void *));
    static_assert(sizeof(TSDataObserverSet) == sizeof(void *));
    static_assert(sizeof(TSData) == sizeof(void *) * 3);
    static_assert(sizeof(TSParentLink) == sizeof(void *) * 3);
    static_assert(sizeof(TSDataTracking) == sizeof(void *) * 6);
    static_assert(sizeof(TimeSeriesReference) == sizeof(void *) * 5);
#if defined(__APPLE__) && defined(__aarch64__)
    // 272 -> 280: heterogeneous realized keys store the value binding
    // (m_value_binding) so keys hash/compare through the bound ValueOps.
    static_assert(sizeof(KeySlotStore) <= 280);
    static_assert(sizeof(KeyMirroredValueSlotStore) <= 208);
    static_assert(sizeof(TSDProxySlotSync) <= 24);
    static_assert(sizeof(TSDProxy) <= 400);
#endif
    static_assert(sizeof(TSOutputHandle) == sizeof(void *) * 3);
    static_assert(sizeof(TSOutputView) == sizeof(void *) * 4);
    // 8 -> 9 words (RFC 0008 stage 5 amendment): the input cursor carries a
    // non-owning prepared-route pointer (null outside the prepared path).
    // 9 -> 10 words (access-path audit O7): the cursor caches the resolved
    // link-storage pointer, turning the per-read flag-dispatch + storage
    // access hop into a per-cursor cost.
    static_assert(sizeof(TSInputView) == sizeof(void *) * 10);
    static_assert(sizeof(IndexedTSDataView) == sizeof(void *) * 2);
    static_assert(sizeof(TSBDataView) == sizeof(void *) * 2);
    static_assert(sizeof(TSLDataView) == sizeof(void *) * 2);
    static_assert(sizeof(TSBOutputView) == sizeof(void *) * 4);
    static_assert(sizeof(TSLOutputView) == sizeof(void *) * 4);
    static_assert(sizeof(TSBInputView) == sizeof(void *) * 10);
    static_assert(sizeof(TSLInputView) == sizeof(void *) * 10);
    static_assert(sizeof(TSOutput) == sizeof(void *) * 5);
    static_assert(sizeof(TSInput) == sizeof(void *) * 7);
    static_assert(sizeof(FixedTSDataFieldLayout) == sizeof(void *) * 3);
    static_assert(sizeof(FixedTSBDataLayout) == sizeof(void *) * 8);
    static_assert(sizeof(FixedTSLDataLayout) == sizeof(void *) * 11);

    using RawHandle = MemoryUtils::ErasedOwner<>;
    static_assert(sizeof(RawHandle) == sizeof(void *) * 3);
    static_assert(alignof(RawHandle) == alignof(void *));

    SUCCEED("compile-time type-erasure layout assertions passed");
}

TEST_CASE("polymorphic value type owner keeps a canonical no-op state")
{
    using namespace hgraph;

    PolymorphicValueType original;
    CHECK_FALSE(original.binding());
    PolymorphicValueType moved{std::move(original)};
    CHECK_FALSE(moved.binding());
    CHECK_FALSE(original.binding());
}

TEST_CASE("value type boundary rejects previous ops ABI records")
{
    using namespace hgraph;

    const auto type = TypeRegistry::instance().scalar_type<Int>();
    REQUIRE(ValueTypeRef::checked(type.typed_null().to_any()) == type);
    auto stale = *type.record();
    stale.ops_abi_version = VALUE_OPS_ABI_VERSION - 1;
    REQUIRE_THROWS_WITH(ValueTypeRef::checked(AnyPtr::typed_null(stale)),
                        "ValueTypeRef requires value ops ABI version " + std::to_string(VALUE_OPS_ABI_VERSION));
    // This table cannot be registered: ABI rejection must precede reading kind.
    const ValueOps unusable_ops{};
    REQUIRE_THROWS_WITH(intern_value_type(*type.schema(), type.checked_plan(), unusable_ops, nullptr, VALUE_OPS_ABI_VERSION - 1),
                        "intern_value_type requires value ops ABI version " + std::to_string(VALUE_OPS_ABI_VERSION));
}

TEST_CASE("time-series type boundaries reject previous ops ABI records")
{
    using namespace hgraph;

    auto &registry = TypeRegistry::instance();
    const auto *schema = registry.ts(registry.scalar_type<Int>().schema());
    auto &factory = TSDataPlanFactory::instance();
    TSInput input{TSInputBuilderFactory::checked_builder_for(*schema, TSEndpointSchema::local(schema))};
    for (const auto type : {factory.data_type_for(schema).as_role(),
                            input.type_ref().as_role(), factory.output_type_for(schema).as_role()})
    {
        CAPTURE(type.role());
        REQUIRE(TSRoleTypeRef::checked(AnyPtr::typed_null(*type.record())) == type);
        auto stale = *type.record();
        stale.ops_abi_version = TS_DATA_OPS_ABI_VERSION - 1;
        REQUIRE_THROWS_WITH(TSRoleTypeRef::checked(AnyPtr::typed_null(stale)),
                            "TSRoleTypeRef requires TSData ops ABI version " + std::to_string(TS_DATA_OPS_ABI_VERSION));
        // Its layout operation throws: reject the ABI before calling it.
        const TSDataOps unusable_ops{};
        REQUIRE_THROWS_WITH(intern_ts_type(*schema, type.role(), type.checked_plan(), unusable_ops, {}, TS_DATA_OPS_ABI_VERSION - 1),
                            "intern_ts_type requires TSData ops ABI version " + std::to_string(TS_DATA_OPS_ABI_VERSION));
    }
}

TEST_CASE("polymorphic shared storage adds no graph-owned cache field")
{
    using namespace hgraph;

    GraphBuilder inline_builder;
    const auto inline_root = inline_builder.root_type();
    const auto inline_nested = inline_builder.nested_type();
    REQUIRE(inline_root.checked_plan().find_component(
                "compound_scalar_storage") == nullptr);
    REQUIRE(inline_nested.checked_plan().find_component(
                "compound_scalar_storage") == nullptr);

    GraphBuilder pooled_builder;
    set_pooled_compound_scalar_storage(pooled_builder.global_state());
    const auto pooled_root = pooled_builder.root_type();
    const auto pooled_nested = pooled_builder.nested_type();
    REQUIRE(pooled_root.checked_plan().find_component(
                "compound_scalar_storage") == nullptr);
    REQUIRE(pooled_nested.checked_plan().find_component(
                "compound_scalar_storage") == nullptr);
    REQUIRE(pooled_root.checked_plan().layout.size ==
            inline_root.checked_plan().layout.size);
    REQUIRE(pooled_nested.checked_plan().layout.size ==
            inline_nested.checked_plan().layout.size);
    REQUIRE(pooled_root != inline_root);
    REQUIRE(pooled_nested != inline_nested);

}

TEST_CASE("compiled child graphs inherit pooled realization without owning state")
{
    using namespace hgraph;

    GlobalState state;
    set_pooled_compound_scalar_storage(state.view());
    GlobalContext context{state};
    Wiring child{WiringKind::SubGraph};
    CompiledSubGraph compiled =
        std::move(child).finish_subgraph(std::nullopt, {});

    REQUIRE(compiled.graph_builder.type_realization()
                ->pooled_compound_storage_enabled());
    REQUIRE(compiled.graph_builder.nested_type()
                .checked_plan()
                .find_component("compound_scalar_storage") == nullptr);
    REQUIRE(type_realization_options(compiled.graph_builder.global_state())
                .polymorphic_compound_storage ==
            PolymorphicCompoundStoragePolicy::Inline);
}

TEST_CASE("dynamic TSL and TSW physical plans retain their baseline layouts")
{
    using namespace hgraph;

    auto       &registry = TypeRegistry::instance();
    auto       &factory  = TSDataPlanFactory::instance();
    const auto *integer  = registry.register_scalar<std::int32_t>("type_erasure_layout_int32");
    const auto *ts       = registry.ts(integer);

    const auto *dynamic_schema = registry.tsl(ts);
    const auto *tick_schema = registry.tsw(integer, 3, 1);
    const auto *duration_schema = registry.tsw_duration(integer, TimeDelta{3}, TimeDelta{1});
    const std::array schemas{dynamic_schema, tick_schema, duration_schema};

    for (const auto *schema : schemas)
    {
        const auto data = factory.data_type_for(schema);
        const auto output = factory.output_type_for(schema);
        TSInput owned{TSInputBuilderFactory::checked_builder_for(
            *schema, TSEndpointSchema::local(schema))};
        const auto input = owned.type_ref();
        const auto &plan = data.checked_plan();

        REQUIRE(data.plan() == output.plan());
        REQUIRE(data.plan() == input.plan());
        REQUIRE(plan.layout.valid());
        REQUIRE(plan.layout.size > 0);
        REQUIRE(std::has_single_bit(plan.layout.alignment));
        REQUIRE(plan.layout.size % plan.layout.alignment == 0);

        const std::array role_types{data.as_role(), input.as_role(), output.as_role()};
        for (const auto role_type : role_types)
        {
            const auto &ops = role_type.ops_ref();
            const auto *common = ops.layout_impl(ops.context);
            REQUIRE(common != nullptr);
            REQUIRE(common->value_binding);
            REQUIRE(common->delta_binding);
            REQUIRE(common->value_offset < plan.layout.size);
            REQUIRE(common->tracking_offset < plan.layout.size);

            if (schema->kind == TSTypeKind::TSL)
            {
                const auto &layout = static_cast<const FixedTSLDataLayout &>(*common);
                REQUIRE(layout.element_type.record() != nullptr);
                REQUIRE(layout.element_type.role() == role_type.role());
                REQUIRE(layout.element_layout != nullptr);
                REQUIRE(layout.element_count == 0);
            }
            else
            {
                const auto &layout = static_cast<const TSWDataLayout &>(*common);
                REQUIRE(layout.element_binding);
                REQUIRE(layout.time_binding);
                if (schema->is_duration_based())
                {
                    const auto &duration = static_cast<const TimeTSWDataLayout &>(layout);
                    REQUIRE(duration.time_range == TimeDelta{3});
                    REQUIRE(duration.min_time_range == TimeDelta{1});
                }
                else
                {
                    const auto &tick = static_cast<const SizeTSWDataLayout &>(layout);
                    REQUIRE(tick.period == 3);
                    REQUIRE(tick.min_period == 1);
                }
            }
        }
    }

    TSData fresh_list{factory.data_type_for(dynamic_schema)};
    const auto empty_storage = fresh_list.view().dynamic_storage_metrics();
    CHECK(empty_storage.live_bytes == 0);
    CHECK(empty_storage.reserved_bytes == 0);

#if defined(__APPLE__) && defined(__aarch64__)
    const auto &dynamic = factory.data_type_for(dynamic_schema).checked_plan();
    // Per-position owners, ordinal keys and ring links share one vector.
    // Its empty header fits the validity cache, ring tail and evaluation time
    // within the existing 128-byte growing-list storage budget.
    REQUIRE(dynamic.layout.size == 128);
    REQUIRE(dynamic.layout.alignment == 8);
#endif

    // For ordinary 64-bit release libraries the former 144-byte window gains
    // 24 bytes for the first removal's original time, tick flags and the
    // single/batch discriminator, plus one pointer for lazy delta projection.
    if constexpr (sizeof(void *) == 8 && sizeof(std::vector<Int>) == 3 * sizeof(void *))
    {
        for (const auto *schema : {tick_schema, duration_schema})
        {
            CAPTURE(schema->is_duration_based());
            const auto &window = factory.data_type_for(schema).checked_plan();
            CHECK(window.layout.size == 176);
            CHECK(window.layout.alignment == 8);
        }
    }
}

TEST_CASE("value ops discriminator has a fixed byte ABI at offset zero")
{
    using namespace hgraph;

    static_assert(sizeof(ValueOpsKind) == 1);
    static_assert(offsetof(ValueOps, kind) == 0);
    static_assert(std::is_same_v<decltype(VALUE_OPS_ABI_VERSION), const std::uint16_t>);
    // ABI 8: repr_string_impl added for the container element spelling. The
    // Python slots stay unconditional and opaque (ABI 7, RFC 0035).
    //
    // This pin exists because a field added to ValueOps silently changes the
    // table every compiled extension reads: a stale hgraph-web took the wrong
    // slots and seventeen web-adaptor tests failed with symptoms pointing
    // nowhere near the value layer. Bump it deliberately, and bump
    // VALUE_OPS_ABI_VERSION with it so the mismatch is refused at load.
    // ABI 10 adds clear_element to IndexedValueOps and shifts derived tables.
    // ABI 12 adds value_view_at to MapValueOps and shifts MutableMapValueOps.
    // ABI 13 adds value_view_at_index to the same table.
    static_assert(VALUE_OPS_ABI_VERSION == 13);
    static_assert(sizeof(IndexedValueOps) == 248,
                  "IndexedValueOps changed shape: bump VALUE_OPS_ABI_VERSION and this size");
    static_assert(sizeof(MapValueOps) == 328,
                  "MapValueOps changed shape: bump VALUE_OPS_ABI_VERSION and this size");

    // Pinning the version alone does NOT catch the failure it exists for.
    // Removing format_string_impl and repr_string_impl shifted every slot
    // after them while the constant stayed at 8, and this assertion agreed
    // with the stale value, so a separately built extension would have been
    // accepted against an incompatible table. The SIZE is what actually
    // changes when the layout does, so pin that too: a field added or removed
    // fails here and the version has to move with it.
    static_assert(sizeof(ValueOps) == VALUE_OPS_EXPECTED_SIZE,
                  "ValueOps changed shape: bump VALUE_OPS_ABI_VERSION and this size, "
                  "and rebuild every extension (uv sync --reinstall over the workspace)");
    static_assert(std::is_same_v<decltype(ValueOps::to_python_impl), PyNewRef (*)(const void *, const void *)>);
    static_assert(std::is_same_v<decltype(ValueOps::from_python_impl),
                                 void (*)(const void *, const ValueTypeRef &, void *, PyRef)>);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::Invalid) == 0);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::Base) == 1);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::Indexed) == 2);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::List) == 3);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::MutableList) == 4);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::CyclicBuffer) == 5);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::Queue) == 6);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::Set) == 7);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::MutableSet) == 8);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::Map) == 9);
    static_assert(static_cast<std::uint8_t>(ValueOpsKind::MutableMap) == 10);

    SUCCEED("compile-time value ops ABI assertions passed");
}

TEST_CASE("value schemas expose the unified schema header as their standard-layout prefix")
{
    using namespace hgraph;

    static_assert(std::is_standard_layout_v<ValueTypeMetaData>);
    static_assert(offsetof(ValueTypeMetaData, header) == 0);
    static_assert(offsetof(ValueTypeMetaData, flags) == sizeof(SchemaHeader));
    static_assert(!std::is_base_of_v<TypeMetaData, ValueTypeMetaData>);
    static_assert(!std::is_convertible_v<const ValueTypeMetaData *, const TypeMetaData *>);

    static_assert(std::is_standard_layout_v<TSValueTypeMetaData>);
    static_assert(offsetof(TSValueTypeMetaData, header) == 0);
    static_assert(!std::is_base_of_v<TypeMetaData, TSValueTypeMetaData>);
    static_assert(!std::is_convertible_v<const TSValueTypeMetaData *, const TypeMetaData *>);
    static_assert(sizeof(TSRoleTypeRef) == sizeof(void *));
    static_assert(sizeof(TSDataTypeRef) == sizeof(void *));
    static_assert(sizeof(TSInputTypeRef) == sizeof(void *));
    static_assert(sizeof(TSOutputTypeRef) == sizeof(void *));
    static_assert(sizeof(TSDataPtr) == sizeof(void *) * 2);
    static_assert(sizeof(TSInputPtr) == sizeof(void *) * 2);
    static_assert(sizeof(TSOutputPtr) == sizeof(void *) * 2);

    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Atomic) == 0);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Tuple) == 1);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Bundle) == 2);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::List) == 3);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Set) == 4);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Map) == 5);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::CyclicBuffer) == 6);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Queue) == 7);
    static_assert(static_cast<std::uint8_t>(ValueTypeKind::Any) == 8);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::TS) == 0);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::TSS) == 1);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::TSD) == 2);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::TSL) == 3);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::TSW) == 4);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::TSB) == 5);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::REF) == 6);
    static_assert(static_cast<std::uint8_t>(TSTypeKind::SIGNAL) == 7);

    const auto *meta = TypeRegistry::instance().value_type("int");
    REQUIRE(meta != nullptr);
    REQUIRE(&meta->schema_header() == reinterpret_cast<const SchemaHeader *>(meta));
    REQUIRE(meta->schema_header().valid());
    REQUIRE(meta->schema_header().family == TypeFamily::Value);
    REQUIRE(meta->schema_header().kind == static_cast<TypeKind>(meta->value_kind()));

    ValueTypeMetaData invalid{ValueTypeKind::Atomic, ValueTypeFlags::None, "invalid"};
    invalid.header.kind = static_cast<TypeKind>(ValueTypeKind::Optional) + 1;
    REQUIRE_FALSE(invalid.try_value_kind().has_value());
    REQUIRE_FALSE(try_value_type_kind(invalid.header.kind).has_value());
    REQUIRE_THROWS_AS(invalid.value_kind(), std::invalid_argument);
}
