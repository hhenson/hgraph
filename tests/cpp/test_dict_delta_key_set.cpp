// hgraph#2168: a dictionary delta's modified map answers ``keys()`` and
// ``key_set()`` from the same keys. With two live keys and one updated, the
// modified map holds one key; ``key_set()`` used to return both live keys.
// Developer guide: data_structures/plans_and_ops/erased_types.rst
// (``MapView::key_set``).

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_data/proxy.h>
#include <hgraph/types/value/specialized_views.h>
#include <hgraph/types/value/value.h>

#include <cstdint>
#include <optional>
#include <set>
#include <stdexcept>

namespace
{
    // The proxy's child mirrors the source child's value, so a source update ticks it.
    void copy_source_value(hgraph::TSDProxy &, std::size_t, const hgraph::TSDataView &target,
                           const hgraph::TSDataView &source, hgraph::DateTime modified_time, const void *)
    {
        if (!target.begin_mutation(modified_time).copy_value_from(source.value()))
        {
            throw std::logic_error("test child builder did not copy the source value");
        }
    }

    bool source_value_matches(const hgraph::TSDProxy &, std::size_t, const hgraph::TSDataView &target,
                              const hgraph::TSDataView &source, const void *)
    {
        return target.value() == source.value();
    }

    const hgraph::TSDProxyValueOps key_child_ops{&copy_source_value, &source_value_matches};

    std::set<std::int32_t> keys_of(const hgraph::MapView &map)
    {
        std::set<std::int32_t> result;
        for (const auto key : map.keys()) { result.insert(key.checked_as<std::int32_t>()); }
        return result;
    }

    std::set<std::int32_t> key_set_of(const hgraph::SetView &set)
    {
        std::set<std::int32_t> result;
        for (const auto key : set) { result.insert(key.checked_as<std::int32_t>()); }
        return result;
    }
}  // namespace

TEST_CASE("A dictionary delta's modified map holds the same keys in keys() and key_set()", "[ts_data][dict_delta]")
{
    using namespace hgraph;

    enum class Reader { Slot, KeyProjection, Proxy };
    const auto reader = GENERATE(Reader::Slot, Reader::KeyProjection, Reader::Proxy);
    CAPTURE(static_cast<int>(reader));

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = registry.register_scalar<std::int32_t>("int32");
    const auto *ts       = registry.ts(integer);
    const auto *tsd      = registry.tsd(integer, ts);
    const auto  element  = TSDataPlanFactory::instance().data_type_for(ts);

    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    auto   source_view = source.view();
    auto   dict        = source_view.as_dict();

    const Value one{1}, two{2}, updated{20};
    const auto  t1 = MIN_ST;
    const auto  t2 = t1 + TimeDelta{1};
    {
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.at(one.view()).begin_mutation(t1).copy_value_from(one.view()));
        REQUIRE(mutation.at(two.view()).begin_mutation(t1).copy_value_from(two.view()));
    }

    std::optional<TSData> adapter;
    std::optional<TSData> proxy;
    const TSData         *reading_data = &source;
    if (reader == Reader::KeyProjection)
    {
        adapter.emplace(tsd_key_adapter_data_type_for(*tsd, element.as_role(),
                                                       ValuePlanFactory::instance().type_for(integer)));
        bind_tsd_key_adapter(adapter->view(), dict);
        reading_data = &*adapter;
    }
    else if (reader == Reader::Proxy)
    {
        proxy.emplace(tsd_proxy_data_type_for(*tsd, TSRoleTypeRef{element.as_role()},
                                              ValuePlanFactory::instance().type_for(integer)));
        auto proxy_view = proxy->view();
        bind_tsd_proxy(proxy_view, dict, &key_child_ops, nullptr, t1, TSDProxyChildRefresh::OnChildTick);
        reading_data = &*proxy;
    }
    auto reading = reading_data->view();

    // Update one of the two live keys.
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.at(one.view()).begin_mutation(t2).copy_value_from(updated.view()));
    }

    const auto delta    = reading.as_dict().delta_value(t2).as_bundle();
    const auto modified = delta.at("modified").as_map();

    const auto modified_keys = keys_of(modified);
    REQUIRE(modified_keys == std::set<std::int32_t>{1});

    const auto key_set = modified.key_set();
    CHECK(key_set_of(key_set) == modified_keys);
    CHECK(key_set.size() == modified_keys.size());
    CHECK(key_set.contains(one.view()));
    CHECK_FALSE(key_set.contains(two.view()));

    // The copy path reads the same keys.
    const Value copied{key_set};
    CHECK(key_set_of(copied.view().as_set()) == modified_keys);

    // The live map still answers both live keys.
    CHECK(key_set_of(reading.as_dict().value().as_map().key_set()) == std::set<std::int32_t>{1, 2});
}
