// hgraph#2243: a borrowed TSS or TSD delta bundle renders the same text as its
// detached copy. The detached un-named bundle quotes its field names
// (hgraph#2217, ``composite_value_to_string``); the borrowed delta formatters
// of the slot-backed set and dictionary, the key adapters (dictionary delta and
// key-set delta) and the dictionary proxy wrote them bare. Only the text is
// compared here: borrowed-vs-detached set delta hashing is hgraph#2167.
// Developer guide: data_structures/plans_and_ops/ops_catalogue.rst (the
// bundle ``to_string`` note).

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <hgraph/types/metadata/ts_data_plan_factory.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/metadata/value_plan_factory.h>
#include <hgraph/types/time_series/ts_data.h>
#include <hgraph/types/time_series/ts_data/key_adapter.h>
#include <hgraph/types/time_series/ts_data/proxy.h>
#include <hgraph/types/value/value.h>

#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

namespace
{
    using namespace hgraph;

    // Logical evaluation times; the tests mutate at these times and never
    // wait on a clock.
    const DateTime t1 = MIN_ST;
    const DateTime t2 = MIN_ST + TimeDelta{1};

    // The proxy's child mirrors the source child's value, so a source update ticks it.
    void copy_source_value(TSDProxy &, std::size_t, const TSDataView &target, const TSDataView &source,
                           DateTime modified_time, const void *)
    {
        if (!target.begin_mutation(modified_time).copy_value_from(source.value()))
        {
            throw std::logic_error("test child builder did not copy the source value");
        }
    }

    bool source_value_matches(const TSDProxy &, std::size_t, const TSDataView &target, const TSDataView &source,
                              const void *)
    {
        return target.value() == source.value();
    }

    const TSDProxyValueOps child_ops{&copy_source_value, &source_value_matches};

    // The borrowed delta and its detached copy render the same text, which
    // starts with the first field name quoted.
    void require_text_parity(const ValueView &borrowed, const std::string &prefix)
    {
        REQUIRE(borrowed.has_value());
        const Value detached{borrowed};
        const auto  text = borrowed.to_string();
        CAPTURE(text, detached.to_string());
        CHECK(text == detached.to_string());
        CHECK(text.starts_with(prefix));
    }

    [[nodiscard]] const ValueTypeMetaData *int32_schema()
    {
        return TypeRegistry::instance().register_scalar<std::int32_t>("int32");
    }
}  // namespace

TEST_CASE("A borrowed set delta renders as its detached copy", "[ts_data][to_string][hgraph#2243]")
{
    enum class Reader { Slot, KeyAdapter };
    const auto reader = GENERATE(Reader::Slot, Reader::KeyAdapter);
    CAPTURE(static_cast<int>(reader));

    const auto *integer = int32_schema();
    const auto *tss     = TypeRegistry::instance().tss(integer);

    TSData source{TSDataPlanFactory::instance().data_type_for(tss)};
    auto   source_view = source.view();
    auto   set         = source_view.as_set();

    const Value one{1}, two{2}, three{3};
    {
        auto mutation = set.begin_mutation(t1);
        REQUIRE(mutation.add(one.view()));
        REQUIRE(mutation.add(two.view()));
    }

    std::optional<TSData> adapter;
    const TSData         *reading_data = &source;
    if (reader == Reader::KeyAdapter)
    {
        adapter.emplace(tss_key_adapter_data_type_for(*tss, ValuePlanFactory::instance().type_for(integer)));
        bind_tss_key_adapter(adapter->view(), set);
        reading_data = &*adapter;
    }
    auto reading = reading_data->view();

    require_text_parity(reading.as_set().delta_value(t1), "{'added': ");

    // Add one key and remove another, so both fields hold an element.
    {
        auto mutation = set.begin_mutation(t2);
        REQUIRE(mutation.add(three.view()));
        REQUIRE(mutation.remove(one.view()));
    }
    const auto delta = reading.as_set().delta_value(t2);
    require_text_parity(delta, "{'added': ");
    CHECK(delta.to_string() == "{'added': {3}, 'removed': {1}}");
}

TEST_CASE("A borrowed dictionary delta and key-set delta render as their detached copies",
          "[ts_data][to_string][hgraph#2243]")
{
    enum class Reader { Slot, KeyAdapter, Proxy };
    const auto reader = GENERATE(Reader::Slot, Reader::KeyAdapter, Reader::Proxy);
    CAPTURE(static_cast<int>(reader));

    auto       &registry = TypeRegistry::instance();
    const auto *integer  = int32_schema();
    const auto *ts       = registry.ts(integer);
    const auto *tsd      = registry.tsd(integer, ts);
    const auto  element  = TSDataPlanFactory::instance().data_type_for(ts);
    const auto  key_type = ValuePlanFactory::instance().type_for(integer);

    TSData source{TSDataPlanFactory::instance().data_type_for(tsd)};
    auto   source_view = source.view();
    auto   dict        = source_view.as_dict();

    const Value one{1}, two{2}, three{3}, updated{20};
    {
        auto mutation = dict.begin_mutation(t1);
        REQUIRE(mutation.at(one.view()).begin_mutation(t1).copy_value_from(one.view()));
        REQUIRE(mutation.at(two.view()).begin_mutation(t1).copy_value_from(two.view()));
    }

    std::optional<TSData> adapted;
    const TSData         *reading_data = &source;
    if (reader == Reader::KeyAdapter)
    {
        adapted.emplace(tsd_key_adapter_data_type_for(*tsd, element.as_role(), key_type));
        bind_tsd_key_adapter(adapted->view(), dict);
        reading_data = &*adapted;
    }
    else if (reader == Reader::Proxy)
    {
        adapted.emplace(tsd_proxy_data_type_for(*tsd, TSRoleTypeRef{element.as_role()}, key_type));
        auto proxy_view = adapted->view();
        bind_tsd_proxy(proxy_view, dict, &child_ops, nullptr, t1, TSDProxyChildRefresh::OnChildTick);
        reading_data = &*adapted;
    }
    auto reading = reading_data->view();

    // Update one key, remove another and insert a third, so every field of
    // both deltas holds an element.
    {
        auto mutation = dict.begin_mutation(t2);
        REQUIRE(mutation.at(one.view()).begin_mutation(t2).copy_value_from(updated.view()));
        REQUIRE(mutation.erase(two.view()));
        REQUIRE(mutation.at(three.view()).begin_mutation(t2).copy_value_from(three.view()));
    }

    const auto delta = reading.as_dict().delta_value(t2);
    require_text_parity(delta, "{'removed': {2}, 'modified': {");

    // The proxy's key set binds only a canonical delta, not a timed one, so
    // ``key_set().delta_value(t)`` reaches no formatter there; the slot set
    // and the dictionary key adapter's key-set formatter are read here.
    if (reader != Reader::Proxy)
    {
        const auto key_set_delta = reading.as_dict().key_set().delta_value(t2);
        require_text_parity(key_set_delta, "{'added': ");
        CHECK(key_set_delta.to_string() == "{'added': {3}, 'removed': {2}}");
    }
}
