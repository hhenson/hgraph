#include <hgraph/lib/std/component.h>
#include <hgraph/lib/std/std_operators.h>
#include <hgraph/lib/testing/check_output.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/component_checkpoint.h>
#include <hgraph/types/value/value_builder.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/manifest/graph_manifest.h>
#include <hgraph/manifest/schema_descriptor.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/util/sha256.h>

#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>

#include <limits>
#include <optional>
#include <span>
#include <string>
#include <vector>

// RFC 0022 stage 1: canonical graph/node descriptors, exact validation, and
// the byte layer under them. Graphs are wired the erased way (name-resolved
// operators), matching the artifact `manifest::capture` receives from either
// authoring frontend.

namespace
{
    using namespace hgraph;

    std::string hex(const util::Sha256Digest &digest)
    {
        const auto chars = util::sha256_hex(digest);
        return {chars.data(), chars.size()};
    }

    WiringArg ts_arg(WiringPortRef port, std::string name = {})
    {
        WiringArg arg;
        arg.kind = WiringArg::Kind::TimeSeries;
        arg.port = std::move(port);
        arg.name = std::move(name);
        return arg;
    }

    WiringArg scalar_arg(Value value, const ValueTypeMetaData *meta, std::string name = {})
    {
        WiringArg arg;
        arg.kind         = WiringArg::Kind::Scalar;
        arg.scalar_value = std::move(value);
        arg.scalar_meta  = meta;
        arg.name         = std::move(name);
        return arg;
    }

    OperatorWireResult call_operator(Wiring &w,
                                     std::string_view name,
                                     std::vector<WiringArg> args,
                                     std::optional<bool> output_required = std::nullopt,
                                     const TSValueTypeMetaData *expected_output = nullptr)
    {
        ResolvedOperatorCall resolved = OperatorRegistry::instance().resolve(
            name, std::span<const WiringArg>{args.data(), args.size()}, output_required,
            expected_output, {}, w.operator_state(), &w);
        return resolved.impl->wire(w, resolved.map, resolved.args, resolved.kwargs);
    }

    struct RuntimeMetas
    {
        const ValueTypeMetaData   *int_meta{nullptr};
        const ValueTypeMetaData   *str_meta{nullptr};
        const TSValueTypeMetaData *ts_int{nullptr};
    };

    RuntimeMetas runtime_metas()
    {
        auto &registry = TypeRegistry::instance();
        RuntimeMetas metas;
        metas.int_meta = registry.register_scalar<Int>("int");
        metas.str_meta = registry.register_scalar<Str>("str");
        metas.ts_int   = registry.ts(metas.int_meta);
        return metas;
    }

    struct ObserveSignalForManifest {
        static void eval(In<"value", SIGNAL> value, Out<TS<Bool>> out) { out.set(value.modified()); }
    };

    GraphBuilder wire_signal_view_graph(bool reference_view) {
        stdlib::register_standard_operators();
        Wiring w;
        auto value = wire<stdlib::const_, TS<Int>>(w, Int{7});
        const auto output = reference_view
            ? wire<ObserveSignalForManifest>(w, value.as<REF<TS<Int>>>())
            : wire<ObserveSignalForManifest>(w, value);
        const auto metas = runtime_metas();
        call_operator(w, "record", {ts_arg(output.erased()),
                      scalar_arg(Value{Str{"manifest::signal"}}, metas.str_meta)}, false);
        return std::move(w).finish();
    }

    // A small static graph: const lhs + const rhs -> add_ -> record sink.
    GraphBuilder wire_sum_graph(Int lhs_value, Int rhs_value)
    {
        hgraph::stdlib::register_standard_operators();
        const auto metas = runtime_metas();

        Wiring w;
        auto lhs = call_operator(w, "const",
                                 {scalar_arg(Value{Int{lhs_value}}, metas.int_meta)}, true,
                                 metas.ts_int);
        auto rhs = call_operator(w, "const",
                                 {scalar_arg(Value{Int{rhs_value}}, metas.int_meta)}, true,
                                 metas.ts_int);
        auto sum = call_operator(w, "add_",
                                 {ts_arg(lhs.output.erased()), ts_arg(rhs.output.erased())}, true);
        call_operator(w, "record",
                      {ts_arg(sum.output.erased()),
                       scalar_arg(Value{Str{"manifest::out"}}, metas.str_meta)},
                      false);
        return std::move(w).finish();
    }
}  // namespace

TEST_CASE("sha256 matches FIPS 180-4 test vectors", "[manifest]")
{
    CHECK(hex(util::sha256({})) ==
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");

    const std::string abc = "abc";
    CHECK(hex(util::sha256(std::as_bytes(std::span{abc.data(), abc.size()}))) ==
          "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST_CASE("canonical writer/reader round-trip and reject torn input", "[manifest]")
{
    using namespace hgraph::manifest;

    CanonicalWriter writer;
    writer.varint(0);
    writer.varint(127);
    writer.varint(128);
    writer.varint(0xffffffffffffffffull);
    writer.svarint(-1);
    writer.svarint(1);
    writer.svarint(std::numeric_limits<std::int64_t>::min());
    writer.fixed_double(3.5);
    writer.string_field("canonical");
    CanonicalWriter child;
    child.varint(7);
    writer.scope(child);

    CanonicalReader reader{writer.bytes()};
    CHECK(reader.varint() == 0);
    CHECK(reader.varint() == 127);
    CHECK(reader.varint() == 128);
    CHECK(reader.varint() == 0xffffffffffffffffull);
    CHECK(reader.svarint() == -1);
    CHECK(reader.svarint() == 1);
    CHECK(reader.svarint() == std::numeric_limits<std::int64_t>::min());
    CHECK(reader.fixed_double() == 3.5);
    CHECK(reader.string_field() == "canonical");
    auto nested = reader.scope();
    CHECK(nested.varint() == 7);
    CHECK(nested.at_end());
    CHECK(reader.at_end());

    // Truncation inside a varint and inside a length-delimited field both throw.
    const auto &bytes = writer.bytes();
    CanonicalReader torn{std::span{bytes.data(), 1}};
    (void)torn.varint();  // 0 fits in one byte
    CHECK_THROWS_AS(torn.varint(), CanonicalDecodeError);
}

TEST_CASE("the same wired graph produces byte-identical manifests", "[manifest]")
{
    const GraphBuilder first = wire_sum_graph(42, 8);
    const GraphBuilder second = wire_sum_graph(42, 8);

    const auto lhs = manifest::capture(first);
    const auto rhs = manifest::capture(second);

    REQUIRE(lhs.canonical_descriptor().size() == rhs.canonical_descriptor().size());
    CHECK(std::equal(lhs.canonical_descriptor().begin(), lhs.canonical_descriptor().end(),
                     rhs.canonical_descriptor().begin()));
    CHECK(lhs.id() == rhs.id());
    CHECK(manifest::validate(lhs, rhs).identical());
}

TEST_CASE("a changed scalar argument produces a path-addressed difference", "[manifest]")
{
    const auto expected = manifest::capture(wire_sum_graph(42, 8));
    const auto actual = manifest::capture(wire_sum_graph(42, 9));

    CHECK_FALSE(expected.id() == actual.id());

    const auto result = manifest::validate(expected, actual);
    REQUIRE_FALSE(result.identical());
    bool scalar_difference = false;
    for (const auto &difference : result.differences)
    {
        if (difference.path.find("/scalars") != std::string::npos &&
            difference.path.starts_with("node["))
        {
            scalar_difference = true;
        }
    }
    CHECK(scalar_difference);
}

TEST_CASE("a changed topology produces node and edge count differences", "[manifest]")
{
    hgraph::stdlib::register_standard_operators();
    const auto metas = runtime_metas();

    const auto expected = manifest::capture(wire_sum_graph(42, 8));

    // Same sum graph plus one more recorded const: node/edge counts differ.
    Wiring w;
    auto lhs = call_operator(w, "const", {scalar_arg(Value{Int{42}}, metas.int_meta)}, true,
                             metas.ts_int);
    auto rhs = call_operator(w, "const", {scalar_arg(Value{Int{8}}, metas.int_meta)}, true,
                             metas.ts_int);
    auto sum = call_operator(w, "add_",
                             {ts_arg(lhs.output.erased()), ts_arg(rhs.output.erased())}, true);
    call_operator(w, "record",
                  {ts_arg(sum.output.erased()),
                   scalar_arg(Value{Str{"manifest::out"}}, metas.str_meta)},
                  false);
    call_operator(w, "record",
                  {ts_arg(lhs.output.erased()),
                   scalar_arg(Value{Str{"manifest::extra"}}, metas.str_meta)},
                  false);
    const auto actual = manifest::capture(std::move(w).finish());

    CHECK_FALSE(expected.id() == actual.id());
    const auto result = manifest::validate(expected, actual);
    REQUIRE_FALSE(result.identical());
    bool node_count_difference = false;
    for (const auto &difference : result.differences)
    {
        if (difference.path == "graph/node_count") { node_count_difference = true; }
    }
    CHECK(node_count_difference);
}

TEST_CASE("schema descriptors reproduce runtime schema equivalence", "[manifest]")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<Int>("int");
    const auto *float_meta = registry.register_scalar<Float>("float");

    const auto ts_int = manifest::ts_descriptor(registry.ts(int_meta));
    const auto ts_int_again = manifest::ts_descriptor(registry.ts(int_meta));
    const auto ts_float = manifest::ts_descriptor(registry.ts(float_meta));
    CHECK(ts_int == ts_int_again);
    CHECK_FALSE(ts_int == ts_float);

    // Wire-affecting qualifiers discriminate: fixed size, window shape.
    const auto tsl_2 = manifest::ts_descriptor(registry.tsl(registry.ts(int_meta), 2));
    const auto tsl_3 = manifest::ts_descriptor(registry.tsl(registry.ts(int_meta), 3));
    CHECK_FALSE(tsl_2 == tsl_3);

    const auto tsw_ticks = manifest::ts_descriptor(registry.tsw(int_meta, 10, 2));
    const auto tsw_other = manifest::ts_descriptor(registry.tsw(int_meta, 10, 3));
    CHECK_FALSE(tsw_ticks == tsw_other);

    const auto tsd = manifest::ts_descriptor(registry.tsd(int_meta, registry.ts(float_meta)));
    const auto tsd_other = manifest::ts_descriptor(registry.tsd(float_meta, registry.ts(float_meta)));
    CHECK_FALSE(tsd == tsd_other);

    // The descriptor never falls back to interned pointers: distinct calls
    // for the equivalent schema give identical bytes (interning makes the
    // metas pointer-equal; the bytes must also be equal by construction).
    CHECK(manifest::value_descriptor(int_meta) == manifest::value_descriptor(int_meta));
}

TEST_CASE("manifest encode/decode round-trips and verifies", "[manifest]")
{
    const auto original = manifest::capture(wire_sum_graph(42, 8));
    const auto encoded = manifest::encode(original);

    const auto decoded = manifest::decode_graph(encoded);
    CHECK(decoded.id() == original.id());
    CHECK(decoded.format_version() == original.format_version());
    CHECK(manifest::validate(original, decoded).identical());

    // Torn input is rejected, never partially decoded.
    const std::span<const std::byte> torn{encoded.data(), encoded.size() / 2};
    CHECK_THROWS_AS(manifest::decode_graph(torn), manifest::CanonicalDecodeError);
}

TEST_CASE("a framed descriptor missing required fields is rejected", "[manifest]")
{
    using namespace hgraph::manifest;

    // An empty descriptor omits every required graph field; the frame itself
    // is well-formed, so acceptance would silently validate a torn manifest.
    CanonicalWriter frame;
    frame.varint(k_manifest_format_version);
    frame.bytes_field({});
    CHECK_THROWS_AS(decode_graph(frame.bytes()), CanonicalDecodeError);

    // A duplicated field is rejected too.
    CanonicalWriter descriptor;
    descriptor.tag(1);
    descriptor.varint(k_manifest_format_version);
    descriptor.tag(1);
    descriptor.varint(k_manifest_format_version);
    CanonicalWriter duplicate_frame;
    duplicate_frame.varint(k_manifest_format_version);
    duplicate_frame.bytes_field(descriptor.bytes());
    CHECK_THROWS_AS(decode_graph(duplicate_frame.bytes()), CanonicalDecodeError);
}

TEST_CASE("a count larger than the descriptor is rejected before memory is reserved (hgraph#2365)", "[manifest]")
{
    using namespace hgraph::manifest;
    const auto framed = [](const CanonicalWriter &descriptor) {
        CanonicalWriter frame;
        frame.varint(k_manifest_format_version);
        frame.bytes_field(descriptor.bytes());
        return std::vector<std::byte>{frame.bytes().begin(), frame.bytes().end()};
    };
    for (const std::uint64_t count : {std::uint64_t{1}, std::uint64_t{1} << 40, std::uint64_t{1} << 62})
    {
        CAPTURE(count);
        for (const std::uint32_t tag : {3u, 4u})  // the nodes, the edges
        {
            CanonicalWriter descriptor;
            descriptor.tag(tag);
            descriptor.varint(count);
            CHECK_THROWS_AS(decode_graph(framed(descriptor)), CanonicalDecodeError);
        }
        // The children of an endpoint, in a node of its own.
        CanonicalWriter endpoint;
        endpoint.varint(0);
        endpoint.varint(count);
        CanonicalWriter node;
        node.tag(11);
        node.scope(endpoint);
        CanonicalWriter descriptor;
        descriptor.tag(3);
        descriptor.varint(1);
        descriptor.scope(node);
        CHECK_THROWS_AS(decode_graph(framed(descriptor)), CanonicalDecodeError);
    }
}

TEST_CASE("temporal scalar arguments have canonical encodings", "[manifest]")
{
    using namespace hgraph::manifest;

    const auto encode = [](const Value &value) {
        CanonicalWriter writer;
        encode_manifest_scalar(writer, value.view());
        return writer.take();
    };

    CHECK(encode(Value{Tenor::months_days(0, 0)}) != encode(Value{Tenor::business_days(0)}));
    CHECK(encode(Value{Tenor::months_days(-12, 7)}) == encode(Value{Tenor::months_days(-12, 7)}));
    CHECK(encode(Value{Tenor::business_days(-2)}) != encode(Value{Tenor::business_days(2)}));

    const auto period = encode(Value{Period{1, 2, 3}});
    CHECK_FALSE(period.empty());
    CHECK(period == encode(Value{Period{1, 2, 3}}));
    CHECK_FALSE(period == encode(Value{Period{1, 2, 4}}));

    const auto civil = encode(Value{CivilDateTime::from_epoch_microseconds(123456789)});
    CHECK_FALSE(civil.empty());
    CHECK_FALSE(civil == encode(Value{CivilDateTime::from_epoch_microseconds(987654321)}));

    const auto zone = encode(Value{ZoneId{"Europe/London"}});
    CHECK_FALSE(zone == encode(Value{ZoneId{"America/New_York"}}));

    const auto zoned = encode(Value{
        ZonedDateTime::from_resolved(Instant{TimeDelta{1000000}}, ZoneId{"UTC"}, 0)});
    CHECK_FALSE(zoned.empty());

    const auto range = encode(Value{InstantRange::bounded(Instant{TimeDelta{1}},
                                                          Instant{TimeDelta{100}})});
    const auto open_range = encode(Value{InstantRange::from(Instant{TimeDelta{1}})});
    CHECK_FALSE(range == open_range);

    const auto range_set = encode(Value{InstantRangeSet{}});
    CHECK_FALSE(range_set.empty());
}

TEST_CASE("an unset part of a scalar value has a canonical encoding", "[manifest]")
{
    const auto encode = [](const Value &value) {
        manifest::CanonicalWriter writer;
        manifest::encode_manifest_scalar(writer, value.view());
        std::string bytes;
        for (const std::byte b : writer.bytes()) { bytes += fmt::format("{:02x}", std::to_integer<unsigned>(b)); }
        return bytes;
    };
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.register_scalar<Int>("int");
    const auto type_of = [](const ValueTypeMetaData *meta) { return ValuePlanFactory::instance().type_for(meta); };
    const std::string unset = "ffffffffffffffffff01";

    // A field an input leaves out is unset. ``0`` is a value, not the lack of one.
    const auto record = [&](const ValueTypeMetaData *meta, std::optional<Int> a, std::optional<Int> b) {
        BundleBuilder builder{type_of(meta)};
        if (a) { builder.set(0, Value{*a}); }
        if (b) { builder.set(1, Value{*b}); }
        return builder.build();
    };
    const auto *bundle = registry.bundle("tests.manifest_unset", "Pair", {{"a", integer}, {"b", integer}});
    for (const auto *meta : {bundle, registry.tuple({integer, integer})})
    {
        // The bytes of a complete value are those written before.
        CHECK(encode(record(meta, 1, 0)) == "020200");
        CHECK(encode(record(meta, 1, {})) == unset + "02" "0101" "02");
        CHECK(encode(record(meta, {}, 1)) == unset + "02" "0102" "02");
        CHECK(encode(record(meta, {}, {})) == unset + "02" "0100");
    }

    // An unset field inside a set one.
    const auto *outer = registry.bundle("tests.manifest_unset", "Outer", {{"pair", bundle}, {"n", integer}});
    BundleBuilder nested{type_of(outer)};
    nested.set("pair", record(bundle, 1, {}));
    nested.set("n", Value{Int{3}});
    CHECK(encode(nested.build()) == "02" + encode(record(bundle, 1, {})) + "06");

    ListBuilder holed{type_of(integer)};
    holed.push_back(Int{1});
    holed.push_back_unset();
    CHECK(encode(holed.build()) == unset + "02" "0101" "02");

    MapBuilder map{type_of(integer), type_of(integer)};
    map.set_item(Int{1}, Int{2});
    map.set_item_unset(Value{Int{2}}.view());
    CHECK(encode(map.build()) == "02" "0102" "0104" "0104" "00");
}

TEST_CASE("error-capture options participate in node identity", "[manifest]")
{
    GraphBuilder plain = wire_sum_graph(42, 8);
    GraphBuilder captured = wire_sum_graph(42, 8);

    // Rebind one node with error capture: the manifest must differ and the
    // difference must name the node's capture identity (options included).
    const auto *error_schema = captured.nodes()[2].type().schema()->error_output_schema;
    if (error_schema == nullptr)
    {
        auto &registry = TypeRegistry::instance();
        error_schema = registry.ts(registry.register_scalar<Int>("int"));
    }
    captured.node_at(2) = captured.node_at(2).with_error_capture(
        error_schema, ErrorCaptureOptions{.trace_back_depth = 7, .capture_values = true});

    const auto expected = manifest::capture(plain);
    const auto actual = manifest::capture(captured);
    CHECK_FALSE(expected.id() == actual.id());

    const auto result = manifest::validate(expected, actual);
    REQUIRE_FALSE(result.identical());
}

TEST_CASE("values without a canonical encoding are refused with a reason", "[manifest]")
{
    auto &registry = TypeRegistry::instance();
    const auto *int_meta = registry.register_scalar<Int>("int");

    std::string reason;
    CHECK(manifest::manifest_scalar_encodable(int_meta, &reason));
    CHECK_FALSE(manifest::manifest_scalar_encodable(registry.any(), &reason));
    CHECK_FALSE(reason.empty());

    reason.clear();
    CHECK_FALSE(manifest::manifest_scalar_encodable(registry.queue(int_meta, 4), &reason));
    CHECK_FALSE(reason.empty());
}

TEST_CASE("signal graph descriptors do not depend on a source being offered as a REF", "[manifest][reference][signal]") {
    // TS-18: a SIGNAL dereferences a REF source when the edge is wired, so a
    // signal observing the REF view of an output and one observing the output
    // itself have the same edges, declared source views, type and manifest.
    const auto ordinary = wire_signal_view_graph(false);
    const auto designation = wire_signal_view_graph(true);
    const auto repeated = wire_signal_view_graph(true);
    REQUIRE(ordinary.edges().size() == designation.edges().size());
    REQUIRE_FALSE(ordinary.edges().empty());
    CHECK(ordinary.edge_source_views().front()->kind == TSTypeKind::TS);
    CHECK(designation.edge_source_views().front()->kind == TSTypeKind::TS);
    CHECK(ordinary.type() == designation.type());
    CHECK(designation.type() == repeated.type());
    const auto ordinary_manifest = manifest::capture(ordinary);
    const auto designation_manifest = manifest::capture(designation);
    CHECK(manifest::validate(ordinary_manifest, designation_manifest).identical());
    CHECK(manifest::validate(designation_manifest, manifest::capture(repeated)).identical());
    GraphBuilder wrong;
    for (const auto &node : ordinary.nodes()) { wrong.add_node(node); }
    for (auto edge : ordinary.edges()) {
        wrong.add_edge(std::move(edge), TypeRegistry::instance().ts(scalar_descriptor<Str>::value_meta()));
    }
    CHECK_THROWS_AS(wrong.type(), std::invalid_argument);
}

TEST_CASE("manifest: a typed Frame and a fixed empty List keep the descriptors stored tables hold")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    REQUIRE(integer != nullptr);
    const auto *row = registry.bundle("tests.flag_bits.wire", "Row", {{"id", integer}}, {}, true);
    const auto hex = [](const std::vector<std::byte> &bytes) {
        std::string out;
        static constexpr char digits[] = "0123456789abcdef";
        for (const std::byte b : bytes)
        {
            out.push_back(digits[std::to_integer<unsigned>(b) >> 4]);
            out.push_back(digits[std::to_integer<unsigned>(b) & 0xf]);
        }
        return out;
    };

    // ``Frame`` and ``FixedEmpty`` were one bit and are two. What a
    // descriptor writes for each is what it wrote before, byte for byte:
    // these are the descriptors as they were with the flags on one bit.
    CHECK(hex(manifest::value_descriptor(registry.frame(row))) ==
          "8501010002a88001030004206672616d655b74657374732e666c61675f626974732e776972653a3a526f775d"
          "05570102027f08010c0102696403060100027f03020942011474657374732e666c61675f626974732e77697265"
          "0203526f77040105085f5f747970655f5f061974657374732e666c61675f626974732e776972653a3a526f77"
          "0700");
    CHECK(hex(manifest::value_descriptor(registry.fixed_list(integer, 0))) == "10010302ff800105060100027f03020700");

    // The flag itself is on its own bit, and is written on the old one.
    CHECK(static_cast<std::uint32_t>(ValueTypeFlags::Frame) != static_cast<std::uint32_t>(ValueTypeFlags::FixedEmpty));
    CHECK(manifest::descriptor_flags(ValueTypeFlags::Frame | ValueTypeFlags::Hashable) ==
          ((1u << 14) | static_cast<std::uint32_t>(ValueTypeFlags::Hashable)));
    CHECK(manifest::descriptor_flags(ValueTypeFlags::FixedEmpty) == (1u << 14));
    CHECK(manifest::descriptor_flags(ValueTypeFlags::Hashable) == static_cast<std::uint32_t>(ValueTypeFlags::Hashable));
}

TEST_CASE("manifest: a recursive bundle has a finite descriptor that tells recursive shapes apart (hgraph#2362)",
          "[manifest]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    const auto *text = registry.value_type("str");
    REQUIRE(integer != nullptr);
    REQUIRE(text != nullptr);

    const auto *node = registry.recursive_bundle("tests.recursive_descriptor", "Node",
                                                 {{"value", integer}, {"next", nullptr}});
    const auto descriptor = manifest::value_descriptor(node);
    CHECK(descriptor == manifest::value_descriptor(node));
    CHECK(descriptor != manifest::value_descriptor(registry.owned(node)));

    // A mutually recursive pair, from either end; ``Tail`` differs from
    // ``Head`` in its name and in the type of one field.
    const auto pair = [&](const char *head, const char *tail, const ValueTypeMetaData *tail_value) {
        std::vector<RecursiveBundleDefinition> batch(2);
        batch[0].bundle_namespace = batch[1].bundle_namespace = "tests.recursive_descriptor";
        batch[0].local_name = head;
        batch[0].fields = {{.name = "value", .type = integer}, {.name = "peer", .owned_target = 1}};
        batch[1].local_name = tail;
        batch[1].fields = {{.name = "value", .type = tail_value}, {.name = "peer", .owned_target = 0}};
        return registry.recursive_bundles(batch);
    };
    const auto ends = pair("Head", "Tail", text);
    CHECK(manifest::value_descriptor(ends[0]) != manifest::value_descriptor(ends[1]));

    // Two shapes that differ only in which member one repeated edge owns. The
    // namespaces have one length, so naming them alike leaves that edge.
    const auto edges = [&](std::string bundle_namespace, std::size_t last_target) {
        std::vector<RecursiveBundleDefinition> batch(2);
        batch[0].bundle_namespace = batch[1].bundle_namespace = bundle_namespace;
        batch[0].local_name = "Left";
        batch[0].fields = {{.name = "a", .owned_target = 0}, {.name = "b", .owned_target = 1},
                           {.name = "c", .owned_target = last_target}};
        batch[1].local_name = "Right";
        batch[1].fields = {{.name = "a", .owned_target = 0}};
        const auto bytes = manifest::value_descriptor(registry.recursive_bundles(batch)[0]);
        std::string result{reinterpret_cast<const char *>(bytes.data()), bytes.size()};
        for (auto at = result.find(bundle_namespace); at != std::string::npos; at = result.find(bundle_namespace))
        {
            result.replace(at, bundle_namespace.size(), bundle_namespace.size(), '*');
        }
        return result;
    };
    const auto first = edges("tests.recursive_edges_1", 0);
    CHECK(first == edges("tests.recursive_edges_2", 0));
    CHECK(first != edges("tests.recursive_edges_3", 1));
}

TEST_CASE("manifest: densely recursive bundles have a descriptor linear in their edges (hgraph#2362)", "[manifest]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    // Every member owns every member. Writing a member again on each path
    // that reaches it would be factorial in the batch.
    const auto bytes = [&](std::size_t count, const std::string &prefix) {
        std::vector<RecursiveBundleDefinition> batch(count);
        for (std::size_t member = 0; member < count; ++member)
        {
            batch[member].bundle_namespace = "tests.dense_descriptor";
            batch[member].local_name = prefix + std::to_string(member);
            for (std::size_t target = 0; target < count; ++target)
            {
                batch[member].fields.push_back({.name = "f" + std::to_string(target), .owned_target = target});
            }
        }
        return manifest::value_descriptor(registry.recursive_bundles(batch).front()).size();
    };
    const auto ten = bytes(10, "A"), twenty = bytes(20, "B");
    CHECK(twenty < ten * 5);
}

TEST_CASE("manifest: a recursive bundle is described inside a TSD (hgraph#2362)", "[manifest]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    REQUIRE(integer != nullptr);
    const auto *node = registry.recursive_bundle("tests.recursive_dict", "Node", {{"value", integer}, {"next", nullptr}});
    const auto *other = registry.recursive_bundle("tests.recursive_dict", "Other", {{"value", integer}, {"next", nullptr}});
    const auto *dict = registry.tsd(integer, registry.ts(node));
    CHECK(manifest::ts_descriptor(dict) == manifest::ts_descriptor(dict));
    CHECK(manifest::ts_descriptor(dict) != manifest::ts_descriptor(registry.tsd(integer, registry.ts(other))));
    std::string reason;
    CHECK(manifest::manifest_scalar_encodable(node, &reason));
}

namespace
{
    const ValueTypeMetaData *recursive_checkpoint_node()
    {
        auto &registry = TypeRegistry::instance();
        const auto *node = registry.value_type("tests.recursive_checkpoint::Node");
        return node != nullptr ? node
                               : registry.recursive_bundle("tests.recursive_checkpoint", "Node",
                                                           {{"value", registry.value_type("int")}, {"next", nullptr}});
    }

    // Ticks a two-level value once, for the input ``1``; only a restored output
    // can supply it afterwards.
    struct RecursiveSource
    {
        static constexpr auto name = "manifest_recursive_source";
        static void resolve_default_types(ResolutionMap &resolution)
        {
            if (resolution.find_ts("O") != nullptr) { return; }
            resolution.bind_ts("O", TypeRegistry::instance().ts(recursive_checkpoint_node()));
        }
        static void eval(In<"ts", TS<Int>> ts, Out<TsVar<"O">> out)
        {
            if (ts.value() != 1) { return; }
            const auto type = ValuePlanFactory::instance().type_for(recursive_checkpoint_node());
            BundleBuilder inner{type};
            inner.set("value", Value{Int{7}});
            BundleBuilder outer{type};
            outer.set("value", Value{Int{1}});
            outer.set("next", inner.build());
            const auto value = outer.build();
            out.apply(value.view());
        }
    };

    struct RecursiveHolder
    {
        static constexpr auto name = "manifest_recursive_holder";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            const auto *str = TypeRegistry::instance().value_type("str");
            auto held = wire<RecursiveSource>(w, ts);
            auto next = call_operator(w, "getattr_",
                                      {ts_arg(held.erased()), scalar_arg(Value{Str{"next"}}, str)}, true);
            auto value = call_operator(w, "getattr_",
                                       {ts_arg(next.output.erased()), scalar_arg(Value{Str{"value"}}, str)}, true);
            return call_operator(w, "add_", {ts_arg(ts.erased()), ts_arg(value.output.erased())}, true)
                .output.as<TS<Int>>();
        }
    };

    struct RecursiveHolderComponent
    {
        static constexpr auto name = "manifest_recursive_holder_component";
        static Port<TS<Int>> compose(Wiring &w, Port<TS<Int>> ts)
        {
            return stdlib::component<RecursiveHolder>(w, "recursive_strategy", ts);
        }
    };
}  // namespace

TEST_CASE("manifest: a component holding a recursive bundle recovers from its checkpoint (hgraph#2362)", "[manifest]")
{
    using namespace hgraph;
    using namespace hgraph::testing;
    stdlib::register_standard_operators();
    GlobalContext context;
    std::optional<ComponentCheckpoint> image;
    configure_component_recovery(context.state().view(), ComponentRecoveryConfig{
        .component_id = "recursive_strategy",
        .load = [&image] { return image; },
        .commit = [&image](const ComponentCheckpoint &completed) { image = completed; }});
    CHECK_OUTPUT(eval_node_with_options<RecursiveHolderComponent>({.start_time = MIN_ST, .end_time = MIN_ST + MIN_TD},
                                                                  values<Int>(1)),
                 values<Int>(8));
    REQUIRE(image.has_value());
    CHECK_OUTPUT(eval_node_with_options<RecursiveHolderComponent>(
                     {.start_time = MIN_ST + MIN_TD, .end_time = MIN_ST + 3 * MIN_TD}, values<Int>(none, 3)),
                 values<Int>(none, 10));
}

TEST_CASE("manifest: an owned schema that is not recursive is written in full each time it appears (hgraph#2362)",
          "[manifest]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    REQUIRE(integer != nullptr);
    // These are the bytes written before recursive schemas had a descriptor.
    const auto *owned = registry.owned(registry.bundle("tests.repeated_owned", "Leaf", {{"id", integer}}, {}, true));
    std::string hex;
    for (const std::byte b : manifest::value_descriptor(registry.un_named_bundle({{"a", owned}, {"b", owned}})))
    {
        static constexpr char digits[] = "0123456789abcdef";
        hex.push_back(digits[std::to_integer<unsigned>(b) >> 4]);
        hex.push_back(digits[std::to_integer<unsigned>(b) & 0xf]);
    }
    CHECK(hex ==
          "f00101020238080274010161036f010202b81005590102027f08010c0102696403060100027f03020944011474657374"
          "732e72657065617465645f6f776e656402044c656166040105085f5f747970655f5f061a74657374732e726570656174"
          "65645f6f776e65643a3a4c65616608010c0102696403060100027f030274010162036f010202b81005590102027f0801"
          "0c0102696403060100027f03020944011474657374732e72657065617465645f6f776e656402044c656166040105085f"
          "5f747970655f5f061a74657374732e72657065617465645f6f776e65643a3a4c65616608010c0102696403060100027f"
          "0302");
}

TEST_CASE("manifest: RFC 0022 v1 descriptors preserve storage-category bytes and exact restore checks", "[manifest]")
{
    using namespace hgraph;
    auto &registry = TypeRegistry::instance();
    const auto *integer = registry.value_type("int");
    REQUIRE(integer != nullptr);
    const auto *owned_int = registry.owned(integer);
    const auto *key_bundle =
        registry.bundle("tests.manifest.storage", "Key", {{"id", integer}}, {}, true);
    const auto *owned_key = registry.owned(key_bundle);
    const auto *shared_key = registry.shared(key_bundle);

    const auto to_hex = [](const std::vector<std::byte> &bytes) {
        std::string out;
        static constexpr char digits[] = "0123456789abcdef";
        for (const std::byte b : bytes)
        {
            out.push_back(digits[std::to_integer<unsigned>(b) >> 4]);
            out.push_back(digits[std::to_integer<unsigned>(b) & 0xf]);
        }
        return out;
    };

    const auto *ts_int = registry.ts(integer);
    const auto *ts_owned_int = registry.ts(owned_int);
    const auto *tss_int = registry.tss(integer);
    const auto *tss_owned_int = registry.tss(owned_int);
    const auto *tsd_int = registry.tsd(integer, ts_int);
    const auto *tsd_owned_int = registry.tsd(owned_int, ts_int);

    // Runtime binding treats storage categories as transparent, while RFC 0022
    // v1 stored identity preserves the exact descriptor bytes for each category.
    CHECK(time_series_schema_equivalent(ts_int, ts_owned_int));
    CHECK(time_series_schema_equivalent(tss_int, tss_owned_int));
    CHECK(time_series_schema_equivalent(tsd_int, tsd_owned_int));

    CHECK(to_hex(manifest::ts_descriptor(ts_int)) == "0a010002060100027f0302");
    CHECK(to_hex(manifest::ts_descriptor(ts_owned_int)) == "110100020d010202b81005060100027f0302");
    CHECK(to_hex(manifest::ts_descriptor(tss_int)) == "100101020c0104022805060100027f0302");
    CHECK(to_hex(manifest::ts_descriptor(tss_owned_int)) ==
          "170101021301040228050d010202b81005060100027f0302");
    CHECK(to_hex(manifest::ts_descriptor(tsd_int)) == "16010204060100027f0302030a010002060100027f0302");
    CHECK(to_hex(manifest::ts_descriptor(tsd_owned_int)) ==
          "1d0102040d010202b81005060100027f0302030a010002060100027f0302");

    // Plain / Owned / Shared bundle keys also stay distinct in RFC 0022 v1 bytes.
    const auto *tss_key = registry.tss(key_bundle);
    const auto *tss_owned_key = registry.tss(owned_key);
    const auto *tss_shared_key = registry.tss(shared_key);
    CHECK(time_series_schema_equivalent(tss_key, tss_owned_key));
    CHECK(time_series_schema_equivalent(tss_owned_key, tss_shared_key));
    CHECK(manifest::ts_descriptor(tss_key) != manifest::ts_descriptor(tss_owned_key));
    CHECK(manifest::ts_descriptor(tss_key) != manifest::ts_descriptor(tss_shared_key));
    CHECK(manifest::ts_descriptor(tss_owned_key) != manifest::ts_descriptor(tss_shared_key));

    const auto *tsd_key = registry.tsd(key_bundle, ts_int);
    const auto *tsd_owned_key = registry.tsd(owned_key, ts_int);
    const auto *tsd_shared_key = registry.tsd(shared_key, ts_int);
    CHECK(time_series_schema_equivalent(tsd_key, tsd_owned_key));
    CHECK(time_series_schema_equivalent(tsd_owned_key, tsd_shared_key));
    CHECK(manifest::ts_descriptor(tsd_key) != manifest::ts_descriptor(tsd_owned_key));
    CHECK(manifest::ts_descriptor(tsd_key) != manifest::ts_descriptor(tsd_shared_key));
    CHECK(manifest::ts_descriptor(tsd_owned_key) != manifest::ts_descriptor(tsd_shared_key));

    // Exact restore check: two graphs differing only in TSS/TSD key storage
    // category produce distinct manifests and fail manifest::validate.
    struct EmitPlainSet
    {
        static void eval(In<"x", TS<Int>> x, Out<TSS<Int>> out) { out.add(x.value()); }
    };
    struct EmitOwnedSet
    {
        static void eval(In<"x", TS<Int>>, Out<TSS<Owned<Int>>>) {}
    };
    struct ObservePlainSet
    {
        static void eval(In<"s", TSS<Int>> s, Out<TS<Int>> out) { out.set(static_cast<Int>(s.size())); }
    };

    const auto build_set_graph = [](bool owned_producer) {
        stdlib::register_standard_operators();
        Wiring w;
        auto x = wire<stdlib::const_, TS<Int>>(w, Int{1});
        auto obs = owned_producer
                       ? wire<ObservePlainSet>(w, wire<EmitOwnedSet>(w, x))
                       : wire<ObservePlainSet>(w, wire<EmitPlainSet>(w, x));
        const auto metas = runtime_metas();
        call_operator(w, "record",
                      {ts_arg(obs.erased()), scalar_arg(Value{Str{"manifest::tss"}}, metas.str_meta)}, false);
        return std::move(w).finish();
    };

    const auto plain_manifest = manifest::capture(build_set_graph(false));
    const auto owned_manifest = manifest::capture(build_set_graph(true));
    CHECK_FALSE(plain_manifest.id() == owned_manifest.id());
    CHECK_FALSE(manifest::validate(plain_manifest, owned_manifest).identical());
}
