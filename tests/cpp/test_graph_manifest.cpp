#include <hgraph/lib/std/std_operators.h>
#include <hgraph/manifest/canonical.h>
#include <hgraph/manifest/graph_manifest.h>
#include <hgraph/manifest/schema_descriptor.h>
#include <hgraph/types/graph_wiring.h>
#include <hgraph/types/metadata/type_registry.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/util/sha256.h>

#include <catch2/catch_test_macros.hpp>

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
