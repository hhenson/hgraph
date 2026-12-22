#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/record_replay.h>
#include <hgraph/util/scope.h>

#include "detail/field_pairing.h"

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <algorithm>
#include <sstream>
#include <atomic>
#include <exception>
#include <iterator>
#include <limits>

namespace hgraph
{
    namespace operator_dispatch_detail
    {
        struct OperatorProviderState
        {
            std::string              key{};
            std::atomic<std::size_t> live_leases{0};
            std::atomic<bool>        active{true};
        };
    }  // namespace operator_dispatch_detail

    namespace
    {
        [[nodiscard]] std::string_view carrier_form_name(ResolutionKind kind) noexcept
        {
            switch (kind)
            {
                case ResolutionKind::TimeSeries: return "a time-series type";
                case ResolutionKind::Scalar: return "a scalar type";
                case ResolutionKind::Size: return "a size";
                default: return "a type";
            }
        }
    }  // namespace

    std::string type_arg_pattern_to_string(const ParamPattern &param)
    {
        switch (param.carrier)
        {
            case ResolutionKind::Scalar: return scalar_pattern_to_string(param.scalar);
            case ResolutionKind::Size:
                return param.ts.size_var ? "Size[" + param.ts.size_name + "]"
                                         : "Size[" + std::to_string(param.ts.fixed_size) + "]";
            default: return ts_pattern_to_string(param.ts);
        }
    }

    namespace
    {
        /**
         * A Python ``type[X]`` whose ``X`` is a bare, unconstrained variable
         * lowers to a scalar variable pattern, but Python type variables are
         * untyped: the signature's other patterns may bind the same name as a
         * time series (``type[OUT]``) or a size (``TSL[TS[int], N]`` with
         * ``type[N]``). The one matcher follows the form the map already
         * binds, or the form of the carrier being supplied, so the registry
         * path and the direct node/graph paths agree (RFC 0033, review on PR D).
         */
        void follow_carrier_form(ParamPattern &param, const ResolutionMap &map,
                                 std::optional<ResolutionKind> supplied)
        {
            if (param.carrier != ResolutionKind::Scalar || param.scalar.kind != ScalarPattern::Kind::Var ||
                !param.scalar.constraints.empty() || param.scalar.bound != nullptr)
            {
                return;
            }
            const std::string &name = param.scalar.name;
            if (map.find_scalar(name) != nullptr) { return; }
            if (supplied == ResolutionKind::TimeSeries || map.find_ts(name) != nullptr)
            {
                param.carrier = ResolutionKind::TimeSeries;
                param.ts      = TypePattern::var(name);
            }
            else if (supplied == ResolutionKind::Size || map.find_size(name).has_value())
            {
                param.carrier = ResolutionKind::Size;
                param.ts      = TypePattern::tsl_var(TypePattern::var("__type_arg_size_element__"), name);
            }
        }

        /** The default pattern of a deferred type argument as a carried pattern of its own. */
        ParamPattern deferred_as_param(const ParamPattern &param)
        {
            ParamPattern as_default = param;
            as_default.ts           = param.default_pattern->ts;
            as_default.scalar       = param.default_pattern->scalar;
            as_default.default_pattern.reset();
            return as_default;
        }

        bool carried_pattern_match(const ParamPattern &param, const TypeCarrier &carrier, ResolutionMap &map)
        {
            switch (param.carrier)
            {
                case ResolutionKind::TimeSeries:
                    // A carried type is a schema value, not an input edge: a
                    // top-level REF binds verbatim (output-direction semantics),
                    // so ``nothing[REF[TS[int]]]`` produces the reference it names.
                    return carrier.ts() != nullptr && output_ts_pattern_match(param.ts, carrier.ts(), map);
                case ResolutionKind::Scalar:
                    return carrier.scalar() != nullptr && scalar_pattern_match(param.scalar, carrier.scalar(), map);
                case ResolutionKind::Size:
                    return carrier.size().has_value() && size_pattern_match(param.ts, *carrier.size(), map);
                default: return false;
            }
        }

        /** A supplied carrier is also the value of its deferred default (RFC 0033, "Deferred defaults"). */
        bool deferred_pattern_match(const ParamPattern &param, const TypeCarrier &carrier, ResolutionMap &map,
                                    std::string *why)
        {
            if (param.kind != ParamPattern::Kind::TypeArg || !param.default_pattern.has_value()) { return true; }
            ParamPattern as_default = deferred_as_param(param);
            follow_carrier_form(as_default, map, carrier.kind());
            const bool matched = as_default.carrier == carrier.kind() && carried_pattern_match(as_default, carrier, map);
            if (!matched && why != nullptr)
            {
                std::ostringstream carried;
                carried << carrier;
                *why = fmt::format("{} does not agree with its default {}", carried.str(),
                                   type_arg_pattern_to_string(as_default));
            }
            return matched;
        }
    }  // namespace

    bool type_carrier_match(const ParamPattern &declared, const TypeCarrier &carrier, ResolutionMap &map,
                            std::string *why)
    {
        if (declared.kind != ParamPattern::Kind::TypeArg)
        {
            if (why != nullptr) { *why = "parameter is not a type argument"; }
            return false;
        }
        ParamPattern param = declared;
        follow_carrier_form(param, map, carrier.kind());
        if (carrier.kind() != param.carrier)
        {
            if (why != nullptr)
            {
                *why = fmt::format("expects {}, got {}", carrier_form_name(param.carrier),
                                   carrier_form_name(carrier.kind()));
            }
            return false;
        }
        const bool matched = carried_pattern_match(param, carrier, map);
        if (!matched && why != nullptr)
        {
            std::ostringstream carried;
            carried << carrier;
            *why = fmt::format("{} does not match type[{}]", carried.str(), type_arg_pattern_to_string(param));
        }
        return matched;
    }

    std::optional<TypeCarrier> materialise_deferred_carrier(const ParamPattern &param, const ResolutionMap &map)
    {
        if (param.kind != ParamPattern::Kind::TypeArg || !param.default_pattern.has_value()) { return std::nullopt; }
        // A bare default variable (``= OUT``, ``= N``, ``AUTO_RESOLVE`` on
        // ``type[N]``) takes whichever form the map binds it in.
        ParamPattern deferred = deferred_as_param(param);
        follow_carrier_form(deferred, map, std::nullopt);
        switch (deferred.carrier)
        {
            case ResolutionKind::TimeSeries:
            {
                const TSValueTypeMetaData *ts = ts_pattern_resolve(deferred.ts, map);
                return ts != nullptr ? std::optional<TypeCarrier>{TypeCarrier::of_ts(ts)} : std::nullopt;
            }
            case ResolutionKind::Scalar:
            {
                const ValueTypeMetaData *scalar = scalar_pattern_resolve(deferred.scalar, map);
                return scalar != nullptr ? std::optional<TypeCarrier>{TypeCarrier::of_scalar(scalar)} : std::nullopt;
            }
            case ResolutionKind::Size:
            {
                if (!deferred.ts.size_var) { return TypeCarrier::of_size(deferred.ts.fixed_size); }
                const std::optional<std::size_t> size = map.find_size(deferred.ts.size_name);
                return size.has_value() ? std::optional<TypeCarrier>{TypeCarrier::of_size(*size)} : std::nullopt;
            }
            default: return std::nullopt;
        }
    }

    namespace
    {
        struct OperatorProviderLease
        {
            explicit OperatorProviderLease(
                std::shared_ptr<operator_dispatch_detail::OperatorProviderState> provider)
                : provider(std::move(provider))
            {
                this->provider->live_leases.fetch_add(1, std::memory_order_relaxed);
            }

            ~OperatorProviderLease()
            {
                provider->live_leases.fetch_sub(1, std::memory_order_release);
            }

            std::shared_ptr<operator_dispatch_detail::OperatorProviderState> provider;
        };

        /** Render a constrained scalar variable as its actual accepted public
            type when it has exactly one constraint. The variable name is an
            implementation detail in that case; exposing ``PN`` instead of
            ``tuple[str, ...]`` made generated Python signatures less precise
            than native dispatch. */
        [[nodiscard]] std::string scalar_signature_pattern(const ScalarPattern &pattern)
        {
            if (pattern.kind != ScalarPattern::Kind::Var || pattern.constraints.size() != 1)
            {
                return scalar_pattern_to_string(pattern);
            }
            const ValueTypeMetaData *constraint = pattern.constraints.front();
            if (constraint == nullptr) { return scalar_pattern_to_string(pattern); }
            if (constraint->value_kind() == ValueTypeKind::List &&
                constraint->has(ValueTypeFlags::VariadicTuple))
            {
                const std::string_view element =
                    constraint->element_type != nullptr
                        ? constraint->element_type->name()
                        : std::string_view{"scalar"};
                return fmt::format("tuple[{}, ...]", element);
            }
            return std::string{constraint->name()};
        }

        /** A generic nominal TSB (``NominalTSB<Box<T>, ...>``) whose
            generated wiring constructs its origin from the origin's
            arguments. */
        [[nodiscard]] bool generic_nominal_tsb(const TypePattern &pattern) noexcept
        {
            return pattern.kind == TypePattern::Kind::TSB && !pattern.schema_var && !pattern.nominal_projected &&
                   pattern.named_bundle && pattern.scalar.kind == ScalarPattern::Kind::Bundle &&
                   !pattern.scalar.bundle_origin.empty();
        }

        [[nodiscard]] bool value_schema_matches_ts_pattern(const TypePattern &pattern,
                                                           const ValueTypeMetaData *value_schema,
                                                           ResolutionMap &map)
        {
            if (value_schema == nullptr) { return false; }
            TypeRegistry &registry = TypeRegistry::instance();
            switch (pattern.kind)
            {
                case TypePattern::Kind::Var:
                    if (const TSValueTypeMetaData *bound = map.find_ts(pattern.name))
                    {
                        return bound->value_schema == value_schema;
                    }
                    return ts_pattern_match(pattern, registry.ts(value_schema), map);
                case TypePattern::Kind::Concrete:
                    return pattern.meta != nullptr && pattern.meta->value_schema == value_schema;
                case TypePattern::Kind::TS:
                    return scalar_pattern_match(pattern.scalar, value_schema, map);
                case TypePattern::Kind::TSS:
                    return value_schema->value_kind() == ValueTypeKind::Set &&
                           scalar_pattern_match(pattern.scalar, value_schema->element_type, map);
                case TypePattern::Kind::TSL:
                    return value_schema->value_kind() == ValueTypeKind::List &&
                           size_pattern_match(pattern,
                                              value_schema->is_fixed_size()
                                                  ? value_schema->fixed_size
                                                  : unbounded_tsl_size,
                                              map) &&
                           value_schema_matches_ts_pattern(pattern.children[0], value_schema->element_type, map);
                case TypePattern::Kind::TSD:
                    return value_schema->value_kind() == ValueTypeKind::Map &&
                           scalar_pattern_match(pattern.scalar, value_schema->key_type, map) &&
                           value_schema_matches_ts_pattern(pattern.children[0], value_schema->element_type, map);
                case TypePattern::Kind::TSW:
                    // Every window's value is the dynamic list of its live
                    // samples (hgraph#2163), so a window parameter accepts a
                    // dynamic list or variadic tuple of its element type and
                    // refuses a fixed-extent list here rather than at wiring.
                    // A scalar fixes no window shape, so a ``TSWAny`` wildcard
                    // cannot resolve a const target from one; and a window's
                    // current value is checked atomically against its
                    // immutable sample list, which has no conversion from
                    // ``MutableList<T>`` storage. Both are refused here as
                    // well (hgraph#2224). TSL and TSS current values accept
                    // mutable list/set storage structurally, so they do not.
                    return !pattern.any_window &&
                           value_schema->value_kind() == ValueTypeKind::List &&
                           !value_schema->is_fixed_size() && !value_schema->is_mutable() &&
                           scalar_pattern_match(pattern.scalar, value_schema->element_type, map);
                case TypePattern::Kind::TSB:
                    if (value_schema->value_kind() != ValueTypeKind::Bundle ||
                        value_schema->field_count != pattern.children.size())
                    {
                        return false;
                    }
                    // Fields pair by name, in any order (WIR-15).
                    return detail::pair_fields_by_name(
                        pattern.children.size(), [&](std::size_t i) { return std::string_view{pattern.field_names[i]}; },
                        value_schema->field_count,
                        [&](std::size_t i) { return detail::bundle_field_name(*value_schema, i); },
                        [&](std::size_t i, std::size_t j) {
                            return value_schema_matches_ts_pattern(pattern.children[i], value_schema->fields[j].type, map);
                        });
                case TypePattern::Kind::REF:
                    return false;
                case TypePattern::Kind::Signal:
                    return value_schema == scalar_type<Bool>();
            }
            return false;
        }

        [[nodiscard]] bool scalar_value_matches_ts_schema(
            const TSValueTypeMetaData *target, const Value &value, int &rank_adjustment)
        {
            const auto *source = value.schema();
            if (target == nullptr || source == nullptr ||
                !operator_dispatch_detail::auto_const_value_matches(*target, *source))
            {
                return false;
            }
            rank_adjustment += static_cast<int>(
                operator_dispatch_detail::opaque_auto_const_distance(*target, *source)
                    .value_or(0));
            return true;
        }

        [[nodiscard]] bool scalar_value_matches_ts_pattern(
            const TypePattern &pattern, const Value &value, ResolutionMap &map,
            int &rank_adjustment)
        {
            if (pattern.kind == TypePattern::Kind::REF && !pattern.children.empty())
            {
                // A scalar promoting into a REF input: the const it lifts to
                // adapts through the to-REF binding, so match the TARGET.
                return scalar_value_matches_ts_pattern(
                    pattern.children[0], value, map, rank_adjustment);
            }
            if (pattern.kind == TypePattern::Kind::Var)
            {
                if (const TSValueTypeMetaData *bound = map.find_ts(pattern.name))
                {
                    return scalar_value_matches_ts_schema(bound, value, rank_adjustment);
                }
            }
            if (pattern.kind == TypePattern::Kind::Concrete)
            {
                return scalar_value_matches_ts_schema(
                    pattern.meta, value, rank_adjustment);
            }
            if (pattern.kind == TypePattern::Kind::TS &&
                pattern.scalar.kind == ScalarPattern::Kind::Concrete)
            {
                const auto *target = TypeRegistry::instance().ts(pattern.scalar.meta);
                return scalar_value_matches_ts_schema(target, value, rank_adjustment);
            }
            if (pattern.kind == TypePattern::Kind::TS &&
                pattern.scalar.kind == ScalarPattern::Kind::Var)
            {
                if (const ValueTypeMetaData *bound = map.find_scalar(pattern.scalar.name))
                {
                    const auto *target = TypeRegistry::instance().ts(bound);
                    return scalar_value_matches_ts_schema(target, value, rank_adjustment);
                }
            }
            // A plain value lifts to a const of the resolved type. It is no
            // port whose layout an input keeps, so how it is stored is not
            // recorded: ``TS<Token<X>>`` still steps aside for a
            // ``Token[Owned[B]]`` value (hgraph#2242).
            auto       storage = map.scalar_storage;
            const bool matched = value_schema_matches_ts_pattern(pattern, value.schema(), map);
            map.scalar_storage = std::move(storage);
            return matched;
        }

        [[nodiscard]] bool ts_pattern_constructible(const TypePattern &pattern, const ResolutionMap &map);
        [[nodiscard]] bool pattern_interns_names(const TypePattern &pattern) noexcept;
        [[nodiscard]] const TSValueTypeMetaData *ts_pattern_probe(const TypePattern &pattern, const ResolutionMap &map);
        [[nodiscard]] bool scalar_pattern_interns_names(const ScalarPattern &pattern) noexcept;

        /** Whether the bindings can construct the scalar ``pattern``
            describes, as the generated ``scalar_resolver`` constructs it,
            without running that (registering) resolver. The question is
            structural all the way down. A generic nominal origin is built
            from its OWN arguments, never from the origin's whole-bundle
            variable, which every instantiation of the origin shares and any
            other input may bind (GEN-1.3), so ``Wrap<Param<T>>`` needs ``T``
            bound. The generated resolver also resolves the origin's fields
            and parents, so those must be constructible too; an origin with
            no arguments needs only them. A schema projection asks the same
            of its source pattern rather than resolving it, which could
            register a name. A composite needs each child, a variable must
            be bound, and a wildcard never is. */
        [[nodiscard]] bool scalar_pattern_constructible(const ScalarPattern &pattern, const ResolutionMap &map)
        {
            const auto constructible = [&](const ScalarPattern &child) { return scalar_pattern_constructible(child, map); };
            const auto children_constructible = [&] { return std::ranges::all_of(pattern.children, constructible); };
            switch (pattern.kind)
            {
                case ScalarPattern::Kind::Var: return map.find_scalar(pattern.name) != nullptr;
                case ScalarPattern::Kind::Concrete: return pattern.meta != nullptr;
                case ScalarPattern::Kind::Bundle:
                    if (!pattern.bundle_origin.empty())
                    {
                        return children_constructible() && std::ranges::all_of(pattern.bundle_fields, constructible) &&
                               std::ranges::all_of(pattern.bundle_parents, constructible);
                    }
                    return pattern.schema_var && map.find_scalar(pattern.name) != nullptr;
                case ScalarPattern::Kind::HomogeneousTuple:
                case ScalarPattern::Kind::List:
                case ScalarPattern::Kind::Set:
                case ScalarPattern::Kind::Series:
                case ScalarPattern::Kind::Map:
                case ScalarPattern::Kind::FixedTuple:
                    return children_constructible();
                case ScalarPattern::Kind::Frame:
                    return !pattern.children.empty() && constructible(pattern.children[0]) &&
                           (pattern.children.size() == 1 || pattern.optional_metadata ||
                            constructible(pattern.children[1]));
                case ScalarPattern::Kind::Array:
                    return children_constructible() &&
                           std::ranges::all_of(pattern.dimensions, [&](const auto &dimension) {
                               return !dimension.variable || map.find_size(dimension.name).has_value();
                           });
                case ScalarPattern::Kind::SchemaProjection:
                {
                    if (pattern.projected == nullptr || pattern.project_value == nullptr) { return false; }
                    // The provider must accept the source the generated
                    // resolver would build. A named source is never resolved
                    // here, which would register its name even for a vetoed
                    // candidate: ts_pattern_probe stages it in a registry
                    // probe, which answers with the schema registered under
                    // that name or an unpublished staged one, and refuses
                    // what the registry would refuse at wiring.
                    if (!ts_pattern_constructible(*pattern.projected, map)) { return false; }
                    const TSValueTypeMetaData *source = nullptr;
                    try
                    {
                        source = ts_pattern_probe(*pattern.projected, map);
                    }
                    catch (const std::invalid_argument &)
                    {
                        return false;  // the registry refuses the source the wiring would build
                    }
                    return source == nullptr || pattern.project_value(source) != nullptr;
                }
                case ScalarPattern::Kind::UnknownTuple: return false;
            }
            return false;
        }

        /** The time-series counterpart of ``scalar_pattern_constructible``:
            whether the generated ``ts_resolver`` can build ``pattern`` from
            the bindings, asked without resolving it. A held projection also
            builds its temporal parents. */
        [[nodiscard]] bool ts_pattern_constructible(const TypePattern &pattern, const ResolutionMap &map)
        {
            const auto constructible = [&](const TypePattern &child) { return ts_pattern_constructible(child, map); };
            switch (pattern.kind)
            {
                case TypePattern::Kind::Var: return map.find_ts(pattern.name) != nullptr;
                case TypePattern::Kind::Concrete: return pattern.meta != nullptr;
                case TypePattern::Kind::TS:
                case TypePattern::Kind::TSS: return scalar_pattern_constructible(pattern.scalar, map);
                case TypePattern::Kind::TSW:
                    return !pattern.any_window && scalar_pattern_constructible(pattern.scalar, map);
                case TypePattern::Kind::TSL:
                    return !pattern.children.empty() && constructible(pattern.children[0]) &&
                           (!pattern.size_var || map.find_size(pattern.size_name).has_value());
                case TypePattern::Kind::TSD:
                    return !pattern.children.empty() && scalar_pattern_constructible(pattern.scalar, map) &&
                           constructible(pattern.children[0]);
                case TypePattern::Kind::TSB:
                    if (pattern.schema_var) { return map.find_ts(pattern.name) != nullptr; }
                    if (!std::ranges::all_of(pattern.children, constructible)) { return false; }
                    if (pattern.nominal_projected)
                    {
                        return scalar_pattern_constructible(pattern.scalar, map) &&
                               std::ranges::all_of(pattern.nominal_parents, constructible);
                    }
                    return !generic_nominal_tsb(pattern) || scalar_pattern_constructible(pattern.scalar, map);
                case TypePattern::Kind::REF: return !pattern.children.empty() && constructible(pattern.children[0]);
                case TypePattern::Kind::Signal: return true;
            }
            return false;
        }

        /** The time-series schema a constructible ``pattern`` resolves
            to, found without publishing a name, so a schema-projection
            provider can be asked to accept it. A pattern that interns no
            name is resolved (structure only). A named ``TSB`` keeps its
            named identity through ``tsb`` run inside ``TypeRegistry::probe``:
            the schema registered under its name when that has exactly the
            probed fields, otherwise an unpublished staged one. A name the
            registry would refuse (registered with other fields, or a value
            ``Bundle`` of other fields) throws its ``std::invalid_argument``
            (hgraph#2251). A generic or projected nominal ``TSB``,
            whose name is not known without building its origin, is stood in
            for by the structural ``TSB`` of its fields. ``nullptr`` when a
            position cannot be built without publishing a name (a scalar
            leaf over a generic origin); the caller then relies on
            constructibility alone. */
        [[nodiscard]] const TSValueTypeMetaData *ts_pattern_probe(const TypePattern &pattern, const ResolutionMap &map)
        {
            if (!pattern_interns_names(pattern)) { return ts_pattern_resolve(pattern, map); }
            TypeRegistry &registry = TypeRegistry::instance();
            switch (pattern.kind)
            {
                case TypePattern::Kind::TSB:
                {
                    if (pattern.schema_var) { return map.find_ts(pattern.name); }
                    std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
                    fields.reserve(pattern.children.size());
                    for (std::size_t i = 0; i < pattern.children.size(); ++i)
                    {
                        const TSValueTypeMetaData *child = ts_pattern_probe(pattern.children[i], map);
                        if (child == nullptr) { return nullptr; }
                        fields.emplace_back(pattern.field_names[i], child);
                    }
                    if (pattern.named_bundle && !pattern.nominal_projected && !generic_nominal_tsb(pattern) &&
                        !pattern.bundle_name.empty())
                    {
                        // Staged, not published; a refusal propagates.
                        return registry.probe([&] { return registry.tsb(pattern.bundle_name, fields); });
                    }
                    return registry.un_named_tsb(fields);
                }
                case TypePattern::Kind::TSL:
                {
                    const TSValueTypeMetaData *element = ts_pattern_probe(pattern.children[0], map);
                    if (element == nullptr) { return nullptr; }
                    std::size_t size = pattern.fixed_size;
                    if (pattern.size_var)
                    {
                        const std::optional<std::size_t> bound = map.find_size(pattern.size_name);
                        if (!bound.has_value()) { return nullptr; }
                        size = *bound;
                    }
                    return registry.tsl(element, size);
                }
                case TypePattern::Kind::TSD:
                {
                    if (scalar_pattern_interns_names(pattern.scalar)) { return nullptr; }
                    const ValueTypeMetaData   *key   = scalar_pattern_resolve(pattern.scalar, map);
                    const TSValueTypeMetaData *value = ts_pattern_probe(pattern.children[0], map);
                    return key != nullptr && value != nullptr ? registry.tsd(key, value) : nullptr;
                }
                case TypePattern::Kind::REF:
                {
                    const TSValueTypeMetaData *target = ts_pattern_probe(pattern.children[0], map);
                    return target != nullptr ? registry.ref(target) : nullptr;
                }
                default: return nullptr;
            }
        }

        /** Whether resolving the scalar ``pattern`` can intern a NAME: it
            builds a generic nominal origin, or projects from a source that
            interns one. Such a pattern cannot be resolved while matching,
            and the erased resolver would answer a generic origin with the
            origin's shared whole-bundle binding rather than what the
            generated resolver builds from the arguments. */
        [[nodiscard]] bool scalar_pattern_interns_names(const ScalarPattern &pattern) noexcept
        {
            if (pattern.kind == ScalarPattern::Kind::Bundle && !pattern.bundle_origin.empty()) { return true; }
            if (pattern.kind == ScalarPattern::Kind::SchemaProjection)
            {
                return pattern.projected != nullptr && pattern_interns_names(*pattern.projected);
            }
            return std::ranges::any_of(pattern.children, scalar_pattern_interns_names);
        }

        /** The schema ``expected`` supplies at each child position of the
            structural scalar ``pattern``, navigated as the matcher does;
            empty when ``expected`` does not have that shape. */
        [[nodiscard]] std::vector<const ValueTypeMetaData *> expected_scalar_children(
            const ScalarPattern &pattern, const ValueTypeMetaData &expected)
        {
            switch (pattern.kind)
            {
                case ScalarPattern::Kind::List:
                case ScalarPattern::Kind::Set:
                case ScalarPattern::Kind::Series: return {expected.element_type};
                case ScalarPattern::Kind::HomogeneousTuple:
                    if (expected.value_kind() == ValueTypeKind::List) { return {expected.element_type}; }
                    if (expected.value_kind() == ValueTypeKind::Tuple && expected.field_count != 0)
                    {
                        return {expected.fields[0].type};
                    }
                    return {};
                case ScalarPattern::Kind::FixedTuple:
                {
                    if (expected.value_kind() != ValueTypeKind::Tuple) { return {}; }
                    std::vector<const ValueTypeMetaData *> out;
                    for (std::size_t i = 0; i < expected.field_count; ++i) { out.push_back(expected.fields[i].type); }
                    return out;
                }
                case ScalarPattern::Kind::Map: return {expected.key_type, expected.element_type};
                case ScalarPattern::Kind::Frame: return {expected.element_type, expected.key_type};
                case ScalarPattern::Kind::Array:
                {
                    const ValueTypeMetaData *current = &expected;
                    for (std::size_t i = 0; i < pattern.dimensions.size() && current != nullptr; ++i)
                    {
                        current = current->element_type;
                    }
                    return {current};
                }
                default: return {};
            }
        }

        /** The scalar schema the generated resolver builds for ``pattern``
            under the bindings, found without registering a name: ``nullptr``
            unless it is ``expected`` or a structural schema interned from
            the bindings. ``expected`` is the schema the lifted value supplies
            at this position, so a generic origin built from its own
            arguments is recognised only when every argument rebuilds the
            argument ``expected`` carries: ``Token<HomogeneousTuple<X>>``
            does not rebuild ``Token[tuple[int, int]]``. A position that
            interns no name is resolved, since that interns structure only. */
        [[nodiscard]] const ValueTypeMetaData *scalar_pattern_rebuild(const ScalarPattern &pattern,
                                                                      const ResolutionMap &map,
                                                                      const ValueTypeMetaData *expected)
        {
            expected = value_schema_without_storage(expected);
            if (expected == nullptr) { return nullptr; }
            if (!scalar_pattern_interns_names(pattern)) { return scalar_pattern_resolve(pattern, map); }
            switch (pattern.kind)
            {
                case ScalarPattern::Kind::Bundle:
                {
                    if (expected->value_kind() != ValueTypeKind::Bundle ||
                        (expected->bundle_hierarchy != nullptr && expected->bundle_hierarchy->ordinary_origin != nullptr))
                    {
                        return nullptr;
                    }
                    const std::string_view name = expected->name();
                    if (!name.starts_with(pattern.bundle_origin) || name.size() <= pattern.bundle_origin.size() ||
                        name[pattern.bundle_origin.size()] != '[')
                    {
                        return nullptr;
                    }
                    // The arguments are compared exactly, storage included:
                    // the origin is specialized by the argument schema
                    // itself, so a Token[Owned[B]] is not the Token[B] the
                    // generated resolver builds from X = B.
                    const auto &arguments = expected->bundle_generic_arguments();
                    if (arguments.size() != pattern.children.size()) { return nullptr; }
                    for (std::size_t i = 0; i < arguments.size(); ++i)
                    {
                        if (arguments[i] == nullptr ||
                            scalar_pattern_rebuild(pattern.children[i], map, arguments[i]) != arguments[i])
                        {
                            return nullptr;
                        }
                    }
                    return scalar_pattern_constructible(pattern, map) ? expected : nullptr;
                }
                case ScalarPattern::Kind::SchemaProjection:
                    // Matching checked the exact round trip through the
                    // bound source; the source itself is never resolved here.
                    return scalar_pattern_constructible(pattern, map) ? expected : nullptr;
                case ScalarPattern::Kind::UnknownTuple: return nullptr;
                default: break;
            }
            const std::vector<const ValueTypeMetaData *> slots = expected_scalar_children(pattern, *expected);
            if (slots.size() < pattern.children.size()) { return nullptr; }
            ScalarPattern rebuilt = pattern;
            for (std::size_t i = 0; i < pattern.children.size(); ++i)
            {
                if (!scalar_pattern_interns_names(pattern.children[i])) { continue; }
                const ValueTypeMetaData *child = scalar_pattern_rebuild(pattern.children[i], map, slots[i]);
                if (child == nullptr) { return nullptr; }
                rebuilt.children[i] = ScalarPattern::concrete(child);
            }
            return scalar_pattern_resolve(rebuilt, map);
        }

        /** Whether resolving ``pattern`` interns a NAME: a named, nominal
            or generic-nominal TSB anywhere in it, or a scalar position that
            builds a generic origin. Resolving such a target registers that
            name, which matching must not do; resolving any other target
            only interns structural schemas. */
        [[nodiscard]] bool pattern_interns_names(const TypePattern &pattern) noexcept
        {
            if (scalar_pattern_interns_names(pattern.scalar)) { return true; }
            switch (pattern.kind)
            {
                case TypePattern::Kind::TSB:
                    if (pattern.schema_var) { return false; }
                    if (pattern.named_bundle || pattern.nominal_projected || generic_nominal_tsb(pattern)) { return true; }
                    return std::ranges::any_of(pattern.children, pattern_interns_names);
                case TypePattern::Kind::TSL:
                case TypePattern::Kind::TSD:
                case TypePattern::Kind::REF:
                    return std::ranges::any_of(pattern.children, pattern_interns_names);
                default: return false;
            }
        }

        /** Field-wise form of the lift check, for a target that interns a
            name (so it cannot be built while matching).
            Each position asks what the current-value compatibility of the
            resolved target would ask. ``top`` marks the lifted value
            itself, where the auto-const extras (mutable map snapshot,
            opaque widening) apply; nested positions follow plain
            current-value compatibility, as the generated const does. */
        [[nodiscard]] bool scalar_lifts_into_pattern(const TypePattern &pattern,
                                                     const ValueTypeMetaData &value,
                                                     const ResolutionMap &map,
                                                     bool top)
        {
            const auto accepts = [&](const TSValueTypeMetaData *target) {
                if (target == nullptr || target->value_schema == nullptr) { return false; }
                return top ? operator_dispatch_detail::auto_const_value_matches(*target, value)
                           : current_value_schema_compatible(*target, value);
            };
            switch (pattern.kind)
            {
                case TypePattern::Kind::REF:
                    // The const lifts at the referenced target; the input
                    // binding inserts the to-REF adaptation.
                    return top && !pattern.children.empty() &&
                           scalar_lifts_into_pattern(pattern.children[0], value, map, top);
                case TypePattern::Kind::Var: return accepts(map.find_ts(pattern.name));
                case TypePattern::Kind::Concrete: return accepts(pattern.meta);
                case TypePattern::Kind::TS:
                case TypePattern::Kind::TSS:
                case TypePattern::Kind::TSW:
                {
                    if (!scalar_pattern_interns_names(pattern.scalar)) { return accepts(ts_pattern_resolve(pattern, map)); }
                    // Built from the bindings as the generated resolver
                    // builds it, never from the shared origin binding: the
                    // scalar is rebuilt against what the value supplies at
                    // that position (the value itself, a set's element or a
                    // window list's element), then the leaf is resolved with
                    // its own shape and checked as any other target.
                    const ValueTypeMetaData *supplied = &value;
                    if (pattern.kind != TypePattern::Kind::TS)
                    {
                        const auto kind = pattern.kind == TypePattern::Kind::TSS ? ValueTypeKind::Set : ValueTypeKind::List;
                        if (value.value_kind() != kind) { return false; }
                        supplied = value.element_type;
                    }
                    const auto *scalar = scalar_pattern_rebuild(pattern.scalar, map, supplied);
                    if (scalar == nullptr) { return false; }
                    TypePattern leaf = pattern;
                    leaf.scalar      = ScalarPattern::concrete(scalar);
                    return accepts(ts_pattern_resolve(leaf, map));
                }
                case TypePattern::Kind::Signal: return accepts(ts_pattern_resolve(pattern, map));
                case TypePattern::Kind::TSL:
                    return value.value_kind() == ValueTypeKind::List && value.element_type != nullptr &&
                           scalar_lifts_into_pattern(pattern.children[0], *value.element_type, map, false);
                case TypePattern::Kind::TSD:
                {
                    // As current_value_schema_compatible_dict: the keys agree
                    // once storage is stripped.
                    if (value.value_kind() != ValueTypeKind::Map) { return false; }
                    const auto *key = scalar_pattern_interns_names(pattern.scalar)
                                          ? scalar_pattern_rebuild(pattern.scalar, map, value.key_type)
                                          : scalar_pattern_resolve(pattern.scalar, map);
                    return value.element_type != nullptr &&
                           key != nullptr &&
                           value_schema_without_storage(key) == value_schema_without_storage(value.key_type) &&
                           scalar_lifts_into_pattern(pattern.children[0], *value.element_type, map, false);
                }
                case TypePattern::Kind::TSB:
                {
                    if (pattern.schema_var) { return accepts(map.find_ts(pattern.name)); }
                    if (value.value_kind() != ValueTypeKind::Bundle ||
                        value.field_count != pattern.children.size())
                    {
                        return false;
                    }
                    // As current_value_schema_compatible_bundle: fields pair
                    // by name, in any order (WIR-15).
                    if (!detail::pair_fields_by_name(
                            pattern.children.size(), [&](std::size_t i) { return std::string_view{pattern.field_names[i]}; },
                            value.field_count, [&](std::size_t i) { return detail::bundle_field_name(value, i); },
                            [&](std::size_t i, std::size_t j) {
                                return value.fields[j].type != nullptr &&
                                       scalar_lifts_into_pattern(pattern.children[i], *value.fields[j].type, map, false);
                            }))
                    {
                        return false;
                    }
                    // The generated wiring must be able to construct the
                    // nominal origin of a generic or projected TSB from the
                    // candidate's bindings - the origin's own arguments,
                    // fields and parents in turn - and a projection's held
                    // temporal parents as well.
                    if (pattern.nominal_projected)
                    {
                        return scalar_pattern_constructible(pattern.scalar, map) &&
                               std::ranges::all_of(pattern.nominal_parents, [&](const TypePattern &parent) {
                                   return ts_pattern_constructible(parent, map);
                               });
                    }
                    return !generic_nominal_tsb(pattern) || scalar_pattern_constructible(pattern.scalar, map);
                }
            }
            return false;
        }

        /** Whether a scalar of schema ``value`` lifts to a const at the
            target ``pattern`` resolves to under the candidate's completed
            bindings, as ``wire_scalar_const`` checks it (hgraph#2242),
            without publishing any name while the candidate is only being
            matched. A target that interns no name is resolved and checked
            exactly; one that does is checked field-wise. Whether the
            wiring can then INTERN those names is asked separately of the
            registry, by ``input_targets_intern`` (hgraph#2251). */
        [[nodiscard]] bool scalar_lifts_as_const(const TypePattern &pattern,
                                                 const ValueTypeMetaData &value,
                                                 const ResolutionMap &map)
        {
            if (pattern_interns_names(pattern)) { return scalar_lifts_into_pattern(pattern, value, map, true); }
            const TSValueTypeMetaData *target = ts_pattern_resolve(pattern, map);
            while (target != nullptr && target->kind == TSTypeKind::REF) { target = target->referenced_ts(); }
            return target != nullptr && target->value_schema != nullptr &&
                   operator_dispatch_detail::auto_const_value_matches(*target, value);
        }

        // Match one candidate against the supplied arguments, binding into a fresh
        // ``map``. On failure ``why`` records a human-readable reason and ``map`` is
        // discarded by the caller. This is the runtime matcher shared by every
        // candidate (C++ today, Python later).
        struct NormalizedCall
        {
            std::vector<WiringArg>                          args{};
            /** Collected ``**kwargs`` in call order: ports pass through;
                plain VALUES lift to const sources once a winner is chosen
                (Python's scalar-kwargs rule). */
            std::vector<std::pair<std::string, WiringArg>>  kwargs{};
            int                                             defaults_used{0};
        };

        constexpr int variadic_pack_fixed_input_penalty = 100'000'000;

        /** The rank an input adds for how far its port is from the resolved
            type. ``storage_adaptations`` counts the ports that differ from it
            only in how they are stored: never a rank, but it separates
            overloads that rank the same, so ``TS<Owned<B>>`` still beats
            ``TS<B>`` for a ``TS[Owned[B]]`` port. */
        [[nodiscard]] int input_adaptation_rank(const TypePattern &pattern,
                                                const TSValueTypeMetaData *concrete,
                                                const ResolutionMap &map,
                                                int &storage_adaptations)
        {
            if (concrete == nullptr)
            {
                return 0;
            }

            // Only compared, never wired: resolve the target and compare it,
            // dereferences included, in one registration probe, so a
            // candidate that loses publishes no name (not even a REF-bearing
            // target's "<name>_deref"), and a target the registry refuses
            // ranks nothing here (hgraph#2251).
            TypeRegistry &registry = TypeRegistry::instance();
            const TSValueTypeMetaData *expected = nullptr;
            const TSValueTypeMetaData *actual = nullptr;
            bool equivalent = false;
            try
            {
                registry.probe([&] {
                    const TSValueTypeMetaData *resolved = ts_pattern_resolve(pattern, map);
                    expected = registry.dereference(resolved);
                    actual = registry.dereference(concrete);
                    equivalent = time_series_value_equivalent(resolved, concrete);
                });
            }
            catch (const std::invalid_argument &)
            {
                return 0;
            }
            if (equivalent && expected != actual) { ++storage_adaptations; }
            if (expected == nullptr || actual == nullptr || equivalent ||
                expected->kind != TSTypeKind::TS || actual->kind != TSTypeKind::TS)
            {
                return 0;
            }

            // Prefer an exact payload match over nullable widening.
            if (graph_wiring_detail::binding_adapts_to_optional(expected, actual)) { return 1; }

            const auto distance = registry.value_inheritance_distance(
                value_schema_without_storage(actual->value_schema), value_schema_without_storage(expected->value_schema));
            return distance.has_value() ? static_cast<int>(*distance) : 0;
        }

        [[nodiscard]] bool append_tail_arg(const WiringArg &arg,
                                           std::vector<WiringArg> &tail,
                                           std::string *why)
        {
            if (!arg.from_variadic_tail)
            {
                tail.push_back(arg);
                return true;
            }
            if (arg.kind != WiringArg::Kind::TimeSeries || !arg.port.is_structural_source())
            {
                if (why != nullptr) { *why = "packed variadic tail is not a structural time-series source"; }
                return false;
            }

            const auto *schema = TypeRegistry::instance().dereference(arg.port.schema);
            if (schema == nullptr || schema->kind != TSTypeKind::TSL)
            {
                if (why != nullptr) { *why = "packed variadic tail is not a TSL"; }
                return false;
            }

            for (const WiringPortRef &child : arg.port.structural_children())
            {
                WiringArg child_arg;
                child_arg.kind = WiringArg::Kind::TimeSeries;
                child_arg.port = child;
                tail.push_back(std::move(child_arg));
            }
            return true;
        }

        /**
         * Map the call onto the candidate's declared parameters using the
         * Python calling rules: positional arguments fill parameters in
         * order (overflow goes to the variadic tail), named arguments target
         * named parameters (after all positional ones), omitted parameters
         * take their declared defaults, and named arguments matching no
         * parameter collect into ``**kwargs`` when the candidate has one.
         * The output is positional: arguments in declared parameter order,
         * defaults materialised, tail appended.
         */
        bool normalize_call(const OperatorImpl &impl,
                            std::span<const WiringArg> args,
                            NormalizedCall &out,
                            std::string *why)
        {
            const std::size_t fixed =
                impl.variadic && !impl.params.empty() ? impl.params.size() - 1 : impl.params.size();
            // Params beyond ``positional_params`` are keyword-only (Python's
            // params after *args): positional arguments never fill them.
            const std::size_t positional_limit = std::min(impl.positional_params, fixed);

            std::size_t positional = 0;
            while (positional < args.size() && args[positional].name.empty()) { ++positional; }
            for (std::size_t i = positional; i < args.size(); ++i)
            {
                if (args[i].name.empty())
                {
                    if (why != nullptr) { *why = "positional argument follows a named argument"; }
                    return false;
                }
            }

            if (!impl.variadic && positional > positional_limit)
            {
                if (why != nullptr)
                {
                    *why = fmt::format("expects at most {} positional argument(s), got {}", positional_limit,
                                       positional);
                }
                return false;
            }

            std::vector<std::optional<WiringArg>> filled(fixed);
            std::vector<WiringArg>                tail;
            // A positional value that is not a type passes over a type
            // argument with a default onto the next positional parameter,
            // when that parameter is required: ``zero[TS[int]](add_)``
            // reaches ``op`` (ruling 2026-09-24). An optional next parameter
            // keeps the 0.5 positions (RFC 0033): ``const(value, delay)`` and
            // ``replay(key, id)`` are still rejected.
            const auto passes_over = [&](std::size_t slot, const WiringArg &arg) {
                const ParamPattern &param = impl.params[slot];
                if (param.kind != ParamPattern::Kind::TypeArg || !param.has_default()) { return false; }
                if (impl.params[slot + 1].has_default()) { return false; }
                if (arg.kind == WiringArg::Kind::TimeSeries) { return true; }
                return arg.scalar_value.has_value() && arg.scalar_value.try_as<TypeCarrier>() == nullptr;
            };
            std::size_t slot = 0;
            for (std::size_t i = 0; i < positional; ++i)
            {
                while (slot + 1 < positional_limit && passes_over(slot, args[i])) { ++slot; }
                if (slot < positional_limit) { filled[slot++] = args[i]; }
                else if (!impl.variadic)
                {
                    if (why != nullptr)
                    {
                        *why = fmt::format("expects at most {} positional argument(s), got {}", positional_limit,
                                           positional);
                    }
                    return false;
                }
                else if (!append_tail_arg(args[i], tail, why)) { return false; }
            }

            for (std::size_t i = positional; i < args.size(); ++i)
            {
                const WiringArg &named = args[i];
                std::size_t      index = fixed;
                for (std::size_t p = 0; p < fixed; ++p)
                {
                    if (!impl.params[p].name.empty() && impl.params[p].name == named.name)
                    {
                        index = p;
                        break;
                    }
                }
                if (index < fixed)
                {
                    if (filled[index].has_value())
                    {
                        if (why != nullptr) { *why = fmt::format("got multiple values for argument '{}'", named.name); }
                        return false;
                    }
                    filled[index] = named;
                }
                else if (impl.has_kwargs)
                {
                    // Ports collect directly; a plain VALUE is accepted and
                    // lifts to a const source once this candidate wins
                    // (Python's scalar-kwargs rule - value -> const).
                    if (std::find_if(out.kwargs.begin(), out.kwargs.end(),
                                     [&](const auto &kw) { return kw.first == named.name; }) !=
                        out.kwargs.end())
                    {
                        if (why != nullptr) { *why = fmt::format("got multiple values for argument '{}'", named.name); }
                        return false;
                    }
                    out.kwargs.emplace_back(named.name, named);
                }
                else
                {
                    if (why != nullptr) { *why = fmt::format("got an unexpected keyword argument '{}'", named.name); }
                    return false;
                }
            }

            for (std::size_t p = 0; p < fixed; ++p)
            {
                if (filled[p].has_value()) { continue; }
                if (impl.params[p].default_value.has_value())
                {
                    WiringArg synthesised;
                    if (impl.params[p].kind == ParamPattern::Kind::Input &&
                        !impl.params[p].default_value->has_value())
                    {
                        // None default on a time-series parameter: a null
                        // source — the input is left unwired.
                        synthesised.kind = WiringArg::Kind::TimeSeries;
                    }
                    else
                    {
                        synthesised.kind         = WiringArg::Kind::Scalar;
                        synthesised.scalar_value = *impl.params[p].default_value;
                        synthesised.scalar_meta  = synthesised.scalar_value.schema();
                    }
                    synthesised.from_default = true;
                    filled[p] = std::move(synthesised);
                    ++out.defaults_used;
                    continue;
                }
                if (impl.params[p].kind == ParamPattern::Kind::TypeArg && impl.params[p].default_pattern.has_value())
                {
                    // A deferred type argument (RFC 0033): an empty carrier
                    // slot the matcher materialises after the resolvers ran.
                    WiringArg synthesised;
                    synthesised.kind        = WiringArg::Kind::Scalar;
                    synthesised.scalar_meta = scalar_descriptor<TypeCarrier>::value_meta();
                    synthesised.from_default = true;
                    filled[p] = std::move(synthesised);
                    ++out.defaults_used;
                    continue;
                }
                if (why != nullptr)
                {
                    *why = impl.params[p].name.empty()
                               ? fmt::format("missing required argument {}", p)
                               : fmt::format("missing required argument '{}'", impl.params[p].name);
                }
                return false;
            }

            out.args.reserve(fixed + tail.size());
            for (auto &filled_arg : filled) { out.args.push_back(std::move(*filled_arg)); }
            for (auto &arg : tail) { out.args.push_back(std::move(arg)); }
            return true;
        }

        /** Whether the registry would intern every input target the
            candidate's generated wiring resolves, asked without publishing
            a name (hgraph#2251). Each input's ``target_resolver`` runs, in
            argument order, inside one ``TypeRegistry::probe``, so names one
            input stages are seen by the next as at wiring. The registry
            refusing a target (``std::invalid_argument``) makes the
            candidate step aside. Any other failure is not a refusal - an
            unbound variable, a registration the probe cannot stage - and
            leaves the decision to the wiring, as before. */
        [[nodiscard]] bool input_targets_intern(const OperatorImpl &impl, std::span<const WiringArg> args,
                                                const ResolutionMap &map, std::string *why)
        {
            if (impl.bound_target_resolvers.empty() &&
                std::ranges::none_of(impl.params, [](const ParamPattern &param) { return param.target_resolver != nullptr; }))
            {
                return true;
            }
            std::optional<std::string> refusal;
            TypeRegistry &registry = TypeRegistry::instance();
            // Resolve a target as the wiring does and, where the wiring binds
            // a source to it (adapt_source_for_input), dereference it too:
            // that interns a REF-bearing target's "<name>_deref". True when
            // the registry refuses either, with ``refusal`` set.
            const auto refused = [&](const auto &resolver, bool binds_source, std::string_view what) {
                try
                {
                    const TSValueTypeMetaData *target = resolver(map);
                    if (binds_source && target != nullptr) { static_cast<void>(registry.dereference(target)); }
                }
                catch (const std::invalid_argument &error)
                {
                    refusal = fmt::format("{} target cannot be registered: {}", what, error.what());
                    return true;
                }
                catch (const std::exception &)
                {
                    // Not a refusal; the wiring decides.
                }
                return false;
            };
            registry.probe([&] {
                for (std::size_t i = 0; !impl.params.empty() && i < args.size(); ++i)
                {
                    const ParamPattern &param = impl.params[std::min(i, impl.params.size() - 1)];
                    if (param.kind != ParamPattern::Kind::Input || param.target_resolver == nullptr) { continue; }
                    const bool port = args[i].kind == WiringArg::Kind::TimeSeries;
                    if (port && !param.target_resolved_for_ports) { continue; }
                    // A schema-less port is the None default: an unwired input.
                    const bool binds_source = port && args[i].port.schema != nullptr;
                    if (refused(param.target_resolver, binds_source, fmt::format("input {}", i))) { return; }
                }
                for (const auto resolver : impl.bound_target_resolvers)
                {
                    if (refused(resolver, true, "pack or context input")) { return; }
                }
            });
            if (!refusal.has_value()) { return true; }
            if (why != nullptr) { *why = std::move(*refusal); }
            return false;
        }

        bool try_match(const OperatorImpl &impl,
                       std::vector<WiringArg> &args,
                       std::span<const std::pair<std::string, WiringArg>> kwargs,
                       std::optional<bool> output_required,
                       const TSValueTypeMetaData *expected_output,
                       ResolutionMap &map,
                       int &rank_adjustment,
                       int &storage_adaptations,
                       std::string *why,
                       GlobalStateView global_state,
                       Wiring *wiring,
                       bool &requires_rejected)
        {
            if (output_required.has_value() && impl.has_output != *output_required)
            {
                if (why != nullptr)
                {
                    *why = *output_required ? "candidate has no output" : "candidate unexpectedly has an output";
                }
                return false;
            }
            const std::size_t fixed_params =
                impl.variadic && !impl.params.empty() ? impl.params.size() - 1 : impl.params.size();
            if (impl.variadic ? args.size() < fixed_params : impl.params.size() != args.size())
            {
                if (why != nullptr)
                {
                    *why = impl.variadic
                               ? fmt::format("expects at least {} argument(s), got {}", fixed_params, args.size())
                               : fmt::format("expects {} argument(s), got {}", impl.params.size(), args.size());
                }
                return false;
            }
            const auto cardinality_matches = [&](std::string_view kind, const OperatorPackCardinality &cardinality,
                                                 std::size_t count) {
                if (cardinality.contains(count)) { return true; }
                if (why != nullptr) {
                    if (cardinality.maximum == OperatorPackCardinality::unbounded) {
                        *why = fmt::format("{} pack expects at least {} argument(s), got {}", kind, cardinality.minimum, count);
                    } else if (cardinality.minimum == cardinality.maximum) {
                        *why = fmt::format("{} pack expects exactly {} argument(s), got {}", kind, cardinality.minimum, count);
                    } else {
                        *why = fmt::format("{} pack expects {} to {} argument(s), got {}", kind, cardinality.minimum,
                                           cardinality.maximum, count);
                    }
                }
                return false;
            };
            if (impl.variadic && !cardinality_matches("positional", impl.positional_pack_cardinality, args.size() - fixed_params)) {
                return false;
            }
            if (impl.has_kwargs && !cardinality_matches("keyword", impl.keyword_pack_cardinality, kwargs.size())) { return false; }
            if (impl.homogeneous_variadic) { map.bind_size("args_len", args.size() - fixed_params); }
            if (impl.argument_normalizer)
            {
                const bool normalized = fallback_on_exception(
                    false,
                    [&] {
                        impl.argument_normalizer(args);
                        return true;
                    },
                    [&](const char *message) {
                        if (why != nullptr)
                        {
                            *why = fmt::format("argument normalization failed: {}", message);
                        }
                    });
                if (!normalized) { return false; }
            }
            // Variadic tails are matched independently per supplied argument, so
            // they must also be ranked per supplied argument. The base rank for a
            // variadic impl excludes its tail pattern; add it back for each
            // consumed tail argument plus a small fixed penalty so exact fixed
            // arity wins at equal specificity.
            if (impl.variadic)
            {
                if (impl.has_node_pack_pattern) {
                    rank_adjustment += ts_pattern_rank(impl.node_pack_pattern) + 1;
                } else {
                    const int tail_rank = operator_dispatch_detail::param_pattern_rank(impl.params.back());
                    rank_adjustment += tail_rank * static_cast<int>(args.size() - fixed_params) + 1;
                }
            }
            // A kwargs collector is less specific than an exact signature; an
            // ANNOTATED collector additionally ranks by its pack pattern so a
            // concrete pack beats TSB[TS_SCHEMA] at equal fixed specificity.
            if (impl.has_kwargs)
            {
                ++rank_adjustment;
                if (impl.has_kwargs_pattern)
                {
                    rank_adjustment += ts_pattern_rank(impl.kwargs_pattern);
                } else if (impl.has_node_pack_pattern && !impl.variadic) {
                    rank_adjustment += ts_pattern_rank(impl.node_pack_pattern);
                }
            }

            if (expected_output != nullptr && impl.has_output)
            {
                if (!output_ts_pattern_match(impl.output, expected_output, map))
                {
                    if (why != nullptr) { *why = fmt::format("output does not match requested {}", expected_output->name()); }
                    return false;
                }
            }

            // Deferred type arguments (RFC 0033): materialised after the
            // resolvers, at a fixed point with output resolution.
            std::vector<std::size_t> deferred;
            // Scalars a native candidate will lift through wire_scalar_const
            // at their parameter's resolved target. Checked once the
            // candidate's bindings are complete (a later port or resolver may
            // bind the target), before the requires predicate (hgraph#2242).
            // A Python candidate receives the scalar itself and lifts it in
            // its own body, so it is never held to that target.
            const bool native = impl.source == OperatorImpl::Source::Cpp;
            std::vector<std::size_t> pending_consts;
            for (std::size_t i = 0; i < args.size(); ++i)
            {
                const bool          tail  = impl.variadic && i >= fixed_params;
                const ParamPattern &param = impl.params[std::min(i, impl.params.size() - 1)];
                const WiringArg    &arg   = args[i];

                if (!tail && param.kind == ParamPattern::Kind::TypeArg)
                {
                    if (arg.kind != WiringArg::Kind::Scalar)
                    {
                        if (why != nullptr) { *why = fmt::format("argument {} should be a type argument", i); }
                        return false;
                    }
                    if (!arg.scalar_value.has_value())
                    {
                        // Deferred when the parameter has a default pattern;
                        // otherwise an absent optional type argument
                        // (``tp: type[X] = None``, or None supplied), which
                        // the body receives as None like any absent scalar.
                        if (param.default_pattern.has_value()) { deferred.push_back(i); }
                        continue;
                    }
                    const auto *carrier = arg.scalar_value.try_as<TypeCarrier>();
                    if (carrier == nullptr)
                    {
                        if (why != nullptr)
                        {
                            *why = fmt::format("argument {} should be a type argument, got a {} value", i,
                                               arg.scalar_meta != nullptr ? arg.scalar_meta->name()
                                                                          : std::string_view{"scalar"});
                        }
                        return false;
                    }
                    std::string reason;
                    if (!type_carrier_match(param, *carrier, map, why != nullptr ? &reason : nullptr))
                    {
                        if (why != nullptr) { *why = fmt::format("type argument {}: {}", i, reason); }
                        return false;
                    }
                    // A supplied carrier is also the value of its deferred
                    // default (``to: type[TS[SCALAR]] = OUT`` supplied binds
                    // ``OUT``): the "must agree" rule of the retired Python
                    // pass, once (RFC 0033, "Deferred defaults").
                    if (!deferred_pattern_match(param, *carrier, map, why != nullptr ? &reason : nullptr))
                    {
                        if (why != nullptr) { *why = fmt::format("type argument {}: {}", i, reason); }
                        return false;
                    }
                    continue;
                }

                if (!tail && arg.from_variadic_tail)
                {
                    rank_adjustment += variadic_pack_fixed_input_penalty;
                }

                if (tail)
                {
                    // Match each tail argument independently. Plain values
                    // use the same const-promotion rules as fixed inputs;
                    // their throwaway binding keeps heterogeneous tails from
                    // binding one another.
                    ResolutionMap tail_scope = map;
                    ResolutionMap &match_scope = impl.homogeneous_variadic ? map : tail_scope;
                    bool matched = false;
                    if (arg.kind == WiringArg::Kind::TimeSeries)
                    {
                        matched = input_ts_pattern_match(param.ts, arg.port.schema, match_scope);
                    }
                    else
                    {
                        ++rank_adjustment;
                        matched = scalar_value_matches_ts_pattern(
                            param.ts, arg.scalar_value, match_scope, rank_adjustment);
                    }
                    if (!matched)
                    {
                        if (why != nullptr)
                        {
                            *why = fmt::format("variadic argument {} does not match {}", i,
                                               ts_pattern_to_string(param.ts));
                        }
                        return false;
                    }
                    if (arg.kind == WiringArg::Kind::TimeSeries)
                    {
                        rank_adjustment += input_adaptation_rank(param.ts, arg.port.schema, map,
                                                                 storage_adaptations);
                    }
                    else if (native && impl.variadic_scalars_lift_at_declared_schema)
                    {
                        pending_consts.push_back(i);
                    }
                    continue;
                }

                if (param.kind == ParamPattern::Kind::Input)
                {
                    if (arg.kind == WiringArg::Kind::TimeSeries && arg.port.schema == nullptr)
                    {
                        // A null source (None default / unwired input): matches
                        // any input pattern, binds no type variables.
                        continue;
                    }
                    if (arg.kind == WiringArg::Kind::TimeSeries)
                    {
                        if (!input_ts_pattern_match(param.ts, arg.port.schema, map))
                        {
                            if (why != nullptr)
                            {
                                *why = fmt::format("argument {} (a {}) does not match {}", i,
                                                   arg.port.schema != nullptr ? arg.port.schema->name()
                                                                              : std::string_view{"time-series"},
                                                   ts_pattern_to_string(param.ts));
                            }
                            return false;
                        }
                        rank_adjustment += input_adaptation_rank(param.ts, arg.port.schema, map,
                                                                 storage_adaptations);
                    }
                    else
                    {
                        // A plain value PROMOTING to a const source is less
                        // specific than a candidate taking it as a true
                        // scalar parameter (python's overload rule).
                        ++rank_adjustment;
                        if (!scalar_value_matches_ts_pattern(
                                param.ts, arg.scalar_value, map, rank_adjustment))
                        {
                            if (why != nullptr)
                            {
                                *why = fmt::format("scalar argument {} cannot be promoted to {}", i,
                                                   ts_pattern_to_string(param.ts));
                            }
                            return false;
                        }
                        if (native) { pending_consts.push_back(i); }
                    }
                }
                else
                {
                    if (arg.kind != WiringArg::Kind::Scalar)
                    {
                        if (why != nullptr) { *why = fmt::format("argument {} should be a scalar", i); }
                        return false;
                    }
                    if (!arg.scalar_value.has_value() && param.scalar.kind == ScalarPattern::Kind::Var)
                    {
                        // A Python ``None`` default is an absent wiring-time
                        // scalar. It may satisfy an unconstrained scalar/type
                        // carrier but cannot bind the variable by itself.
                        continue;
                    }
                    bool scalar_matches = false;
                    if (param.scalar.kind == ScalarPattern::Kind::Concrete)
                    {
                        scalar_matches = arg.scalar_meta == param.scalar.meta;
                        if (!scalar_matches)
                        {
                            scalar_matches = operator_dispatch_detail::coerce_scalar_value_to_meta(
                                                 arg.scalar_value, param.scalar.meta)
                                                 .has_value();
                            if (scalar_matches)
                            {
                                const auto distance = TypeRegistry::instance().value_inheritance_distance(
                                    arg.scalar_meta, param.scalar.meta);
                                rank_adjustment += static_cast<int>(distance.value_or(1));
                            }
                        }
                    }
                    else
                    {
                        scalar_matches = scalar_pattern_match(param.scalar, arg.scalar_meta, map);
                    }
                    if (!scalar_matches)
                    {
                        if (why != nullptr)
                        {
                            *why = fmt::format("scalar argument {} does not match {}", i,
                                               scalar_pattern_to_string(param.scalar));
                        }
                        return false;
                    }
                }
            }

            // A typed static-node Kwargs pack is one aggregate contract, not a
            // sequence of wildcard tail parameters. Match the synthesized
            // structural bundle here so field names and schemas participate in
            // overload selection rather than failing (or being relabelled) only
            // after a winner reaches its wire closure.
            if (impl.has_node_pack_pattern) {
                std::vector<std::pair<std::string, const TSValueTypeMetaData *>> pack_fields;
                pack_fields.reserve(args.size() - fixed_params + kwargs.size());
                auto append_field = [&](std::string name, const WiringArg &arg) -> bool {
                    const TSValueTypeMetaData *field = nullptr;
                    if (arg.kind == WiringArg::Kind::TimeSeries) {
                        field = arg.port.schema;
                    } else if (arg.scalar_meta != nullptr) {
                        field = TypeRegistry::instance().ts(arg.scalar_meta);
                    }
                    if (field == nullptr) {
                        if (why != nullptr) { *why = fmt::format("pack field '{}' has no wireable type", name); }
                        return false;
                    }
                    pack_fields.emplace_back(std::move(name), field);
                    return true;
                };
                for (std::size_t index = fixed_params; index < args.size(); ++index) {
                    if (!append_field("_" + std::to_string(index - fixed_params + 1U), args[index])) { return false; }
                }
                for (const auto &[name, arg] : kwargs) {
                    if (!append_field(name, arg)) { return false; }
                }
                if (pack_fields.size() == impl.node_pack_pattern.field_names.size()) {
                    std::vector<std::pair<std::string, const TSValueTypeMetaData *>> ordered;
                    ordered.reserve(pack_fields.size());
                    for (const std::string &expected_name : impl.node_pack_pattern.field_names) {
                        const auto it = std::ranges::find(pack_fields, expected_name,
                                                          &std::pair<std::string, const TSValueTypeMetaData *>::first);
                        if (it == pack_fields.end()) { break; }
                        ordered.push_back(*it);
                    }
                    if (ordered.size() == pack_fields.size()) { pack_fields = std::move(ordered); }
                }
                const auto *pack = TypeRegistry::instance().un_named_tsb(pack_fields);
                if (!input_ts_pattern_match(impl.node_pack_pattern, pack, map)) {
                    if (why != nullptr) {
                        *why = fmt::format("supplied aggregate {} does not match node pack pattern {}", pack->name(),
                                           ts_pattern_to_string(impl.node_pack_pattern));
                    }
                    return false;
                }
            }

            // Issue #224: a declared ``**kwargs`` pack pattern (e.g.
            // TSB[TS_SCHEMA]) matches against the synthesized un-named TSB of
            // the supplied keywords — call order, ports verbatim (no REF
            // deref; upstream takes output_type as-is), scalars as
            // TS[inferred] (the const-lift rule). This is what binds
            // pack-level schema vars so the output pattern can resolve. An
            // empty pack deliberately binds nothing: a zero-keyword call
            // keeps today's rejection rather than selecting the collector.
            if (impl.has_kwargs && impl.has_kwargs_pattern && !kwargs.empty())
            {
                std::vector<std::pair<std::string, const TSValueTypeMetaData *>> pack_fields;
                pack_fields.reserve(kwargs.size());
                for (const auto &[kw_name, kw_arg] : kwargs)
                {
                    const TSValueTypeMetaData *field = nullptr;
                    if (kw_arg.kind == WiringArg::Kind::TimeSeries) { field = kw_arg.port.schema; }
                    else if (kw_arg.scalar_meta != nullptr)
                    {
                        field = TypeRegistry::instance().ts(kw_arg.scalar_meta);
                    }
                    if (field == nullptr)
                    {
                        if (why != nullptr) { *why = fmt::format("keyword argument '{}' has no wireable type", kw_name); }
                        return false;
                    }
                    pack_fields.emplace_back(kw_name, field);
                }
                const TSValueTypeMetaData *pack = nullptr;
                const bool tsd_collector =
                    impl.kwargs_pattern.kind == TypePattern::Kind::TSD ||
                    (impl.kwargs_pattern.kind == TypePattern::Kind::Concrete &&
                     impl.kwargs_pattern.meta != nullptr &&
                     impl.kwargs_pattern.meta->kind == TSTypeKind::TSD);
                if (tsd_collector)
                {
                    // A TSD-annotated collector (mirrors the python
                    // combine_tsd branch): string keys, one common value
                    // schema across every supplied keyword.
                    for (const auto &[kw_name, field] : pack_fields)
                    {
                        static_cast<void>(kw_name);
                        if (field != pack_fields.front().second)
                        {
                            if (why != nullptr)
                            {
                                *why = fmt::format(
                                    "TSD **kwargs requires one common value type; got {} and {}",
                                    pack_fields.front().second->name(), field->name());
                            }
                            return false;
                        }
                    }
                    pack = TypeRegistry::instance().tsd(
                        scalar_descriptor<Str>::value_meta(), pack_fields.front().second);
                }
                else { pack = TypeRegistry::instance().un_named_tsb(pack_fields); }
                if (!input_ts_pattern_match(impl.kwargs_pattern, pack, map))
                {
                    if (why != nullptr)
                    {
                        *why = fmt::format("supplied keywords {} do not match **kwargs pattern {}",
                                           pack->name(), ts_pattern_to_string(impl.kwargs_pattern));
                    }
                    return false;
                }
            }

            // Deferred type arguments and the output resolve together to a
            // fixed point: a carrier defaulting to the output variable needs
            // the output resolved first, and a carrier may supply a variable
            // the output needs (RFC 0033, "Dispatch order"). The pass runs
            // before the resolvers, so they see every variable the inputs,
            // the supplied carriers and the requested output determine
            // (``to: type[TS[SCALAR]] = OUT`` binds ``SCALAR`` from the
            // requested output), and again after them for the carriers a
            // resolver completes. Every carrier the winning candidate's
            // wire receives is then a concrete value.
            bool               output_resolved = !impl.has_output;
            std::vector<bool>  materialised(deferred.size(), false);
            std::size_t        pending = deferred.size();
            // ``OUT`` is the DSL's conventional output variable (``-> OUT``,
            // ``DEFAULT[OUT]``, ``to: type[OUT] = OUT``): a deferred carrier
            // defaulting to a bare ``OUT`` that nothing else bound takes the
            // candidate's own resolved output, so an overload whose output is
            // concrete (``-> TS[RestRequest]``) still resolves it. This is the
            // retired Python pass's "OUT special case", once, in the registry.
            const auto defaults_to_bare_out = [](const ParamPattern &param) {
                if (!param.default_pattern.has_value()) { return false; }
                const ParamPattern::DeferredCarrier &d = *param.default_pattern;
                return (param.carrier == ResolutionKind::TimeSeries && d.ts.kind == TypePattern::Kind::Var &&
                        d.ts.name == "OUT" && d.ts.constraints.empty()) ||
                       (param.carrier == ResolutionKind::Scalar && d.scalar.kind == ScalarPattern::Kind::Var &&
                        d.scalar.name == "OUT" && d.scalar.constraints.empty() && d.scalar.bound == nullptr);
            };
            const auto materialise_pass = [&]() -> bool {
                for (bool progress = true; progress;)
                {
                    progress = false;
                    for (std::size_t d = 0; d < deferred.size(); ++d)
                    {
                        if (materialised[d]) { continue; }
                        const std::size_t   i     = deferred[d];
                        const ParamPattern &param = impl.params[i];
                        std::optional<TypeCarrier> carrier = materialise_deferred_carrier(param, map);
                        if (!carrier.has_value()) { continue; }
                        std::string reason;
                        if (!type_carrier_match(param, *carrier, map, why != nullptr ? &reason : nullptr))
                        {
                            if (why != nullptr)
                            {
                                *why = fmt::format("default for type argument '{}': {}", param.name, reason);
                            }
                            return false;
                        }
                        args[i].scalar_value = Value{*carrier};
                        args[i].scalar_meta  = args[i].scalar_value.schema();
                        materialised[d]      = true;
                        --pending;
                        progress = true;
                    }
                    const TSValueTypeMetaData *resolved_output =
                        impl.has_output ? ts_pattern_resolve(impl.output, map) : nullptr;
                    if (!output_resolved && resolved_output != nullptr)
                    {
                        output_resolved = true;
                        progress        = true;
                    }
                    if (resolved_output != nullptr && map.find_ts("OUT") == nullptr)
                    {
                        for (std::size_t d = 0; d < deferred.size(); ++d)
                        {
                            if (!materialised[d] && defaults_to_bare_out(impl.params[deferred[d]]))
                            {
                                map.bind_ts("OUT", resolved_output);
                                progress = true;
                                break;
                            }
                        }
                    }
                }
                return true;
            };
            if (!materialise_pass()) { return false; }

            OperatorCallContext context{args, impl.params, kwargs, global_state,
                                        wiring};
            if (impl.default_resolver)
            {
                const bool resolved = fallback_on_exception(
                    false,
                    [&] {
                        impl.default_resolver(map, context);
                        return true;
                    },
                    [&](const char *message) {
                        if (why != nullptr) { *why = fmt::format("default type resolution failed: {}", message); }
                    });
                if (!resolved) { return false; }
            }

            if (!materialise_pass()) { return false; }
            if (pending != 0)
            {
                if (why != nullptr)
                {
                    for (std::size_t d = 0; d < deferred.size(); ++d)
                    {
                        if (materialised[d]) { continue; }
                        *why = fmt::format("type argument '{}' could not be resolved", impl.params[deferred[d]].name);
                        break;
                    }
                }
                return false;
            }
            if (!output_resolved && !impl.compose_resolves_output)
            {
                if (why != nullptr) { *why = "output type could not be resolved"; }
                return false;
            }

            if (!input_targets_intern(impl, args, map, why)) { return false; }

            for (const std::size_t i : pending_consts)
            {
                const ParamPattern      &param  = impl.params[std::min(i, impl.params.size() - 1)];
                const ValueTypeMetaData *schema = args[i].scalar_value.schema();
                if (schema == nullptr || !scalar_lifts_as_const(param.ts, *schema, map))
                {
                    if (why != nullptr)
                    {
                        *why = fmt::format("scalar argument {} cannot be lifted to a const {}", i,
                                           ts_pattern_to_string(param.ts));
                    }
                    return false;
                }
            }

            if (impl.requires_predicate)
            {
                bool threw = false;
                const bool accepted = fallback_on_exception(
                    false,
                    [&] { return impl.requires_predicate(map, context); },
                    [&](const char *message) {
                        if (why != nullptr) { *why = fmt::format("requires predicate threw: {}", message); }
                        threw = true;
                    });
                if (threw) { return false; }
                if (!accepted)
                {
                    if (why != nullptr) { *why = "rejected by requires predicate"; }
                    requires_rejected = true;
                    return false;
                }
            }
            return true;
        }
    }  // namespace

    OperatorRegistry &OperatorRegistry::instance() noexcept
    {
        // Immortal: registries are process-lifetime; destroying them at exit
        // is unordered across TUs in a shared module (Python bridge) and the
        // impls' default Values reference interned bindings owned elsewhere.
        static OperatorRegistry *registry = new OperatorRegistry();
        return *registry;
    }

    OperatorProviderHandle::OperatorProviderHandle(
        std::shared_ptr<operator_dispatch_detail::OperatorProviderState> state) noexcept
        : state_(std::move(state))
    {
    }

    bool OperatorProviderHandle::valid() const noexcept { return state_ != nullptr; }

    bool OperatorProviderHandle::active() const noexcept
    {
        return state_ != nullptr && state_->active.load(std::memory_order_acquire);
    }

    std::string_view OperatorProviderHandle::key() const noexcept
    {
        return state_ != nullptr ? std::string_view{state_->key} : std::string_view{};
    }

    std::size_t OperatorProviderHandle::live_leases() const noexcept
    {
        return state_ != nullptr ? state_->live_leases.load(std::memory_order_acquire) : 0;
    }

    std::string_view ResolvedOperatorCall::provider_key() const noexcept
    {
        return impl != nullptr && impl->provider != nullptr ? std::string_view{impl->provider->key} : std::string_view{};
    }

    void OperatorRegistry::register_overload(OperatorImpl impl)
    {
        ++registration_generation_;
        if (!impl.positional_pack_cardinality.valid() || !impl.keyword_pack_cardinality.valid()) {
            throw std::invalid_argument("operator pack cardinality has its maximum below its minimum");
        }
        if (!impl.variadic && impl.positional_pack_cardinality != OperatorPackCardinality{}) {
            throw std::invalid_argument("positional pack cardinality requires a variadic operator overload");
        }
        if (!impl.has_kwargs && impl.keyword_pack_cardinality != OperatorPackCardinality{}) {
            throw std::invalid_argument("keyword pack cardinality requires a keyword-pack operator overload");
        }
        impl.provider = active_provider_;
        const std::string name = impl.name;
        auto &overloads = overloads_[name];
        // Family consistency (RFC 0033): a parameter name is a type argument
        // in every candidate that declares it, or in none, so "is this
        // argument a type?" is a property of the operator.
        for (const OperatorImpl &existing : overloads)
        {
            for (const ParamPattern &param : impl.params)
            {
                if (param.name.empty()) { continue; }
                for (const ParamPattern &other : existing.params)
                {
                    if (other.name != param.name) { continue; }
                    const bool mine   = param.kind == ParamPattern::Kind::TypeArg;
                    const bool theirs = other.kind == ParamPattern::Kind::TypeArg;
                    if (mine != theirs)
                    {
                        throw std::invalid_argument(fmt::format(
                            "operator '{}' parameter '{}' is a type argument in one overload and a value "
                            "parameter in another: {} vs {}",
                            name, param.name, impl.label, existing.label));
                    }
                }
            }
        }
        overloads.push_back(std::move(impl));

        auto &suffix = suffix_min_ranks_[name];
        suffix.resize(overloads.size());
        int minimum = std::numeric_limits<int>::max();
        for (std::size_t i = overloads.size(); i-- > 0;)
        {
            minimum = std::min(minimum, overloads[i].rank);
            suffix[i] = minimum;
        }
    }

    OperatorProviderHandle OperatorRegistry::register_installer(
        std::string_view key, std::function<void()> installer)
    {
        if (key.empty()) { throw std::invalid_argument("operator installer key must not be empty"); }
        if (!installer) { throw std::invalid_argument("operator installer callback must not be empty"); }
        for (Installer &entry : installers_)
        {
            if (entry.key == key)
            {
                // Replace the callback, keep the applied state: entry points
                // stay idempotent between resets. A previously FAILED
                // attempt left applied=false, so a replaced callback runs on
                // the next rebuild.
                entry.fn = std::move(installer);
                return OperatorProviderHandle{entry.provider};
            }
        }
        auto provider = std::make_shared<operator_dispatch_detail::OperatorProviderState>();
        provider->key = key;
        installers_.push_back(Installer{
            .key = std::string{key},
            .fn = std::move(installer),
            .provider = provider,
        });
        return OperatorProviderHandle{std::move(provider)};
    }

    void OperatorRegistry::run_installer(
        const std::shared_ptr<operator_dispatch_detail::OperatorProviderState> &provider)
    {
        auto installer = std::find_if(installers_.begin(), installers_.end(),
                                      [&](const Installer &entry) { return entry.provider == provider; });
        if (installer == installers_.end() || installer->applied || installer->running || !installer->fn) { return; }

        // ``running`` guards re-entrancy; ``applied`` is set only AFTER
        // success so a throwing installer remains eligible for retry.
        installer->running = true;
        const auto previous_provider = std::exchange(active_provider_, provider);
        auto restore_context = make_scope_exit([&]() noexcept {
            active_provider_ = previous_provider;
            const auto current = std::find_if(installers_.begin(), installers_.end(),
                                              [&](const Installer &entry) { return entry.provider == provider; });
            if (current != installers_.end()) { current->running = false; }
        });
        auto rollback = make_scope_exit([&]() noexcept { erase_provider_candidates(provider); });

        // Copy: the stored entry may move if the callback mutates the installer
        // list, including by activating or removing another provider.
        const std::function<void()> fn = installer->fn;
        fn();

        installer = std::find_if(installers_.begin(), installers_.end(),
                                 [&](const Installer &entry) { return entry.provider == provider; });
        if (installer == installers_.end())
        {
            throw std::logic_error("operator provider was removed while its installer was running");
        }
        installer->applied = true;
        rollback.release();
    }

    void OperatorRegistry::activate_provider(const OperatorProviderHandle &handle)
    {
        const auto provider = handle.state_;
        if (provider == nullptr || !provider->active.load(std::memory_order_acquire))
        {
            throw std::invalid_argument("cannot activate an empty or inactive operator provider");
        }
        const auto installer = std::find_if(installers_.begin(), installers_.end(),
                                            [&](const Installer &entry) { return entry.provider == provider; });
        if (installer == installers_.end())
        {
            throw std::invalid_argument("cannot activate a stale operator provider");
        }
        run_installer(provider);
    }

    void OperatorRegistry::run_installers()
    {
        // Select by provider rather than retaining an index: an installer may
        // append, activate, or remove other providers while it runs.
        while (true)
        {
            const auto installer = std::find_if(installers_.begin(), installers_.end(), [](const Installer &entry) {
                return !entry.applied && !entry.running && static_cast<bool>(entry.fn);
            });
            if (installer == installers_.end()) { return; }
            run_installer(installer->provider);
        }
    }

    void OperatorRegistry::erase_provider_candidates(
        const std::shared_ptr<operator_dispatch_detail::OperatorProviderState> &provider) noexcept
    {
        ++registration_generation_;
        for (auto entry = overloads_.begin(); entry != overloads_.end();)
        {
            auto &overloads = entry->second;
            std::erase_if(overloads, [&](const OperatorImpl &impl) { return impl.provider == provider; });
            if (overloads.empty())
            {
                suffix_min_ranks_.erase(entry->first);
                entry = overloads_.erase(entry);
                continue;
            }

            auto suffix = suffix_min_ranks_.find(entry->first);
            if (suffix != suffix_min_ranks_.end())
            {
                suffix->second.resize(overloads.size());
                int minimum = std::numeric_limits<int>::max();
                for (std::size_t i = overloads.size(); i-- > 0;)
                {
                    minimum = std::min(minimum, overloads[i].rank);
                    suffix->second[i] = minimum;
                }
            }
            ++entry;
        }
    }

    bool OperatorRegistry::remove_provider(const OperatorProviderHandle &handle)
    {
        const auto provider = handle.state_;
        if (provider == nullptr || !provider->active.load(std::memory_order_acquire)) { return false; }
        const auto installer = std::find_if(installers_.begin(), installers_.end(),
                                            [&](const Installer &entry) { return entry.provider == provider; });
        if (installer == installers_.end()) { return false; }
        if (installer->running)
        {
            throw std::logic_error("cannot remove an operator provider while its installer is running");
        }

        const std::size_t leases = provider->live_leases.load(std::memory_order_acquire);
        if (leases != 0)
        {
            throw OperatorProviderInUseError(fmt::format(
                "cannot remove operator provider '{}' while {} live lease(s) retain it", provider->key, leases));
        }

        erase_provider_candidates(provider);
        installers_.erase(installer);
        provider->active.store(false, std::memory_order_release);
        return true;
    }

    Value OperatorRegistry::evaluate_const(std::string_view name, std::span<const WiringArg> args,
                                           const TSValueTypeMetaData *expected_output,
                                           GlobalStateView global_state) const
    {
        ResolvedOperatorCall resolved = resolve(name, args, std::nullopt, expected_output, {}, global_state);
        if (!resolved.impl->const_kernel)
        {
            throw OperatorResolutionError(fmt::format(
                "operator '{}' resolved to an overload that is not const-evaluable", name));
        }
        const TSValueTypeMetaData *resolved_output =
            resolved.impl->has_output ? ts_pattern_resolve(resolved.impl->output, resolved.map) : nullptr;
        std::vector<std::pair<std::string, WiringArg>> kwargs;
        kwargs.reserve(resolved.kwargs.size());
        for (const auto &[kw_name, port] : resolved.kwargs)
        {
            WiringArg arg;
            arg.kind = WiringArg::Kind::TimeSeries;
            arg.port = port;
            kwargs.emplace_back(kw_name, std::move(arg));
        }
        return resolved.impl->const_kernel(
            resolved_output,
            OperatorCallContext{resolved.args, resolved.impl->params,
                                std::span<const std::pair<std::string, WiringArg>>{kwargs},
                                global_state, nullptr});
    }

    namespace
    {
        [[nodiscard]] bool scalar_pattern_has_var(const ScalarPattern &pattern)
        {
            if (pattern.kind == ScalarPattern::Kind::Var || pattern.schema_var) { return true; }
            for (const ScalarPattern &child : pattern.children)
            {
                if (scalar_pattern_has_var(child)) { return true; }
            }
            return false;
        }

        [[nodiscard]] bool ts_pattern_has_var(const TypePattern &pattern)
        {
            if (pattern.kind == TypePattern::Kind::Var || pattern.schema_var || pattern.size_var)
            {
                return true;
            }
            if (scalar_pattern_has_var(pattern.scalar)) { return true; }
            for (const TypePattern &child : pattern.children)
            {
                if (ts_pattern_has_var(child)) { return true; }
            }
            return false;
        }
    }  // namespace

    bool OperatorRegistry::output_is_selective(std::string_view name) const
    {
        // Can a requested output type influence overload selection? True
        // when any candidate's output carries type variables, or when
        // candidates disagree on a concrete output. False for sinks and for
        // operators whose every candidate shares ONE fixed output - there a
        // bare subscript type can only be an INPUT constraint (to_json[tp]).
        auto it = overloads_.find(std::string{name});
        if (it == overloads_.end() || it->second.empty()) { return true; }
        const TSValueTypeMetaData *shared = nullptr;
        for (const OperatorImpl &impl : it->second)
        {
            if (!impl.has_output) { continue; }
            if (ts_pattern_has_var(impl.output)) { return true; }
            ResolutionMap              empty;
            const TSValueTypeMetaData *meta = ts_pattern_resolve(impl.output, empty);
            if (meta == nullptr) { return true; }
            if (shared == nullptr) { shared = meta; }
            else if (shared != meta) { return true; }
        }
        return false;
    }

    const TSValueTypeMetaData *OperatorRegistry::fixed_output_schema(std::string_view name) const
    {
        const auto found = overloads_.find(std::string{name});
        if (found == overloads_.end() || found->second.empty()) { return nullptr; }

        const TSValueTypeMetaData *shared = nullptr;
        for (const OperatorImpl &impl : found->second)
        {
            if (!impl.has_output) { continue; }
            if (ts_pattern_has_var(impl.output)) { return nullptr; }
            ResolutionMap              empty;
            const TSValueTypeMetaData *meta = ts_pattern_resolve(impl.output, empty);
            if (meta == nullptr) { return nullptr; }
            if (shared == nullptr) { shared = meta; }
            else if (shared != meta) { return nullptr; }
        }
        return shared;
    }

    OperatorRegistry::CarrierParameters OperatorRegistry::carrier_parameters(std::string_view name) const
    {
        CarrierParameters result;
        const auto found = overloads_.find(std::string{name});
        if (found == overloads_.end()) { return result; }
        for (const OperatorImpl &impl : found->second)
        {
            for (std::size_t i = 0; i < impl.params.size(); ++i)
            {
                const ParamPattern &param = impl.params[i];
                if (param.kind != ParamPattern::Kind::TypeArg) { continue; }
                if (std::find(result.names.begin(), result.names.end(), param.name) == result.names.end())
                {
                    result.names.push_back(param.name);
                }
                if (std::find(result.positions.begin(), result.positions.end(), i) == result.positions.end())
                {
                    result.positions.push_back(i);
                }
            }
        }
        return result;
    }

    OperatorRegistry::CarrierParameters OperatorRegistry::wired_fn_parameters(
        std::string_view name) const
    {
        CarrierParameters result;
        const auto found = overloads_.find(std::string{name});
        if (found == overloads_.end()) { return result; }
        const auto *wired_fn_meta = scalar_descriptor<WiredFn>::value_meta();
        const auto is_wired_fn = [wired_fn_meta](const ParamPattern &param) {
            return param.kind == ParamPattern::Kind::Scalar &&
                   param.scalar.kind == ScalarPattern::Kind::Concrete &&
                   param.scalar.meta == wired_fn_meta;
        };

        struct RoleState
        {
            bool wired_fn{false};
            bool other_scalar{false};
        };
        std::unordered_map<std::string, RoleState> names;
        std::vector<std::string> name_order;
        std::vector<RoleState> positions;
        for (const OperatorImpl &impl : found->second)
        {
            if (positions.size() < impl.params.size())
            {
                positions.resize(impl.params.size());
            }
            for (std::size_t i = 0; i < impl.params.size(); ++i)
            {
                const ParamPattern &param = impl.params[i];
                if (param.kind != ParamPattern::Kind::Scalar) { continue; }
                const bool wired = is_wired_fn(param);
                if (!param.name.empty())
                {
                    auto [entry, inserted] = names.try_emplace(param.name);
                    if (inserted) { name_order.push_back(param.name); }
                    entry->second.wired_fn = entry->second.wired_fn || wired;
                    entry->second.other_scalar =
                        entry->second.other_scalar || !wired;
                }
                positions[i].wired_fn = positions[i].wired_fn || wired;
                positions[i].other_scalar = positions[i].other_scalar || !wired;
            }
        }
        for (const std::string &parameter_name : name_order)
        {
            const RoleState &state = names.at(parameter_name);
            if (state.wired_fn && !state.other_scalar)
            {
                result.names.push_back(parameter_name);
            }
        }
        for (std::size_t i = 0; i < positions.size(); ++i)
        {
            if (positions[i].wired_fn && !positions[i].other_scalar)
            {
                result.positions.push_back(i);
            }
        }
        return result;
    }

    std::optional<OperatorCallableShape> OperatorRegistry::callable_shape(std::string_view name) const
    {
        const auto found = overloads_.find(std::string{name});
        if (found == overloads_.end() || found->second.empty()) { return std::nullopt; }

        std::optional<OperatorCallableShape> result;
        for (const OperatorImpl &impl : found->second)
        {
            OperatorCallableShape candidate;
            candidate.variadic   = impl.variadic;
            candidate.has_output = impl.has_output;
            for (const ParamPattern &parameter : impl.params)
            {
                if (parameter.kind != ParamPattern::Kind::Input)
                {
                    if (!parameter.has_default()) { return std::nullopt; }
                    continue;
                }
                candidate.parameter_names.push_back(parameter.name);
                ++candidate.arity;
            }
            if (!result.has_value())
            {
                result = std::move(candidate);
                continue;
            }
            if (result->arity != candidate.arity ||
                result->variadic != candidate.variadic ||
                result->has_output != candidate.has_output ||
                result->parameter_names != candidate.parameter_names)
            {
                return std::nullopt;
            }
        }
        return result;
    }

    std::optional<OperatorParameterListShape> OperatorRegistry::parameter_shape(std::string_view name) const
    {
        const auto found = overloads_.find(std::string{name});
        if (found == overloads_.end() || found->second.empty()) { return std::nullopt; }

        std::optional<OperatorParameterListShape> result;
        for (const OperatorImpl &impl : found->second)
        {
            OperatorParameterListShape candidate;
            candidate.variadic = impl.variadic;
            candidate.parameters.reserve(impl.params.size());
            for (const ParamPattern &parameter : impl.params)
            {
                const bool variable =
                    parameter.kind == ParamPattern::Kind::Scalar ||
                            (parameter.kind == ParamPattern::Kind::TypeArg &&
                             parameter.carrier == ResolutionKind::Scalar)
                        ? scalar_pattern_has_var(parameter.scalar)
                        : ts_pattern_has_var(parameter.ts);
                const TSValueTypeMetaData *fixed = nullptr;
                if (parameter.kind == ParamPattern::Kind::Input && !variable)
                {
                    ResolutionMap empty;
                    const TSValueTypeMetaData *resolved = ts_pattern_resolve(parameter.ts, empty);
                    // SIGNAL is an input interface accepting any time-series,
                    // not a concrete producer schema suitable for a harness.
                    if (resolved != nullptr && resolved->kind != TSTypeKind::SIGNAL) { fixed = resolved; }
                }
                candidate.parameters.push_back(OperatorParameterShape{
                    .name = parameter.name,
                    .kind = parameter.kind,
                    .type_variable = variable,
                    .fixed_ts = fixed,
                });
            }

            if (!result.has_value())
            {
                result = std::move(candidate);
                continue;
            }
            std::size_t common_size = std::min(result->parameters.size(), candidate.parameters.size());
            std::size_t index = 0;
            for (; index < common_size; ++index)
            {
                OperatorParameterShape       &merged = result->parameters[index];
                const OperatorParameterShape &next = candidate.parameters[index];
                if (merged.name != next.name || merged.kind != next.kind) { break; }
                merged.type_variable = merged.type_variable || next.type_variable;
                if (merged.type_variable || merged.fixed_ts != next.fixed_ts) { merged.fixed_ts = nullptr; }
            }
            common_size = index;
            if (common_size != result->parameters.size() ||
                common_size != candidate.parameters.size() ||
                result->variadic != candidate.variadic)
            {
                result->variadic = false;
            }
            result->parameters.resize(common_size);
        }
        return result;
    }

    std::vector<OperatorOverloadSignature> OperatorRegistry::overload_signatures(std::string_view name) const
    {
        const auto found = overloads_.find(std::string{name});
        if (found == overloads_.end()) { return {}; }

        std::vector<OperatorOverloadSignature> signatures;
        signatures.reserve(found->second.size());
        for (const OperatorImpl &impl : found->second)
        {
            OperatorOverloadSignature signature;
            signature.variadic                    = impl.variadic;
            signature.positional_pack_cardinality = impl.positional_pack_cardinality;
            signature.has_kwargs                  = impl.has_kwargs;
            signature.keyword_pack_cardinality    = impl.keyword_pack_cardinality;
            signature.has_output                  = impl.has_output;
            signature.parameters.reserve(impl.params.size());
            for (const ParamPattern &parameter : impl.params)
            {
                signature.parameters.push_back(OperatorSignatureParameter{
                    .name = parameter.name,
                    .kind = parameter.kind,
                    .type_pattern = parameter.kind == ParamPattern::Kind::Input
                                        ? ts_pattern_to_string(parameter.ts)
                                    : parameter.kind == ParamPattern::Kind::TypeArg
                                        ? "type[" + type_arg_pattern_to_string(parameter) + "]"
                                        : scalar_signature_pattern(parameter.scalar),
                    .has_default = parameter.has_default(),
                    .carrier = parameter.kind == ParamPattern::Kind::TypeArg
                                   ? std::optional<ResolutionKind>{parameter.carrier}
                                   : std::nullopt,
                });
            }
            const std::size_t non_variadic_count =
                signature.parameters.size() - (signature.variadic && !signature.parameters.empty() ? 1 : 0);
            signature.positional_params = std::min(impl.positional_params, non_variadic_count);
            if (impl.has_kwargs && impl.has_kwargs_pattern)
            {
                signature.kwargs_pattern = ts_pattern_to_string(impl.kwargs_pattern);
            }
            if (impl.has_output)
            {
                signature.output_pattern = ts_pattern_to_string(impl.output);
            }
            signatures.push_back(std::move(signature));
        }
        return signatures;
    }

    std::vector<std::string> OperatorRegistry::registered_names() const
    {
        std::vector<std::string> names;
        names.reserve(overloads_.size());
        for (const auto &[name, impls] : overloads_) { names.push_back(name); }
        std::sort(names.begin(), names.end());
        return names;
    }

    void OperatorRegistry::set_display_name(std::string name, std::string display)
    {
        display_names_.insert_or_assign(std::move(name), std::move(display));
    }

    std::string_view OperatorRegistry::display_name(std::string_view name) const noexcept
    {
        const auto found = display_names_.find(std::string{name});
        return found != display_names_.end() ? std::string_view{found->second} : name;
    }

    void OperatorRegistry::reset() noexcept
    {
        ++registration_generation_;
        overloads_.clear();
        suffix_min_ranks_.clear();
        mesh_scopes_.clear();
        context_scopes_.clear();
        record_replay::reset();   // config + mode scopes (types/record_replay.h)
        // Registration INTENT survives the reset: clear only the applied
        // flags so the next run_installers() replays every installer —
        // extensions exactly as core (RFC 0025 checkpoint 3).
        for (Installer &entry : installers_) { entry.applied = false; }
    }

    void OperatorRegistry::push_context_scope(std::string_view name, WiringPortRef port, const void *wiring)
    {
        if (name.empty()) { throw std::invalid_argument("context scope requires a non-empty name"); }
        context_scopes_.push_back(ContextScopeEntry{std::string{name}, std::move(port), wiring});
    }

    void OperatorRegistry::pop_context_scope() noexcept
    {
        if (!context_scopes_.empty()) { context_scopes_.pop_back(); }
    }

    const OperatorRegistry::ContextScopeEntry *
    OperatorRegistry::resolve_context_scope(std::string_view name) const noexcept
    {
        for (auto it = context_scopes_.rbegin(); it != context_scopes_.rend(); ++it)
        {
            if (it->name == name) { return &*it; }
        }
        return nullptr;
    }

    void OperatorRegistry::push_mesh_scope(const TSValueTypeMetaData *element_schema,
                                           const ValueTypeMetaData *key_type,
                                           std::string name)
    {
        mesh_scopes_.push_back(MeshScope{
            .element_schema = element_schema,
            .key_type       = key_type,
            .name           = std::move(name),
        });
    }

    void OperatorRegistry::pop_mesh_scope() noexcept
    {
        if (!mesh_scopes_.empty()) { mesh_scopes_.pop_back(); }
    }

    const TSValueTypeMetaData *OperatorRegistry::resolve_mesh_scope(std::string_view name) const noexcept
    {
        for (auto it = mesh_scopes_.rbegin(); it != mesh_scopes_.rend(); ++it)
        {
            if (name.empty() || it->name == name) { return it->element_schema; }
        }
        return nullptr;
    }

    const ValueTypeMetaData *OperatorRegistry::resolve_mesh_key_scope(std::string_view name) const noexcept
    {
        for (auto it = mesh_scopes_.rbegin(); it != mesh_scopes_.rend(); ++it)
        {
            if (name.empty() || it->name == name) { return it->key_type; }
        }
        return nullptr;
    }

    namespace
    {
        void collect_size_vars(const TypePattern &pattern, std::vector<std::string> &names)
        {
            if (pattern.size_var && !pattern.size_name.empty() &&
                std::find(names.begin(), names.end(), pattern.size_name) == names.end())
            {
                names.push_back(pattern.size_name);
            }
            for (const TypePattern &child : pattern.children) { collect_size_vars(child, names); }
        }
    }  // namespace

    ResolvedOperatorCall OperatorRegistry::resolve(
        std::string_view name,
        std::span<const WiringArg> args,
        std::optional<bool> output_required,
        const TSValueTypeMetaData *expected_output,
        std::span<const std::size_t> size_hints,
        GlobalStateView global_state,
        Wiring *wiring,
        const ResolutionMap *initial_resolution) const
    {
        const bool diagnostics_enabled =
            wiring != nullptr && wiring->has_wiring_observers();
        WiringResolutionEvent diagnostic{};
        if (diagnostics_enabled)
        {
            diagnostic.path = wiring->current_wiring_path();
            diagnostic.operator_name = name;
            diagnostic.argument_types.reserve(args.size());
            diagnostic.argument_schemas.reserve(args.size());
            for (const WiringArg &arg : args)
            {
                if (arg.kind == WiringArg::Kind::TimeSeries)
                {
                    diagnostic.argument_types.emplace_back(arg.port.schema);
                    diagnostic.argument_schemas.push_back(
                        arg.port.schema != nullptr
                            ? std::string{arg.port.schema->name()}
                            : std::string{"<unwired>"});
                }
                else
                {
                    diagnostic.argument_types.emplace_back(arg.scalar_meta);
                    diagnostic.argument_schemas.push_back(
                        arg.scalar_meta != nullptr
                            ? std::string{arg.scalar_meta->name()}
                            : std::string{"<scalar>"});
                }
            }
        }
        const auto emit_diagnostic = [&] {
            if (diagnostics_enabled) { wiring->notify_overload_resolution(diagnostic); }
        };
        const auto candidate_source = [](const OperatorImpl &impl) {
            return impl.source == OperatorImpl::Source::Cpp
                       ? WiringCandidateSource::Cpp
                       : WiringCandidateSource::Python;
        };

        // Where a failure happened (runtime spec WIR-4): the operator as
        // declared, and the graphs whose calls led to this one.
        const std::string_view shown_name = display_name(name);
        const auto wiring_path = [&]() -> std::string {
            if (wiring == nullptr) { return {}; }
            const std::vector<std::string> path = wiring->current_wiring_path();
            return path.empty() ? std::string{} : fmt::format("\nwiring path: {}", fmt::join(path, " -> "));
        };

        auto it = overloads_.find(std::string{name});
        if (it == overloads_.end() || it->second.empty())
        {
            std::string message = fmt::format("no operator '{}' is registered{}", shown_name, wiring_path());
            if (diagnostics_enabled)
            {
                diagnostic.error = message;
                emit_diagnostic();
            }
            throw OperatorResolutionError(std::move(message));
        }

        struct Survivor
        {
            const OperatorImpl *impl;
            ResolutionMap       map;
            NormalizedCall      call;
            int                 rank{0};
            int                 storage_adaptations{0};
        };

        std::vector<Survivor>    survivors;
        std::vector<std::string> rejected;
        bool                     any_requires_rejected = false;
        int                      best_rank = std::numeric_limits<int>::max();
        const auto suffix_it = suffix_min_ranks_.find(std::string{name});
        const std::vector<int> *suffix = suffix_it != suffix_min_ranks_.end()
                                             ? &suffix_it->second
                                             : nullptr;
        const auto consider = [&](const OperatorImpl &impl, std::string *why,
                                  int &effective_rank) -> std::optional<Survivor> {
            NormalizedCall call;
            effective_rank = impl.rank;
            if (!normalize_call(impl, args, call, why)) { return std::nullopt; }

            ResolutionMap map = initial_resolution != nullptr
                                    ? *initial_resolution
                                    : ResolutionMap{};
            // Caller-pinned SIZE variables (op[SIZE: Size[4]]): bind the
            // impl's size vars positionally from the hints.
            if (!size_hints.empty())
            {
                std::vector<std::string> size_names;
                for (const ParamPattern &param : impl.params)
                {
                    if (param.kind != ParamPattern::Kind::Scalar) { collect_size_vars(param.ts, size_names); }
                }
                if (impl.has_output) { collect_size_vars(impl.output, size_names); }
                for (std::size_t index = 0; index < size_names.size() && index < size_hints.size(); ++index)
                {
                    map.bind_size(size_names[index], size_hints[index]);
                }
            }
            // Each default an overload falls back on makes it a little less
            // specific than one whose parameters were all supplied.
            int rank_adjustment = call.defaults_used;
            int storage_adaptations = 0;
            if (try_match(impl, call.args, call.kwargs, output_required, expected_output, map, rank_adjustment,
                          storage_adaptations, why,
                          global_state, wiring, any_requires_rejected))
            {
                effective_rank = impl.rank + rank_adjustment;
                return Survivor{&impl, std::move(map), std::move(call), effective_rank, storage_adaptations};
            }
            effective_rank = impl.rank + rank_adjustment;
            return std::nullopt;
        };

        for (std::size_t candidate = 0; candidate < it->second.size(); ++candidate)
        {
            const OperatorImpl &impl = it->second[candidate];
            std::string why;
            int effective_rank = impl.rank;
            auto survivor = consider(
                impl, diagnostics_enabled ? &why : nullptr, effective_rank);
            if (survivor.has_value())
            {
                best_rank = std::min(best_rank, survivor->rank);
                survivors.push_back(std::move(*survivor));
            }
            else if (diagnostics_enabled)
            {
                rejected.push_back(fmt::format("  {} [rank {}]: {}", impl.label, effective_rank, why));
                diagnostic.rejected.push_back(WiringCandidateDiagnostic{
                    .label = impl.label,
                    .rank = effective_rank,
                    .source = candidate_source(impl),
                    .rejection_reason = why,
                });
            }
            if (!diagnostics_enabled && suffix != nullptr &&
                candidate + 1 < suffix->size() &&
                best_rank < (*suffix)[candidate + 1])
            {
                break;
            }
        }

        if (survivors.empty())
        {
            if (!diagnostics_enabled)
            {
                // Successful resolution never needs human-readable rejection
                // strings. Only repeat an all-rejected call to retain the full
                // public diagnostic, keeping the common path allocation-free.
                any_requires_rejected = false;
                for (const OperatorImpl &impl : it->second)
                {
                    std::string why;
                    int effective_rank = impl.rank;
                    auto survivor = consider(impl, &why, effective_rank);
                    if (survivor.has_value())
                    {
                        throw std::logic_error(
                            "operator resolution changed while rendering diagnostics");
                    }
                    rejected.push_back(fmt::format(
                        "  {} [rank {}]: {}", impl.label, effective_rank, why));
                }
            }
            std::string message =
                fmt::format("no matching overload for operator '{}' with {} argument(s)\nrejected candidates:\n{}{}",
                            shown_name, args.size(), fmt::join(rejected, "\n"), wiring_path());
            if (diagnostics_enabled)
            {
                diagnostic.error = message;
                emit_diagnostic();
            }
            // A structured signal, not an error-text convention: at least one
            // candidate matched types but failed its requires predicate.
            if (any_requires_rejected) { throw OperatorRequirementsError(std::move(message)); }
            throw OperatorResolutionError(std::move(message));
        }

        // Lowest rank wins, then the fewest storage differences; a stable sort
        // preserves registration order on ties.
        const auto precedence = [](const Survivor &survivor) {
            return std::pair{survivor.rank, survivor.storage_adaptations};
        };
        std::stable_sort(survivors.begin(), survivors.end(), [&](const Survivor &a, const Survivor &b) {
            return precedence(a) < precedence(b);
        });

        if (survivors.size() > 1 && precedence(survivors[0]) == precedence(survivors[1]))
        {
            std::vector<std::string> tied;
            for (const Survivor &s : survivors)
            {
                if (precedence(s) == precedence(survivors[0]))
                {
                    tied.push_back(fmt::format("  {} [rank {}]", s.impl->label, s.rank));
                    if (diagnostics_enabled)
                    {
                        diagnostic.ambiguous.push_back(WiringCandidateDiagnostic{
                            .label = s.impl->label,
                            .rank = s.rank,
                            .source = candidate_source(*s.impl),
                        });
                    }
                }
            }
            std::string message = fmt::format(
                "ambiguous overloads for operator '{}':\n{}{}", shown_name,
                fmt::join(tied, "\n"), wiring_path());
            if (diagnostics_enabled)
            {
                diagnostic.error = message;
                emit_diagnostic();
            }
            throw OperatorResolutionError(std::move(message));
        }

        // Materialise the winner's kwargs: ports pass through; plain VALUES
        // lift to const sources (Python's scalar-kwargs rule). Only the
        // winning candidate wires nodes - losers never touch the graph.
        Survivor &winner = survivors[0];
        if (diagnostics_enabled)
        {
            diagnostic.selected = WiringCandidateDiagnostic{
                .label = winner.impl->label,
                .rank = winner.rank,
                .source = candidate_source(*winner.impl),
            };
            emit_diagnostic();
        }
        std::vector<std::pair<std::string, WiringPortRef>> kwargs;
        kwargs.reserve(winner.call.kwargs.size());
        for (auto &[kw_name, kw_arg] : winner.call.kwargs)
        {
            if (kw_arg.kind == WiringArg::Kind::TimeSeries)
            {
                kwargs.emplace_back(kw_name, kw_arg.port);
                continue;
            }
            if (wiring == nullptr)
            {
                throw OperatorResolutionError(fmt::format(
                    "keyword argument '{}' of '{}' is a plain value and no wiring context is "
                    "available to lift it to a const source",
                    kw_name, name));
            }
            WiringArg positional = kw_arg;
            positional.name.clear();   // const takes the value positionally
            ResolvedOperatorCall lifted =
                resolve("const", std::span<const WiringArg>{&positional, 1}, true, nullptr, {}, global_state,
                        wiring);
            OperatorWireResult source = lifted.impl->wire(*wiring, lifted.map, lifted.args, lifted.kwargs);
            kwargs.emplace_back(kw_name, source.output.erased());
        }

        if (wiring != nullptr && winner.impl->provider != nullptr)
        {
            wiring->retain_graph_state(std::make_shared<OperatorProviderLease>(winner.impl->provider));
        }
        return ResolvedOperatorCall{winner.impl, std::move(winner.map), std::move(winner.call.args),
                                    std::move(kwargs)};
    }
}  // namespace hgraph
