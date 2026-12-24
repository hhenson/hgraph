#include <hgraph/lib/std/operators/impl/json_impl.h>
#include <hgraph/util/scope.h>
#include <hgraph/types/time_series/visitor.h>
#include <hgraph/types/value/value_hash.h>
#include <hgraph/types/value/visitor.h>

#include <ankerl/unordered_dense.h>
#include <fmt/format.h>
// The fetched simdjson is not a system include (#2107), so MSVC /W4 reports
// warnings inside its headers. Quiet them for this include only.
#if defined(_MSC_VER)
#pragma warning(push, 0)
#endif
#include <simdjson.h>
#if defined(_MSC_VER)
#pragma warning(pop)
#endif

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <ostream>
#include <span>
#include <stdexcept>

namespace hgraph::stdlib::json_tree
{
    namespace
    {
        [[nodiscard]] std::string append_key(std::string_view pointer, const Str &key)
        {
            std::string out{pointer};
            out += '/';
            for (const char c : key)
            {
                if (c == '~') { out += "~0"; }
                else if (c == '/') { out += "~1"; }
                else { out += c; }
            }
            return out;
        }

        [[nodiscard]] std::string append_index(std::string_view pointer, Int index)
        {
            std::string out{pointer};
            out += '/';
            out += std::to_string(index);
            return out;
        }

    }  // namespace

    const ValueTypeMetaData *json_meta()
    {
        // Generation-checked per-thread cache: per-tick callers stay off the
        // registry mutex, and a (test-only) registry reset invalidates the
        // interned pointer this holds.
        thread_local const ValueTypeMetaData *meta{nullptr};
        thread_local std::uint64_t generation{0};
        const auto current = TypeRegistry::instance().reset_generation();
        if (meta == nullptr || generation != current)
        {
            meta       = TypeRegistry::instance().json();
            generation = current;
        }
        return meta;
    }

    ValueTypeRef json_value_binding()
    {
        thread_local ValueTypeRef binding{nullptr};
        thread_local std::uint64_t generation{0};
        const auto current = TypeRegistry::instance().reset_generation();
        if (!binding.bound() || generation != current)
        {
            binding    = ValuePlanFactory::instance().type_for(json_meta());
            generation = current;
        }
        return binding;
    }

    bool is_json_ts(const TSValueTypeMetaData *ts) noexcept
    {
        return ts != nullptr && ts->kind == TSTypeKind::TS && ts->value_schema == json_meta();
    }

    struct JsonValue::Document
    {
        explicit Document(std::string_view text)
            : padded(text)
            , parser(std::make_unique<simdjson::dom::parser>())
            , error(parser->parse(padded).get(root))
        {
        }

        void require_parsed() const
        {
            if (error != simdjson::SUCCESS)
            {
                throw std::invalid_argument(fmt::format("json_decode: {}", simdjson::error_message(error)));
            }
        }

        simdjson::padded_string                padded;
        std::unique_ptr<simdjson::dom::parser> parser;
        simdjson::dom::element                 root;
        simdjson::error_code                   error;
    };

    struct JsonValue::Access
    {
        [[nodiscard]] static std::optional<simdjson::dom::element> try_element(const JsonValue &value)
        {
            if (!value.document_) { return std::nullopt; }
            if (value.pointer_.empty()) { return value.document_->root; }
            simdjson::dom::element result;
            auto                   lookup = value.document_->root.at_pointer(value.pointer_);
            if (lookup.get(result)) { return std::nullopt; }
            return result;
        }

        [[nodiscard]] static simdjson::dom::element element(const JsonValue &value)
        {
            auto result = try_element(value);
            if (!result.has_value()) { throw std::invalid_argument("JSON tree: path does not exist"); }
            return *result;
        }

        [[nodiscard]] static JsonValue make(std::shared_ptr<Document> document, std::string pointer)
        {
            return JsonValue{std::move(document), std::move(pointer)};
        }
    };

    JsonValue::JsonValue(std::shared_ptr<Document> document, std::string pointer)
        : document_(std::move(document))
        , pointer_(std::move(pointer))
    {
    }

    const ValueTypeMetaData *json_lazy_meta()
    {
        // register_scalar is idempotent but takes the registry mutex and
        // re-registers the plan per call; generation-checked so a registry
        // reset re-registers.
        thread_local const ValueTypeMetaData *meta{nullptr};
        thread_local std::uint64_t generation{0};
        const auto current = TypeRegistry::instance().reset_generation();
        if (meta == nullptr || generation != current)
        {
            meta       = TypeRegistry::instance().register_scalar<JsonValue>("__hgraph_json_lazy");
            generation = current;
        }
        return meta;
    }

    const JsonValue *try_lazy(const ValueView &value)
    {
        return value.valid() && value.schema() == json_lazy_meta() ? &value.checked_as<JsonValue>() : nullptr;
    }

    Value lazy_value(JsonValue value)
    {
        static_cast<void>(json_lazy_meta());
        return Value{std::move(value)};
    }

    Value box(Value inner)
    {
        Value node{json_value_binding()};
        if (inner.has_value()) { MutableAnyView{node.begin_mutation()}.set(std::move(inner)); }
        return node;
    }

    Value to_node(const ValueView &value)
    {
        // A part that is not set, such as a ``None`` in a mapping or a tuple.
        if (!value.has_value()) { return box(Value{}); }
        const auto *meta = value.schema();
        if (meta == json_meta()) { return Value{value}; }

        // JSON assigns a concrete meaning to an empty dynamic box. The
        // general value visitor rejects absence, so preserve that policy here
        // and let populated boxes recurse into their contained value.
        if (value.is_any())
        {
            auto boxed = value.as_any();
            return boxed.has_value() ? to_node(boxed.get()) : box(Value{});
        }

        const auto indexed_to_node = [](const IndexedValueView &values) {
            ListBuilder items{json_value_binding()};
            for (const auto element : values)
            {
                Value node = to_node(element);
                items.push_back_copy(node.view().data());
            }
            return box(items.build());
        };

        return visit(
            value,
            [](AtomicView scalar) {
                return box(Value{static_cast<const ValueView &>(scalar)});
            },
            [&](ListView values) { return indexed_to_node(values); },
            [&](TupleView values) { return indexed_to_node(values); },
            // An Optional (RFC 0050) is its payload's node, or the null node
            // when it holds nothing.
            [](OptionalView optional) {
                const auto payload = optional.value();
                return payload.valid() ? to_node(payload) : box(Value{});
            },
            [](MapView values) {
                const ValueTypeRef str_binding = TypeRegistry::instance().scalar_type<Str>();
                MapBuilder entries{str_binding, json_value_binding()};
                for (const auto [key, item] : values)
                {
                    Value       key_text;
                    const auto *key_meta = key.schema();
                    if (key_meta == scalar_descriptor<Str>::value_meta()) { key_text = Value{key}; }
                    else if (key_meta == scalar_descriptor<Int>::value_meta())
                    {
                        key_text = Value{Str{fmt::format("{}", key.checked_as<Int>())}};
                    }
                    else if (key_meta == scalar_descriptor<Float>::value_meta())
                    {
                        std::string number;
                        json_detail::append_float(key.checked_as<Float>(), number);
                        key_text = Value{Str{std::move(number)}};
                    }
                    else if (key_meta == scalar_descriptor<Bool>::value_meta())
                    {
                        key_text = Value{Str{key.checked_as<Bool>() ? "true" : "false"}};
                    }
                    else { throw std::invalid_argument("JSON tree: object keys must be strings"); }
                    Value node = to_node(item);
                    entries.set_item_copy(key_text.view().data(), node.view().data());
                }
                return box(entries.build());
            },
            [](ValueView) -> Value {
                throw std::invalid_argument("JSON tree: unsupported value kind");
            });
    }

    ValueView unbox(const ValueView &node)
    {
        auto any = node.as_any();
        return any.has_value() ? any.get() : ValueView{};
    }

    Value concatenate_arrays(const ValueView &lhs, const ValueView &rhs)
    {
        Value lhs_materialized;
        Value rhs_materialized;
        const auto array_value = [](const ValueView &node, Value &materialized,
                                    std::string_view side) -> ValueView {
            ValueView inner = unbox(node);
            if (const auto *lazy = try_lazy(inner))
            {
                materialized = lazy->materialize();
                inner = unbox(materialized.view());
            }
            if (!inner.valid() || inner.schema()->value_kind() != ValueTypeKind::List)
            {
                const std::string_view actual = inner.valid() ? inner.schema()->name() : "null";
                throw std::invalid_argument(fmt::format(
                    "JSON array concatenation requires array operands; {} operand is {}",
                    side, actual));
            }
            return inner;
        };

        const ValueView lhs_array = array_value(lhs, lhs_materialized, "left");
        const ValueView rhs_array = array_value(rhs, rhs_materialized, "right");
        ListBuilder result{json_value_binding()};
        for (const ValueView item : lhs_array.as_list())
        {
            result.push_back_copy(item.data());
        }
        for (const ValueView item : rhs_array.as_list())
        {
            result.push_back_copy(item.data());
        }
        return box(result.build());
    }

    bool equals(const ValueView &lhs, const ValueView &rhs)
    {
        auto lhs_inner = unbox(lhs);
        auto rhs_inner = unbox(rhs);
        if (!lhs_inner.valid() || !rhs_inner.valid()) { return !lhs_inner.valid() && !rhs_inner.valid(); }

        const auto *lhs_lazy = try_lazy(lhs_inner);
        const auto *rhs_lazy = try_lazy(rhs_inner);
        if (lhs_lazy != nullptr && rhs_lazy != nullptr) { return *lhs_lazy == *rhs_lazy; }
        if (lhs_lazy != nullptr)
        {
            Value materialized = lhs_lazy->materialize();
            return equals(materialized.view(), rhs);
        }
        if (rhs_lazy != nullptr)
        {
            Value materialized = rhs_lazy->materialize();
            return equals(lhs, materialized.view());
        }
        return lhs.equals(rhs);
    }

    std::partial_ordering compare(const ValueView &lhs, const ValueView &rhs)
    {
        if (equals(lhs, rhs)) { return std::partial_ordering::equivalent; }

        auto lhs_inner = unbox(lhs);
        auto rhs_inner = unbox(rhs);
        if (!lhs_inner.valid() || !rhs_inner.valid())
        {
            return lhs_inner.valid() ? std::partial_ordering::greater : std::partial_ordering::less;
        }

        if (const auto *lhs_lazy = try_lazy(lhs_inner))
        {
            Value materialized = lhs_lazy->materialize();
            return compare(materialized.view(), rhs);
        }
        if (const auto *rhs_lazy = try_lazy(rhs_inner))
        {
            Value materialized = rhs_lazy->materialize();
            return compare(lhs, materialized.view());
        }
        return lhs.compare(rhs);
    }

    void encode(const ValueView &node, std::string &out)
    {
        auto inner = unbox(node);
        if (!inner.valid()) { out += "null"; return; }
        if (const auto *lazy = try_lazy(inner))
        {
            out += lazy->encode();
            return;
        }
        const auto *meta = inner.schema();
        if (meta == scalar_descriptor<Bool>::value_meta())
        {
            out += inner.checked_as<Bool>() ? "true" : "false";
            return;
        }
        if (meta == scalar_descriptor<Int>::value_meta())
        {
            out += fmt::format("{}", inner.checked_as<Int>());
            return;
        }
        if (meta == scalar_descriptor<Float>::value_meta())
        {
            json_detail::append_float(inner.checked_as<Float>(), out);
            return;
        }
        if (meta == scalar_descriptor<Str>::value_meta())
        {
            json_detail::append_escaped(inner.checked_as<Str>(), out);
            return;
        }
        if (meta->value_kind() == ValueTypeKind::List)
        {
            out += '[';
            bool first = true;
            const auto values = inner.as_list();
            for (const auto element : values)
            {
                if (!first) { out += ", "; }
                first = false;
                encode(element, out);
            }
            out += ']';
            return;
        }
        if (meta->value_kind() == ValueTypeKind::Map)
        {
            out += '{';
            bool first = true;
            const auto values = inner.as_map();
            for (const auto [key, item] : values)
            {
                if (!first) { out += ", "; }
                first = false;
                json_detail::append_escaped(key.checked_as<Str>(), out);
                out += ": ";
                encode(item, out);
            }
            out += '}';
            return;
        }
        throw std::invalid_argument("JSON tree: unsupported node content");
    }

    /** JSON text that holds NaN or an infinity, in a form simdjson can parse:
        ``null`` stands in for each word, and ``nulls`` says what every bare
        ``null`` of the text stands for, in document order. simdjson still
        judges the grammar, so a word is accepted exactly where a value is. */
    struct NonFiniteText
    {
        explicit NonFiniteText(std::string_view source)
        {
            constexpr std::string_view null{"null"};
            text.reserve(source.size() + null.size());
            for (std::size_t pos = 0; pos < source.size();)
            {
                const std::string_view rest = source.substr(pos);
                std::size_t            size = 1;
                if (rest.front() == '"')
                {
                    while (size < rest.size() && rest[size] != '"') { size += rest[size] == '\\' ? 2 : 1; }
                    size = std::min(size + 1, rest.size());
                }
                else if (const auto *word = json_detail::non_finite_word_at(rest))
                {
                    text += null;
                    nulls.emplace_back(word->value);
                    found = true;
                    pos += word->text.size();
                    continue;
                }
                else if (rest.starts_with(null))
                {
                    nulls.emplace_back(std::nullopt);
                    size = null.size();
                }
                text += rest.substr(0, size);
                pos += size;
            }
        }

        /** The value of the next ``null`` of the document. */
        [[nodiscard]] Value next()
        {
            const std::optional<double> value = nulls.at(position++);
            return value ? Value{Float{*value}} : Value{};
        }

        std::string                        text;
        std::vector<std::optional<double>> nulls;
        std::size_t                        position{0};
        bool                               found{false};
    };

    /** ``substituted`` is given when the element was parsed from its text. */
    [[nodiscard]] Value value_from_simdjson(simdjson::dom::element element, NonFiniteText *substituted = nullptr)
    {
        switch (element.type())
        {
            case simdjson::dom::element_type::NULL_VALUE:
                return box(substituted != nullptr ? substituted->next() : Value{});
            case simdjson::dom::element_type::BOOL:
                return box(Value{Bool{static_cast<bool>(element)}});
            case simdjson::dom::element_type::INT64:
                return box(Value{static_cast<Int>(static_cast<std::int64_t>(element))});
            case simdjson::dom::element_type::UINT64: {
                const auto value = static_cast<std::uint64_t>(element);
                if (value > static_cast<std::uint64_t>(std::numeric_limits<Int>::max()))
                {
                    throw std::invalid_argument("JSON tree: unsigned integer is too large for Int");
                }
                return box(Value{static_cast<Int>(value)});
            }
            case simdjson::dom::element_type::DOUBLE:
                return box(Value{static_cast<Float>(static_cast<double>(element))});
            case simdjson::dom::element_type::STRING:
                return box(Value{Str{std::string_view(element)}});
            case simdjson::dom::element_type::ARRAY: {
                ListBuilder items{json_value_binding()};
                for (simdjson::dom::element child : simdjson::dom::array(element))
                {
                    Value node = value_from_simdjson(child, substituted);
                    items.push_back_copy(node.view().data());
                }
                return box(items.build());
            }
            case simdjson::dom::element_type::OBJECT: {
                MapBuilder entries{ValuePlanFactory::instance().type_for(
                                       scalar_descriptor<Str>::value_meta()),
                                   json_value_binding()};
                for (simdjson::dom::key_value_pair field : simdjson::dom::object(element))
                {
                    Value key{Str{std::string_view(field.key)}};
                    Value node = value_from_simdjson(field.value, substituted);
                    entries.set_item_copy(key.view().data(), node.view().data());
                }
                return box(entries.build());
            }
            case simdjson::dom::element_type::BIGINT:
                throw std::invalid_argument("JSON tree: bigint is not supported");
        }
        throw std::invalid_argument("JSON tree: unsupported simdjson element");
    }

    void encode_simdjson(simdjson::dom::element element, std::string &out)
    {
        switch (element.type())
        {
            case simdjson::dom::element_type::NULL_VALUE:
                out += "null";
                return;
            case simdjson::dom::element_type::BOOL:
                out += static_cast<bool>(element) ? "true" : "false";
                return;
            case simdjson::dom::element_type::INT64:
                out += fmt::format("{}", static_cast<std::int64_t>(element));
                return;
            case simdjson::dom::element_type::UINT64:
                out += fmt::format("{}", static_cast<std::uint64_t>(element));
                return;
            case simdjson::dom::element_type::DOUBLE:
                json_detail::append_float(static_cast<double>(element), out);
                return;
            case simdjson::dom::element_type::STRING:
                json_detail::append_escaped(std::string_view(element), out);
                return;
            case simdjson::dom::element_type::ARRAY: {
                out += '[';
                bool first = true;
                for (simdjson::dom::element child : simdjson::dom::array(element))
                {
                    if (!first) { out += ", "; }
                    first = false;
                    encode_simdjson(child, out);
                }
                out += ']';
                return;
            }
            case simdjson::dom::element_type::OBJECT: {
                out += '{';
                bool first = true;
                for (simdjson::dom::key_value_pair field : simdjson::dom::object(element))
                {
                    if (!first) { out += ", "; }
                    first = false;
                    json_detail::append_escaped(std::string_view(field.key), out);
                    out += ": ";
                    encode_simdjson(field.value, out);
                }
                out += '}';
                return;
            }
            case simdjson::dom::element_type::BIGINT:
                throw std::invalid_argument("JSON tree: bigint is not supported");
        }
        throw std::invalid_argument("JSON tree: unsupported simdjson element");
    }

    [[nodiscard]] bool simdjson_equal(simdjson::dom::element lhs, simdjson::dom::element rhs);

    /** Linear in the members. The value of a key that appears twice is its
        last one, as in the materialised tree. */
    [[nodiscard]] bool simdjson_objects_equal(const simdjson::dom::object &lhs, const simdjson::dom::object &rhs)
    {
        // Keys first and values after, so that no value is compared twice:
        // that would double the work at every level of nesting.
        auto lhs_key = lhs.begin();
        auto rhs_key = rhs.begin();
        while (lhs_key != lhs.end() && rhs_key != rhs.end() && lhs_key.key() == rhs_key.key())
        {
            ++lhs_key;
            ++rhs_key;
        }
        // In step only when both ended: either side may have members left over.
        if (lhs_key == lhs.end() && rhs_key == rhs.end())
        {
            for (auto lhs_it = lhs.begin(), rhs_it = rhs.begin(); lhs_it != lhs.end(); ++lhs_it, ++rhs_it)
            {
                if (!simdjson_equal(lhs_it.value(), rhs_it.value())) { return false; }
            }
            return true;
        }
        const auto index = [](const simdjson::dom::object &object) {
            ankerl::unordered_dense::map<std::string_view, simdjson::dom::element> members;
            members.reserve(object.size());
            for (simdjson::dom::key_value_pair field : object) { members.insert_or_assign(field.key, field.value); }
            return members;
        };
        const auto lhs_members = index(lhs);
        const auto rhs_members = index(rhs);
        return lhs_members.size() == rhs_members.size() &&
               std::ranges::all_of(lhs_members, [&](const auto &member) {
                   const auto found = rhs_members.find(member.first);
                   return found != rhs_members.end() && simdjson_equal(member.second, found->second);
               });
    }

    [[nodiscard]] bool simdjson_equal(simdjson::dom::element lhs, simdjson::dom::element rhs)
    {
        const auto lhs_type = lhs.type();
        if (lhs_type != rhs.type()) { return false; }
        switch (lhs_type)
        {
            case simdjson::dom::element_type::NULL_VALUE:
                return true;
            case simdjson::dom::element_type::BOOL:
                return static_cast<bool>(lhs) == static_cast<bool>(rhs);
            case simdjson::dom::element_type::INT64:
                return static_cast<std::int64_t>(lhs) == static_cast<std::int64_t>(rhs);
            case simdjson::dom::element_type::UINT64:
                return static_cast<std::uint64_t>(lhs) == static_cast<std::uint64_t>(rhs);
            case simdjson::dom::element_type::DOUBLE:
                return static_cast<double>(lhs) == static_cast<double>(rhs);
            case simdjson::dom::element_type::STRING:
                return std::string_view(lhs) == std::string_view(rhs);
            case simdjson::dom::element_type::ARRAY: {
                auto lhs_array = simdjson::dom::array(lhs);
                auto rhs_array = simdjson::dom::array(rhs);
                if (lhs_array.size() != rhs_array.size()) { return false; }
                auto rhs_it = rhs_array.begin();
                for (simdjson::dom::element lhs_child : lhs_array)
                {
                    if (rhs_it == rhs_array.end()) { return false; }
                    if (!simdjson_equal(lhs_child, *rhs_it)) { return false; }
                    ++rhs_it;
                }
                // size() saturates at 0xFFFFFF, so two long arrays can differ in length here.
                return rhs_it == rhs_array.end();
            }
            case simdjson::dom::element_type::OBJECT:
                return simdjson_objects_equal(simdjson::dom::object(lhs), simdjson::dom::object(rhs));
            case simdjson::dom::element_type::BIGINT:
                return false;
        }
        return false;
    }

    Value JsonValue::decode(std::string_view text)
    {
        auto document = std::make_shared<Document>(text);
        if (document->error != simdjson::SUCCESS)
        {
            // simdjson has no NaN and no infinity. Only a text it refused pays
            // for the search.
            NonFiniteText substituted{text};
            if (substituted.found)
            {
                const Document parsed{substituted.text};
                parsed.require_parsed();
                return value_from_simdjson(parsed.root, &substituted);
            }
        }
        document->require_parsed();
        return box(lazy_value(Access::make(std::move(document), std::string{})));
    }

    Value JsonValue::materialize() const
    {
        if (materialized_) { return *materialized_; }
        Value result = value_from_simdjson(Access::element(*this));
        materialized_ = std::make_shared<Value>(result);
        return result;
    }

    std::string JsonValue::encode() const
    {
        std::string out;
        encode_simdjson(Access::element(*this), out);
        return out;
    }

    std::optional<JsonValue> JsonValue::child(Str key) const
    {
        // A JSON Pointer names members and elements alike, so ask what this is.
        const auto current = Access::try_element(*this);
        if (!current.has_value() || !current->is_object()) { return std::nullopt; }
        JsonValue candidate = Access::make(document_, append_key(pointer_, key));
        return Access::try_element(candidate).has_value() ? std::optional<JsonValue>{std::move(candidate)}
                                                          : std::nullopt;
    }

    std::optional<JsonValue> JsonValue::child(Int index) const
    {
        const auto current = Access::try_element(*this);
        if (!current.has_value() || !current->is_array()) { return std::nullopt; }
        Int resolved = index;
        if (resolved < 0)
        {
            const auto size = simdjson::dom::array(*current).size();
            resolved += static_cast<Int>(size);
        }
        if (resolved < 0) { return std::nullopt; }
        JsonValue candidate = Access::make(document_, append_index(pointer_, resolved));
        return Access::try_element(candidate).has_value() ? std::optional<JsonValue>{std::move(candidate)}
                                                          : std::nullopt;
    }

    std::optional<Int> JsonValue::as_int() const
    {
        auto current = Access::try_element(*this);
        if (!current.has_value()) { return std::nullopt; }
        return fallback_on_exception(std::optional<Int>{}, [&]() -> std::optional<Int> {
            if (current->type() == simdjson::dom::element_type::INT64)
            {
                return static_cast<Int>(static_cast<std::int64_t>(*current));
            }
            if (current->type() == simdjson::dom::element_type::UINT64)
            {
                const auto value = static_cast<std::uint64_t>(*current);
                if (value <= static_cast<std::uint64_t>(std::numeric_limits<Int>::max()))
                {
                    return static_cast<Int>(value);
                }
            }
            return std::nullopt;
        });
    }

    std::optional<Float> JsonValue::as_float() const
    {
        auto current = Access::try_element(*this);
        if (!current.has_value()) { return std::nullopt; }
        return fallback_on_exception(std::optional<Float>{}, [&]() -> std::optional<Float> {
            if (current->type() == simdjson::dom::element_type::DOUBLE)
            {
                return static_cast<Float>(static_cast<double>(*current));
            }
            if (current->type() == simdjson::dom::element_type::INT64)
            {
                return static_cast<Float>(static_cast<std::int64_t>(*current));
            }
            if (current->type() == simdjson::dom::element_type::UINT64)
            {
                return static_cast<Float>(static_cast<std::uint64_t>(*current));
            }
            return std::nullopt;
        });
    }

    std::optional<Str> JsonValue::as_str() const
    {
        auto current = Access::try_element(*this);
        if (!current.has_value()) { return std::nullopt; }
        return fallback_on_exception(std::optional<Str>{}, [&]() -> std::optional<Str> {
            if (current->type() == simdjson::dom::element_type::STRING)
            {
                return Str{std::string_view(*current)};
            }
            return std::nullopt;
        });
    }

    std::optional<Bool> JsonValue::as_bool() const
    {
        auto current = Access::try_element(*this);
        if (!current.has_value()) { return std::nullopt; }
        return fallback_on_exception(std::optional<Bool>{}, [&]() -> std::optional<Bool> {
            if (current->type() == simdjson::dom::element_type::BOOL)
            {
                return Bool{static_cast<bool>(*current)};
            }
            return std::nullopt;
        });
    }

    std::size_t JsonValue::hash() const noexcept
    {
        return fallback_on_exception(std::size_t{0}, [&] { return materialize().hash(); });
    }

    bool JsonValue::operator==(const JsonValue &other) const noexcept
    {
        return fallback_on_exception(false, [&] {
            auto lhs = Access::try_element(*this);
            auto rhs = Access::try_element(other);
            if (lhs.has_value() && rhs.has_value()) { return simdjson_equal(*lhs, *rhs); }
            return materialize().equals(other.materialize());
        });
    }

    std::partial_ordering JsonValue::operator<=>(const JsonValue &other) const noexcept
    {
        return fallback_on_exception(std::partial_ordering::unordered,
                                     [&] { return materialize().compare(other.materialize()); });
    }

    std::ostream &operator<<(std::ostream &out, const JsonValue &value)
    {
        static_cast<void>(fallback_on_exception(
            false, [&] { out << value.encode(); return true; },
            [&](const char *) { out << "<invalid JSON>"; }));
        return out;
    }

    void publish(const TSOutputView &out, Value &&node)
    {
        auto mutation = out.begin_mutation(out.evaluation_time());
        static_cast<void>(mutation.move_value_from(std::move(node)));
    }
}  // namespace hgraph::stdlib::json_tree

std::size_t std::hash<hgraph::stdlib::json_tree::JsonValue>::operator()(
    const hgraph::stdlib::json_tree::JsonValue &value) const noexcept
{
    return value.hash();
}

namespace hgraph::stdlib
{
    namespace json_ts_detail
    {
        struct ParsedChange;

        /** A message read against the output's shape and not applied yet. The
            whole message is read first, so one that cannot be read to its end
            leaves the output as it was. */
        struct ParsedDelta
        {
            enum class Form : unsigned char
            {
                Current,  ///< ``value`` is what the output holds next
                Delta,    ///< ``value`` is a canonical delta
                Changes,  ///< ``changes``, one for each child or member named
            };

            Form                      form{Form::Changes};
            Value                     value{};
            std::vector<ParsedChange> changes{};
        };

        /** One entry of a dictionary, set, list or bundle message. */
        struct ParsedChange
        {
            Value       key{};           ///< the TSD key or TSS member
            std::size_t field{0};        ///< the TSB field
            bool        is_null{false};  ///< a TSD removal, or a TSL position that does not tick
            bool        removes{false};  ///< a TSS member to remove
            ParsedDelta delta{};         ///< the child's own change
        };

        static void write_friendly(const TSInputView &, const TsJsonPlan &, std::string &);
        static ParsedDelta parse_friendly(const TsJsonPlan &, json_fragment::Cursor &);
        static void write_window_event(const TSInputView &, const TsJsonPlan &, std::string &);
        static ParsedDelta parse_window_event(const TsJsonPlan &, json_fragment::Cursor &);

        /** One node per TS-shape level: every converter the walkers need,
            resolved once at start (converter lookup takes the counted
            converter-interning mutex). ``children``: TSD/TSL hold the single
            (uniform) element plan; TSB holds one per field. */
        struct TsJsonPlan
        {
            decltype(&write_friendly) write{write_friendly};
            decltype(&parse_friendly) parse{parse_friendly};
            const TSValueTypeMetaData *schema{nullptr};
            struct WindowRecord
            {
                std::string marker;
                BoundJsonConverter version;
            };
            struct LegacyList
            {
                // Before RFC 0007 the patch had the same indices and removals,
                // but a modified window child was encoded as its scalar arrival.
                BoundJsonConverter patch;
                BoundJsonConverter indices;
            };
            std::unique_ptr<WindowRecord> window_record;
            std::unique_ptr<LegacyList> legacy_list;
            BoundJsonConverter        value{};    // leaf / held collection
            BoundJsonConverter        element{};  // TSS element
            BoundJsonConverter        delta{};    // TSL positional delta
            BoundJsonConverter        list_indices{};  // legacy fixed-list JSON
            BoundJsonConverter        key{};      // TSD key
            std::vector<std::unique_ptr<TsJsonPlan>> children{};
        };

        // Preserve the observed structural fields (including lenient TSD
        // removals) while substituting the former TSW scalar delta at leaves.
        // Called at plan construction only for historical positional records.
        static const ValueTypeMetaData *legacy_window_delta_schema(const TSValueTypeMetaData &schema)
        {
            if (schema.kind == TSTypeKind::TSW) { return schema.value_type; }
            const auto *current = schema.delta_value_schema;
            if (!schema.contains_window()) { return current; }
            std::vector<std::pair<std::string, const ValueTypeMetaData *>> fields;
            auto &registry = TypeRegistry::instance();
            for (std::size_t i = 0; i < current->field_count; ++i)
            {
                const auto &field = current->fields[i];
                const auto *type = field.type;
                if (schema.kind == TSTypeKind::TSB)
                {
                    type = legacy_window_delta_schema(*schema.fields()[i].type);
                }
                else if (std::string_view{field.name} == "modified")
                {
                    type = registry.map(type->key_type, legacy_window_delta_schema(*schema.element_ts()));
                }
                fields.emplace_back(field.name, type);
            }
            return registry.un_named_bundle(fields);
        }

        // The JSON bundle converter accepts partial objects. A historical
        // compound-scalar arrival might therefore parse as an empty *modern*
        // window delta. Check window leaves before choosing that interpretation.
        static bool has_window_event_fields(const TSValueTypeMetaData &schema, const ValueView &delta)
        {
            if (!delta.has_value()) { return true; }  // an unchanged structural child
            if (schema.kind == TSTypeKind::TSW)
            {
                const auto fields = delta.as_bundle();
                return fields.element_valid(0) && fields.element_valid(1) && fields.element_valid(2);
            }
            if (schema.kind == TSTypeKind::TSB)
            {
                const auto fields = delta.as_bundle();
                for (std::size_t i = 0; i < fields.size(); ++i)
                {
                    if (!has_window_event_fields(*schema.fields()[i].type, fields.at(i))) { return false; }
                }
            }
            if (schema.kind == TSTypeKind::TSL || schema.kind == TSTypeKind::TSD)
            {
                // Pre-1815 fixed lists used a bare index map.
                const auto visit_changes = [&](const ValueView &changes) {
                    if (!changes.has_value()) { return true; }
                    for (const auto &[key, value] : changes.as_map())
                    {
                        if (!has_window_event_fields(*schema.element_ts(), value)) { return false; }
                    }
                    return true;
                };
                return delta.schema()->value_kind() == ValueTypeKind::Map
                           ? visit_changes(delta) : visit_changes(delta.as_bundle().at(1));
            }
            return true;
        }

        static std::unique_ptr<TsJsonPlan> build_friendly_plan(const TSValueTypeMetaData *schema)
        {
            auto plan = std::make_unique<TsJsonPlan>();
            plan->schema = schema;
            switch (schema->kind)
            {
                case TSTypeKind::TSD: {
                    const auto *dict = time_series_schema_as<AnyTSD>(schema);
                    plan->key        = bind_json_converter(dict->key_type());
                    plan->children.emplace_back(build_friendly_plan(dict->element_ts()));
                    break;
                }
                case TSTypeKind::TSS: {
                    plan->value   = bind_json_converter(schema->value_schema);
                    plan->element = bind_json_converter(
                        schema->value_schema->element_type);
                    break;
                }
                case TSTypeKind::TSW:
                    plan->element = bind_json_converter(schema->value_type);
                    plan->value = bind_json_converter(schema->value_schema);
                    break;
                case TSTypeKind::TSL: {
                    const auto *list = time_series_schema_as<AnyTSL>(schema);
                    plan->value      = bind_json_converter(schema->value_schema);
                    plan->delta      = bind_json_converter(
                        schema->delta_value_schema);
                    plan->list_indices = bind_json_converter(schema->delta_value_schema->fields[1].type);
                    if (list->element_ts()->contains_window())
                    {
                        const auto *legacy = legacy_window_delta_schema(*schema);
                        plan->legacy_list = std::make_unique<TsJsonPlan::LegacyList>(
                            bind_json_converter(legacy), bind_json_converter(legacy->fields[1].type));
                    }
                    plan->children.emplace_back(build_friendly_plan(list->element_ts()));
                    break;
                }
                case TSTypeKind::TSB: {
                    // Both directions recurse the fields: each one is a
                    // delta of its own shape.
                    const auto *bundle = time_series_schema_as<AnyTSB>(schema);
                    for (std::size_t index = 0; index < bundle->field_count(); ++index)
                    {
                        plan->children.emplace_back(
                            build_friendly_plan(bundle->fields()[index].type));
                    }
                    break;
                }
                default: {
                    plan->value = bind_json_converter(schema->value_schema);
                    break;
                }
            }
            return plan;
        }

        TsJsonPlan *build_ts_json_plan(const TSValueTypeMetaData *schema)
        {
            auto plan = build_friendly_plan(schema);
            if (schema->contains_window())
            {
                // A named bundle can legitimately use any field name. Choose
                // an unused marker once so the old writer's rows stay readable.
                std::string key = "$hgraph.window";
                while (schema->kind == TSTypeKind::TSB &&
                       std::ranges::any_of(std::span{schema->fields(), schema->field_count()},
                                         [&](const auto &field) { return key == field.name; }))
                {
                    key += '$';
                }
                plan->window_record = std::make_unique<TsJsonPlan::WindowRecord>(
                    std::move(key), bind_json_converter(scalar_descriptor<Int>::value_meta()));
                plan->delta = bind_json_converter(schema->delta_value_schema);
                plan->write = write_window_event;
                plan->parse = parse_window_event;
            }
            return plan.release();
        }

        void free_ts_json_plan(TsJsonPlan *plan) noexcept { delete plan; }

        namespace
        {
            void write_separator(bool &first, std::string &out)
            {
                if (!first) { out += ", "; }
                first = false;
            }
        }  // namespace

        static void write_friendly(const TSInputView &ts, const TsJsonPlan &plan, std::string &out)
        {
            visit(
                ts,
                [&](TSDInputView dict) {
                    bool first = true;
                    out.push_back('{');
                    for (const ValueView key : dict.removed_keys())
                    {
                        write_separator(first, out);
                        plan.key.write_key(key, out);
                        out += ": null";
                    }
                    for (auto &&[key, child] : dict.modified_items())
                    {
                        write_separator(first, out);
                        plan.key.write_key(key, out);
                        out += ": ";
                        write_friendly(child, *plan.children[0], out);
                    }
                    out.push_back('}');
                },
                [&](TSSInputView set) {
                    const auto &element = plan.element;
                    std::string added;
                    std::string removed;
                    bool        any_added   = false;
                    bool        any_removed = false;
                    for (const ValueView value : set.added())
                    {
                        if (any_added) { added += ", "; }
                        any_added = true;
                        element.write(value, added);
                    }
                    for (const ValueView value : set.removed())
                    {
                        if (any_removed) { removed += ", "; }
                        any_removed = true;
                        element.write(value, removed);
                    }
                    bool first = true;
                    out.push_back('{');
                    if (any_added)
                    {
                        write_separator(first, out);
                        out += "\"added\": [";
                        out += added;
                        out.push_back(']');
                    }
                    if (any_removed)
                    {
                        write_separator(first, out);
                        out += "\"removed\": [";
                        out += removed;
                        out.push_back(']');
                    }
                    out.push_back('}');
                },
                [&](TSLInputView list) {
                    // Below a source that moved in this cycle the native read is
                    // the whole value, which has no removals.
                    if (list.base().inherited_sampled_transition())
                    {
                        plan.delta.write(capture_delta(list.base()).view(), out);
                        return;
                    }
                    const auto delta = list.base().delta_value();
                    if (delta.has_value() && delta.schema() == list.schema()->delta_value_schema) plan.delta.write(delta, out);
                    else
                        plan.delta.write(capture_current_delta(list.base()).view(), out);
                },
                [&](TSBInputView bundle) {
                    bool first = true;
                    out.push_back('{');
                    for (std::size_t index = 0; index < bundle.size(); ++index)
                    {
                        auto child = bundle.at(index);
                        if (!child.modified()) { continue; }
                        write_separator(first, out);
                        out += fmt::format("\"{}\": ", bundle.schema()->fields()[index].name);
                        write_friendly(child, *plan.children[index], out);
                    }
                    out.push_back('}');
                },
                [&](TSInputView leaf) { plan.value.write(leaf.value(), out); });
        }

        static ParsedDelta parse_dict(const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            if (!json_fragment::consume(cursor, '{')) { json_fragment::fail(cursor, "expected '{' for a TSD"); }
            ParsedDelta parsed;
            if (json_fragment::consume(cursor, '}')) { return parsed; }
            while (true)
            {
                ParsedChange change{.key = json_fragment::parse_key(plan.key, cursor)};
                if (!json_fragment::consume(cursor, ':'))
                {
                    json_fragment::fail(cursor, "expected ':' after a TSD key");
                }
                if (json_fragment::consume_null(cursor)) { change.is_null = true; }
                else { change.delta = parse_friendly(*plan.children[0], cursor); }
                parsed.changes.push_back(std::move(change));
                if (json_fragment::consume(cursor, ',')) { continue; }
                if (json_fragment::consume(cursor, '}')) { return parsed; }
                json_fragment::fail(cursor, "expected ',' or '}' in a TSD object");
            }
        }

        /** The members of an array whose ``[`` has been read. */
        static void parse_members(const TsJsonPlan &plan, json_fragment::Cursor &cursor, bool removes,
                                  std::vector<ParsedChange> &changes)
        {
            if (json_fragment::consume(cursor, ']')) { return; }
            while (true)
            {
                changes.push_back(ParsedChange{.key     = json_fragment::parse_value(plan.element, cursor),
                                               .removes = removes});
                if (json_fragment::consume(cursor, ',')) { continue; }
                if (json_fragment::consume(cursor, ']')) { return; }
                json_fragment::fail(cursor, "expected ',' or ']' in a TSS array");
            }
        }

        static ParsedDelta parse_set(const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            ParsedDelta parsed;
            if (json_fragment::consume(cursor, '['))
            {
                // A bare array ADDS its members (release/0.5 parity): it is a
                // delta, not a whole-set replace, so members absent from the
                // payload are left alone. The explicit {"added": [...],
                // "removed": [...]} form below is the only way to remove.
                parse_members(plan, cursor, false, parsed.changes);
                return parsed;
            }
            if (!json_fragment::consume(cursor, '{'))
            {
                json_fragment::fail(cursor, "expected '{' or '[' for a TSS");
            }
            if (json_fragment::consume(cursor, '}')) { return parsed; }
            while (true)
            {
                const std::string part = json_fragment::parse_string(cursor);
                if (!json_fragment::consume(cursor, ':') || !json_fragment::consume(cursor, '['))
                {
                    json_fragment::fail(cursor, "expected an added/removed array");
                }
                // Any other name is a mistake, not a removal (#2502).
                if (part != "added" && part != "removed")
                {
                    json_fragment::fail(cursor, "expected \"added\" or \"removed\" in a set delta");
                }
                parse_members(plan, cursor, part == "removed", parsed.changes);
                if (json_fragment::consume(cursor, ',')) { continue; }
                if (json_fragment::consume(cursor, '}')) { return parsed; }
                json_fragment::fail(cursor, "expected ',' or '}' in a set delta");
            }
        }

        static ParsedDelta parse_list(const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            const auto &schema = *plan.schema;
            if (json_fragment::consume(cursor, '['))
            {
                // Element-wise, because a null means "this element does not
                // tick" (release/0.5 parity). Parsing the array as one value
                // cannot express that: the whole-array converter rejects null
                // against a typed element.
                ParsedDelta parsed;
                if (json_fragment::consume(cursor, ']')) { return parsed; }
                while (true)
                {
                    if (!schema.is_unbounded_tsl() && parsed.changes.size() >= schema.fixed_size())
                    {
                        json_fragment::fail(cursor, "too many elements for a TSL");
                    }
                    ParsedChange change;
                    if (json_fragment::consume_null(cursor)) { change.is_null = true; }
                    else { change.delta = parse_friendly(*plan.children[0], cursor); }
                    parsed.changes.push_back(std::move(change));
                    if (json_fragment::consume(cursor, ',')) { continue; }
                    if (json_fragment::consume(cursor, ']')) { return parsed; }
                    json_fragment::fail(cursor, "expected ',' or ']' in a TSL array");
                }
            }
            auto probe      = cursor;
            bool positional = false;
            if (json_fragment::consume(probe, '{') && json_fragment::peek(probe) == '"') {
                const auto key = json_fragment::parse_string(probe);
                positional     = !key.empty() && key.front() >= '0' && key.front() <= '9';
            }
            const auto &current = positional ? plan.list_indices : plan.delta;
            ParsedDelta parsed{.form = ParsedDelta::Form::Delta};
            if (!plan.legacy_list) { parsed.value = json_fragment::parse_value(current, cursor); }
            else
            {
                // Before RFC 0007 modified children carried bare arrivals.
                // Stage 1/2 writers emitted canonical deltas in the same
                // untagged list patch.
                auto candidate = cursor;
                try
                {
                    parsed.value = json_fragment::parse_value(current, candidate);
                }
                catch (const std::invalid_argument &)
                {
                    // Scalar arrivals can have a different JSON token type.
                }
                if (parsed.value.has_value() && has_window_event_fields(schema, parsed.value.view()))
                {
                    cursor = candidate;
                }
                else
                {
                    const auto &legacy = positional ? plan.legacy_list->indices : plan.legacy_list->patch;
                    parsed.value       = json_fragment::parse_value(legacy, cursor);
                }
            }
            return parsed;
        }

        static ParsedDelta parse_bundle(const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            if (!json_fragment::consume(cursor, '{')) { json_fragment::fail(cursor, "expected '{' for a TSB"); }
            ParsedDelta parsed;
            if (json_fragment::consume(cursor, '}')) { return parsed; }
            const auto *fields = plan.schema->fields();
            while (true)
            {
                const std::string name = json_fragment::parse_string(cursor);
                if (!json_fragment::consume(cursor, ':'))
                {
                    json_fragment::fail(cursor, "expected ':' after a TSB field name");
                }
                std::size_t index = 0;
                while (index < plan.children.size() && name != fields[index].name) { ++index; }
                if (index == plan.children.size()) { json_fragment::skip_value(cursor); }
                else
                {
                    // A null field is unchanged. A TS[Optional[T]] field reads
                    // its own null: the unset state is its value (RFC 0050).
                    const auto &field     = *fields[index].type;
                    const bool  owns_null = field.kind == TSTypeKind::TS && field.value_schema->is_optional();
                    if (owns_null || !json_fragment::consume_null(cursor))
                    {
                        parsed.changes.push_back(ParsedChange{
                            .field = index, .delta = parse_friendly(*plan.children[index], cursor)});
                    }
                }
                if (json_fragment::consume(cursor, ',')) { continue; }
                if (json_fragment::consume(cursor, '}')) { return parsed; }
                json_fragment::fail(cursor, "expected ',' or '}' in a TSB object");
            }
        }

        static ParsedDelta parse_friendly(const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            switch (plan.schema->kind)
            {
                case TSTypeKind::TSD: return parse_dict(plan, cursor);
                case TSTypeKind::TSS: return parse_set(plan, cursor);
                case TSTypeKind::TSL: return parse_list(plan, cursor);
                case TSTypeKind::TSB: return parse_bundle(plan, cursor);
                case TSTypeKind::TSW:
                    // The old JSON writer emitted its held list on each recorded
                    // tick. Bare scalar arrival records use prune-on-push.
                    if (json_fragment::peek(cursor) != '[')
                    {
                        return {.form  = ParsedDelta::Form::Delta,
                                .value = json_fragment::parse_value(plan.element, cursor)};
                    }
                    [[fallthrough]];
                default:
                    return {.form  = ParsedDelta::Form::Current,
                            .value = json_fragment::parse_value(plan.value, cursor)};
            }
        }

        /** Raise for what the output would refuse while ``parsed`` is written,
            so that nothing of it is written. */
        static void validate_parsed(const TSValueTypeMetaData &schema, const DeltaTarget &target, const ParsedDelta &parsed)
        {
            switch (parsed.form)
            {
                case ParsedDelta::Form::Current: validate_current_value(schema, parsed.value.view()); return;
                case ParsedDelta::Form::Delta: validate_delta(schema, parsed.value.view(), target); return;
                case ParsedDelta::Form::Changes: break;
            }
            // A set refuses nothing. Only the state of a window or of a list with
            // a limit decides. An array is as long as its text, so it has none.
            if (schema.kind == TSTypeKind::TSS) { return; }
            const bool  is_bundle = schema.kind == TSTypeKind::TSB;
            const bool  stateful  = schema.contains_window() ||
                                   (target.growth != nullptr && schema.contains_unbounded_tsl());
            const auto  child     = [&](const ParsedChange &change, const std::optional<TSOutputView> &held, bool changed) {
                const DeltaPath path{.parent = target.path,
                                     .field  = is_bundle ? std::string_view{schema.fields()[change.field].name}
                                                         : std::string_view{}};
                validate_parsed(is_bundle ? *schema.fields()[change.field].type : *schema.element_ts(),
                                {.out     = held ? &*held : nullptr,
                                 .now     = target.now,
                                 .changed = target.changed || changed,
                                 .growth  = target.growth,
                                 .path    = &path},
                                change.delta);
            };
            ankerl::unordered_dense::set<Value, ValueHash, ValueEqual> named;
            std::vector<bool>                                          written(is_bundle ? schema.field_count() : 0);
            for (std::size_t index = 0; index < parsed.changes.size(); ++index)
            {
                const ParsedChange         &change = parsed.changes[index];
                std::optional<TSOutputView> held;
                bool                        repeated = false;
                if (stateful && schema.kind == TSTypeKind::TSD)
                {
                    repeated = !named.insert(change.key).second;
                    if (target.out != nullptr)
                    {
                        const auto dict = target.out->as_dict();
                        if (dict.contains(change.key.view())) { held.emplace(dict.at_slot(dict.find_slot(change.key.view()))); }
                    }
                }
                else if (stateful && is_bundle)
                {
                    repeated              = written[change.field];
                    written[change.field] = true;
                    if (target.out != nullptr)
                    {
                        const auto bundle = target.out->as_bundle();
                        held.emplace(bundle.at(change.field));
                    }
                }
                else if (stateful && target.out != nullptr)
                {
                    const auto list = target.out->as_list();
                    if (index < list.size()) { held.emplace(list.at(index)); }
                }
                if (!change.is_null) { child(change, held, repeated); }
            }
        }

        static void apply_parsed(const TSOutputView &out, const ParsedDelta &parsed)
        {
            switch (parsed.form)
            {
                case ParsedDelta::Form::Current: apply_current_value(out, parsed.value.view()); return;
                case ParsedDelta::Form::Delta: apply_delta(out, parsed.value.view()); return;
                case ParsedDelta::Form::Changes: break;
            }
            visit(
                out,
                [&](TSDOutputView dict) {
                    auto mutation = dict.begin_mutation(dict.evaluation_time());
                    // The writer's form of an empty dictionary's first tick.
                    if (parsed.changes.empty() && !dict.valid()) { mutation.touch(); }
                    for (const ParsedChange &change : parsed.changes)
                    {
                        if (change.is_null)
                        {
                            static_cast<void>(mutation.erase(change.key.view()));
                            continue;
                        }
                        auto element = mutation.at(change.key.view());
                        apply_parsed(TSOutputView{dict.base().output(), element, dict.evaluation_time()},
                                     change.delta);
                    }
                },
                [&](TSSOutputView set) {
                    auto mutation = set.begin_mutation(set.evaluation_time());
                    // The writer's form of an empty set's first tick.
                    if (parsed.changes.empty() && !set.valid()) { mutation.touch(); }
                    for (const ParsedChange &change : parsed.changes)
                    {
                        if (change.removes) { static_cast<void>(mutation.remove(change.key.view())); }
                        else { static_cast<void>(mutation.add(change.key.view())); }
                    }
                },
                [&](TSLOutputView list) {
                    const bool        dynamic = list.schema()->is_unbounded_tsl();
                    const std::size_t count   = parsed.changes.size();
                    for (std::size_t index = 0; index < count; ++index)
                    {
                        const ParsedChange &change = parsed.changes[index];
                        if (!change.is_null) { apply_parsed(list.at(index), change.delta); }
                        // A trailing null still declares the position.
                        else if (dynamic && index >= list.size()) { list.resize(index + 1); }
                    }
                    // The array IS a dynamic list, so its length sets the
                    // list's: a shorter array truncates it, an empty one
                    // empties it (RFC 0031).
                    if (dynamic && (count == 0 || count < list.size())) { list.resize(count); }
                },
                [&](TSBOutputView bundle) {
                    // An empty patch makes a bundle valid once, with no field
                    // ticked, as an empty bundle delta does.
                    if (parsed.changes.empty() && !out.valid())
                    {
                        out.data_view().begin_mutation(out.evaluation_time()).mark_empty_delta();
                    }
                    for (const ParsedChange &change : parsed.changes)
                    {
                        apply_parsed(bundle.at(change.field), change.delta);
                    }
                },
                [&](TSOutputView) { throw std::logic_error("from_json: this output has no named children"); });
        }

        static void write_window_event(const TSInputView &ts, const TsJsonPlan &plan, std::string &out)
        {
            out += fmt::format("{{\"{}\": 1, \"event\": ", plan.window_record->marker);
            const Value event = capture_delta(ts);
            plan.delta.write(event.view(), out);
            out += '}';
        }

        static ParsedDelta parse_window_event(const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            // An untagged dictionary or window element can have a numeric key
            // named "$hgraph.window". Only the marker and an event form a record.
            auto scan = cursor;
            std::optional<json_fragment::Cursor> version, event;
            Value decoded;
            auto decode_event = [&](json_fragment::Cursor &at) {
                auto tag = *version;
                const auto number = json_fragment::parse_value(plan.window_record->version, tag);
                if (number.view().checked_as<Int>() != 1)
                {
                    json_fragment::fail(tag, "unsupported window recording version");
                }
                decoded = json_fragment::parse_value(plan.delta, at);
            };
            if (json_fragment::consume(scan, '{') && json_fragment::peek(scan) != '}')
            {
                do
                {
                    const auto key = json_fragment::parse_string(scan);
                    if (!json_fragment::consume(scan, ':')) { json_fragment::fail(scan, "expected ':'"); }
                    const char token = json_fragment::peek(scan);
                    if (key == plan.window_record->marker && ((token >= '0' && token <= '9') || token == '-'))
                    {
                        if (version) { json_fragment::fail(scan, "duplicate window recording version"); }
                        version = scan;
                    }
                    if (key == "event")
                    {
                        if (event) { json_fragment::fail(scan, "duplicate recording event"); }
                        event = scan;
                        // The writer emits the version first. Parse its payload
                        // once. An out-of-order event is decoded after its tag.
                        if (version) { decode_event(scan); continue; }
                    }
                    json_fragment::skip_value(scan);
                } while (json_fragment::consume(scan, ','));
                if (version && event)
                {
                    if (!json_fragment::consume(scan, '}') || json_fragment::peek(scan))
                    {
                        json_fragment::fail(scan, "trailing window recording data");
                    }
                    if (!decoded.has_value()) { decode_event(*event); }
                    cursor = scan;
                    return {.form = ParsedDelta::Form::Delta, .value = std::move(decoded)};
                }
            }
            return parse_friendly(plan, cursor);
        }

        void write_ts_delta(const TSInputView &ts, const TsJsonPlan &plan, std::string &out)
        {
            plan.write(ts, plan, out);
        }

        bool has_lost_members(const TSInputView &ts)
        {
            if (ts.valid() || !ts.modified()) { return false; }
            const auto any = [](const auto &keys) { return keys.begin() != keys.end(); };
            switch (ts.schema()->kind)
            {
                case TSTypeKind::TSS: {
                    const auto set = ts.as_set();
                    return any(set.removed());
                }
                case TSTypeKind::TSD: {
                    const auto dict = ts.as_dict();
                    return any(dict.removed_keys());
                }
                default: return false;
            }
        }

        void apply_ts_json(const TSOutputView &out, const TsJsonPlan &plan, json_fragment::Cursor &cursor)
        {
            const ParsedDelta parsed = plan.parse(plan, cursor);
            if (json_fragment::peek(cursor) != '\0' || cursor.offset != cursor.text.size())
            {
                json_fragment::fail(cursor, "trailing content");
            }
            const ListGrowthLimit growth{.size = json_list_size_limit(), .setting = "json_list_size_limit"};
            validate_parsed(*plan.schema,
                            {.out = &out, .now = out.evaluation_time(), .growth = growth.size != 0 ? &growth : nullptr},
                            parsed);
            apply_parsed(out, parsed);
        }
    }  // namespace json_ts_detail

    void register_json_operators()
    {
        register_overload<json_object_, json_object_impl>();
        register_overload<json_array_, json_array_impl>();
        register_graph_overload<combine_json, combine_json_impl>();
        register_graph_overload<combine_json, combine_json_array_impl>();
        register_overload<add_, add_json_arrays_impl>();
        register_overload<json_encode, json_encode_impl>();
        register_overload<json_encode, json_encode_bytes_impl>();
        register_overload<json_decode, json_decode_impl>();
        register_overload<json_decode, json_decode_bytes_impl>();
        register_overload<getitem_, getitem_json_impl<true>>();
        register_overload<getitem_, getitem_json_impl<false>>();
        register_overload<json_as_int, json_as_impl<Int>>();
        register_overload<json_as_float, json_as_impl<Float>>();
        register_overload<json_as_str, json_as_impl<Str>>();
        register_overload<json_as_bool, json_as_impl<Bool>>();
        register_overload<to_json, to_json_value_impl>();
        register_overload<to_json, to_json_delta_impl>();
        register_overload<from_json, from_json_impl>();
    }
}  // namespace hgraph::stdlib
