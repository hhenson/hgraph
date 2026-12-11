#ifndef HGRAPH_TYPES_VALUE_NATIVE_VALUE_IMPL_H
#define HGRAPH_TYPES_VALUE_NATIVE_VALUE_IMPL_H

#include <hgraph/hgraph_export.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/value/bundle_builder.h>

#include <array>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <vector>

namespace hgraph
{
    /**
     * Conversions between a ``NativeMappedValue`` and its native value
     * representation (``static_schema.rst``, "native_bundle" and "Standard
     * containers"). ``box`` builds an owning ``Value`` of the type's
     * canonical schema; ``unbox`` copies a live value of exactly that schema
     * into the C++ type and throws ``std::logic_error`` for another schema,
     * an unset field or element, or distinct keys that compare equal in the
     * destination container.
     */
    namespace native_value_detail
    {
        /**
         * The registry answers a conversion of one C++ type needs: its schema,
         * its canonical binding and, for a list, set or map, the element
         * bindings and the compact binding its builder's storage has.
         */
        struct resolved_type
        {
            const ValueTypeMetaData *schema{nullptr};
            ValueTypeRef             binding{nullptr};
            ValueTypeRef             source{nullptr};
            ValueTypeRef             element{nullptr};
            ValueTypeRef             value{nullptr};
        };

        /** The compact bindings a list / set / map builder's storage has
            (``compact_list_type`` and friends), resolved in the library. */
        [[nodiscard]] HGRAPH_EXPORT ValueTypeRef list_source_type(ValueTypeRef element, const ValueTypeMetaData &schema);
        [[nodiscard]] HGRAPH_EXPORT ValueTypeRef set_source_type(ValueTypeRef element);
        [[nodiscard]] HGRAPH_EXPORT ValueTypeRef map_source_type(ValueTypeRef key, ValueTypeRef value);

        /**
         * Container assembly from element views, compiled in the library so
         * the generated-module header path does not include the value
         * builders. Each returns an owning value in ``type.binding``; every
         * element view is converted into the element binding. Assembly
         * takes no type-system lock: every binding comes from ``type``.
         */
        [[nodiscard]] HGRAPH_EXPORT Value build_list(const resolved_type &type, std::span<const ValueView> elements);
        [[nodiscard]] HGRAPH_EXPORT Value build_tuple(const resolved_type &type, std::span<const ValueView> elements);
        [[nodiscard]] HGRAPH_EXPORT Value build_set(const resolved_type &type, std::span<const ValueView> elements);
        [[nodiscard]] HGRAPH_EXPORT Value build_map(const resolved_type &type, std::span<const ValueView> keys,
                                                    std::span<const ValueView> values);

        template <typename T> struct container;

        template <typename T>
        [[nodiscard]] resolved_type resolve_type();

        /**
         * ``T``'s registry answers, resolved on a thread's first use and
         * again after a registry reset (the generation-checked per-thread
         * cache of ``TypeRegistry::scalar_type<T>``). Every later conversion
         * of ``T`` reads them without a type-system lock, which keeps typed
         * reads and writes on the per-tick path lock-free.
         */
        template <typename T>
        [[nodiscard]] const resolved_type &resolved()
        {
            struct Cached
            {
                std::uint64_t generation{0};
                resolved_type type{};
            };
            thread_local Cached cached{};
            const auto current = TypeRegistry::instance().reset_generation();
            if (cached.type.schema == nullptr || cached.generation != current) {
                resolved_type type = resolve_type<T>();
                cached = Cached{current, type};
            }
            return cached.type;
        }

        template <typename T>
        [[nodiscard]] Value box(const T &value)
        {
            if constexpr (NativeMappedValue<T>) { return Value{value}; }
            else { return Value{T{value}}; }
        }

        template <typename T>
        [[nodiscard]] T unbox(const ValueView &value)
        {
            if constexpr (NativeMappedValue<T>) { return value.template checked_as<T>(); }
            else { return T{value.template checked_as<T>()}; }
        }

        inline void require_schema(const ValueView &value, const ValueTypeMetaData *schema)
        {
            if (!value.valid() || value.schema() != schema) {
                throw std::logic_error("checked_as<T> requires a live value of the mapped schema");
            }
        }

        /**
         * Views over ``count`` elements of C++ type ``E``. An atomic whose
         * element binding is its native layout is borrowed in place when
         * ``Stable`` (the container hands out real references; not so for
         * ``std::vector<bool>``); anything else is boxed once.
         */
        template <typename E, bool Stable>
        class element_views
        {
          public:
            element_views(ValueTypeRef binding, std::size_t count) : binding_{binding}
            {
                views_.reserve(count);
                // ``ops_for<E>`` only for a borrowable atomic: a mapped element's
                // ops table is never used and need not compile.
                if constexpr (!borrows) { boxed_.reserve(count); }
                else if (binding_.ops() != &ops_for<E>()) { boxed_.reserve(count); }
            }

            void add(const E &value)
            {
                if constexpr (borrows) {
                    if (binding_.ops() == &ops_for<E>()) {
                        views_.emplace_back(binding_, static_cast<const void *>(std::addressof(value)));
                        return;
                    }
                }
                // Reserved up front: no reallocation moves a boxed payload.
                boxed_.push_back(box<E>(value));
                views_.push_back(static_cast<const Value &>(boxed_.back()).view());
            }

            [[nodiscard]] std::span<const ValueView> views() const noexcept { return views_; }

          private:
            static constexpr bool borrows = Stable && !NativeMappedValue<E>;

            ValueTypeRef           binding_;
            std::vector<Value>     boxed_;
            std::vector<ValueView> views_;
        };

        template <typename C>
        inline constexpr bool stable_elements = std::is_lvalue_reference_v<decltype(*std::declval<const C &>().begin())>;

        template <typename T>
        [[nodiscard]] resolved_type resolve_type()
        {
            resolved_type type;
            type.schema = scalar_descriptor<T>::value_meta();
            type.binding = ValuePlanFactory::instance().type_for(type.schema);
            if (type.schema == nullptr || !type.binding) {
                throw std::logic_error("native value type has no canonical binding");
            }
            if constexpr (requires { container<T>::resolve(type); }) { container<T>::resolve(type); }
            return type;
        }

        template <typename List, typename E>
        struct list_container
        {
            static void resolve(resolved_type &type)
            {
                type.element = resolved<E>().binding;
                type.source = list_source_type(type.element, *type.schema);
            }

            static Value pack(const List &value)
            {
                const auto &type = resolved<List>();
                element_views<E, stable_elements<List>> elements{type.element, value.size()};
                for (const E &item : value) { elements.add(item); }
                return build_list(type, elements.views());
            }
        };

        template <typename E, typename A>
        struct container<std::vector<E, A>> : list_container<std::vector<E, A>, E>
        {
            static std::vector<E, A> unpack(const ValueView &value)
            {
                const auto list = value.as_list();
                std::vector<E, A> result;
                result.reserve(list.size());
                for (std::size_t i = 0; i < list.size(); ++i) { result.push_back(unbox<E>(list.at(i))); }
                return result;
            }
        };

        template <typename E, std::size_t N>
        struct container<std::array<E, N>> : list_container<std::array<E, N>, E>
        {
            static std::array<E, N> unpack(const ValueView &value)
            {
                const auto list = value.as_list();
                if (list.size() != N) { throw std::logic_error("checked_as<std::array> extent mismatch"); }
                return [&]<std::size_t... I>(std::index_sequence<I...>) {
                    return std::array<E, N>{unbox<E>(list.at(I))...};
                }(std::make_index_sequence<N>{});
            }
        };

        template <typename Tuple, typename... E>
        struct tuple_container
        {
            static Value pack(const Tuple &value)
            {
                const std::array<Value, sizeof...(E)> boxed = [&]<std::size_t... I>(std::index_sequence<I...>) {
                    return std::array<Value, sizeof...(E)>{box<E>(std::get<I>(value))...};
                }(std::index_sequence_for<E...>{});
                const std::array<ValueView, sizeof...(E)> views = [&]<std::size_t... I>(std::index_sequence<I...>) {
                    return std::array<ValueView, sizeof...(E)>{boxed[I].view()...};
                }(std::index_sequence_for<E...>{});
                return build_tuple(resolved<Tuple>(), views);
            }

            static Tuple unpack(const ValueView &value)
            {
                const auto tuple = value.as_tuple();
                return [&]<std::size_t... I>(std::index_sequence<I...>) {
                    return Tuple{unbox<E>(tuple.at(I))...};
                }(std::index_sequence_for<E...>{});
            }
        };

        template <typename... E> struct container<std::tuple<E...>> : tuple_container<std::tuple<E...>, E...> {};
        template <typename A, typename B> struct container<std::pair<A, B>> : tuple_container<std::pair<A, B>, A, B> {};

        template <typename Set, typename E>
        struct set_container
        {
            static void resolve(resolved_type &type)
            {
                type.element = resolved<E>().binding;
                type.source = set_source_type(type.element);
            }

            static Value pack(const Set &value)
            {
                const auto &type = resolved<Set>();
                element_views<E, true> elements{type.element, value.size()};
                for (const E &item : value) { elements.add(item); }
                return build_set(type, elements.views());
            }

            static Set unpack(const ValueView &value)
            {
                Set result;
                for (const auto item : value.as_set()) {
                    if (!result.insert(unbox<E>(item)).second) {
                        throw std::logic_error("checked_as<T> would collapse distinct set elements");
                    }
                }
                return result;
            }
        };

        template <NativeOrderedSet T> struct container<T> : set_container<T, typename T::key_type> {};
        template <typename E, typename H, typename Q, typename A>
        struct container<std::unordered_set<E, H, Q, A>> : set_container<std::unordered_set<E, H, Q, A>, E> {};

        template <typename Map, typename K, typename V>
        struct map_container
        {
            static void resolve(resolved_type &type)
            {
                type.element = resolved<K>().binding;
                type.value = resolved<V>().binding;
                type.source = map_source_type(type.element, type.value);
            }

            static Value pack(const Map &value)
            {
                const auto &type = resolved<Map>();
                element_views<K, true> keys{type.element, value.size()};
                element_views<V, true> items{type.value, value.size()};
                for (const auto &[key, item] : value) {
                    keys.add(key);
                    items.add(item);
                }
                return build_map(type, keys.views(), items.views());
            }

            static Map unpack(const ValueView &value)
            {
                Map result;
                for (const auto &[key, item] : value.as_map()) {
                    if (!result.emplace(unbox<K>(key), unbox<V>(item)).second) {
                        throw std::logic_error("checked_as<T> would collapse distinct map keys");
                    }
                }
                return result;
            }
        };

        template <NativeOrderedMap T>
        struct container<T> : map_container<T, typename T::key_type, typename T::mapped_type> {};
        template <typename K, typename V, typename H, typename Q, typename A>
        struct container<std::unordered_map<K, V, H, Q, A>> : map_container<std::unordered_map<K, V, H, Q, A>, K, V> {};
    }

    namespace native_bundle_detail
    {
        template <typename Member, typename Schema>
        struct field_access
        {
            static void pack(BundleBuilder &builder, std::size_t index, const Member &value)
            {
                builder.set(index, native_value_detail::box<Member>(value));
            }
            static decltype(auto) unbox(const ValueView &value) { return value.template checked_as<Member>(); }

            template <typename Input>
            static decltype(auto) read(const Input &input) { return input.value(); }

            template <typename Output>
            static void write(const Output &output, const Member &value) { output.set(value); }
        };

        template <typename Payload, typename Schema>
        struct field_access<std::optional<Payload>, Optional<Schema>>
        {
            using Member = std::optional<Payload>;

            static void pack(BundleBuilder &builder, std::size_t index, const Member &value)
            {
                Value boxed{builder.field_binding(index)};
                if (value) {
                    boxed.view().as_optional().begin_mutation().emplace(
                        native_value_detail::box<Payload>(*value).view());
                }
                builder.set(index, std::move(boxed));
            }

            static Member from_optional(const OptionalView &value)
            {
                if (!value.has_value()) { return std::nullopt; }
                return native_value_detail::unbox<Payload>(value.value());
            }

            static Member unbox(const ValueView &value) { return from_optional(value.as_optional()); }

            template <typename Input>
            static Member read(const Input &input) { return from_optional(input.value()); }

            template <typename Output>
            static void write(const Output &output, const Member &value)
            {
                if (!value) { output.set(Null); }
                else if constexpr (NativeMappedValue<Payload>) { output.set(Value{*value}.view()); }
                else { output.set(*value); }
            }
        };

        template <typename Fields, std::size_t I>
        using member_access = field_access<typename Fields::template member_type<I>, typename Fields::template field<I>::schema>;
    }

    template <NativeMappedValue T>
    Value::Value(const T &value)
    {
        if constexpr (NativeBundleValue<T>) {
            using Fields = static_schema_detail::native_bundle_fields<T>;
            BundleBuilder builder{native_value_detail::resolved<T>().binding};
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                (native_bundle_detail::member_access<Fields, I>::pack(builder, I, value.*std::get<I>(Fields::members)), ...);
            }(typename Fields::indices{});
            *this = builder.build();
        } else {
            *this = native_value_detail::container<T>::pack(value);
        }
    }

    /** Replace the whole value. A mapped container is immutable in place, so
        this needs writable storage rather than an open mutation. */
    template <NativeMappedValue T>
    void ValueView::set(const T &value)
    {
        if (schema() != native_value_detail::resolved<T>().schema) {
            throw std::invalid_argument("set requires the mapped schema");
        }
        if (!writable_payload()) { throw std::logic_error("set of a mapped value requires writable storage"); }
        void *destination = const_cast<void *>(data());
        Value source{value};
        binding().ops_ref().move_assign_from(binding(), destination, source.binding(),
                                             const_cast<void *>(source.view().data()));
    }

    template <NativeMappedValue T>
    T ValueView::checked_as() const
    {
        native_value_detail::require_schema(*this, native_value_detail::resolved<T>().schema);
        if constexpr (NativeBundleValue<T>) {
            using Fields = static_schema_detail::native_bundle_fields<T>;
            const auto bundle = as_bundle();
            T value{};
            [&]<std::size_t... I>(std::index_sequence<I...>) {
                ((value.*std::get<I>(Fields::members) =
                      native_bundle_detail::member_access<Fields, I>::unbox(bundle.at(I))), ...);
            }(typename Fields::indices{});
            return value;
        } else {
            return native_value_detail::container<T>::unpack(*this);
        }
    }
}

#endif
