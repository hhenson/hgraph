#ifndef HGRAPH_TYPES_VALUE_NATIVE_VALUE_TRAITS_H
#define HGRAPH_TYPES_VALUE_NATIVE_VALUE_TRAITS_H

#include <hgraph/types/value/native_bundle_traits.h>

#include <array>
#include <concepts>
#include <cstddef>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace hgraph
{
    /**
     * The standard C++ containers that map to hgraph's native value kinds
     * (``static_schema.rst``, "Standard containers"):
     *
     * - ``std::vector<T>``            -> ``HomogeneousTuple<T>`` (``tuple[T, ...]``)
     * - ``std::array<T, N>``          -> fixed list ``List[T, N]``
     * - ``std::tuple<Ts...>``, ``std::pair<A, B>`` -> ``FixedTuple<...>``
     * - ``std::set<T>``, ``std::unordered_set<T>`` -> ``Set<T>``
     * - ``std::map<K, V>``, ``std::unordered_map<K, V>`` -> ``Map<K, V>``
     *
     * The mapping is by conversion, as for ``native_bundle``: a value is
     * held in the native representation (with hgraph's hash, equality and
     * order) and copied into or out of the C++ container at the typed edge.
     *
     * ``std::set`` and ``std::map`` are recognised by their standard shape,
     * a unique ordered associative container template ``S<K, Compare,
     * Allocator>`` / ``S<K, V, Compare, Allocator>``, rather than by name, so
     * this header does not include ``<set>`` and ``<map>``: the generated-
     * module front end keeps its include budget. A multiset or multimap has
     * the same shape but its ``insert`` does not report uniqueness, so it is
     * not mapped.
     */
    namespace native_value_detail
    {
        template <typename T> struct std_container : std::false_type {};
        template <typename T, typename A> struct std_container<std::vector<T, A>> : std::true_type {};
        template <typename T, std::size_t N> struct std_container<std::array<T, N>> : std::true_type {};
        template <typename... T> struct std_container<std::tuple<T...>> : std::true_type {};
        template <typename A, typename B> struct std_container<std::pair<A, B>> : std::true_type {};
        template <typename K, typename H, typename E, typename A>
        struct std_container<std::unordered_set<K, H, E, A>> : std::true_type {};
        template <typename K, typename V, typename H, typename E, typename A>
        struct std_container<std::unordered_map<K, V, H, E, A>> : std::true_type {};

        /** ``T`` is exactly ``S<Args...>`` for its own template ``S``. */
        template <typename T, typename... Args> struct is_instance_with : std::false_type {};
        template <template <typename...> class S, typename... Args>
        struct is_instance_with<S<Args...>, Args...> : std::true_type {};

        template <typename T>
        concept unique_ordered = requires(T &container, const typename T::value_type &item) {
            typename T::key_type;
            typename T::key_compare;
            typename T::allocator_type;
            { container.insert(item) } -> std::same_as<std::pair<typename T::iterator, bool>>;
        };

        template <typename T>
        concept ordered_set_shape = unique_ordered<T> && !requires { typename T::mapped_type; } &&
            std::same_as<typename T::key_type, typename T::value_type> &&
            is_instance_with<T, typename T::key_type, typename T::key_compare, typename T::allocator_type>::value;

        template <typename T>
        concept ordered_map_shape = unique_ordered<T> && requires { typename T::mapped_type; } &&
            is_instance_with<T, typename T::key_type, typename T::mapped_type, typename T::key_compare,
                             typename T::allocator_type>::value;
    }

    /** ``std::set`` (by shape): maps to ``Set``. */
    template <typename T>
    concept NativeOrderedSet = native_value_detail::ordered_set_shape<T>;

    /** ``std::map`` (by shape): maps to ``Map``. */
    template <typename T>
    concept NativeOrderedMap = native_value_detail::ordered_map_shape<T>;

    /** A standard container mapped to a native list, tuple, set or map kind. */
    template <typename T>
    concept NativeContainerValue =
        native_value_detail::std_container<T>::value || NativeOrderedSet<T> || NativeOrderedMap<T>;

    /** A C++ type held by conversion into a native (non-atomic) value kind:
        a ``native_bundle`` aggregate or a mapped standard container. Its
        typed reads return a copy; it is never reinterpreted in place. */
    template <typename T>
    concept NativeMappedValue = NativeBundleValue<T> || NativeContainerValue<T>;
}

#endif
