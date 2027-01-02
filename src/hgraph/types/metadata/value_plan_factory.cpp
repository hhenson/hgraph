#include <hgraph/types/metadata/value_plan_factory.h>

#include <hgraph/types/metadata/type_realization.h>

#include "detail/realized_value_seams.h"
#include <hgraph/types/python_ops.h>

#include <hgraph/types/utils/intern_table.h>
#include <hgraph/types/value/any_ops.h>
#include <hgraph/types/value/compact_container_ops.h>
#include <hgraph/types/value/mutable_container_ops.h>
#include <hgraph/types/value/shared_value_pool.h>
#include <hgraph/types/value/value_ops.h>
#include <hgraph/types/value/value.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <atomic>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <fmt/format.h>
#include <iterator>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace hgraph {
namespace {
using realized_detail::CompositeIndexedContext;

using BundleValidityWord = std::uint64_t;
static constexpr std::size_t bundle_validity_bits_per_word =
    sizeof(BundleValidityWord) * 8U;

[[nodiscard]] constexpr std::size_t
bundle_validity_word_count(std::size_t field_count) noexcept {
  return (field_count + bundle_validity_bits_per_word - 1U) /
         bundle_validity_bits_per_word;
}

[[nodiscard]] const MemoryUtils::StoragePlan &
bundle_validity_plan(std::size_t field_count) {
  return MemoryUtils::array_plan<BundleValidityWord>(
      bundle_validity_word_count(field_count));
}

// ---- Bundle field validity (core_concepts.rst) ----
[[nodiscard]] inline const BundleValidityWord *
composite_validity(const CompositeIndexedContext *state,
                   const void *memory) noexcept {
  if (state->validity_word_count == 0) {
    return nullptr;
  } // a composite with no field
  return static_cast<const BundleValidityWord *>(
      MemoryUtils::advance(memory, state->validity_offset));
}

[[nodiscard]] inline BundleValidityWord *
mutable_composite_validity(const CompositeIndexedContext *state,
                           void *memory) noexcept {
  if (state->validity_word_count == 0) {
    return nullptr;
  }
  return static_cast<BundleValidityWord *>(
      MemoryUtils::advance(memory, state->validity_offset));
}

[[nodiscard]] inline bool
composite_field_set(const CompositeIndexedContext *state, const void *memory,
                    std::size_t index) noexcept {
  const auto *words = composite_validity(state, memory);
  if (words == nullptr) {
    return true;
  }
  if (index >= state->schema->field_count) {
    return false;
  }
  const auto word = index / bundle_validity_bits_per_word;
  const auto bit = index % bundle_validity_bits_per_word;
  return (words[word] & (BundleValidityWord{1} << bit)) != 0;
}

inline void composite_mark_field(const CompositeIndexedContext *state,
                                 void *memory, std::size_t index, bool set) {
  auto *words = mutable_composite_validity(state, memory);
  if (words == nullptr) {
    return;
  }
  if (index >= state->schema->field_count) {
    throw std::out_of_range("Bundle field index out of range");
  }
  const auto word = index / bundle_validity_bits_per_word;
  const auto bit = index % bundle_validity_bits_per_word;
  const auto mask = BundleValidityWord{1} << bit;
  if (set) {
    words[word] |= mask;
  } else {
    words[word] &= ~mask;
  }
}

[[maybe_unused]] inline void
composite_mark_all(const CompositeIndexedContext *state, void *memory,
                   bool set) {
  auto *words = mutable_composite_validity(state, memory);
  if (words == nullptr) {
    return;
  }
  const BundleValidityWord fill =
      set ? ~BundleValidityWord{0} : BundleValidityWord{0};
  for (std::size_t index = 0; index < state->validity_word_count; ++index) {
    words[index] = fill;
  }
  if (set && state->schema->field_count % bundle_validity_bits_per_word != 0) {
    const auto used_bits =
        state->schema->field_count % bundle_validity_bits_per_word;
    words[state->validity_word_count - 1U] =
        (BundleValidityWord{1} << used_bits) - 1U;
  }
}

using realized_detail::ArrayIndexedContext;

struct OwnedAllocation {
  const TypeRecord *record{nullptr};
};

struct OwnedValueEntry;

[[nodiscard]] constexpr std::size_t align_up(std::size_t value,
                                             std::size_t alignment) noexcept {
  return (value + alignment - 1U) & ~(alignment - 1U);
}

[[nodiscard]] const OwnedAllocation *
owned_allocation(const void *memory) noexcept {
  return memory != nullptr ? *static_cast<OwnedAllocation *const *>(memory)
                           : nullptr;
}

[[nodiscard]] OwnedAllocation *owned_allocation(void *memory) noexcept {
  return memory != nullptr ? *static_cast<OwnedAllocation **>(memory) : nullptr;
}

void set_owned_allocation(void *memory, OwnedAllocation *allocation) noexcept {
  *static_cast<OwnedAllocation **>(memory) = allocation;
}

[[nodiscard]] std::size_t
owned_payload_offset(const MemoryUtils::StoragePlan &plan) noexcept {
  return align_up(sizeof(OwnedAllocation), plan.layout.alignment);
}

[[nodiscard]] MemoryUtils::StorageLayout
owned_allocation_layout(const MemoryUtils::StoragePlan &plan) noexcept {
  const std::size_t alignment =
      std::max(alignof(OwnedAllocation), plan.layout.alignment);
  return MemoryUtils::StorageLayout{
      .size =
          align_up(owned_payload_offset(plan) + plan.layout.size, alignment),
      .alignment = alignment,
  };
}

[[nodiscard]] const void *
owned_payload(const OwnedAllocation &allocation) noexcept {
  return reinterpret_cast<const std::byte *>(&allocation) +
         owned_payload_offset(*allocation.record->plan);
}

[[nodiscard]] void *owned_payload(OwnedAllocation &allocation) noexcept {
  return reinterpret_cast<std::byte *>(&allocation) +
         owned_payload_offset(*allocation.record->plan);
}

[[nodiscard]] ValueTypeRef
owned_allocation_type(const OwnedAllocation &allocation) {
  return ValueTypeRef::checked(AnyPtr::typed_null(*allocation.record));
}

[[nodiscard]] ValueTypeRef
owned_target_type(const ValueTypeMetaData &owned_schema) {
  if (const auto *snapshot = active_type_realization(); snapshot != nullptr) {
    return snapshot->type_for(owned_schema.element_type);
  }
  return ValuePlanFactory::instance().type_for(owned_schema.element_type);
}

[[nodiscard]] OwnedAllocation *allocate_owned(ValueTypeRef binding) {
  const auto &plan = binding.checked_plan();
  const auto layout = owned_allocation_layout(plan);
  void *raw = MemoryUtils::allocator().allocate_storage(layout);
  auto release = make_scope_exit([&]() noexcept {
    MemoryUtils::allocator().deallocate_storage(raw, layout);
  });
  auto *allocation = ::new (raw) OwnedAllocation{binding.record()};
  binding.default_construct_at(owned_payload(*allocation));
  release.release();
  return allocation;
}

[[nodiscard]] OwnedAllocation *copy_owned(const OwnedAllocation &source) {
  const auto binding = owned_allocation_type(source);
  const auto layout = owned_allocation_layout(binding.checked_plan());
  void *raw = MemoryUtils::allocator().allocate_storage(layout);
  auto release = make_scope_exit([&]() noexcept {
    MemoryUtils::allocator().deallocate_storage(raw, layout);
  });
  auto *allocation = ::new (raw) OwnedAllocation{binding.record()};
  binding.copy_construct_at(owned_payload(*allocation), owned_payload(source));
  release.release();
  return allocation;
}

void destroy_owned_allocation(OwnedAllocation *allocation) noexcept {
  if (allocation == nullptr) {
    return;
  }
  const auto *plan = allocation->record->plan;
  plan->destroy(owned_payload(*allocation));
  MemoryUtils::allocator().deallocate_storage(allocation,
                                              owned_allocation_layout(*plan));
}

void owned_default_construct(void *memory, const void *) {
  set_owned_allocation(memory, nullptr);
}

void owned_destroy(void *memory, const void *) noexcept {
  auto *allocation = owned_allocation(memory);
  set_owned_allocation(memory, nullptr);
  destroy_owned_allocation(allocation);
}

void owned_copy_construct(void *dst, const void *src, const void *) {
  const auto *source = owned_allocation(src);
  set_owned_allocation(dst, source != nullptr ? copy_owned(*source) : nullptr);
}

void owned_move_construct(void *dst, void *src, const void *) {
  set_owned_allocation(dst, owned_allocation(src));
  set_owned_allocation(src, nullptr);
}

void owned_copy_assign(void *dst, const void *src, const void *) {
  const auto *source = owned_allocation(src);
  OwnedAllocation *replacement =
      source != nullptr ? copy_owned(*source) : nullptr;
  auto *previous = owned_allocation(dst);
  set_owned_allocation(dst, replacement);
  destroy_owned_allocation(previous);
}

void owned_move_assign(void *dst, void *src, const void *) {
  if (dst == src) {
    return;
  }
  auto *previous = owned_allocation(dst);
  set_owned_allocation(dst, owned_allocation(src));
  set_owned_allocation(src, nullptr);
  destroy_owned_allocation(previous);
}

using SharedValueAllocation = value_impl::SharedValueAllocation;

[[nodiscard]] const SharedValueAllocation *
shared_allocation(const void *memory) noexcept {
  return memory != nullptr ? *static_cast<SharedValueAllocation *const *>(memory)
                           : nullptr;
}

[[nodiscard]] SharedValueAllocation *
shared_allocation(void *memory) noexcept {
  return memory != nullptr ? *static_cast<SharedValueAllocation **>(memory)
                           : nullptr;
}

void set_shared_allocation(void *memory,
                           SharedValueAllocation *allocation) noexcept {
  *static_cast<SharedValueAllocation **>(memory) = allocation;
}

void shared_default_construct(void *memory, const void *) {
  set_shared_allocation(memory, nullptr);
}

void shared_destroy(void *memory, const void *) noexcept {
  auto *allocation = shared_allocation(memory);
  set_shared_allocation(memory, nullptr);
  value_impl::release_shared_value(allocation);
}

void shared_copy_construct(void *dst, const void *src, const void *) {
  auto *allocation = const_cast<SharedValueAllocation *>(shared_allocation(src));
  value_impl::retain_shared_value(allocation);
  set_shared_allocation(dst, allocation);
}

void shared_move_construct(void *dst, void *src, const void *) {
  set_shared_allocation(dst, shared_allocation(src));
  set_shared_allocation(src, nullptr);
}

void shared_copy_assign(void *dst, const void *src, const void *) {
  auto *replacement =
      const_cast<SharedValueAllocation *>(shared_allocation(src));
  value_impl::retain_shared_value(replacement);
  auto *previous = shared_allocation(dst);
  set_shared_allocation(dst, replacement);
  value_impl::release_shared_value(previous);
}

void shared_move_assign(void *dst, void *src, const void *) {
  if (dst == src) {
    return;
  }
  auto *previous = shared_allocation(dst);
  set_shared_allocation(dst, shared_allocation(src));
  set_shared_allocation(src, nullptr);
  value_impl::release_shared_value(previous);
}

[[nodiscard]] std::size_t combine_hash(std::size_t seed,
                                       std::size_t value) noexcept {
  seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6U) + (seed >> 2U);
  return seed;
}

[[nodiscard]] std::size_t composite_indexed_size(const void *context,
                                                 const void *) noexcept {
  return static_cast<const CompositeIndexedContext *>(context)
      ->child_bindings.size();
}

[[nodiscard]] const void *composite_indexed_element_at(const void *context,
                                                       const void *memory,
                                                       std::size_t index) {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  if (!composite_field_set(state, memory, index)) {
    return nullptr;
  } // UNSET field
  return static_cast<const std::byte *>(memory) + state->offsets[index];
}

[[nodiscard]] ValueTypeRef
composite_indexed_element_binding(const void *context, const void *,
                                  std::size_t index) noexcept {
  return static_cast<const CompositeIndexedContext *>(context)
      ->child_bindings[index];
}

[[nodiscard]] ValueView composite_indexed_range_projector(const void *context,
                                                          const void *memory,
                                                          std::size_t index) {
  return ValueView{composite_indexed_element_binding(context, memory, index),
                   composite_indexed_element_at(context, memory, index)};
}

[[nodiscard]] void *composite_indexed_mutable_element_at(const void *context,
                                                         void *memory,
                                                         std::size_t index) {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  // Mutable access marks the field LIVE (a writer is committing a
  // value) and always returns the real storage.
  composite_mark_field(state, memory, index, true);
  return static_cast<std::byte *>(memory) + state->offsets[index];
}

/// Marks the field UNSET. Its storage stays alive and keeps what it
/// held, which nothing reads until a writer marks the field live again.
void composite_indexed_clear_element(const void *context, void *memory,
                                     std::size_t index) {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  composite_mark_field(state, memory, index, false);
}

[[nodiscard]] ValueView composite_indexed_mutable_range_projector(
    const void *context, const void *memory, std::size_t index) {
  return writable_element(
      ValueView{composite_indexed_element_binding(context, memory, index),
                composite_indexed_mutable_element_at(
                    context, const_cast<void *>(memory), index)});
}

[[nodiscard]] Range<ValueView>
composite_indexed_make_range(const void *context, const void *memory) {
  return Range<ValueView>{
      .context = context,
      .memory = memory,
      .limit = composite_indexed_size(context, memory),
      .predicate = nullptr,
      .projector = &composite_indexed_range_projector,
  };
}

[[nodiscard]] Range<ValueView>
composite_indexed_make_mutable_range(const void *context, void *memory) {
  return Range<ValueView>{
      .context = context,
      .memory = memory,
      .limit = composite_indexed_size(context, memory),
      .predicate = nullptr,
      .projector = &composite_indexed_mutable_range_projector,
  };
}

[[nodiscard]] bool composite_accepts_source(const void *context, ValueTypeRef,
                                            ValueTypeRef source) noexcept {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  return state != nullptr && source && source.schema() == state->schema;
}

[[nodiscard]] DynamicStorageMetrics
composite_dynamic_storage_metrics(const void *context,
                                  const void *memory) noexcept {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  DynamicStorageMetrics result{};
  for (std::size_t index = 0; index < state->child_bindings.size(); ++index) {
    const auto &binding = state->child_bindings[index];
    const auto *child =
        static_cast<const std::byte *>(memory) + state->offsets[index];
    const auto metrics = binding.ops_ref().dynamic_storage_metrics(child);
    result += metrics;
  }
  return result;
}

template <bool Move>
void composite_assign_from(const void *context, void *dst, ValueTypeRef source,
                           const void *src) {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  const auto actual_type = source.ops_ref().concrete_type(source, src);
  const auto *actual_memory = source.ops_ref().concrete_memory(src);
  if (!actual_type || actual_type.schema() != state->schema ||
      actual_memory == nullptr) {
    throw UnrepresentableValue("composite assignment requires the same "
                               "concrete Tuple or Bundle schema");
  }
  const auto *source_ops = checked_value_ops<IndexedValueOps>(
      actual_type, "composite assignment source");
  if (source_ops->element_at == nullptr ||
      source_ops->element_binding == nullptr || source_ops->size == nullptr ||
      source_ops->size(source_ops->context, actual_memory) !=
          state->child_bindings.size()) {
    throw std::invalid_argument(
        "composite assignment source has an incompatible field shape");
  }

  for (std::size_t index = 0; index < state->child_bindings.size(); ++index) {
    const auto *source_child =
        source_ops->element_at(source_ops->context, actual_memory, index);
    if (source_child == nullptr) {
      composite_mark_field(state, dst, index, false);
      continue;
    }
    const auto source_binding =
        source_ops->element_binding(source_ops->context, actual_memory, index);
    const auto target_binding = state->child_bindings[index];
    auto *target_child = static_cast<std::byte *>(dst) + state->offsets[index];
    if constexpr (Move) {
      target_binding.ops_ref().move_assign_from(
          target_binding, target_child, source_binding,
          const_cast<void *>(source_child));
    } else {
      target_binding.ops_ref().copy_assign_from(target_binding, target_child,
                                                source_binding, source_child);
    }
    composite_mark_field(state, dst, index, true);
  }
}

void composite_copy_assign_from(const void *context, ValueTypeRef, void *dst,
                                ValueTypeRef source, const void *src) {
  composite_assign_from<false>(context, dst, source, src);
}

void composite_move_assign_from(const void *context, ValueTypeRef, void *dst,
                                ValueTypeRef source, void *src) {
  composite_assign_from<true>(context, dst, source, src);
}

[[nodiscard]] std::size_t composite_value_hash(const void *context,
                                               const void *memory) {
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  container_ops_detail::CompositeHash result;
  for (std::size_t index = 0; index < state->child_bindings.size(); ++index) {
    if (!composite_field_set(state, memory, index)) {
      result.add_unset();
      continue;
    }
    const auto &ops = state->child_bindings[index].ops_ref();
    const auto *child =
        static_cast<const std::byte *>(memory) + state->offsets[index];
    result.add(ops.hash(child));
  }
  return result.value();
}

[[nodiscard]] bool composite_value_equals(const void *context, const void *lhs,
                                          const void *rhs) noexcept {
  if (lhs == nullptr || rhs == nullptr) {
    return lhs == rhs;
  }
  return fallback_on_exception(false, [&] {
    const auto *state = static_cast<const CompositeIndexedContext *>(context);
    for (std::size_t index = 0; index < state->child_bindings.size(); ++index) {
      const bool lhs_set = composite_field_set(state, lhs, index);
      const bool rhs_set = composite_field_set(state, rhs, index);
      if (lhs_set != rhs_set) {
        return false;
      }
      if (!lhs_set) {
        continue;
      } // UNSET == UNSET
      const auto &ops = state->child_bindings[index].ops_ref();
      const auto *a =
          static_cast<const std::byte *>(lhs) + state->offsets[index];
      const auto *b =
          static_cast<const std::byte *>(rhs) + state->offsets[index];
      if (!ops.equals(a, b)) {
        return false;
      }
    }
    return true;
  });
}

[[nodiscard]] std::partial_ordering
composite_value_compare(const void *context, const void *lhs,
                        const void *rhs) noexcept {
  if (const auto order = value_ops_detail::null_order(lhs, rhs)) {
    return *order;
  }

  return fallback_on_exception(std::partial_ordering::unordered, [&]() {
    const auto *state = static_cast<const CompositeIndexedContext *>(context);
    for (std::size_t index = 0; index < state->child_bindings.size(); ++index) {
      const bool lhs_set = composite_field_set(state, lhs, index);
      const bool rhs_set = composite_field_set(state, rhs, index);
      if (lhs_set != rhs_set) {
        return lhs_set ? std::partial_ordering::greater
                       : std::partial_ordering::less;
      }
      if (!lhs_set) {
        continue;
      }
      const auto &ops = state->child_bindings[index].ops_ref();
      const auto *a =
          static_cast<const std::byte *>(lhs) + state->offsets[index];
      const auto *b =
          static_cast<const std::byte *>(rhs) + state->offsets[index];
      const auto c = ops.compare(a, b);
      if (c != 0) {
        return c;
      }
    }
    return std::partial_ordering::equivalent;
  });
}

/** The user-facing spelling of a fixed composite: the brackets were
    already right, but an element took its diagnostic form, so a string
    field printed bare -- ``(1, a)`` where Python writes ``(1, 'a')``
    (issue #819). A one-element tuple also takes the trailing comma. */
[[nodiscard]] std::string composite_value_to_string(const void *context,
                                                    const void *memory) {
  if (memory == nullptr) {
    return {};
  }
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  const bool bundle = state->schema != nullptr &&
                      state->schema->value_kind() == ValueTypeKind::Bundle;
  // A NAMED bundle carries a type, and the type is worth saying:
  // ``Pair(a=1, b='x')`` names what the value is where ``{a: 1, b: 'x'}``
  // only says it has those fields. An UN-NAMED bundle has no name to give,
  // so it keeps the structural spelling -- the same distinction the type
  // system already draws between a named bundle and the un-named schema it
  // wraps (ValueTypeMetaData::is_named_bundle).
  const bool named = bundle && state->schema->is_named_bundle();
  std::string_view label;
  if (named) {
    label = state->schema->name();
    // The registry label is qualified -- "__main__::Pair" -- and a repr uses
    // the SHORT name. The qualifier is separated by "::" here and by "." in
    // Python-authored labels, so trim on whichever appears last. A bracketed
    // part belongs to the name and may be qualified itself, both a generic's
    // arguments, "tests::Pair[tests::Node]", and the leading specialization of
    // "hgraph::[TS[int]]::Answer": a separator inside brackets is none.
    std::size_t start = 0;
    std::size_t depth = 0;
    for (std::size_t index = 0; index < label.size(); ++index) {
      const char symbol = label[index];
      if (symbol == '[') {
        ++depth;
      } else if (symbol == ']') {
        if (depth != 0) { --depth; }
      } else if (depth == 0 && (symbol == '.' || symbol == ':')) {
        start = index + 1;
      }
    }
    label = label.substr(start);
  }
  fmt::memory_buffer out;
  if (named) {
    fmt::format_to(std::back_inserter(out), "{}(", label);
  } else {
    fmt::format_to(std::back_inserter(out), "{}", bundle ? '{' : '(');
  }
  for (std::size_t index = 0; index < state->child_bindings.size(); ++index) {
    if (index > 0) {
      fmt::format_to(std::back_inserter(out), ", ");
    }
    if (bundle) {
      const char *name = state->schema->fields[index].name;
      const char *field = name != nullptr ? name : "";
      if (named) {
        fmt::format_to(std::back_inserter(out), "{}=", field);
      } else {
        // An un-named bundle renders AS a dictionary, so its keys are
        // strings and are quoted -- the spelling the borrowed TSB value
        // already uses (hgraph#2217).
        fmt::format_to(std::back_inserter(out), "{}: ",
                       value_ops_detail::quote_string(field));
      }
    }
    if (!composite_field_set(state, memory, index)) {
      fmt::format_to(std::back_inserter(out), "<unset>");
      continue;
    }
    const auto &ops = state->child_bindings[index].ops_ref();
    const auto *child =
        static_cast<const std::byte *>(memory) + state->offsets[index];
    fmt::format_to(std::back_inserter(out), "{}", ops.to_string(child));
  }
  if (!bundle && state->child_bindings.size() == 1) {
    fmt::format_to(std::back_inserter(out), ",");
  }
  fmt::format_to(std::back_inserter(out), "{}",
                 named ? ')' : (bundle ? '}' : ')'));
  return fmt::to_string(out);
}

/** An Optional (RFC 0050) is written as its payload is, and as ``None``
    when it holds nothing: it is no tuple of one, and is not written as
    one. */
[[nodiscard]] std::string optional_value_to_string(const void *context,
                                                   const void *memory) {
  if (memory == nullptr) {
    return {};
  }
  const auto *state = static_cast<const CompositeIndexedContext *>(context);
  if (!composite_field_set(state, memory, 0)) {
    return "None";
  }
  const auto &ops = state->child_bindings[0].ops_ref();
  return ops.to_string(static_cast<const std::byte *>(memory) +
                       state->offsets[0]);
}



[[nodiscard]] std::size_t array_indexed_size(const void *context,
                                             const void *memory) noexcept {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  if (!state->bounded) {
    return state->capacity;
  }
  return *reinterpret_cast<const std::size_t *>(
      static_cast<const std::byte *>(memory) + state->size_offset);
}

void array_indexed_resize(const void *context, void *memory, std::size_t size) {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  if (!state->bounded || size > state->capacity) {
    throw std::out_of_range(
        "bounded Array resize exceeds its declared capacity");
  }
  *reinterpret_cast<std::size_t *>(static_cast<std::byte *>(memory) +
                                   state->size_offset) = size;
}

[[nodiscard]] const void *array_indexed_element_at(const void *context,
                                                   const void *memory,
                                                   std::size_t index) {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  return static_cast<const std::byte *>(memory) + state->data_offset +
         index * state->stride;
}

[[nodiscard]] ValueTypeRef array_indexed_element_binding(const void *context,
                                                         const void *,
                                                         std::size_t) noexcept {
  return static_cast<const ArrayIndexedContext *>(context)->element_binding;
}

[[nodiscard]] ValueView array_indexed_range_projector(const void *context,
                                                      const void *memory,
                                                      std::size_t index) {
  return ValueView{array_indexed_element_binding(context, memory, index),
                   array_indexed_element_at(context, memory, index)};
}

[[nodiscard]] ValueView
array_indexed_mutable_range_projector(const void *context, const void *memory,
                                      std::size_t index) {
  return writable_element(ValueView{
      array_indexed_element_binding(context, memory, index),
      const_cast<void *>(array_indexed_element_at(context, memory, index))});
}

[[nodiscard]] Range<ValueView> array_indexed_make_range(const void *context,
                                                        const void *memory) {
  return Range<ValueView>{
      .context = context,
      .memory = memory,
      .limit = array_indexed_size(context, memory),
      .predicate = nullptr,
      .projector = &array_indexed_range_projector,
  };
}

[[nodiscard]] Range<ValueView>
array_indexed_make_mutable_range(const void *context, void *memory) {
  return Range<ValueView>{
      .context = context,
      .memory = memory,
      .limit = array_indexed_size(context, memory),
      .predicate = nullptr,
      .projector = &array_indexed_mutable_range_projector,
  };
}

[[nodiscard]] bool array_accepts_source(const void *context, ValueTypeRef,
                                        ValueTypeRef source) noexcept {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  return state != nullptr && source && source.schema() == state->schema;
}

template <bool Move>
void array_assign_from(const void *context, void *dst, ValueTypeRef source,
                       const void *src) {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  const auto actual_type = source.ops_ref().concrete_type(source, src);
  const auto *actual_memory = source.ops_ref().concrete_memory(src);
  if (!actual_type || actual_type.schema() != state->schema ||
      actual_memory == nullptr) {
    throw UnrepresentableValue(
        "fixed List assignment requires the same concrete schema");
  }
  const auto *source_ops = checked_value_ops<IndexedValueOps>(
      actual_type, "fixed List assignment source");
  if (source_ops->element_at == nullptr ||
      source_ops->element_binding == nullptr || source_ops->size == nullptr) {
    throw std::invalid_argument(
        "fixed List assignment source has no indexed element access");
  }
  const auto source_size =
      source_ops->size(source_ops->context, actual_memory);
  if ((!state->bounded && source_size != state->capacity) ||
      (state->bounded && source_size > state->capacity)) {
    throw std::invalid_argument(
        "fixed List assignment source has an incompatible size");
  }
  if (state->bounded) {
    array_indexed_resize(context, dst, source_size);
  }

  for (std::size_t index = 0; index < source_size; ++index) {
    const auto *source_child =
        source_ops->element_at(source_ops->context, actual_memory, index);
    if (source_child == nullptr) {
      throw std::invalid_argument(
          "fixed List assignment source contains an unset element");
    }
    const auto source_binding = source_ops->element_binding(
        source_ops->context, actual_memory, index);
    const auto target_binding = state->element_binding;
    auto *target_child = static_cast<std::byte *>(dst) + state->data_offset +
                         index * state->stride;
    if constexpr (Move) {
      target_binding.ops_ref().move_assign_from(
          target_binding, target_child, source_binding,
          const_cast<void *>(source_child));
    } else {
      target_binding.ops_ref().copy_assign_from(
          target_binding, target_child, source_binding, source_child);
    }
  }
}

void array_copy_assign_from(const void *context, ValueTypeRef binding,
                            void *dst, ValueTypeRef source, const void *src) {
  if (binding == source) {
    binding.checked_plan().copy_assign(dst, src);
    return;
  }
  array_assign_from<false>(context, dst, source, src);
}

void array_move_assign_from(const void *context, ValueTypeRef binding,
                            void *dst, ValueTypeRef source, void *src) {
  if (binding == source) {
    binding.checked_plan().move_assign(dst, src);
    return;
  }
  array_assign_from<true>(context, dst, source, src);
}

[[nodiscard]] std::size_t array_value_hash(const void *context,
                                           const void *memory) {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  const auto &ops = state->element_binding.ops_ref();
  std::size_t seed = 0;
  const auto size = array_indexed_size(context, memory);
  for (std::size_t index = 0; index < size; ++index) {
    const auto *child = static_cast<const std::byte *>(memory) +
                        state->data_offset + index * state->stride;
    seed = combine_hash(seed, ops.hash(child));
  }
  return seed;
}

[[nodiscard]] bool array_value_equals(const void *context, const void *lhs,
                                      const void *rhs) noexcept {
  if (lhs == nullptr || rhs == nullptr) {
    return lhs == rhs;
  }
  return fallback_on_exception(false, [&] {
    const auto *state = static_cast<const ArrayIndexedContext *>(context);
    const auto lhs_size = array_indexed_size(context, lhs);
    if (lhs_size != array_indexed_size(context, rhs)) {
      return false;
    }
    const auto &ops = state->element_binding.ops_ref();
    for (std::size_t index = 0; index < lhs_size; ++index) {
      const auto *a = static_cast<const std::byte *>(lhs) + state->data_offset +
                      index * state->stride;
      const auto *b = static_cast<const std::byte *>(rhs) + state->data_offset +
                      index * state->stride;
      if (!ops.equals(a, b)) {
        return false;
      }
    }
    return true;
  });
}

[[nodiscard]] std::partial_ordering
array_value_compare(const void *context, const void *lhs,
                    const void *rhs) noexcept {
  if (const auto order = value_ops_detail::null_order(lhs, rhs)) {
    return *order;
  }

  return fallback_on_exception(std::partial_ordering::unordered, [&]() {
    const auto *state = static_cast<const ArrayIndexedContext *>(context);
    const auto &ops = state->element_binding.ops_ref();
    const auto lhs_size = array_indexed_size(context, lhs);
    const auto rhs_size = array_indexed_size(context, rhs);
    const auto common_size = std::min(lhs_size, rhs_size);
    for (std::size_t index = 0; index < common_size; ++index) {
      const auto *a = static_cast<const std::byte *>(lhs) + state->data_offset +
                      index * state->stride;
      const auto *b = static_cast<const std::byte *>(rhs) + state->data_offset +
                      index * state->stride;
      const auto c = ops.compare(a, b);
      if (c != 0) {
        return c;
      }
    }
    if (lhs_size < rhs_size) {
      return std::partial_ordering::less;
    }
    if (lhs_size > rhs_size) {
      return std::partial_ordering::greater;
    }
    return std::partial_ordering::equivalent;
  });
}

[[nodiscard]] std::string array_value_to_string(const void *context,
                                                const void *memory) {
  if (memory == nullptr) {
    return "[]";
  }
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  const auto &ops = state->element_binding.ops_ref();
  fmt::memory_buffer out;
  fmt::format_to(std::back_inserter(out), "[");
  const auto size = array_indexed_size(context, memory);
  for (std::size_t index = 0; index < size; ++index) {
    if (index > 0) {
      fmt::format_to(std::back_inserter(out), ", ");
    }
    const auto *child = static_cast<const std::byte *>(memory) +
                        state->data_offset + index * state->stride;
    fmt::format_to(std::back_inserter(out), "{}", ops.to_string(child));
  }
  fmt::format_to(std::back_inserter(out), "]");
  return fmt::to_string(out);
}

[[nodiscard]] DynamicStorageMetrics
array_dynamic_storage_metrics(const void *context,
                              const void *memory) noexcept {
  const auto *state = static_cast<const ArrayIndexedContext *>(context);
  const auto &ops = state->element_binding.ops_ref();
  DynamicStorageMetrics result{};
  const auto size = array_indexed_size(context, memory);
  for (std::size_t index = 0; index < size; ++index) {
    const auto *child = static_cast<const std::byte *>(memory) +
                        state->data_offset + index * state->stride;
    result += ops.dynamic_storage_metrics(child);
  }
  return result;
}


struct OwnedValueEntry {
  const ValueTypeMetaData *schema{nullptr};
  bool scalar_mode{false};
  MemoryUtils::StoragePlan plan{};
  IndexedValueOps ops{};
  ValueTypeRef binding{};

  explicit OwnedValueEntry(const ValueTypeMetaData &owned_schema,
                           bool is_scalar_mode = false)
      : schema{&owned_schema}, scalar_mode{is_scalar_mode} {
    if (!owned_schema.is_owned() || owned_schema.element_type == nullptr) {
      throw std::logic_error(
          "Owned value entry requires an Owned target schema");
    }

    plan.layout = MemoryUtils::StorageLayout{
        .size = sizeof(OwnedAllocation *),
        .alignment = alignof(OwnedAllocation *),
    };
    plan.lifecycle = MemoryUtils::LifecycleOps{
        .construct = &owned_default_construct,
        .destroy = &owned_destroy,
        .copy_construct = &owned_copy_construct,
        .move_construct = &owned_move_construct,
        .copy_assign = &owned_copy_assign,
        .move_assign = &owned_move_assign,
    };
    plan.lifecycle_context = this;
    plan.trivially_destructible = false;
    plan.trivially_copyable = false;
    plan.trivially_move_constructible = false;

    ops.kind = ValueOpsKind::Indexed;
    ops.context = this;
    ops.allows_mutation = true;
    ops.hash_impl = owned_schema.is_hashable() ? &hash : nullptr;
    ops.equals_impl = owned_schema.is_equatable() ? &equals : nullptr;
    ops.compare_impl = owned_schema.is_comparable() ? &compare : nullptr;
    ops.to_string_impl = &to_string;
    ops.to_python_impl = &python_ops_detail::forwarder<&PythonOps::Realized::owned_to_python>::call;
    ops.from_python_impl = &python_ops_detail::forwarder<&PythonOps::Realized::owned_from_python>::call;
    ops.accepts_source_impl = &accepts_source;
    ops.copy_assign_from_impl = &copy_assign_from;
    ops.move_assign_from_impl = &move_assign_from;
    ops.concrete_type_impl = &concrete_type;
    ops.concrete_memory_impl = &concrete_memory;
    ops.mutable_concrete_memory_impl = &mutable_concrete_memory;
    ops.writable_concrete_memory_impl = &writable_concrete_memory;
    ops.dynamic_storage_metrics_impl = &dynamic_storage_metrics;
    ops.size = &indexed_size;
    ops.element_at = &element_at;
    ops.element_binding = &element_binding;
    ops.make_range = &make_range;
    ops.make_mutable_range = &make_mutable_range;
    ops.mutable_element_at = &mutable_element_at;

    binding = intern_value_type(owned_schema, plan, ops);
  }

  [[nodiscard]] static const OwnedValueEntry &
  entry(const void *context) noexcept {
    return *static_cast<const OwnedValueEntry *>(context);
  }

  [[nodiscard]] static ValueTypeRef
  target_type(const OwnedValueEntry &self) {
    if (self.scalar_mode) {
      return ValuePlanFactory::instance().scalar_type_for(
          self.schema->element_type);
    }
    return owned_target_type(*self.schema);
  }

  [[nodiscard]] static ValueTypeRef
  allocation_type(const OwnedAllocation *allocation) {
    return owned_allocation_type(*allocation);
  }

  [[nodiscard]] static const IndexedValueOps &indexed_ops(ValueTypeRef target) {
    const auto *indexed =
        checked_value_ops<IndexedValueOps>(target, "Owned target");
    if (indexed->size == nullptr || indexed->element_at == nullptr ||
        indexed->element_binding == nullptr) {
      throw std::logic_error(
          "Owned target does not provide indexed Bundle operations");
    }
    return *indexed;
  }

  [[nodiscard]] static OwnedAllocation *
  ensure_allocation(const OwnedValueEntry &self, void *memory) {
    if (auto *allocation = owned_allocation(memory); allocation != nullptr) {
      return allocation;
    }
    auto *allocation = allocate_owned(target_type(self));
    set_owned_allocation(memory, allocation);
    return allocation;
  }

  [[nodiscard]] static std::pair<ValueTypeRef, const void *>
  projected(const OwnedAllocation &allocation) noexcept {
    return fallback_on_exception(
        std::pair<ValueTypeRef, const void *>{}, [&]() {
          const auto type = owned_allocation_type(allocation);
          return std::pair{
              type.ops_ref().concrete_type(type, owned_payload(allocation)),
              type.ops_ref().concrete_memory(owned_payload(allocation)),
          };
        });
  }

  [[nodiscard]] static std::size_t hash(const void *, const void *memory) {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return 0x4f776e65644e756cULL;
    }
    const auto type = allocation_type(allocation);
    return type.ops_ref().hash(owned_payload(*allocation));
  }

  [[nodiscard]] static bool equals(const void *, const void *lhs,
                                   const void *rhs) noexcept {
    const auto *left = owned_allocation(lhs);
    const auto *right = owned_allocation(rhs);
    if (left == nullptr || right == nullptr) {
      return left == right;
    }
    const auto [left_type, left_memory] = projected(*left);
    const auto [right_type, right_memory] = projected(*right);
    return left_type && left_type == right_type &&
           left_type.ops_ref().equals(left_memory, right_memory);
  }

  [[nodiscard]] static std::partial_ordering
  compare(const void *, const void *lhs, const void *rhs) noexcept {
    const auto *left = owned_allocation(lhs);
    const auto *right = owned_allocation(rhs);
    if (left == nullptr || right == nullptr) {
      if (left == right) {
        return std::partial_ordering::equivalent;
      }
      return left == nullptr ? std::partial_ordering::less
                             : std::partial_ordering::greater;
    }
    const auto [left_type, left_memory] = projected(*left);
    const auto [right_type, right_memory] = projected(*right);
    if (!left_type || left_type != right_type) {
      return std::partial_ordering::unordered;
    }
    return left_type.ops_ref().compare(left_memory, right_memory);
  }

  [[nodiscard]] static std::string to_string(const void *, const void *memory) {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return "None";
    }
    return allocation_type(allocation)
        .ops_ref()
        .to_string(owned_payload(*allocation));
  }


  [[nodiscard]] static std::size_t indexed_size(const void *context,
                                                const void *memory) noexcept {
    return fallback_on_exception(std::size_t{0}, [&]() {
      const auto *allocation = owned_allocation(memory);
      const auto type = allocation != nullptr
                            ? allocation_type(allocation)
                            : target_type(entry(context));
      const auto &indexed = indexed_ops(type);
      return indexed.size(indexed.context, allocation != nullptr
                                               ? owned_payload(*allocation)
                                               : nullptr);
    });
  }

  [[nodiscard]] static const void *element_at(const void *, const void *memory,
                                              std::size_t index) {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return nullptr;
    }
    const auto type = allocation_type(allocation);
    const auto &indexed = indexed_ops(type);
    return indexed.element_at(indexed.context, owned_payload(*allocation),
                              index);
  }

  [[nodiscard]] static ValueTypeRef
  element_binding(const void *context, const void *memory,
                  std::size_t index) noexcept {
    return fallback_on_exception(ValueTypeRef{}, [&]() {
      const auto *allocation = owned_allocation(memory);
      const auto type = allocation != nullptr
                            ? allocation_type(allocation)
                            : target_type(entry(context));
      const auto &indexed = indexed_ops(type);
      return indexed.element_binding(
          indexed.context,
          allocation != nullptr ? owned_payload(*allocation) : nullptr, index);
    });
  }

  [[nodiscard]] static void *
  mutable_element_at(const void *context, void *memory, std::size_t index) {
    const auto &self = entry(context);
    auto *allocation = ensure_allocation(self, memory);
    const auto type = allocation_type(allocation);
    const auto &indexed = indexed_ops(type);
    if (indexed.mutable_element_at != nullptr) {
      return indexed.mutable_element_at(indexed.context,
                                        owned_payload(*allocation), index);
    }
    return const_cast<void *>(
        indexed.element_at(indexed.context, owned_payload(*allocation), index));
  }

  [[nodiscard]] static ValueView
  range_projector(const void *context, const void *memory, std::size_t index) {
    return ValueView{element_binding(context, memory, index),
                     element_at(context, memory, index)};
  }

  [[nodiscard]] static ValueView mutable_range_projector(const void *context,
                                                         const void *memory,
                                                         std::size_t index) {
    return writable_element(ValueView{
        element_binding(context, memory, index),
        mutable_element_at(context, const_cast<void *>(memory), index)});
  }

  [[nodiscard]] static Range<ValueView> make_range(const void *context,
                                                   const void *memory) {
    return Range<ValueView>{
        .context = context,
        .memory = memory,
        .limit = indexed_size(context, memory),
        .predicate = nullptr,
        .projector = &range_projector,
    };
  }

  [[nodiscard]] static Range<ValueView> make_mutable_range(const void *context,
                                                           void *memory) {
    (void)ensure_allocation(entry(context), memory);
    return Range<ValueView>{
        .context = context,
        .memory = memory,
        .limit = indexed_size(context, memory),
        .predicate = nullptr,
        .projector = &mutable_range_projector,
    };
  }

  [[nodiscard]] static bool accepts_source(const void *context,
                                           ValueTypeRef binding,
                                           ValueTypeRef source) noexcept {
    return fallback_on_exception(false, [&]() {
      const auto &self = entry(context);
      if (source == binding) {
        return true;
      }
      if (source.schema() != nullptr && source.schema()->is_owned()) {
        return TypeRegistry::instance().value_is_a(
            source.schema()->element_type, self.schema->element_type);
      }
      const auto target = target_type(self);
      return target.ops_ref().accepts_source(target, source) ||
             TypeRegistry::instance().value_is_a(source.schema(),
                                                  self.schema->element_type);
    });
  }

  [[nodiscard]] static ValueTypeRef
  destination_type(const OwnedValueEntry &self, ValueTypeRef source) {
    const auto target = target_type(self);
    if (target.ops_ref().accepts_source(target, source)) {
      return target;
    }
    if (TypeRegistry::instance().value_is_a(source.schema(),
                                             self.schema->element_type)) {
      return source;
    }
    throw std::invalid_argument(
        "Owned value received an incompatible source type");
  }

  static void copy_assign_from(const void *context, ValueTypeRef binding,
                               void *dst, ValueTypeRef source,
                               const void *src) {
    if (source == binding) {
      owned_copy_assign(dst, src, context);
      return;
    }

    const auto &self = entry(context);
    if (source.schema() != nullptr && source.schema()->is_owned()) {
      const auto *src_allocation = owned_allocation(src);
      if (src_allocation == nullptr) {
        auto *previous = owned_allocation(dst);
        set_owned_allocation(dst, nullptr);
        destroy_owned_allocation(previous);
        return;
      }
      copy_assign_from(context, binding, dst, allocation_type(src_allocation),
                       owned_payload(*src_allocation));
      return;
    }

    auto *allocation = owned_allocation(dst);
    if (allocation != nullptr) {
      const auto current = allocation_type(allocation);
      if (current.ops_ref().accepts_source(current, source)) {
        current.ops_ref().copy_assign_from(current, owned_payload(*allocation),
                                           source, src);
        return;
      }
    }

    const auto target = destination_type(self, source);
    auto *replacement = allocate_owned(target);
    auto cleanup = make_scope_exit(
        [&]() noexcept { destroy_owned_allocation(replacement); });
    target.ops_ref().copy_assign_from(target, owned_payload(*replacement),
                                      source, src);
    auto *previous = allocation;
    set_owned_allocation(dst, replacement);
    cleanup.release();
    destroy_owned_allocation(previous);
  }

  static void move_assign_from(const void *context, ValueTypeRef binding,
                               void *dst, ValueTypeRef source, void *src) {
    if (source == binding) {
      owned_move_assign(dst, src, context);
      return;
    }

    const auto &self = entry(context);
    if (source.schema() != nullptr && source.schema()->is_owned()) {
      auto *src_allocation = owned_allocation(src);
      if (src_allocation == nullptr) {
        auto *previous = owned_allocation(dst);
        set_owned_allocation(dst, nullptr);
        destroy_owned_allocation(previous);
        return;
      }
      move_assign_from(context, binding, dst, allocation_type(src_allocation),
                       owned_payload(*src_allocation));
      return;
    }

    auto *allocation = owned_allocation(dst);
    if (allocation != nullptr) {
      const auto current = allocation_type(allocation);
      if (current.ops_ref().accepts_source(current, source)) {
        current.ops_ref().move_assign_from(current, owned_payload(*allocation),
                                           source, src);
        return;
      }
    }

    const auto target = destination_type(self, source);
    auto *replacement = allocate_owned(target);
    auto cleanup = make_scope_exit(
        [&]() noexcept { destroy_owned_allocation(replacement); });
    target.ops_ref().move_assign_from(target, owned_payload(*replacement),
                                      source, src);
    auto *previous = allocation;
    set_owned_allocation(dst, replacement);
    cleanup.release();
    destroy_owned_allocation(previous);
  }

  [[nodiscard]] static ValueTypeRef concrete_type(const void *,
                                                  ValueTypeRef binding,
                                                  const void *memory) noexcept {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return binding;
    }
    return projected(*allocation).first;
  }

  [[nodiscard]] static const void *
  concrete_memory(const void *, const void *memory) noexcept {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return memory;
    }
    return projected(*allocation).second;
  }

  [[nodiscard]] static void *mutable_concrete_memory(const void *,
                                                     void *memory) noexcept {
    auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return memory;
    }
    return fallback_on_exception(static_cast<void *>(nullptr), [&]() {
      const auto type = allocation_type(allocation);
      return type.ops_ref().mutable_concrete_memory(owned_payload(*allocation));
    });
  }

  [[nodiscard]] static void *writable_concrete_memory(const void *,
                                                      void *memory) {
    auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return memory;
    }
    const auto type = allocation_type(allocation);
    return type.ops_ref().writable_concrete_memory(owned_payload(*allocation));
  }

  [[nodiscard]] static DynamicStorageMetrics
  dynamic_storage_metrics(const void *, const void *memory) noexcept {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return {};
    }

    const auto type = allocation_type(allocation);
    const auto layout = owned_allocation_layout(type.checked_plan());
    DynamicStorageMetrics result{
        .live_bytes = layout.size,
        .reserved_bytes = layout.size,
    };
    result +=
        type.ops_ref().dynamic_storage_metrics(owned_payload(*allocation));
    return result;
  }
};

struct SharedValueEntry {
  const ValueTypeMetaData *schema{nullptr};
  bool scalar_mode{false};
  MemoryUtils::StoragePlan plan{};
  IndexedValueOps ops{};
  ValueTypeRef binding{};

  explicit SharedValueEntry(const ValueTypeMetaData &shared_schema,
                            bool is_scalar_mode = false)
      : schema{&shared_schema}, scalar_mode{is_scalar_mode} {
    if (!shared_schema.is_shared() || shared_schema.element_type == nullptr) {
      throw std::logic_error(
          "Shared value entry requires a Shared target schema");
    }

    plan.layout = MemoryUtils::StorageLayout{
        .size = sizeof(SharedValueAllocation *),
        .alignment = alignof(SharedValueAllocation *),
    };
    plan.lifecycle = MemoryUtils::LifecycleOps{
        .construct = &shared_default_construct,
        .destroy = &shared_destroy,
        .copy_construct = &shared_copy_construct,
        .move_construct = &shared_move_construct,
        .copy_assign = &shared_copy_assign,
        .move_assign = &shared_move_assign,
    };
    plan.lifecycle_context = this;
    plan.trivially_destructible = false;
    plan.trivially_copyable = false;
    plan.trivially_move_constructible = false;

    ops.kind = ValueOpsKind::Indexed;
    ops.context = this;
    ops.allows_mutation = false;
    ops.hash_impl = shared_schema.is_hashable() ? &hash : nullptr;
    ops.equals_impl = shared_schema.is_equatable() ? &equals : nullptr;
    ops.compare_impl = shared_schema.is_comparable() ? &compare : nullptr;
    ops.to_string_impl = &to_string;
    ops.to_python_impl = &python_ops_detail::forwarder<&PythonOps::Realized::shared_to_python>::call;
    ops.from_python_impl = &python_ops_detail::forwarder<&PythonOps::Realized::shared_from_python>::call;
    ops.accepts_source_impl = &accepts_source;
    ops.copy_assign_from_impl = &copy_assign_from;
    ops.move_assign_from_impl = &move_assign_from;
    ops.concrete_type_impl = &concrete_type;
    ops.concrete_memory_impl = &concrete_memory;
    // No mutable/writable projection and no mutable indexed operations are
    // published. ValueView::concrete consequently returns a read-only view.
    ops.dynamic_storage_metrics_impl = &dynamic_storage_metrics;
    ops.size = &indexed_size;
    ops.element_at = &element_at;
    ops.element_binding = &element_binding;
    ops.make_range = &make_range;

    binding = intern_value_type(shared_schema, plan, ops);
  }

  [[nodiscard]] static const SharedValueEntry &
  entry(const void *context) noexcept {
    return *static_cast<const SharedValueEntry *>(context);
  }

  [[nodiscard]] static ValueTypeRef target_type(const SharedValueEntry &self) {
    if (self.scalar_mode) {
      return ValuePlanFactory::instance().scalar_type_for(
          self.schema->element_type);
    }
    if (const auto *snapshot = active_type_realization(); snapshot != nullptr) {
      return snapshot->type_for(self.schema->element_type);
    }
    return ValuePlanFactory::instance().type_for(self.schema->element_type);
  }

  [[nodiscard]] static ValueTypeRef
  allocation_type(const SharedValueAllocation *allocation) noexcept {
    return allocation != nullptr ? value_impl::shared_value_type(*allocation)
                                 : ValueTypeRef{};
  }

  [[nodiscard]] static const void *
  payload(const SharedValueAllocation *allocation) noexcept {
    return allocation != nullptr
               ? value_impl::shared_value_memory(*allocation)
               : nullptr;
  }

  [[nodiscard]] static const IndexedValueOps &indexed_ops(ValueTypeRef target) {
    const auto *indexed =
        checked_value_ops<IndexedValueOps>(target, "Shared target");
    if (indexed->size == nullptr || indexed->element_at == nullptr ||
        indexed->element_binding == nullptr) {
      throw std::logic_error(
          "Shared target does not provide indexed Bundle operations");
    }
    return *indexed;
  }

  template <typename Construct>
  [[nodiscard]] static SharedValueAllocation *
  construct_allocation(ValueTypeRef target, Construct &&construct) {
    auto *allocation = value_impl::acquire_shared_value(target);
    bool payload_constructed = false;
    auto cleanup = make_scope_exit([&]() noexcept {
      if (payload_constructed) {
        target.destroy_at(
            value_impl::mutable_unpublished_shared_value_memory(*allocation));
      }
      value_impl::abandon_shared_value(allocation);
    });
    void *memory =
        value_impl::mutable_unpublished_shared_value_memory(*allocation);
    target.default_construct_at(memory);
    payload_constructed = true;
    std::forward<Construct>(construct)(memory);
    value_impl::publish_shared_value(allocation);
    cleanup.release();
    return allocation;
  }

  [[nodiscard]] static std::pair<ValueTypeRef, const void *>
  projected(const SharedValueAllocation &allocation) noexcept {
    return fallback_on_exception(
        std::pair<ValueTypeRef, const void *>{}, [&]() {
          const auto type = value_impl::shared_value_type(allocation);
          const auto *memory = value_impl::shared_value_memory(allocation);
          return std::pair{type.ops_ref().concrete_type(type, memory),
                           type.ops_ref().concrete_memory(memory)};
        });
  }

  [[nodiscard]] static std::size_t hash(const void *, const void *memory) {
    const auto *allocation = shared_allocation(memory);
    if (allocation == nullptr) {
      return 0x5368617265644e75ULL;
    }
    const auto type = allocation_type(allocation);
    return type.ops_ref().hash(payload(allocation));
  }

  [[nodiscard]] static bool equals(const void *, const void *lhs,
                                   const void *rhs) noexcept {
    const auto *left = shared_allocation(lhs);
    const auto *right = shared_allocation(rhs);
    if (left == nullptr || right == nullptr) {
      return left == right;
    }
    if (left == right) {
      return true;
    }
    const auto [left_type, left_memory] = projected(*left);
    const auto [right_type, right_memory] = projected(*right);
    return left_type && left_type == right_type &&
           left_type.ops_ref().equals(left_memory, right_memory);
  }

  [[nodiscard]] static std::partial_ordering
  compare(const void *, const void *lhs, const void *rhs) noexcept {
    const auto *left = shared_allocation(lhs);
    const auto *right = shared_allocation(rhs);
    if (left == nullptr || right == nullptr) {
      if (left == right) {
        return std::partial_ordering::equivalent;
      }
      return left == nullptr ? std::partial_ordering::less
                             : std::partial_ordering::greater;
    }
    if (left == right) {
      return std::partial_ordering::equivalent;
    }
    const auto [left_type, left_memory] = projected(*left);
    const auto [right_type, right_memory] = projected(*right);
    if (!left_type || left_type != right_type) {
      return std::partial_ordering::unordered;
    }
    return left_type.ops_ref().compare(left_memory, right_memory);
  }

  [[nodiscard]] static std::string to_string(const void *,
                                             const void *memory) {
    const auto *allocation = shared_allocation(memory);
    if (allocation == nullptr) {
      return "None";
    }
    const auto type = allocation_type(allocation);
    return type.ops_ref().to_string(payload(allocation));
  }


  [[nodiscard]] static std::size_t indexed_size(const void *context,
                                                const void *memory) noexcept {
    return fallback_on_exception(std::size_t{0}, [&]() {
      const auto *allocation = shared_allocation(memory);
      const auto type = allocation != nullptr ? allocation_type(allocation)
                                              : target_type(entry(context));
      const auto &indexed = indexed_ops(type);
      return indexed.size(indexed.context,
                          allocation != nullptr ? payload(allocation) : nullptr);
    });
  }

  [[nodiscard]] static const void *element_at(const void *, const void *memory,
                                              std::size_t index) {
    const auto *allocation = shared_allocation(memory);
    if (allocation == nullptr) {
      return nullptr;
    }
    const auto type = allocation_type(allocation);
    const auto &indexed = indexed_ops(type);
    return indexed.element_at(indexed.context, payload(allocation), index);
  }

  [[nodiscard]] static ValueTypeRef
  element_binding(const void *context, const void *memory,
                  std::size_t index) noexcept {
    return fallback_on_exception(ValueTypeRef{}, [&]() {
      const auto *allocation = shared_allocation(memory);
      const auto type = allocation != nullptr ? allocation_type(allocation)
                                              : target_type(entry(context));
      const auto &indexed = indexed_ops(type);
      return indexed.element_binding(
          indexed.context,
          allocation != nullptr ? payload(allocation) : nullptr, index);
    });
  }

  [[nodiscard]] static ValueView
  range_projector(const void *context, const void *memory, std::size_t index) {
    return ValueView{element_binding(context, memory, index),
                     element_at(context, memory, index)};
  }

  [[nodiscard]] static Range<ValueView> make_range(const void *context,
                                                   const void *memory) {
    return Range<ValueView>{
        .context = context,
        .memory = memory,
        .limit = indexed_size(context, memory),
        .predicate = nullptr,
        .projector = &range_projector,
    };
  }

  [[nodiscard]] static bool accepts_source(const void *context,
                                           ValueTypeRef binding,
                                           ValueTypeRef source) noexcept {
    return fallback_on_exception(false, [&]() {
      const auto &self = entry(context);
      if (source == binding) {
        return true;
      }
      if (source.schema() != nullptr && source.schema()->is_shared()) {
        return TypeRegistry::instance().value_is_a(source.schema()->element_type,
                                                    self.schema->element_type);
      }
      const auto target = target_type(self);
      return target.ops_ref().accepts_source(target, source) ||
             TypeRegistry::instance().value_is_a(source.schema(),
                                                  self.schema->element_type);
    });
  }

  [[nodiscard]] static ValueTypeRef
  destination_type(const SharedValueEntry &self, ValueTypeRef source) {
    const auto target = target_type(self);
    if (target.ops_ref().accepts_source(target, source)) {
      return target;
    }
    if (TypeRegistry::instance().value_is_a(source.schema(),
                                             self.schema->element_type)) {
      return source;
    }
    throw std::invalid_argument(
        "Shared value received an incompatible source type");
  }

  static bool assign_shared_source(const SharedValueEntry &self, void *dst,
                                   ValueTypeRef source, const void *src,
                                   bool move) {
    if (source.schema() == nullptr || !source.schema()->is_shared()) {
      return false;
    }
    auto *replacement =
        const_cast<SharedValueAllocation *>(shared_allocation(src));
    if (replacement == nullptr) {
      if (!TypeRegistry::instance().value_is_a(source.schema()->element_type,
                                               self.schema->element_type)) {
        throw std::invalid_argument(
            "Shared value received an incompatible source type");
      }
      auto *previous = shared_allocation(dst);
      set_shared_allocation(dst, nullptr);
      if (move) {
        set_shared_allocation(const_cast<void *>(src), nullptr);
      }
      value_impl::release_shared_value(previous);
      return true;
    }
    const auto inner_type = allocation_type(replacement);
    if (!TypeRegistry::instance().value_is_a(inner_type.schema(),
                                              self.schema->element_type)) {
      throw std::invalid_argument(
          "Shared value received an incompatible source type");
    }
    const bool source_is_scalar =
        source == ValuePlanFactory::instance().scalar_type_for(source.schema());
    if (source_is_scalar != self.scalar_mode) {
      const auto target = destination_type(self, inner_type);
      auto *converted = construct_allocation(target, [&](void *dest_payload) {
        target.ops_ref().copy_assign_from(target, dest_payload, inner_type,
                                          payload(replacement));
      });
      auto *previous = shared_allocation(dst);
      set_shared_allocation(dst, converted);
      if (move) {
        set_shared_allocation(const_cast<void *>(src), nullptr);
        value_impl::release_shared_value(replacement);
      }
      value_impl::release_shared_value(previous);
      return true;
    }
    if (!move) {
      value_impl::retain_shared_value(replacement);
    }
    auto *previous = shared_allocation(dst);
    set_shared_allocation(dst, replacement);
    if (move) {
      set_shared_allocation(const_cast<void *>(src), nullptr);
    }
    value_impl::release_shared_value(previous);
    return true;
  }

  static void copy_assign_from(const void *context, ValueTypeRef binding,
                               void *dst, ValueTypeRef source,
                               const void *src) {
    if (source == binding) {
      shared_copy_assign(dst, src, context);
      return;
    }
    const auto &self = entry(context);
    if (assign_shared_source(self, dst, source, src, false)) {
      return;
    }

    const auto target = destination_type(self, source);
    auto *replacement = construct_allocation(target, [&](void *payload) {
      target.ops_ref().copy_assign_from(target, payload, source, src);
    });
    auto *previous = shared_allocation(dst);
    set_shared_allocation(dst, replacement);
    value_impl::release_shared_value(previous);
  }

  static void move_assign_from(const void *context, ValueTypeRef binding,
                               void *dst, ValueTypeRef source, void *src) {
    if (source == binding) {
      shared_move_assign(dst, src, context);
      return;
    }
    const auto &self = entry(context);
    if (assign_shared_source(self, dst, source, src, true)) {
      return;
    }

    const auto target = destination_type(self, source);
    auto *replacement = construct_allocation(target, [&](void *payload) {
      target.ops_ref().move_assign_from(target, payload, source, src);
    });
    auto *previous = shared_allocation(dst);
    set_shared_allocation(dst, replacement);
    value_impl::release_shared_value(previous);
  }

  [[nodiscard]] static ValueTypeRef concrete_type(const void *,
                                                  ValueTypeRef binding,
                                                  const void *memory) noexcept {
    const auto *allocation = shared_allocation(memory);
    return allocation != nullptr ? projected(*allocation).first : binding;
  }

  [[nodiscard]] static const void *
  concrete_memory(const void *, const void *memory) noexcept {
    const auto *allocation = shared_allocation(memory);
    return allocation != nullptr ? projected(*allocation).second : memory;
  }

  [[nodiscard]] static DynamicStorageMetrics
  dynamic_storage_metrics(const void *, const void *) noexcept {
    // Shared storage has one process-wide accounting owner. Charging every
    // handle would multiply the same slot by its reference count.
    return {};
  }
};

struct OpenBundleEntry {
  const ValueTypeMetaData *declared{nullptr};
  MemoryUtils::StoragePlan plan{};
  IndexedValueOps ops{};
  ValueTypeRef binding{};
  mutable std::mutex default_mutex_{};
  mutable std::atomic<OwnedAllocation *> default_alloc_{nullptr};

  explicit OpenBundleEntry(const ValueTypeMetaData &bundle_schema)
      : declared{&bundle_schema} {
    if (!bundle_schema.is_named_bundle() || bundle_schema.is_indirect()) {
      throw std::logic_error(
          "OpenBundleEntry requires a direct named Bundle schema");
    }

    plan.layout = MemoryUtils::StorageLayout{
        .size = sizeof(OwnedAllocation *),
        .alignment = alignof(OwnedAllocation *),
    };
    plan.lifecycle = MemoryUtils::LifecycleOps{
        .construct = &owned_default_construct,
        .destroy = &owned_destroy,
        .copy_construct = &owned_copy_construct,
        .move_construct = &owned_move_construct,
        .copy_assign = &owned_copy_assign,
        .move_assign = &owned_move_assign,
    };
    plan.lifecycle_context = this;
    plan.trivially_destructible = false;
    plan.trivially_copyable = false;
    plan.trivially_move_constructible = false;

    ops.kind = ValueOpsKind::Indexed;
    ops.context = this;
    ops.allows_mutation = true;
    ops.hash_impl = bundle_schema.is_hashable() ? &hash : nullptr;
    ops.equals_impl = &equals;
    ops.compare_impl = &compare;
    ops.to_string_impl = &to_string;
    ops.to_python_impl =
        &python_ops_detail::forwarder<&PythonOps::Realized::open_bundle_to_python>::call;
    ops.from_python_impl =
        &python_ops_detail::forwarder<&PythonOps::Realized::open_bundle_from_python>::call;
    ops.accepts_source_impl = &accepts_source;
    ops.copy_assign_from_impl = &copy_assign_from;
    ops.move_assign_from_impl = &move_assign_from;
    ops.concrete_type_impl = &concrete_type;
    ops.concrete_memory_impl = &concrete_memory;
    ops.mutable_concrete_memory_impl = &mutable_concrete_memory;
    ops.writable_concrete_memory_impl = &writable_concrete_memory;
    ops.dynamic_storage_metrics_impl = &dynamic_storage_metrics;
    ops.size = &indexed_size;
    ops.element_at = &element_at;
    ops.element_binding = &element_binding;
    ops.make_range = &make_range;
    ops.make_mutable_range = &make_mutable_range;
    ops.mutable_element_at = &mutable_element_at;
    ops.clear_element = &clear_element;

    binding = intern_value_type(bundle_schema, plan, ops);
  }

  ~OpenBundleEntry() { clear_default(); }

  OpenBundleEntry(const OpenBundleEntry &) = delete;
  OpenBundleEntry &operator=(const OpenBundleEntry &) = delete;

  void clear_default() noexcept {
    std::lock_guard lock(default_mutex_);
    auto *existing = default_alloc_.exchange(nullptr, std::memory_order_acq_rel);
    destroy_owned_allocation(existing);
  }

  [[nodiscard]] const OwnedAllocation *default_allocation() const {
    if (declared->is_abstract_bundle()) {
      return nullptr;
    }
    if (auto *existing = default_alloc_.load(std::memory_order_acquire)) {
      return existing;
    }
    const auto exact =
        ValuePlanFactory::instance().exact_scalar_type_for(declared);
    std::lock_guard lock(default_mutex_);
    if (auto *existing = default_alloc_.load(std::memory_order_relaxed)) {
      return existing;
    }
    auto *created = allocate_owned(exact);
    default_alloc_.store(created, std::memory_order_release);
    return created;
  }

  [[nodiscard]] static const OpenBundleEntry &
  entry(const void *context) noexcept {
    return *static_cast<const OpenBundleEntry *>(context);
  }

  [[nodiscard]] static const OwnedAllocation *
  resolve_read(const OpenBundleEntry &self, const void *memory) {
    if (const auto *allocation = owned_allocation(memory);
        allocation != nullptr) {
      return allocation;
    }
    return self.default_allocation();
  }

  [[nodiscard]] static OwnedAllocation *
  ensure_allocation(const OpenBundleEntry &self, void *memory) {
    if (auto *allocation = owned_allocation(memory); allocation != nullptr) {
      return allocation;
    }
    if (self.declared->is_abstract_bundle()) {
      return nullptr;
    }
    const auto exact =
        ValuePlanFactory::instance().exact_scalar_type_for(self.declared);
    auto *allocation = allocate_owned(exact);
    set_owned_allocation(memory, allocation);
    return allocation;
  }

  [[nodiscard]] static const IndexedValueOps &indexed_ops(ValueTypeRef target) {
    const auto *indexed =
        checked_value_ops<IndexedValueOps>(target, "open Bundle concrete");
    if (indexed->size == nullptr || indexed->element_at == nullptr ||
        indexed->element_binding == nullptr) {
      throw std::logic_error(
          "open Bundle concrete type does not provide indexed operations");
    }
    return *indexed;
  }

  [[nodiscard]] static std::size_t hash(const void *context,
                                        const void *memory) {
    const auto &self = entry(context);
    const auto *allocation = resolve_read(self, memory);
    if (allocation == nullptr) {
      throw std::logic_error("abstract Bundle '" +
                             std::string{self.declared->name()} +
                             "' has no concrete value to hash");
    }
    const auto active = owned_allocation_type(*allocation);
    return active.ops_ref().hash(owned_payload(*allocation));
  }

  [[nodiscard]] static bool equals(const void *context, const void *lhs,
                                   const void *rhs) noexcept {
    if (lhs == nullptr || rhs == nullptr) {
      return lhs == rhs;
    }
    const auto *left_raw = owned_allocation(lhs);
    const auto *right_raw = owned_allocation(rhs);
    if (left_raw == right_raw) {
      return true;
    }
    return fallback_on_exception(false, [&]() {
      const auto &self = entry(context);
      const auto *left =
          left_raw != nullptr ? left_raw : self.default_allocation();
      const auto *right =
          right_raw != nullptr ? right_raw : self.default_allocation();
      if (left == nullptr || right == nullptr) {
        return left == right;
      }
      if (left->record != right->record) {
        return false;
      }
      const auto type = owned_allocation_type(*left);
      return type.ops_ref().equals(owned_payload(*left), owned_payload(*right));
    });
  }

  [[nodiscard]] static std::partial_ordering
  compare(const void *context, const void *lhs, const void *rhs) noexcept {
    if (const auto order = value_ops_detail::null_order(lhs, rhs)) {
      return *order;
    }
    const auto *left_raw = owned_allocation(lhs);
    const auto *right_raw = owned_allocation(rhs);
    if (left_raw == right_raw) {
      return std::partial_ordering::equivalent;
    }
    return fallback_on_exception(std::partial_ordering::unordered, [&]() {
      const auto &self = entry(context);
      const auto *left =
          left_raw != nullptr ? left_raw : self.default_allocation();
      const auto *right =
          right_raw != nullptr ? right_raw : self.default_allocation();
      if (left == nullptr || right == nullptr) {
        if (left == right) {
          return std::partial_ordering::equivalent;
        }
        return left == nullptr ? std::partial_ordering::less
                               : std::partial_ordering::greater;
      }
      if (left->record != right->record) {
        return std::partial_ordering::unordered;
      }
      const auto type = owned_allocation_type(*left);
      return type.ops_ref().compare(owned_payload(*left),
                                    owned_payload(*right));
    });
  }

  [[nodiscard]] static std::string to_string(const void *context,
                                             const void *memory) {
    const auto &self = entry(context);
    const auto *allocation = resolve_read(self, memory);
    if (allocation == nullptr) {
      return "<unset " + std::string{self.declared->name()} + ">";
    }
    return owned_allocation_type(*allocation)
        .ops_ref()
        .to_string(owned_payload(*allocation));
  }

  [[nodiscard]] static bool accepts_source(const void *context,
                                           ValueTypeRef binding,
                                           ValueTypeRef source) noexcept {
    return fallback_on_exception(false, [&]() {
      const auto &self = entry(context);
      if (binding != self.binding || !source || source.schema() == nullptr) {
        return false;
      }
      if (source == self.binding) {
        return true;
      }
      return TypeRegistry::instance().value_is_a(source.schema(),
                                                 self.declared);
    });
  }

  template <bool Move>
  static void assign_from(const void *context, ValueTypeRef binding, void *dst,
                          ValueTypeRef source, const void *src) {
    const auto &self = entry(context);
    if (source == binding) {
      if constexpr (Move) {
        owned_move_assign(dst, const_cast<void *>(src), context);
      } else {
        owned_copy_assign(dst, src, context);
      }
      return;
    }
    const bool can_move = Move && source.ops_ref().can_begin_mutation();
    const auto actual_type = source.ops_ref().concrete_type(source, src);
    const void *actual_memory =
        can_move
            ? source.ops_ref().writable_concrete_memory(const_cast<void *>(src))
            : source.ops_ref().concrete_memory(src);
    if (!actual_type || actual_type.schema() == nullptr ||
        actual_memory == nullptr || actual_type.schema()->is_abstract_bundle() ||
        !TypeRegistry::instance().value_is_a(actual_type.schema(),
                                             self.declared)) {
      throw UnrepresentableValue(
          "open Bundle '" + std::string{self.declared->name()} +
          "' cannot represent source '" +
          std::string{actual_type && actual_type.schema() != nullptr
                          ? actual_type.schema()->name()
                          : "<invalid>"} +
          "'");
    }
    const auto target_type =
        ValuePlanFactory::instance().exact_scalar_type_for(
            actual_type.schema());
    auto *current = owned_allocation(dst);
    if (current != nullptr && current->record == target_type.record()) {
      if (can_move) {
        target_type.ops_ref().move_assign_from(
            target_type, owned_payload(*current), actual_type,
            const_cast<void *>(actual_memory));
      } else {
        target_type.ops_ref().copy_assign_from(
            target_type, owned_payload(*current), actual_type, actual_memory);
      }
      return;
    }
    auto *replacement = allocate_owned(target_type);
    auto cleanup = make_scope_exit(
        [&]() noexcept { destroy_owned_allocation(replacement); });
    if (can_move) {
      target_type.ops_ref().move_assign_from(
          target_type, owned_payload(*replacement), actual_type,
          const_cast<void *>(actual_memory));
    } else {
      target_type.ops_ref().copy_assign_from(
          target_type, owned_payload(*replacement), actual_type, actual_memory);
    }
    set_owned_allocation(dst, replacement);
    cleanup.release();
    destroy_owned_allocation(current);
  }

  static void copy_assign_from(const void *context, ValueTypeRef binding,
                               void *dst, ValueTypeRef source,
                               const void *src) {
    assign_from<false>(context, binding, dst, source, src);
  }

  static void move_assign_from(const void *context, ValueTypeRef binding,
                               void *dst, ValueTypeRef source, void *src) {
    assign_from<true>(context, binding, dst, source, src);
  }

  [[nodiscard]] static ValueTypeRef concrete_type(const void *context,
                                                  ValueTypeRef binding,
                                                  const void *memory) noexcept {
    return fallback_on_exception(binding, [&]() {
      const auto &self = entry(context);
      const auto *allocation = resolve_read(self, memory);
      return allocation != nullptr ? owned_allocation_type(*allocation)
                                   : binding;
    });
  }

  [[nodiscard]] static const void *
  concrete_memory(const void *context, const void *memory) noexcept {
    return fallback_on_exception(memory, [&]() {
      const auto &self = entry(context);
      const auto *allocation = resolve_read(self, memory);
      return allocation != nullptr ? owned_payload(*allocation) : memory;
    });
  }

  [[nodiscard]] static void *mutable_concrete_memory(const void *context,
                                                     void *memory) noexcept {
    return fallback_on_exception(static_cast<void *>(nullptr), [&]() {
      const auto &self = entry(context);
      auto *allocation = ensure_allocation(self, memory);
      return allocation != nullptr ? owned_payload(*allocation) : nullptr;
    });
  }

  [[nodiscard]] static void *writable_concrete_memory(const void *context,
                                                      void *memory) {
    const auto &self = entry(context);
    auto *allocation = ensure_allocation(self, memory);
    if (allocation == nullptr) {
      throw std::logic_error("abstract Bundle '" +
                             std::string{self.declared->name()} +
                             "' has no concrete payload to write");
    }
    return owned_payload(*allocation);
  }

  [[nodiscard]] static DynamicStorageMetrics
  dynamic_storage_metrics(const void *, const void *memory) noexcept {
    const auto *allocation = owned_allocation(memory);
    if (allocation == nullptr) {
      return {};
    }
    const auto type = owned_allocation_type(*allocation);
    const auto layout = owned_allocation_layout(type.checked_plan());
    DynamicStorageMetrics result{
        .live_bytes = layout.size,
        .reserved_bytes = layout.size,
    };
    result +=
        type.ops_ref().dynamic_storage_metrics(owned_payload(*allocation));
    return result;
  }

  [[nodiscard]] static std::size_t indexed_size(const void *context,
                                                const void *memory) noexcept {
    return fallback_on_exception(std::size_t{0}, [&]() {
      const auto &self = entry(context);
      if (memory == nullptr) {
        return self.declared->field_count;
      }
      const auto *allocation = resolve_read(self, memory);
      if (allocation == nullptr) {
        return self.declared->field_count;
      }
      const auto type = owned_allocation_type(*allocation);
      const auto &indexed = indexed_ops(type);
      return indexed.size(indexed.context, owned_payload(*allocation));
    });
  }

  [[nodiscard]] static const void *element_at(const void *context,
                                              const void *memory,
                                              std::size_t index) {
    const auto &self = entry(context);
    const auto *allocation = resolve_read(self, memory);
    if (allocation == nullptr) {
      return nullptr;
    }
    const auto type = owned_allocation_type(*allocation);
    const auto &indexed = indexed_ops(type);
    return indexed.element_at(indexed.context, owned_payload(*allocation),
                              index);
  }

  [[nodiscard]] static ValueTypeRef
  element_binding(const void *context, const void *memory,
                  std::size_t index) noexcept {
    return fallback_on_exception(ValueTypeRef{}, [&]() {
      const auto &self = entry(context);
      if (memory == nullptr) {
        if (index >= self.declared->field_count) {
          return ValueTypeRef{};
        }
        return ValuePlanFactory::instance().scalar_type_for(
            self.declared->fields[index].type);
      }
      const auto *allocation = resolve_read(self, memory);
      if (allocation == nullptr) {
        if (index >= self.declared->field_count) {
          return ValueTypeRef{};
        }
        return ValuePlanFactory::instance().scalar_type_for(
            self.declared->fields[index].type);
      }
      const auto type = owned_allocation_type(*allocation);
      const auto &indexed = indexed_ops(type);
      return indexed.element_binding(indexed.context,
                                     owned_payload(*allocation), index);
    });
  }

  [[nodiscard]] static void *
  mutable_element_at(const void *context, void *memory, std::size_t index) {
    const auto &self = entry(context);
    auto *allocation = ensure_allocation(self, memory);
    if (allocation == nullptr) {
      throw std::logic_error("abstract Bundle '" +
                             std::string{self.declared->name()} +
                             "' has no concrete value to mutate");
    }
    const auto type = owned_allocation_type(*allocation);
    const auto &indexed = indexed_ops(type);
    if (indexed.mutable_element_at != nullptr) {
      return indexed.mutable_element_at(indexed.context,
                                        owned_payload(*allocation), index);
    }
    return const_cast<void *>(
        indexed.element_at(indexed.context, owned_payload(*allocation), index));
  }

  static void clear_element(const void *context, void *memory,
                            std::size_t index) {
    const auto &self = entry(context);
    auto *allocation = ensure_allocation(self, memory);
    if (allocation == nullptr) {
      throw std::logic_error("abstract Bundle '" +
                             std::string{self.declared->name()} +
                             "' has no concrete value to mutate");
    }
    const auto type = owned_allocation_type(*allocation);
    const auto &indexed = indexed_ops(type);
    if (indexed.clear_element != nullptr) {
      indexed.clear_element(indexed.context, owned_payload(*allocation), index);
    }
  }

  [[nodiscard]] static ValueView
  range_projector(const void *context, const void *memory, std::size_t index) {
    return ValueView{element_binding(context, memory, index),
                     element_at(context, memory, index)};
  }

  [[nodiscard]] static ValueView mutable_range_projector(const void *context,
                                                         const void *memory,
                                                         std::size_t index) {
    return writable_element(ValueView{
        element_binding(context, memory, index),
        mutable_element_at(context, const_cast<void *>(memory), index)});
  }

  [[nodiscard]] static Range<ValueView> make_range(const void *context,
                                                   const void *memory) {
    return Range<ValueView>{
        .context = context,
        .memory = memory,
        .limit = indexed_size(context, memory),
        .predicate = nullptr,
        .projector = &range_projector,
    };
  }

  [[nodiscard]] static Range<ValueView> make_mutable_range(const void *context,
                                                           void *memory) {
    if (ensure_allocation(entry(context), memory) == nullptr) {
      throw std::logic_error("abstract Bundle '" +
                             std::string{entry(context).declared->name()} +
                             "' has no concrete value to mutate");
    }
    return Range<ValueView>{
        .context = context,
        .memory = memory,
        .limit = indexed_size(context, memory),
        .predicate = nullptr,
        .projector = &mutable_range_projector,
    };
  }
};

struct CompositeIndexedOpsEntry {
  CompositeIndexedContext context{};
  IndexedValueOps ops{};

  CompositeIndexedOpsEntry(const CompositeIndexedOpsEntry &other)
      : context{other.context}, ops{other.ops} {
    ops.context = &context;
  }

  CompositeIndexedOpsEntry(CompositeIndexedOpsEntry &&other) noexcept
      : context{std::move(other.context)}, ops{other.ops} {
    ops.context = &context;
  }

  CompositeIndexedOpsEntry(const ValueTypeMetaData &schema,
                           const MemoryUtils::StoragePlan &plan,
                           const std::vector<ValueTypeRef> &child_bindings) {
    const std::size_t validity_words =
        (schema.value_kind() == ValueTypeKind::Bundle ||
         schema.value_kind() == ValueTypeKind::Tuple ||
         schema.value_kind() == ValueTypeKind::Optional)
            ? bundle_validity_word_count(schema.field_count)
            : 0;
    const std::size_t validity_components = validity_words == 0 ? 0 : 1;
    if (!plan.is_composite() ||
        plan.component_count() != schema.field_count + validity_components) {
      throw std::logic_error("ValuePlanFactory: composite indexed ops require "
                             "matching composite plan");
    }

    if (child_bindings.size() != schema.field_count) {
      throw std::logic_error("ValuePlanFactory: composite binding count does "
                             "not match its schema");
    }
    context.child_bindings.reserve(schema.field_count);
    context.offsets.reserve(schema.field_count);
    const auto components = plan.components();
    for (std::size_t index = 0; index < schema.field_count; ++index) {
      const auto child_binding = child_bindings[index];
      if (child_binding == nullptr) {
        throw std::logic_error("ValuePlanFactory: composite field has no "
                               "resolvable indexed binding");
      }
      context.child_bindings.push_back(child_binding);
      context.offsets.push_back(components[index].offset);
    }

    context.schema = &schema;
    if (validity_components != 0) {
      // The hidden fixed-word validity component sits right
      // after the public fields (appended last at plan build).
      context.validity_offset = components[schema.field_count].offset;
      context.validity_word_count = validity_words;
    }

    ops = IndexedValueOps{
        {ValueOpsKind::Indexed, &context, true,
         schema.is_hashable() ? &composite_value_hash : nullptr,
         &composite_value_equals, &composite_value_compare,
         schema.value_kind() == ValueTypeKind::Optional
             ? &optional_value_to_string
             : &composite_value_to_string,
         // RFC 0050: an Optional is its payload or ``Null`` in Python.
         schema.is_optional()
             ? &python_ops_detail::forwarder<&PythonOps::Realized::optional_to_python>::call
             : &python_ops_detail::forwarder<&PythonOps::Realized::composite_to_python>::call,
         schema.is_optional()
             ? &python_ops_detail::forwarder<&PythonOps::Realized::optional_from_python>::call
             : &python_ops_detail::forwarder<&PythonOps::Realized::composite_from_python>::call
        },
        &composite_indexed_size,
        &composite_indexed_element_at,
        &composite_indexed_element_binding,
        &composite_indexed_make_range,
        &composite_indexed_make_mutable_range,
    };
    // Elements take their REPR in the user-facing spelling, so a string
    ops.mutable_element_at = &composite_indexed_mutable_element_at;
    ops.clear_element = &composite_indexed_clear_element;
    ops.accepts_source_impl = &composite_accepts_source;
    ops.copy_assign_from_impl = &composite_copy_assign_from;
    ops.move_assign_from_impl = &composite_move_assign_from;
    ops.dynamic_storage_metrics_impl = &composite_dynamic_storage_metrics;
  }

  CompositeIndexedOpsEntry(const ValueTypeMetaData &schema,
                           const MemoryUtils::StoragePlan &plan)
      : CompositeIndexedOpsEntry(schema, plan, [&]() {
          std::vector<ValueTypeRef> bindings;
          bindings.reserve(schema.field_count);
          for (std::size_t index = 0; index < schema.field_count; ++index) {
            bindings.push_back(ValuePlanFactory::instance().type_for(
                schema.fields[index].type));
          }
          return bindings;
        }()) {}
};

struct ArrayIndexedOpsEntry {
  ArrayIndexedContext context{};
  IndexedValueOps ops{};

  ArrayIndexedOpsEntry(const ArrayIndexedOpsEntry &other)
      : context{other.context}, ops{other.ops} {
    ops.context = &context;
  }

  ArrayIndexedOpsEntry(ArrayIndexedOpsEntry &&other) noexcept
      : context{other.context}, ops{other.ops} {
    ops.context = &context;
  }

  ArrayIndexedOpsEntry(const ValueTypeMetaData &schema,
                       const MemoryUtils::StoragePlan &plan)
      : ArrayIndexedOpsEntry(
            schema, plan,
            ValuePlanFactory::instance().type_for(schema.element_type)) {}

  ArrayIndexedOpsEntry(const ValueTypeMetaData &schema,
                       const MemoryUtils::StoragePlan &plan,
                       ValueTypeRef element_binding) {
    const MemoryUtils::StoragePlan *elements_plan = &plan;
    std::size_t size_offset = 0;
    std::size_t data_offset = 0;
    bool bounded = false;
    if (schema.is_shaped_array() && plan.is_tuple() &&
        plan.component_count() == 2) {
      data_offset = plan.component(0).offset;
      size_offset = plan.component(1).offset;
      elements_plan = plan.component(0).plan;
      bounded = true;
    }
    if (!elements_plan->is_array()) {
      throw std::logic_error(
          "ValuePlanFactory: array indexed ops require an array plan");
    }

    if (element_binding == nullptr) {
      throw std::logic_error(
          "ValuePlanFactory: fixed list element has no resolvable binding");
    }

    context = ArrayIndexedContext{
        .schema = &schema,
        .element_binding = element_binding,
        .capacity = elements_plan->array_count(),
        .stride = elements_plan->array_stride(),
        .size_offset = size_offset,
        .data_offset = data_offset,
        .bounded = bounded,
    };

    ops = IndexedValueOps{
        {ValueOpsKind::Indexed, &context, true,
         schema.is_hashable() ? &array_value_hash : nullptr,
         &array_value_equals, &array_value_compare, &array_value_to_string,
         schema.is_shaped_array() ? &python_ops_detail::forwarder<&PythonOps::Realized::array_to_numpy>::call
                                  : &python_ops_detail::forwarder<&PythonOps::Realized::array_to_python>::call,
         &python_ops_detail::forwarder<&PythonOps::Realized::array_from_python>::call
        },
        &array_indexed_size,
        &array_indexed_element_at,
        &array_indexed_element_binding,
        &array_indexed_make_range,
        &array_indexed_make_mutable_range,
    };
    ops.resize = bounded ? &array_indexed_resize : nullptr;
    ops.accepts_source_impl = &array_accepts_source;
    ops.copy_assign_from_impl = &array_copy_assign_from;
    ops.move_assign_from_impl = &array_move_assign_from;
    ops.dynamic_storage_metrics_impl = &array_dynamic_storage_metrics;
  }
};

[[nodiscard]] InternTable<const ValueTypeMetaData *, CompositeIndexedOpsEntry> &
composite_indexed_ops_cache() noexcept {
  static InternTable<const ValueTypeMetaData *, CompositeIndexedOpsEntry> cache;
  return cache;
}

[[nodiscard]] InternTable<const ValueTypeMetaData *, ArrayIndexedOpsEntry> &
array_indexed_ops_cache() noexcept {
  static InternTable<const ValueTypeMetaData *, ArrayIndexedOpsEntry> cache;
  return cache;
}

// Entries are address-published (interned TypeRecords point at their ops),
// so the table stores stable unique_ptr pointees.
[[nodiscard]] InternTable<const ValueTypeMetaData *,
                          std::unique_ptr<OwnedValueEntry>> &
owned_value_cache() noexcept {
  static InternTable<const ValueTypeMetaData *,
                     std::unique_ptr<OwnedValueEntry>>
      cache;
  return cache;
}

[[nodiscard]] InternTable<const ValueTypeMetaData *,
                          std::unique_ptr<SharedValueEntry>> &
shared_value_cache() noexcept {
  static InternTable<const ValueTypeMetaData *,
                     std::unique_ptr<SharedValueEntry>>
      cache;
  return cache;
}

[[nodiscard]] InternTable<const ValueTypeMetaData *,
                          std::unique_ptr<OwnedValueEntry>> &
scalar_owned_value_cache() noexcept {
  static InternTable<const ValueTypeMetaData *,
                     std::unique_ptr<OwnedValueEntry>>
      cache;
  return cache;
}

[[nodiscard]] InternTable<const ValueTypeMetaData *,
                          std::unique_ptr<SharedValueEntry>> &
scalar_shared_value_cache() noexcept {
  static InternTable<const ValueTypeMetaData *,
                     std::unique_ptr<SharedValueEntry>>
      cache;
  return cache;
}

struct OpenBundleCache {
  TypeSystemMutex mutex{};
  std::unordered_map<const ValueTypeMetaData *, OpenBundleEntry *> index{};
  std::vector<std::unique_ptr<OpenBundleEntry>> entries{};

  [[nodiscard]] const OpenBundleEntry &get(const ValueTypeMetaData &schema) {
    std::lock_guard lock(mutex);
    if (const auto it = index.find(&schema); it != index.end()) {
      return *it->second;
    }
    auto created = std::make_unique<OpenBundleEntry>(schema);
    auto *raw = created.get();
    entries.push_back(std::move(created));
    index.emplace(&schema, raw);
    return *raw;
  }

  void clear_defaults() noexcept {
    std::lock_guard lock(mutex);
    for (auto &entry : entries) {
      entry->clear_default();
    }
  }

  void clear() noexcept {
    std::lock_guard lock(mutex);
    index.clear();
    entries.clear();
  }
};

[[nodiscard]] OpenBundleCache &open_bundle_cache() noexcept {
  static OpenBundleCache cache;
  return cache;
}

[[nodiscard]] const OwnedValueEntry &
owned_value_entry(const ValueTypeMetaData &schema) {
  // intern_serialized: the entry ctor interns a TypeRecord pointing at
  // itself, so a racing loser must never be constructed and destroyed.
  return *owned_value_cache().intern_serialized(
      &schema, [&] { return std::make_unique<OwnedValueEntry>(schema); });
}

[[nodiscard]] const SharedValueEntry &
shared_value_entry(const ValueTypeMetaData &schema) {
  return *shared_value_cache().intern_serialized(
      &schema, [&] { return std::make_unique<SharedValueEntry>(schema); });
}

[[nodiscard]] const OwnedValueEntry &
scalar_owned_value_entry(const ValueTypeMetaData &schema) {
  return *scalar_owned_value_cache().intern_serialized(
      &schema,
      [&] { return std::make_unique<OwnedValueEntry>(schema, true); });
}

[[nodiscard]] const SharedValueEntry &
scalar_shared_value_entry(const ValueTypeMetaData &schema) {
  return *scalar_shared_value_cache().intern_serialized(
      &schema,
      [&] { return std::make_unique<SharedValueEntry>(schema, true); });
}

[[nodiscard]] const OpenBundleEntry &
open_bundle_entry(const ValueTypeMetaData &schema) {
  return open_bundle_cache().get(schema);
}

struct RealizedCompositeKey {
  const ValueTypeMetaData *schema{nullptr};
  std::vector<ValueTypeRef> fields{};
  bool operator==(const RealizedCompositeKey &) const noexcept = default;
};

struct RealizedCompositeKeyHash {
  [[nodiscard]] std::size_t
  operator()(const RealizedCompositeKey &key) const noexcept {
    std::size_t seed = std::hash<const ValueTypeMetaData *>{}(key.schema);
    for (const auto field : key.fields) {
      seed = combine_hash(seed, std::hash<ValueTypeRef>{}(field));
    }
    return seed;
  }
};

[[nodiscard]] const MemoryUtils::StoragePlan &
realized_composite_plan(const ValueTypeMetaData &schema,
                        const std::vector<ValueTypeRef> &fields) {
  const std::size_t validity_words =
      bundle_validity_word_count(schema.field_count);
  if (schema.value_kind() == ValueTypeKind::Bundle) {
    auto builder = MemoryUtils::named_tuple();
    builder.reserve(fields.size() + (validity_words == 0 ? 0 : 1));
    for (std::size_t index = 0; index < fields.size(); ++index) {
      builder.add_field(
          schema.fields[index].name != nullptr ? schema.fields[index].name : "",
          fields[index].checked_plan());
    }
    if (validity_words != 0) {
      builder.add_hidden_plan(bundle_validity_plan(schema.field_count));
    }
    return builder.build();
  }

  auto builder = MemoryUtils::tuple();
  builder.reserve(fields.size() + (validity_words == 0 ? 0 : 1));
  for (const auto field : fields) {
    builder.add_plan(field.checked_plan());
  }
  if (validity_words != 0) {
    builder.add_hidden_plan(bundle_validity_plan(schema.field_count));
  }
  return builder.build();
}

struct RealizedCompositeEntry {
  const MemoryUtils::StoragePlan *plan{nullptr};
  CompositeIndexedOpsEntry ops;
  ValueTypeRef binding{};

  RealizedCompositeEntry(const ValueTypeMetaData &schema,
                         const std::vector<ValueTypeRef> &fields)
      : plan{&realized_composite_plan(schema, fields)},
        ops{schema, *plan, fields} {
    const auto &debug = intern_fixed_composite_debug_descriptor(schema, *plan, fields, &ops);
    binding = intern_value_type(schema, *plan, ops.ops, &debug);
  }
};

// Entries are address-published (interned TypeRecords point at their ops),
// so the table stores stable unique_ptr pointees.
struct RealizedCompositeCache {
  InternTable<RealizedCompositeKey, std::unique_ptr<RealizedCompositeEntry>,
              RealizedCompositeKeyHash>
      table{};

  [[nodiscard]] ValueTypeRef get(const ValueTypeMetaData &schema,
                                 std::vector<ValueTypeRef> fields) {
    RealizedCompositeKey key{&schema, std::move(fields)};
    // intern_serialized: the entry ctor interns a TypeRecord pointing at
    // itself, so a racing loser must never be constructed and destroyed.
    return table
        .intern_serialized(key,
                           [&] {
                             return std::make_unique<RealizedCompositeEntry>(
                                 schema, key.fields);
                           })
        ->binding;
  }

  void clear() noexcept { table.clear(); }
};

[[nodiscard]] RealizedCompositeCache &realized_composite_cache() noexcept {
  static RealizedCompositeCache cache;
  return cache;
}

struct RealizedFixedListKey {
  const ValueTypeMetaData *schema{nullptr};
  ValueTypeRef element{};
  bool operator==(const RealizedFixedListKey &) const noexcept = default;
};

struct RealizedFixedListKeyHash {
  [[nodiscard]] std::size_t
  operator()(const RealizedFixedListKey &key) const noexcept {
    return combine_hash(std::hash<const ValueTypeMetaData *>{}(key.schema),
                        std::hash<ValueTypeRef>{}(key.element));
  }
};

[[nodiscard]] const MemoryUtils::StoragePlan &
realized_fixed_list_plan(const ValueTypeMetaData &schema,
                         ValueTypeRef element) {
  const auto &elements =
      MemoryUtils::array_plan(element.checked_plan(), schema.fixed_size);
  if (!schema.is_shaped_array()) {
    return elements;
  }
  auto builder = MemoryUtils::tuple();
  builder.reserve(2);
  builder.add_plan(elements);
  builder.add_type<std::size_t>();
  return builder.build();
}

struct RealizedFixedListEntry {
  const MemoryUtils::StoragePlan *plan{nullptr};
  ArrayIndexedOpsEntry ops;
  ValueTypeRef binding{};

  RealizedFixedListEntry(const ValueTypeMetaData &schema, ValueTypeRef element)
      : plan{&realized_fixed_list_plan(schema, element)},
        ops{schema, *plan, element} {
    if (schema.is_nullable()) {
      binding = intern_value_type(schema, *plan, ops.ops);
      return;
    }
    const auto *elements_plan = plan;
    std::size_t size_offset = 0;
    std::size_t data_offset = 0;
    DebugDynamicFlags flags = DebugDynamicFlags::SizeIsConstant;
    if (schema.is_shaped_array()) {
      data_offset = plan->component(0).offset;
      size_offset = plan->component(1).offset;
      elements_plan = plan->component(0).plan;
      flags = DebugDynamicFlags::None;
    }
    const auto &debug = intern_dynamic_debug_descriptor(
        schema.header, *plan, DebugLayoutKind::Sequence, nullptr,
        element.record(),
        DebugDynamicLayout{
            .magic = DEBUG_DYNAMIC_LAYOUT_MAGIC,
            .abi_version = DEBUG_DYNAMIC_LAYOUT_ABI_VERSION,
            .kind = DebugDynamicKind::Contiguous,
            .flags = flags,
            .size_offset = size_offset,
            .size_constant = schema.fixed_size,
            .data_offset = data_offset,
            .stride = elements_plan->array_stride(),
        }, &ops);
    binding = intern_value_type(schema, *plan, ops.ops, &debug);
  }
};

struct RealizedFixedListCache {
  InternTable<RealizedFixedListKey, std::unique_ptr<RealizedFixedListEntry>,
              RealizedFixedListKeyHash>
      table{};

  [[nodiscard]] ValueTypeRef get(const ValueTypeMetaData &schema,
                                 ValueTypeRef element) {
    RealizedFixedListKey key{&schema, element};
    return table
        .intern_serialized(
            key, [&] {
              return std::make_unique<RealizedFixedListEntry>(schema, element);
            })
        ->binding;
  }

  void clear() noexcept { table.clear(); }
};

[[nodiscard]] RealizedFixedListCache &realized_fixed_list_cache() noexcept {
  static RealizedFixedListCache cache;
  return cache;
}

[[nodiscard]] const IndexedValueOps &
composite_indexed_ops(const ValueTypeMetaData &schema,
                      const MemoryUtils::StoragePlan &plan) {
  return composite_indexed_ops_cache().emplace(&schema, schema, plan).ops;
}

[[nodiscard]] const IndexedValueOps &
array_indexed_ops(const ValueTypeMetaData &schema,
                  const MemoryUtils::StoragePlan &plan) {
  return array_indexed_ops_cache().emplace(&schema, schema, plan).ops;
}

void clear_structured_indexed_ops() noexcept {
  composite_indexed_ops_cache().clear();
  array_indexed_ops_cache().clear();
  owned_value_cache().clear();
  shared_value_cache().clear();
  scalar_owned_value_cache().clear();
  scalar_shared_value_cache().clear();
  open_bundle_cache().clear();
  realized_composite_cache().clear();
  realized_fixed_list_cache().clear();
}

} // namespace

ValuePlanFactory &ValuePlanFactory::instance() {
  // Immortal (see OperatorRegistry::instance): interned plans/bindings
  // must outlive every Value destructor, including static-teardown ones.
  static ValuePlanFactory *factory = new ValuePlanFactory();
  return *factory;
}

void ValuePlanFactory::register_atomic(const ValueTypeMetaData *schema,
                                       const MemoryUtils::StoragePlan *plan,
                                       const ValueOps *ops) {
  const DebugDescriptor *existing =
      schema != nullptr && plan != nullptr
          ? find_value_debug_descriptor(*schema, *plan)
          : nullptr;
  register_atomic(schema, plan, ops,
                  existing != nullptr ? existing->atomic_kind
                                      : DebugAtomicKind::Opaque);
}

void ValuePlanFactory::register_atomic(const ValueTypeMetaData *schema,
                                       const MemoryUtils::StoragePlan *plan,
                                       const ValueOps *ops,
                                       DebugAtomicKind atomic_kind) {
  if (schema == nullptr || plan == nullptr || ops == nullptr) {
    return;
  }
  const auto &debug =
      intern_atomic_debug_descriptor(*schema, *plan, atomic_kind);
  const ValueTypeRef type = intern_value_type(*schema, *plan, *ops, &debug);

  std::lock_guard lock(mutex_);
  if (const auto it = cache_.find(schema); it != cache_.end()) {
    if (it->second == plan) {
      const auto type_it = type_cache_.find(schema);
      if (type_it != type_cache_.end() && type_it->second == type)
        return;
      throw std::logic_error("ValuePlanFactory: atomic schema already "
                             "registered with a different type");
    }
    throw std::logic_error(
        std::string{"ValuePlanFactory: atomic schema already registered with a "
                    "different plan: "} +
        (schema->header.label ? schema->header.label : "?"));
  }
  cache_.emplace(schema, plan);
  type_cache_.emplace(schema, type);
}

void ValuePlanFactory::register_type(ValueTypeRef type) {
  if (!type.valid()) {
    return;
  }
  const auto *schema = type.schema();
  if (schema != nullptr && schema->try_value_kind() == ValueTypeKind::Bundle) {
    const auto *indexed = try_value_ops<IndexedValueOps>(type);
    if (indexed == nullptr || indexed->size == nullptr ||
        indexed->element_at == nullptr || indexed->element_binding == nullptr ||
        indexed->make_range == nullptr) {
      throw std::invalid_argument(
          "ValuePlanFactory: Bundle binding must expose complete read-only "
          "IndexedValueOps");
    }
    if (indexed->size(indexed->context, nullptr) != schema->field_count) {
      throw std::invalid_argument(
          "ValuePlanFactory: Bundle binding field count does not match its "
          "schema");
    }
    for (std::size_t index = 0; index < schema->field_count; ++index) {
      const auto field =
          indexed->element_binding(indexed->context, nullptr, index);
      if (!field || field.schema() != schema->fields[index].type) {
        throw std::invalid_argument(
            "ValuePlanFactory: Bundle binding field schema does not match "
            "its declared schema");
      }
    }
    if (!type.checked_plan().is_composite() &&
        (type.ops_ref().accepts_source_impl == nullptr ||
         (type.ops_ref().copy_assign_from_impl == nullptr &&
          type.ops_ref().move_assign_from_impl == nullptr))) {
      throw std::invalid_argument(
          "ValuePlanFactory: non-composite Bundle binding must support "
          "erased assignment");
    }
  }

  std::lock_guard lock(mutex_);
  if (const auto it = type_cache_.find(schema); it != type_cache_.end()) {
    if (it->second == type) {
      return;
    }
    throw std::logic_error(
        "ValuePlanFactory: schema already registered with a different type");
  }

  if (const auto it = cache_.find(schema); it != cache_.end()) {
    if (it->second != type.plan()) {
      throw std::logic_error(
          "ValuePlanFactory: schema already registered with a different plan");
    }
  } else {
    cache_.emplace(schema, type.plan());
  }

  type_cache_.emplace(schema, type);
}

const MemoryUtils::StoragePlan *
ValuePlanFactory::plan_for(const ValueTypeMetaData *schema) {
  if (schema == nullptr) {
    return nullptr;
  }

  {
    std::lock_guard lock(mutex_);
    if (const auto it = cache_.find(schema); it != cache_.end()) {
      return it->second;
    }
  }

  return synthesise(schema);
}

const MemoryUtils::StoragePlan *
ValuePlanFactory::find(const ValueTypeMetaData *schema) const {
  if (schema == nullptr) {
    return nullptr;
  }

  std::lock_guard lock(mutex_);
  const auto it = cache_.find(schema);
  return it == cache_.end() ? nullptr : it->second;
}

ValueTypeRef ValuePlanFactory::type_for(const ValueTypeMetaData *schema) {
  if (schema == nullptr) {
    return {};
  }

  {
    std::lock_guard lock(mutex_);
    if (const auto it = type_cache_.find(schema); it != type_cache_.end()) {
      return it->second;
    }
  }

  return synthesise_type(schema);
}

ValueTypeRef ValuePlanFactory::scalar_type_for(const ValueTypeMetaData *schema) {
  if (schema == nullptr) {
    return {};
  }

  {
    std::lock_guard lock(mutex_);
    if (const auto it = scalar_type_cache_.find(schema);
        it != scalar_type_cache_.end()) {
      return it->second;
    }
  }

  return synthesise_scalar_type(schema);
}

ValueTypeRef
ValuePlanFactory::exact_scalar_type_for(const ValueTypeMetaData *schema) {
  if (schema == nullptr) {
    return {};
  }

  {
    std::lock_guard lock(mutex_);
    if (const auto it = exact_scalar_type_cache_.find(schema);
        it != exact_scalar_type_cache_.end()) {
      return it->second;
    }
  }

  return synthesise_exact_scalar_type(schema);
}

ValueStorageSelection
ValuePlanFactory::storage_for(ValueTypeRef native_binding,
                              ValueStorageVariant requested) {
  if (!native_binding) {
    throw std::invalid_argument(
        "ValuePlanFactory::storage_for requires a native value binding");
  }
  ValueStorageSelection native{
      .effective = ValueStorageVariant::Native,
      .value_binding = native_binding,
      .storage_plan = native_binding.plan(),
  };
  // The Python half of the policy is the bridge's registered provider; with
  // none registered, every Python-aware request downgrades to Native.
  const PythonStorageProvider *provider = python_storage_provider();
  if (requested == ValueStorageVariant::Native || provider == nullptr) {
    return native;
  }
  const auto *schema = native_binding.schema();
  if (requested == ValueStorageVariant::PythonOnly) {
    if (const auto python_binding =
            provider->bundle_storage_binding(native_binding);
        python_binding) {
      return ValueStorageSelection{
          .effective = ValueStorageVariant::PythonOnly,
          .value_binding = python_binding,
          .storage_plan = python_binding.plan(),
      };
    }
    if (!provider->cache_beneficial(native_binding) ||
        provider->python_bundle_schema(schema)) {
      return native;
    }
    const auto retained = provider->retained_binding_for(schema);
    return ValueStorageSelection{
        .effective = ValueStorageVariant::PythonOnly,
        .value_binding = retained,
        .storage_plan = retained.plan(),
        .value_offset = 0,
        .python_value_offset = 0,
    };
  }
  if (!provider->cache_beneficial(native_binding)) {
    return native;
  }
  auto builder = MemoryUtils::named_tuple();
  builder.reserve(2);
  builder.add_field("native", native_binding.checked_plan());
  builder.add_field("python", *provider->python_holder_plan());
  const auto &plan = builder.build();
  return ValueStorageSelection{
      .effective = ValueStorageVariant::NativeWithPythonCache,
      .value_binding = native_binding,
      .storage_plan = &plan,
      .value_offset = plan.component("native").offset,
      .python_value_offset = plan.component("python").offset,
  };
}

namespace {
const ValuePlanFactory::PythonStorageProvider *&python_storage_provider_slot() noexcept {
  static const ValuePlanFactory::PythonStorageProvider *provider = nullptr;
  return provider;
}
} // namespace

void ValuePlanFactory::set_python_storage_provider(
    const PythonStorageProvider *provider) noexcept {
  python_storage_provider_slot() = provider;
}

const ValuePlanFactory::PythonStorageProvider *
ValuePlanFactory::python_storage_provider() noexcept {
  return python_storage_provider_slot();
}

ValueTypeRef
ValuePlanFactory::find_type(const ValueTypeMetaData *schema) const {
  if (schema == nullptr) {
    return {};
  }

  std::lock_guard lock(mutex_);
  const auto it = type_cache_.find(schema);
  return it == type_cache_.end() ? ValueTypeRef{} : it->second;
}

ValueTypeRef ValuePlanFactory::realized_composite_type_for(
    const ValueTypeMetaData *schema,
    std::span<const ValueTypeRef> field_bindings) {
  if (schema == nullptr ||
      (schema->value_kind() != ValueTypeKind::Tuple &&
       schema->value_kind() != ValueTypeKind::Bundle &&
       schema->value_kind() != ValueTypeKind::Optional) ||
      schema->is_indirect()) {
    throw std::invalid_argument("realized_composite_type_for requires a "
                                "direct Tuple, Bundle or Optional schema");
  }
  if (field_bindings.size() != schema->field_count) {
    throw std::invalid_argument(
        "realized_composite_type_for field count does not match its schema");
  }
  std::vector<ValueTypeRef> fields{field_bindings.begin(),
                                   field_bindings.end()};
  for (std::size_t index = 0; index < fields.size(); ++index) {
    const auto *field_schema = fields[index] ? fields[index].schema() : nullptr;
    const auto *declared = schema->fields[index].type;
    const bool cycle_owner = field_schema != nullptr &&
                             field_schema->is_owned() &&
                             field_schema->element_type == declared;
    if (field_schema != declared && !cycle_owner) {
      throw std::invalid_argument(
          "realized_composite_type_for received an incompatible field binding");
    }
  }
  return realized_composite_cache().get(*schema, std::move(fields));
}

ValueTypeRef ValuePlanFactory::realized_fixed_list_type_for(
    const ValueTypeMetaData *schema, ValueTypeRef element_binding) {
  if (schema == nullptr || schema->value_kind() != ValueTypeKind::List ||
      !schema->is_fixed_size()) {
    throw std::invalid_argument(
        "realized_fixed_list_type_for requires a fixed List schema");
  }
  if (!element_binding || element_binding.schema() != schema->element_type) {
    throw std::invalid_argument(
        "realized_fixed_list_type_for received an incompatible element binding");
  }
  return realized_fixed_list_cache().get(*schema, element_binding);
}

ValueTypeRef ValuePlanFactory::projected_composite_type_for(
    const ValueTypeMetaData *schema,
    std::span<const ValueTypeRef> field_bindings) {
  if (schema == nullptr || (schema->value_kind() != ValueTypeKind::Tuple &&
                            schema->value_kind() != ValueTypeKind::Bundle &&
                            schema->value_kind() != ValueTypeKind::Optional)) {
    throw std::invalid_argument(
        "projected_composite_type_for requires a Tuple, Bundle or Optional schema");
  }
  if (field_bindings.size() != schema->field_count) {
    throw std::invalid_argument(
        "projected_composite_type_for field count does not match its schema");
  }
  std::vector<ValueTypeRef> fields{field_bindings.begin(),
                                   field_bindings.end()};
  for (std::size_t index = 0; index < fields.size(); ++index) {
    const auto *field_schema = fields[index] ? fields[index].schema() : nullptr;
    const auto *declared = schema->fields[index].type;
    const bool cycle_owner = field_schema != nullptr &&
                             field_schema->is_owned() &&
                             field_schema->element_type == declared;
    if (field_schema != declared && !cycle_owner) {
      throw std::invalid_argument(
          "projected_composite_type_for received an incompatible field "
          "binding");
    }
  }
  return realized_composite_cache().get(*schema, std::move(fields));
}

void ValuePlanFactory::clear_cached_defaults() noexcept {
  open_bundle_cache().clear_defaults();
}

void ValuePlanFactory::reset() noexcept {
  std::lock_guard lock(mutex_);
  cache_.clear();
  type_cache_.clear();
  scalar_type_cache_.clear();
  exact_scalar_type_cache_.clear();
  clear_structured_indexed_ops();
  clear_value_debug_descriptors();
  if (const PythonStorageProvider *provider = python_storage_provider()) {
    provider->clear_retained_bindings();
  }
}

const MemoryUtils::StoragePlan *
ValuePlanFactory::synthesise(const ValueTypeMetaData *schema) {
  if (schema->is_owned()) {
    const auto *plan = &owned_value_entry(*schema).plan;
    std::lock_guard lock(mutex_);
    const auto [it, _] = cache_.emplace(schema, plan);
    return it->second;
  }
  if (schema->is_shared()) {
    const auto *plan = &shared_value_entry(*schema).plan;
    std::lock_guard lock(mutex_);
    const auto [it, _] = cache_.emplace(schema, plan);
    return it->second;
  }

  // Every storage category needs its own plan: the layout is one pointer and
  // the lifecycle ops differ per category.  Falling through to the value_kind
  // switch below would synthesise a FLAT plan for a one-pointer carrier -- a
  // silently wrong layout rather than an error -- so an unhandled category
  // stops here.  Unreachable while Owned and Shared are the only two.
  if (schema->is_indirect()) {
    throw std::logic_error(
        "ValuePlanFactory: unhandled storage category for schema '" +
        std::string{schema->name()} +
        "'; a new storage category needs its own plan entry");
  }

  const MemoryUtils::StoragePlan *plan = nullptr;

  switch (schema->value_kind()) {
  case ValueTypeKind::Atomic:
    throw std::logic_error(
        "ValuePlanFactory: atomic schema has no canonical plan; register it "
        "via register_atomic "
        "(typically through TypeRegistry::register_scalar<T>)");

  // An Optional (RFC 0050) is stored as a composite of one field: its
  // payload, and the validity word that says whether one is held. The
  // payload's storage is live whether one is held or not, so it is
  // default-constructed with the value: a payload that has no default
  // constructor is refused here, by name, and not where a value of it is
  // first made.
  case ValueTypeKind::Optional: {
    const MemoryUtils::StoragePlan *payload_plan =
        plan_for(schema->element_type);
    if (payload_plan == nullptr) {
      throw std::logic_error(
          "ValuePlanFactory: optional payload has no resolvable plan");
    }
    if (!payload_plan->can_default_construct()) {
      throw std::invalid_argument(
          "ValuePlanFactory: " + std::string{schema->name()} +
          " requires a payload that is default-constructible: its storage "
          "is live while the value holds nothing");
    }
    [[fallthrough]];
  }
  case ValueTypeKind::Tuple: {
    auto builder = MemoryUtils::tuple();
    const std::size_t validity_words =
        bundle_validity_word_count(schema->field_count);
    builder.reserve(schema->field_count + (validity_words == 0 ? 0 : 1));
    for (size_t index = 0; index < schema->field_count; ++index) {
      const ValueTypeMetaData *field_type = schema->fields[index].type;
      const MemoryUtils::StoragePlan *field_plan = plan_for(field_type);
      if (field_plan == nullptr) {
        throw std::logic_error(
            "ValuePlanFactory: tuple field has no resolvable plan");
      }
      builder.add_plan(*field_plan);
    }
    if (validity_words != 0) {
      // Fixed tuples carry the same hidden field-validity words
      // as bundles so a partial tuple (relaxed combine) reads
      // its unset slots as None. Appended last: field i stays
      // component i.
      builder.add_hidden_plan(bundle_validity_plan(schema->field_count));
    }
    plan = &builder.build();
    break;
  }

  case ValueTypeKind::Bundle: {
    auto builder = MemoryUtils::named_tuple();
    const std::size_t validity_words =
        bundle_validity_word_count(schema->field_count);
    builder.reserve(schema->field_count + (validity_words == 0 ? 0 : 1));
    for (size_t index = 0; index < schema->field_count; ++index) {
      const ValueFieldMetaData &field = schema->fields[index];
      const MemoryUtils::StoragePlan *field_plan = plan_for(field.type);
      if (field_plan == nullptr) {
        throw std::logic_error(
            "ValuePlanFactory: bundle field has no resolvable plan");
      }
      builder.add_field(field.name != nullptr ? field.name : "", *field_plan);
    }
    if (validity_words != 0) {
      // Hidden trailing validity words (design record: Bundle
      // field validity, core_concepts.rst): one bit per field,
      // default-zero. Appended LAST so field i remains
      // component i; the component is intentionally unnamed.
      builder.add_hidden_plan(bundle_validity_plan(schema->field_count));
    }
    plan = &builder.build();
    break;
  }

  case ValueTypeKind::List: {
    if (!schema->is_fixed_size()) {
      plan = type_for(schema).plan();
      break;
    }
    const MemoryUtils::StoragePlan *element_plan =
        plan_for(schema->element_type);
    if (element_plan == nullptr) {
      throw std::logic_error(
          "ValuePlanFactory: fixed list has no element plan");
    }
    const auto &elements =
        MemoryUtils::array_plan(*element_plan, schema->fixed_size);
    if (schema->is_shaped_array()) {
      auto builder = MemoryUtils::tuple();
      builder.reserve(2);
      builder.add_plan(elements);
      builder.add_type<std::size_t>();
      plan = &builder.build();
    } else {
      plan = &elements;
    }
    break;
  }

  case ValueTypeKind::Set:
  case ValueTypeKind::Map:
  case ValueTypeKind::CyclicBuffer:
  case ValueTypeKind::Queue:
  case ValueTypeKind::Any: {
    plan = type_for(schema).plan();
    break;
  }
  }

  if (plan == nullptr) {
    throw std::logic_error("ValuePlanFactory: unhandled ValueTypeKind");
  }

  std::lock_guard lock(mutex_);
  const auto it = cache_.find(schema);
  if (it != cache_.end()) {
    return it->second;
  }
  cache_.emplace(schema, plan);
  return plan;
}

ValueTypeRef
ValuePlanFactory::synthesise_type(const ValueTypeMetaData *schema) {
  if (schema->is_owned()) {
    const auto type = owned_value_entry(*schema).binding;
    std::lock_guard lock(mutex_);
    const auto [it, _] = type_cache_.emplace(schema, type);
    cache_.try_emplace(schema, type.plan());
    return it->second;
  }
  if (schema->is_shared()) {
    const auto type = shared_value_entry(*schema).binding;
    std::lock_guard lock(mutex_);
    const auto [it, _] = type_cache_.emplace(schema, type);
    cache_.try_emplace(schema, type.plan());
    return it->second;
  }
  // See synthesise(): an unhandled storage category must not fall through to
  // the value_kind switch and be given a flat binding.
  if (schema->is_indirect()) {
    throw std::logic_error(
        "ValuePlanFactory: unhandled storage category for schema '" +
        std::string{schema->name()} +
        "'; a new storage category needs its own plan entry");
  }

  ValueTypeRef type{};

  switch (schema->value_kind()) {
  case ValueTypeKind::Atomic:
    throw std::logic_error(
        "ValuePlanFactory: atomic schema has no canonical binding; register it "
        "via TypeRegistry::register_scalar<T>");

  case ValueTypeKind::Tuple:
  case ValueTypeKind::Bundle:
  case ValueTypeKind::Optional: {
    for (size_t index = 0; index < schema->field_count; ++index) {
      if (!type_for(schema->fields[index].type)) {
        throw std::logic_error(
            "ValuePlanFactory: composite field has no resolvable binding");
      }
    }
    const MemoryUtils::StoragePlan *plan = plan_for(schema);
    if (plan == nullptr) {
      throw std::logic_error(
          "ValuePlanFactory: composite has no resolvable plan");
    }
    const auto &debug = intern_fixed_composite_debug_descriptor(*schema, *plan);
    type = intern_value_type(*schema, *plan,
                             composite_indexed_ops(*schema, *plan), &debug);
    break;
  }

  case ValueTypeKind::List: {
    const ValueTypeRef element_type = type_for(schema->element_type);
    if (!element_type) {
      throw std::logic_error(
          "ValuePlanFactory: list element has no resolvable binding");
    }
    if (!schema->is_fixed_size()) {
      type = schema->is_mutable() ? mutable_list_type(element_type)
                                  : compact_list_type(element_type, *schema);
    } else {
      const MemoryUtils::StoragePlan *plan = plan_for(schema);
      if (plan == nullptr) {
        throw std::logic_error(
            "ValuePlanFactory: fixed list has no resolvable plan");
      }
      if (schema->is_nullable()) {
        type = intern_value_type(*schema, *plan,
                                 array_indexed_ops(*schema, *plan));
        break;
      }
      const auto *elements_plan = plan;
      std::size_t size_offset = 0;
      std::size_t data_offset = 0;
      DebugDynamicFlags flags = DebugDynamicFlags::SizeIsConstant;
      if (schema->is_shaped_array()) {
        data_offset = plan->component(0).offset;
        size_offset = plan->component(1).offset;
        elements_plan = plan->component(0).plan;
        flags = DebugDynamicFlags::None;
      }
      const auto &debug = intern_dynamic_debug_descriptor(
          schema->header, *plan, DebugLayoutKind::Sequence, nullptr,
          element_type.record(),
          DebugDynamicLayout{
              .magic = DEBUG_DYNAMIC_LAYOUT_MAGIC,
              .abi_version = DEBUG_DYNAMIC_LAYOUT_ABI_VERSION,
              .kind = DebugDynamicKind::Contiguous,
              .flags = flags,
              .size_offset = size_offset,
              .size_constant = schema->fixed_size,
              .data_offset = data_offset,
              .stride = elements_plan->array_stride(),
          });
      type = intern_value_type(*schema, *plan,
                               array_indexed_ops(*schema, *plan), &debug);
    }
    break;
  }

  case ValueTypeKind::Set: {
    const ValueTypeRef element_type = type_for(schema->element_type);
    if (!element_type) {
      throw std::logic_error(
          "ValuePlanFactory: set element has no resolvable binding");
    }
    type = schema->is_mutable() ? mutable_set_type(element_type)
                                : compact_set_type(element_type);
    break;
  }

  case ValueTypeKind::Map: {
    const ValueTypeRef key_type = type_for(schema->key_type);
    const ValueTypeRef value_type = type_for(schema->element_type);
    if (!key_type || !value_type) {
      throw std::logic_error(
          "ValuePlanFactory: map key/value has no resolvable binding");
    }
    type = schema->is_mutable() ? mutable_map_type(key_type, value_type)
                                : compact_map_type(key_type, value_type);
    break;
  }

  case ValueTypeKind::CyclicBuffer: {
    const ValueTypeRef element_type = type_for(schema->element_type);
    if (!element_type) {
      throw std::logic_error(
          "ValuePlanFactory: cyclic buffer element has no resolvable binding");
    }
    type = compact_cyclic_buffer_type(element_type, schema->fixed_size);
    break;
  }

  case ValueTypeKind::Queue: {
    const ValueTypeRef element_type = type_for(schema->element_type);
    if (!element_type) {
      throw std::logic_error(
          "ValuePlanFactory: queue element has no resolvable binding");
    }
    type = compact_queue_type(element_type, schema->fixed_size);
    break;
  }

  case ValueTypeKind::Any:
    type = any_type(*schema); // JSON keeps its identity
    break;
  }

  if (!type) {
    throw std::logic_error(
        "ValuePlanFactory: unhandled ValueTypeKind while synthesising binding");
  }

  std::lock_guard lock(mutex_);
  const auto it = type_cache_.find(schema);
  if (it != type_cache_.end()) {
    return it->second;
  }

  if (const auto plan_it = cache_.find(schema); plan_it != cache_.end()) {
    if (plan_it->second != type.plan()) {
      throw std::logic_error(
          "ValuePlanFactory: synthesised binding does not match cached plan");
    }
  } else {
    cache_.emplace(schema, type.plan());
  }

  type_cache_.emplace(schema, type);
  return type;
}

ValueTypeRef
ValuePlanFactory::synthesise_scalar_type(const ValueTypeMetaData *schema) {
  if (schema->is_owned()) {
    const auto type = scalar_owned_value_entry(*schema).binding;
    std::lock_guard lock(mutex_);
    const auto [it, _] = scalar_type_cache_.emplace(schema, type);
    return it->second;
  }
  if (schema->is_shared()) {
    const auto type = scalar_shared_value_entry(*schema).binding;
    std::lock_guard lock(mutex_);
    const auto [it, _] = scalar_type_cache_.emplace(schema, type);
    return it->second;
  }
  if (schema->is_indirect()) {
    throw std::logic_error(
        "ValuePlanFactory: unhandled storage category for scalar schema '" +
        std::string{schema->name()} +
        "'; a new storage category needs its own scalar plan entry");
  }

  ValueTypeRef type{};
  switch (schema->value_kind()) {
  case ValueTypeKind::Atomic:
  case ValueTypeKind::Any:
    type = type_for(schema);
    break;

  case ValueTypeKind::Bundle: {
    const PythonStorageProvider *provider = python_storage_provider();
    const bool python_bundle =
        provider != nullptr && provider->python_bundle_schema != nullptr &&
        provider->python_bundle_schema(schema);
    if (schema->is_named_bundle() && !python_bundle) {
      type = open_bundle_entry(*schema).binding;
      break;
    }
    std::vector<ValueTypeRef> fields;
    fields.reserve(schema->field_count);
    bool changed = false;
    for (std::size_t index = 0; index < schema->field_count; ++index) {
      const auto *field_schema = schema->fields[index].type;
      const auto child = scalar_type_for(field_schema);
      if (!child) {
        throw std::logic_error(
            "ValuePlanFactory: bundle field has no resolvable scalar binding");
      }
      fields.push_back(child);
      changed = changed || child != find_type(field_schema);
    }
    if (python_bundle) {
      if (changed && provider->bundle_binding_for != nullptr) {
        type = provider->bundle_binding_for(schema, fields);
      }
      if (!type) {
        type = type_for(schema);
      }
    } else if (changed) {
      type = realized_composite_type_for(schema, fields);
    } else {
      type = type_for(schema);
    }
    break;
  }

  case ValueTypeKind::Tuple:
  case ValueTypeKind::Optional: {
    std::vector<ValueTypeRef> fields;
    fields.reserve(schema->field_count);
    bool changed = false;
    for (std::size_t index = 0; index < schema->field_count; ++index) {
      const auto *field_schema = schema->fields[index].type;
      const auto child = scalar_type_for(field_schema);
      if (!child) {
        throw std::logic_error(
            "ValuePlanFactory: composite field has no resolvable scalar binding");
      }
      fields.push_back(child);
      changed = changed || child != find_type(field_schema);
    }
    type = changed ? realized_composite_type_for(schema, fields)
                   : type_for(schema);
    break;
  }

  case ValueTypeKind::List: {
    const auto element = scalar_type_for(schema->element_type);
    if (!element) {
      throw std::logic_error(
          "ValuePlanFactory: list element has no resolvable scalar binding");
    }
    if (element == find_type(schema->element_type)) {
      type = type_for(schema);
    } else if (schema->is_fixed_size()) {
      type = realized_fixed_list_type_for(schema, element);
    } else {
      type = schema->is_mutable() ? mutable_list_type(element)
                                  : compact_list_type(element, *schema);
    }
    break;
  }

  case ValueTypeKind::Set: {
    const auto element = scalar_type_for(schema->element_type);
    if (!element) {
      throw std::logic_error(
          "ValuePlanFactory: set element has no resolvable scalar binding");
    }
    if (element == find_type(schema->element_type)) {
      type = type_for(schema);
    } else {
      type = schema->is_mutable() ? mutable_set_type(element)
                                  : compact_set_type(element);
    }
    break;
  }

  case ValueTypeKind::Map: {
    const auto key = scalar_type_for(schema->key_type);
    const auto val = scalar_type_for(schema->element_type);
    if (!key || !val) {
      throw std::logic_error(
          "ValuePlanFactory: map key/value has no resolvable scalar binding");
    }
    if (key == find_type(schema->key_type) &&
        val == find_type(schema->element_type)) {
      type = type_for(schema);
    } else {
      type = schema->is_mutable() ? mutable_map_type(key, val)
                                  : compact_map_type(key, val);
    }
    break;
  }

  case ValueTypeKind::CyclicBuffer: {
    const auto element = scalar_type_for(schema->element_type);
    if (!element) {
      throw std::logic_error(
          "ValuePlanFactory: cyclic buffer element has no resolvable scalar binding");
    }
    type = element == find_type(schema->element_type)
               ? type_for(schema)
               : compact_cyclic_buffer_type(element, schema->fixed_size);
    break;
  }

  case ValueTypeKind::Queue: {
    const auto element = scalar_type_for(schema->element_type);
    if (!element) {
      throw std::logic_error(
          "ValuePlanFactory: queue element has no resolvable scalar binding");
    }
    type = element == find_type(schema->element_type)
               ? type_for(schema)
               : compact_queue_type(element, schema->fixed_size);
    break;
  }
  }

  if (!type) {
    throw std::logic_error(
        "ValuePlanFactory: unhandled ValueTypeKind while synthesising scalar binding");
  }

  std::lock_guard lock(mutex_);
  const auto [it, _] = scalar_type_cache_.emplace(schema, type);
  return it->second;
}

ValueTypeRef ValuePlanFactory::synthesise_exact_scalar_type(
    const ValueTypeMetaData *schema) {
  const PythonStorageProvider *provider = python_storage_provider();
  const bool python_bundle =
      provider != nullptr && provider->python_bundle_schema != nullptr &&
      provider->python_bundle_schema(schema);
  if (!schema->is_named_bundle() || schema->is_indirect() || python_bundle) {
    const auto type = scalar_type_for(schema);
    std::lock_guard lock(mutex_);
    const auto [it, _] = exact_scalar_type_cache_.emplace(schema, type);
    return it->second;
  }

  std::vector<ValueTypeRef> fields;
  fields.reserve(schema->field_count);
  bool changed = false;
  for (std::size_t index = 0; index < schema->field_count; ++index) {
    const auto *field_schema = schema->fields[index].type;
    const auto child = scalar_type_for(field_schema);
    if (!child) {
      throw std::logic_error(
          "ValuePlanFactory: named bundle field has no resolvable scalar binding");
    }
    fields.push_back(child);
    changed = changed || child != find_type(field_schema);
  }
  const auto type = changed ? realized_composite_type_for(schema, fields)
                            : type_for(schema);
  std::lock_guard lock(mutex_);
  const auto [it, _] = exact_scalar_type_cache_.emplace(schema, type);
  return it->second;
}
// -- RFC 0035 seams: what the bridge's realized_conversions.cpp may reach ------
namespace realized_detail {

ValueView unset_mapped_value(ValueTypeRef binding) {
  // These immutable handles need no allocation or registry-time destruction.
  static OwnedAllocation *const owned = nullptr;
  static SharedValueAllocation *const shared = nullptr;
  if (binding.schema()->is_owned()) { return {binding, &owned}; }
  if (binding.schema()->is_shared()) { return {binding, &shared}; }
  return {binding, nullptr};
}

bool composite_field_is_set(const CompositeIndexedContext *state,
                            const void *memory, std::size_t index) noexcept {
  return composite_field_set(state, memory, index);
}

void composite_set_field_validity(const CompositeIndexedContext *state,
                                  void *memory, std::size_t index, bool set) {
  composite_mark_field(state, memory, index, set);
}

void composite_set_all_validity(const CompositeIndexedContext *state,
                                void *memory, bool set) {
  composite_mark_all(state, memory, set);
}

std::size_t array_size(const void *context, const void *memory) noexcept {
  return array_indexed_size(context, memory);
}

void array_resize(const void *context, void *memory, std::size_t size) {
  array_indexed_resize(context, memory, size);
}

ValueTypeRef owned_entry_active_type(const void *memory) noexcept {
  const auto *allocation = owned_allocation(memory);
  return allocation != nullptr ? OwnedValueEntry::allocation_type(allocation)
                               : ValueTypeRef{};
}

const void *owned_entry_payload(const void *memory) noexcept {
  const auto *allocation = owned_allocation(memory);
  return allocation != nullptr ? owned_payload(*allocation) : nullptr;
}

void owned_entry_reset(void *memory) noexcept {
  auto *previous = owned_allocation(memory);
  set_owned_allocation(memory, nullptr);
  destroy_owned_allocation(previous);
}

void owned_entry_assign(const void *context, void *memory, FillFn fill,
                        void *fill_context) {
  const auto &self = OwnedValueEntry::entry(context);
  const auto desired = OwnedValueEntry::target_type(self);
  auto *allocation = owned_allocation(memory);
  if (allocation == nullptr || allocation->record != desired.record()) {
    auto *replacement = allocate_owned(desired);
    auto cleanup = make_scope_exit(
        [&]() noexcept { destroy_owned_allocation(replacement); });
    fill(fill_context, desired, owned_payload(*replacement));
    auto *previous = allocation;
    set_owned_allocation(memory, replacement);
    cleanup.release();
    destroy_owned_allocation(previous);
    return;
  }
  fill(fill_context, desired, owned_payload(*allocation));
}

ValueTypeRef shared_entry_active_type(const void *memory) noexcept {
  const auto *allocation = shared_allocation(memory);
  return allocation != nullptr ? SharedValueEntry::allocation_type(allocation)
                               : ValueTypeRef{};
}

const void *shared_entry_payload(const void *memory) noexcept {
  const auto *allocation = shared_allocation(memory);
  return allocation != nullptr ? SharedValueEntry::payload(allocation)
                               : nullptr;
}

void shared_entry_reset(void *memory) noexcept {
  auto *previous = shared_allocation(memory);
  set_shared_allocation(memory, nullptr);
  value_impl::release_shared_value(previous);
}

void shared_entry_assign(const void *context, void *memory, FillFn fill,
                         void *fill_context) {
  const auto desired =
      SharedValueEntry::target_type(SharedValueEntry::entry(context));
  auto *replacement = SharedValueEntry::construct_allocation(
      desired, [&](void *payload) { fill(fill_context, desired, payload); });
  auto *previous = shared_allocation(memory);
  set_shared_allocation(memory, replacement);
  value_impl::release_shared_value(previous);
}

const ValueTypeMetaData *open_bundle_declared_schema(const void *context) noexcept {
  return OpenBundleEntry::entry(context).declared;
}

ValueTypeRef open_bundle_active_type(const void *context,
                                     const void *memory) noexcept {
  return fallback_on_exception(ValueTypeRef{}, [&]() {
    const auto &self = OpenBundleEntry::entry(context);
    const auto *allocation = OpenBundleEntry::resolve_read(self, memory);
    return allocation != nullptr ? owned_allocation_type(*allocation)
                                 : ValueTypeRef{};
  });
}

const void *open_bundle_payload(const void *context,
                                const void *memory) noexcept {
  return fallback_on_exception(static_cast<const void *>(nullptr), [&]() {
    const auto &self = OpenBundleEntry::entry(context);
    const auto *allocation = OpenBundleEntry::resolve_read(self, memory);
    return allocation != nullptr ? owned_payload(*allocation) : nullptr;
  });
}

void open_bundle_assign(const void *context, void *memory,
                        const ValueTypeMetaData *concrete_schema, FillFn fill,
                        void *fill_context) {
  const auto &self = OpenBundleEntry::entry(context);
  if (concrete_schema == nullptr || concrete_schema->is_abstract_bundle() ||
      !TypeRegistry::instance().value_is_a(concrete_schema, self.declared)) {
    throw std::invalid_argument(
        "open Bundle '" + std::string{self.declared->name()} +
        "' cannot store concrete schema '" +
        std::string{concrete_schema != nullptr ? concrete_schema->name()
                                               : "<null>"} +
        "'");
  }
  const auto target =
      ValuePlanFactory::instance().exact_scalar_type_for(concrete_schema);
  auto *replacement = allocate_owned(target);
  auto cleanup = make_scope_exit(
      [&]() noexcept { destroy_owned_allocation(replacement); });
  fill(fill_context, target, owned_payload(*replacement));
  auto *previous = owned_allocation(memory);
  set_owned_allocation(memory, replacement);
  cleanup.release();
  destroy_owned_allocation(previous);
}

} // namespace realized_detail
} // namespace hgraph
