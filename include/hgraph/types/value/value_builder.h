#ifndef HGRAPH_CPP_ROOT_VALUE_BUILDER_H
#define HGRAPH_CPP_ROOT_VALUE_BUILDER_H

#include <hgraph/types/value/bundle_builder.h>
#include <hgraph/types/value/compact_container_ops.h>
#include <hgraph/types/value/compact_storage.h>
#include <hgraph/types/value/native_value_impl.h>
#include <hgraph/types/value/value.h>
#include <hgraph/util/scope.h>

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace hgraph
{
    /**
     * Per-kind builders for the value-layer compact container storage.
     *
     * The compact value-layer storage shapes (``ListStorage`` /
     * ``SetStorage`` / ``MapStorage`` / ``CyclicBufferStorage`` /
     * ``QueueStorage``) are immutable-after-construction by design:
     * once constructed they cannot grow, shrink, or replace individual
     * elements. Builders are the construction-time mutable shim that
     * lets callers accumulate elements piecemeal and produce the
     * immutable storage on ``build_storage()``.
     *
     * Each builder is single-use. The accumulated elements live in a
     * type-erased contiguous buffer driven by the bound element plan;
     * ``build_storage()`` transfers that buffer into compact storage and
     * resets the builder. Owning ``Value`` inputs can likewise be moved into
     * the accumulator, avoiding another payload copy during materialisation.
     */

    namespace builder_detail
    {
        /** Refuse an element that ``target`` cannot store. A lookup that converts
            its key takes this refusal, and no other, as "absent" (hgraph#2665). */
        inline void require_accepted(const ValueTypeRef &target, const ValueTypeRef &source)
        {
            if (!source) { throw std::invalid_argument("container builder requires a bound source value"); }
            if (!target.ops_ref().accepts_source(target, source))
            {
                throw UnrepresentableValue("container builder target binding does not accept its source binding");
            }
        }

        /**
         * Type-erased growable contiguous buffer of constructed
         * elements. ``push_back_copy`` copies an element into the
         * trailing slot via the element plan; growth relocates
         * existing elements through the plan's move-construct hook,
         * falling back to ``memcpy`` for trivially-move-constructible
         * types.
         */
        class ElementAccumulator
        {
          public:
            struct ReleasedElements
            {
                void             *bytes{nullptr};
                std::size_t       size{0};
                std::vector<bool> validity{};
            };

            explicit ElementAccumulator(const MemoryUtils::StoragePlan &plan) : plan_{&plan} {}

            ElementAccumulator(const ElementAccumulator &)            = delete;
            ElementAccumulator &operator=(const ElementAccumulator &) = delete;

            ElementAccumulator(ElementAccumulator &&other) noexcept
                : plan_{other.plan_}, bytes_{other.bytes_}, capacity_{other.capacity_}, size_{other.size_}
                , validity_{std::move(other.validity_)}
            {
                other.bytes_    = nullptr;
                other.capacity_ = 0;
                other.size_     = 0;
                other.validity_.clear();
            }

            ElementAccumulator &operator=(ElementAccumulator &&other) noexcept
            {
                if (this != &other)
                {
                    clear();
                    plan_           = other.plan_;
                    bytes_          = other.bytes_;
                    capacity_       = other.capacity_;
                    size_           = other.size_;
                    validity_       = std::move(other.validity_);
                    other.bytes_    = nullptr;
                    other.capacity_ = 0;
                    other.size_     = 0;
                    other.validity_.clear();
                }
                return *this;
            }

            ~ElementAccumulator() { clear(); }

            /** Allocate room for ``count`` elements in total. Growing
                relocates the elements already held, by move. Reserved on an
                empty accumulator, appending at most ``count`` elements then
                never relocates, and ``release`` of exactly ``count`` finds no
                headroom to shrink away, so element types without a move
                constructor can be accumulated. */
            void reserve(std::size_t count)
            {
                if (count > capacity_) { grow(count); }
            }

            void push_back_copy(const void *src)
            {
                if (size_ == capacity_) { grow(std::max<std::size_t>(capacity_ * 2, 8)); }
                plan_->copy_construct(slot_address(size_), src);
                if (!validity_.empty()) { validity_.push_back(true); }
                ++size_;
            }

            void push_back_from(const ValueTypeRef &target, const ValueView &source)
            {
                if (!source.has_value())
                {
                    throw std::invalid_argument("container builder requires a live source value");
                }
                if (target.plan() != plan_)
                {
                    throw std::logic_error("container builder target binding does not match its accumulator plan");
                }
                const auto source_binding = source.binding();
                require_accepted(target, source_binding);
                if (size_ == capacity_) { grow(std::max<std::size_t>(capacity_ * 2, 8)); }
                void *destination = slot_address(size_);
                plan_->default_construct(destination);
                auto rollback = make_scope_exit([&]() noexcept { plan_->destroy(destination); });
                target.ops_ref().copy_assign_from(
                    target, destination, source_binding, source.data());
                if (!validity_.empty()) { validity_.push_back(true); }
                ++size_;
                rollback.release();
            }

            /** Append by transferring an owning value into the accumulator.
                Exact bindings use the storage plan's move constructor;
                compatible representations use their erased move-assignment
                operation. */
            void push_back_from(const ValueTypeRef &target, Value &&source)
            {
                if (!source.has_value())
                {
                    throw std::invalid_argument("container builder requires a live source value");
                }
                if (target.plan() != plan_)
                {
                    throw std::logic_error("container builder target binding does not match its accumulator plan");
                }
                const auto source_binding = source.binding();
                require_accepted(target, source_binding);
                if (size_ == capacity_) { grow(std::max<std::size_t>(capacity_ * 2, 8)); }
                void *destination = slot_address(size_);
                if (target == source_binding)
                {
                    plan_->move_construct(destination, const_cast<void *>(source.view().data()));
                }
                else
                {
                    plan_->default_construct(destination);
                    auto rollback = make_scope_exit([&]() noexcept { plan_->destroy(destination); });
                    target.ops_ref().move_assign_from(
                        target, destination, source_binding,
                        const_cast<void *>(source.view().data()));
                    rollback.release();
                }
                if (!validity_.empty()) { validity_.push_back(true); }
                ++size_;
            }

            /** Append a default-constructed HOLE (element validity): the slot
                is live memory but reads report it unset. The first hole sizes
                the (otherwise-empty, dense) validity bitset. */
            void push_back_unset()
            {
                if (size_ == capacity_) { grow(std::max<std::size_t>(capacity_ * 2, 8)); }
                plan_->default_construct(slot_address(size_));
                if (validity_.empty()) { validity_.assign(size_, true); }
                validity_.push_back(false);
                ++size_;
            }

            /** Append ``count`` default-constructed elements that ARE set, in one
                allocation, for a caller that then fills them in place through
                ``at``. A bulk reader knows its row count before its rows, and
                building each row aside to copy it in costs every row twice. */
            void append_default(std::size_t count)
            {
                if (count > capacity_ - size_) { grow(size_ + count); }
                for (std::size_t index = 0; index < count; ++index)
                {
                    plan_->default_construct(slot_address(size_));
                    if (!validity_.empty()) { validity_.push_back(true); }
                    ++size_;
                }
            }

            [[nodiscard]] const std::vector<bool> &validity() const noexcept { return validity_; }

            /** Mark an existing slot set, after a caller assigned its value in
                place over a hole. A dense accumulator has nothing to clear. */
            void set_valid(std::size_t index) noexcept
            {
                if (!validity_.empty()) { validity_[index] = true; }
            }

            void pop_back() noexcept
            {
                if (size_ == 0) { return; }
                --size_;
                plan_->destroy(slot_address(size_));
            }

            [[nodiscard]] std::size_t size() const noexcept { return size_; }
            [[nodiscard]] bool        empty() const noexcept { return size_ == 0; }

            [[nodiscard]] const void *at(std::size_t index) const noexcept { return slot_address(index); }
            [[nodiscard]] void       *at(std::size_t index) noexcept { return slot_address(index); }

            [[nodiscard]] ElementSpan as_span() const noexcept
            {
                return ElementSpan{
                    .bytes  = size_ == 0 ? nullptr : bytes_,
                    .size   = size_,
                    .stride = plan_->layout.size,
                    .plan   = plan_,
                };
            }

            [[nodiscard]] ReleasedElements release()
            {
                // Compact storage promises an exact-size allocation. Shrink by
                // moving elements when geometric accumulation left headroom.
                if (size_ == 0)
                {
                    clear();
                    return {};
                }
                if (capacity_ != size_) { grow(size_); }
                ReleasedElements result{
                    .bytes = bytes_,
                    .size = size_,
                    .validity = std::move(validity_),
                };
                bytes_ = nullptr;
                capacity_ = 0;
                size_ = 0;
                validity_.clear();
                return result;
            }

            void clear() noexcept
            {
                validity_.clear();
                if (bytes_ == nullptr) { return; }
                for (std::size_t i = size_; i > 0; --i) { plan_->destroy(slot_address(i - 1)); }
                ::operator delete(bytes_, std::align_val_t{plan_->layout.alignment});
                bytes_    = nullptr;
                capacity_ = 0;
                size_     = 0;
            }

          private:
            [[nodiscard]] void *slot_address(std::size_t index) noexcept
            {
                return static_cast<std::byte *>(bytes_) + index * plan_->layout.size;
            }
            [[nodiscard]] const void *slot_address(std::size_t index) const noexcept
            {
                return static_cast<const std::byte *>(bytes_) + index * plan_->layout.size;
            }

            void grow(std::size_t new_capacity)
            {
                const std::size_t element_size = plan_->layout.size;
                if (element_size != 0 &&
                    new_capacity > std::numeric_limits<std::size_t>::max() / element_size)
                {
                    throw std::bad_array_new_length();
                }
                void *new_bytes =
                    ::operator new(new_capacity * element_size, std::align_val_t{plan_->layout.alignment});

                if (plan_->trivially_move_constructible && plan_->trivially_destructible)
                {
                    if (size_ != 0) { std::memcpy(new_bytes, bytes_, size_ * element_size); }
                }
                else
                {
                    std::size_t moved = 0;
                    auto        rollback = make_scope_exit([&]() noexcept {
                        for (std::size_t i = moved; i > 0; --i)
                        {
                            plan_->destroy(static_cast<std::byte *>(new_bytes) + (i - 1) * element_size);
                        }
                        ::operator delete(new_bytes, std::align_val_t{plan_->layout.alignment});
                    });
                    for (moved = 0; moved < size_; ++moved)
                    {
                        plan_->move_construct(static_cast<std::byte *>(new_bytes) + moved * element_size,
                                              slot_address(moved));
                    }
                    rollback.release();
                    // Destroy the old slots; their resources have been moved.
                    for (std::size_t i = size_; i > 0; --i) { plan_->destroy(slot_address(i - 1)); }
                }

                if (bytes_ != nullptr)
                {
                    ::operator delete(bytes_, std::align_val_t{plan_->layout.alignment});
                }
                bytes_    = new_bytes;
                capacity_ = new_capacity;
            }

            const MemoryUtils::StoragePlan *plan_{nullptr};
            void                           *bytes_{nullptr};
            std::size_t                     capacity_{0};
            std::size_t                     size_{0};
            std::vector<bool>            validity_{};
        };
    }  // namespace builder_detail

    // -----------------------------------------------------------------
    // ListBuilder
    // -----------------------------------------------------------------

    /**
     * Mutable accumulator that produces an immutable ``ListStorage``
     * sized to the number of elements pushed onto it.
     */
    class ListBuilder
    {
      public:
        explicit ListBuilder(const ValueTypeRef &element_binding)
            : element_binding_{element_binding}, accumulator_{element_binding.checked_plan()}
        {
        }

        /** Build a list-shaped value with the exact declared ``result_schema``.
            This preserves distinctions such as variadic tuple versus ordinary
            list while allowing the element binding to use a different active
            realization from graph-owned storage. */
        ListBuilder(
            const ValueTypeRef &element_binding,
            const ValueTypeMetaData &result_schema)
            : element_binding_{element_binding},
              result_schema_{&result_schema},
              accumulator_{element_binding.checked_plan()}
        {
            if (result_schema.try_value_kind() != ValueTypeKind::List ||
                result_schema.element_type != element_binding.schema())
            {
                throw std::invalid_argument(
                    "ListBuilder result schema does not match its element binding");
            }
        }

        /** Allocate room for ``count`` elements in total. A reserve that
            grows the allocation relocates the elements already appended,
            by move, and invalidates every ``element_memory`` address; one
            that does not grow it changes nothing.

            No-relocation guarantee: reserve the final length on a fresh
            builder, before any append, then append at most that many. Each
            element is then copied once, never moved, ``build`` finds no
            headroom to shrink away, and element types without a move
            constructor can be built (hgraph#2163: copy-only window
            samples). */
        void reserve(std::size_t count)
        {
            ensure_not_built();
            accumulator_.reserve(count);
        }

        void push_back_copy(const void *src)
        {
            ensure_not_built();
            accumulator_.push_back_copy(src);
        }

        /** Append ``value``, converting from its source binding into this
            builder's element binding when their representations differ. */
        void push_back(const ValueView &value)
        {
            ensure_not_built();
            accumulator_.push_back_from(element_binding_, value);
        }

        /** Append by moving an owning value into the result buffer. */
        void push_back(Value &&value)
        {
            ensure_not_built();
            accumulator_.push_back_from(element_binding_, std::move(value));
        }

        /** Append an UNSET element (a hole) - element validity. */
        void push_back_unset()
        {
            ensure_not_built();
            accumulator_.push_back_unset();
        }

        template <typename T>
        void push_back(const T &value)
        {
            if constexpr (NativeMappedValue<T>) { push_back(Value{value}.view()); }
            else { push_back_copy(static_cast<const void *>(std::addressof(value))); }
        }

        /** Append ``count`` default-constructed, set elements to be filled in
            place through ``element_memory``. Addresses hold until the next
            append or a ``reserve`` that grows the allocation. */
        void append_default(std::size_t count)
        {
            ensure_not_built();
            accumulator_.append_default(count);
        }
        [[nodiscard]] void *element_memory(std::size_t index)
        {
            ensure_not_built();
            if (index >= accumulator_.size()) { throw std::out_of_range("ListBuilder::element_memory index out of range"); }
            return accumulator_.at(index);
        }

        [[nodiscard]] std::size_t size() const noexcept { return accumulator_.size(); }
        [[nodiscard]] bool        empty() const noexcept { return accumulator_.empty(); }

        /** Publish the accumulated elements. A builder given a fixed-extent
            ``result_schema`` refuses a length the schema does not admit
            (``ValueTypeMetaData::admits_list_length``: exactly the extent of a
            fixed list, including a fixed empty list given an element; at most
            the extent of a bounded shaped array) and stays unbuilt, so a list
            never claims an extent its storage lacks (hgraph#2024). */
        [[nodiscard]] ListStorage build_storage()
        {
            ensure_not_built();
            if (result_schema_ != nullptr) { ensure_extent(*result_schema_); }
            auto elements = accumulator_.release();
            ListStorage storage{
                ListStorage::AdoptElementsTag{}, element_binding_, elements.bytes,
                elements.size, std::move(elements.validity)};
            built_ = true;
            return storage;
        }

        [[nodiscard]] Value build()
        {
            ListStorage storage = build_storage();
            const auto binding = result_schema_ != nullptr
                                     ? compact_list_type(element_binding_, *result_schema_)
                                     : compact_list_type(element_binding_);
            return Value{binding, &storage, Value::AdoptStorage{}};
        }

        /** Build an owning list and materialise it in ``target_binding``.

            The accumulator always produces its compact owning value first.
            A distinct target representation resolves its external owning
            binding, whose passive ``ValueOps::move_assign_from`` contract
            receives that value. Callers must never infer a concrete target
            layout from ``ValueOpsKind`` or dispatch view operations against
            the owner's memory. */
        [[nodiscard]] Value build(const ValueTypeRef &target_binding)
        {
            if (!target_binding)
            {
                throw std::invalid_argument(
                    "ListBuilder target binding must be bound");
            }
            // The target's extent binds too: a fixed target is never handed a
            // list of a length it does not admit to materialise.
            if (const auto *target = target_binding.schema();
                target != nullptr && target->try_value_kind() == ValueTypeKind::List)
            {
                ensure_not_built();
                ensure_extent(*target);
            }
            const auto owning_binding = value_owning_type(target_binding);
            Value source = build();
            if (source.binding() == owning_binding) { return source; }

            Value result{owning_binding};
            owning_binding.ops_ref().move_assign_from(
                owning_binding, const_cast<void *>(result.view().data()),
                source.binding(), const_cast<void *>(source.view().data()));
            return result;
        }

      private:
        void ensure_not_built() const
        {
            if (built_) { throw std::logic_error("ListBuilder is single-use"); }
        }

        void ensure_extent(const ValueTypeMetaData &schema) const
        {
            if (!schema.admits_list_length(accumulator_.size()))
            {
                throw std::invalid_argument("ListBuilder holds " + std::to_string(accumulator_.size()) +
                                            " elements, outside the fixed extent of " +
                                            std::to_string(schema.fixed_size));
            }
        }

        ValueTypeRef element_binding_{nullptr};
        const ValueTypeMetaData                 *result_schema_{nullptr};
        builder_detail::ElementAccumulator   accumulator_;
        bool                                  built_{false};
    };

    // -----------------------------------------------------------------
    // CyclicBufferBuilder — fixed declared capacity, oldest evicted on
    // overflow.
    // -----------------------------------------------------------------

    /**
     * Mutable accumulator for ``CyclicBufferStorage``. The declared
     * capacity is fixed at construction; ``push_back`` rotates after
     * the capacity is reached, preserving a sliding window of the most
     * recent ``capacity`` elements. The build's ``head`` matches the
     * logical oldest position.
     */
    class CyclicBufferBuilder
    {
      public:
        CyclicBufferBuilder(const ValueTypeRef &element_binding, std::size_t capacity)
            : element_binding_{element_binding}
            , accumulator_{element_binding.checked_plan()}
            , capacity_{capacity}
        {
            if (capacity == 0) { throw std::invalid_argument("CyclicBufferBuilder capacity must be greater than zero"); }
        }

        void push_back_copy(const void *src)
        {
            ensure_not_built();
            if (accumulator_.size() < capacity_)
            {
                accumulator_.push_back_copy(src);
            }
            else
            {
                // Replace the slot at `head_` (oldest) with the new value
                // by destroying it in place and copy-constructing into
                // its memory; advance the head.
                const auto &plan = element_binding_.checked_plan();
                if (!plan.can_copy_assign())
                {
                    throw std::logic_error(
                        "CyclicBufferBuilder replacement requires a copy-assignable element plan");
                }
                plan.copy_assign(accumulator_.at(head_), src);
                head_ = (head_ + 1) % capacity_;
            }
        }

        /** Append ``value``, converting it into this builder's element
            binding. Replacement of the oldest slot uses the same binding-aware
            assignment after the declared capacity is reached. */
        void push_back(const ValueView &value)
        {
            ensure_not_built();
            if (accumulator_.size() < capacity_)
            {
                accumulator_.push_back_from(element_binding_, value);
            }
            else
            {
                const auto source_binding = value.binding();
                if (!value.has_value())
                {
                    throw std::invalid_argument("container builder requires a live source value");
                }
                builder_detail::require_accepted(element_binding_, source_binding);
                element_binding_.ops_ref().copy_assign_from(
                    element_binding_, accumulator_.at(head_), source_binding,
                    value.data());
                head_ = (head_ + 1) % capacity_;
            }
        }

        template <typename T>
        void push_back(const T &value)
        {
            if constexpr (NativeMappedValue<T>) { push_back(Value{value}.view()); }
            else { push_back_copy(static_cast<const void *>(std::addressof(value))); }
        }

        [[nodiscard]] std::size_t size() const noexcept { return accumulator_.size(); }
        [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

        [[nodiscard]] CyclicBufferStorage build_storage()
        {
            ensure_not_built();
            CyclicBufferStorage storage{element_binding_, accumulator_.as_span(), head_};
            accumulator_.clear();
            built_ = true;
            return storage;
        }

        [[nodiscard]] Value build()
        {
            CyclicBufferStorage storage = build_storage();
            return Value{compact_cyclic_buffer_type(element_binding_, capacity_), &storage, Value::AdoptStorage{}};
        }

      private:
        void ensure_not_built() const
        {
            if (built_) { throw std::logic_error("CyclicBufferBuilder is single-use"); }
        }

        ValueTypeRef element_binding_{nullptr};
        builder_detail::ElementAccumulator   accumulator_;
        std::size_t                          capacity_{0};
        std::size_t                          head_{0};
        bool                                  built_{false};
    };

    // -----------------------------------------------------------------
    // QueueBuilder — bounded or unbounded FIFO; rejects on overflow
    // when bounded.
    // -----------------------------------------------------------------

    /**
     * Mutable accumulator for ``QueueStorage``. ``push`` appends; if a
     * non-zero ``max_capacity`` was declared, pushing past it throws.
     * ``max_capacity == 0`` means unbounded.
     */
    class QueueBuilder
    {
      public:
        QueueBuilder(const ValueTypeRef &element_binding, std::size_t max_capacity = 0)
            : element_binding_{element_binding}
            , accumulator_{element_binding.checked_plan()}
            , max_capacity_{max_capacity}
        {
        }

        void push_copy(const void *src)
        {
            ensure_can_push();
            accumulator_.push_back_copy(src);
        }

        /** Append ``value`` after converting it into this builder's element
            binding. */
        void push(const ValueView &value)
        {
            ensure_can_push();
            accumulator_.push_back_from(element_binding_, value);
        }

        template <typename T>
        void push(const T &value)
        {
            if constexpr (NativeMappedValue<T>)
            {
                ensure_can_push();
                accumulator_.push_back_from(element_binding_, Value{value}.view());
            }
            else { push_copy(static_cast<const void *>(std::addressof(value))); }
        }

        [[nodiscard]] std::size_t size() const noexcept { return accumulator_.size(); }
        [[nodiscard]] std::size_t max_capacity() const noexcept { return max_capacity_; }

        [[nodiscard]] QueueStorage build_storage()
        {
            ensure_not_built();
            QueueStorage storage{element_binding_, accumulator_.as_span()};
            accumulator_.clear();
            built_ = true;
            return storage;
        }

        [[nodiscard]] Value build()
        {
            QueueStorage storage = build_storage();
            return Value{compact_queue_type(element_binding_, max_capacity_), &storage, Value::AdoptStorage{}};
        }

      private:
        void ensure_can_push() const
        {
            ensure_not_built();
            if (max_capacity_ != 0 && accumulator_.size() >= max_capacity_)
            {
                throw std::overflow_error("QueueBuilder: bounded queue is full");
            }
        }

        void ensure_not_built() const
        {
            if (built_) { throw std::logic_error("QueueBuilder is single-use"); }
        }

        ValueTypeRef element_binding_{nullptr};
        builder_detail::ElementAccumulator   accumulator_;
        std::size_t                          max_capacity_{0};
        bool                                  built_{false};
    };

    // -----------------------------------------------------------------
    // SetBuilder — content-keyed; ``insert`` is no-op on duplicate.
    // -----------------------------------------------------------------

    /**
     * Mutable accumulator for ``SetStorage``. ``insert`` deduplicates
     * by content using the bound element ops; subsequent inserts of
     * existing keys are no-ops. ``build_storage`` produces a compact
     * set sized to the number of unique keys.
     */
    class SetBuilder
    {
      public:
        explicit SetBuilder(const ValueTypeRef &element_binding)
            : element_binding_{element_binding}, accumulator_{element_binding.checked_plan()}
        {
            const auto *meta = element_binding.schema();
            if (meta == nullptr || !meta->is_hashable() || !meta->is_equatable())
            {
                throw std::logic_error("SetBuilder requires a hashable and equatable element binding");
            }
            index_.reset(slot_context(), 0);
        }

        SetBuilder(const SetBuilder &)            = delete;
        SetBuilder &operator=(const SetBuilder &) = delete;

        SetBuilder(SetBuilder &&other)
            : element_binding_{other.element_binding_}
            , accumulator_{std::move(other.accumulator_)}
            , index_{std::move(other.index_)}
            , built_{other.built_}
        {
            index_.rebind(slot_context());
            other.element_binding_ = nullptr;
            other.built_           = true;
        }

        SetBuilder &operator=(SetBuilder &&other)
        {
            if (this != &other)
            {
                element_binding_ = other.element_binding_;
                accumulator_     = std::move(other.accumulator_);
                index_           = std::move(other.index_);
                built_           = other.built_;
                index_.rebind(slot_context());
                other.element_binding_ = nullptr;
                other.built_           = true;
            }
            return *this;
        }

        bool insert_copy(const void *src)
        {
            ensure_not_built();
            if (index_.contains(src)) { return false; }
            const auto slot = accumulator_.size();
            accumulator_.push_back_copy(src);
            auto rollback = make_scope_exit([&]() noexcept { accumulator_.pop_back(); });
            if (!index_.insert(slot)) { throw std::logic_error("SetBuilder index rejected a unique key"); }
            rollback.release();
            return true;
        }

        /** Insert ``value`` after converting it into this builder's element
            binding. Deduplication is performed on the converted value. */
        bool insert(const ValueView &value)
        {
            ensure_not_built();
            if (!value.has_value()) { throw std::invalid_argument("SetBuilder cannot insert an unset element"); }
            const auto slot = accumulator_.size();
            accumulator_.push_back_from(element_binding_, value);
            auto rollback = make_scope_exit([&]() noexcept { accumulator_.pop_back(); });
            if (index_.contains(accumulator_.at(slot))) { return false; }
            if (!index_.insert(slot)) { throw std::logic_error("SetBuilder index rejected a unique key"); }
            rollback.release();
            return true;
        }

        template <typename T>
        bool insert(const T &value)
        {
            if constexpr (NativeMappedValue<T>) { return insert(Value{value}.view()); }
            else { return insert_copy(static_cast<const void *>(std::addressof(value))); }
        }

        [[nodiscard]] bool contains(const void *src) const
        {
            return index_.contains(src);
        }

        [[nodiscard]] std::size_t size() const noexcept { return accumulator_.size(); }

        [[nodiscard]] SetStorage build_storage()
        {
            ensure_not_built();
            SetStorage storage{element_binding_, accumulator_.as_span()};
            accumulator_.clear();
            index_.clear();
            built_ = true;
            return storage;
        }

        [[nodiscard]] Value build()
        {
            SetStorage storage = build_storage();
            return Value{compact_set_type(element_binding_), &storage, Value::AdoptStorage{}};
        }

      private:
        void ensure_not_built() const
        {
            if (built_) { throw std::logic_error("SetBuilder is single-use"); }
        }

        [[nodiscard]] compact_detail::SlotIndexContext slot_context() const noexcept
        {
            return compact_detail::SlotIndexContext{
                .binding = element_binding_,
                .owner   = this,
                .at      = &SetBuilder::slot_at_context,
            };
        }

        [[nodiscard]] static const void *slot_at_context(const void *owner, std::size_t slot) noexcept
        {
            return static_cast<const SetBuilder *>(owner)->accumulator_.at(slot);
        }

        ValueTypeRef element_binding_{nullptr};
        builder_detail::ElementAccumulator   accumulator_;
        compact_detail::SlotIndex            index_{};
        bool                                  built_{false};
    };

    // -----------------------------------------------------------------
    // MapBuilder — content-keyed; later writes overwrite earlier
    // values for the same key.
    // -----------------------------------------------------------------

    /**
     * Mutable accumulator for ``MapStorage``. ``set_item`` accumulates
     * key/value pairs; if an earlier write for the same key exists,
     * its value is replaced (the map remains content-keyed).
     * ``build_storage`` produces a compact map sized to the number of
     * unique keys.
     */
    class MapBuilder
    {
      public:
        MapBuilder(const ValueTypeRef &key_binding, const ValueTypeRef &value_binding)
            : key_binding_{key_binding}
            , value_binding_{value_binding}
            , key_acc_{key_binding.checked_plan()}
            , value_acc_{value_binding.checked_plan()}
        {
            const auto *km = key_binding.schema();
            if (km == nullptr || !km->is_hashable() || !km->is_equatable())
            {
                throw std::logic_error("MapBuilder requires a hashable and equatable key binding");
            }
            index_.reset(slot_context(), 0);
        }

        MapBuilder(const MapBuilder &)            = delete;
        MapBuilder &operator=(const MapBuilder &) = delete;

        MapBuilder(MapBuilder &&other)
            : key_binding_{other.key_binding_}
            , value_binding_{other.value_binding_}
            , key_acc_{std::move(other.key_acc_)}
            , value_acc_{std::move(other.value_acc_)}
            , index_{std::move(other.index_)}
            , built_{other.built_}
        {
            index_.rebind(slot_context());
            other.key_binding_   = nullptr;
            other.value_binding_ = nullptr;
            other.built_         = true;
        }

        MapBuilder &operator=(MapBuilder &&other)
        {
            if (this != &other)
            {
                key_binding_   = other.key_binding_;
                value_binding_ = other.value_binding_;
                key_acc_       = std::move(other.key_acc_);
                value_acc_     = std::move(other.value_acc_);
                index_         = std::move(other.index_);
                built_         = other.built_;
                index_.rebind(slot_context());
                other.key_binding_   = nullptr;
                other.value_binding_ = nullptr;
                other.built_         = true;
            }
            return *this;
        }

        void set_item_copy(const void *key, const void *value)
        {
            ensure_not_built();
            if (auto found = find_slot(key); found.has_value())
            {
                const auto &vp = value_binding_.checked_plan();
                if (!vp.can_copy_assign())
                {
                    throw std::logic_error("MapBuilder value replacement requires a copy-assignable value plan");
                }
                vp.copy_assign(value_acc_.at(*found), value);
                value_acc_.set_valid(*found);
                return;
            }
            const auto slot = key_acc_.size();
            key_acc_.push_back_copy(key);
            auto key_rollback = make_scope_exit([&]() noexcept { key_acc_.pop_back(); });
            value_acc_.push_back_copy(value);
            auto value_rollback = make_scope_exit([&]() noexcept { value_acc_.pop_back(); });
            if (!index_.insert(slot)) { throw std::logic_error("MapBuilder index rejected a unique key"); }
            value_rollback.release();
            key_rollback.release();
        }

        /** Set an entry after converting both views into this builder's key
            and value bindings. Existing entries are replaced in place. */
        void set_item(const ValueView &key, const ValueView &value)
        {
            ensure_not_built();
            const auto slot = key_acc_.size();
            key_acc_.push_back_from(key_binding_, key);
            auto key_rollback = make_scope_exit([&]() noexcept { key_acc_.pop_back(); });
            if (auto found = find_slot(key_acc_.at(slot)); found.has_value())
            {
                value_binding_.ops_ref().copy_assign_from(
                    value_binding_, value_acc_.at(*found), value.binding(), value.data());
                value_acc_.set_valid(*found);
                return;
            }
            value_acc_.push_back_from(value_binding_, value);
            auto value_rollback = make_scope_exit([&]() noexcept { value_acc_.pop_back(); });
            if (!index_.insert(slot)) { throw std::logic_error("MapBuilder index rejected a unique key"); }
            value_rollback.release();
            key_rollback.release();
        }

        template <typename K, typename V>
        void set_item(const K &key, const V &value)
        {
            if constexpr (NativeMappedValue<K> || NativeMappedValue<V>)
            {
                Value key_storage;
                Value value_storage;
                set_item(typed_item_view(key_binding_, key, key_storage),
                         typed_item_view(value_binding_, value, value_storage));
            }
            else
            {
                set_item_copy(static_cast<const void *>(std::addressof(key)),
                              static_cast<const void *>(std::addressof(value)));
            }
        }

        [[nodiscard]] bool contains(const void *key) const { return find_slot(key).has_value(); }

        [[nodiscard]] std::size_t size() const noexcept { return key_acc_.size(); }

        /** Record ``key`` with an UNSET value - a None-valued mapping entry
            (value holes; element validity). Duplicate keys are rejected
            (dict/JSON sources never produce them for the unset form). */
        void set_item_unset(const void *key)
        {
            ensure_not_built();
            if (find_slot(key).has_value())
            {
                throw std::logic_error("MapBuilder::set_item_unset cannot replace an existing entry");
            }
            const auto slot = key_acc_.size();
            key_acc_.push_back_copy(key);
            auto key_rollback = make_scope_exit([&]() noexcept { key_acc_.pop_back(); });
            value_acc_.push_back_unset();
            auto value_rollback = make_scope_exit([&]() noexcept { value_acc_.pop_back(); });
            if (!index_.insert(slot)) { throw std::logic_error("MapBuilder index rejected a unique key"); }
            value_rollback.release();
            key_rollback.release();
        }

        /** Record a converted key with an unset value. */
        void set_item_unset(const ValueView &key)
        {
            if (!insert_item_unset(key))
            {
                throw std::logic_error("MapBuilder::set_item_unset cannot replace an existing entry");
            }
        }

        /** Add an entry whose key is not yet present, converting both views
            into this builder's bindings. Returns false, changing nothing, when
            the converted key is already present -- the lookup is made on the
            converted key, so a source in another representation (a compact
            list for an inline fixed-list key) is compared correctly. A reader
            that must refuse a repeat uses this rather than ``set_item``. */
        [[nodiscard]] bool insert_item(const ValueView &key, const ValueView &value)
        {
            ensure_not_built();
            const auto slot = key_acc_.size();
            key_acc_.push_back_from(key_binding_, key);
            auto key_rollback = make_scope_exit([&]() noexcept { key_acc_.pop_back(); });
            if (find_slot(key_acc_.at(slot)).has_value()) { return false; }
            value_acc_.push_back_from(value_binding_, value);
            auto value_rollback = make_scope_exit([&]() noexcept { value_acc_.pop_back(); });
            if (!index_.insert(slot)) { throw std::logic_error("MapBuilder index rejected a unique key"); }
            value_rollback.release();
            key_rollback.release();
            return true;
        }

        /** As ``insert_item``, with the value unset. */
        [[nodiscard]] bool insert_item_unset(const ValueView &key)
        {
            ensure_not_built();
            const auto slot = key_acc_.size();
            key_acc_.push_back_from(key_binding_, key);
            auto key_rollback = make_scope_exit([&]() noexcept { key_acc_.pop_back(); });
            if (find_slot(key_acc_.at(slot)).has_value()) { return false; }
            value_acc_.push_back_unset();
            auto value_rollback = make_scope_exit([&]() noexcept { value_acc_.pop_back(); });
            if (!index_.insert(slot)) { throw std::logic_error("MapBuilder index rejected a unique key"); }
            value_rollback.release();
            key_rollback.release();
            return true;
        }

        [[nodiscard]] MapStorage build_storage()
        {
            ensure_not_built();
            MapStorage storage{key_binding_, value_binding_, key_acc_.as_span(), value_acc_.as_span(),
                               value_acc_.validity()};
            key_acc_.clear();
            value_acc_.clear();
            index_.clear();
            built_ = true;
            return storage;
        }

        [[nodiscard]] Value build()
        {
            MapStorage storage = build_storage();
            return Value{compact_map_type(key_binding_, value_binding_), &storage, Value::AdoptStorage{}};
        }

      private:
        // The caller owns converted arguments until the view write returns.
        // A direct argument already occupies storage for the supplied binding.
        template <typename T>
        static decltype(auto) typed_item_view(ValueTypeRef binding, const T &item, Value &storage)
        {
            if constexpr (NativeMappedValue<T>)
            {
                storage = Value{item};
                return std::as_const(storage).view();
            }
            else if constexpr (std::derived_from<T, ValueView>) { return static_cast<const ValueView &>(item); }
            else { return ValueView{binding, static_cast<const void *>(std::addressof(item))}; }
        }

        void ensure_not_built() const
        {
            if (built_) { throw std::logic_error("MapBuilder is single-use"); }
        }

        [[nodiscard]] std::optional<std::size_t> find_slot(const void *key) const
        {
            const auto slot = index_.find(key);
            if (!slot.has_value()) { return std::nullopt; }
            return static_cast<std::size_t>(*slot);
        }

        [[nodiscard]] compact_detail::SlotIndexContext slot_context() const noexcept
        {
            return compact_detail::SlotIndexContext{
                .binding = key_binding_,
                .owner   = this,
                .at      = &MapBuilder::key_at_context,
            };
        }

        [[nodiscard]] static const void *key_at_context(const void *owner, std::size_t slot) noexcept
        {
            return static_cast<const MapBuilder *>(owner)->key_acc_.at(slot);
        }

        ValueTypeRef key_binding_{nullptr};
        ValueTypeRef value_binding_{nullptr};
        builder_detail::ElementAccumulator   key_acc_;
        builder_detail::ElementAccumulator   value_acc_;
        compact_detail::SlotIndex            index_{};
        bool                                  built_{false};
    };

}  // namespace hgraph

#endif  // HGRAPH_CPP_ROOT_VALUE_BUILDER_H
