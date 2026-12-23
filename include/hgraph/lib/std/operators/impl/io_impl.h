#ifndef HGRAPH_LIB_STD_OPERATORS_IMPL_IO_IMPL_H
#define HGRAPH_LIB_STD_OPERATORS_IMPL_IO_IMPL_H

#include <hgraph/lib/std/operators/io.h>        // debug_print / null_sink / record / replay / log_
#include <hgraph/lib/std/value_util.h>          // python_str: printing is Python's str
#include <hgraph/runtime/evaluation_clock.h>
#include <hgraph/runtime/logger.h>
#include <hgraph/types/operator_dispatch.h>
#include <hgraph/types/primitive_types.h>
#include <hgraph/types/static_node.h>
#include <hgraph/types/static_schema.h>
#include <hgraph/types/time_series/ts_delta.h>  // capture_delta for print_delta

#include <fmt/chrono.h>
#include <fmt/core.h>

#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace hgraph::stdlib
{
    /**
     * Implementations + registration for the I/O / debug operators. The abstract markers
     * are in ``<hgraph/lib/std/operators/io.h>``; this file provides the concrete sinks and
     * ``register_io_operators`` to register them.
     */

    /** The diagnostic-sink WRITER hook: defaults to C stdout/stderr; the
        python module re-points it at ``sys.stdout``/``sys.stderr`` so
        redirection (and pytest capture) behaves like hgraph's python
        prints. One line per call (no trailing newline in ``line``). */
    using IoWriteFn = void (*)(std::string_view line, bool to_stdout);
    [[nodiscard]] HGRAPH_EXPORT IoWriteFn &io_write_slot() noexcept;
    void io_write(std::string_view line, bool to_stdout);

    /**
     * ``debug_print`` implementation: a single generic sink that prints ``label: value`` on
     * each tick of ``ts`` (the value renders with Python's ``str`` -- ``stdlib::python_str``).
     * ``sample=N`` prints every N-th tick with an ``[N]`` prefix (hgraph's
     * shape).
     *
     * ``print_delta`` renders what CHANGED on this tick rather than the whole
     * current value, and defaults to true, which is the released default. It
     * was previously accepted at the wiring surface and silently ignored while
     * the operator's own doc block already promised it (issue #816).
     */
    struct debug_print_impl
    {
        static void eval(Scalar<"label", Str> label, In<"ts", TsVar<"S">> ts,
                         Scalar<"print_delta", Bool> print_delta, Scalar<"sample", Int> sample,
                         State<Int> ticks)
        {
            if (sample.value() > 1)
            {
                const Int seen = ticks.get() + 1;
                ticks.set(seen);
                if (seen % sample.value() != 0) { return; }
                io_write(fmt::format("[{}] {}: {}", sample.value(), label.value(),
                                     rendered(ts, print_delta.value())),
                         true);
                return;
            }
            io_write(fmt::format("{}: {}", label.value(), rendered(ts, print_delta.value())), true);
        }

        static auto defaults()
        {
            return std::tuple{arg<"print_delta">(Bool{true}), arg<"sample">(Int{-1})};
        }

      private:
        static Str rendered(const In<"ts", TsVar<"S">> &ts, bool print_delta)
        {
            // capture_delta owns each representation's notion of "what changed";
            // for an atomic TS that is the value itself, so the two spellings
            // agree there and diverge only for containers.
            // python_str, not to_string: PRINTING is Python's ``str``, so a
            // top-level string is its characters -- debug_print("Hello",
            // const("World")) says ``Hello: World``. A nested string keeps its
            // quotes, because there the quotes are what say the element is
            // text. Same rule as str_ and format_, for the same reason.
            return print_delta ? python_str(capture_delta(ts.base()).view())
                               : python_str(ts.value());
        }
    };

    /** Stop requests are observed by the executor after the graph completes
        the current evaluation cycle. */
    struct stop_engine_impl
    {
        static auto defaults() { return std::tuple{arg<"msg">(Str{"Stopping"})}; }

        static void eval(In<"ts", SIGNAL> ts, Scalar<"msg", Str> msg,
                         EngineControlView engine, LoggerView log)
        {
            static_cast<void>(ts);
            log.info("stop_engine: {}", msg.value());
            engine.request_stop();
        }
    };

    namespace io_impl_detail
    {
        /** Python-style formatting (``impl/format_string.h``) over a packed
            structural bundle of arguments (positional entries are the
            leading unnamed fields in call order; kwargs carry names). */
        [[nodiscard]] std::string format_bundle(std::string_view format, const TSInputView &packed);

        /** True when every packed argument is valid, or there are none: the
            default ``__strict__`` rule of ``format_``, which ``print_``,
            ``log_`` and the formatting ``assert_`` format through (runtime
            spec OP-8). There is no placeholder for a missing argument. */
        [[nodiscard]] bool format_arguments_ready(const TSInputView &packed);
    }  // namespace io_impl_detail

    /** ``__print_sink``: the runtime half of ``print_`` — formats the packed
        argument bundle into ``fmt`` and writes one line to stdout/stderr. */
    struct print_sink_impl
    {
        static constexpr auto name = "print_sink";

        static void eval(In<"fmt", TS<Str>> format, In<"args", TsVar<"A">, InputValidity::Unchecked> args,
                         Scalar<"to_stdout", Bool> to_stdout)
        {
            if (!io_impl_detail::format_arguments_ready(args.base())) { return; }
            io_write(io_impl_detail::format_bundle(format.value(), args.base()), to_stdout.value());
        }
    };

    /** ``__assert_sink``: the runtime half of the format-args ``assert_``. */
    struct assert_fmt_sink_impl
    {
        static constexpr auto name = "assert_fmt_sink";

        static void eval(In<"condition", TS<Bool>> condition, Scalar<"error_msg", Str> format,
                         In<"args", TsVar<"A">, InputValidity::Unchecked> args)
        {
            if (condition.value()) { return; }
            // Released hgraph formats the message with format_ and asserts
            // through a sink that needs that message: with an argument not
            // yet valid there is no message, and nothing is raised.
            if (!io_impl_detail::format_arguments_ready(args.base())) { return; }
            throw std::runtime_error(io_impl_detail::format_bundle(format.value(), args.base()));
        }
    };

    /** ``__log_sink``: formats the packed arguments and logs through the
        LOGGER injectable. Native levels use the spdlog 0..5 scale; Python's
        standard 10..50 levels are normalized onto the same scale. */
    namespace io_impl_detail
    {
        /** The engine time as released hgraph renders it in a log record:
            ``1970-01-01 00:00:00.000001``, microsecond precision, no zone. */
        [[nodiscard]] inline Str format_engine_time(DateTime when)
        {
            return fmt::format("{:%Y-%m-%d %H:%M:%S}", when);
        }
    }  // namespace io_impl_detail

    struct log_sink_impl
    {
        static constexpr auto name = "log_sink";

        static void eval(In<"fmt", TS<Str>> format, In<"args", TsVar<"A">, InputValidity::Unchecked> args,
                         Scalar<"level", Int> level, Scalar<"sample_count", Int> sample_count,
                         State<Int> ticks, LoggerView log, EvaluationClockView clock)
        {
            // Only a formatted message counts toward sample_count, as released
            // hgraph samples count(msg) over format_'s output.
            if (!io_impl_detail::format_arguments_ready(args.base())) { return; }
            const Int seen = ticks.get() + 1;
            ticks.set(seen);
            if (sample_count.value() > 1 && seen % sample_count.value() != 0) { return; }

            const Int raw_level = level.value();
            const auto lvl = static_cast<int>(raw_level >= 10 && raw_level <= 50 && raw_level % 10 == 0
                                                  ? raw_level / 10
                                                  : raw_level);
            if (!log.should_log(lvl)) { return; }
            // Released hgraph's sink is
            // ``logger.log(level, "[%s] %s", ts.last_modified_time, ts.value)``
            // (_impl/_operators/_graph_operators.py). The engine time is part
            // of the record, not of the handler's format: a simulation log is
            // unreadable without the tick it belongs to, and wall-clock
            // timestamps from the handler are not that. The node runs only on
            // a tick, so the evaluation time is the message's modified time.
            log.log(lvl, fmt::format("[{}] {}", io_impl_detail::format_engine_time(clock.evaluation_time()),
                                     io_impl_detail::format_bundle(format.value(), args.base())));
        }
    };

    // The in-memory record/replay/compare backends live in their own
    // discoverable home (``impl/record_replay_memory_impl.h``), the sibling of
    // the durable frame backend (hgraph-persistence, RFC 0025).

    /** ``null_sink`` implementation: a single generic sink that consumes ``ts`` and does nothing. */
    struct null_sink_impl
    {
        static void eval(In<"ts", TsVar<"S">> ts) { static_cast<void>(ts); }
    };

    namespace io_impl_detail
    {
        /** Build callable arguments from a packed structural bundle. The
            explicit count keeps keyword names independent of internal field
            labels. */
        [[nodiscard]] inline std::optional<std::vector<ValueCallArg>> callable_args(
            const TSInputView &packed, std::size_t positional_count)
        {
            auto bundle = const_cast<TSInputView &>(packed).as_bundle();
            if (positional_count > bundle.size())
            {
                throw std::logic_error("runtime callable positional count exceeds its packed arguments");
            }
            std::vector<ValueCallArg> result;
            result.reserve(bundle.size());
            std::size_t index = 0;
            for (auto [name, child] : bundle.items())
            {
                if (index < positional_count)
                {
                    if (!child.valid()) { return std::nullopt; }
                    result.emplace_back(child.value());
                }
                else if (child.valid()) { result.emplace_back(name, child.value()); }
                ++index;
            }
            return result;
        }
    }  // namespace io_impl_detail

    /** Invoke a ticking value callable and publish its typed result. */
    struct apply_value_callable_impl
    {
        static constexpr auto name = "apply_value_callable";

        static void eval(In<"fn", TS<ValueCallable>> fn,
                         In<"args", TsVar<"A">, InputValidity::Unchecked> args,
                         Scalar<"positional_count", Int> positional_count,
                         Out<TsVar<"O">> out)
        {
            const auto call_args = io_impl_detail::callable_args(
                args.base(), static_cast<std::size_t>(positional_count.value()));
            if (!call_args) { return; }
            const auto &erased = static_cast<const TSOutputView &>(out);
            Value result = fn.value().invoke(std::span<const ValueCallArg>{*call_args},
                                             erased.schema()->value_schema);
            if (result.has_value()) { out.apply(result.view()); }
        }
    };

    /** Invoke a ticking value callable for its side effect. */
    struct call_value_callable_impl
    {
        static constexpr auto name = "call_value_callable";

        static void eval(In<"fn", TS<ValueCallable>> fn,
                         In<"args", TsVar<"A">, InputValidity::Unchecked> args,
                         Scalar<"positional_count", Int> positional_count)
        {
            const auto call_args = io_impl_detail::callable_args(
                args.base(), static_cast<std::size_t>(positional_count.value()));
            if (!call_args) { return; }
            static_cast<void>(fn.value().invoke(std::span<const ValueCallArg>{*call_args}));
        }
    };

    namespace io_impl_detail
    {
        /** Pack positional format args (unnamed leading fields, call order)
            and kwargs (named fields) into one structural bundle. */
        [[nodiscard]] WiringPortRef pack_format_args(std::vector<WiringPortRef> positional,
                                                     std::vector<std::pair<std::string, WiringPortRef>> named);

        /** Refuse, at wiring, a format that cannot render the packed
            arguments: a wiring-time string, or a port when it is a constant
            lifted from one. */
        void check_format(std::string_view format, const WiringPortRef &packed);
        void check_format(const WiringPortRef &format, const WiringPortRef &packed);
    }  // namespace io_impl_detail

    /** Signature-only graph used to reflect the public variadic ``apply``
        shape. Registration replaces its wire closure because the resolved
        output schema must be passed to the packed runtime node. */
    struct apply_value_callable_signature
    {
        static constexpr auto name = "apply_value_callable_signature";

        static Port<void> compose(Wiring &, NamedPort<"fn", TS<ValueCallable>>,
                                  VarIn<"args", TsVar<"S">>, VarKwIn<"kwargs">)
        {
            throw std::logic_error("apply signature graph is not executable");
        }
    };

    /** ``call`` needs no output resolution and can use the ordinary graph
        compose path after packing its positional and keyword inputs. */
    struct call_value_callable_compose
    {
        static constexpr auto name = "call_value_callable_compose";

        static void compose(Wiring &w, NamedPort<"fn", TS<ValueCallable>> fn,
                            VarIn<"args", TsVar<"S">> positional,
                            VarKwIn<"kwargs"> kwargs)
        {
            WiringPortRef packed = io_impl_detail::pack_format_args(
                std::vector<WiringPortRef>{positional.begin(), positional.end()},
                std::vector<std::pair<std::string, WiringPortRef>>{kwargs.begin(), kwargs.end()});
            wire<call_value_callable_op>(w, fn, Port<void>{w, std::move(packed)},
                                         static_cast<Int>(positional.size()));
        }
    };

    /** ``print_(fmt, *args, **kwargs)`` — python-style formatting to
        stdout (``__std_out__=False`` writes stderr). */
    struct print_compose
    {
        static constexpr auto name = "print_compose";

        static auto compose(Wiring &w, NamedPort<"fmt", TS<Str>> fmt, VarIn<"args", TsVar<"B">> positional,
                            Scalar<"__std_out__", Bool> to_stdout, VarKwIn<"kwargs"> kwargs)
        {
            WiringPortRef packed = io_impl_detail::pack_format_args(
                std::vector<WiringPortRef>{positional.begin(), positional.end()},
                std::vector<std::pair<std::string, WiringPortRef>>{kwargs.begin(), kwargs.end()});
            io_impl_detail::check_format(fmt.erased(), packed);
            return wire<print_sink_op>(w, fmt, Port<void>{w, std::move(packed)}, to_stdout.value());
        }

        static auto defaults()
        {
            return std::tuple{arg<"__std_out__">(true)};
        }
    };

    /** ``log_(fmt, *args, level=..., sample_count=..., **kwargs)`` — pack the
        format inputs once at wiring time and delegate runtime work to the
        native logging sink. */
    struct log_compose
    {
        static constexpr auto name = "log_compose";

        static auto compose(Wiring &w, NamedPort<"fmt", TS<Str>> fmt,
                            VarIn<"args", TsVar<"B">> positional,
                            Scalar<"level", Int> level,
                            Scalar<"sample_count", Int> sample_count,
                            VarKwIn<"kwargs"> kwargs)
        {
            WiringPortRef packed = io_impl_detail::pack_format_args(
                std::vector<WiringPortRef>{positional.begin(), positional.end()},
                std::vector<std::pair<std::string, WiringPortRef>>{kwargs.begin(), kwargs.end()});
            io_impl_detail::check_format(fmt.erased(), packed);
            return wire<log_sink_op>(w, fmt, Port<void>{w, std::move(packed)},
                                     level.value(), sample_count.value());
        }

        static auto defaults()
        {
            return std::tuple{arg<"level">(Int{2}), arg<"sample_count">(Int{1})};
        }
    };

    /** ``assert_(condition, error_msg)`` — throw ``error_msg`` when the
        condition ticks false. */
    struct assert_plain_impl
    {
        static constexpr auto name = "assert_plain";

        static void eval(In<"condition", TS<Bool>> condition, Scalar<"error_msg", Str> message)
        {
            if (!condition.value()) { throw std::runtime_error(std::string{message.value()}); }
        }
    };

    /** ``assert_(condition, fmt, *args, **kwargs)`` — the format-args form. */
    struct assert_fmt_compose
    {
        static constexpr auto name = "assert_fmt";

        static auto compose(Wiring &w, NamedPort<"condition", TS<Bool>> condition,
                            Scalar<"error_msg", Str> message, VarIn<"args", TsVar<"B">> positional,
                            VarKwIn<"kwargs"> kwargs)
        {
            WiringPortRef packed = io_impl_detail::pack_format_args(
                std::vector<WiringPortRef>{positional.begin(), positional.end()},
                std::vector<std::pair<std::string, WiringPortRef>>{kwargs.begin(), kwargs.end()});
            io_impl_detail::check_format(message.value(), packed);
            return wire<assert_fmt_op>(w, condition, message.value(), Port<void>{w, std::move(packed)});
        }
    };

    /** Register the I/O / debug operator overloads. */
    void register_io_operators();
}  // namespace hgraph::stdlib

#endif  // HGRAPH_LIB_STD_OPERATORS_IMPL_IO_IMPL_H
