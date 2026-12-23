#include <hgraph/lib/std/operators/impl/io_impl.h>

#include <hgraph/lib/std/operators/impl/format_string.h>

namespace hgraph::stdlib
{
    void register_io_operators()
    {
        register_overload<debug_print, debug_print_impl>();
        register_overload<null_sink, null_sink_impl>();
        register_overload<stop_engine, stop_engine_impl>();
        register_overload<apply_value_callable_op, apply_value_callable_impl>();
        register_overload<call_value_callable_op, call_value_callable_impl>();

        OperatorImpl apply = make_operator_graph_impl<apply_value_callable_signature>(
            std::string{apply_op::name});
        const TypePattern output_pattern = apply.output;
        // The output of ``apply`` is the callable's declared result type when
        // the call requests none (a Python callable's return annotation):
        // resolved here, in the registry, rather than by an operator-name
        // branch in the wiring layer (RFC 0033, PR E). The callable is the
        // first argument, still a scalar at dispatch (lifted at wire).
        apply.default_resolver = [output_pattern](ResolutionMap &map, OperatorCallContext context) {
            if (output_pattern.kind != TypePattern::Kind::Var || map.find_ts(output_pattern.name) != nullptr ||
                context.args.empty() || context.args.front().kind != WiringArg::Kind::Scalar)
            {
                return;
            }
            const auto *callable = context.args.front().scalar_value.try_as<ValueCallable>();
            if (callable == nullptr) { return; }
            const ValueTypeMetaData *result = callable->output_schema();
            if (result != nullptr) { map.bind_ts(output_pattern.name, TypeRegistry::instance().ts(result)); }
        };
        apply.wire = [output_pattern](
                         Wiring &w, const ResolutionMap &resolution,
                         std::span<const WiringArg> args,
                         std::span<const std::pair<std::string, WiringPortRef>> kwargs)
            -> OperatorWireResult {
            if (args.empty()) { throw std::logic_error("apply resolved without a callable input"); }

            auto as_port = [&](const WiringArg &arg) {
                if (arg.kind == WiringArg::Kind::TimeSeries) { return arg.port; }
                const auto *schema = TypeRegistry::instance().ts(arg.scalar_value.schema());
                return operator_dispatch_detail::wire_scalar_const(w, arg, schema);
            };

            // This closure REPLACES the generated one, so it is also where the
            // deref rule has to be applied by hand - operator_dispatch never
            // sees these arguments. The declarations it stands in for are
            // apply_value_callable_signature's: VarIn<"args", TsVar<"S">> and
            // an untyped VarKwIn<"kwargs">, neither of which asks for a
            // reference. `fn` is left alone: it is passed on as an ordinary
            // named input below, where input adaptation handles it.
            using apply_args = VarIn<"args", TsVar<"S">>;

            WiringPortRef fn = as_port(args.front());
            std::vector<WiringPortRef> positional;
            positional.reserve(args.size() - 1);
            for (std::size_t index = 1; index < args.size(); ++index)
            {
                positional.push_back(
                    operator_dispatch_detail::value_argument<apply_args::schema_type>(as_port(args[index])));
            }
            std::vector<std::pair<std::string, WiringPortRef>> named{kwargs.begin(), kwargs.end()};
            for (auto &[name, port] : named)
            {
                static_cast<void>(name);
                port = operator_dispatch_detail::value_argument<void>(port);
            }
            const auto positional_count = static_cast<Int>(positional.size());
            WiringPortRef packed = io_impl_detail::pack_format_args(std::move(positional), std::move(named));

            const auto *output = ts_pattern_resolve(output_pattern, resolution);
            if (output == nullptr) { throw std::logic_error("apply output type is unresolved"); }
            const WiringArg inner[]{
                WiringArg{.kind = WiringArg::Kind::TimeSeries, .port = std::move(fn)},
                WiringArg{.kind = WiringArg::Kind::TimeSeries, .port = std::move(packed)},
                WiringArg{.kind = WiringArg::Kind::Scalar,
                          .scalar_value = Value{positional_count},
                          .scalar_meta = scalar_descriptor<Int>::value_meta()},
            };
            return wire_operator(w, apply_value_callable_op::name,
                                 std::span<const WiringArg>{inner}, true, output);
        };
        OperatorRegistry::instance().register_overload(std::move(apply));
        register_graph_overload<call_op, call_value_callable_compose>();
        // The in-memory record/replay/compare overloads (dense harness + sparse
        // absolute-time backends) are registered by
        // register_record_replay_memory_operators (impl/record_replay_memory_impl.h).
        register_overload<log_sink_op, log_sink_impl>();
        register_graph_overload<log_, log_compose>();
        register_overload<print_sink_op, print_sink_impl>();
        register_graph_overload<print_, print_compose>();
        register_overload<assert_, assert_plain_impl>();
        register_overload<assert_fmt_op, assert_fmt_sink_impl>();
        register_graph_overload<assert_, assert_fmt_compose>();
    }

    IoWriteFn &io_write_slot() noexcept
    {
        static IoWriteFn writer = [](std::string_view line, bool to_stdout) {
            if (to_stdout) { fmt::print("{}\n", line); }
            else { fmt::print(stderr, "{}\n", line); }
        };
        return writer;
    }

    void io_write(std::string_view line, bool to_stdout) { io_write_slot()(line, to_stdout); }

    namespace io_impl_detail
    {
        namespace
        {
            /** ``pack_format_args`` names a positional argument ``$<index>``. */
            [[nodiscard]] std::string positional_name(std::size_t index) { return fmt::format("${}", index); }

            template <typename Argument>
            [[nodiscard]] std::size_t positional_format_args(const std::vector<Argument> &arguments)
            {
                std::size_t count = 0;
                while (count < arguments.size() && arguments[count].name == positional_name(count)) { ++count; }
                return count;
            }
        }  // namespace

        std::string format_bundle(std::string_view format, const TSInputView &packed)
        {
            auto bundle = const_cast<TSInputView &>(packed).as_bundle();
            if (bundle.empty()) { return std::string{format}; }
            std::vector<FormatArgument> arguments;
            arguments.reserve(bundle.size());
            for (auto [name, child] : bundle.items())
            {
                // Callers format only once format_arguments_ready holds.
                if (!child.valid()) { throw std::logic_error("format argument is not valid"); }
                arguments.push_back(FormatArgument{name, child.value()});
            }
            return render_format_string(format, arguments, positional_format_args(arguments));
        }

        namespace
        {
            /** The types a packed structural bundle was built from. */
            [[nodiscard]] std::vector<FormatArgumentType> format_argument_types(const WiringPortRef &packed)
            {
                std::vector<FormatArgumentType> types;
                types.reserve(packed.schema->field_count());
                for (std::size_t index = 0; index < packed.schema->field_count(); ++index)
                {
                    const auto &field = packed.schema->fields()[index];
                    types.push_back(FormatArgumentType{field.name, field.type});
                }
                return types;
            }
        }  // namespace

        void check_format(std::string_view format, const WiringPortRef &packed)
        {
            const auto types = format_argument_types(packed);
            // With no arguments the text is written as it is, braces included.
            if (!types.empty()) { check_format_string(format, types, positional_format_args(types)); }
        }

        void check_format(const WiringPortRef &format, const WiringPortRef &packed)
        {
            const auto types = format_argument_types(packed);
            if (!types.empty()) { check_constant_format_string(format, types, positional_format_args(types)); }
        }

        bool format_arguments_ready(const TSInputView &packed)
        {
            auto bundle = const_cast<TSInputView &>(packed).as_bundle();
            return bundle.empty() || packed.all_valid();
        }

        WiringPortRef pack_format_args(std::vector<WiringPortRef> positional,
                                       std::vector<std::pair<std::string, WiringPortRef>> named)
        {
            std::vector<std::pair<std::string, const TSValueTypeMetaData *>> fields;
            std::vector<WiringPortRef> children;
            fields.reserve(positional.size() + named.size());
            children.reserve(positional.size() + named.size());
            std::size_t index = 0;
            for (WiringPortRef &port : positional)
            {
                fields.emplace_back(positional_name(index++), port.schema);
                children.push_back(std::move(port));
            }
            for (auto &[name, port] : named)
            {
                fields.emplace_back(name, port.schema);
                children.push_back(std::move(port));
            }
            const auto *schema = TypeRegistry::instance().un_named_tsb(fields);
            return WiringPortRef::structural_source(schema, std::move(children));
        }
    }  // namespace io_impl_detail
}  // namespace hgraph::stdlib
