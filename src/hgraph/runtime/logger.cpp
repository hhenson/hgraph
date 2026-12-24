#include <hgraph/runtime/logger.h>
#include <hgraph/types/static_node.h>

#include <spdlog/sinks/stdout_color_sinks.h>

#include <memory>
#include <mutex>
#include <utility>

namespace hgraph
{
    namespace
    {
        void emit_plain(spdlog::logger &logger,
                        spdlog::level::level_enum level,
                        std::string_view message,
                        NodePtr)
        {
            logger.log(spdlog::source_loc{}, level,
                       spdlog::string_view_t{message.data(), message.size()});
        }
    }

    bool LoggerView::should_log(int level) const noexcept
    {
        return logger_ != nullptr && logger_->should_log(clamp_level(level));
    }

    void LoggerView::log(int level, std::string_view message) const
    {
        if (logger_ == nullptr) { return; }
        const auto spd_level = clamp_level(level);
        if (!logger_->should_log(spd_level)) { return; }
        emit(spd_level, message);
    }

    int LoggerView::effective_level() const noexcept
    {
        if (logger_ == nullptr) { return static_cast<int>(spdlog::level::off); }
        if (ops_ != nullptr && ops_->effective_level_impl != nullptr)
        {
            return ops_->effective_level_impl(*logger_);
        }
        return static_cast<int>(logger_->level());
    }

    LoggerView static_node_detail::arg_provider<LoggerView>::get(const NodeView &node, DateTime)
    {
        const auto graph = node.graph();
        return LoggerView{graph.logger(), node.pointer(), graph.logger_ops()};
    }

    const LoggerOps &plain_logger_ops() noexcept
    {
        static const LoggerOps ops{.emit_impl = &emit_plain};
        return ops;
    }
}

namespace hgraph::log
{
    namespace
    {
        // Configuration-time state (a shared_ptr here is sanctioned: the
        // per-tick path only ever borrows the raw pointer via LoggerView).
        std::shared_ptr<spdlog::logger> g_logger;

        std::shared_ptr<spdlog::logger> make_default_logger()
        {
            if (auto existing = spdlog::get("hgraph")) { return existing; }
            // Not spdlog::stdout_color_mt: a template is a weak symbol, which
            // macOS may bind to the copy of another library in the process.
            // That copy registers in a registry of its own, and then neither
            // get() above nor drop() below finds the logger. The functions
            // used here all belong to the spdlog this library links.
            auto created = std::make_shared<spdlog::logger>(
                "hgraph", std::make_shared<spdlog::sinks::stdout_color_sink_mt>());
            spdlog::initialize_logger(created);
            return created;
        }
    }  // namespace

    spdlog::logger &logger()
    {
        return *shared_logger();
    }

    std::shared_ptr<spdlog::logger> shared_logger()
    {
        if (g_logger == nullptr) { g_logger = make_default_logger(); }
        return g_logger;
    }

    void set_logger(std::shared_ptr<spdlog::logger> logger)
    {
        g_logger = logger != nullptr ? std::move(logger) : make_default_logger();
    }

    void reset_logger()
    {
        // Drop from the spdlog registry too — make_default_logger() would
        // otherwise hand back the same instance with its stale sinks.
        spdlog::drop("hgraph");
        g_logger = nullptr;
    }
}  // namespace hgraph::log
