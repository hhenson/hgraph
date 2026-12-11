// Live loopback tier: the real Asio/Beast server transport serving a graph
// on 127.0.0.1, exercised by an independent Beast synchronous client so the
// transport is not trusted to test itself (RFC 0024, verification).  Port 0
// binds ephemerally; the bound port is discovered through the stats service.

#include <hgraph/web/service.h>
#include <hgraph/web/value_builders.h>

#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/registration.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/util/scope.h>

#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/websocket.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace {
using namespace hgraph;
using namespace hgraph::web;
using namespace hgraph::testing;
using namespace std::chrono_literals;

namespace asio = boost::asio;
namespace beast = boost::beast;
namespace bhttp = boost::beast::http;
namespace bws = boost::beast::websocket;
using tcp = asio::ip::tcp;

void require(bool condition, std::string message) {
  if (!condition) {
    throw std::runtime_error(std::move(message));
  }
}

[[nodiscard]] GraphExecutorValue start_realtime(GraphBuilder builder,
                                                TimeDelta duration) {
  const DateTime start = wall_now();
  GraphExecutorBuilder executor_builder;
  executor_builder.graph_builder(std::move(builder))
      .mode(GraphExecutorMode::RealTime)
      .start_time(start)
      .end_time(start + duration);
  return executor_builder.make_executor();
}

inline std::atomic<int> listening_port{0};
inline std::atomic<int> close_test_port{0};
inline std::atomic<int> static_file_port{0};
inline std::atomic<int> observed_query_count{0};
inline std::atomic<int> observed_dup_header_count{0};
inline std::atomic<int> respond_delivered_count{0};
inline std::atomic<int> ws_open_count{0};
inline std::atomic<int> ws_frame_count{0};
inline std::atomic<int> ws_closed_count{0};
inline std::atomic<int> ws_server_closed_count{0};
inline std::atomic<int> ws_server_failed_count{0};
inline std::atomic<Int> ws_server_close_code{0};
inline Value observed_ws_frame{};
inline std::filesystem::path static_file_path{};
inline std::filesystem::path static_directory_root{};

void release_test_state() { observed_ws_frame = Value{}; }

struct StatsCapture {
  static constexpr auto name = "web_loopback_stats_capture";

  static void eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked>
                       stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    listening_port.store(static_cast<int>(stats.base()
                                              .value()
                                              .as_bundle()
                                              .at("listening_port")
                                              .checked_as<Int>()));
  }
};

struct CloseStatsCapture {
  static constexpr auto name = "web_loopback_close_stats_capture";

  static void
  eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked> stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    close_test_port.store(static_cast<int>(stats.base()
                                               .value()
                                               .as_bundle()
                                               .at("listening_port")
                                               .checked_as<Int>()));
  }
};

struct StaticStatsCapture {
  static constexpr auto name = "web_loopback_static_stats_capture";

  static void
  eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked> stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    static_file_port.store(static_cast<int>(stats.base()
                                                .value()
                                                .as_bundle()
                                                .at("listening_port")
                                                .checked_as<Int>()));
  }
};

struct EchoId {
  static constexpr auto name = "web_loopback_echo_id";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<Int>> out) {
    auto request = routed.template field<"request">();
    if (!request.valid() || !request.modified()) {
      return;
    }
    const auto fields = request.base().value().as_bundle();
    const auto inner = fields.at("request").as_bundle();
    observed_query_count.store(
        static_cast<int>(inner.at("query").as_list().size()));
    int duplicates = 0;
    for (const auto header : inner.at("headers").as_list()) {
      if (header.as_bundle().at("name").checked_as<Str>() == Str{"X-Dup"}) {
        ++duplicates;
      }
    }
    observed_dup_header_count.store(duplicates);
    out.apply(fields.at("request_id"));
  }
};

struct EchoResponse {
  static constexpr auto name = "web_loopback_echo_response";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<HttpResponse>> out) {
    auto request = routed.template field<"request">();
    if (!request.valid() || !request.modified()) {
      return;
    }
    const auto inner =
        request.base().value().as_bundle().at("request").as_bundle();
    Str name_param{};
    for (const auto param : inner.at("path_params").as_list()) {
      const auto fields = param.as_bundle();
      if (fields.at("name").checked_as<Str>() == Str{"name"}) {
        name_param = fields.at("value").checked_as<Str>();
      }
    }
    const Value response = make_response(
        Int{200}, {{"X-Answered-By", "graph"}},
        Bytes{std::string{"hello "} + std::string{name_param}});
    out.apply(response.view());
  }
};

struct ReportCounter {
  static constexpr auto name = "web_loopback_report_counter";

  static void eval(In<"report", TS<WebDeliveryReport>,
                      InputValidity::Unchecked>
                       report) {
    if (report.valid() && report.modified() &&
        report.base().value().as_bundle().at("status").checked_as<
            WebDeliveryStatus>() == WebDeliveryStatus::Delivered) {
      ++respond_delivered_count;
    }
  }
};

struct TraileredId {
  static constexpr auto name = "web_loopback_trailered_id";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<Int>> out) {
    auto request = routed.template field<"request">();
    if (request.valid() && request.modified()) {
      out.apply(request.base().value().as_bundle().at("request_id"));
    }
  }
};

struct TraileredResponse {
  static constexpr auto name = "web_loopback_trailered_response";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<HttpResponse>> out) {
    auto request = routed.template field<"request">();
    if (request.valid() && request.modified()) {
      const Value response =
          make_response(Int{200}, {}, Bytes{"trailered-body"},
                        {{"X-Trail", "checksum-1"}});
      out.apply(response.view());
    }
  }
};

struct NullRouteSink {
  static constexpr auto name = "web_loopback_null_route_sink";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>) {}
};

struct WsWelcomeId {
  static constexpr auto name = "web_loopback_ws_welcome_id";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<Int>> out) {
    auto event = routed.template field<"event">();
    if (!event.valid() || !event.modified()) {
      return;
    }
    const auto fields = event.base().value().as_bundle();
    const auto state = fields.at("state").checked_as<WsConnectionState>();
    if (state == WsConnectionState::Open) {
      ++ws_open_count;
      out.apply(fields.at("connection_id"));
    } else if (state == WsConnectionState::Closed) {
      ++ws_closed_count;
    }
  }
};

struct WsWelcomeFrame {
  static constexpr auto name = "web_loopback_ws_welcome_frame";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<WsFrame>> out) {
    auto event = routed.template field<"event">();
    if (!event.valid() || !event.modified()) {
      return;
    }
    if (event.base().value().as_bundle().at("state").checked_as<
            WsConnectionState>() == WsConnectionState::Open) {
      const Value frame = make_text_frame("welcome");
      out.apply(frame.view());
    }
  }
};

struct WsFrameCapture {
  static constexpr auto name = "web_loopback_ws_frame_capture";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked>
                       routed) {
    auto frame = routed.template field<"frame">();
    if (frame.valid() && frame.modified()) {
      observed_ws_frame = frame.base().value().clone();
      ++ws_frame_count;
    }
  }
};

struct WsServerCloseId {
  static constexpr auto name = "web_loopback_ws_server_close_id";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked> routed,
                   Out<TS<Int>> out) {
    auto event = routed.template field<"event">();
    if (!event.valid() || !event.modified()) {
      return;
    }
    const auto fields = event.base().value().as_bundle();
    const auto state = fields.at("state").checked_as<WsConnectionState>();
    if (state == WsConnectionState::Open) {
      out.apply(fields.at("connection_id"));
    } else if (state == WsConnectionState::Closed) {
      ++ws_server_closed_count;
      ws_server_close_code.store(fields.at("close_code").checked_as<Int>());
    } else if (state == WsConnectionState::Failed) {
      ++ws_server_failed_count;
    }
  }
};

struct WsServerCloseFrame {
  static constexpr auto name = "web_loopback_ws_server_close_frame";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked> routed,
                   Out<TS<WsFrame>> out) {
    auto event = routed.template field<"event">();
    if (!event.valid() || !event.modified() ||
        event.base()
                .value()
                .as_bundle()
                .at("state")
                .checked_as<WsConnectionState>() != WsConnectionState::Open) {
      return;
    }
    const Value frame = make_close_frame(1000, Str{"graph requested close"});
    out.apply(frame.view());
  }
};

struct LoopbackGraph {
  static constexpr auto name = "web_loopback_test_graph";

  static void compose(Wiring &w) {
    // The two route-serving servers bind only once their route sinks have
    // run (#2088): the port the test waits for then implies the routes are
    // live. Binding at start let a slow first cycle publish the port before
    // the routes, and a request or WS handshake answered 404. The static
    // server serves only listener configuration, present from start.
    const auto path = service::path("web-loopback");
    register_server(w, path,
                    server_config()
                        .port(0)
                        .bind_deferred(true)
                        .request_timeout(500ms)
                        .stats_interval(50ms)
                        .build());

    auto echo_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/echo/{name}"));
    auto echoed = serve(w, path, echo_route);
    auto request_id = wire<EchoId>(w, echoed).as<TS<Int>>();
    auto response = wire<EchoResponse>(w, echoed).as<TS<HttpResponse>>();
    auto reports = respond(w, path, respond_request(w, request_id, response));
    static_cast<void>(wire<ReportCounter>(w, reports));

    auto trailered_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/trailered"));
    auto trailered = serve(w, path, trailered_route);
    auto trailered_id = wire<TraileredId>(w, trailered).as<TS<Int>>();
    auto trailered_response =
        wire<TraileredResponse>(w, trailered).as<TS<HttpResponse>>();
    static_cast<void>(respond(
        w, path, respond_request(w, trailered_id, trailered_response)));

    auto black_hole = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/black-hole"));
    static_cast<void>(wire<NullRouteSink>(w, serve(w, path, black_hole)));

    auto ws_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/live", true));
    auto ws_output = ws_serve(w, path, ws_route);
    auto connection_id = wire<WsWelcomeId>(w, ws_output).as<TS<Int>>();
    auto welcome = wire<WsWelcomeFrame>(w, ws_output).as<TS<WsFrame>>();
    static_cast<void>(
        ws_send(w, path, ws_send_request(w, connection_id, welcome)));
    static_cast<void>(wire<WsFrameCapture>(w, ws_output));

    static_cast<void>(wire<StatsCapture>(w, server_stats(w, path)));

    // A one-record WS ingress lane is the sharp reservation-order case: the
    // terminal reservation must be taken first, forcing Open through the
    // guaranteed control lane.  The graph then initiates the close, which
    // must convert that reservation into exactly one terminal event.
    const auto close_path = service::path("web-loopback-server-close");
    register_server(w, close_path,
                    server_config()
                        .port(0)
                        .bind_deferred(true)
                        .ws_ingress_limits(1, 64 * 1024 * 1024)
                        .stats_interval(50ms)
                        .build());
    auto close_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/server-close", true));
    auto close_output = ws_serve(w, close_path, close_route);
    auto close_id = wire<WsServerCloseId>(w, close_output).as<TS<Int>>();
    auto close_frame =
        wire<WsServerCloseFrame>(w, close_output).as<TS<WsFrame>>();
    static_cast<void>(
        ws_send(w, close_path, ws_send_request(w, close_id, close_frame)));
    static_cast<void>(wire<CloseStatsCapture>(w, server_stats(w, close_path)));

    const auto static_path = service::path("web-loopback-static");
    register_server(
        w, static_path,
        server_config()
            .port(0)
            .stats_interval(50ms)
            .outbound_limits(1'000, 1'024)
            .static_file("/favicon.ico", static_file_path.string())
            .static_directory("/assets", static_directory_root.string())
            .build());
    static_cast<void>(
        wire<StaticStatsCapture>(w, server_stats(w, static_path)));
  }
};

[[nodiscard]] int await_listening_port() {
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < deadline) {
    if (const int port = listening_port.load(); port != 0) {
      return port;
    }
    std::this_thread::sleep_for(10ms);
  }
  throw std::runtime_error("the server did not report its listening port");
}

[[nodiscard]] int await_close_test_port() {
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < deadline) {
    if (const int port = close_test_port.load(); port != 0) {
      return port;
    }
    std::this_thread::sleep_for(10ms);
  }
  throw std::runtime_error(
      "the close-test server did not report its listening port");
}

[[nodiscard]] int await_static_file_port() {
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (std::chrono::steady_clock::now() < deadline) {
    if (const int port = static_file_port.load(); port != 0) {
      return port;
    }
    std::this_thread::sleep_for(10ms);
  }
  throw std::runtime_error(
      "the static-file server did not report its listening port");
}

[[nodiscard]] tcp::endpoint loopback_endpoint(int port) {
  return tcp::endpoint{asio::ip::make_address("127.0.0.1"),
                       static_cast<std::uint16_t>(port)};
}

[[nodiscard]] bhttp::response<bhttp::string_body>
sync_get(asio::io_context &ioc, int port, std::string_view target,
         std::vector<std::pair<std::string, std::string>> headers = {},
         bhttp::verb method = bhttp::verb::get) {
  beast::tcp_stream stream{ioc};
  stream.expires_after(5s);
  stream.connect(loopback_endpoint(port));
  bhttp::request<bhttp::string_body> request{method, std::string{target}, 11};
  request.set(bhttp::field::host, "127.0.0.1");
  for (const auto &[name, value] : headers) {
    request.insert(name, value);
  }
  bhttp::write(stream, request);
  beast::flat_buffer buffer;
  bhttp::response_parser<bhttp::string_body> parser;
  // The parser cannot know the request verb; a HEAD response advertises a
  // length it will not send.
  parser.skip(method == bhttp::verb::head);
  bhttp::read(stream, buffer, parser);
  beast::error_code ec;
  static_cast<void>(
      stream.socket().shutdown(tcp::socket::shutdown_both, ec));
  return parser.release();
}

inline std::atomic<int> teardown_idle_port{0};

struct IdleTeardownStatsCapture {
  static constexpr auto name = "web_loopback_idle_teardown_stats_capture";

  static void eval(NodeView node,
                   In<"stats", TS<WebServerStats>, InputValidity::Unchecked>
                       stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    const int port = static_cast<int>(stats.base()
                                          .value()
                                          .as_bundle()
                                          .at("listening_port")
                                          .checked_as<Int>());
    if (port != 0) {
      teardown_idle_port.store(port, std::memory_order_release);
      node.graph().executor().request_stop();
    }
  }
};

struct IdleTeardownGraph {
  static constexpr auto name = "web_loopback_idle_teardown_graph";

  static void compose(Wiring &w) {
    const auto path = service::path("web-loopback-idle-teardown");
    register_server(w, path,
                    server_config()
                        .port(0)
                        .io_threads(2)
                        .stats_interval(10ms)
                        .build());
    static_cast<void>(
        wire<IdleTeardownStatsCapture>(w, server_stats(w, path)));
  }
};

inline std::atomic<int> forced_teardown_port{0};
inline std::atomic<Int> forced_teardown_connections{0};

struct ForcedTeardownStatsCapture {
  static constexpr auto name = "web_loopback_forced_teardown_stats_capture";

  static void
  eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked> stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    const auto fields = stats.base().value().as_bundle();
    const int port = static_cast<int>(fields.at("listening_port").checked_as<Int>());
    if (port != 0) {
      forced_teardown_port.store(port, std::memory_order_release);
    }
    forced_teardown_connections.store(
        fields.at("connection_count").checked_as<Int>(),
        std::memory_order_release);
  }
};

struct ForcedTeardownGraph {
  static constexpr auto name = "web_loopback_forced_teardown_graph";

  static void compose(Wiring &w) {
    const auto path = service::path("web-loopback-forced-teardown");
    register_server(w, path,
                    server_config()
                        .port(0)
                        .io_threads(2)
                        .stats_interval(10ms)
                        .shutdown_drain_timeout(0ms)
                        .build());
    auto route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/stalled"));
    static_cast<void>(wire<NullRouteSink>(w, serve(w, path, route)));
    static_cast<void>(
        wire<ForcedTeardownStatsCapture>(w, server_stats(w, path)));
  }
};

void test_listener_teardown_releases_strand_service() {
  // Repeatedly start an accepting listener with no client connections and stop
  // it as soon as the bound port is reported. Stopping io_context_ before the
  // pending async_accept / stop_accepting handlers drain strands the listener
  // and its strand_executor_service in a reference cycle under LeakSanitizer.
  for (int iteration = 0; iteration != 5; ++iteration) {
    teardown_idle_port.store(0, std::memory_order_release);
    auto executor = start_realtime(
        build_graph<IdleTeardownGraph>(WiringOptions{.is_realtime = true}),
        TimeDelta{5'000'000});
    auto view = executor.view();
    view.run();
    require(teardown_idle_port.load(std::memory_order_acquire) != 0,
            "idle teardown server did not report its listening port");
  }

  // Also exercise forced teardown when shutdown_drain_timeout expires while a
  // client connection is still open mid-request: tearing down io_context_ must
  // release stranded connection and listener handlers without leaking or UAF.
  forced_teardown_port.store(0, std::memory_order_release);
  forced_teardown_connections.store(0, std::memory_order_release);
  auto executor = start_realtime(
      build_graph<ForcedTeardownGraph>(WiringOptions{.is_realtime = true}),
      TimeDelta{5'000'000});
  auto view = executor.view();
  AsyncGraphExecutorRun runner{view};

  const auto deadline = std::chrono::steady_clock::now() + 5s;
  int port = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    port = forced_teardown_port.load(std::memory_order_acquire);
    if (port != 0) {
      break;
    }
    std::this_thread::sleep_for(10ms);
  }
  require(port != 0, "forced teardown server did not report its listening port");

  asio::io_context client_ioc;
  beast::tcp_stream stalled_client{client_ioc};
  stalled_client.expires_after(5s);
  stalled_client.connect(loopback_endpoint(port));
  // Send incomplete headers so the server's ServerConnection remains blocked
  // in async_read_header while shutdown_drain_timeout(0ms) forces teardown.
  const std::string partial_request =
      "GET /stalled HTTP/1.1\r\nHost: 127.0.0.1\r\n";
  asio::write(stalled_client, asio::buffer(partial_request));

  const auto accept_deadline = std::chrono::steady_clock::now() + 5s;
  while (forced_teardown_connections.load(std::memory_order_acquire) == 0 &&
         std::chrono::steady_clock::now() < accept_deadline) {
    std::this_thread::sleep_for(10ms);
  }
  require(forced_teardown_connections.load(std::memory_order_acquire) >= 1,
          "forced teardown server did not observe the stalled client connection");

  view.request_stop();
  runner.join();

  beast::error_code ec;
  static_cast<void>(
      stalled_client.socket().shutdown(tcp::socket::shutdown_both, ec));
  static_cast<void>(stalled_client.socket().close(ec));
}

// Reserve an ephemeral 127.0.0.1 port and keep the probe acceptor bound across
// graph wiring/executor construction so the reservation is released only right
// before the shared-port servers start.  Omitting SO_REUSEADDR avoids selecting
// a port already in TIME_WAIT or bound by another 127.0.0.1 socket.
class ReservedLoopbackPort {
public:
  ReservedLoopbackPort() {
    const tcp::endpoint endpoint{asio::ip::make_address("127.0.0.1"), 0};
    acceptor_.open(endpoint.protocol());
    acceptor_.bind(endpoint);
    port_ = static_cast<int>(acceptor_.local_endpoint().port());
  }

  ~ReservedLoopbackPort() { release(); }

  ReservedLoopbackPort(const ReservedLoopbackPort &) = delete;
  ReservedLoopbackPort &operator=(const ReservedLoopbackPort &) = delete;

  [[nodiscard]] int port() const noexcept { return port_; }

  void release() noexcept {
    if (acceptor_.is_open()) {
      beast::error_code ec;
      static_cast<void>(acceptor_.close(ec));
    }
  }

private:
  asio::io_context ioc_{};
  tcp::acceptor acceptor_{ioc_};
  int port_{0};
};

// Background executor runner that reports early termination so readiness waits
// surface startup/bind exceptions immediately instead of timing out and
// discarding them during stack unwinding.
class TrackedExecutorRun {
public:
  explicit TrackedExecutorRun(GraphExecutorView &executor)
      : executor_(&executor),
        runner_([this, &executor] {
          try {
            executor.run();
          } catch (...) {
            std::lock_guard lock{error_mutex_};
            error_ = std::current_exception();
          }
          finished_.store(true, std::memory_order_release);
        }) {}

  TrackedExecutorRun(const TrackedExecutorRun &) = delete;
  TrackedExecutorRun &operator=(const TrackedExecutorRun &) = delete;

  ~TrackedExecutorRun() {
    if (!runner_.joinable()) {
      return;
    }
    executor_->request_stop();
    runner_.join();
  }

  [[nodiscard]] bool finished() const noexcept {
    return finished_.load(std::memory_order_acquire);
  }

  [[nodiscard]] std::exception_ptr join_and_capture() {
    if (runner_.joinable()) {
      runner_.join();
    }
    std::lock_guard lock{error_mutex_};
    return error_;
  }

  void join() {
    if (std::exception_ptr error = join_and_capture()) {
      std::rethrow_exception(error);
    }
  }

private:
  GraphExecutorView *executor_{nullptr};
  mutable std::mutex error_mutex_{};
  std::exception_ptr error_{};
  std::atomic<bool> finished_{false};
  std::thread runner_{};
};

inline std::atomic<int> shared_teardown_port{0};
inline std::atomic<int> shared_teardown_drain_ms{0};
inline std::atomic<int> shared_a_listening_port{0};
inline std::atomic<int> shared_b_listening_port{0};
// Shared listeners require identical configurations, so A and B read one flag.
inline std::atomic<bool> shared_bind_deferred{false};

struct NullWsSink {
  static constexpr auto name = "web_loopback_null_ws_sink";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked>) {}
};

struct SharedStatsCaptureA {
  static constexpr auto name = "web_loopback_shared_stats_capture_a";

  static void
  eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked> stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    const int port = static_cast<int>(stats.base()
                                          .value()
                                          .as_bundle()
                                          .at("listening_port")
                                          .checked_as<Int>());
    if (port != 0) {
      shared_a_listening_port.store(port, std::memory_order_release);
    }
  }
};

struct SharedStatsCaptureB {
  static constexpr auto name = "web_loopback_shared_stats_capture_b";

  static void
  eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked> stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    const int port = static_cast<int>(stats.base()
                                          .value()
                                          .as_bundle()
                                          .at("listening_port")
                                          .checked_as<Int>());
    if (port != 0) {
      shared_b_listening_port.store(port, std::memory_order_release);
    }
  }
};

struct SharedPortGraphA {
  static constexpr auto name = "web_loopback_shared_port_graph_a";

  static void compose(Wiring &w) {
    const auto path = service::path("web-loopback-shared-a");
    register_server(
        w, path,
        server_config()
            .bind_address("127.0.0.1")
            .port(shared_teardown_port.load(std::memory_order_acquire))
            .bind_deferred(shared_bind_deferred.load(std::memory_order_acquire))
            .io_threads(2)
            .stats_interval(10ms)
            .shutdown_drain_timeout(std::chrono::milliseconds{
                shared_teardown_drain_ms.load(std::memory_order_acquire)})
            .build());
    auto route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/shared-a"));
    static_cast<void>(wire<NullRouteSink>(w, serve(w, path, route)));
    auto ws_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/shared-ws-a", true));
    static_cast<void>(wire<NullWsSink>(w, ws_serve(w, path, ws_route)));
    static_cast<void>(wire<SharedStatsCaptureA>(w, server_stats(w, path)));
  }
};

struct SharedPortGraphB {
  static constexpr auto name = "web_loopback_shared_port_graph_b";

  static void compose(Wiring &w) {
    const auto path = service::path("web-loopback-shared-b");
    register_server(
        w, path,
        server_config()
            .bind_address("127.0.0.1")
            .port(shared_teardown_port.load(std::memory_order_acquire))
            .bind_deferred(shared_bind_deferred.load(std::memory_order_acquire))
            .io_threads(2)
            .stats_interval(10ms)
            .shutdown_drain_timeout(std::chrono::milliseconds{
                shared_teardown_drain_ms.load(std::memory_order_acquire)})
            .build());
    auto route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/shared-b"));
    static_cast<void>(wire<NullRouteSink>(w, serve(w, path, route)));
    static_cast<void>(wire<SharedStatsCaptureB>(w, server_stats(w, path)));
  }
};

enum class SharedReadyOutcome {
  Ready,
  RunnerExited,
  TimedOut,
};

struct SharedReadyResult {
  SharedReadyOutcome outcome{SharedReadyOutcome::TimedOut};
  std::exception_ptr error{};
  int observed_a{0};
  int observed_b{0};
  bool a_finished{false};
  bool b_finished{false};
};

[[nodiscard]] bool is_confirmed_bind_collision(std::exception_ptr error) {
  if (!error) {
    return false;
  }
  try {
    std::rethrow_exception(error);
  } catch (const std::exception &failure) {
    const std::string_view message{failure.what()};
    if (message.find("bind:") == std::string_view::npos) {
      return false;
    }
    const std::string in_use =
        beast::error_code{asio::error::address_in_use}.message();
    if (!in_use.empty() && message.find(in_use) != std::string_view::npos) {
      return true;
    }
#if defined(_WIN32)
    const std::string access_denied =
        beast::error_code{asio::error::access_denied}.message();
    if (!access_denied.empty() &&
        message.find(access_denied) != std::string_view::npos) {
      return true;
    }
#endif
    return false;
  } catch (...) {
    return false;
  }
}

[[nodiscard]] SharedReadyResult
wait_for_shared_ready(int expected_port, GraphExecutorView &view_a,
                      TrackedExecutorRun &runner_a, GraphExecutorView &view_b,
                      TrackedExecutorRun &runner_b,
                      std::chrono::steady_clock::time_point deadline =
                          std::chrono::steady_clock::now() + 5s) {
  SharedReadyOutcome outcome = SharedReadyOutcome::TimedOut;
  while (std::chrono::steady_clock::now() < deadline) {
    if (runner_a.finished() || runner_b.finished()) {
      outcome = SharedReadyOutcome::RunnerExited;
      break;
    }
    if (shared_a_listening_port.load(std::memory_order_acquire) ==
            expected_port &&
        shared_b_listening_port.load(std::memory_order_acquire) ==
            expected_port) {
      if (runner_a.finished() || runner_b.finished()) {
        outcome = SharedReadyOutcome::RunnerExited;
        break;
      }
      return SharedReadyResult{
          .outcome = SharedReadyOutcome::Ready,
          .observed_a = expected_port,
          .observed_b = expected_port,
      };
    }
    std::this_thread::sleep_for(5ms);
  }
  const bool a_finished = runner_a.finished();
  const bool b_finished = runner_b.finished();
  const int port_a = shared_a_listening_port.load(std::memory_order_acquire);
  const int port_b = shared_b_listening_port.load(std::memory_order_acquire);
  if (outcome == SharedReadyOutcome::TimedOut && port_a == expected_port &&
      port_b == expected_port && !a_finished && !b_finished) {
    return SharedReadyResult{
        .outcome = SharedReadyOutcome::Ready,
        .observed_a = port_a,
        .observed_b = port_b,
    };
  }
  view_a.request_stop();
  view_b.request_stop();
  std::exception_ptr first_error = runner_a.join_and_capture();
  if (std::exception_ptr second_error = runner_b.join_and_capture();
      !first_error) {
    first_error = second_error;
  }
  return SharedReadyResult{
      .outcome = outcome,
      .error = first_error,
      .observed_a = port_a,
      .observed_b = port_b,
      .a_finished = a_finished,
      .b_finished = b_finished,
  };
}

// Waits for A alone to report the bound port. With a deferred bind and B not
// yet started, only A's route sinks can bind the shared listener, so the port
// implies A's HTTP and WS routes are installed.
[[nodiscard]] SharedReadyResult
wait_for_shared_a_ready(int expected_port, GraphExecutorView &view_a,
                        TrackedExecutorRun &runner_a,
                        std::chrono::steady_clock::time_point deadline) {
  SharedReadyOutcome outcome = SharedReadyOutcome::TimedOut;
  while (std::chrono::steady_clock::now() < deadline) {
    if (runner_a.finished()) {
      outcome = SharedReadyOutcome::RunnerExited;
      break;
    }
    if (shared_a_listening_port.load(std::memory_order_acquire) ==
        expected_port) {
      return SharedReadyResult{
          .outcome = SharedReadyOutcome::Ready,
          .observed_a = expected_port,
      };
    }
    std::this_thread::sleep_for(5ms);
  }
  const bool a_finished = runner_a.finished();
  const int port_a = shared_a_listening_port.load(std::memory_order_acquire);
  view_a.request_stop();
  return SharedReadyResult{
      .outcome = outcome,
      .error = runner_a.join_and_capture(),
      .observed_a = port_a,
      .a_finished = a_finished,
  };
}

void require_shared_ready(int expected_port, const SharedReadyResult &result) {
  if (result.outcome == SharedReadyOutcome::Ready) {
    return;
  }
  if (result.error) {
    std::rethrow_exception(result.error);
  }
  const char *reason =
      result.outcome == SharedReadyOutcome::RunnerExited
          ? "a shared-port server exited before readiness completed"
          : "shared-port servers did not both report the bound port";
  require(false,
          std::string{reason} +
              " (expected=" + std::to_string(expected_port) +
              ", a=" + std::to_string(result.observed_a) +
              ", b=" + std::to_string(result.observed_b) +
              ", a_finished=" + (result.a_finished ? "true" : "false") +
              ", b_finished=" + (result.b_finished ? "true" : "false") + ")");
}

void test_shared_port_concurrent_teardown() {
  // Exercise concurrent stops of two independent graphs sharing one listening
  // port: the last detacher must wait until every non-last detacher has
  // released its io_context-backed timers and pending work before tearing down
  // io_context_.
  constexpr int kMaxBindAttempts = 5;

  // Scenario 1: overlapping stops with a stalled WebSocket client on A so A
  // (the non-last detacher) remains inside its retire drain holding its timers
  // while B (the last detacher, with no connections of its own) stops. Closing
  // the client mid-drain across phases lets B finish draining and reach
  // teardown_io() while A's stop frame is still asleep holding its timers.
  //
  // The client's handshake needs A's /shared-ws-a route installed (#2088).
  // Both servers defer their bind to their route sinks and B starts only
  // after A reports the port, so no stats sample can publish the port before
  // A's routes are live.
  shared_bind_deferred.store(true, std::memory_order_release);
  const auto restore_bind =
      hgraph::make_scope_exit([] {
        shared_bind_deferred.store(false, std::memory_order_release);
      });
  for (int iteration = 0; iteration != 6; ++iteration) {
    for (int attempt = 0;; ++attempt) {
      ReservedLoopbackPort reserved_port;
      const int port = reserved_port.port();
      shared_teardown_port.store(port, std::memory_order_release);
      shared_teardown_drain_ms.store(200, std::memory_order_release);
      shared_a_listening_port.store(0, std::memory_order_release);
      shared_b_listening_port.store(0, std::memory_order_release);

      auto graph_a =
          build_graph<SharedPortGraphA>(WiringOptions{.is_realtime = true});
      auto graph_b =
          build_graph<SharedPortGraphB>(WiringOptions{.is_realtime = true});
      auto exec_a = start_realtime(std::move(graph_a), TimeDelta{5'000'000});
      auto exec_b = start_realtime(std::move(graph_b), TimeDelta{5'000'000});
      auto view_a = exec_a.view();
      auto view_b = exec_b.view();
      reserved_port.release();
      // One readiness deadline spans both waits.
      const auto ready_deadline = std::chrono::steady_clock::now() + 5s;
      TrackedExecutorRun runner_a{view_a};
      SharedReadyResult ready =
          wait_for_shared_a_ready(port, view_a, runner_a, ready_deadline);
      std::optional<TrackedExecutorRun> runner_b;
      if (ready.outcome == SharedReadyOutcome::Ready) {
        runner_b.emplace(view_b);
        ready = wait_for_shared_ready(port, view_a, runner_a, view_b,
                                      *runner_b, ready_deadline);
      }
      if (ready.outcome != SharedReadyOutcome::Ready) {
        if (attempt + 1 < kMaxBindAttempts &&
            is_confirmed_bind_collision(ready.error)) {
          continue;
        }
        require_shared_ready(port, ready);
      }

      asio::io_context client_ioc;
      bws::stream<beast::tcp_stream> stalled_ws{client_ioc};
      beast::get_lowest_layer(stalled_ws).expires_after(5s);
      beast::get_lowest_layer(stalled_ws).connect(loopback_endpoint(port));
      stalled_ws.handshake("127.0.0.1", "/shared-ws-a");

      // Stop A first so A detaches non-last and enters its retire drain loop
      // while stalled_ws ignores the close frame; offset B's stop by 5ms so B
      // becomes the last detacher with its 10ms poll phase staggered against A,
      // then close the client socket across the poll phase.
      view_a.request_stop();
      std::this_thread::sleep_for(5ms);
      view_b.request_stop();
      std::this_thread::sleep_for(
          std::chrono::milliseconds{30 + iteration * 2});

      beast::error_code ec;
      static_cast<void>(beast::get_lowest_layer(stalled_ws)
                            .socket()
                            .shutdown(tcp::socket::shutdown_both, ec));
      static_cast<void>(
          beast::get_lowest_layer(stalled_ws).socket().close(ec));

      runner_a.join();
      runner_b->join();
      break;
    }
  }

  // Scenario 2: rapid simultaneous stops with shutdown_drain_timeout(0ms)
  // stressing the race between non-last timer resets and last teardown_io().
  for (int iteration = 0; iteration != 8; ++iteration) {
    for (int attempt = 0;; ++attempt) {
      ReservedLoopbackPort reserved_port;
      const int port = reserved_port.port();
      shared_teardown_port.store(port, std::memory_order_release);
      shared_teardown_drain_ms.store(0, std::memory_order_release);
      shared_a_listening_port.store(0, std::memory_order_release);
      shared_b_listening_port.store(0, std::memory_order_release);

      auto graph_a =
          build_graph<SharedPortGraphA>(WiringOptions{.is_realtime = true});
      auto graph_b =
          build_graph<SharedPortGraphB>(WiringOptions{.is_realtime = true});
      auto exec_a = start_realtime(std::move(graph_a), TimeDelta{5'000'000});
      auto exec_b = start_realtime(std::move(graph_b), TimeDelta{5'000'000});
      auto view_a = exec_a.view();
      auto view_b = exec_b.view();
      reserved_port.release();
      TrackedExecutorRun runner_a{view_a};
      TrackedExecutorRun runner_b{view_b};
      const SharedReadyResult ready =
          wait_for_shared_ready(port, view_a, runner_a, view_b, runner_b);
      if (ready.outcome != SharedReadyOutcome::Ready) {
        if (attempt + 1 < kMaxBindAttempts &&
            is_confirmed_bind_collision(ready.error)) {
          continue;
        }
        require_shared_ready(port, ready);
      }

      if (iteration % 2 == 0) {
        view_a.request_stop();
        view_b.request_stop();
      } else {
        view_b.request_stop();
        view_a.request_stop();
      }

      runner_a.join();
      runner_b.join();
      break;
    }
  }
}

void test_shared_port_bind_failure_is_reported() {
  // Single-attempt regression: keep an occupying listener on 127.0.0.1 and
  // verify that concurrent shared-port startup ends the readiness wait on
  // runner completion (before the deadline), surfaces the bind collision
  // error, and reports no listening port.
  asio::io_context ioc;
  tcp::acceptor occupant{ioc};
  const tcp::endpoint endpoint{asio::ip::make_address("127.0.0.1"), 0};
  occupant.open(endpoint.protocol());
#if defined(_WIN32)
  const int exclusive = 1;
  require(::setsockopt(occupant.native_handle(), SOL_SOCKET,
                       SO_EXCLUSIVEADDRUSE,
                       reinterpret_cast<const char *>(&exclusive),
                       sizeof(exclusive)) == 0,
          "failed to enable SO_EXCLUSIVEADDRUSE on bind-failure occupant");
#endif
  occupant.bind(endpoint);
  occupant.listen(asio::socket_base::max_listen_connections);
  const int occupied_port = static_cast<int>(occupant.local_endpoint().port());

  shared_teardown_port.store(occupied_port, std::memory_order_release);
  shared_teardown_drain_ms.store(0, std::memory_order_release);
  shared_a_listening_port.store(0, std::memory_order_release);
  shared_b_listening_port.store(0, std::memory_order_release);

  auto graph_a =
      build_graph<SharedPortGraphA>(WiringOptions{.is_realtime = true});
  auto graph_b =
      build_graph<SharedPortGraphB>(WiringOptions{.is_realtime = true});
  auto exec_a = start_realtime(std::move(graph_a), TimeDelta{5'000'000});
  auto exec_b = start_realtime(std::move(graph_b), TimeDelta{5'000'000});
  auto view_a = exec_a.view();
  auto view_b = exec_b.view();

  SharedReadyResult result;
  {
    TrackedExecutorRun runner_a{view_a};
    TrackedExecutorRun runner_b{view_b};
    result =
        wait_for_shared_ready(occupied_port, view_a, runner_a, view_b, runner_b);
  }

  beast::error_code ec;
  static_cast<void>(occupant.close(ec));

  require(result.outcome == SharedReadyOutcome::RunnerExited,
          "shared-port bind failure did not end readiness on runner exit");
  require(is_confirmed_bind_collision(result.error),
          "shared-port bind failure did not surface a bind collision error");
  require(result.observed_a == 0 && result.observed_b == 0 &&
              shared_a_listening_port.load(std::memory_order_acquire) == 0 &&
              shared_b_listening_port.load(std::memory_order_acquire) == 0,
          "failed shared-port bind unexpectedly reported a listening port");

  bool rethrew_bind_error = false;
  try {
    require_shared_ready(occupied_port, result);
  } catch (const std::exception &error) {
    require(std::string_view{error.what()}.find("bind:") !=
                std::string_view::npos,
            "require_shared_ready did not rethrow the bind error: " +
                std::string{error.what()});
    rethrew_bind_error = true;
  }
  require(rethrew_bind_error,
          "require_shared_ready accepted a failed shared-port bind");
}

void test_shared_port_exited_runner_is_not_ready() {
  // Cover already-published (stale) ports when one runner has already exited:
  // wait_for_shared_ready must not report Ready and must stop/join the still
  // running sibling before returning RunnerExited.
  constexpr int kMaxBindAttempts = 5;
  for (int attempt = 0;; ++attempt) {
    ReservedLoopbackPort reserved_port;
    const int port = reserved_port.port();
    shared_teardown_port.store(port, std::memory_order_release);
    shared_teardown_drain_ms.store(0, std::memory_order_release);
    shared_a_listening_port.store(0, std::memory_order_release);
    shared_b_listening_port.store(0, std::memory_order_release);

    auto graph_a =
        build_graph<SharedPortGraphA>(WiringOptions{.is_realtime = true});
    auto graph_b =
        build_graph<SharedPortGraphB>(WiringOptions{.is_realtime = true});
    auto exec_a = start_realtime(std::move(graph_a), TimeDelta{5'000'000});
    auto exec_b = start_realtime(std::move(graph_b), TimeDelta{5'000'000});
    auto view_a = exec_a.view();
    auto view_b = exec_b.view();
    reserved_port.release();
    TrackedExecutorRun runner_a{view_a};
    TrackedExecutorRun runner_b{view_b};
    const SharedReadyResult initial =
        wait_for_shared_ready(port, view_a, runner_a, view_b, runner_b);
    if (initial.outcome != SharedReadyOutcome::Ready) {
      if (attempt + 1 < kMaxBindAttempts &&
          is_confirmed_bind_collision(initial.error)) {
        continue;
      }
      require_shared_ready(port, initial);
    }

    // Stop only A and wait until A has exited while both published port
    // atomics remain equal to `port` and B is still live.
    view_a.request_stop();
    const auto exit_deadline = std::chrono::steady_clock::now() + 5s;
    while (!runner_a.finished() &&
           std::chrono::steady_clock::now() < exit_deadline) {
      std::this_thread::sleep_for(5ms);
    }
    require(runner_a.finished(),
            "shared-port runner A did not exit before stale-port check");
    require(!runner_b.finished(),
            "shared-port runner B exited unexpectedly before stale-port check");

    const SharedReadyResult stale =
        wait_for_shared_ready(port, view_a, runner_a, view_b, runner_b);
    require(stale.outcome == SharedReadyOutcome::RunnerExited,
            "wait_for_shared_ready accepted stale ports from an exited runner");
    require(stale.observed_a == port && stale.observed_b == port,
            "stale-port check did not preserve the published port values");
    require(stale.a_finished,
            "stale-port check did not record runner A as already finished");
    require(runner_b.finished(),
            "wait_for_shared_ready did not stop and join the live sibling");

    bool rejected_stale = false;
    try {
      require_shared_ready(port, stale);
    } catch (const std::exception &) {
      rejected_stale = true;
    }
    require(rejected_stale,
            "require_shared_ready accepted stale ports after runner exit");
    break;
  }
}

inline std::atomic<int> natural_expiry_drain_ms{0};
inline std::atomic<int> natural_expiry_port{0};
inline std::atomic<Int> natural_expiry_connections{0};
inline std::mutex natural_expiry_stop_mutex{};
inline std::condition_variable natural_expiry_stop_cv{};
inline bool natural_expiry_stopping{false};

struct NaturalExpiryStatsCapture {
  static constexpr auto name = "web_loopback_natural_expiry_stats_capture";

  static void stop() {
    {
      std::lock_guard lock{natural_expiry_stop_mutex};
      natural_expiry_stopping = true;
    }
    natural_expiry_stop_cv.notify_all();
  }

  static void
  eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked> stats) {
    if (!stats.valid() || !stats.modified()) {
      return;
    }
    const auto fields = stats.base().value().as_bundle();
    const int port =
        static_cast<int>(fields.at("listening_port").checked_as<Int>());
    if (port != 0) {
      natural_expiry_port.store(port, std::memory_order_release);
    }
    natural_expiry_connections.store(
        fields.at("connection_count").checked_as<Int>(),
        std::memory_order_release);
  }
};

struct NaturalExpiryBodyGraph {
  static constexpr auto name = "web_loopback_natural_expiry_body_graph";

  static void compose(Wiring &w) {
    // The stalled bodies must reach read_body() with /late-body matched, so
    // the port is published only after the route sink has run (#2088).
    const auto path = service::path("web-loopback-natural-expiry-body");
    register_server(
        w, path,
        server_config()
            .port(0)
            .bind_deferred(true)
            .io_threads(2)
            .stats_interval(10ms)
            .shutdown_drain_timeout(std::chrono::milliseconds{
                natural_expiry_drain_ms.load(std::memory_order_acquire)})
            .build());
    auto route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Post, "/late-body"));
    static_cast<void>(wire<NullRouteSink>(w, serve(w, path, route)));
    static_cast<void>(
        wire<NaturalExpiryStatsCapture>(w, server_stats(w, path)));
  }
};

void test_body_completion_during_natural_expiry() {
  // Exercise already-matched HTTP requests whose bodies arrive across a
  // graph's natural end-of-run teardown (without request_stop()): pending
  // registration must be closed before tearing down io_context_ so a late
  // dispatch_http() cannot insert an owning ServerConnection reference into
  // pending_ that outlives io_context_.
  constexpr int kDrainTimeoutsMs[] = {0, 0, 20, 20};
  for (const int drain_ms : kDrainTimeoutsMs) {
    natural_expiry_drain_ms.store(drain_ms, std::memory_order_release);
    natural_expiry_port.store(0, std::memory_order_release);
    natural_expiry_connections.store(0, std::memory_order_release);
    {
      std::lock_guard lock{natural_expiry_stop_mutex};
      natural_expiry_stopping = false;
    }

    auto builder =
        build_graph<NaturalExpiryBodyGraph>(WiringOptions{.is_realtime = true});
    auto executor = start_realtime(std::move(builder), TimeDelta{400'000});
    auto view = executor.view();
    AsyncGraphExecutorRun runner{view};

    const auto port_deadline = std::chrono::steady_clock::now() + 5s;
    int port = 0;
    while (std::chrono::steady_clock::now() < port_deadline) {
      port = natural_expiry_port.load(std::memory_order_acquire);
      if (port != 0) {
        break;
      }
      std::this_thread::sleep_for(5ms);
    }
    require(port != 0,
            "natural expiry server did not report its listening port");

    constexpr std::size_t kClients = 24;
    asio::io_context client_ioc;
    std::vector<std::unique_ptr<beast::tcp_stream>> clients;
    clients.reserve(kClients);
    const std::string headers =
        "POST /late-body HTTP/1.1\r\n"
        "Host: 127.0.0.1\r\n"
        "Content-Length: 16\r\n"
        "Connection: close\r\n\r\n";
    for (std::size_t i = 0; i != kClients; ++i) {
      auto client = std::make_unique<beast::tcp_stream>(client_ioc);
      client->expires_after(5s);
      client->connect(loopback_endpoint(port));
      asio::write(*client, asio::buffer(headers));
      clients.push_back(std::move(client));
    }

    // Wait until the server has accepted all connections and parsed headers
    // (putting each connection into read_body() with route already matched).
    const auto accept_deadline = std::chrono::steady_clock::now() + 5s;
    while (natural_expiry_connections.load(std::memory_order_acquire) <
               static_cast<Int>(kClients) &&
           std::chrono::steady_clock::now() < accept_deadline) {
      std::this_thread::sleep_for(5ms);
    }
    require(natural_expiry_connections.load(std::memory_order_acquire) >=
                static_cast<Int>(kClients),
            "natural expiry server did not accept all body-stalled clients");

    // Wait until the downstream sink's stop() fires on natural end_time (right
    // before WebServerRuntime::stop() runs), then immediately stream body
    // completions across pending_ clearing, retirement, and teardown.
    {
      std::unique_lock lock{natural_expiry_stop_mutex};
      const bool stopped = natural_expiry_stop_cv.wait_for(
          lock, 5s, [] { return natural_expiry_stopping; });
      require(stopped, "natural expiry graph did not enter stop()");
    }
    const std::string body = "0123456789abcdef";
    for (auto &client : clients) {
      beast::error_code write_ec;
      static_cast<void>(asio::write(*client, asio::buffer(body), write_ec));
    }

    runner.join();

    for (auto &client : clients) {
      beast::error_code close_ec;
      static_cast<void>(
          client->socket().shutdown(tcp::socket::shutdown_both, close_ec));
      static_cast<void>(client->socket().close(close_ec));
    }
  }
}
} // namespace

int main() {
  try {
    hgraph::stdlib::register_standard_operators();
    const auto release_state = hgraph::make_scope_exit(release_test_state);
    register_web_types();
    static_file_path =
        std::filesystem::temp_directory_path() / "hgraph_web_loopback.ico";
    static_directory_root =
        std::filesystem::temp_directory_path() / "hgraph_web_loopback_assets";
    {
      std::ofstream output(static_file_path, std::ios::binary);
      output << "ICON";
      require(output.good(), "failed to create the static-file test asset");
    }
    std::filesystem::create_directories(static_directory_root / "nested");
    {
      std::ofstream output(static_directory_root / "nested" / "app.js",
                           std::ios::binary);
      output << "console.log('ok');";
      require(output.good(),
              "failed to create the static-directory test asset");
    }
    {
      std::ofstream output(static_directory_root / "large.bin",
                           std::ios::binary);
      std::string big(8 * 1024, '\0');
      for (std::size_t i = 0; i != big.size(); ++i) {
        big[i] = static_cast<char>('A' + static_cast<char>(i % 23));
      }
      output.write(big.data(), static_cast<std::streamsize>(big.size()));
      require(output.good(),
              "failed to create the large static test asset");
    }
    const auto remove_static_file = hgraph::make_scope_exit([] {
      std::error_code ec;
      std::filesystem::remove(static_file_path, ec);
      std::filesystem::remove_all(static_directory_root, ec);
    });

    auto executor =
        start_realtime(
            build_graph<LoopbackGraph>(WiringOptions{.is_realtime = true}),
            TimeDelta{30'000'000});
    auto view = executor.view();
    AsyncGraphExecutorRun runner{view};

    const int port = await_listening_port();
    const int server_close_port = await_close_test_port();
    const int favicon_port = await_static_file_port();
    asio::io_context ioc;

    {
      const auto response = sync_get(ioc, favicon_port, "/favicon.ico");
      require(response.result_int() == 200,
              "the static file route did not answer 200");
      require(response.body() == "ICON",
              "the static file body did not round-trip");
      require(response["Content-Type"] == "image/x-icon",
              "the static file content type was not inferred");
    }

    {
      const auto response =
          sync_get(ioc, favicon_port, "/favicon.ico", {}, bhttp::verb::head);
      require(response.result_int() == 200,
              "the static file HEAD did not answer 200");
      require(response.body().empty(),
              "the static file HEAD response carried a body");
      require(response["Content-Length"] == "4",
              "the static file HEAD did not advertise the entity length");
    }

    {
      const auto response = sync_get(ioc, favicon_port, "/assets/nested/app.js");
      require(response.result_int() == 200,
              "the static directory route did not answer 200");
      require(response.body() == "console.log('ok');",
              "the static directory body did not round-trip");
      require(response["Content-Type"] == "text/javascript; charset=utf-8",
              "the static directory content type was not inferred");
    }

    {
      const auto response =
          sync_get(ioc, favicon_port, "/assets/nested/app.js", {},
                   bhttp::verb::head);
      require(response.result_int() == 200,
              "the static directory HEAD did not answer 200");
      require(response.body().empty(),
              "the static directory HEAD response carried a body");
      require(response["Content-Length"] == "18",
              "the static directory HEAD did not advertise the entity length");
    }

    {
      const auto response =
          sync_get(ioc, favicon_port, "/assets/%2e%2e/app.js");
      require(response.result_int() == 404,
              "a static-directory traversal attempt did not answer 404");
    }

    {
      const auto response = sync_get(ioc, favicon_port, "/assets/large.bin");
      require(response.result_int() == 200,
              "the large static asset did not answer 200");
      require(response.body().size() == 8 * 1024,
              "the large static asset did not stream completely");
    }

    {
      const auto response =
          sync_get(ioc, port, "/echo/world?a=1&a=2",
                   {{"X-Dup", "one"}, {"X-Dup", "two"}});
      require(response.result_int() == 200,
              "echo route did not answer 200, got " +
                  std::to_string(response.result_int()));
      require(response.body() == "hello world",
              "path parameter did not round-trip: " + response.body());
      require(response["X-Answered-By"] == "graph",
              "response headers did not round-trip");
      require(observed_query_count.load() == 2,
              "multi-value query parameters were collapsed");
      require(observed_dup_header_count.load() == 2,
              "duplicate request headers were collapsed");
    }

    {
      const auto response = sync_get(ioc, port, "/missing");
      require(response.result_int() == 404,
              "an unmatched route did not answer 404");
    }

    {
      // HEAD advertises the entity's length but carries no body.
      const auto response = sync_get(ioc, port, "/echo/head", {},
                                     bhttp::verb::head);
      require(response.result_int() == 200, "HEAD did not answer 200");
      require(response.body().empty(), "a HEAD response carried a body");
      require(response["Content-Length"] == "10",
              "HEAD did not advertise the entity length");
    }

    {
      // Percent-encoded targets route AND surface decoded (%6C = 'l').
      const auto response = sync_get(ioc, port, "/echo/he%6Clo");
      require(response.result_int() == 200,
              "the percent-encoded target did not route");
      require(response.body() == "hello hello",
              "the path capture was not percent-decoded: " + response.body());
    }

    {
      // Malformed escapes are a client error, not an unmatched route.
      const auto response = sync_get(ioc, port, "/echo/%ZZ");
      require(response.result_int() == 400,
              "a malformed escape did not answer 400");
    }

    {
      // Graph-provided trailers arrive over chunked transfer.
      const auto response = sync_get(ioc, port, "/trailered");
      require(response.result_int() == 200, "trailered route did not answer");
      require(response.body() == "trailered-body",
              "the chunked body did not round-trip");
      require(response["X-Trail"] == "checksum-1",
              "the response trailer was not delivered");
    }

    {
      // No graph responder is wired for this route: the transport must
      // answer 503 at the request timeout, never hang (RFC 0024).
      const auto started = std::chrono::steady_clock::now();
      const auto response = sync_get(ioc, port, "/black-hole");
      const auto elapsed = std::chrono::steady_clock::now() - started;
      require(response.result_int() == 503,
              "an unanswered request did not receive the transport 503");
      require(elapsed < 4s, "the transport 503 took too long");
    }

    {
      bws::stream<beast::tcp_stream> ws{ioc};
      beast::get_lowest_layer(ws).expires_after(5s);
      beast::get_lowest_layer(ws).connect(loopback_endpoint(port));
      ws.handshake("127.0.0.1", "/live");
      beast::get_lowest_layer(ws).expires_never();

      beast::flat_buffer buffer;
      ws.read(buffer);
      require(ws.got_text(), "the welcome frame was not text");
      require(beast::buffers_to_string(buffer.data()) == "welcome",
              "the graph welcome frame did not arrive");

      ws.write(asio::buffer(std::string{"ping-from-client"}));
      const auto deadline = std::chrono::steady_clock::now() + 5s;
      while (ws_frame_count.load() == 0 &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(10ms);
      }
      require(ws_frame_count.load() == 1,
              "the client frame did not reach the graph");
      {
        const auto frame_fields = observed_ws_frame.view().as_bundle();
        require(frame_fields.at("frame")
                        .as_bundle()
                        .at("text")
                        .checked_as<Str>() == Str{"ping-from-client"},
                "the inbound WS frame payload was not preserved");
      }

      // A message larger than the transport's 64KB read chunk exercises
      // the incremental accounting path: several some-reads grow one
      // reservation and reassemble in accounted storage (review P1).
      std::string big(200'000, '\0');
      for (std::size_t i = 0; i != big.size(); ++i) {
        big[i] = static_cast<char>('a' + static_cast<char>(i % 23));
      }
      ws.binary(true);
      ws.write(asio::buffer(big));
      const auto big_deadline = std::chrono::steady_clock::now() + 5s;
      while (ws_frame_count.load() < 2 &&
             std::chrono::steady_clock::now() < big_deadline) {
        std::this_thread::sleep_for(10ms);
      }
      require(ws_frame_count.load() == 2,
              "the multi-chunk frame did not reach the graph");
      {
        const auto big_fields = observed_ws_frame.view().as_bundle();
        const auto received =
            big_fields.at("frame").as_bundle().at("data").checked_as<Bytes>();
        require(received.data == big,
                "the multi-chunk frame payload was not reassembled intact");
      }

      ws.close(bws::close_code::normal);
      const auto close_deadline = std::chrono::steady_clock::now() + 5s;
      while (ws_closed_count.load() == 0 &&
             std::chrono::steady_clock::now() < close_deadline) {
        std::this_thread::sleep_for(10ms);
      }
      require(ws_closed_count.load() == 1,
              "the orderly close did not reach the graph as a Closed event");
    }

    {
      bws::stream<beast::tcp_stream> ws{ioc};
      beast::get_lowest_layer(ws).expires_after(5s);
      beast::get_lowest_layer(ws).connect(loopback_endpoint(server_close_port));
      ws.handshake("127.0.0.1", "/server-close");

      beast::flat_buffer buffer;
      beast::error_code ec;
      ws.read(buffer, ec);
      require(ec == bws::error::closed,
              "the graph-initiated close did not reach the peer cleanly: " +
                  ec.message());

      const auto close_deadline = std::chrono::steady_clock::now() + 5s;
      while (ws_server_closed_count.load() == 0 &&
             ws_server_failed_count.load() == 0 &&
             std::chrono::steady_clock::now() < close_deadline) {
        std::this_thread::sleep_for(10ms);
      }
      // Both the read and close-write completions may run; give the losing
      // completion time to prove the exactly-once guard, not merely first
      // delivery.
      std::this_thread::sleep_for(100ms);
      require(ws_server_failed_count.load() == 0,
              "the graph-initiated close produced a Failed event");
      require(ws_server_closed_count.load() == 1,
              "the graph-initiated close did not produce exactly one Closed "
              "event");
      require(ws_server_close_code.load() == 1000,
              "the graph-initiated close code was not preserved");
    }

    require(respond_delivered_count.load() >= 1,
            "the respond delivery report did not tick");
    require(ws_open_count.load() == 1,
            "the WS open event did not tick exactly once");

    view.request_stop();
    runner.join();

    test_listener_teardown_releases_strand_service();
    test_shared_port_concurrent_teardown();
    test_shared_port_bind_failure_is_reported();
    test_shared_port_exited_runner_is_not_ready();
    test_body_completion_during_natural_expiry();

    std::cout << "hgraph-web loopback tests passed\n";
    return 0;
  } catch (const std::exception &error) {
    std::cerr << "hgraph-web loopback test failed: " << error.what() << '\n';
    return 1;
  }
}
