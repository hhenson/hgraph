// The RFC 0024 loopback contract: the extension tests its own client
// against its own server on 127.0.0.1 — the curl client transport calls the
// Asio/Beast server transport inside one graph, HTTP and WebSocket both.

#include <hgraph/web/service.h>
#include <hgraph/web/value_builders.h>

#include <hgraph/lib/std/operators/conversion.h>
#include <hgraph/lib/std/operators/registration.h>
#include <hgraph/lib/std/operators/stream.h>
#include <hgraph/lib/std/std_nodes.h>
#include <hgraph/lib/testing/runtime_support.h>
#include <hgraph/lib/testing/eval_node.h>
#include <hgraph/runtime/runtime.h>
#include <hgraph/util/scope.h>

#include <atomic>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <set>
#include <utility>

namespace {
using namespace hgraph;
using namespace hgraph::web;
using namespace hgraph::testing;
using namespace std::chrono_literals;

void require(bool condition, std::string message) {
  if (!condition) {
    throw std::runtime_error(std::move(message));
  }
}

inline std::atomic<bool> http_triggered{false};
inline std::atomic<bool> ws_triggered{false};
inline std::atomic<bool> http_response_seen{false};
inline std::atomic<bool> http_failure_seen{false};
inline std::atomic<bool> ws_welcome_seen{false};
inline std::atomic<bool> server_saw_client_ping{false};
// NTLMv2 CHALLENGE_MESSAGE with server/domain target info and 128-bit negotiation.
// [MS-NLMP] 4.2.4.3: https://learn.microsoft.com/openspecs/windows_protocols/ms-nlmp/bc612491-fb0b-4829-91bc-7c6b95ff67fe
constexpr char ntlm_challenge[] =
    "NTLM TlRMTVNTUAACAAAADAAMADgAAAAzgoriASNFZ4mrze8AAAAAAAAAACQAJABEAAAA"
    "BgBwFwAAAA9TAGUAcgB2AGUAcgACAAwARABvAG0AYQBpAG4AAQAMAFMAZQByAHYAZQByAAAAAAA=";
inline bool auth_negotiate_seen{};
inline bool auth_token_seen{};
inline bool auth_header_seen{};
inline std::set<Int> welcomed_connections{};
inline Value observed_response{};
inline Value observed_failure{};
inline DateTime observed_response_time{MIN_DT};

void release_test_state() {
  observed_response = Value{};
  observed_failure = Value{};
}

void maybe_stop(NodeView &node) {
  if ((http_response_seen.load() || http_failure_seen.load()) &&
      ws_welcome_seen.load() && server_saw_client_ping.load() && welcomed_connections.size() == 2) {
    node.graph().executor().request_stop();
  }
}

struct HttpCallTrigger {
  static constexpr auto name = "web_client_loopback_http_trigger";

  static void eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked>
                       stats,
                   Out<TS<HttpClientRequest>> out) {
    if (!stats.valid() || !stats.modified() || http_triggered.load()) {
      return;
    }
    const Int port = stats.base()
                         .value()
                         .as_bundle()
                         .at("listening_port")
                         .checked_as<Int>();
    if (port == 0) {
      return;
    }
    http_triggered.store(true);
    const Value request = make_client_request(
        HttpMethod::Get,
        Str{"http://127.0.0.1:" + std::to_string(port) + "/echo/client"});
    out.apply(request.view());
  }
};

struct WsKeyTrigger {
  static constexpr auto name = "web_client_loopback_ws_trigger";

  static void eval(In<"stats", TS<WebServerStats>, InputValidity::Unchecked>
                       stats,
                   Out<TS<WsClientKey>> out) {
    if (!stats.valid() || !stats.modified() || ws_triggered.load()) {
      return;
    }
    const Int port = stats.base()
                         .value()
                         .as_bundle()
                         .at("listening_port")
                         .checked_as<Int>();
    if (port == 0) {
      return;
    }
    ws_triggered.store(true);
    const Value key = make_ws_client_key(
        Str{"ws://127.0.0.1:" + std::to_string(port) + "/live"});
    out.apply(key.view());
  }
};

struct CallResultCapture {
  static constexpr auto name = "web_client_loopback_result_capture";

  static void eval(NodeView node,
                   In<"result", HttpCallResult, InputValidity::Unchecked>
                       result) {
    auto response = result.template field<"response">();
    if (response.valid() && response.modified()) {
      observed_response = response.base().value().clone();
      observed_response_time = node.graph().evaluation_time();
      http_response_seen.store(true);
    }
    auto failure = result.template field<"failure">();
    if (failure.valid() && failure.modified()) {
      observed_failure = failure.base().value().clone();
      http_failure_seen.store(true);
    }
    maybe_stop(node);
  }
};

struct WsOpenCapture {
  static void eval(NodeView node, In<"output", WsClientOutput, InputValidity::Unchecked> output) {
    auto event = output.template field<"event">();
    if (event.valid() && event.modified()) {
      auto value = event.base().value().as_bundle();
      if (value.at("state").checked_as<WsConnectionState>() == WsConnectionState::Open) {
        welcomed_connections.insert(value.at("connection_id").checked_as<Int>());
        maybe_stop(node);
      }
    }
  }
};

struct WsConnected {
  static void eval(In<"output", WsClientOutput, InputValidity::Unchecked> output, Out<TS<Bool>> out) {
    auto event = output.template field<"event">();
    if (event.valid() && event.modified()) {
      out.set(event.base().value().as_bundle().at("state").checked_as<WsConnectionState>()
              == WsConnectionState::Open);
    }
  }
};

struct IndependentWsKey {
  static void eval(In<"key", TS<WsClientKey>> key, Out<TS<WsClientKey>> out) {
    const Value value = make_ws_client_key(
        key.base().value().as_bundle().at("url").checked_as<Str>(), {}, {}, "independent");
    out.apply(value.view());
  }
};

struct WsWelcomeCapture {
  static constexpr auto name = "web_client_loopback_ws_welcome";

  static void eval(NodeView node, In<"output", WsClientOutput, InputValidity::Unchecked> output) {
    auto frame = output.template field<"frame">();
    if (!frame.valid() || !frame.modified()) {
      return;
    }
    const auto fields = frame.base().value().as_bundle();
    if (fields.at("kind").checked_as<WsFrameKind>() == WsFrameKind::Text &&
        fields.at("text").checked_as<Str>() == Str{"welcome"}) {
      ws_welcome_seen.store(true);
      maybe_stop(node);
    }
  }
};

// Server side: echo responder plus the WS welcome-and-capture pair.
struct EchoId {
  static constexpr auto name = "web_client_loopback_echo_id";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<Int>> out) {
    auto request = routed.template field<"request">();
    if (request.valid() && request.modified()) {
      out.apply(request.base().value().as_bundle().at("request_id"));
    }
  }
};

struct EchoResponse {
  static constexpr auto name = "web_client_loopback_echo_response";

  static void eval(In<"routed", WebRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<HttpResponse>> out) {
    auto request = routed.template field<"request">();
    if (request.valid() && request.modified()) {
      bool authenticated = false;
      bool negotiate = false;
      const auto inbound = request.base().value().as_bundle().at("request").as_bundle();
      for (const auto item : inbound.at("headers").as_list()) {
        const auto header = item.as_bundle();
        const auto header_name = header.at("name").checked_as<Str>();
        if (header_name == "Authorization" || header_name == "authorization") {
          auth_header_seen = true;
          const auto token = header.at("value").checked_as<Str>();
          negotiate = token.starts_with("NTLM TlRMTVNTUAAB");
          authenticated = token.starts_with("NTLM TlRMTVNTUAAD");
        }
      }
      auth_negotiate_seen = auth_negotiate_seen || negotiate;
      auth_token_seen = auth_token_seen || authenticated;
      const Value response = authenticated
          ? make_response(Int{200}, {}, Bytes{"hello client"})
          : make_response(Int{401}, {{"WWW-Authenticate", negotiate ? ntlm_challenge : "NTLM"}}, Bytes{"challenge"});
      out.apply(response.view());
    }
  }
};

struct WsWelcomeId {
  static constexpr auto name = "web_client_loopback_ws_welcome_id";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<Int>> out) {
    auto event = routed.template field<"event">();
    if (event.valid() && event.modified()) {
      const auto fields = event.base().value().as_bundle();
      if (fields.at("state").checked_as<WsConnectionState>() ==
          WsConnectionState::Open) {
        out.apply(fields.at("connection_id"));
      }
    }
  }
};

struct WsWelcomeFrame {
  static constexpr auto name = "web_client_loopback_ws_welcome_frame";

  static void eval(In<"routed", WsRouteOutput, InputValidity::Unchecked>
                       routed,
                   Out<TS<WsFrame>> out) {
    auto event = routed.template field<"event">();
    if (event.valid() && event.modified() &&
        event.base().value().as_bundle().at("state").checked_as<
            WsConnectionState>() == WsConnectionState::Open) {
      const Value frame = make_text_frame("welcome");
      out.apply(frame.view());
    }
  }
};

struct ServerPingCapture {
  static constexpr auto name = "web_client_loopback_server_ping_capture";

  static void eval(NodeView node,
                   In<"routed", WsRouteOutput, InputValidity::Unchecked>
                       routed) {
    auto frame = routed.template field<"frame">();
    if (!frame.valid() || !frame.modified()) {
      return;
    }
    const auto inner =
        frame.base().value().as_bundle().at("frame").as_bundle();
    if (inner.at("text").checked_as<Str>() == Str{"ping-from-client"}) {
      server_saw_client_ping.store(true);
    }
    maybe_stop(node);
  }
};

template<bool Authenticate>
struct ClientLoopbackGraph {
  static constexpr auto name = "web_client_loopback_test_graph";

  static Port<HttpCallResult> compose(Wiring &w) {
    const auto server_path = service::path("web-loopback-server");
    const auto client_path = service::path("web-loopback-client");
    // Bind only once the route sinks have installed /echo/{name} and /live
    // (#2085): both sinks run in one cycle, so a stats sample carrying a
    // non-zero port reaches the triggers in a later cycle with both routes
    // live. Binding at start let a slow first cycle publish the port while
    // the routes were still missing, and the client call answered 404.
    register_server(w, server_path,
                    server_config()
                        .port(0)
                        .bind_deferred(true)
                        .request_timeout(2'000ms)
                        .stats_interval(50ms)
                        .build());
    register_client(w, client_path, client_config().build());

    auto stats = server_stats(w, server_path);

    // Server: /echo/{name} responder.
    auto echo_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/echo/{name}"));
    auto echoed = serve(w, server_path, echo_route);
    auto request_id = wire<EchoId>(w, echoed).as<TS<Int>>();
    auto response = wire<EchoResponse>(w, echoed).as<TS<HttpResponse>>();
    static_cast<void>(
        respond(w, server_path, respond_request(w, request_id, response)));

    // Server: /live WS welcome + inbound capture.
    auto ws_route = wire<stdlib::const_, TS<WebRoute>>(
        w, make_route(HttpMethod::Get, "/live", true));
    auto ws_output = ws_serve(w, server_path, ws_route);
    auto connection_id = wire<WsWelcomeId>(w, ws_output).as<TS<Int>>();
    auto welcome = wire<WsWelcomeFrame>(w, ws_output).as<TS<WsFrame>>();
    static_cast<void>(
        ws_send(w, server_path, ws_send_request(w, connection_id, welcome)));
    static_cast<void>(wire<ServerPingCapture>(w, ws_output));

    // Client: one HTTP call and two independent WS sessions.
    auto client_request = wire<HttpCallTrigger>(w, stats).as<TS<HttpClientRequest>>();
    auto result =
        http_request(w, client_path, http_client_call(w, client_request,
            wire<stdlib::const_, TS<HttpClientOptions>>(w, make_client_options(
                10'000, 30'000, true, 5, WebHttpVersionPolicy::Auto,
                Authenticate, Authenticate ? "user" : "", Authenticate ? "password" : ""))));
    static_cast<void>(wire<CallResultCapture>(w, result));

    auto ws_key = wire<WsKeyTrigger>(w, stats).as<TS<WsClientKey>>();
    auto ws_client_output = ws_connect(w, client_path, ws_key);
    static_cast<void>(wire<WsOpenCapture>(w, ws_client_output));
    auto independent_key = wire<IndependentWsKey>(w, ws_key).as<TS<WsClientKey>>();
    static_cast<void>(wire<WsOpenCapture>(w, ws_connect(w, client_path, independent_key)));
    static_cast<void>(wire<WsWelcomeCapture>(w, ws_client_output));
    // The frame arrives before connection: native gate queues it until Open;
    // sampling the key on frames avoids replay on key changes.
    auto early = wire<stdlib::const_, TS<WsFrame>>(w, make_text_frame("ping-from-client"));
    auto ready = wire<WsConnected>(w, ws_client_output).as<TS<Bool>>();
    auto ping = wire<stdlib::gate>(w, ready, early).as<TS<WsFrame>>();
    auto send_key = wire<stdlib::sample>(w, ping, ws_key).as<TS<WsClientKey>>();
    static_cast<void>(
        ws_client_send(w, client_path, ws_client_send_request(w, send_key, ping)));
    return result;
  }
};

template<bool Authenticate>
struct ClientLoopbackEvalGraph {
  static constexpr auto name = ClientLoopbackGraph<Authenticate>::name;
  static Port<TS<Bool>> compose(Wiring &w, Port<TS<Bool>> trigger) {
    static_cast<void>(ClientLoopbackGraph<Authenticate>::compose(w));
    // CallResultCapture and the WebSocket sinks observe the sparse real-time
    // loopback outputs directly. Return only the cycle-0 trigger through
    // eval_node so its dense output need not span real-time execution delay.
    return trigger;
  }
};
} // namespace

namespace {
template<bool Authenticate>
void run_loopback_once(TimeDelta start_lead = TimeDelta{0}) {
    http_triggered.store(false);
    ws_triggered.store(false);
    http_response_seen.store(false);
    auth_negotiate_seen = false;
    auth_token_seen = false;
    auth_header_seen = false;
    welcomed_connections.clear();
    http_failure_seen.store(false);
    ws_welcome_seen.store(false);
    server_saw_client_ping.store(false);
    observed_response = Value{};
    observed_failure = Value{};
    observed_response_time = MIN_DT;

    const DateTime now = wall_now();
    const DateTime start = now - start_lead;
    const auto trigger_ticks =
        eval_node_with_options<ClientLoopbackEvalGraph<Authenticate>>(
            EvalNodeRunOptions{.start_time = start,
                               .end_time = now + TimeDelta{20'000'000},
                               .mode = GraphExecutorMode::RealTime},
            std::vector<std::optional<Bool>>{true});

    require(trigger_ticks == std::vector<std::optional<Bool>>{true},
            "eval_node did not return only the cycle-0 trigger");
    require(http_response_seen.load(),
            std::string{"the client call did not complete"} +
                (http_failure_seen.load()
                     ? ": " + std::string{observed_failure.view()
                                              .as_bundle()
                                              .at("message")
                                              .checked_as<Str>()}
                     : ""));
    const TimeDelta dense_span_limit = MIN_TD * static_cast<Int>(max_dense_cycles);
    if (start_lead >= dense_span_limit) {
      require(observed_response_time >= start &&
                  static_cast<std::size_t>((observed_response_time - start) / MIN_TD) >=
                      max_dense_cycles,
              "delayed-start loopback response did not span past eval_node's dense cycle limit");
    }
    require(!http_failure_seen.load(),
            "the client call took the transport-failure arm");
    const auto response = observed_response.view().as_bundle();
    const Int status = response.at("status").checked_as<Int>();
    require(status == Int{Authenticate ? 200 : 401},
            "the loopback response status did not respect authentication opt-in (status=" +
                std::to_string(status) + ")");
    require(auth_negotiate_seen == Authenticate, "NTLM negotiation did not respect authentication opt-in");
    require(auth_token_seen == Authenticate, "NTLM response did not respect authentication opt-in");
    require(auth_header_seen == Authenticate, "Authorization header did not respect authentication opt-in");
    require(response.at("body").checked_as<Bytes>().data == (Authenticate ? "hello client" : "challenge"),
            "the loopback response body did not round-trip");
    require(welcomed_connections.size() == 2, "identities did not create independent WS connections");
    require(ws_welcome_seen.load(),
            "the WS client did not receive the welcome frame");
    require(server_saw_client_ping.load(),
            "the server did not receive the WS client's frame");
}
} // namespace

int main() {
  try {
    hgraph::stdlib::register_standard_operators();
    const auto release_state = hgraph::make_scope_exit(release_test_state);
    register_web_types();
    // Repeated authenticated and unauthenticated runs must survive earlier
    // graph teardown (the shape the Python suites execute).
    run_loopback_once<true>();
    run_loopback_once<false>();
    run_loopback_once<true>();
    run_loopback_once<false>();
    // Regression (#1969): a response arriving more than max_dense_cycles after
    // start_time must still be checked without overflowing eval_node's dense
    // output vector.
    run_loopback_once<true>(MIN_TD * static_cast<Int>(max_dense_cycles) + 100ms);
    std::cout << "hgraph-web client loopback tests passed\n";
    return 0;
  } catch (const std::exception &error) {
    std::cerr << "hgraph-web client loopback test failed: " << error.what()
              << '\n';
    return 1;
  }
}
