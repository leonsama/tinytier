import time

from tinytier_testkit import (
    TestHarness,
    read_sse_events_via_proxy,
    resolve_binary_path,
    scenario_parser,
)

try:
    import websocket
except ImportError as error:  # noqa: BLE001
    raise SystemExit(
        "Missing test dependency `websocket-client`. Run this scenario with `uv run --with-requirements test/requirements-longconn.txt python .\\test\\scenario_long_connections.py ...`."
    ) from error


def require_equal(actual, expected, context: str) -> None:
    if actual != expected:
        raise AssertionError(f"{context}: expected {expected!r}, got {actual!r}")


def run_scenario(args) -> None:
    binary = resolve_binary_path(args.binary)
    harness = TestHarness(
        binary=binary,
        token=args.token,
        log_level=args.log_level,
        startup_timeout=args.startup_timeout,
        request_timeout=args.request_timeout,
    )
    try:
        sse_events = ["sse-event-1", "sse-event-2", "sse-event-3"]
        sse_origin = harness.start_sse_origin("origin-sse-node-b", sse_events, event_delay=0.2)
        ws_origin = harness.start_websocket_origin("origin-ws-node-b", greeting="ws-ready")

        node_b = harness.start_node("node-b")
        node_a = harness.start_node("node-a", peers=[f"ws://127.0.0.1:{node_b.listen_port}/"])
        time.sleep(args.settle_seconds)

        received_sse_events = read_sse_events_via_proxy(
            node_a.http_port,
            f"http://node-b:{sse_origin.port}/events",
            timeout=args.request_timeout,
            expected_events=len(sse_events),
        )
        require_equal(received_sse_events, sse_events, "sse long-connection proxy")

        ws = websocket.create_connection(
            f"ws://node-b:{ws_origin.port}/ws",
            timeout=args.request_timeout,
            http_proxy_host="127.0.0.1",
            http_proxy_port=node_a.http_port,
            proxy_type="http",
        )
        try:
            greeting = ws.recv()
            require_equal(greeting, "ws-ready", "websocket greeting through proxy")
            ws.send("hello-over-proxy")
            echoed = ws.recv()
            require_equal(echoed, "echo:hello-over-proxy", "websocket echo through proxy")
        finally:
            ws.close()

        print("LONG-CONNECTION-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test ws and sse long-lived proxy connections")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()