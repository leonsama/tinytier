import time

from tinytier_testkit import (
    TestHarness,
    require_body_contains,
    require_relay_received_stream,
    require_status,
    resolve_binary_path,
    scenario_parser,
    wait_for_routed_peer,
    wait_for_http_success,
)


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
        origin = harness.start_origin("origin-node-d", "multipath-ok-from-node-d")
        node_d = harness.start_node("node-d")
        node_b = harness.start_node("node-b", peers=[f"ws://127.0.0.1:{node_d.listen_port}/"])
        node_c = harness.start_node("node-c", peers=[f"ws://127.0.0.1:{node_d.listen_port}/"])
        node_a = harness.start_node(
            "node-a",
            peers=[
                f"ws://127.0.0.1:{node_b.listen_port}/",
                f"ws://127.0.0.1:{node_c.listen_port}/",
            ],
        )
        time.sleep(args.settle_seconds)

        first_a_mark = node_a.process.mark()
        first_b_mark = node_b.process.mark()
        first_d_mark = node_d.process.mark()
        first = wait_for_http_success(
            node_a.http_port,
            f"http://node-d:{origin.port}/first-path",
            timeout=args.request_timeout,
        )
        require_status(first, 200, "multipath initial request")
        require_body_contains(first, "multipath-ok-from-node-d", "multipath initial request")
        wait_for_routed_peer(
            node_a.process,
            first_a_mark,
            ["node-b"],
            timeout=args.request_timeout,
            context="multipath initial request first hop",
        )
        wait_for_routed_peer(
            node_b.process,
            first_b_mark,
            ["node-d"],
            timeout=args.request_timeout,
            context="multipath initial request relay next hop",
        )
        require_relay_received_stream(
            node_b.process,
            first_b_mark,
            "node-a",
            timeout=args.request_timeout,
            context="multipath initial request relay inbound",
        )
        require_relay_received_stream(
            node_d.process,
            first_d_mark,
            "node-b",
            timeout=args.request_timeout,
            context="multipath initial request destination inbound",
        )

        node_b.process.stop()
        time.sleep(args.settle_seconds)

        second_a_mark = node_a.process.mark()
        second_c_mark = node_c.process.mark()
        second_d_mark = node_d.process.mark()
        second = wait_for_http_success(
            node_a.http_port,
            f"http://node-d:{origin.port}/after-failover",
            timeout=args.request_timeout,
        )
        require_status(second, 200, "multipath failover request")
        require_body_contains(second, "multipath-ok-from-node-d", "multipath failover request")
        wait_for_routed_peer(
            node_a.process,
            second_a_mark,
            ["node-c"],
            timeout=args.request_timeout,
            context="multipath failover request first hop",
        )
        wait_for_routed_peer(
            node_c.process,
            second_c_mark,
            ["node-d"],
            timeout=args.request_timeout,
            context="multipath failover request relay next hop",
        )
        require_relay_received_stream(
            node_c.process,
            second_c_mark,
            "node-a",
            timeout=args.request_timeout,
            context="multipath failover request relay inbound",
        )
        require_relay_received_stream(
            node_d.process,
            second_d_mark,
            "node-c",
            timeout=args.request_timeout,
            context="multipath failover request destination inbound",
        )
        print("MULTIPATH-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test multiple equal-length routes and failover")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()