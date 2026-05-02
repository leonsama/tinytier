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
        origin = harness.start_origin("origin-node-e", "shortest-fallback-ok-from-node-e")

        node_e = harness.start_node("node-e")
        node_b = harness.start_node("node-b", peers=[f"ws://127.0.0.1:{node_e.listen_port}/"])

        node_d = harness.start_node("node-d", peers=[f"ws://127.0.0.1:{node_e.listen_port}/"])
        node_c = harness.start_node("node-c", peers=[f"ws://127.0.0.1:{node_d.listen_port}/"])

        node_h = harness.start_node("node-h", peers=[f"ws://127.0.0.1:{node_e.listen_port}/"])
        node_g = harness.start_node("node-g", peers=[f"ws://127.0.0.1:{node_h.listen_port}/"])
        node_f = harness.start_node("node-f", peers=[f"ws://127.0.0.1:{node_g.listen_port}/"])

        node_a = harness.start_node(
            "node-a",
            peers=[
                f"ws://127.0.0.1:{node_b.listen_port}/",
                f"ws://127.0.0.1:{node_c.listen_port}/",
                f"ws://127.0.0.1:{node_f.listen_port}/",
            ],
        )

        time.sleep(args.settle_seconds + 1.5)
        target_url = f"http://node-e:{origin.port}/shortest-fallback"

        first_a_mark = node_a.process.mark()
        first_b_mark = node_b.process.mark()
        first_e_mark = node_e.process.mark()
        first = wait_for_http_success(node_a.http_port, target_url, timeout=args.request_timeout)
        require_status(first, 200, "shortest-path initial request")
        require_body_contains(first, "shortest-fallback-ok-from-node-e", "shortest-path initial request")
        wait_for_routed_peer(
            node_a.process,
            first_a_mark,
            ["node-b"],
            timeout=args.request_timeout,
            context="shortest-path initial request first hop",
        )
        wait_for_routed_peer(
            node_b.process,
            first_b_mark,
            ["node-e"],
            timeout=args.request_timeout,
            context="shortest-path initial request relay next hop",
        )
        require_relay_received_stream(
            node_b.process,
            first_b_mark,
            "node-a",
            timeout=args.request_timeout,
            context="shortest-path initial request relay inbound",
        )
        require_relay_received_stream(
            node_e.process,
            first_e_mark,
            "node-b",
            timeout=args.request_timeout,
            context="shortest-path initial request destination inbound",
        )

        node_b.process.stop()
        time.sleep(args.settle_seconds)

        second_a_mark = node_a.process.mark()
        second_c_mark = node_c.process.mark()
        second_d_mark = node_d.process.mark()
        second_e_mark = node_e.process.mark()
        second = wait_for_http_success(node_a.http_port, target_url, timeout=args.request_timeout)
        require_status(second, 200, "shortest-path second request")
        require_body_contains(second, "shortest-fallback-ok-from-node-e", "shortest-path second request")
        wait_for_routed_peer(
            node_a.process,
            second_a_mark,
            ["node-c"],
            timeout=args.request_timeout,
            context="shortest-path second request first hop",
        )
        wait_for_routed_peer(
            node_c.process,
            second_c_mark,
            ["node-d"],
            timeout=args.request_timeout,
            context="shortest-path second request first relay next hop",
        )
        wait_for_routed_peer(
            node_d.process,
            second_d_mark,
            ["node-e"],
            timeout=args.request_timeout,
            context="shortest-path second request second relay next hop",
        )
        require_relay_received_stream(
            node_c.process,
            second_c_mark,
            "node-a",
            timeout=args.request_timeout,
            context="shortest-path second request first relay inbound",
        )
        require_relay_received_stream(
            node_d.process,
            second_d_mark,
            "node-c",
            timeout=args.request_timeout,
            context="shortest-path second request second relay inbound",
        )
        require_relay_received_stream(
            node_e.process,
            second_e_mark,
            "node-d",
            timeout=args.request_timeout,
            context="shortest-path second request destination inbound",
        )

        node_c.process.stop()
        time.sleep(args.settle_seconds)

        third_a_mark = node_a.process.mark()
        third_f_mark = node_f.process.mark()
        third_g_mark = node_g.process.mark()
        third_h_mark = node_h.process.mark()
        third_e_mark = node_e.process.mark()
        third = wait_for_http_success(node_a.http_port, target_url, timeout=args.request_timeout)
        require_status(third, 200, "shortest-path third request")
        require_body_contains(third, "shortest-fallback-ok-from-node-e", "shortest-path third request")
        wait_for_routed_peer(
            node_a.process,
            third_a_mark,
            ["node-f"],
            timeout=args.request_timeout,
            context="shortest-path third request first hop",
        )
        wait_for_routed_peer(
            node_f.process,
            third_f_mark,
            ["node-g"],
            timeout=args.request_timeout,
            context="shortest-path third request first relay next hop",
        )
        wait_for_routed_peer(
            node_g.process,
            third_g_mark,
            ["node-h"],
            timeout=args.request_timeout,
            context="shortest-path third request second relay next hop",
        )
        wait_for_routed_peer(
            node_h.process,
            third_h_mark,
            ["node-e"],
            timeout=args.request_timeout,
            context="shortest-path third request third relay next hop",
        )
        require_relay_received_stream(
            node_f.process,
            third_f_mark,
            "node-a",
            timeout=args.request_timeout,
            context="shortest-path third request first relay inbound",
        )
        require_relay_received_stream(
            node_g.process,
            third_g_mark,
            "node-f",
            timeout=args.request_timeout,
            context="shortest-path third request second relay inbound",
        )
        require_relay_received_stream(
            node_h.process,
            third_h_mark,
            "node-g",
            timeout=args.request_timeout,
            context="shortest-path third request third relay inbound",
        )
        require_relay_received_stream(
            node_e.process,
            third_e_mark,
            "node-h",
            timeout=args.request_timeout,
            context="shortest-path third request destination inbound",
        )

        print("SHORTEST-FALLBACK-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test shortest-path selection across three unequal routes and successive fallback")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()