import time

from tinytier_testkit import (
    TestHarness,
    expect_proxy_failure,
    require_body_contains,
    require_status,
    resolve_binary_path,
    scenario_parser,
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
        origin = harness.start_origin("origin-node-b", "pair-ok-from-node-b")
        node_b = harness.start_node("node-b")
        node_a = harness.start_node("node-a", peers=[f"ws://127.0.0.1:{node_b.listen_port}/"])
        time.sleep(args.settle_seconds)

        expect_proxy_failure(
            "127.0.0.1",
            node_a.http_port,
            f"http://127.0.0.1:{origin.port}/missing-exit",
            timeout=args.request_timeout,
        )

        direct = wait_for_http_success(
            node_a.http_port,
            f"http://node-b:{origin.port}/direct",
            timeout=args.request_timeout,
        )
        require_status(direct, 200, "pair direct-node request")
        require_body_contains(direct, "pair-ok-from-node-b", "pair direct-node request")

        egress = wait_for_http_success(
            node_a.http_port,
            f"http://127.0.0.1:{origin.port}/egress",
            timeout=args.request_timeout,
            proxy_user="node-b",
        )
        require_status(egress, 200, "pair explicit egress request")
        require_body_contains(egress, "pair-ok-from-node-b", "pair explicit egress request")
        print("PAIR-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test pair direct-node and explicit-egress behavior")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()