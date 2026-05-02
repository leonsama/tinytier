import time

from tinytier_testkit import (
    TestHarness,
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
        origin = harness.start_origin("origin-node-c", "multihop-ok-from-node-c")
        node_c = harness.start_node("node-c")
        node_b = harness.start_node("node-b", peers=[f"ws://127.0.0.1:{node_c.listen_port}/"])
        node_a = harness.start_node("node-a", peers=[f"ws://127.0.0.1:{node_b.listen_port}/"])
        time.sleep(args.settle_seconds)

        direct = wait_for_http_success(
            node_a.http_port,
            f"http://node-c:{origin.port}/multihop-direct",
            timeout=args.request_timeout,
        )
        require_status(direct, 200, "multihop direct-node request")
        require_body_contains(direct, "multihop-ok-from-node-c", "multihop direct-node request")

        egress = wait_for_http_success(
            node_a.http_port,
            f"http://127.0.0.1:{origin.port}/multihop-egress",
            timeout=args.request_timeout,
            proxy_user="node-c",
        )
        require_status(egress, 200, "multihop remote-egress request")
        require_body_contains(egress, "multihop-ok-from-node-c", "multihop remote-egress request")
        print("MULTIHOP-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test multihop direct-node and remote-egress routing")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()