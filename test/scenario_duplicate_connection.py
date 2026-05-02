import time

from tinytier_testkit import (
    ANSI_ESCAPE_RE,
    TestHarness,
    require_body_contains,
    require_status,
    reserve_port,
    resolve_binary_path,
    scenario_parser,
    wait_for_http_success,
    wait_until,
)


def has_duplicate_resolution(lines) -> bool:
    for line in lines:
        normalized = ANSI_ESCAPE_RE.sub("", line)
        if "duplicate peer session" in normalized or "duplicate peer connection" in normalized:
            return True
    return False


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
        origin_a = harness.start_origin("origin-node-a", "duplicate-ok-from-node-a")
        origin_b = harness.start_origin("origin-node-b", "duplicate-ok-from-node-b")

        node_a_listen = reserve_port()
        node_b_listen = reserve_port()

        node_a = harness.start_node(
            "node-a",
            peers=[f"ws://127.0.0.1:{node_b_listen}/"],
            listen_port=node_a_listen,
        )
        node_b = harness.start_node(
            "node-b",
            peers=[f"ws://127.0.0.1:{node_a_listen}/"],
            listen_port=node_b_listen,
        )

        time.sleep(args.settle_seconds)
        wait_until(
            "duplicate connection resolution",
            args.request_timeout,
            lambda: has_duplicate_resolution(node_a.process.all_lines())
            or has_duplicate_resolution(node_b.process.all_lines()),
            interval=0.1,
        )

        a_to_b = wait_for_http_success(
            node_a.http_port,
            f"http://node-b:{origin_b.port}/duplicate-a-to-b",
            timeout=args.request_timeout,
        )
        require_status(a_to_b, 200, "duplicate scenario node-a -> node-b")
        require_body_contains(
            a_to_b,
            "duplicate-ok-from-node-b",
            "duplicate scenario node-a -> node-b",
        )

        b_to_a = wait_for_http_success(
            node_b.http_port,
            f"http://node-a:{origin_a.port}/duplicate-b-to-a",
            timeout=args.request_timeout,
        )
        require_status(b_to_a, 200, "duplicate scenario node-b -> node-a")
        require_body_contains(
            b_to_a,
            "duplicate-ok-from-node-a",
            "duplicate scenario node-b -> node-a",
        )

        print("DUPLICATE-CONNECTION-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test duplicate peer connection resolution")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()