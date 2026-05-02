import argparse
import time

from tinytier_testkit import (
    TestHarness,
    require_body_contains,
    require_status,
    resolve_binary_path,
    scenario_parser,
    wait_for_http_success,
)


def run_scenario(args) -> bool:
    binary = resolve_binary_path(args.binary)
    harness = TestHarness(
        binary=binary,
        token=args.token,
        log_level=args.log_level,
        startup_timeout=args.startup_timeout,
        request_timeout=args.request_timeout,
    )
    recovered = False
    try:
        origin = harness.start_origin("origin-node-b", "reconnect-ok-from-node-b")
        node_b = harness.start_node("node-b")
        node_a = harness.start_node("node-a", peers=[f"ws://127.0.0.1:{node_b.listen_port}/"])
        time.sleep(args.settle_seconds)

        initial = wait_for_http_success(
            node_a.http_port,
            f"http://node-b:{origin.port}/before-disconnect",
            timeout=args.request_timeout,
        )
        require_status(initial, 200, "reconnect initial request")
        require_body_contains(initial, "reconnect-ok-from-node-b", "reconnect initial request")

        node_b.process.stop()
        time.sleep(args.settle_seconds)
        restarted_b = harness.start_node(
            "node-b",
            listen_port=node_b.listen_port,
            socks_port=node_b.socks_port,
            http_port=node_b.http_port,
        )
        time.sleep(args.reconnect_wait)

        try:
            after = wait_for_http_success(
                node_a.http_port,
                f"http://node-b:{origin.port}/after-restart",
                timeout=args.request_timeout,
            )
            require_status(after, 200, "reconnect after restart request")
            require_body_contains(after, "reconnect-ok-from-node-b", "reconnect after restart request")
            recovered = True
            print("RECONNECT-SCENARIO: PASS", flush=True)
        except Exception as error:  # noqa: BLE001
            print(f"RECONNECT-SCENARIO: GAP DETECTED ({error})", flush=True)
            recovered = False
        return recovered
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test disconnect and restart recovery behavior")
    parser.add_argument(
        "--expect-recovery",
        action="store_true",
        help="Exit non-zero if the restarted peer does not become reachable again",
    )
    parser.add_argument("--reconnect-wait", type=float, default=8.0)
    args = parser.parse_args()
    recovered = run_scenario(args)
    if args.expect_recovery and not recovered:
        raise SystemExit(1)


if __name__ == "__main__":
    main()