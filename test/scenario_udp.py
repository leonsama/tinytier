import time

from tinytier_testkit import (
    TestHarness,
    resolve_binary_path,
    scenario_parser,
    socks5_udp_roundtrip,
)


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
        origin = harness.start_udp_origin("origin-udp-node-b", b"udp-ok-")
        node_b = harness.start_node("node-b")
        node_a = harness.start_node("node-a", peers=[f"ws://127.0.0.1:{node_b.listen_port}/"])
        time.sleep(args.settle_seconds)

        direct_host, direct_port, direct_payload = socks5_udp_roundtrip(
            "127.0.0.1",
            node_a.socks_port,
            "node-b",
            origin.port,
            b"direct",
            timeout=args.request_timeout,
        )
        require_equal(direct_host, "node-b", "udp direct-node response host")
        require_equal(direct_port, origin.port, "udp direct-node response port")
        require_equal(direct_payload, b"udp-ok-direct", "udp direct-node response payload")

        egress_host, egress_port, egress_payload = socks5_udp_roundtrip(
            "127.0.0.1",
            node_a.socks_port,
            "127.0.0.1",
            origin.port,
            b"egress",
            timeout=args.request_timeout,
            proxy_user="node-b",
        )
        require_equal(egress_host, "127.0.0.1", "udp remote-egress response host")
        require_equal(egress_port, origin.port, "udp remote-egress response port")
        require_equal(egress_payload, b"udp-ok-egress", "udp remote-egress response payload")

        print("UDP-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test socks5 udp associate direct-node and remote-egress behavior")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()