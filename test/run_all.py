import argparse
import os
import sys

import scenario_duplicate_connection
import scenario_long_connections
import scenario_multihop
import scenario_multipath
import scenario_pair
import scenario_reconnect
import scenario_shortest_fallback
import scenario_ssh_proxy_command
import scenario_udp
from tinytier_testkit import resolve_binary_path


def build_args(binary: str, token: str, log_level: str, startup_timeout: float, request_timeout: float, settle_seconds: float):
    class Args:
        pass

    args = Args()
    args.binary = binary
    args.token = token
    args.log_level = log_level
    args.startup_timeout = startup_timeout
    args.request_timeout = request_timeout
    args.settle_seconds = settle_seconds
    args.reconnect_wait = 8.0
    args.expect_recovery = False
    return args


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the TinyTier Python integration scenario suite")
    parser.add_argument("--binary", help="tinytier executable path or directory")
    parser.add_argument("--token", default="demo-token")
    parser.add_argument("--log-level", default="debug")
    parser.add_argument("--startup-timeout", type=float, default=15.0)
    parser.add_argument("--request-timeout", type=float, default=12.0)
    parser.add_argument("--settle-seconds", type=float, default=2.5)
    parser.add_argument(
        "--require-reconnect",
        action="store_true",
        help="Fail the suite if restart recovery does not work",
    )
    args = parser.parse_args()

    binary = resolve_binary_path(args.binary)
    shared = build_args(
        binary=binary,
        token=args.token,
        log_level=args.log_level,
        startup_timeout=args.startup_timeout,
        request_timeout=args.request_timeout,
        settle_seconds=args.settle_seconds,
    )

    scenario_pair.run_scenario(shared)
    scenario_ssh_proxy_command.run_scenario(shared)
    scenario_duplicate_connection.run_scenario(shared)
    scenario_udp.run_scenario(shared)
    scenario_long_connections.run_scenario(shared)
    scenario_multihop.run_scenario(shared)
    scenario_multipath.run_scenario(shared)
    scenario_shortest_fallback.run_scenario(shared)

    reconnect_args = build_args(
        binary=binary,
        token=args.token,
        log_level=args.log_level,
        startup_timeout=args.startup_timeout,
        request_timeout=args.request_timeout,
        settle_seconds=args.settle_seconds,
    )
    reconnect_args.expect_recovery = args.require_reconnect
    reconnect_args.reconnect_wait = 8.0
    recovered = scenario_reconnect.run_scenario(reconnect_args)
    if args.require_reconnect and not recovered:
        raise SystemExit(1)

    print("SCENARIO-SUITE: PASS", flush=True)


if __name__ == "__main__":
    sys.path.insert(0, os.path.dirname(__file__))
    main()