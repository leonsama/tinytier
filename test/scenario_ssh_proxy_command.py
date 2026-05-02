import subprocess
import threading
import time

from tinytier_testkit import TestHarness, log, resolve_binary_path, scenario_parser


def run_proxy_command(
    *,
    binary: str,
    token: str,
    log_level: str,
    peer_port: int,
    node_name: str,
    target_host: str,
    target_port: int,
    payload: bytes,
    expected_output: bytes,
    timeout: float,
    via_node: str | None = None,
) -> bytes:
    command = [
        binary,
        "--node-name",
        node_name,
        "--token",
        token,
        "--listen-enabled",
        "false",
        "--peer",
        f"ws://127.0.0.1:{peer_port}/",
        "--log-level",
        log_level,
        "--proxy-command",
        target_host,
        str(target_port),
    ]
    if via_node:
        command.extend(["--default-exit-node", via_node])

    log(node_name, "starting proxy command: " + " ".join(command))
    process = subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )

    stdout_holder: dict[str, bytes] = {}

    def read_expected_stdout() -> None:
        assert process.stdout is not None
        stdout_holder["data"] = process.stdout.read(len(expected_output))

    stdout_thread = threading.Thread(target=read_expected_stdout, daemon=True)
    stdout_thread.start()

    try:
        assert process.stdin is not None
        process.stdin.write(payload)
        process.stdin.flush()
        stdout_thread.join(timeout=timeout)
        if stdout_thread.is_alive():
            process.kill()
            stdout_thread.join(timeout=1.0)
            assert process.stderr is not None
            stderr_text = process.stderr.read().decode("utf-8", errors="replace").strip()
            raise AssertionError(
                f"proxy command {node_name} timed out while waiting for stdout:\n{stderr_text}"
            )
        process.stdin.close()
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired as error:
        process.kill()
        raise AssertionError(f"proxy command {node_name} timed out: {error}") from error

    assert process.stderr is not None
    stderr = process.stderr.read()

    stderr_text = stderr.decode("utf-8", errors="replace").strip()
    if stderr_text:
        for line in stderr_text.splitlines():
            log(f"{node_name}:stderr", line)

    if process.returncode != 0:
        raise AssertionError(
            f"proxy command {node_name} exited with {process.returncode}:\n{stderr_text}"
        )

    return stdout_holder.get("data", b"")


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
        direct_origin = harness.start_tcp_echo_origin(
            "ssh-direct-origin",
            greeting=b"ssh-ready\n",
            echo_prefix=b"echo:",
        )
        node_b = harness.start_node("node-b")
        time.sleep(args.settle_seconds)

        direct_output = run_proxy_command(
            binary=binary,
            token=args.token,
            log_level=args.log_level,
            peer_port=node_b.listen_port,
            node_name="ssh-client-direct",
            target_host="node-b",
            target_port=direct_origin.port,
            payload=b"hello-direct",
            expected_output=b"ssh-ready\necho:hello-direct",
            timeout=args.request_timeout,
        )
        expected_direct = b"ssh-ready\necho:hello-direct"
        if direct_output != expected_direct:
            raise AssertionError(
                f"unexpected direct proxy command output: expected {expected_direct!r}, got {direct_output!r}"
            )

        print("SSH-PROXY-COMMAND-SCENARIO: PASS", flush=True)
    finally:
        harness.stop_all()


def main() -> None:
    parser = scenario_parser("Test ssh ProxyCommand direct-node behavior")
    args = parser.parse_args()
    run_scenario(args)


if __name__ == "__main__":
    main()