import argparse
import base64
import contextlib
import hashlib
import http.server
import os
import re
import socket
import struct
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from typing import Callable, Iterable, List, Optional, Sequence
from urllib.parse import urlsplit


WORKSPACE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")


def log(prefix: str, message: str) -> None:
    print(f"[{prefix}] {message}", flush=True)


def executable_name() -> str:
    return "tinytier.exe" if os.name == "nt" else "tinytier"


def resolve_binary_path(explicit: Optional[str] = None) -> str:
    candidate = explicit or os.environ.get("TINYTIER_BIN")
    if not candidate:
        candidate = os.path.join(WORKSPACE_ROOT, "target", "debug", executable_name())
    candidate = os.path.abspath(candidate)
    if os.path.isdir(candidate):
        candidate = os.path.join(candidate, executable_name())
    if not os.path.exists(candidate):
        raise FileNotFoundError(
            f"tinytier binary not found: {candidate}. Use --binary or TINYTIER_BIN."
        )
    return candidate


def reserve_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_until(description: str, timeout: float, predicate: Callable[[], bool], interval: float = 0.2) -> None:
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            if predicate():
                return
        except Exception as error:  # noqa: BLE001
            last_error = error
        time.sleep(interval)
    if last_error is not None:
        raise TimeoutError(f"{description} timed out: {last_error}")
    raise TimeoutError(f"{description} timed out")


def is_port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_STREAM)) as sock:
        sock.settimeout(timeout)
        return sock.connect_ex((host, port)) == 0


def encode_proxy_user(node_name: str) -> str:
    token = base64.b64encode(f"{node_name}:".encode("ascii")).decode("ascii")
    return f"Basic {token}"


def read_all(sock: socket.socket) -> bytes:
    chunks: List[bytes] = []
    while True:
        block = sock.recv(8192)
        if not block:
            break
        chunks.append(block)
    return b"".join(chunks)


@dataclass
class ProxyResponse:
    status_code: int
    status_line: str
    headers: List[str]
    body: bytes
    raw: bytes


def http_get_via_proxy(
    proxy_host: str,
    proxy_port: int,
    target_url: str,
    timeout: float,
    proxy_user: Optional[str] = None,
) -> ProxyResponse:
    parsed = urlsplit(target_url)
    host = parsed.hostname or ""
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"

    headers = [
        f"GET {target_url} HTTP/1.1",
        f"Host: {host}:{port}",
        "Connection: close",
    ]
    if proxy_user:
        headers.append(f"Proxy-Authorization: {encode_proxy_user(proxy_user)}")
    request = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii")

    with contextlib.closing(socket.create_connection((proxy_host, proxy_port), timeout=timeout)) as sock:
        sock.settimeout(timeout)
        sock.sendall(request)
        raw = read_all(sock)

    if not raw:
        raise RuntimeError("proxy closed connection without returning an HTTP response")

    head, separator, body = raw.partition(b"\r\n\r\n")
    if not separator:
        raise RuntimeError(f"invalid HTTP proxy response: {raw!r}")
    lines = head.decode("iso-8859-1", errors="replace").split("\r\n")
    status_line = lines[0]
    parts = status_line.split()
    if len(parts) < 2:
        raise RuntimeError(f"invalid HTTP status line: {status_line}")
    return ProxyResponse(
        status_code=int(parts[1]),
        status_line=status_line,
        headers=lines[1:],
        body=body,
        raw=raw,
    )


def expect_proxy_failure(proxy_host: str, proxy_port: int, target_url: str, timeout: float) -> None:
    try:
        response = http_get_via_proxy(proxy_host, proxy_port, target_url, timeout=timeout)
    except RuntimeError:
        return
    raise AssertionError(
        f"expected proxy failure for {target_url}, but received {response.status_line}"
    )


class PrefixedHttpHandler(http.server.BaseHTTPRequestHandler):
    body = b""
    prefix = "origin"

    def do_GET(self) -> None:  # noqa: N802
        log(self.prefix, f"served {self.path}")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(self.body)))
        self.end_headers()
        self.wfile.write(self.body)

    def log_message(self, fmt: str, *args: object) -> None:
        log(self.prefix, fmt % args)


class ThreadedHttpServer(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class OriginServer:
    def __init__(self, name: str, port: int, body: str) -> None:
        handler = type(
            f"{name.title()}Handler",
            (PrefixedHttpHandler,),
            {"body": body.encode("utf-8"), "prefix": name},
        )
        self.name = name
        self.port = port
        self.server = ThreadedHttpServer(("127.0.0.1", port), handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self) -> None:
        log(self.name, f"origin server listening on 127.0.0.1:{self.port}")
        self.thread.start()

    def stop(self) -> None:
        log(self.name, "stopping origin server")
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)


class UdpOriginServer:
    def __init__(self, name: str, port: int, prefix: bytes) -> None:
        self.name = name
        self.port = port
        self.prefix = prefix
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind(("127.0.0.1", port))
        self.socket.settimeout(0.2)
        self._stop_event = threading.Event()
        self.thread = threading.Thread(target=self._serve, daemon=True)

    def _serve(self) -> None:
        while not self._stop_event.is_set():
            try:
                payload, addr = self.socket.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                break
            log(self.name, f"received {payload!r} from {addr}")
            self.socket.sendto(self.prefix + payload, addr)

    def start(self) -> None:
        log(self.name, f"udp origin listening on 127.0.0.1:{self.port}")
        self.thread.start()

    def stop(self) -> None:
        log(self.name, "stopping udp origin server")
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self.socket.close()
        self.thread.join(timeout=2.0)


class TcpEchoServer:
    def __init__(self, name: str, port: int, greeting: bytes = b"", echo_prefix: bytes = b"echo:") -> None:
        self.name = name
        self.port = port
        self.greeting = greeting
        self.echo_prefix = echo_prefix
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", port))
        self._listener.listen()
        self._listener.settimeout(0.2)
        self._connections: List[socket.socket] = []
        self._connections_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def start(self) -> None:
        log(self.name, f"tcp echo listening on 127.0.0.1:{self.port}")
        self._thread.start()

    def stop(self) -> None:
        log(self.name, "stopping tcp echo server")
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self._listener.close()
        with self._connections_lock:
            connections = list(self._connections)
        for conn in connections:
            with contextlib.suppress(OSError):
                conn.close()
        self._thread.join(timeout=2.0)

    def _serve(self) -> None:
        while not self._stop_event.is_set():
            try:
                conn, addr = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
            thread.start()

    def _handle_client(self, conn: socket.socket, addr) -> None:
        with conn:
            self._track_connection(conn)
            log(self.name, f"accepted tcp connection from {addr}")
            try:
                if self.greeting:
                    conn.sendall(self.greeting)
                while not self._stop_event.is_set():
                    payload = conn.recv(4096)
                    if not payload:
                        break
                    log(self.name, f"received tcp payload {payload!r}")
                    conn.sendall(self.echo_prefix + payload)
            except OSError as error:
                log(self.name, f"tcp echo connection error: {error}")
            finally:
                self._untrack_connection(conn)

    def _track_connection(self, conn: socket.socket) -> None:
        with self._connections_lock:
            self._connections.append(conn)

    def _untrack_connection(self, conn: socket.socket) -> None:
        with self._connections_lock:
            if conn in self._connections:
                self._connections.remove(conn)


class SseOriginServer:
    def __init__(self, name: str, port: int, events: Sequence[str], event_delay: float = 0.25) -> None:
        handler = type(
            f"{name.title()}SseHandler",
            (PrefixedHttpHandler,),
            {
                "prefix": name,
                "events": list(events),
                "event_delay": event_delay,
                "do_GET": self._build_handler(name),
            },
        )
        self.name = name
        self.port = port
        self.server = ThreadedHttpServer(("127.0.0.1", port), handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    @staticmethod
    def _build_handler(name: str):
        def do_get(handler) -> None:  # noqa: N802
            log(name, f"served {handler.path}")
            handler.send_response(200)
            handler.send_header("Content-Type", "text/event-stream")
            handler.send_header("Cache-Control", "no-cache")
            handler.send_header("Connection", "close")
            handler.end_headers()
            try:
                for event in handler.events:
                    handler.wfile.write(f"data: {event}\n\n".encode("utf-8"))
                    handler.wfile.flush()
                    log(name, f"sent sse event {event}")
                    time.sleep(handler.event_delay)
            except BrokenPipeError:
                log(name, "sse client disconnected")

        return do_get

    def start(self) -> None:
        log(self.name, f"sse origin listening on 127.0.0.1:{self.port}")
        self.thread.start()

    def stop(self) -> None:
        log(self.name, "stopping sse origin server")
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)


class WebSocketOriginServer:
    def __init__(self, name: str, port: int, greeting: str, echo_prefix: str = "echo:") -> None:
        self.name = name
        self.port = port
        self.greeting = greeting
        self.echo_prefix = echo_prefix
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind(("127.0.0.1", port))
        self._listener.listen()
        self._listener.settimeout(0.2)
        self._connections: List[socket.socket] = []
        self._connections_lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def start(self) -> None:
        log(self.name, f"websocket origin listening on 127.0.0.1:{self.port}")
        self._thread.start()

    def stop(self) -> None:
        log(self.name, "stopping websocket origin server")
        self._stop_event.set()
        with contextlib.suppress(OSError):
            self._listener.close()
        with self._connections_lock:
            connections = list(self._connections)
        for conn in connections:
            with contextlib.suppress(OSError):
                conn.close()
        self._thread.join(timeout=2.0)

    def _serve(self) -> None:
        while not self._stop_event.is_set():
            try:
                conn, addr = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(target=self._handle_client, args=(conn, addr), daemon=True)
            thread.start()

    def _handle_client(self, conn: socket.socket, addr) -> None:
        with conn:
            self._track_connection(conn)
            try:
                request_head = read_http_head_from_socket(conn, timeout=3.0)
                request_lines = request_head.decode("iso-8859-1", errors="replace").split("\r\n")
                request_line = request_lines[0]
                path = request_line.split(" ")[1] if " " in request_line else "/"
                headers = {}
                for line in request_lines[1:]:
                    if not line or ":" not in line:
                        continue
                    name, value = line.split(":", 1)
                    headers[name.lower()] = value.strip()

                websocket_key = headers.get("sec-websocket-key")
                if not websocket_key:
                    raise RuntimeError("missing sec-websocket-key")

                accept_value = base64.b64encode(
                    hashlib.sha1(
                        (websocket_key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")
                    ).digest()
                ).decode("ascii")
                response = (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {accept_value}\r\n\r\n"
                ).encode("ascii")
                conn.sendall(response)
                log(self.name, f"upgraded websocket for {addr} {path}")

                send_ws_frame(conn, 0x1, self.greeting.encode("utf-8"))
                opcode, payload = read_ws_frame(conn)
                if opcode == 0x1:
                    message = payload.decode("utf-8", errors="replace")
                    log(self.name, f"received websocket message {message}")
                    send_ws_frame(conn, 0x1, f"{self.echo_prefix}{message}".encode("utf-8"))
                    conn.settimeout(0.5)
                    with contextlib.suppress(socket.timeout, RuntimeError, OSError):
                        followup_opcode, _ = read_ws_frame(conn)
                        if followup_opcode == 0x8:
                            return
            except Exception as error:  # noqa: BLE001
                log(self.name, f"websocket origin error: {error}")
            finally:
                self._untrack_connection(conn)

    def _track_connection(self, conn: socket.socket) -> None:
        with self._connections_lock:
            self._connections.append(conn)

    def _untrack_connection(self, conn: socket.socket) -> None:
        with self._connections_lock:
            if conn in self._connections:
                self._connections.remove(conn)


def read_http_head_from_socket(sock: socket.socket, timeout: float) -> bytes:
    sock.settimeout(timeout)
    buffer = bytearray()
    while b"\r\n\r\n" not in buffer:
        chunk = sock.recv(4096)
        if not chunk:
            raise RuntimeError("socket closed before full HTTP head arrived")
        buffer.extend(chunk)
    head, _, _body = bytes(buffer).partition(b"\r\n\r\n")
    return head


def recv_exact(sock: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        block = sock.recv(size - len(chunks))
        if not block:
            raise RuntimeError("socket closed while receiving websocket frame")
        chunks.extend(block)
    return bytes(chunks)


def read_ws_frame(sock: socket.socket) -> tuple[int, bytes]:
    first_byte, second_byte = recv_exact(sock, 2)
    opcode = first_byte & 0x0F
    masked = second_byte & 0x80
    payload_len = second_byte & 0x7F
    if payload_len == 126:
        payload_len = struct.unpack("!H", recv_exact(sock, 2))[0]
    elif payload_len == 127:
        payload_len = struct.unpack("!Q", recv_exact(sock, 8))[0]
    mask = recv_exact(sock, 4) if masked else b""
    payload = recv_exact(sock, payload_len)
    if masked:
        payload = bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
    return opcode, payload


def send_ws_frame(sock: socket.socket, opcode: int, payload: bytes) -> None:
    header = bytearray([0x80 | opcode])
    payload_len = len(payload)
    if payload_len < 126:
        header.append(payload_len)
    elif payload_len < 65536:
        header.append(126)
        header.extend(struct.pack("!H", payload_len))
    else:
        header.append(127)
        header.extend(struct.pack("!Q", payload_len))
    sock.sendall(bytes(header) + payload)


class ManagedProcess:
    def __init__(self, name: str, command: Sequence[str], cwd: str, env: Optional[dict] = None) -> None:
        self.name = name
        self.command = list(command)
        self.cwd = cwd
        self.env = env or os.environ.copy()
        self.process: Optional[subprocess.Popen[str]] = None
        self._lines: List[str] = []
        self._lock = threading.Lock()
        self._threads: List[threading.Thread] = []

    def start(self) -> None:
        log(self.name, "starting: " + " ".join(self.command))
        creationflags = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
        kwargs = {
            "cwd": self.cwd,
            "env": self.env,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "bufsize": 1,
        }
        if os.name == "nt":
            kwargs["creationflags"] = creationflags
        else:
            kwargs["preexec_fn"] = os.setsid
        self.process = subprocess.Popen(self.command, **kwargs)
        assert self.process.stdout is not None
        assert self.process.stderr is not None
        self._threads = [
            threading.Thread(target=self._pump, args=(self.process.stdout, "stdout"), daemon=True),
            threading.Thread(target=self._pump, args=(self.process.stderr, "stderr"), daemon=True),
        ]
        for thread in self._threads:
            thread.start()

    def _pump(self, stream, label: str) -> None:
        for line in iter(stream.readline, ""):
            text = line.rstrip("\n")
            with self._lock:
                self._lines.append(text)
            log(f"{self.name}:{label}", text)

    def mark(self) -> int:
        with self._lock:
            return len(self._lines)

    def lines_since(self, mark: int) -> List[str]:
        with self._lock:
            return list(self._lines[mark:])

    def all_lines(self) -> List[str]:
        with self._lock:
            return list(self._lines)

    def wait(self, timeout: Optional[float] = None) -> Optional[int]:
        if self.process is None:
            return None
        return self.process.wait(timeout=timeout)

    def returncode(self) -> Optional[int]:
        return None if self.process is None else self.process.poll()

    def stop(self) -> None:
        if self.process is None or self.process.poll() is not None:
            return
        log(self.name, "stopping process tree")
        if os.name == "nt":
            subprocess.run(
                ["taskkill", "/PID", str(self.process.pid), "/T", "/F"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        else:
            import signal

            os.killpg(os.getpgid(self.process.pid), signal.SIGTERM)
        try:
            self.process.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/PID", str(self.process.pid), "/T", "/F"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    check=False,
                )
            else:
                import signal

                os.killpg(os.getpgid(self.process.pid), signal.SIGKILL)


@dataclass
class NodeHandle:
    name: str
    listen_port: int
    socks_port: int
    http_port: int
    process: ManagedProcess


class TestHarness:
    def __init__(self, binary: str, token: str, log_level: str, startup_timeout: float, request_timeout: float) -> None:
        self.binary = binary
        self.token = token
        self.log_level = log_level
        self.startup_timeout = startup_timeout
        self.request_timeout = request_timeout
        self.processes: List[ManagedProcess] = []
        self.origins: List[object] = []

    def start_origin(self, name: str, body: str) -> OriginServer:
        origin = OriginServer(name=name, port=reserve_port(), body=body)
        origin.start()
        self.origins.append(origin)
        return origin

    def start_udp_origin(self, name: str, prefix: bytes) -> UdpOriginServer:
        origin = UdpOriginServer(name=name, port=reserve_port(), prefix=prefix)
        origin.start()
        self.origins.append(origin)
        return origin

    def start_tcp_echo_origin(
        self,
        name: str,
        greeting: bytes = b"",
        echo_prefix: bytes = b"echo:",
    ) -> TcpEchoServer:
        origin = TcpEchoServer(name=name, port=reserve_port(), greeting=greeting, echo_prefix=echo_prefix)
        origin.start()
        self.origins.append(origin)
        return origin

    def start_sse_origin(self, name: str, events: Sequence[str], event_delay: float = 0.25) -> SseOriginServer:
        origin = SseOriginServer(name=name, port=reserve_port(), events=events, event_delay=event_delay)
        origin.start()
        self.origins.append(origin)
        return origin

    def start_websocket_origin(
        self,
        name: str,
        greeting: str,
        echo_prefix: str = "echo:",
    ) -> WebSocketOriginServer:
        origin = WebSocketOriginServer(
            name=name,
            port=reserve_port(),
            greeting=greeting,
            echo_prefix=echo_prefix,
        )
        origin.start()
        self.origins.append(origin)
        return origin

    def start_node(
        self,
        name: str,
        peers: Optional[Iterable[str]] = None,
        listen_enabled: bool = True,
        listen_port: Optional[int] = None,
        socks_port: Optional[int] = None,
        http_port: Optional[int] = None,
    ) -> NodeHandle:
        listen_port = listen_port or reserve_port()
        socks_port = socks_port or reserve_port()
        http_port = http_port or reserve_port()
        command = [
            self.binary,
            "--node-name",
            name,
            "--token",
            self.token,
            "--listen-addr",
            f"127.0.0.1:{listen_port}",
            "--socks5-listen",
            f"127.0.0.1:{socks_port}",
            "--http-proxy-listen",
            f"127.0.0.1:{http_port}",
            "--log-level",
            self.log_level,
        ]
        if not listen_enabled:
            command.extend(["--listen-enabled", "false"])
        for peer in peers or []:
            command.extend(["--peer", peer])
        process = ManagedProcess(name=name, command=command, cwd=WORKSPACE_ROOT)
        process.start()
        self.processes.append(process)
        wait_until(
            f"{name} HTTP proxy ready",
            self.startup_timeout,
            lambda: is_port_open("127.0.0.1", http_port),
        )
        if listen_enabled:
            wait_until(
                f"{name} peer listener ready",
                self.startup_timeout,
                lambda: is_port_open("127.0.0.1", listen_port),
            )
        return NodeHandle(name, listen_port, socks_port, http_port, process)

    def stop_all(self) -> None:
        for origin in reversed(self.origins):
            with contextlib.suppress(Exception):
                origin.stop()
        self.origins.clear()
        for process in reversed(self.processes):
            with contextlib.suppress(Exception):
                process.stop()
        self.processes.clear()


def require_status(response: ProxyResponse, expected: int, context: str) -> None:
    if response.status_code != expected:
        raise AssertionError(
            f"{context}: expected {expected}, got {response.status_line}\n{response.raw.decode('utf-8', errors='replace')}"
        )


def require_body_contains(response: ProxyResponse, expected: str, context: str) -> None:
    body = response.body.decode("utf-8", errors="replace")
    if expected not in body:
        raise AssertionError(f"{context}: expected body to contain {expected!r}, got {body!r}")


def wait_for_http_success(
    proxy_port: int,
    target_url: str,
    timeout: float,
    proxy_user: Optional[str] = None,
) -> ProxyResponse:
    last_error = None
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            response = http_get_via_proxy(
                "127.0.0.1",
                proxy_port,
                target_url,
                timeout=min(3.0, timeout),
                proxy_user=proxy_user,
            )
            if response.status_code == 200:
                return response
            last_error = RuntimeError(f"unexpected status: {response.status_line}")
        except Exception as error:  # noqa: BLE001
            last_error = error
        time.sleep(0.5)
    raise TimeoutError(f"request to {target_url} did not succeed in time: {last_error}")


def read_sse_events_via_proxy(
    proxy_port: int,
    target_url: str,
    timeout: float,
    expected_events: int,
    proxy_user: Optional[str] = None,
) -> List[str]:
    parsed = urlsplit(target_url)
    host = parsed.hostname or ""
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    headers = [
        f"GET {target_url} HTTP/1.1",
        f"Host: {host}:{port}",
        "Accept: text/event-stream",
        "Cache-Control: no-cache",
        "Connection: close",
    ]
    if proxy_user:
        headers.append(f"Proxy-Authorization: {encode_proxy_user(proxy_user)}")
    request = ("\r\n".join(headers) + "\r\n\r\n").encode("ascii")

    with contextlib.closing(socket.create_connection(("127.0.0.1", proxy_port), timeout=timeout)) as sock:
        sock.settimeout(timeout)
        sock.sendall(request)

        raw = bytearray()
        while b"\r\n\r\n" not in raw:
            chunk = sock.recv(4096)
            if not chunk:
                raise RuntimeError("proxy closed SSE connection before response head")
            raw.extend(chunk)

        head, _, body = bytes(raw).partition(b"\r\n\r\n")
        head_lines = head.decode("iso-8859-1", errors="replace").split("\r\n")
        status_line = head_lines[0]
        if " 200 " not in f" {status_line} ":
            raise AssertionError(f"unexpected SSE proxy response: {status_line}")

        events: List[str] = []
        text_buffer = body.decode("utf-8", errors="replace")
        deadline = time.time() + timeout
        while time.time() < deadline and len(events) < expected_events:
            while "\n\n" in text_buffer and len(events) < expected_events:
                block, text_buffer = text_buffer.split("\n\n", 1)
                data_lines = [line[5:].lstrip() for line in block.splitlines() if line.startswith("data:")]
                if data_lines:
                    events.append("\n".join(data_lines))
            if len(events) >= expected_events:
                break
            chunk = sock.recv(4096)
            if not chunk:
                break
            text_buffer += chunk.decode("utf-8", errors="replace")

    if len(events) < expected_events:
        raise AssertionError(
            f"expected {expected_events} SSE events from {target_url}, got {len(events)}: {events}"
        )
    return events[:expected_events]


def build_socks5_udp_packet(target_host: str, target_port: int, payload: bytes) -> bytes:
    packet = bytearray(b"\x00\x00\x00")
    try:
        encoded_host = socket.inet_aton(target_host)
        packet.append(0x01)
        packet.extend(encoded_host)
    except OSError:
        try:
            encoded_host = socket.inet_pton(socket.AF_INET6, target_host)
            packet.append(0x04)
            packet.extend(encoded_host)
        except OSError:
            encoded_host = target_host.encode("utf-8")
            if len(encoded_host) > 255:
                raise ValueError(f"target host too long for socks5 udp packet: {target_host}")
            packet.append(0x03)
            packet.append(len(encoded_host))
            packet.extend(encoded_host)
    packet.extend(struct.pack("!H", target_port))
    packet.extend(payload)
    return bytes(packet)


def parse_socks5_udp_packet(packet: bytes) -> tuple[str, int, bytes]:
    if len(packet) < 4:
        raise RuntimeError("truncated socks5 udp packet")
    if packet[2] != 0:
        raise RuntimeError("fragmented socks5 udp packets are not supported")
    atyp = packet[3]
    cursor = 4
    if atyp == 0x01:
        host = socket.inet_ntoa(packet[cursor:cursor + 4])
        cursor += 4
    elif atyp == 0x03:
        length = packet[cursor]
        cursor += 1
        host = packet[cursor:cursor + length].decode("utf-8")
        cursor += length
    elif atyp == 0x04:
        host = socket.inet_ntop(socket.AF_INET6, packet[cursor:cursor + 16])
        cursor += 16
    else:
        raise RuntimeError(f"unsupported socks5 udp atyp: {atyp}")
    port = struct.unpack("!H", packet[cursor:cursor + 2])[0]
    cursor += 2
    return host, port, packet[cursor:]


def socks5_udp_roundtrip(
    proxy_host: str,
    proxy_port: int,
    target_host: str,
    target_port: int,
    payload: bytes,
    timeout: float,
    proxy_user: Optional[str] = None,
) -> tuple[str, int, bytes]:
    with contextlib.closing(socket.create_connection((proxy_host, proxy_port), timeout=timeout)) as control_sock:
        control_sock.settimeout(timeout)

        if proxy_user:
            control_sock.sendall(b"\x05\x01\x02")
            if recv_exact(control_sock, 2) != b"\x05\x02":
                raise RuntimeError("socks5 proxy did not accept username/password auth")
            username = proxy_user.encode("utf-8")
            if len(username) > 255:
                raise ValueError("proxy username too long")
            control_sock.sendall(b"\x01" + bytes([len(username)]) + username + b"\x00")
            if recv_exact(control_sock, 2) != b"\x01\x00":
                raise RuntimeError("socks5 username/password auth failed")
        else:
            control_sock.sendall(b"\x05\x01\x00")
            if recv_exact(control_sock, 2) != b"\x05\x00":
                raise RuntimeError("socks5 proxy did not accept no-auth method")

        control_sock.sendall(b"\x05\x03\x00\x01\x00\x00\x00\x00\x00\x00")
        reply = recv_exact(control_sock, 10)
        if reply[:2] != b"\x05\x00":
            raise RuntimeError(f"socks5 udp associate failed: {reply!r}")
        relay_host = socket.inet_ntoa(reply[4:8])
        relay_port = struct.unpack("!H", reply[8:10])[0]

        with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_DGRAM)) as udp_sock:
            udp_sock.settimeout(timeout)
            udp_sock.bind(("127.0.0.1", 0))
            udp_sock.sendto(
                build_socks5_udp_packet(target_host, target_port, payload),
                (relay_host, relay_port),
            )
            response, _ = udp_sock.recvfrom(65535)
            return parse_socks5_udp_packet(response)


def detect_routed_peer(lines: Sequence[str], candidates: Sequence[str]) -> Optional[str]:
    for line in reversed(lines):
        normalized = ANSI_ESCAPE_RE.sub("", line)
        if "opening remote stream" not in normalized:
            continue
        for candidate in candidates:
            if f"peer={candidate}" in normalized:
                return candidate
    return None


def relay_received_stream(lines: Sequence[str], source_peer: str) -> bool:
    for line in reversed(lines):
        normalized = ANSI_ESCAPE_RE.sub("", line)
        if "opening inbound stream target" in normalized and f"peer={source_peer}" in normalized:
            return True
    return False


def wait_for_routed_peer(
    process: ManagedProcess,
    mark: int,
    candidates: Sequence[str],
    timeout: float,
    context: str,
) -> str:
    routed_peer: Optional[str] = None

    def predicate() -> bool:
        nonlocal routed_peer
        routed_peer = detect_routed_peer(process.lines_since(mark), candidates)
        return routed_peer is not None

    wait_until(f"{context} routed peer", timeout, predicate, interval=0.1)
    assert routed_peer is not None
    return routed_peer


def require_relay_received_stream(
    process: ManagedProcess,
    mark: int,
    source_peer: str,
    timeout: float,
    context: str,
) -> None:
    wait_until(
        f"{context} relay stream from {source_peer}",
        timeout,
        lambda: relay_received_stream(process.lines_since(mark), source_peer),
        interval=0.1,
    )


def scenario_parser(description: str) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--binary", help="tinytier executable path or directory")
    parser.add_argument("--token", default="demo-token")
    parser.add_argument("--log-level", default="debug")
    parser.add_argument("--startup-timeout", type=float, default=10.0)
    parser.add_argument("--request-timeout", type=float, default=8.0)
    parser.add_argument("--settle-seconds", type=float, default=2.5)
    return parser
