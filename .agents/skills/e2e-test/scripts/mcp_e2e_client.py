#!/usr/bin/env python3
"""Lightweight stdlib-only MCP E2E test harness for guild-wars-2-mcp.

Spawns the freshly built guild-wars-2-mcp binary directly (never a stale
pre-running MCP host process), performs the MCP JSON-RPC handshake over stdio,
inspects tool schemas, and invokes tools with real arguments.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import select
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, BinaryIO

DEFAULT_BINARY = "target/release/guild-wars-2-mcp"
PROTOCOL_VERSION = "2025-03-26"
STDERR_MAX_BYTES = 256 * 1024
READ_CHUNK_SIZE = 65536


class McpClientError(RuntimeError):
    """Raised when the MCP server fails to start, respond, or speak valid JSON-RPC."""


class StderrDrainer:
    """Continuously drains a child process's stderr pipe on a daemon thread.

    Prevents pipe-buffer deadlocks when the server emits verbose logs
    (e.g., RUST_LOG=debug or large batch runs).
    """

    def __init__(self, pipe: BinaryIO, max_bytes: int = STDERR_MAX_BYTES) -> None:
        self._pipe = pipe
        self._max_bytes = max_bytes
        self._buf = bytearray()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._run, name="mcp-stderr-drain", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            fd = self._pipe.fileno()
        except (OSError, ValueError):
            return
        while True:
            try:
                chunk = os.read(fd, READ_CHUNK_SIZE)
            except OSError:
                break
            if not chunk:
                break
            with self._lock:
                self._buf.extend(chunk)
                if len(self._buf) > self._max_bytes:
                    excess = len(self._buf) - self._max_bytes
                    del self._buf[:excess]

    def get_text(self) -> str:
        with self._lock:
            return bytes(self._buf).decode("utf-8", errors="replace").strip()

    def join(self, timeout: float = 1.0) -> None:
        self._thread.join(timeout=timeout)


def _close_pipe(pipe: Any) -> None:
    if pipe is None:
        return
    try:
        if not pipe.closed:
            pipe.close()
    except OSError:
        pass


class StdioMcpClient:
    """Minimal synchronous MCP stdio client using newline-delimited JSON-RPC 2.0."""

    def __init__(
        self,
        binary: str,
        timeout: float = 30.0,
        db_url: str | None = None,
        cwd: str | None = None,
    ) -> None:
        self.binary = binary
        self.timeout = timeout
        self.db_url = db_url
        self.cwd = cwd
        self.proc: subprocess.Popen[bytes] | None = None
        self._stderr_drainer: StderrDrainer | None = None
        self._stdout_buf = bytearray()
        self._next_id = 1
        self.server_info: dict[str, Any] = {}

    def __enter__(self) -> "StdioMcpClient":
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def start(self) -> None:
        binary_path = Path(self.binary)
        if not binary_path.exists():
            raise McpClientError(
                f"Binary not found at '{self.binary}'. "
                "Build it first with: cargo build --release -p guild-wars-2-mcp"
            )

        env = os.environ.copy()
        if self.db_url:
            env["CACHE_DATABASE_URL"] = self.db_url

        self._stdout_buf.clear()
        self.proc = subprocess.Popen(
            [str(binary_path), "--stdio"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            cwd=self.cwd,
        )
        try:
            assert self.proc.stderr is not None
            self._stderr_drainer = StderrDrainer(self.proc.stderr)

            resp = self.request(
                "initialize",
                {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "gw2-mcp-e2e", "version": "0.1.0"},
                },
            )
            if "error" in resp:
                raise McpClientError(f"MCP initialize failed: {resp['error']}")
            self.server_info = resp.get("result", {})
            self.notify("notifications/initialized", {})
        except Exception:
            self.close(force=True)
            raise

    def get_stderr(self) -> str:
        if self._stderr_drainer is None:
            return ""
        return self._stderr_drainer.get_text()

    def _send(self, payload: dict[str, Any]) -> None:
        assert self.proc is not None and self.proc.stdin is not None
        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            self.proc.stdin.write(encoded)
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError) as exc:
            stderr_text = self.get_stderr()
            raise McpClientError(
                f"Server exited unexpectedly while sending request.\nStderr:\n{stderr_text}"
            ) from exc

    def _read_line(self, timeout: float) -> str:
        assert self.proc is not None and self.proc.stdout is not None
        fd = self.proc.stdout.fileno()
        deadline = time.monotonic() + timeout

        while True:
            nl = self._stdout_buf.find(b"\n")
            if nl != -1:
                line_bytes = bytes(self._stdout_buf[:nl])
                del self._stdout_buf[: nl + 1]
                return line_bytes.decode("utf-8", errors="replace").strip()

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stderr_text = self.get_stderr()
                raise McpClientError(
                    f"Timed out after {timeout:.1f}s waiting for MCP response.\n"
                    f"Stderr:\n{stderr_text}"
                )

            ready, _, _ = select.select([fd], [], [], min(remaining, 0.25))
            if not ready:
                if self.proc.poll() is not None:
                    # Do one final non-blocking check in case bytes arrived right before exit.
                    ready_after, _, _ = select.select([fd], [], [], 0.05)
                    if not ready_after:
                        if self._stdout_buf:
                            line_bytes = bytes(self._stdout_buf)
                            self._stdout_buf.clear()
                            return line_bytes.decode("utf-8", errors="replace").strip()
                        stderr_text = self.get_stderr()
                        raise McpClientError(
                            f"Server exited with code {self.proc.returncode} before responding.\n"
                            f"Stderr:\n{stderr_text}"
                        )
                else:
                    continue

            chunk = os.read(fd, READ_CHUNK_SIZE)
            if not chunk:
                if self._stdout_buf:
                    line_bytes = bytes(self._stdout_buf)
                    self._stdout_buf.clear()
                    return line_bytes.decode("utf-8", errors="replace").strip()
                stderr_text = self.get_stderr()
                raise McpClientError(
                    f"Server closed stdout unexpectedly (exit code {self.proc.poll()}).\n"
                    f"Stderr:\n{stderr_text}"
                )
            self._stdout_buf.extend(chunk)

    def request(
        self, method: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        req_id = self._next_id
        self._next_id += 1
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params
        self._send(payload)

        deadline = time.monotonic() + self.timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stderr_text = self.get_stderr()
                raise McpClientError(
                    f"Timed out after {self.timeout:.1f}s waiting for MCP response to '{method}'.\n"
                    f"Stderr:\n{stderr_text}"
                )
            line = self._read_line(remaining)
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                raise McpClientError(
                    f"Server emitted non-JSON line on stdout (logs must go to stderr): {line!r}"
                ) from exc

            # Skip server-initiated notifications while awaiting our response ID.
            if isinstance(msg, dict) and msg.get("id") == req_id:
                return msg

    def notify(self, method: str, params: dict[str, Any] | None = None) -> None:
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        self._send(payload)

    def list_tools(self) -> list[dict[str, Any]]:
        resp = self.request("tools/list", {})
        if "error" in resp:
            raise McpClientError(f"tools/list failed: {resp['error']}")
        return resp.get("result", {}).get("tools", [])

    def call_tool(
        self, name: str, arguments: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        resp = self.request(
            "tools/call",
            {"name": name, "arguments": arguments or {}},
        )
        if "error" in resp:
            raise McpClientError(f"tools/call({name}) JSON-RPC error: {resp['error']}")
        return resp.get("result", {})

    def close(self, *, force: bool = False) -> None:
        proc = self.proc
        if proc is None:
            return
        self.proc = None
        try:
            _close_pipe(proc.stdin)
            if force:
                proc.terminate()
                proc.wait(timeout=3)
            else:
                proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.terminate()
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        finally:
            if self._stderr_drainer is not None:
                self._stderr_drainer.join(timeout=1.0)
            _close_pipe(proc.stdin)
            _close_pipe(proc.stdout)
            _close_pipe(proc.stderr)


def extract_content(result: dict[str, Any]) -> Any:
    """Extract text content from CallToolResult, parsing JSON when possible."""
    blocks = result.get("content", [])
    texts: list[str] = []
    for block in blocks:
        if isinstance(block, dict) and block.get("type") == "text":
            texts.append(str(block.get("text", "")))
    joined = "\n".join(texts)
    if len(texts) == 1:
        try:
            return json.loads(texts[0])
        except json.JSONDecodeError:
            return texts[0]
    return joined


def _parse_dotenv_value(raw: str) -> str:
    """Parse a dotenvy-style right-hand value, stripping surrounding quotes and comments."""
    val = raw.lstrip()
    if not val:
        return ""
    if val[0] in ("'", '"'):
        quote = val[0]
        chars: list[str] = []
        escaped = False
        for ch in val[1:]:
            if escaped:
                chars.append(ch)
                escaped = False
            elif quote == '"' and ch == "\\":
                escaped = True
            elif ch == quote:
                break
            else:
                chars.append(ch)
        return "".join(chars).strip()
    # Unquoted value: strip inline comment starting with '#' (either at start or after whitespace).
    val = re.sub(r"(^|\s)#.*$", "", val)
    return val.strip()


def detect_gw2_api_key(dotenv_path: Path = Path(".env")) -> tuple[bool, str]:
    """Check whether GW2_API_KEY is non-empty in env or .env without exposing its value."""
    if os.environ.get("GW2_API_KEY", "").strip():
        return True, "env"
    if dotenv_path.exists():
        for raw_line in dotenv_path.read_text(encoding="utf-8", errors="replace").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            line = re.sub(r"^export\s+", "", line)
            if "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key.strip() == "GW2_API_KEY":
                return bool(_parse_dotenv_value(value)), ".env"
    return False, "none"


def cmd_check_env(args: argparse.Namespace) -> int:
    available, source = detect_gw2_api_key(Path(args.env_file))
    if args.json:
        print(json.dumps({"available": available, "source": source}, indent=2))
    else:
        print(f"GW2_API_KEY available: {available} (source: {source})")
    return 0


def cmd_list_tools(args: argparse.Namespace) -> int:
    with StdioMcpClient(args.binary, timeout=args.timeout, db_url=args.db) as client:
        tools = client.list_tools()

    if args.tools:
        wanted = set(args.tools)
        tools = [t for t in tools if t.get("name") in wanted]
        missing = sorted(wanted - {t.get("name") for t in tools})
        if missing:
            print(f"ERROR: Requested tools not registered: {', '.join(missing)}", file=sys.stderr)
            return 1

    if args.json:
        output = {
            "serverInfo": client.server_info.get("serverInfo"),
            "protocolVersion": client.server_info.get("protocolVersion"),
            "toolCount": len(tools),
            "tools": tools if args.schemas else [
                {"name": t.get("name"), "description": t.get("description")}
                for t in tools
            ],
        }
        print(json.dumps(output, indent=2))
        return 0

    server_info = client.server_info.get("serverInfo", {})
    print(
        f"Server: {server_info.get('name', '?')} v{server_info.get('version', '?')} "
        f"(protocol {client.server_info.get('protocolVersion', '?')})"
    )
    print(f"Tools ({len(tools)}):")
    for tool in tools:
        print(f"  - {tool.get('name')}: {tool.get('description', '')}")
        if args.schemas:
            schema_json = json.dumps(tool.get("inputSchema", {}), indent=4)
            for line in schema_json.splitlines():
                print(f"    {line}")
    return 0


def cmd_call(args: argparse.Namespace) -> int:
    try:
        tool_args = json.loads(args.args) if args.args else {}
    except json.JSONDecodeError as exc:
        print(f"ERROR: Invalid JSON for --args: {exc}", file=sys.stderr)
        return 2
    if not isinstance(tool_args, dict):
        print("ERROR: --args must decode to a JSON object.", file=sys.stderr)
        return 2

    with StdioMcpClient(args.binary, timeout=args.timeout, db_url=args.db) as client:
        result = client.call_tool(args.tool, tool_args)
        stderr_text = client.get_stderr()

    is_error = bool(result.get("isError", False))
    parsed = extract_content(result)

    output = {
        "tool": args.tool,
        "arguments": tool_args,
        "isError": is_error,
        "content": parsed,
    }
    print(json.dumps(output, indent=2))

    ok = is_error if args.expect_error else not is_error
    if not ok:
        expected = "isError=true" if args.expect_error else "isError=false"
        print(f"\nFAIL: expected {expected}, got isError={str(is_error).lower()}", file=sys.stderr)
        if stderr_text:
            print(f"\nServer stderr:\n{stderr_text}", file=sys.stderr)
        return 1
    return 0


def _validate_batch_cases(cases: Any) -> str | None:
    if not isinstance(cases, list) or not cases:
        return "Batch input must be a non-empty JSON array of test cases."
    for idx, case in enumerate(cases, start=1):
        if not isinstance(case, dict):
            return f"Case #{idx} must be a JSON object."
        tool = case.get("tool")
        if not isinstance(tool, str) or not tool.strip():
            return f"Case #{idx} must have a non-empty string 'tool' field."
        if "args" in case and not isinstance(case["args"], dict):
            return f"Case #{idx} 'args' must be a JSON object."
        if "expect_error" in case and not isinstance(case["expect_error"], bool):
            return f"Case #{idx} 'expect_error' must be a boolean."
        if "name" in case and case["name"] is not None and not isinstance(case["name"], str):
            return f"Case #{idx} 'name' must be a string."
    return None


def cmd_batch(args: argparse.Namespace) -> int:
    if args.file:
        raw = Path(args.file).read_text(encoding="utf-8")
    elif args.cases:
        raw = args.cases
    else:
        raw = sys.stdin.read()

    try:
        cases = json.loads(raw)
    except json.JSONDecodeError as exc:
        print(f"ERROR: Invalid JSON batch specification: {exc}", file=sys.stderr)
        return 2

    validation_error = _validate_batch_cases(cases)
    if validation_error:
        print(f"ERROR: {validation_error}", file=sys.stderr)
        return 2

    failures = 0
    results_out: list[dict[str, Any]] = []

    with StdioMcpClient(args.binary, timeout=args.timeout, db_url=args.db) as client:
        for idx, case in enumerate(cases, start=1):
            label = case.get("name") or f"case-{idx}:{case['tool']}"
            tool = case["tool"]
            tool_args = case.get("args", {})
            expect_error = case.get("expect_error", False)

            started = time.monotonic()
            server_died = False
            try:
                result = client.call_tool(tool, tool_args)
                elapsed_ms = int((time.monotonic() - started) * 1000)
                is_error = bool(result.get("isError", False))
                content = extract_content(result)
                passed = is_error if expect_error else not is_error
                error_detail = None
            except McpClientError as exc:
                elapsed_ms = int((time.monotonic() - started) * 1000)
                is_error = True
                content = None
                passed = False
                error_detail = str(exc)
                server_died = client.proc is None or client.proc.poll() is not None

            status = "PASS" if passed else "FAIL"
            if not passed:
                failures += 1

            print(f"[{status}] {label} ({tool}, {elapsed_ms}ms, isError={str(is_error).lower()})")
            entry: dict[str, Any] = {
                "name": label,
                "tool": tool,
                "arguments": tool_args,
                "expectError": expect_error,
                "isError": is_error,
                "passed": passed,
                "elapsedMs": elapsed_ms,
                "content": content,
            }
            if error_detail:
                entry["protocolError"] = error_detail
            results_out.append(entry)

            if args.verbose or not passed:
                preview = json.dumps(content if error_detail is None else error_detail, indent=2)
                if not args.full and len(preview) > 2000:
                    preview = preview[:2000] + "\n... [truncated; pass --full for complete output]"
                print(preview)

            if server_died:
                remaining = len(cases) - idx
                if remaining > 0:
                    failures += remaining
                    exit_code = client.proc.poll() if client.proc is not None else None
                    print(
                        f"ABORT: Server exited (code {exit_code}); skipping {remaining} remaining case(s).",
                        file=sys.stderr,
                    )
                break

        stderr_text = client.get_stderr()

    if args.json_out:
        Path(args.json_out).write_text(json.dumps(results_out, indent=2), encoding="utf-8")

    total = len(cases)
    print(f"\nSummary: {total - failures}/{total} passed")
    if failures and stderr_text:
        print(f"\nServer stderr:\n{stderr_text}", file=sys.stderr)
    return 1 if failures else 0


def _pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _parse_mcp_http_response(body: str, content_type: str) -> dict[str, Any]:
    """Parse a JSON or SSE Streamable HTTP response into a JSON-RPC message dict."""
    stripped = body.strip()
    if "text/event-stream" in content_type.lower() or stripped.startswith("data:") or "\ndata:" in stripped:
        events: list[str] = []
        current: list[str] = []
        for raw_line in body.splitlines():
            line = raw_line.rstrip("\r")
            if line == "":
                if current:
                    events.append("\n".join(current))
                    current = []
            elif line.startswith("data:"):
                data = line[5:]
                if data.startswith(" "):
                    data = data[1:]
                current.append(data)
        if current:
            events.append("\n".join(current))
        for event_data in events:
            event_data = event_data.strip()
            if not event_data:
                continue
            try:
                parsed = json.loads(event_data)
            except json.JSONDecodeError:
                continue
            if isinstance(parsed, dict) and (parsed.get("id") == 1 or "result" in parsed or "error" in parsed):
                return parsed
        raise ValueError(f"No JSON-RPC message found in SSE stream: {body!r}")

    parsed = json.loads(stripped)
    if not isinstance(parsed, dict):
        raise ValueError(f"Expected JSON object, got {type(parsed).__name__}")
    return parsed


def cmd_http_smoke(args: argparse.Namespace) -> int:
    binary_path = Path(args.binary)
    if not binary_path.exists():
        print(f"ERROR: Binary not found at '{args.binary}'.", file=sys.stderr)
        return 1

    port = _pick_free_port()
    bind_addr = f"127.0.0.1:{port}"
    env = os.environ.copy()
    # Explicitly set "http" (not unset) so dotenvy cannot override it with MCP_TRANSPORT=stdio from .env.
    env["MCP_TRANSPORT"] = "http"
    env["MCP_BIND_ADDR"] = bind_addr
    if args.db:
        env["CACHE_DATABASE_URL"] = args.db

    # Bypass any HTTP_PROXY/ALL_PROXY for loopback health & MCP requests.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    proc = subprocess.Popen(
        [str(binary_path)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        env=env,
    )
    assert proc.stderr is not None
    stderr_drainer = StderrDrainer(proc.stderr)

    try:
        health_url = f"http://{bind_addr}/health"
        deadline = time.monotonic() + args.timeout
        health_body = ""
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                stderr_drainer.join(timeout=1.0)
                print(
                    f"FAIL: HTTP server exited prematurely ({proc.returncode}).\n"
                    f"{stderr_drainer.get_text()}",
                    file=sys.stderr,
                )
                return 1
            try:
                with opener.open(health_url, timeout=1.0) as resp:
                    if resp.status == 200:
                        health_body = resp.read().decode("utf-8", errors="replace").strip()
                        break
            except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
                last_err = exc
                time.sleep(0.15)
        else:
            stderr_text = stderr_drainer.get_text()
            msg = f"FAIL: Timed out waiting for {health_url}"
            if last_err:
                msg += f" (last error: {last_err})"
            if stderr_text:
                msg += f"\nServer stderr:\n{stderr_text}"
            print(msg, file=sys.stderr)
            return 1

        if health_body != "ok":
            print(f"FAIL: Unexpected /health body: {health_body!r}", file=sys.stderr)
            return 1
        print(f"[PASS] GET /health -> 200 {health_body!r}")

        mcp_url = f"http://{bind_addr}/mcp"
        init_payload = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {},
                    "clientInfo": {"name": "gw2-mcp-http-smoke", "version": "0.1.0"},
                },
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            mcp_url,
            data=init_payload,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            },
            method="POST",
        )
        try:
            with opener.open(req, timeout=args.timeout) as resp:
                status = resp.status
                content_type = resp.headers.get("Content-Type", "")
                body = resp.read().decode("utf-8", errors="replace")
        except urllib.error.HTTPError as exc:
            err_body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
            stderr_text = stderr_drainer.get_text()
            print(
                f"FAIL: POST /mcp returned HTTP {exc.code}: {err_body}\n"
                + (f"Server stderr:\n{stderr_text}" if stderr_text else ""),
                file=sys.stderr,
            )
            return 1
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as exc:
            stderr_text = stderr_drainer.get_text()
            print(
                f"FAIL: POST /mcp request failed: {exc}\n"
                + (f"Server stderr:\n{stderr_text}" if stderr_text else ""),
                file=sys.stderr,
            )
            return 1

        if status != 200:
            print(f"FAIL: Unexpected /mcp HTTP status ({status}): {body}", file=sys.stderr)
            return 1

        try:
            msg = _parse_mcp_http_response(body, content_type)
        except (json.JSONDecodeError, ValueError) as exc:
            print(f"FAIL: Could not parse /mcp initialize response ({exc}): {body!r}", file=sys.stderr)
            return 1

        if "error" in msg:
            print(f"FAIL: /mcp initialize returned JSON-RPC error: {msg['error']}", file=sys.stderr)
            return 1

        server_name = msg.get("result", {}).get("serverInfo", {}).get("name")
        if server_name != "guild-wars-2-mcp":
            print(
                f"FAIL: Unexpected serverInfo.name={server_name!r} in /mcp initialize response: {msg}",
                file=sys.stderr,
            )
            return 1

        print(f"[PASS] POST /mcp initialize -> {status} (serverInfo.name={server_name!r})")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        stderr_drainer.join(timeout=1.0)
        _close_pipe(proc.stderr)


def build_parser() -> argparse.ArgumentParser:
    # Shared parent parser with SUPPRESS defaults so global flags work both before and after subcommands.
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--binary",
        default=argparse.SUPPRESS,
        help=f"Path to compiled guild-wars-2-mcp binary (default: {DEFAULT_BINARY}).",
    )
    common.add_argument(
        "--timeout",
        type=float,
        default=argparse.SUPPRESS,
        help="Per-request timeout in seconds (default: 30).",
    )
    common.add_argument(
        "--db",
        default=argparse.SUPPRESS,
        help="Optional override for CACHE_DATABASE_URL.",
    )

    parser = argparse.ArgumentParser(
        description="End-to-end MCP test harness for guild-wars-2-mcp."
    )
    parser.add_argument(
        "--binary",
        default=DEFAULT_BINARY,
        help=f"Path to compiled guild-wars-2-mcp binary (default: {DEFAULT_BINARY}).",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=30.0,
        help="Per-request timeout in seconds (default: 30).",
    )
    parser.add_argument(
        "--db",
        default=None,
        help="Optional override for CACHE_DATABASE_URL.",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    p_env = sub.add_parser(
        "check-env",
        parents=[common],
        help="Check whether GW2_API_KEY is available in env or .env (without printing it).",
    )
    p_env.add_argument(
        "--env-file",
        default=".env",
        help="Path to .env file to inspect (default: .env).",
    )
    p_env.add_argument("--json", action="store_true", help="Emit machine-readable JSON.")
    p_env.set_defaults(func=cmd_check_env)

    p_list = sub.add_parser(
        "list-tools",
        parents=[common],
        help="Run MCP handshake and list registered tools.",
    )
    p_list.add_argument("--schemas", action="store_true", help="Include full JSON input schemas.")
    p_list.add_argument("--json", action="store_true", help="Emit machine-readable JSON.")
    p_list.add_argument(
        "--tools",
        nargs="+",
        help="Optional subset of tool names to verify and display.",
    )
    p_list.set_defaults(func=cmd_list_tools)

    p_call = sub.add_parser(
        "call",
        parents=[common],
        help="Call a single MCP tool against the binary.",
    )
    p_call.add_argument("--tool", required=True, help="MCP tool name to invoke.")
    p_call.add_argument("--args", default="{}", help="JSON object string of tool arguments.")
    p_call.add_argument(
        "--expect-error",
        action="store_true",
        help="Expect isError=true (pass on graceful tool error, fail on success).",
    )
    p_call.set_defaults(func=cmd_call)

    p_batch = sub.add_parser(
        "batch",
        parents=[common],
        help="Run multiple tool calls in one MCP session.",
    )
    p_batch.add_argument("--file", help="Path to JSON file containing test case array.")
    p_batch.add_argument("--cases", help="Inline JSON string containing test case array.")
    p_batch.add_argument(
        "--verbose",
        action="store_true",
        help="Print tool output payloads even for passing cases.",
    )
    p_batch.add_argument(
        "--full",
        action="store_true",
        help="Do not truncate long payloads in verbose output.",
    )
    p_batch.add_argument(
        "--json-out",
        help="Optional file path to write full JSON results.",
    )
    p_batch.set_defaults(func=cmd_batch)

    p_http = sub.add_parser(
        "http-smoke",
        parents=[common],
        help="Verify Streamable HTTP /health and /mcp initialize.",
    )
    p_http.set_defaults(func=cmd_http_smoke)

    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    try:
        return int(args.func(args))
    except McpClientError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
