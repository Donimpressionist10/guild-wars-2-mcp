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
import select
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

DEFAULT_BINARY = "target/release/guild-wars-2-mcp"
PROTOCOL_VERSION = "2025-03-26"


class McpClientError(RuntimeError):
    """Raised when the MCP server fails to start, respond, or speak valid JSON-RPC."""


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

        self.proc = subprocess.Popen(
            [str(binary_path), "--stdio"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            cwd=self.cwd,
        )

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

    def _send(self, payload: dict[str, Any]) -> None:
        assert self.proc is not None and self.proc.stdin is not None
        encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        try:
            self.proc.stdin.write(encoded)
            self.proc.stdin.flush()
        except BrokenPipeError as exc:
            stderr_text = self.read_stderr_nonblocking()
            raise McpClientError(
                f"Server exited unexpectedly while sending request.\nStderr:\n{stderr_text}"
            ) from exc

    def _read_line(self, timeout: float) -> str:
        assert self.proc is not None and self.proc.stdout is not None
        fd = self.proc.stdout.fileno()
        deadline = time.monotonic() + timeout
        buf = bytearray()

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                stderr_text = self.read_stderr_nonblocking()
                raise McpClientError(
                    f"Timed out after {timeout:.1f}s waiting for MCP response.\n"
                    f"Stderr:\n{stderr_text}"
                )
            ready, _, _ = select.select([fd], [], [], min(remaining, 0.25))
            if not ready:
                if self.proc.poll() is not None:
                    stderr_text = self.read_stderr_nonblocking()
                    raise McpClientError(
                        f"Server exited with code {self.proc.returncode} before responding.\n"
                        f"Stderr:\n{stderr_text}"
                    )
                continue

            chunk = os.read(fd, 1)
            if not chunk:
                if buf:
                    break
                stderr_text = self.read_stderr_nonblocking()
                raise McpClientError(
                    f"Server closed stdout unexpectedly (exit code {self.proc.poll()}).\n"
                    f"Stderr:\n{stderr_text}"
                )
            if chunk == b"\n":
                break
            buf.extend(chunk)

        return buf.decode("utf-8", errors="replace").strip()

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
            remaining = max(0.1, deadline - time.monotonic())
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

    def read_stderr_nonblocking(self) -> str:
        if self.proc is None or self.proc.stderr is None:
            return ""
        fd = self.proc.stderr.fileno()
        chunks: list[bytes] = []
        while True:
            ready, _, _ = select.select([fd], [], [], 0.05)
            if not ready:
                break
            data = os.read(fd, 65536)
            if not data:
                break
            chunks.append(data)
        return b"".join(chunks).decode("utf-8", errors="replace").strip()

    def close(self) -> None:
        if self.proc is None:
            return
        try:
            if self.proc.stdin and not self.proc.stdin.closed:
                self.proc.stdin.close()
            self.proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        finally:
            self.proc = None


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
        stderr_text = client.read_stderr_nonblocking()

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

    if not isinstance(cases, list) or not cases:
        print("ERROR: Batch input must be a non-empty JSON array of test cases.", file=sys.stderr)
        return 2

    failures = 0
    results_out: list[dict[str, Any]] = []

    with StdioMcpClient(args.binary, timeout=args.timeout, db_url=args.db) as client:
        for idx, case in enumerate(cases, start=1):
            label = case.get("name") or f"case-{idx}:{case.get('tool')}"
            tool = case["tool"]
            tool_args = case.get("args", {})
            expect_error = bool(case.get("expect_error", False))

            started = time.monotonic()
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

            status = "PASS" if passed else "FAIL"
            if not passed:
                failures += 1

            print(f"[{status}] {label} ({tool}, {elapsed_ms}ms, isError={str(is_error).lower()})")
            entry = {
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

        stderr_text = client.read_stderr_nonblocking()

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


def cmd_http_smoke(args: argparse.Namespace) -> int:
    binary_path = Path(args.binary)
    if not binary_path.exists():
        print(f"ERROR: Binary not found at '{args.binary}'.", file=sys.stderr)
        return 1

    port = _pick_free_port()
    bind_addr = f"127.0.0.1:{port}"
    env = os.environ.copy()
    env.pop("MCP_TRANSPORT", None)
    env["MCP_BIND_ADDR"] = bind_addr
    if args.db:
        env["CACHE_DATABASE_URL"] = args.db

    proc = subprocess.Popen(
        [str(binary_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )
    try:
        health_url = f"http://{bind_addr}/health"
        deadline = time.monotonic() + args.timeout
        health_body = ""
        last_err: Exception | None = None
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                stderr_text = proc.stderr.read().decode("utf-8", errors="replace") if proc.stderr else ""
                print(
                    f"FAIL: HTTP server exited prematurely ({proc.returncode}).\n{stderr_text}",
                    file=sys.stderr,
                )
                return 1
            try:
                with urllib.request.urlopen(health_url, timeout=1.0) as resp:
                    if resp.status == 200:
                        health_body = resp.read().decode("utf-8", errors="replace").strip()
                        break
            except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
                last_err = exc
                time.sleep(0.15)
        else:
            proc.terminate()
            stderr_text = ""
            if proc.stderr:
                try:
                    _, err_bytes = proc.communicate(timeout=2)
                    stderr_text = err_bytes.decode("utf-8", errors="replace").strip()
                except subprocess.TimeoutExpired:
                    pass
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
        with urllib.request.urlopen(req, timeout=args.timeout) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            if resp.status != 200 or "guild-wars-2-mcp" not in body:
                print(f"FAIL: Unexpected /mcp initialize response ({resp.status}): {body}", file=sys.stderr)
                return 1
            print(f"[PASS] POST /mcp initialize -> {resp.status} (server identified as guild-wars-2-mcp)")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def build_parser() -> argparse.ArgumentParser:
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

    p_list = sub.add_parser("list-tools", help="Run MCP handshake and list registered tools.")
    p_list.add_argument("--schemas", action="store_true", help="Include full JSON input schemas.")
    p_list.add_argument("--json", action="store_true", help="Emit machine-readable JSON.")
    p_list.add_argument(
        "--tools",
        nargs="+",
        help="Optional subset of tool names to verify and display.",
    )
    p_list.set_defaults(func=cmd_list_tools)

    p_call = sub.add_parser("call", help="Call a single MCP tool against the binary.")
    p_call.add_argument("--tool", required=True, help="MCP tool name to invoke.")
    p_call.add_argument("--args", default="{}", help="JSON object string of tool arguments.")
    p_call.add_argument(
        "--expect-error",
        action="store_true",
        help="Expect isError=true (pass on graceful tool error, fail on success).",
    )
    p_call.set_defaults(func=cmd_call)

    p_batch = sub.add_parser("batch", help="Run multiple tool calls in one MCP session.")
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

    p_http = sub.add_parser("http-smoke", help="Verify Streamable HTTP /health and /mcp initialize.")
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
