# Copyright 2026 Dennis Logghe
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""MCP JSON-RPC client over stdio for artalized-mock-agent."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path


class McpClientError(Exception):
    """Raised when an MCP tool call fails."""


class McpClient:
    """Manages an MCP stdio server subprocess and dispatches tool calls.

    The client spawns the MCP server as a subprocess, performs the MCP
    initialize handshake, then invokes tools via JSON-RPC requests written
    to the server's stdin. Responses are read from stdout.
    """

    def __init__(self, mcp_config_path: Path) -> None:
        config = json.loads(mcp_config_path.read_text(encoding="utf-8"))
        servers = config.get("mcpServers", {})
        if not servers:
            raise McpClientError("No MCP servers defined in config")

        server_name = next(iter(servers))
        server_cfg = servers[server_name]
        self._command = server_cfg["command"]
        self._args = server_cfg.get("args", [])
        self._env = server_cfg.get("env", {})
        self._process: subprocess.Popen | None = None
        self._request_id = 0

    def start(self) -> None:
        """Start the MCP server subprocess and perform initialization."""
        import os

        env = {**os.environ, **self._env}
        self._process = subprocess.Popen(
            [self._command, *self._args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            text=True,
        )
        self._initialize()

    def stop(self) -> None:
        """Terminate the MCP server subprocess."""
        if self._process:
            self._process.terminate()
            try:
                self._process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self._process.kill()
            self._process = None

    def call_tool(self, tool_name: str, arguments: dict) -> dict:
        """Invoke an MCP tool and return the result.

        Args:
            tool_name: Name of the MCP tool to call.
            arguments: Tool arguments dict.

        Returns:
            The result dict from the MCP response.

        Raises:
            McpClientError: If the tool call fails or returns an error.
        """
        response = self._send_request(
            "tools/call",
            {
                "name": tool_name,
                "arguments": arguments,
            },
        )

        if "error" in response:
            err = response["error"]
            raise McpClientError(f"MCP tool '{tool_name}' failed: {err.get('message', err)}")

        result = response.get("result", {})
        if result.get("isError"):
            raise McpClientError(
                f"MCP tool '{tool_name}' returned an error: {result.get('content')}"
            )

        return result

    def _initialize(self) -> None:
        """Perform the MCP initialize handshake."""
        response = self._send_request(
            "initialize",
            {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "artalized-mock-agent", "version": "0.1.0"},
            },
        )

        if "error" in response:
            raise McpClientError(f"MCP initialization failed: {response['error']}")

        self._send_notification("notifications/initialized", {})

    def _send_request(self, method: str, params: dict) -> dict:
        """Send a JSON-RPC request and return the response."""
        self._request_id += 1
        message = {
            "jsonrpc": "2.0",
            "id": self._request_id,
            "method": method,
            "params": params,
        }
        self._write(message)
        return self._read_response()

    def _send_notification(self, method: str, params: dict) -> None:
        """Send a JSON-RPC notification (no response expected)."""
        message = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }
        self._write(message)

    def _write(self, message: dict) -> None:
        """Write a JSON-RPC message to the server's stdin."""
        if not self._process or not self._process.stdin:
            raise McpClientError("MCP server not running")
        line = json.dumps(message)
        self._process.stdin.write(line + "\n")
        self._process.stdin.flush()

    def _read_response(self) -> dict:
        """Read a JSON-RPC response from the server's stdout."""
        if not self._process or not self._process.stdout:
            raise McpClientError("MCP server not running")

        while True:
            line = self._process.stdout.readline()
            if not line:
                stderr_output = ""
                if self._process.stderr:
                    stderr_output = self._process.stderr.read()
                raise McpClientError(
                    f"MCP server closed stdout unexpectedly. stderr: {stderr_output}"
                )

            line = line.strip()
            if not line:
                continue

            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                print(f"[mock-agent] skipping non-JSON line: {line}", file=sys.stderr)
                continue

            # Skip notifications from the server
            if "id" not in msg:
                continue

            return msg
