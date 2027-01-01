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

"""Tests for the MCP stdio client's tool-call error handling."""

import pytest

from artalized_mock.mcp_client import McpClient, McpClientError


def _make_client() -> McpClient:
    """Build an McpClient without going through __init__'s config-file read.

    call_tool only depends on `_send_request`, which the tests monkeypatch
    directly, so the subprocess/config plumbing in __init__ is irrelevant here.
    """
    return McpClient.__new__(McpClient)


class TestCallTool:
    def test_returns_result_on_success(self) -> None:
        client = _make_client()
        client._send_request = lambda method, params: {
            "result": {"content": [{"type": "text", "text": "ok"}]},
        }

        result = client.call_tool("write_output", {"key": "value"})

        assert result == {"content": [{"type": "text", "text": "ok"}]}

    def test_raises_on_top_level_json_rpc_error(self) -> None:
        client = _make_client()
        client._send_request = lambda method, params: {
            "error": {"message": "boom"},
        }

        with pytest.raises(McpClientError, match="boom"):
            client.call_tool("write_output", {"key": "value"})

    def test_raises_on_result_level_is_error(self) -> None:
        """A tool-level rejection (isError: True) must not be swallowed.

        server/artalized_server/mcp.py reports rejections like AC-004's null/missing
        value, AC-010's oversize value, and read_input not-found as a
        JSON-RPC *success* whose result payload sets isError True.
        """
        client = _make_client()
        client._send_request = lambda method, params: {
            "result": {
                "content": [{"type": "text", "text": "write_output requires a non-null 'value'"}],
                "isError": True,
            },
        }

        with pytest.raises(McpClientError, match="write_output requires a non-null 'value'"):
            client.call_tool("write_output", {"key": "value"})

    def test_does_not_raise_when_is_error_false(self) -> None:
        client = _make_client()
        client._send_request = lambda method, params: {
            "result": {"content": [{"type": "text", "text": "ok"}], "isError": False},
        }

        result = client.call_tool("write_output", {"key": "value"})

        assert result["isError"] is False
