import json
import os
import shlex
import subprocess
import tempfile

from .executors import SkipEntry

PROTOCOL = "2025-03-26"
PAPER_ACTIONS = {"exchange_info", "mark_price", "set_margin_leverage", "order", "algo_order", "cancel_algo"}


def _result(line: str, request_id: int) -> dict:
    reply = json.loads(line)
    if (not isinstance(reply, dict) or reply.get("jsonrpc") != "2.0" or "error" in reply
            or type(reply.get("id")) is not int or reply["id"] != request_id
            or not isinstance(reply.get("result"), dict)):
        raise SkipEntry("invalid whale RPC response")
    return reply["result"]


def _parse(stdout: str, action: str) -> dict:
    init, response = stdout.splitlines()
    if _result(init, 1).get("protocolVersion") != PROTOCOL:
        raise SkipEntry("unsupported whale MCP protocol")
    result = _result(response, 2)
    content = result.get("content")
    if (result.get("isError", False) is not False or not isinstance(content, list) or len(content) != 1
            or not isinstance(content[0], dict) or content[0].get("type") != "text"):
        raise SkipEntry("invalid whale tool response")
    payload = json.loads(content[0].get("text"))
    if not isinstance(payload, dict) or payload.get("kind") != "binance_perp" or payload.get("action") != action:
        raise SkipEntry("unexpected whale action")
    return payload


class _WhaleMCP:
    def __init__(self, command: str):
        self.command = command

    def _request(self, action, mode, params, **environment):
        requests = [
            {"id": 1, "method": "initialize", "params": {
                "protocolVersion": PROTOCOL, "capabilities": {}, "clientInfo": {"name": "lee", "version": "1"}}},
            {"method": "notifications/initialized"},
            {"id": 2, "method": "tools/call", "params": {
                "name": "binance_perp", "arguments": {**params, "action": action, "mode": mode}}},
        ]
        try:
            command = shlex.split(self.command)
            if not command:
                raise SkipEntry("missing whale command")
            data = "".join(json.dumps({"jsonrpc": "2.0", **r}, allow_nan=False) + "\n" for r in requests)
            with tempfile.TemporaryDirectory() as home:
                proc = subprocess.run(command, input=data, encoding="utf-8", check=True, timeout=30,
                                      cwd=home, env={"HOME": home, "PATH": os.getenv("PATH", os.defpath), **environment},
                                      stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            return _parse(proc.stdout, action)
        except (OSError, subprocess.SubprocessError, ValueError, TypeError, RecursionError):
            raise SkipEntry("whale request failed") from None


class WhaleMCP(_WhaleMCP):
    def call(self, action: str, **params) -> dict:
        if action not in PAPER_ACTIONS or params.get("mode", "paper") != "paper":
            raise SkipEntry("unsupported whale paper action")
        return self._request(action, "paper", params)


class LiveWhaleMCP(_WhaleMCP):
    def __init__(self, command: str, base_url: str):
        super().__init__(command)
        self.base_url = base_url

    def call(self, action: str, **params) -> dict:
        return self._request(action, "live", params, BINANCE_FUTURES_API_URL=self.base_url)
