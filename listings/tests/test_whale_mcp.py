import json
import shlex
import subprocess
import sys
import unittest
from unittest.mock import patch

from listings.executors import SkipEntry
from listings.whale_mcp import WhaleMCP

FAKE = """
import json, os, sys

init, ready, call = map(json.loads, sys.stdin)
assert init["method"] == "initialize"
assert ready["method"] == "notifications/initialized"
assert call["method"] == "tools/call"
assert call["params"]["name"] == "binance_perp"
args = call["params"]["arguments"]
assert args == {"action": "mark_price", "mode": "paper", "symbol": "XUSDT"}
assert os.getcwd() == os.environ["HOME"]
assert set(os.environ) <= {"PATH", "HOME", "LC_CTYPE"}
print(json.dumps({"jsonrpc": "2.0", "id": init["id"], "result": {"protocolVersion": "2025-03-26"}}))
payload = {"kind": "binance_perp", "action": args["action"], "status": "ok"}
result = {"content": [{"type": "text", "text": json.dumps(payload)}]}
print(json.dumps({"jsonrpc": "2.0", "id": call["id"], "result": result}))
"""


class WhaleTransport(unittest.TestCase):
    def test_local_paper_stdio(self):
        client = WhaleMCP(shlex.join([sys.executable, "-c", FAKE]))
        self.assertEqual(client.call("mark_price", symbol="XUSDT"),
                         {"kind": "binance_perp", "action": "mark_price", "status": "ok"})

    @patch("listings.whale_mcp.subprocess.run")
    def test_private_and_nonpaper_commands_do_not_start_whale(self, run):
        client = WhaleMCP("fake")
        with self.assertRaises(SkipEntry):
            client.call("position_mode")
        with self.assertRaises(SkipEntry):
            client.call("order", mode="dry_run")
        run.assert_not_called()

    @patch("listings.whale_mcp.subprocess.run")
    def test_transport_errors_and_unusable_replies(self, run):
        client = WhaleMCP("fake")
        init = json.dumps({"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-03-26"}})
        payload = json.dumps({"kind": "binance_perp", "action": "order"})
        result = {"content": [{"type": "text", "text": payload}]}
        reply = {"jsonrpc": "2.0", "id": 2, "result": result}
        for invalid in ({"error": {}}, {"id": 3}, {"jsonrpc": "1.0"}, {"result": {**result, "isError": True}},
                        {"result": {"content": []}}, {"result": {"content": [{"type": "text", "text": "{"}]}},
                        {"result": {"content": [{"type": "text", "text": payload.replace("order", "algo_order")}]}}):
            with self.subTest(invalid=invalid), self.assertRaises(SkipEntry):
                run.return_value.stdout = init + "\n" + json.dumps({**reply, **invalid})
                client.call("order")
        run.side_effect = subprocess.TimeoutExpired("fake", 1)
        with self.assertRaises(SkipEntry):
            client.call("order")
