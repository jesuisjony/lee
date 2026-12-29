import hmac
import json
import secrets
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from listings.authorization import ApprovalRefused, LiveApproval
from listings.executors import BinanceError, client_id
from listings.mock_fapi import SYM, FakeAccount, MockWhale

from .fakes import Transport
from .test_binance import ENV, TRADE

BASE = "https://venue.invalid"
CANCEL = ["POST", "/binance_perp/cancel_algo",
          json.dumps(dict(symbol=SYM, clientAlgoId=client_id(TRADE["id"], "s")), sort_keys=True)]
SETUP = ["POST", "/binance_perp/set_margin_leverage", json.dumps(dict(symbol=SYM, leverage=1), sort_keys=True)]


class ApprovalTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.env = dict(ENV, BINANCE_FUTURES_BASE_URL=BASE, LISTINGS_LIVE="true",
                        LISTINGS_RUN_ID="reviewed", LISTINGS_TEST_ID="trial",
                        LISTINGS_APPROVAL_DB=folder.name + "/claims.sqlite3",
                        LISTINGS_APPROVAL_SECRET=secrets.token_hex())
        account = FakeAccount()

        def venue(request):
            if request["path"] == "/fapi/v1/openAlgoOrders":
                return 200, [{"clientAlgoId": client_id(event, "s")} for event in (TRADE["id"], "different")]
            return account(request)

        self.transport = Transport(venue)
        self.expires = int(time.time()) + 600

    def writes(self):
        return [path for path in self.transport.paths() if not path.startswith("GET ")]

    def approved(self, **changes):
        claim = dict(strategy="lee", run_id="reviewed", test_id="trial", base_url=BASE,
                     expires_at=self.expires, actions=[CANCEL, SETUP])
        raw = json.dumps({**claim, **changes})
        signature = hmac.digest(self.env["LISTINGS_APPROVAL_SECRET"].encode(), raw.encode(), "sha256")
        return dict(self.env, LISTINGS_APPROVAL=raw, LISTINGS_APPROVAL_SIGNATURE=signature.hex())

    def send(self, approval, action):
        approval.authorize(*action)
        return MockWhale(self.transport).call(action[1].split("/")[-1], **json.loads(action[2]))

    def test_unapproved_writes_never_reach_transport(self):
        good = self.approved()
        for env in (self.env, dict(good, LISTINGS_APPROVAL_SIGNATURE="bad"),
                    dict(good, LISTINGS_APPROVAL=good["LISTINGS_APPROVAL"] + " "),
                    dict(good, LISTINGS_APPROVAL_DB=":memory:"),
                    self.approved(strategy="fomo"), self.approved(run_id="other"),
                    self.approved(test_id="other"), self.approved(base_url="https://other.invalid"),
                    self.approved(expires_at=0), self.approved(actions=[SETUP]),
                    self.approved(actions=[CANCEL, CANCEL]), self.approved(actions=[["DELETE"]])):
            with self.assertRaises(ApprovalRefused):
                self.send(LiveApproval(env, BASE), CANCEL)
        self.assertEqual(self.writes(), [])
        self.send(LiveApproval(good, BASE), CANCEL)

    def test_order_outside_approval_scope_is_refused(self):
        approval = LiveApproval(self.approved(), BASE)
        with self.assertRaises(ApprovalRefused):
            self.send(approval, ["POST", "/binance_perp/order", json.dumps({"symbol": SYM})])
        self.assertEqual(self.writes(), [])

    def test_network_failure_consumes_approval_before_retry(self):
        env = self.approved()
        self.transport = Transport(lambda request: (503, {}) if request["method"] == "POST" else (200, {}))
        approval = LiveApproval(env, BASE)
        with self.assertRaises(BinanceError):
            self.send(approval, SETUP)
        with self.assertRaises(ApprovalRefused):
            self.send(LiveApproval(env, BASE), SETUP)
        self.assertEqual(self.writes(), ["POST /fapi/v1/leverage"])

    def test_scope_and_expiry_apply_after_claim(self):
        approval = LiveApproval(self.approved(), BASE)
        with self.assertRaises(ApprovalRefused):
            self.send(approval, [*CANCEL[:2], json.dumps({"symbol": SYM, "clientAlgoId": "different"})])
        self.send(approval, CANCEL)
        with self.assertRaises(ApprovalRefused):
            self.send(approval, CANCEL)
        with patch("listings.authorization.time.time", return_value=self.expires):
            with self.assertRaises(ApprovalRefused):
                self.send(approval, SETUP)
        self.assertEqual(self.writes(), ["DELETE /fapi/v1/algoOrder"])

    def test_only_claimant_can_continue_and_restart_cannot_replay(self):
        env = self.approved()
        approval = LiveApproval(env, BASE)
        self.send(approval, CANCEL)
        with self.assertRaises(ApprovalRefused):
            self.send(LiveApproval(env, BASE), SETUP)
        self.send(approval, SETUP)
        with self.assertRaises(ApprovalRefused):
            self.send(approval, SETUP)
        self.assertEqual(self.transport.paths().count("POST /fapi/v1/leverage"), 1)
        with self.assertRaises(ApprovalRefused):
            self.send(LiveApproval(env, BASE), CANCEL)

    def test_racing_retries_send_once(self):
        env = self.approved()
        barrier = threading.Barrier(8)

        def attempt(_):
            approval = LiveApproval(env, BASE)
            barrier.wait()
            try:
                self.send(approval, CANCEL)
                return True
            except ApprovalRefused:
                return False

        with ThreadPoolExecutor(8) as pool:
            self.assertEqual(sum(pool.map(attempt, range(8))), 1)
        self.assertEqual(self.writes(), ["DELETE /fapi/v1/algoOrder"])
