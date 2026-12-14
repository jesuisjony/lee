from __future__ import annotations

import hmac
import json
import os
import sqlite3
import threading
import time
from contextlib import closing

Action = tuple[str, str, str]


class ApprovalRefused(Exception):
    pass


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError
    return fields


def _verify(env, base_url: str) -> tuple[int, set[Action]]:
    raw = env["LISTINGS_APPROVAL"]
    secret = env["LISTINGS_APPROVAL_SECRET"]
    if not secret.strip():
        raise ValueError
    signature = hmac.digest(secret.encode(), raw.encode(), "sha256").hex()
    if not hmac.compare_digest(signature, env["LISTINGS_APPROVAL_SIGNATURE"]):
        raise ValueError

    claim = json.loads(raw, object_pairs_hook=_unique_fields)
    if not isinstance(claim, dict):
        raise ValueError
    expires = claim.pop("expires_at")
    actions = claim.pop("actions")
    run_id, test_id = env["LISTINGS_RUN_ID"], env["LISTINGS_TEST_ID"]
    if not run_id.strip() or not test_id.strip() or type(expires) is not int:
        raise ValueError
    if claim != dict(strategy="lee", run_id=run_id, test_id=test_id, base_url=base_url):
        raise ValueError
    if not isinstance(actions, list) or not actions:
        raise ValueError
    scope = set()
    for action in actions:
        if not isinstance(action, list) or len(action) != 3 or not all(isinstance(s, str) for s in action):
            raise ValueError
        method, path, params = action
        if method not in ("POST", "DELETE", "PUT", "PATCH") or not path.startswith("/"):
            raise ValueError
        scope.add((method, path, params))
    if len(scope) != len(actions):
        raise ValueError
    return expires, scope


class LiveApproval:
    def __init__(self, env, base_url: str):
        self._lock = threading.Lock()
        self._owner = None
        self._remaining: set[Action] = set()
        try:
            self._db = env["LISTINGS_APPROVAL_DB"]
            self._test_id = env["LISTINGS_TEST_ID"]
            if os.path.isabs(self._db):
                self._expires, self._remaining = _verify(env, base_url)
        except (KeyError, ValueError, TypeError, AttributeError, RecursionError):
            pass

    def _claim(self):
        try:
            with closing(sqlite3.connect(self._db)) as db, db:
                db.execute("BEGIN IMMEDIATE")
                db.execute("CREATE TABLE IF NOT EXISTS lee_approvals (test_id TEXT PRIMARY KEY)")
                if time.time() >= self._expires:
                    raise ApprovalRefused
                db.execute("INSERT INTO lee_approvals (test_id) VALUES (?)", (self._test_id,))
        except (sqlite3.Error, ValueError):
            raise ApprovalRefused from None

    def authorize(self, method: str, path: str, params: str) -> None:
        action = method, path, params
        with self._lock:
            if action not in self._remaining or time.time() >= self._expires:
                raise ApprovalRefused
            if self._owner is None:
                self._claim()
                self._owner = os.getpid()
            if self._owner != os.getpid() or time.time() >= self._expires:
                raise ApprovalRefused
            self._remaining.remove(action)
