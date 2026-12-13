import json
import unittest

from listings import core, engine

from .fakes import T0, PublicApi
from .test_engine import Harness, upbit_event


class NoticeScreening(unittest.TestCase):
    def outcome(self, raw):
        h = Harness(self, PublicApi(korean_trades=[T0]))
        engine.ingest(h.store, raw, T0)
        h.tick(T0 + core.HOUR)
        row = h.row()
        return row["state"], row["reason"]

    def test_explicit_non_krw_pairs_on_either_exchange(self):
        for exchange in ("Upbit", "Bithumb"):
            for pairs in ("BTC-X", "USDT-X", "BTC-X|USDT-X|KRW-OTHER"):
                with self.subTest(exchange=exchange, pairs=pairs):
                    self.assertEqual(self.outcome(upbit_event(exchange=exchange, pairs=pairs)),
                                     ("skipped", "no_krw_pair"))

    def test_bithumb_btc_notice_without_pair_data(self):
        raw = dict(upbit_event(exchange="Bithumb", pairs=""), title="X BTC market listing")
        self.assertEqual(self.outcome(raw), ("skipped", "no_krw_pair"))

    def test_live_label_does_not_override_notice(self):
        for title in ("Investment-caution designation", "Delisting notice", "Binance Futures Will Launch X",
                      "투자유의종목 지정", "거래지원 종료"):
            with self.subTest(title=title):
                self.assertEqual(self.outcome(dict(upbit_event(), title=title)), ("skipped", "non_listing_event"))
        self.assertEqual(self.outcome(dict(upbit_event(), title="X spot and futures listing")), ("open", None))

    def test_swap_and_rebrand_notices(self):
        listing = {"exchange": "Bithumb", "baseAssetSymbol": "X", "pairSymbols": ["KRW-X"]}
        body = {"event": "listing_live", "listing": dict(listing, title="X Token Swap")}
        raw = {"id": "1", "recv_ms": T0, "body": json.dumps(body)}
        self.assertEqual(self.outcome(raw), ("skipped", "token_swap"))
        self.assertEqual(self.outcome(dict(upbit_event(), notice="X rebranding")), ("skipped", "token_swap"))
        self.assertEqual(self.outcome(dict(upbit_event(), tokenSwap=True)), ("skipped", "token_swap"))
        self.assertEqual(self.outcome(upbit_event(symbol="X_OLD")), ("skipped", "relisting"))
