"""Offline cross-process tests. Only the test harness contains the synthetic feed."""
import json
import os
from decimal import Decimal as D
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time
import unittest

from adaptive_paper import Ledger, signal_child

ROOT = Path(__file__).resolve().parent


class Binaries(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary = os.environ.get("MEXC_TEST_BIN")
        if not cls.binary:
            result = subprocess.run(
                ["cargo", "test", "--locked", "--no-run", "--bin", "mexc-spread",
                 "--message-format=json"], cwd=ROOT, check=True, text=True, stdout=subprocess.PIPE)
            cls.binary = next(msg["executable"] for msg in map(json.loads, result.stdout.splitlines())
                              if msg.get("executable") and msg["target"]["name"] == "mexc-spread")

        # Concurrent Cargo checks can replace the artifact between child runs.
        stash = tempfile.TemporaryDirectory()
        cls.addClassCleanup(stash.cleanup)
        fixed = Path(stash.name) / "session-test"
        try:
            os.link(cls.binary, fixed)
        except OSError:
            shutil.copy2(cls.binary, fixed)
        cls.binary = fixed


class Session(Binaries):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.state = self.root / "state/paper"
        self.marker = self.state / "unclean.json"
        config = json.loads((ROOT / "config.json").read_text())
        config.update(symbol="UNIUSDT", poll_ms=250, cooldown_ms=1000, paper_latency_ms=250,
                      maker_fee_paper="0.001", taker_fee_paper="0.002", slippage_bps_paper="10")
        (self.root / "config.json").write_text(json.dumps(config))
        (self.root / "feed").write_text("fresh")
        self.log = self.root / "child.log"
        with self.log.open("wb") as stream:
            self.child = subprocess.Popen(
                [self.binary, "--exact", "session_tests::paper_session", "--nocapture"],
                env=dict(os.environ, MEXC_SESSION_CHILD="1"), start_new_session=True,
                cwd=self.root, stdout=stream, stderr=subprocess.STDOUT)
        self.addCleanup(self.reap)
        self.await_order("BUY")

    def reap(self):
        if self.child.poll() is None:
            self.child.kill()
            self.child.wait()

    def until(self, condition):
        limit = time.monotonic() + 8
        while self.child.poll() is None and time.monotonic() < limit:
            if condition():
                return
            time.sleep(.02)
        self.fail(self.log.read_text())

    def stage(self, name):
        tmp = self.root / "next"
        tmp.write_text(name)
        tmp.replace(self.root / "feed")
        if name != "closed":
            ack = self.root / "ack"
            self.until(lambda: ack.exists() and ack.read_text() == name)

    def await_order(self, side):
        self.until(lambda: self.marker.exists() and json.loads(self.marker.read_text())["side"] == side)

    def exposed(self):
        time.sleep(.35)  # Deliberately beyond 250 ms submit latency.
        self.stage("partial_buy")
        self.await_order("SELL")
        self.assertEqual(self.inventory(), 2)

    def inventory(self):
        return D(json.loads((self.state / "wallet.json").read_text())["base"])

    def finished(self, pnl):
        code = self.child.wait(timeout=8)
        text = self.log.read_text()
        self.assertEqual(code, 0, text)
        self.assertFalse(self.marker.exists(), text)
        summary = json.loads((self.state / "session.json").read_text())
        self.assertEqual(summary["phase"], "FLAT")
        self.assertIsNone(summary["active"])
        self.assertEqual(D(summary["base"]), 0)
        self.assertEqual(D(summary["cash"]), 50 + pnl)
        self.assertEqual(D(summary["pnl"]), pnl)
        ledger = Ledger(D("50"), D(".001"), D(".002"))
        for line in text.splitlines():
            ledger.feed(line)
        self.assertFalse(ledger.errors, text)
        self.assertTrue(ledger.flat, text)
        self.assertEqual(ledger.buys, 1, text)
        self.assertEqual(ledger.pnl, pnl, text)

    def test_subminimum_first_fill_accumulates(self):
        time.sleep(.35)
        self.stage("tiny")
        self.until(lambda: (self.state / "wallet.json").exists() and self.inventory() == D(".1"))
        time.sleep(.35)
        self.stage("balance")
        self.await_order("SELL")
        time.sleep(.35)
        self.stage("finish_sell")
        self.until(lambda: self.inventory() == 0)
        signal_child(self.child, signal.SIGINT)
        self.finished(2 * D("4.02") * D(".999") - 8 * D("1.001"))

    def test_thin_bid_waits_for_executable_size(self):
        self.exposed()
        self.stage("thin")
        signal_child(self.child, signal.SIGTERM)
        time.sleep(.8)
        self.assertIsNone(self.child.poll(), self.log.read_text())
        self.assertEqual(self.inventory(), 2)
        self.stage("fresh")
        self.finished(8 * D(".999") * D(".998") - 8 * D("1.001"))

    def test_sigint_cancels_pending_buy(self):
        signal_child(self.child, signal.SIGINT)
        self.finished(D(0))

    def test_trade_buffer_overflow_cancels_without_fills(self):
        time.sleep(.35)
        self.stage("overflow")
        self.until(lambda: "trade backlog lost" in self.log.read_text())
        signal_child(self.child, signal.SIGINT)
        self.finished(D(0))

    def test_maker_exit_reconciles(self):
        self.exposed()
        time.sleep(.35)
        self.stage("finish_sell")
        self.until(lambda: self.inventory() == 0)
        signal_child(self.child, signal.SIGINT)
        self.finished(2 * D("4.02") * D(".999") - 8 * D("1.001"))
        self.assertNotIn("market=true", self.log.read_text())

    def test_sigterm_while_disconnected_exits_at_new_bid(self):
        self.exposed()
        self.stage("gap")
        time.sleep(.40)
        signal_child(self.child, signal.SIGTERM)
        time.sleep(.50)
        self.assertIsNone(self.child.poll(), self.log.read_text())
        self.assertEqual(self.inventory(), 2)
        self.stage("recovered")
        self.finished(2 * D("3.98") * D(".999") * D(".998") - 8 * D("1.001"))

    def test_stale_after_partial_sell_preserves_fills(self):
        self.exposed()
        time.sleep(.35)
        self.stage("partial_sell")
        self.until(lambda: self.inventory() == D("1.5"))
        self.stage("stale")
        time.sleep(.40)
        signal_child(self.child, signal.SIGINT)
        time.sleep(.50)
        self.assertEqual(self.inventory(), D("1.5"))
        self.stage("recovered")
        self.finished(D(".5") * D("4.02") * D(".999")
                      + D("1.5") * D("3.98") * D(".999") * D(".998") - 8 * D("1.001"))

    def test_feed_closes_halted_with_inventory(self):
        self.exposed()
        self.stage("closed")
        self.assertNotEqual(self.child.wait(timeout=8), 0)
        self.assertTrue(self.marker.exists())
        self.assertEqual(self.inventory(), 2)
        summary = json.loads((self.state / "session.json").read_text())
        self.assertEqual(summary["phase"], "HALTED")
        self.assertEqual(D(summary["base"]), 2)
        self.assertEqual(D(summary["cash"]), D("41.992"))


class Rotation(Binaries):
    def test_controller_carries_loss_between_rust_processes(self):
        import contextlib
        import hashlib
        import io
        import sys
        import threading
        from unittest.mock import patch
        import adaptive_paper as controller
        from test_adaptive import cand

        # The real controller launches both test binaries and reconciles each
        # on-disk checkpoint. Only public discovery and the market are fixtures.
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            config = root / "config.json"
            shutil.copyfile(ROOT / "config.json", config)
            binary = root / "target/release/mexc-spread"
            binary.parent.mkdir(parents=True)
            binary.write_text(f"""#!{sys.executable}
import os
open("feed","w").write("fresh")
os.environ["MEXC_SESSION_CHILD"]="1"
os.execl({str(self.binary)!r},"session-test","--exact","session_tests::paper_session","--nocapture")
""")
            binary.chmod(0o700)
            (root / ".v04-build-ok").write_text(hashlib.sha256(binary.read_bytes()).hexdigest())
            markets = [cand("AUSDT", flow="10"), cand("BUSDT")]
            real_trial = controller.trial
            results = []

            def short_trial(binary, cfg, candidate, seconds, grace, session, stop, day):
                def inject():
                    deadline = time.monotonic() + 5
                    while time.monotonic() < deadline:
                        for marker in session.glob(candidate.symbol + "-*/state/paper/unclean.json"):
                            if json.loads(marker.read_text())["side"] == "BUY":
                                time.sleep(.35)
                                path = marker.parents[2]
                                (path / "next").write_text("partial_buy")
                                (path / "next").replace(path / "feed")
                                return
                        time.sleep(.025)
                worker = threading.Thread(target=inject)
                worker.start()
                outcome = real_trial(binary, cfg, candidate, 2.5, grace, session, stop, day)
                worker.join()
                results.append(outcome[3])
                return outcome

            log = io.StringIO()
            with (patch.object(controller, "ROOT", root),
                  patch.object(controller, "discover", return_value=markets),
                  patch.object(controller.scan, "probe", return_value=({}, "")),
                  patch.object(controller, "candidate_from", side_effect=lambda s,*_: next(c for c in markets if c.symbol==s)),
                  patch.object(controller, "trial", side_effect=short_trial),
                  patch.object(controller.signal, "signal"),
                  contextlib.redirect_stdout(log), contextlib.redirect_stderr(log)):
                code = controller.main(["--paper", "--config", str(config), "--trials", "2"])
            self.assertEqual(code, 0, log.getvalue())
            self.assertEqual([x["symbol"] for x in results], ["AUSDT", "BUSDT"], log.getvalue())
            loss = D(8) * (1 - D(".999")**2)
            for i, result in enumerate(results,1):
                self.assertEqual(result["market_cycles"], 1, log.getvalue())
                self.assertEqual(D(result["checkpoint"]["cash"]), 50-i*loss)
            saved = json.loads((root / "adaptive-runs/portfolio.json").read_text())
            self.assertIsNone(saved["pending"])
            self.assertEqual(D(saved["cash"]), 50-2*loss)


if __name__ == "__main__":
    unittest.main()
