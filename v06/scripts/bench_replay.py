"""Linux. Reproducible offline SELL policy comparison; no exchange requests."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import random
import statistics
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]


def fixture(path, varied=False):
    rng = random.Random(603)
    paths = [[f"{100+rng.randint(25,75)/100:.2f}" for _ in range(35)] for _ in range(18)]
    bursts = [rng.randrange(65,1800)*50 for _ in paths]
    start = 1_728_000_000_000
    rules = dict(base="SIM", tick="0.01", step="0.0001", min_qty="0.0001",
                 min_notional="1", market_min="1")
    with path.open("w") as f:
        def emit(key, **data):
            print(json.dumps({key: data}, separators=(",", ":")), file=f)

        emit("Header", version=1, symbol="SIMUSDT", start_ms=start, rules=rules)
        # One entry opportunity per episode, then ask oscillations and a
        # liquidity burst at different time horizons, or no buyer at all.
        for ms in range(0, 105_000 * 18, 50):
            episode, phase = divmod(ms, 105_000)
            ask = ("100.50", "100.55", "100.46", "100.44")[(phase // 5_000) % 4]
            if varied:
                ask = paths[episode][phase // 3000]
            quality = dict(depth_imbalance="0", momentum_bps="0",
                           warmed=1000 <= phase <= 2800)
            book = dict(bid="100", ask=ask, bid_qty="2", ask_qty="2",
                        server_ms=start + ms, quality=quality)
            emit("Event", elapsed=ms, event={"Book": book})
            burst = (3100, 8100, 17500, 38000, 68000, None)[episode % 6]
            if varied:
                burst = bursts[episode]
            if phase == 2650 or phase == burst:
                sell = phase == 2650
                trade = dict(price="100" if sell else ask, qty="5",
                             at_ms=start + ms, side="Sell" if sell else "Buy")
                emit("Event", elapsed=ms, event={"Trade": trade})
        emit("End", elapsed=ms)


def run(binary, config, path, baseline):
    env = dict(os.environ, MEXC_REPLAY_BASELINE=str(int(baseline)),
               TOKIO_WORKER_THREADS="2")
    with tempfile.TemporaryFile() as output:
        p = subprocess.Popen([binary, "replay", config, path], cwd=ROOT, env=env, stdout=output)
        # ru_maxrss may include pre-exec Python memory. Sample the Rust process.
        peak = 0
        proc = Path(f"/proc/{p.pid}")
        while True:
            pid, status, usage = os.wait4(p.pid, os.WNOHANG)
            if pid:
                break
            try:
                raw = (proc / "status").read_text()
                if raw.startswith("Name:\tmexc-spread\n"):
                    rss = re.search(r"VmHWM:\s+(\d+)", raw)
                    if rss:
                        peak = max(peak, int(rss[1]))
            except (FileNotFoundError, ProcessLookupError):
                pass
            time.sleep(.005)
        p.returncode = os.waitstatus_to_exitcode(status)
        if p.returncode:
            raise RuntimeError(f"replay exited {p.returncode}")
        output.seek(0)
        values = dict(re.findall(r"(\w+)=([^\s]+)", output.read().decode()))
    assert float(values["inventory"]) == 0 and values["open_order"] == "false"
    return values, (usage.ru_utime + usage.ru_stime) * 1000, peak


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/mexc-spread")
    parser.add_argument("--varied", action="store_true", help="second fixture with seeded ask and burst times")
    parser.add_argument("--min-age", type=int, default=5000, help="SELL minimum age, ms")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--original", action="store_true", help="pre-change replay, 100 ms allowed")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as td:
        path = Path(td) / "synthetic.jsonl"
        fixture(path, args.varied)
        print("SHA256", hashlib.sha256(path.read_bytes()).hexdigest())
        cfg = json.loads((ROOT / "config.json").read_text())
        cfg.update(sell_reprice_min_ms=args.min_age, symbol="SIMUSDT", min_net_bps="1", buy_ttl_ms=20000, cooldown_ms=1000,
                   paper_latency_ms=250, queue_ahead_multiplier="2")
        if args.original:
            cfg = {k: v for k, v in cfg.items() if not k.startswith("sell_reprice")}
        config = Path(td) / "settings.json"
        print("policy poll hold buys reprices market pnl cpu_ms rss_KiB")
        for poll in (100, 250, 500):
            for hold in (30, 60, 90):
                cfg.update(poll_ms=poll, max_hold_ms=hold * 1000)
                config.write_text(json.dumps(cfg))
                for baseline in ([True] if args.original else [True, False]):
                    results = [run(args.binary.resolve(), config, path, baseline)
                               for _ in range(args.runs)]
                    v = results[0][0]
                    assert all(r[0] == v for r in results)
                    if not args.original:
                        assert v["baseline"] == str(baseline).lower()
                    assert int(v["buy_fills"]) > 0
                    print("old" if baseline else "new", poll, hold, v["buy_fills"],
                          v.get("reprices", "-"), v["market_exits"], v["pnl"],
                          round(statistics.median(r[1] for r in results), 1),
                          max(r[2] for r in results), flush=True)


if __name__ == "__main__":
    main()
