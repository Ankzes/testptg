"""Run predeclared one-factor scenarios on a closed Polyquant tape (Python 3.11+)."""
import argparse
import itertools
import json
from pathlib import Path
import re
import subprocess
import tempfile
import tomllib

# Frozen reference for the 45-minute run. No selection or ranking on realized PnL.
BASE = dict(delay_ms=100, quote_ms=3000, queue_factor="1.5", liquidity="0.5",
            taker_delay_scenario_ms=150)
STRESS = {
    "short_quote": dict(quote_ms=1500),
    "long_quote": dict(quote_ms=5000),
    "faster": dict(delay_ms=50),
    "slower": dict(delay_ms=250),
    "short_queue": dict(queue_factor="1.0"),
    "long_queue": dict(queue_factor="2.0"),
    "thin": dict(liquidity="0.25"),
    "deep": dict(liquidity="0.75"),
}
MODELS = ("strict", "anonymous_conservative", "depth_scenario")
POLICIES = ("baseline", "hold")


def override(raw, values):
    for key, value in values.items():
        pattern = rf"(?m)^[ \t]*{key}[ \t]*=.*$"
        line = f"{key} = {json.dumps(value)}"
        raw, n = re.subn(pattern, line, raw)
        if not n:
            raw += "\n" + line + "\n"
    parsed = tomllib.loads(raw)
    if any(parsed.get(k) != v for k, v in values.items()) or parsed.get("measured_delay"):
        raise ValueError("Expected flat TOML and measured_delay=false")
    return raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("improved.sqlite"))
    parser.add_argument("--config", type=Path, default=Path("config.toml"))
    parser.add_argument("--binary", default="target/release/polyquant")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--stress", nargs="+", choices=[*STRESS, "all"], default=[])
    args = parser.parse_args()
    args.db.resolve(strict=True)
    raw = args.config.read_text()
    cases = {"base": BASE}
    for key in STRESS if "all" in args.stress else args.stress:
        cases[key] = BASE | STRESS[key]
    args.out.mkdir(exist_ok=False)
    trials = len(cases) * len(MODELS) * len(POLICIES)
    plan = dict(cases=cases, models=MODELS, policies=POLICIES, trials=trials,
                database=str(args.db.resolve()), config=tomllib.loads(raw))
    (args.out / "plan.json").write_text(json.dumps(plan, indent=2))
    signature = None
    with tempfile.TemporaryDirectory() as tmp, (args.out / "summary.jsonl").open("x") as log:
        config = Path(tmp) / "case.toml"
        for case, model, policy in itertools.product(cases, MODELS, POLICIES):
            config.write_text(override(raw, cases[case]))
            name = f"{case}-{model}-{policy}"
            cmd = [args.binary, "replay", "--read-only", "--strategy", "b", "--model", model,
                   "--policy", policy, "--db", str(args.db), "--config", str(config),
                   "--trials", str(trials)]
            result = subprocess.run(cmd, capture_output=True, text=True, check=False)
            if result.returncode:
                (args.out / (name + ".error")).write_text(result.stderr)
                raise SystemExit(f"{name} failed, see {args.out}")
            (args.out / (name + ".json")).write_text(result.stdout)
            r = json.loads(result.stdout)["experiments"][0]
            m = r["metrics"]
            current = (r["batches"], m["packets"], m["maker"]["raw_trades"], r["elapsed_ms"])
            if signature is not None and current != signature:
                raise SystemExit("Tape counts changed. Compare a closed recording only.")
            signature = current
            summary = dict(case=case, packets=m["packets"], cancels=m["cancels"],
                           cancel_reasons=m["maker"]["cancel_reasons"], **r["maker_comparison"])
            print(json.dumps(summary), file=log, flush=True)
            print(name, "submitted", m["submitted"], "fills", m["fills"],
                  "net", r["trading_net"], flush=True)


if __name__ == "__main__":
    main()
