#!/usr/bin/env python3
"""Token use and quota of clean-room runs.

usage: scripts/cleanroom/usage.py NAME...

For each run, every session log (`logs/claude-*.jsonl`, one per `run.sh` or
`run.sh --continue`) is summed per model. A finished session's `result` event
gives Claude Code's own totals, subagents included, with a list-price cost. A
session still running is summed from its streamed messages, subagents included,
which report input and cache tokens but only the first few output tokens.

Quota is account-wide: `rate_limit_event`s report the five-hour and seven-day
utilization of everything on the account, including rooms run side by side
and sessions outside the sandbox. The quota estimate splits the change seen
while runs were active in proportion to their list-price costs; that is only as
good as the assumption that quota is weighted like list prices.
"""
import json
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone

ROOT = os.environ.get("CLEANROOM_ROOT", os.path.expanduser("~/cleanroom"))
KEYS = ("input", "output", "cache_read", "cache_write", "cost")


def session(path):
    """Per-model totals, whether the session finished, and utilization samples."""
    messages, final, samples = {}, None, []
    for line in open(path, errors="replace"):
        try:
            event = json.loads(line)
        except ValueError:
            continue
        kind = event.get("type")
        if kind == "rate_limit_event":
            windows = event.get("rate_limit_info", {}).get("unifiedWindows", {})
            when = event.get("written_at")
            if when and windows:
                samples.append((when, {k: v.get("utilization") for k, v in windows.items()}))
        elif kind == "assistant":
            message = event.get("message", {})
            # A streamed message repeats its usage, growing; keep the last report.
            if message.get("usage"):
                messages[message.get("id")] = (message.get("model", "?"), message["usage"])
        elif kind == "result" and event.get("modelUsage"):
            final = {
                model: {
                    "input": u.get("inputTokens", 0),
                    "output": u.get("outputTokens", 0),
                    "cache_read": u.get("cacheReadInputTokens", 0),
                    "cache_write": u.get("cacheCreationInputTokens", 0),
                    "cost": u.get("costUSD", 0.0),
                }
                for model, u in event["modelUsage"].items()
            }
    live = defaultdict(lambda: defaultdict(float))
    for model, usage in messages.values():
        totals = live[model]
        totals["input"] += usage.get("input_tokens", 0)
        totals["output"] += usage.get("output_tokens", 0)
        totals["cache_read"] += usage.get("cache_read_input_tokens", 0)
        totals["cache_write"] += usage.get("cache_creation_input_tokens", 0)
    return (final or live), final is not None, samples


def run(name):
    logs = os.path.join(ROOT, name, "logs")
    files = sorted(f for f in os.listdir(logs) if f.startswith("claude-") and f.endswith(".jsonl"))
    models, samples, finished = defaultdict(lambda: defaultdict(float)), [], 0
    for f in files:
        per_model, done, s = session(os.path.join(logs, f))
        finished += done
        samples += s
        for model, totals in per_model.items():
            for key in KEYS:
                models[model][key] += totals.get(key, 0)
    return models, samples, finished, len(files)


def tokens(n):
    return f"{n / 1e6:.2f}M" if n >= 1e5 else f"{n / 1e3:.1f}k"


def main(names):
    if not names:
        sys.exit(__doc__.strip().splitlines()[2])
    costs, everything = {}, []
    for name in names:
        models, samples, finished, sessions = run(name)
        everything += samples
        cost = sum(t["cost"] for t in models.values())
        costs[name] = cost
        state = f"{finished}/{sessions} sessions finished"
        print(f"{name}  ({state}{'' if finished == sessions else '; a running session shows input and cache tokens so far, but its output and cost only once it finishes'})")
        for model, t in sorted(models.items()):
            print(
                f"  {model:22} in {tokens(t['input']):>8}  out {tokens(t['output']):>8}"
                f"  cache read {tokens(t['cache_read']):>8}  cache write {tokens(t['cache_write']):>8}"
                f"  list ${t['cost']:.2f}"
            )
    if len(everything) < 2:
        return
    everything.sort()
    print("\nAccount quota (shared by every session on the account):")
    for window in ("five_hour", "seven_day"):
        values = [(w, u[window]) for w, u in everything if u.get(window) is not None]
        if values:
            # Utilization falls back when a window resets; sum the rises only.
            rise = sum(max(0.0, b[1] - a[1]) for a, b in zip(values, values[1:]))
            amount = (lambda x: f"{x:.1f} windows") if window == "five_hour" else (lambda x: f"{x:.0%}")
            print(f"  {window:9}  now {values[-1][1]:.0%}  used {amount(rise)} while these runs were active ({values[0][0][:16]}Z to {values[-1][0][:16]}Z)")
            total = sum(costs.values())
            if total > 0 and len(names) > 1:
                split = ", ".join(f"{n} ~{amount(rise * c / total)}" for n, c in costs.items())
                print(f"  {'':9}  split by list cost: {split}")


if __name__ == "__main__":
    main(sys.argv[1:])
