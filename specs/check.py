#!/usr/bin/env python3
"""Check the protocol specs: types, scripted tests, invariants, reachability of
every witness, and that the invariants catch every mutant in mutants.json.

  check.py [--samples N] [--verify STEPS] [SPEC...]

`--verify` also runs Apalache to that many steps (one spec at a time; it can
take minutes and several GB). Mutants marked "trace" break behaviour rather
than safety; compare.py checks that another spec rejects their traces. Mutants
marked "internal" are safety mutants whose effect only private state shows, so
compare.py skips them.

A spec with `temporal live_...` properties says what must happen, not only what
may. TLC checks those in every behaviour of the spec's model, a few at a time,
and it is they that must catch the spec's mutants.
"""
import argparse, itertools, json, pathlib, re, subprocess, sys, tempfile
from concurrent.futures import ThreadPoolExecutor

here = pathlib.Path(__file__).resolve().parent
args = argparse.ArgumentParser()
args.add_argument("--samples", type=int, default=20000)
args.add_argument("--verify", type=int, default=0)
args.add_argument("specs", nargs="*")
args = args.parse_args()
failures = 0
ports = itertools.count(8830)  # each TLC run needs an Apalache server of its own


def quint(*command, timeout=900):
    try:
        done = subprocess.run(["quint", *map(str, command)], capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired:
        return "timeout", ""
    out = done.stdout + done.stderr
    return ("violation" if "[violation]" in out else "ok" if done.returncode == 0 else "error"), out


def report(passed, what, detail=""):
    global failures
    failures += not passed
    print(f"{'ok  ' if passed else 'FAIL'} {what}{' ' + detail if detail else ''}", flush=True)


def simulate(path, name, invariant, samples):
    """Search from `init` and from every `start_…`, a rare state worth more time."""
    for start in ["init", *re.findall(r"action (start_\w+)", path.read_text())]:
        outcome, out = quint("run", path, "--main", name, "--init", start, "--invariant", invariant,
                             "--max-steps", 80, "--max-samples", samples, "--verbosity", 1)
        if outcome != "ok":
            break
    return outcome, out


def check_live(path, properties):
    return quint("verify", path, "--backend", "tlc", "--temporal", ",".join(properties),
                 "--server-endpoint", f"localhost:{next(ports)}")


def mutate(source, mutant):
    """Apply a mutant's replacements; each must match exactly once."""
    edits = [mutant[1:3], *zip(mutant[4::2], mutant[5::2])]
    for old, new in edits:
        if source.count(old) != 1:
            return None
        source = source.replace(old, new)
    return source


if __name__ == "__main__":
    mutants = json.loads((here / "mutants.json").read_text())
    for name in args.specs or ["epilogue", "timeline", "heap", "rsocket", "deltaflow", "follower", "auth", "reads", "leases", "compaction", "branching", "branch_leases", "kernel", "orders"]:
        path = here / f"{name}.qnt"
        source = path.read_text()
        report(quint("typecheck", path)[0] == "ok", f"{name} typechecks")
        if re.search(r"^  run ", source, re.M):
            report(quint("test", path)[0] == "ok", f"{name} scripted tests")
        outcome, out = simulate(path, name, "safety", args.samples)
        report(outcome == "ok", f"{name} safety", outcome)
        for witness in re.findall(r"val (witness_\w+)", source):
            outcome, _ = simulate(path, name, witness, args.samples)
            report(outcome == "violation", f"{name} {witness} reachable")
        if args.verify:
            outcome, _ = quint("verify", path, "--invariant", "safety", "--max-steps", args.verify, timeout=1800)
            report(outcome == "ok", f"{name} verify to {args.verify} steps", outcome)
        live = re.findall(r"temporal (live_\w+)", source)
        if live:
            with tempfile.TemporaryDirectory() as directory, ThreadPoolExecutor(4) as pool:
                runs = [(f"{name} {prop} always", "ok", pool.submit(check_live, path, [prop])) for prop in live]
                for n, mutant in enumerate(mutants[name]):
                    changed = mutate(source, mutant)
                    if changed is None:
                        report(False, f"{name} mutant: {mutant[0]}", "no longer applies")
                        continue
                    copy = pathlib.Path(directory) / str(n) / f"{name}.qnt"
                    copy.parent.mkdir()
                    copy.write_text(changed)
                    runs.append((f"{name} mutant: {mutant[0]}", "violation", pool.submit(check_live, copy, live)))
                for what, expected, run in runs:
                    outcome, out = run.result()
                    report(outcome == expected, what, outcome if outcome == expected else outcome + " " + out[-200:])
            continue
        for mutant in mutants[name]:
            changed = mutate(source, mutant)
            if changed is None:
                report(False, f"{name} mutant: {mutant[0]}", "no longer applies")
                continue
            with tempfile.TemporaryDirectory() as directory:
                copy = pathlib.Path(directory) / f"{name}.qnt"
                copy.write_text(changed)
                if mutant[3:4] == ["trace"]:
                    outcome, out = quint("typecheck", copy)
                    report(outcome == "ok", f"{name} mutant (trace): {mutant[0]}", "applies" if outcome == "ok" else out[:200])
                    continue
                outcome, out = simulate(copy, name, "safety", args.samples)
            report(outcome == "violation", f"{name} mutant: {mutant[0]}", "caught" if outcome == "violation" else outcome + " " + out[-200:])
    sys.exit(bool(failures))
