#!/usr/bin/env python3
"""Check the protocol specs: types, scripted tests, invariants, reachability of
every witness, and that the invariants catch every mutant in mutants.json.

  check.py [--all] [--samples N] [--jobs N] [--prove] [--verify STEPS] [--depths] [SPEC...]
  check.py --report [SPEC...]

What passes is recorded in evidence.json, with the spec it was checked on, and isn't
repeated until the spec changes, or its mutants do; `--all` repeats it.

A spec with an `inductive` invariant is proven: every start satisfies it, one step from any
state that does (`anywhere`) keeps it, and `safety` follows, so that holds in every
behaviour of the model, however long. `--prove` also requires every mutant to break that step.

`--verify` has Apalache look at every behaviour of up to that many steps from each start. That
says little if less than that is needed to reach what matters. `--depths` finds in how few
steps the witnesses are reached and the mutants break `safety`, and `--report` puts these
beside what was verified. They are upper bounds: simulation may miss a shorter way.

Mutants marked "trace" break behaviour rather than safety; compare.py checks that
another spec rejects their traces. Mutants marked "internal" are safety mutants whose
effect only private state shows, so compare.py skips them.

A spec with `temporal live_...` properties says what must happen, not only what
may. TLC checks those in every behaviour of the spec's model, a few at a time,
and it is they that must catch the spec's mutants.
"""
import argparse, hashlib, itertools, json, os, pathlib, re, signal, subprocess, sys, tempfile, threading, time
from concurrent.futures import ThreadPoolExecutor

here = pathlib.Path(__file__).resolve().parent
SPECS = ["epilogue", "timeline", "heap", "rsocket", "deltaflow", "follower", "auth", "reads", "leases",
         "compaction", "branching", "branch_leases", "kernel", "orders"]
STEPS = 80
failures = 0
ports = itertools.count(8830)  # each Apalache or TLC run needs a server of its own
printing = threading.Lock()
running, starting = set(), threading.RLock()


def stop_with(clean):
    """End all that was started once this is told to stop, as nothing else will."""
    def stop(number, _):
        with starting:  # and never let go, so that nothing starts after
            for process in running:
                os.killpg(process.pid, signal.SIGKILL)
            clean()
            os._exit(128 + number)
    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(number, stop)


def quint(*command, timeout=900):
    """The outcome and the output. Quint's evaluator and servers outlive a quint that is
    killed alone, so it has a process group of its own."""
    with starting:
        process = subprocess.Popen(["quint", *map(str, command)], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                   text=True, start_new_session=True)
        running.add(process)
    try:
        out = process.communicate(timeout=timeout)[0]
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.communicate()
        return "timeout", ""
    finally:
        with starting:
            running.discard(process)
    return ("violation" if "[violation]" in out else "ok" if process.returncode == 0 else "error"), out


def report(passed, what, detail=""):
    global failures
    with printing:
        failures += not passed
        print(f"{'ok  ' if passed else 'FAIL'} {what}{' ' + detail if detail else ''}", flush=True)
    return passed


def starts(source):
    """`init` and every `start_…`, a rare state worth more time."""
    return ["init", *re.findall(r"action (start_\w+)", source)]


def simulate(path, name, start, invariant, samples, *more, steps=STEPS, timeout=900):
    return quint("run", path, "--main", name, "--init", start, "--invariant", invariant, "--max-steps", steps,
                 "--max-samples", samples, "--n-threads", 2, *more, timeout=timeout)


def reach(path, name, source, samples):
    """Whether `safety` holds from each start, and the witnesses that nothing reached."""
    left = re.findall(r"val (witness_\w+)", source)
    for start in starts(source):
        # One simulation looks for them all.
        outcome, out = simulate(path, name, start, "safety", samples,
                                *(["--witnesses", *(f"not({w})" for w in left)] if left else []), timeout=3600)
        if outcome != "ok":
            return f"{outcome} from {start}: {out[-600:]}", left
        seen = {w: int(n) for w, n in re.findall(r"not\((\w+)\) was witnessed in (\d+) trace", out)}
        left = [w for w in left if not seen.get(w)]
    # Rare ones are worth more time.
    for start in starts(source):
        left = [w for w in left if simulate(path, name, start, w, 10 * samples)[0] != "violation"]
    return "", left


def verify(path, name, start, invariant, steps, timeout):
    return quint("verify", path, "--main", name, "--init", start, "--invariant", invariant, "--max-steps", steps,
                 "--server-endpoint", f"localhost:{next(ports)}", timeout=timeout)


def check_live(path, properties):
    return quint("verify", path, "--backend", "tlc", "--temporal", ",".join(properties),
                 "--server-endpoint", f"localhost:{next(ports)}")


def shallowest(path, name, start, invariant):
    """In how few steps a simulation breaks an invariant, or None."""
    best = None
    with tempfile.TemporaryDirectory() as directory:
        trace = pathlib.Path(directory) / "trace.itf.json"
        steps, limit = STEPS, 30
        while steps:
            outcome, _ = simulate(path, name, start, invariant, 10**7, "--out-itf", trace, steps=steps, timeout=limit)
            if outcome != "violation":
                break
            best = len(json.loads(trace.read_text())["states"]) - 1
            steps, limit = best - 1, 8
    return best


def parts(source):
    """The invariants that `inductive` is made of. Each is checked by itself, so that they go side by side."""
    return re.search(r"val inductive = and \{([^}]*)\}", source)[1].replace(",", " ").split()


def mutate(source, mutant):
    """Apply a mutant's replacements; each must match exactly once."""
    edits = [mutant[1:3], *zip(mutant[4::2], mutant[5::2])]
    for old, new in edits:
        if source.count(old) != 1:
            return None
        source = source.replace(old, new)
    return source


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def meaning(source):
    """A spec without comments and layout, which change nothing that is checked."""
    return digest(" ".join(re.sub(r"/\*.*?\*/|//[^\n]*", " ", source, flags=re.S).split()))


class Evidence:
    """What passed on each spec as it is now."""

    def __init__(self):
        self.path = here / "evidence.json"
        self.kept = json.loads(self.path.read_text()) if self.path.exists() else {}
        self.lock = threading.Lock()

    def of(self, name):
        """The spec's own, which a change of it ends."""
        now = meaning((here / f"{name}.qnt").read_text())
        if self.kept.get(name, {}).get("spec") != now:
            self.kept[name] = {"spec": now}
        return self.kept[name]

    def add(self, name, what, **result):
        with self.lock:
            self.of(name)[what] = result
            self.write()

    def drop(self, name, what):
        """It failed just now, whatever an earlier run said."""
        with self.lock:
            if self.of(name).pop(what, None):
                self.write()

    def write(self):
        ordered = {n: self.kept[n] for n in SPECS if n in self.kept}
        whole = self.path.with_suffix(".new")
        whole.write_text(json.dumps(ordered, indent=1, sort_keys=False) + "\n")
        whole.replace(self.path)


def summary(names, evidence):
    """What was verified, beside how deep what matters is."""
    for name in names:
        own = evidence.of(name)
        proof, depths = own.get("proof"), own.get("depths", {})
        print(f"{name}: " + (f"proven in {proof['seconds']} s" if proof else "not proven"))
        source = (here / f"{name}.qnt").read_text()
        for start in starts(source):
            bound = own.get(f"verify {start}")
            line = f"  {start}: " + (f"{bound['steps']} steps verified in {bound['seconds']} s" if bound else "nothing verified")
            for kind, found in depths.get(start, {}).items():
                known = sorted(d for d in found.values() if d is not None)
                within = f"{sum(d <= bound['steps'] for d in known)} within that, " if bound else ""
                line += f"; {len(known)} of {len(found)} {kind} found, {within}" + (f"in {known[0]} to {known[-1]} steps" if known else "none")
            print(line)
        if "simulation" in own:
            print(f"  simulated {own['simulation']['samples']} times from each start in {own['simulation']['seconds']} s")


def main():
    args = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    args.add_argument("--all", action="store_true")
    args.add_argument("--samples", type=int, default=20000)
    args.add_argument("--jobs", type=int, default=max(1, (os.cpu_count() or 4) // 2))
    args.add_argument("--prove", action="store_true")
    args.add_argument("--verify", type=int, default=0)
    args.add_argument("--timeout", type=int, default=1800, help="seconds for each run of Apalache")
    args.add_argument("--depths", action="store_true")
    args.add_argument("--report", action="store_true")
    args.add_argument("specs", nargs="*")
    args = args.parse_args()
    names, evidence = args.specs or SPECS, Evidence()
    if args.report:
        return summary(names, evidence)
    mutants = json.loads((here / "mutants.json").read_text())
    scratch = tempfile.TemporaryDirectory()
    stop_with(scratch.cleanup)
    # Apalache and TLC take several GB each.
    light, heavy = ThreadPoolExecutor(args.jobs), ThreadPoolExecutor(4)
    jobs = []

    def due(name, what, at_least=None, **same):
        own = evidence.of(name).get(what)
        if args.all or own is None or any(own.get(k) != v for k, v in same.items()) or \
                any(own.get(k, 0) < v for k, v in (at_least or {}).items()):
            return True
        report(True, f"{name} {what}", "as recorded")
        return False

    def changed(name, source):
        """Each mutant's copy of the spec, for those that still apply."""
        for n, mutant in enumerate(mutants[name]):
            text = mutate(source, mutant)
            if text is None:
                report(False, f"{name} mutant: {mutant[0]}", "no longer applies")
                continue
            copy = pathlib.Path(scratch.name) / name / str(n) / f"{name}.qnt"
            copy.parent.mkdir(parents=True, exist_ok=True)
            copy.write_text(text)
            yield mutant, copy

    def sampled(source):
        """What is proven is simulated only to reach its witnesses."""
        return args.samples // (10 if "action anywhere" in source else 1)

    def basics(name, path, source):
        """Types, scripted tests, `safety` and witnesses."""
        began = time.monotonic()
        good = report(quint("typecheck", path)[0] == "ok", f"{name} typechecks")
        if re.search(r"^  run ", source, re.M):
            good &= report(quint("test", path)[0] == "ok", f"{name} scripted tests")
        wrong, left = reach(path, name, source, sampled(source))
        good &= report(not wrong, f"{name} safety", wrong or "ok")
        if not wrong:
            for witness in re.findall(r"val (witness_\w+)", source):
                good &= report(witness not in left, f"{name} {witness} reachable")
        if good:
            evidence.add(name, "simulation", samples=sampled(source), seconds=round(time.monotonic() - began))
        else:
            evidence.drop(name, "simulation")

    def caught(name, mutant, copy):
        if mutant[3:4] == ["trace"]:
            outcome, out = quint("typecheck", copy)
            return report(outcome == "ok", f"{name} mutant (trace): {mutant[0]}", "applies" if outcome == "ok" else out[:200])
        source = copy.read_text()
        # Briefly from each start before long from any, as one may never get there.
        for samples in (args.samples // 40, args.samples):
            if samples == args.samples and "action anywhere" in source:
                # The proof says for sure.
                outcome, out = heavy.submit(verify, copy, name, "anywhere", "inductive", 1, args.timeout).result()
                break
            for start in starts(source):
                outcome, out = simulate(copy, name, start, "safety", samples)
                if outcome not in ("ok", "timeout"):
                    break
            if outcome not in ("ok", "timeout"):
                break
        return report(outcome == "violation", f"{name} mutant: {mutant[0]}", "caught" if outcome == "violation" else outcome + " " + out[-200:])

    def expect(expected, what, check, *arguments):
        outcome, out = check(*arguments)
        return report(outcome == expected, what, outcome if outcome == expected else outcome + " " + out[-300:])

    def bounded(name, path, start):
        began = time.monotonic()
        if expect("ok", f"{name} verify {start} to {args.verify} steps", verify, path, name, start, "safety", args.verify, args.timeout):
            evidence.add(name, f"verify {start}", steps=args.verify, seconds=round(time.monotonic() - began))
        else:
            evidence.drop(name, f"verify {start}")

    def together(name, what, runs, **result):
        """Record a check once all its parts pass, with the time that they took one after another.
        What it was recorded as before goes as soon as one fails."""
        for run in runs:
            run.add_done_callback(lambda run: run.result()[0] or evidence.drop(name, what))
        waiting.append((name, what, runs, result))

    def probe(path, name, start, invariant, what):
        depth = shallowest(path, name, start, invariant)
        with printing:
            print(f"     {name} {what} from {start}: {depth if depth is not None else 'not found'}", flush=True)
        return depth

    def timed(pool, check, *arguments):
        def run():
            began = time.monotonic()
            return check(*arguments), time.monotonic() - began
        return pool.submit(run)

    waiting, depths = [], []
    for name in names:
        path, source = here / f"{name}.qnt", (here / f"{name}.qnt").read_text()
        listed = digest(json.dumps(mutants[name]))
        live = re.findall(r"temporal (live_\w+)", source)
        if due(name, "simulation", {"samples": sampled(source)}):
            jobs.append(light.submit(basics, name, path, source))
        if live and due(name, "live"):
            together(name, "live", [timed(heavy, expect, "ok", f"{name} {prop} always", check_live, path, [prop]) for prop in live])
        if due(name, "mutants", listed=listed):
            copies = list(changed(name, source))
            runs = [timed(heavy, expect, "violation", f"{name} mutant: {m[0]}", check_live, copy, live) if live else
                    timed(light, caught, name, m, copy) for m, copy in copies]
            if len(copies) == len(mutants[name]):
                together(name, "mutants", runs, listed=listed)
        if "action anywhere" in source:
            if due(name, "proof"):
                together(name, "proof", [
                    *(timed(heavy, expect, "ok", f"{name} {start} is inductive", verify, path, name, start, "inductive", 0, args.timeout) for start in starts(source)),
                    timed(heavy, expect, "ok", f"{name} safety follows", verify, path, name, "anywhere", "safety", 0, args.timeout),
                    *(timed(heavy, expect, "ok", f"{name} one step stays {part}", verify, path, name, "anywhere", part, 1, args.timeout) for part in parts(source))])
            if args.prove and due(name, "proof mutants", listed=listed):
                together(name, "proof mutants", [
                    timed(heavy, expect, "violation", f"{name} proof without: {m[0]}", verify, copy, name, "anywhere", "inductive", 1, args.timeout)
                    for m, copy in changed(name, source) if m[3:4] != ["trace"]], listed=listed)
        if args.verify:
            for start in starts(source):
                if due(name, f"verify {start}", {"steps": args.verify}):
                    jobs.append(heavy.submit(bounded, name, path, start))
        if args.depths and not live and due(name, "depths", listed=listed):
            aims = [("witnesses", w, path, w) for w in re.findall(r"val (witness_\w+)", source)] + \
                   [("mutants", m[0], copy, "safety") for m, copy in changed(name, source) if m[3:4] != ["trace"]]
            depths.append((name, listed, {(start, kind, what): light.submit(probe, copy, name, start, invariant, what)
                                          for start in starts(source) for kind, what, copy, invariant in aims}))
    for name, what, runs, result in waiting:
        results = [run.result() for run in runs]
        if all(passed for passed, _ in results):
            evidence.add(name, what, **result, seconds=round(sum(seconds for _, seconds in results)))
    for job in jobs:
        job.result()
    for name, listed, runs in depths:
        found = {}
        for (start, kind, what), run in runs.items():
            found.setdefault(start, {}).setdefault(kind, {})[what] = run.result()
        evidence.add(name, "depths", listed=listed, **found)
    return bool(failures)


if __name__ == "__main__":
    sys.exit(main())
