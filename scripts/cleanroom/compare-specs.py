#!/usr/bin/env python3
"""Compare two sets of protocol specs that follow spec-interface.md.

  compare-specs.py A B [--traces N] [--steps N] [--mutants] [--out DIR] [SPEC...]

A and B are directories holding epilogue.qnt, timeline.qnt, heap.qnt. Random
traces of A are replayed through B, then the reverse: every step must be
enabled and leave the same observable state, except that a step leaving the
observable state unchanged may be dropped when B cannot take it, unless it is the step
where a mutant breaks safety. The first divergence of each
trace is reported, for a person to classify as a spec error or a documentation
gap. With --mutants, behaviour of A's mutants (A/mutants.json) is replayed through
B, which must reject it: for a safety mutant the trace that breaks A's
invariants, or failing that at least one of 200 random traces. Mutants marked
"internal" break only A's private state and are skipped.
"""
import argparse, collections, concurrent.futures, importlib.util, json, pathlib, re, subprocess, sys, tempfile

INTERFACE = {
    "epilogue": ("bucket up expected reply", {
        "submit": "s vp body valid", "putNew": "s", "crash": "s", "restart": "s", "compact": "vp"}),
    "timeline": ("timeline up applied replies anchors", {
        "submit": "s r", "prepare": "s batch", "publish": "s", "publishFail": "s written",
        "probeFail": "s", "ack": "s", "catchUp": "s", "crash": "s", "restart": "s", "backup": "s"}),
    "heap": ("rows edges young old viewpoint sweeping marking signs", {
        "reserve": "n", "upload": "n rev", "verify": "n", "commit": "roots", "sweepEdge": "vp n",
        "finishSweep": "vp", "releaseChild": "p c", "issueErase": "n", "landErase": "n rev",
        "ackErase": "n rev", "markNode": "vp n", "copyToOld": "n", "deleteYoung": "n",
        "recordPromoted": "n", "publishSign": "vp", "completeTask": "vp"}),
}


def quint(*command, timeout=1200):
    return subprocess.run(["quint", *map(str, command)], capture_output=True, text=True, timeout=timeout)


def literal(value):
    """A Quint literal for an ITF value."""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list):
        return "[" + ", ".join(map(literal, value)) + "]"
    if "#bigint" in value:
        return value["#bigint"]
    if "#set" in value:
        return "Set(" + ", ".join(map(literal, value["#set"])) + ")"
    if "#tup" in value:
        return "(" + ", ".join(map(literal, value["#tup"])) + ")"
    if "#map" in value:
        return "Map(" + ", ".join(f"{literal(k)} -> {literal(v)}" for k, v in value["#map"]) + ")"
    return "{ " + ", ".join(f"{k}: {literal(v)}" for k, v in sorted(value.items()) if not k.startswith("#")) + " }"


def canonical(value):
    """An ITF value in a form that compares and hashes equal regardless of order."""
    if isinstance(value, bool) or isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, list):
        return ("list", *map(canonical, value))
    if "#bigint" in value:
        return int(value["#bigint"])
    if "#set" in value:
        return ("set", frozenset(map(canonical, value["#set"])))
    if "#tup" in value:
        return ("tup", *map(canonical, value["#tup"]))
    if "#map" in value:
        return ("map", frozenset((canonical(k), canonical(v)) for k, v in value["#map"]))
    return ("rec", frozenset((k, canonical(v)) for k, v in value.items() if not k.startswith("#")))


def observe(path, name, state):
    variables = INTERFACE[name][0].split()
    missing = [v for v in variables if v not in state]
    if missing:
        sys.exit(f"{path}: missing observable variables {missing}")
    return {v: canonical(state[v]) for v in variables}


def simulate(path, name, *options):
    with tempfile.TemporaryDirectory() as directory:
        done = quint("run", path, "--main", name, "--verbosity", 0, "--out-itf", f"{directory}/t_{{seq}}.itf.json", *options)
        # t_2 sorts before t_10, so the same seed always gives the same order.
        files = sorted(pathlib.Path(directory).glob("*.itf.json"), key=lambda f: (len(f.name), f.name))
        if not files:
            sys.exit(f"{path}: no traces\n{done.stdout[-2000:]}{done.stderr[-2000:]}")
        return [json.loads(f.read_text())["states"] for f in files]


def instrument(path, name):
    """A copy of the spec whose interface actions record their names in `cmpTaken`.

    Quint reports an empty mbt::actionTaken for an action whose body holds an
    `any` of unnamed branches. Each interface action is renamed and wrapped by
    one of its old name that also sets `cmpTaken`, whatever shape its body has."""
    source = path.read_text()
    wrappers = []
    for action in [*INTERFACE[name][1], "init"]:
        heads = list(re.finditer(rf"\baction\s+{action}\b(?=\s*[(:=])", source))
        if len(heads) != 1:
            sys.exit(f"{path}: expected one definition of action {action}")
        start = heads[0].end()
        params = []
        if source[start:].lstrip().startswith("("):
            open_ = source.index("(", start)
            depth, i = 0, open_
            while True:
                depth += {"(": 1, ")": -1}.get(source[i], 0)
                if depth == 0:
                    break
                i += 1
            inner, part, depth = source[open_ + 1:i], "", 0
            for c in inner + ",":
                if c == "," and depth == 0:
                    if part.strip():
                        params.append(part.split(":")[0].strip())
                    part = ""
                    continue
                depth += {"(": 1, "[": 1, "{": 1, ")": -1, "]": -1, "}": -1}.get(c, 0)
                part += c
            signature = source[open_:i + 1]
        else:
            signature = ""
        source = source[:heads[0].start()] + f"action cmpOrig_{action}" + source[start:]
        call = f"cmpOrig_{action}" + (f"({', '.join(params)})" if params else "")
        recorded = "" if action == "init" else action
        wrappers.append(f"  action {action}{signature}: bool = all {{ {call}, cmpTaken' = \"{recorded}\" }}\n")
    return source[:source.rindex("}")] + "  var cmpTaken: str\n" + "".join(wrappers) + "}\n"


def traces(path, name, count, steps, seed, violating=False):
    """Traces of a spec: [(call, observable state), ...], starting at init.

    With `violating`, the one trace that breaks `safety`."""
    actions = INTERFACE[name][1]
    result = []
    options = (["--invariant", "safety", "--max-samples", 400000, "--max-steps", 80] if violating else
               ["--n-traces", count, "--max-samples", count, "--max-steps", steps])
    found = simulate(path, name, "--mbt", "--seed", seed, *options)[:1 if violating else None]
    if any(s["mbt::actionTaken"] == "" for states in found for s in states[1:]):
        with tempfile.TemporaryDirectory() as directory:
            copy = pathlib.Path(directory) / f"{name}.qnt"
            copy.write_text(instrument(path, name))
            found = simulate(copy, name, "--mbt", "--seed", seed, *options)[:1 if violating else None]
    for states in found:
        trace = []
        for i, state in enumerate(states):
            action, picks = state.get("cmpTaken", state["mbt::actionTaken"]), state["mbt::nondetPicks"]
            if i == 0:
                call = "init"
            elif action not in actions:
                sys.exit(f"{path}: action {action!r} is not in the interface")
            else:
                values = [picks.get(p, {"tag": "None"}) for p in actions[action].split()]
                if any(v["tag"] != "Some" for v in values):
                    sys.exit(f"{path}: {action} lacks a nondet named as each parameter ({actions[action]})")
                call = f"{action}({', '.join(literal(v['value']) for v in values)})"
            trace.append((call, observe(path, name, state)))
        result.append(trace)
    return result


def replay_one(path, name, trace, final=False):
    """None if the spec accepts the trace, else where they diverge.

    With `final`, the last step must be taken: it is the one under test."""
    source = path.read_text()
    steps = "".join(f"    all {{ rpPos == {i}, rpPos' = {i + 1}, {call} }},\n" for i, (call, _) in enumerate(trace[1:]))
    source = source[:source.rindex("}")] + f"""
  var rpPos: int
  action rpInit = all {{ init, rpPos' = 0 }}
  action rpStep = any {{
{steps}  }}
}}
"""
    with tempfile.TemporaryDirectory() as directory:
        copy = pathlib.Path(directory) / f"{name}.qnt"
        copy.write_text(source)
        states = simulate(copy, name, "--init", "rpInit", "--step", "rpStep", "--n-traces", 1, "--max-samples", 1,
                          "--max-steps", len(trace) - 1)[0]
    for i, (call, expected) in enumerate(trace):
        done = {"step": i, "call": call, "steps": [c for c, _ in trace[:i + 1]]}
        if i >= len(states):
            if (not (final and i == len(trace) - 1) and expected == trace[i - 1][1]
                    and replay_one(path, name, trace[:i] + trace[i + 1:], final) is None):
                # A step that changes nothing observable may be missing from B, unless it is
                # the final step under test, such as the one where a mutant breaks safety.
                return None
            return {**done, "kind": "disabled", "variables": []}
        actual = observe(path, name, states[i])
        different = [v for v in expected if actual[v] != expected[v]]
        if different:
            return {**done, "kind": "differs", "variables": different,
                    "expected": {v: repr(expected[v]) for v in different}, "actual": {v: repr(actual[v]) for v in different}}
    return None


def replay(path, name, trace_list, final=False):
    with concurrent.futures.ThreadPoolExecutor(WORKERS) as pool:
        return list(pool.map(lambda t: replay_one(path, name, t, final), trace_list))


def summarize(label, name, results, out):
    accepted = sum(r is None for r in results)
    print(f"{name:9} {label}: {accepted}/{len(results)} traces accepted", flush=True)
    kinds = collections.Counter((r["call"].split("(")[0], r["kind"], " ".join(r["variables"])) for r in results if r)
    for (action, kind, variables), count in kinds.most_common():
        print(f"    {count:4}× {action}: {kind} {variables}", flush=True)
    if out:
        out.mkdir(parents=True, exist_ok=True)
        (out / f"{name}-{label.replace(' ', '')}.json").write_text(json.dumps([r for r in results if r], indent=1))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("a", type=pathlib.Path)
    parser.add_argument("b", type=pathlib.Path)
    parser.add_argument("--traces", type=int, default=100)
    parser.add_argument("--steps", type=int, default=40)
    parser.add_argument("--seed", default="0x1")
    parser.add_argument("--mutants", action="store_true")
    parser.add_argument("--out", type=pathlib.Path)
    parser.add_argument("specs", nargs="*")
    parser.add_argument("--workers", type=int, default=4)
    args = parser.parse_args()
    WORKERS = args.workers
    for name in args.specs or INTERFACE:
        a, b = args.a / f"{name}.qnt", args.b / f"{name}.qnt"
        for label, source, target in (("A in B", a, b), ("B in A", b, a)):
            summarize(label, name, replay(target, name, traces(source, name, args.traces, args.steps, args.seed)), args.out)
        if not args.mutants:
            continue
        loader = importlib.util.spec_from_file_location("check", args.a / "check.py")
        check = importlib.util.module_from_spec(loader)
        argv, sys.argv = sys.argv, ["check"]
        loader.loader.exec_module(check)
        sys.argv = argv
        survived = []
        # "internal" mutants break only private state, which another spec cannot observe.
        mutants = [m for m in json.loads((args.a / "mutants.json").read_text())[name] if m[3:4] != ["internal"]]
        for mutant in mutants:
            with tempfile.TemporaryDirectory() as directory:
                copy = pathlib.Path(directory) / f"{name}.qnt"
                copy.write_text(check.mutate(a.read_text(), mutant))
                safety = mutant[3:4] != ["trace"]
                violating = traces(copy, name, 1, args.steps, args.seed, True) if safety else []
                found = traces(copy, name, max(args.traces, 200), args.steps, args.seed)
            # Stop at the first rejection; only a surviving mutant replays everything.
            if not any(replay(b, name, violating, True)) and \
                    not any(any(replay(b, name, found[i:i + 8])) for i in range(0, len(found), 8)):
                survived.append(mutant[0])
        print(f"{name:9} mutants rejected by B: {len(mutants) - len(survived)}/{len(mutants)}", flush=True)
        for mutant in survived:
            print(f"         accepted: {mutant}", flush=True)
