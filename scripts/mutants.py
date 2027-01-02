#!/usr/bin/env python3
"""Show that the tests catch each mutant in tests/mutants.json.

Usage: scripts/mutants.py [--all] [--jobs N] [NAME-SUBSTRING...]

Each mutant lists exact replacements, each matching its file exactly once, and the tests
that must fail with them applied: "cargo" or "bun" arguments, or "scenarios" as [suite, label
substring], where every matching scenario of tests/clients/<suite>.ts must fail. Add a
mutant here with each new test, showing the test fails when its behavior breaks. One with
"replay" breaks a rule of a spec, and is judged once more by that replay of the spec's traces.

One build has all the Rust mutants. In a copy of the repository under .local/mutants, each
function that some mutants change has a body for each of them, and the environment's MUTANT
chooses one when the program runs. Mutants that can't be built so, such as a changed
constant, have a build of their own, and those of the TypeScript need none. The
repository's own files are left alone.

A test that fails without a mutant shows nothing, so each is run without one first. If it
fails beside others, it is run again by itself, as are its mutants if it then passes, and
if not they are "unjudged".

Mutants caught before are skipped while their own text, the files that they change, and
those of their tests are the same. Other code that the tests run may have changed: use --all
before relying on the result.
"""
import argparse
import contextlib
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WORK = ROOT / ".local" / "mutants"
TREE = WORK / "tree"
CORES = os.cpu_count() or 4
SWITCH = """
/// Whether the environment chose this mutant. Only `scripts/mutants.py` adds this.
#[doc(hidden)]
pub fn __mutant(id: u32) -> bool {
    static CHOSEN: std::sync::OnceLock<Option<u32>> = std::sync::OnceLock::new();
    *CHOSEN.get_or_init(|| std::env::var("MUTANT").ok()?.parse().ok()) == Some(id)
}
"""
CRATES = ["src/lib.rs", "src/main.rs", "rsocket/src/lib.rs"]
TOKEN = re.compile(
    r"//[^\n]*|/\*.*?\*/|b?r(#*)\".*?\"\1|b?\"(?:\\.|[^\"\\])*\"|b?'(?:\\.|[^'\\])'|[{}()\[\];]|\bfn\s+\w+", re.S)


running, starting = set(), threading.RLock()


def stop(number, _):
    """End all that was started, as nothing else will."""
    with starting:  # and never let go, so that nothing starts after
        for process in running:
            os.killpg(process.pid, signal.SIGKILL)
        os._exit(128 + number)


# ---------------------------------------------------------------- the source

def functions(text):
    """(start of `fn`, start of its body, end of its body) for each function."""
    found, opened, pending = [], [], None
    for token in TOKEN.finditer(text):
        kind = token[0]
        if re.match(r"fn\s", kind):
            pending = (token.start(), len(opened))
        elif kind in "{([":
            body = pending if kind == "{" and pending and pending[1] == len(opened) else None
            opened.append((body, token.start()))
            pending = None if body else pending
        elif kind in "})]" and opened:
            body, start = opened.pop()
            if body:
                found.append((body[0], start, token.end()))
        elif kind == ";" and pending and pending[1] == len(opened):
            pending = None
    return found


def replace(text, edits):
    for old, new in edits:
        if text.count(old) != 1:
            raise RuntimeError(f"a replacement matches {text.count(old)} times: {old[:60]!r}")
        text = text.replace(old, new)
    return text


def home(text, spans, edits):
    """The innermost function whose body has all of one file's edits, unless one is `const`."""
    replace(text, edits)
    inside = []
    for start, body, end in spans:
        prefix = text[text.rfind("\n", 0, start) + 1:start]
        if "const" not in prefix.split() and all(body < text.find(old) and text.find(old) + len(old) <= end
                                                 for old, _ in edits):
            inside.append((end - body, body, end))
    return min(inside)[1:] if inside else None


def switched(text, changes):
    """`text` with a body in each changed function for every mutant, and where each is.

    `changes` has (id, edits, (body, end)). Lines are of the result.
    """
    lines = []

    def render(start, end, within):
        """The text of a span, with the functions in it switched."""
        inner = {(b, e) for _, _, (b, e) in within if start <= b and e <= end}
        outer = [s for s in inner if not any(o != s and o[0] <= s[0] and s[1] <= o[1] for o in inner)]
        out, at = [], start
        for b, e in sorted(outer):
            out.append(text[at:b])
            own = [c for c in within if c[2] == (b, e)]
            rest = [c for c in within if c[2] != (b, e)]
            for n, edits, _ in own:
                out.append(f"{'{ ' if n == own[0][0] else ''}if crate::__mutant({n}) ")
                out.append((n, replace(text[b:e], edits)))
                out.append(" else ")
            # What the compiler has against the original's place is due to all of the function's.
            out.extend([[n for n, _, _ in own], "{", *render(b + 1, e, rest), " }", None])
            at = e
        out.append(text[at:end])
        return out

    result, opened = "", []
    for part in render(0, len(text), changes):
        if isinstance(part, list):
            opened.append((result.count("\n") + 1, part))
        elif part is None:
            first, own = opened.pop()
            lines.extend((first, result.count("\n") + 1, n) for n in own)
        elif isinstance(part, tuple):
            first = result.count("\n") + 1
            result += part[1]
            lines.append((first, result.count("\n") + 1, part[0]))
        else:
            result += part
    return result, lines


def write(path, text):
    """Only if it differs, so that cargo rebuilds no more than it must."""
    if not path.exists() or path.read_text(encoding="utf-8") != text:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")


def copy_tree():
    """Copy what git tracks or would, but for sources, which `prepare` writes."""
    listed = subprocess.run(["git", "ls-files", "-co", "--exclude-standard"], cwd=ROOT, check=True,
                            capture_output=True, text=True).stdout.splitlines()
    listed = [name for name in listed if (ROOT / name).is_file() and not name.startswith("vendor/")]
    TREE.mkdir(parents=True, exist_ok=True)
    kept = set(listed)
    for path in TREE.rglob("*"):
        parts = path.relative_to(TREE).parts
        if parts[0] in ("target", "vendor", "node_modules", ".local") or path.is_dir() or path.is_symlink():
            continue
        if "/".join(parts) not in kept:
            path.unlink()
    for name in listed:
        source, copy = ROOT / name, TREE / name
        if not copy.exists() or source.read_bytes() != copy.read_bytes():
            if not name.endswith(".rs"):
                copy.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, copy)
                shutil.copymode(source, copy)
    for name in ("vendor", "node_modules", ".local/bin"):
        link, target = TREE / name, ROOT / name
        if target.exists() and not link.exists():
            link.parent.mkdir(parents=True, exist_ok=True)
            link.symlink_to(target.resolve())
    return [name for name in listed if name.endswith(".rs")]


def copy_for_bun(n, edits):
    """A tree for one TypeScript mutant: links to the other, but for the folders of what it changes."""
    own = WORK / "bun" / str(n)
    shutil.rmtree(own, ignore_errors=True)
    folders = {Path(path).parent for path in edits}
    above = {Path("."), *(up for folder in folders for up in folder.parents)}
    for up in sorted(above):
        (own / up).mkdir(parents=True, exist_ok=True)
        for entry in (TREE / up).iterdir():
            path = up / entry.name
            if path in folders:
                shutil.copytree(entry, own / path, symlinks=True)
            elif path not in above:
                (own / path).symlink_to(entry)
    for path, changes in edits.items():
        (own / path).write_text(replace((TREE / path).read_text(encoding="utf-8"), changes), encoding="utf-8")


# ----------------------------------------------------------------- the tests

class Load:
    """As many programs at once as the cores have room for."""

    def __init__(self, size):
        self.size = self.free = size
        self.changed = threading.Condition()

    def run(self, weight, command, cwd, timeout, **env):
        weight = min(weight, self.size)
        with self.changed:
            self.changed.wait_for(lambda: self.free >= weight)
            self.free -= weight
        started = time.monotonic()
        try:
            # Any failure catches a mutant, so none needs to be made simpler or kept. A function with a body
            # for each of its mutants takes more of the stack than any that a server has.
            env = {**os.environ, "PROPTEST_MAX_SHRINK_ITERS": "0", "PROPTEST_DISABLE_FAILURE_PERSISTENCE": "1",
                   "RUST_MIN_STACK": str(8 << 20), "CARGO_MANIFEST_DIR": str(cwd), **env}
            # What it starts must end with it.
            with starting:
                process = subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                           text=True, errors="replace", start_new_session=True)
                running.add(process)
            ended = []

            def end(why):
                ended.append(why)
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
            late = threading.Timer(timeout, end, ["timeout"])
            late.start()
            try:
                lines = []
                for line in process.stdout:
                    lines.append(line)
                    # One failure is enough to catch a mutant, and another test may never end with it.
                    if env.get("MUTANT") and not ended and re.match(r"test \S+ \.\.\. FAILED$", line):
                        end(101)
                code = process.wait()
            finally:
                late.cancel()
                process.stdout.close()
                with starting:
                    running.discard(process)
            return ended[0] if ended else code, "".join(lines), time.monotonic() - started
        finally:
            with self.changed:
                self.free += weight
                self.changed.notify_all()


def listed():
    """Every mutant, and again those that a replay must catch too."""
    for mutant in json.loads((ROOT / "tests" / "mutants.json").read_text(encoding="utf-8")):
        replay = mutant.pop("replay", None)
        yield mutant
        if replay:
            own = {"name": mutant["name"] + " (replay)", "edits": mutant["edits"]}
            yield {**own, "cargo": ["test", "--locked", "--lib", replay]}


def key(mutant):
    """What it runs, the same for mutants with the same tests."""
    return json.dumps(mutant.get("cargo") or mutant.get("bun") or mutant["scenarios"])


def tested(arguments):
    """The crate, the target and the test filters of a cargo command."""
    rest, package, target = list(arguments[1:]), "basinsync", None
    filters = []
    while rest:
        word = rest.pop(0)
        if word == "-p":
            package = rest.pop(0)
        elif word == "--lib":
            target = "lib"
        elif word in ("--bin", "--test"):
            target = rest.pop(0) if word == "--test" else "main"
        elif word == "--manifest-path":
            return None
        elif word not in ("--locked", "--"):
            filters.append(word)
    return package, target, filters


class Builds:
    """The programs of the one build, by crate and target."""

    def __init__(self):
        self.programs = {}

    def cargo(self, *arguments):
        done = subprocess.run(["cargo", *arguments, "--locked", "--message-format=json"], cwd=TREE,
                              capture_output=True, text=True)
        messages = [json.loads(line) for line in done.stdout.splitlines() if line.startswith("{")]
        for message in messages:
            if message.get("reason") == "compiler-artifact" and message.get("executable") and message["profile"]["test"]:
                package = "basinsync-rsocket" if "rsocket" in message["package_id"] else "basinsync"
                kind = message["target"]["kind"][0]
                name = {"lib": "lib", "bin": "main"}.get(kind, message["target"]["name"])
                self.programs[package, name] = message["executable"]
        errors = [m["message"] for m in messages
                  if m.get("reason") == "compiler-message" and m["message"]["level"] == "error"]
        return done.returncode, errors, done.stderr

    def all(self):
        code, errors, text = self.cargo("test", "--workspace", "--lib", "--bins", "--test", "binary", "--test",
                                        "events", "--test", "websocket", "--no-run")
        if code == 0:
            # Client suites run both.
            code, errors, text = self.cargo("build", "--bin", "basinsync", "--example", "recovery-fixture")
        return code, errors, text


def test(load, builds, mutant, timeout, whole=False, **env):
    """(failed, detail, seconds, how many tests ran) for a mutant's tests, whatever MUTANT is.

    With `whole`, nothing else runs meanwhile.
    """
    room = lambda weight: load.size if whole else weight
    if "scenarios" in mutant:
        suite, label = mutant["scenarios"]
        command = ["bun", f"tests/clients/{suite}.ts"]
        _, out, _ = load.run(1, command, TREE, timeout, BASINSYNC_SCENARIO_LIST="1")
        found = [m[1] for m in re.finditer(r"^SCENARIO (\d+) \[[^\]]*\] (.*)$", out, re.M) if label in m[2]]
        runs = [load.run(room(4), command, TREE, timeout, BASINSYNC_SCENARIO=n, **env) for n in found]
        failed = [code != 0 for code, _, _ in runs]
        # Every one must fail with a mutant, and none without.
        failing = all(failed) if env.get("MUTANT") else any(failed)
        return failing and bool(runs), f"scenarios {found}: {failed}", sum(r[2] for r in runs), len(found)
    if "bun" in mutant:
        own = WORK / "bun" / env["MUTANT"] if env.get("MUTANT") else TREE
        code, out, took = load.run(room(1), ["bun", *mutant["bun"]], own, timeout, **env)
        ran = sum(int(n) for n in re.findall(r"^\s*(\d+) (?:pass|fail)$", out, re.M))
        return "(fail)" in out, f"bun exited {code}", took, ran
    package, target, filters = tested(mutant["cargo"]) or (None, None, None)
    if package is None:
        code, out, took = load.run(room(4), ["cargo", *mutant["cargo"]], TREE, timeout, **env)
    else:
        cwd = TREE / "rsocket" if package != "basinsync" else TREE
        # Servers keep several cores busy, and wait for each other only so long.
        weight = 1 if target == "lib" else 4
        code, out, took = load.run(room(weight), [builds.programs[package, target], *filters], cwd, timeout, **env)
    ran = sum(int(n) for n in re.findall(r"^running (\d+) test", out, re.M))
    signs = ("test result", "panicked", "... FAILED")
    ended = code == "timeout" or any(sign in out for sign in signs) or (isinstance(code, int) and code < 0)
    # Such as by a stack overflow, which is no answer.
    killed = "\n" + out[-500:] if isinstance(code, int) and code < 0 else ""
    return code != 0 and ended, f"exited {code}{killed}" if ended else "did not run:\n" + out[-1500:], took, ran


def imported(specs):
    """These specs, and all that they import."""
    known, left = set(), list(specs)
    while left:
        spec = left.pop()
        if spec not in known:
            known.add(spec)
            left += re.findall(r'from "\./(\w+)"', (ROOT / "specs" / f"{spec}.qnt").read_text(encoding="utf-8"))
    return sorted(known)


def sources(mutant):
    """The files that hold a mutant's tests, by the longest module path that has one."""
    if "scenarios" in mutant:
        return [f"tests/clients/{mutant['scenarios'][0]}.ts"]
    if "bun" in mutant:
        return [word for word in mutant["bun"] if (ROOT / word).is_file()]
    package, target, filters = tested(mutant["cargo"]) or ("", "", [])
    base = "rsocket/" if package != "basinsync" else ""
    if target not in ("lib", "main"):
        return [f"{base}tests/{target}.rs"] if target else []
    found = []
    for name in filters:
        parts = name.split("::")
        while parts:
            path = f"{base}src/{'/'.join(parts)}.rs"
            if (ROOT / path).is_file():
                found.append(path)
                if "/mbt" in path:  # and the specs that it replays, and what it shares with others
                    specs = re.findall(r'"(\w+_server)"', (ROOT / path).read_text(encoding="utf-8"))
                    found.extend(f"specs/{spec}.qnt" for spec in imported(specs))
                    found.append(path[:path.index("/mbt")] + "/mbt.rs")
                break
            parts.pop()
    # The crate's own, if the filter names no module.
    return found or [f"{base}src/lib.rs"]


def evidence():
    common = subprocess.run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=ROOT,
                            capture_output=True, text=True, check=True).stdout.strip()
    return Path(common).parent / ".local" / "mutants-caught.json"


def fingerprint(mutant):
    whole = hashlib.sha256(json.dumps(mutant, sort_keys=True).encode())
    for name in sorted({edit[0] for edit in mutant["edits"]} | set(sources(mutant))):
        whole.update(name.encode() + b"\0" + (ROOT / name).read_bytes())
    return whole.hexdigest()


# ------------------------------------------------------------------- the run

def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--all", action="store_true", help="also those caught before that seem unaffected")
    parser.add_argument("--jobs", type=int, default=CORES, help="how much to run at once (default: the cores)")
    parser.add_argument("names", nargs="*")
    args = parser.parse_args()
    began = time.monotonic()
    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(number, stop)
    everything = list(listed())
    mutants = {n: m for n, m in enumerate(everything, 1) if not args.names or any(a in m["name"] for a in args.names)}
    record = evidence()
    known = set(json.loads(record.read_text())) if record.exists() else set()
    recording = threading.Lock()
    prints = {n: fingerprint(m) for n, m in mutants.items()}
    if not args.all:
        mutants = {n: m for n, m in mutants.items() if prints[n] not in known}
        if len(mutants) < len(prints):
            print(f"{len(prints) - len(mutants)} were caught before and seem unaffected", flush=True)
    if not mutants:
        return 0
    # The build has every mutant, whichever were chosen, so that the next run can use it too.
    chosen, mutants = mutants, dict(enumerate(everything, 1))

    rust = copy_tree()
    original = {name: (ROOT / name).read_text(encoding="utf-8") for name in rust}
    spans = {}
    places, alone, scripts, verdicts = {}, {}, [], {}
    odd = WORK / "odd.json"  # mutants that the one build was found not to take
    refused = set(json.loads(odd.read_text())) if odd.exists() else set()
    name_of = lambda n: hashlib.sha256(json.dumps(mutants[n], sort_keys=True).encode()).hexdigest()[:16]
    for n, mutant in mutants.items():
        edits = {}
        for path, old, new in mutant["edits"]:
            edits.setdefault(path, []).append((old, new))
        try:
            found = {}
            for path, own in edits.items():
                if path in original:
                    found[path] = home(original[path], spans.setdefault(path, functions(original[path])), own)
                else:
                    replace((ROOT / path).read_text(encoding="utf-8"), own)
                    found[path] = None
        except RuntimeError as error:
            verdicts[n] = ("MISSED", str(error))
            continue
        built = "cargo" not in mutant or tested(mutant["cargo"])
        if "bun" in mutant:
            if n in chosen:
                copy_for_bun(n, edits)
                scripts.append(n)
        elif built and all(found.values()) and name_of(n) not in refused:
            places[n] = [(path, edits[path], found[path]) for path in edits]
        else:
            alone[n] = edits

    builds, where = Builds(), {}

    def prepare():
        """Write the sources with every mutant that has a place."""
        where.clear()
        for name, text in original.items():
            changes = [(n, edits, span) for n, own in places.items() for path, edits, span in own if path == name]
            if changes:
                text, where[name] = switched(text, changes)
            write(TREE / name, text + (SWITCH if name in CRATES else ""))

    while any("bun" not in mutant for mutant in chosen.values()):
        prepare()
        code, errors, text = builds.all()
        if code == 0:
            break
        guilty = {n for error in errors for span in error["spans"]
                  for first, last, n in where.get(span["file_name"], where.get("rsocket/" + span["file_name"], []))
                  if span["is_primary"] and first <= span["line_start"] <= last}
        if not guilty:
            print("\n".join(e["rendered"] for e in errors[:3]) or text[-3000:], flush=True)
            raise SystemExit("the build fails without a mutant")
        for n in guilty:
            alone[n] = {path: edits for path, edits, _ in places.pop(n)}
            refused.add(name_of(n))
        odd.write_text(json.dumps(sorted(refused)))
    places, alone, verdicts = ({n: of[n] for n in of if n in chosen} for of in (places, alone, verdicts))
    print(f"built {len(places)} mutants at once in {time.monotonic() - began:.0f} s; {len(scripts)} need no build, and {len(alone)} one each", flush=True)

    load = Load(args.jobs)
    limit = float(os.environ.get("MUTANT_TIMEOUT", "900"))

    def judge(n, baseline):
        failed, detail, took, _ = test(load, builds, mutants[n], max(60, min(limit, 10 * baseline)),
                                       key(mutants[n]) in crowded, MUTANT=str(n))
        verdicts[n] = ("caught" if failed else "MISSED", f"{detail}, {took:.0f} s" if failed else f"tests passed, {detail}")
        report(n)

    def report(n):
        verdict, detail = verdicts[n]
        print(f"{verdict}: {mutants[n]['name']}: {detail}", flush=True)
        # At once, so that a run which is stopped leaves no record of what it saw missed.
        with recording:
            (known.add if verdict == "caught" else known.discard)(prints[n])
            record.parent.mkdir(parents=True, exist_ok=True)
            whole = record.with_suffix(".new")
            whole.write_text(json.dumps(sorted(known), indent=0))
            whole.replace(record)

    for n in verdicts:
        report(n)
    samples = {key(mutants[n]): mutants[n] for n in [*places, *scripts, *alone]}
    crowded = set()

    def without(mutant):
        found = test(load, builds, mutant, limit)
        if found[0]:
            again = test(load, builds, mutant, limit, True)
            if not again[0]:
                print(f"passes only by itself: {key(mutant)}", flush=True)
                crowded.add(key(mutant))
                return again
        return found

    with ThreadPoolExecutor(4 * CORES) as pool:
        baselines = dict(zip(samples, pool.map(without, samples.values())))
        judged = []
        # The longest first, so that none is left to run alone at the end.
        for n in sorted([*places, *scripts], key=lambda n: -baselines[key(mutants[n])][2]):
            failed, detail, took, ran = baselines[key(mutants[n])]
            if failed or not ran:
                verdicts[n] = ("unjudged", f"its tests fail without it: {detail}" if ran else "no such test")
                report(n)
            else:
                judged.append(pool.submit(judge, n, took))
        for run in judged:
            run.result()
    print(f"judged those at {time.monotonic() - began:.0f} s", flush=True)

    # One at a time, as each changes the tree.
    for n, edits in alone.items():
        failed, detail, took, ran = baselines[key(mutants[n])]
        if failed or not ran:
            verdicts[n] = ("unjudged", f"its tests fail without it: {detail}" if ran else "no such test")
            report(n)
            continue
        kept = {}
        for path, own in edits.items():
            kept[path] = (TREE / path).read_text(encoding="utf-8")
            text = replace(original.get(path) or (ROOT / path).read_text(encoding="utf-8"), own)
            write(TREE / path, text + (SWITCH if path in CRATES else ""))
        try:
            code, errors, text = builds.all()
            if code == 0:
                judge(n, took)
            else:
                verdicts[n] = ("MISSED", "did not compile:\n" + (errors[0]["rendered"] if errors else text[-1500:]))
                report(n)
        finally:
            for path, text in kept.items():
                write(TREE / path, text)

    caught = sum(verdict == "caught" for verdict, _ in verdicts.values())
    print(f"{caught}/{len(chosen)} mutants caught in {time.monotonic() - began:.0f} s")
    return caught < len(chosen)


if __name__ == "__main__":
    sys.exit(main())
