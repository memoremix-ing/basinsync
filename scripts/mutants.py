#!/usr/bin/env python3
"""Show that the tests catch each mutant in tests/mutants.json.

Usage: scripts/mutants.py [NAME-SUBSTRING...]

Each mutant lists exact replacements, each matching its file exactly once, and
the tests that must fail with them applied: "cargo" or "bun" arguments, or "scenarios"
as [suite, label substring], where every matching scenario of
tests/clients/<suite>.ts must fail (the server is rebuilt first). Files are
restored after every mutant, and the server is rebuilt at the end. Add a mutant
here with each new test, showing the test fails when its behavior breaks.
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TIMEOUT = int(os.environ.get("MUTANT_TIMEOUT", "900"))


def run(command, **env):
    # Any failure catches a mutant, so none needs to be made simpler.
    env = {**os.environ, "PROPTEST_MAX_SHRINK_ITERS": "0", **env}
    try:
        done = subprocess.run(command, cwd=ROOT, env=env, timeout=TIMEOUT,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        return done.returncode, done.stdout
    except subprocess.TimeoutExpired as error:
        return "timeout", error.stdout or ""


def build():
    code, out = run(["cargo", "build", "--locked", "--quiet"])
    if code != 0:
        raise RuntimeError("cargo build failed:\n" + out[-2000:])


def scenarios(suite, label):
    code, out = run(["bun", f"tests/clients/{suite}.ts"], BASINSYNC_SCENARIO_LIST="1")
    found = [int(m.group(1)) for m in re.finditer(r"^SCENARIO (\d+) \[[^\]]*\] (.*)$", out, re.M) if label in m.group(2)]
    if not found:
        raise RuntimeError(f"no {suite} scenario label contains {label!r}")
    return found


def caught(mutant):
    """(caught, detail) with the mutant applied."""
    if "cargo" in mutant:
        code, out = run(["cargo", *mutant["cargo"]])
        if code == 0:
            return False, "tests passed"
        if re.search(r"^error(\[E\d+\])?:", out, re.M) and "test result" not in out:
            return False, "did not compile:\n" + out[-1500:]
        return True, f"cargo exited {code}"
    if "bun" in mutant:
        code, out = run(["bun", *mutant["bun"]])
        # It also fails when no test has the name.
        return code != 0 and "(fail)" in out, f"bun exited {code}"
    suite, label = mutant["scenarios"]
    build()
    survivors = [n for n in scenarios(suite, label)
                 if run(["bun", f"tests/clients/{suite}.ts"], BASINSYNC_SCENARIO=str(n))[0] == 0]
    if survivors:
        return False, f"{suite} scenarios {survivors} still pass"
    return True, f"every {suite} scenario matching {label!r} failed"


def main(args):
    mutants = json.loads((ROOT / "tests" / "mutants.json").read_text(encoding="utf-8"))
    selected = [m for m in mutants if not args or any(a in m["name"] for a in args)]
    failures = 0
    try:
        for mutant in selected:
            originals = {}
            try:
                for path, old, new in mutant["edits"]:
                    file = ROOT / path
                    text = originals.setdefault(file, file.read_text(encoding="utf-8"))
                    current = file.read_text(encoding="utf-8")
                    if current.count(old) != 1:
                        raise RuntimeError(f"{path}: replacement matches {current.count(old)} times")
                    file.write_text(current.replace(old, new), encoding="utf-8")
                ok, detail = caught(mutant)
            except RuntimeError as error:
                ok, detail = False, str(error)
            finally:
                for file, text in originals.items():
                    file.write_text(text, encoding="utf-8")
            failures += not ok
            print(f"{'caught' if ok else 'MISSED'}: {mutant['name']}: {detail}", flush=True)
    finally:
        if any("scenarios" in m for m in selected):
            build()
    print(f"{len(selected) - failures}/{len(selected)} mutants caught")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
