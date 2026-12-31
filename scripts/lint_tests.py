#!/usr/bin/env python3
"""Check the test-suite rules in AGENTS.md that need no judgment.

Usage: scripts/lint_tests.py [ROOT]

- vectors: every tests/vectors/*.json table is read by a Rust test and by a
  TypeScript test.
- listing: only tests/clients/listing.ts sends LIST requests, so every suite
  sees completed uploads only (VersityGW lists in-flight PUTs).
- proptest: a proptest configuration that sets a case count reads
  PROPTEST_CASES, so runs can deepen but never silently shrink.
- suites: the integration suites named *-integration.ts (and integration.ts),
  package.json's test:integration, and the clean-room oracle's default list
  agree; every other client entry point is a unit test, a module, a
  *-benchmark.ts, or named by a package.json script.
- evidence: specs/evidence.json records only what specs/check.py found of the
  specs as they are now.
- mutants: each edit in tests/mutants.json still matches its file exactly once,
  and the test or scenario that should catch it is still there.
"""
import hashlib
import json
import re
import sys
from pathlib import Path

LIST_CALL = re.compile(r"\b(?:ListObjectsV2Command|paginateListObjectsV2|ListObjectsCommand)\b")
CASES = re.compile(r"proptest_config\s*\((?:[^()]|\([^()]*(?:\([^()]*\))*[^()]*\))*\)", re.S)


def rust_sources(root):
    for folder in ("src", "tests", "examples"):
        yield from sorted((root / folder).rglob("*.rs")) if (root / folder).is_dir() else ()


def check_vectors(root):
    errors = []
    rust = "\n".join(p.read_text(encoding="utf-8") for p in rust_sources(root))
    clients = root / "tests" / "clients"
    ts = "\n".join(p.read_text(encoding="utf-8") for p in sorted(clients.glob("*.ts")))
    for table in sorted((root / "tests" / "vectors").glob("*.json")):
        name = table.stem
        if f"vectors/{name}.json" not in rust:
            errors.append(f"tests/vectors/{name}.json: no Rust test reads it")
        if not re.search(r"\bvectors\s*(?:<[^()]*?>)?\s*\(\s*[\"']" + re.escape(name) + r"[\"']\s*\)", ts) \
                and f"vectors/{name}.json" not in ts:
            errors.append(f"tests/vectors/{name}.json: no TypeScript test reads it")
    return errors


def check_listing(root):
    errors = []
    for path in sorted((root / "tests" / "clients").glob("*.ts")):
        if path.name == "listing.ts":
            continue
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if LIST_CALL.search(line):
                errors.append(f"tests/clients/{path.name}:{number}: LIST outside listing.ts; "
                              "use committedObjects or committedKeys")
    return errors


def check_proptest(root):
    errors = []
    for path in rust_sources(root):
        text = path.read_text(encoding="utf-8")
        for match in CASES.finditer(text):
            config = match.group(0)
            if ("with_cases" in config or "cases" in config) and "PROPTEST_CASES" not in config:
                line = text.count("\n", 0, match.start()) + 1
                errors.append(f"{path.relative_to(root)}:{line}: proptest case count ignores PROPTEST_CASES")
    return errors


def check_suites(root):
    errors = []
    clients = root / "tests" / "clients"
    package = json.loads((root / "package.json").read_text(encoding="utf-8"))
    scripts = package.get("scripts", {})
    named = lambda command: set(re.findall(r"tests/clients/([\w.-]+\.ts)", command))
    default = named(scripts.get("test:integration", ""))
    files = {p.name for p in clients.glob("*.ts")}
    suites = {name for name in files if name == "integration.ts" or name.endswith("-integration.ts")}
    if default != suites:
        errors.append("package.json test:integration " + describe(default, suites))
    oracle = root / "scripts" / "cleanroom" / "oracle.sh"
    if oracle.exists():
        listed = re.search(r"\|\|\s*suites=\(([^)]*)\)", oracle.read_text(encoding="utf-8"))
        listed = {f"{name}.ts" for name in listed.group(1).split()} if listed else set()
        if listed != suites:
            errors.append("scripts/cleanroom/oracle.sh default suites " + describe(listed, suites))
    sources = {name: (clients / name).read_text(encoding="utf-8") for name in files}
    imported = {f"{m}.ts" for text in sources.values() for m in re.findall(r"from\s+[\"']\./([\w.-]+)[\"']", text)}
    tools = set().union(*(named(command) for command in scripts.values()))
    for name in sorted(files - suites - imported - tools):
        if not (name.endswith(".test.ts") or name.endswith("-benchmark.ts")):
            errors.append(f"tests/clients/{name}: unclassified entry point; name it *-benchmark.ts, "
                          "list it in a package.json script, or remove it")
    return errors


def check_evidence(root):
    errors = []
    record = root / "specs" / "evidence.json"
    for name, found in (json.loads(record.read_text(encoding="utf-8")) if record.exists() else {}).items():
        spec = root / "specs" / f"{name}.qnt"
        # As `meaning` in specs/check.py: comments and layout don't count.
        text = re.sub(r"/\*.*?\*/|//[^\n]*", " ", spec.read_text(encoding="utf-8"), flags=re.S) if spec.exists() else ""
        if hashlib.sha256(" ".join(text.split()).encode()).hexdigest()[:16] != found["spec"]:
            errors.append(f"specs/evidence.json: {name} has changed since; run specs/check.py {name}")
    return errors


def check_mutants(root):
    errors = []
    record = root / "tests" / "mutants.json"
    texts = {}

    def text(path):
        if path not in texts:
            texts[path] = (root / path).read_text(encoding="utf-8") if (root / path).exists() else ""
        return texts[path]

    def labelled(path, label):
        """Whether a file has a label, or a template that makes it."""
        makes = [".*".join(map(re.escape, re.split(r"\$\{[^}]*\}", made))) for made in re.findall(r"`([^`\n]*\$\{[^`\n]*)`", text(path))]
        return label in text(path) or any(make.strip(".* ") and re.search(make, label) for make in makes)

    rust = [path for folder in ("src", "tests", "rsocket") for path in (root / folder).rglob("*.rs")]
    functions = {name for path in rust for name in re.findall(r"\bfn\s+(\w+)", path.read_text(encoding="utf-8"))}
    modules = {name for path in rust for name in (path.stem, path.parent.name)}
    modules |= {name for path in rust for name in re.findall(r"\bmod\s+(\w+)", path.read_text(encoding="utf-8"))}
    for mutant in json.loads(record.read_text(encoding="utf-8")) if record.exists() else []:
        where = f"tests/mutants.json: {mutant['name']}"
        for path, old, _ in mutant["edits"]:
            if (count := text(path).count(old)) != 1:
                errors.append(f"{where}: an edit matches {path} {count} times")
        if cargo := mutant.get("cargo"):
            named = [word for word in cargo[1:] if not word.startswith("-")][-1].split("::")[-1]
            if named not in functions | modules and not any(named in name for name in functions):
                errors.append(f"{where}: no Rust test is named {named}")
        if scenarios := mutant.get("scenarios"):
            suite, label = scenarios
            if not labelled(f"tests/clients/{suite}.ts", label):
                errors.append(f"{where}: {suite}.ts has no scenario {label!r}")
        if bun := mutant.get("bun"):
            if "-t" in bun and not labelled(bun[1], bun[bun.index("-t") + 1]):
                errors.append(f"{where}: {bun[1]} has no test {bun[bun.index('-t') + 1]!r}")
    return errors


def describe(have, want):
    parts = []
    if want - have:
        parts.append("misses " + ", ".join(sorted(want - have)))
    if have - want:
        parts.append("names unknown " + ", ".join(sorted(have - want)))
    return "; ".join(parts)


CHECKS = (check_vectors, check_listing, check_proptest, check_suites, check_evidence, check_mutants)


def lint(root):
    return [error for check in CHECKS for error in check(Path(root))]


def main(args):
    root = Path(args[0]) if args else Path(__file__).resolve().parent.parent
    errors = lint(root)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Test-suite lint OK.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
