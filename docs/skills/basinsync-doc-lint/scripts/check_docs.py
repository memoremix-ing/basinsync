#!/usr/bin/env python3
"""Lint basinsync Markdown: reference links, retired terms, object-key patterns.

Usage: check_docs.py [TREE...]

The first tree is the public documentation (default: the docs/ directory that
holds this skill). Each later tree is an overlay, such as a repository's
.docs/, whose links may point into earlier trees but not the reverse. Every
rule is described in ../SKILL.md.
"""
import os
import re
import sys
from pathlib import Path

DEFAULT_TREE = Path(__file__).resolve().parents[3]
DEFINITION = re.compile(r"^\[([^\]]+)\]:[ \t]*(.*)$")
TERM_LINK = re.compile(r"\[~\]\[([^\]]+)\]")
INLINE_LINK = re.compile(r"\[[^\]\n]*\]\([^)\n]*\)")
FULL_REFERENCE = re.compile(r"\[(?!~\])[^\]\n]+\]\[[^\]\n]*\]")
URL = re.compile(r"\b(?:https?|ftp)://|<(?:https?|mailto):")
SCHEME = re.compile(r"^[a-z][a-z0-9+.-]*:", re.I)
KEY_SPAN = re.compile(r"^(?:kernelspace|userspace)/")
PLACEHOLDER = re.compile(r"\$\{[^}]*\}")
WORD = re.compile(r"\w", re.UNICODE)
OBJECT_KEYS = "object-keys.md"


def split_frontmatter(text):
    """(frontmatter line count, remaining lines)."""
    lines = text.split("\n")
    if lines and lines[0] == "---":
        for index in range(1, len(lines)):
            if lines[index] == "---":
                return index + 1, lines[index + 1:]
    return 0, lines


def scrub(lines):
    """Blank fenced code, inline code and HTML comments, keeping line numbers."""
    out, fence = [], None
    for line in lines:
        stripped = line.lstrip()
        marker = re.match(r"(`{3,}|~{3,})", stripped)
        if fence:
            if marker and stripped.startswith(fence) and not stripped[len(marker.group(1)):].strip():
                fence = None
            out.append("")
            continue
        if marker:
            fence = marker.group(1)
            out.append("")
            continue
        out.append(line)
    text = "\n".join(out)
    text = re.sub(r"<!--.*?-->", lambda m: re.sub(r"[^\n]", " ", m.group(0)), text, flags=re.S)
    return re.sub(r"(`+)(?!`)(.+?)(?<!`)\1(?!`)",
                  lambda m: m.group(1) + " " * len(m.group(2)) + m.group(1), text, flags=re.S)


def code_spans(lines):
    """Inline code and fenced code text outside definitions, for key checks."""
    text = "\n".join(lines)
    spans = re.findall(r"(`+)(?!`)(.+?)(?<!`)\1(?!`)", text, flags=re.S)
    fenced = re.findall(r"^\s*(?:`{3,}|~{3,})[^\n]*\n(.*?)^\s*(?:`{3,}|~{3,})", text, flags=re.S | re.M)
    words = [span.strip() for _, span in spans]
    for block in fenced:
        words += re.findall(r"(?:kernelspace|userspace)/[^\s`'\"|,;)]*", block)
    return words


def exact_exists(path):
    """Whether path exists with this exact casing at every component."""
    path = Path(os.path.normpath(path))
    if not path.exists():
        return False
    parts = path.parts
    current = Path(parts[0])
    for part in parts[1:]:
        if part not in os.listdir(current):
            return False
        current /= part
    return True


def expected_label(target, trees, clashes=()):
    """Label a local target must use. A filename shared with another target
    in the same file takes the shortest trailing path that tells them apart."""
    resolved = target.resolve()
    if resolved.name != "README.md":
        stem = resolved.with_suffix("").as_posix()
        depth = 1
        while any(other != resolved and other.with_suffix("").as_posix().endswith(
                "/" + "/".join(Path(stem).parts[-depth:])) for other in clashes):
            depth += 1
        return "/".join(Path(stem).parts[-depth:])
    for tree in trees:
        try:
            relative = resolved.parent.relative_to(tree.resolve())
        except ValueError:
            continue
        text = relative.as_posix()
        return tree.name.lstrip(".") if text == "." else text
    return resolved.parent.name


def retired_terms(tree):
    """(pattern, replacement) pairs from the skill's retired-terms table."""
    table = Path(__file__).resolve().parent.parent / "retired-terms.txt"
    pairs = []
    for line in table.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        term, _, replacement = line.partition("=>")
        pairs.append((re.compile(r"\b" + term.strip() + r"\b", re.I), replacement.strip()))
    return pairs


def key_layouts(tree):
    """Placeholder-normalized object-key layouts from the object-key reference."""
    reference = tree / OBJECT_KEYS
    if not reference.exists():
        return []
    _, lines = split_frontmatter(reference.read_text(encoding="utf-8"))
    return [PLACEHOLDER.sub("{}", span) for span in code_spans(lines) if KEY_SPAN.match(span)]


def lint_file(path, tree, trees, allowed_roots, terms, layouts):
    errors = []
    where = lambda line: f"{path}:{line}"
    text = path.read_text(encoding="utf-8")
    offset, lines = split_frontmatter(text)

    # Definitions: one contiguous block before the body.
    index = 0
    while index < len(lines) and not lines[index].strip():
        index += 1
    definitions, labels = {}, []
    while index < len(lines) and DEFINITION.match(lines[index]):
        label, destination = DEFINITION.match(lines[index]).groups()
        line = offset + index + 1
        if label in definitions:
            errors.append(f"{where(line)}: duplicate definition [{label}]")
        if not (destination.startswith("<") and destination.endswith(">")):
            errors.append(f"{where(line)}: [{label}] destination must be in angle brackets")
        definitions[label] = (destination.strip("<>"), line)
        labels.append(label)
        index += 1
    if labels != sorted(labels):
        errors.append(f"{where(offset + 1)}: link definitions are not sorted")
    body_start = index
    body = lines[body_start:]
    for number, line in enumerate(body):
        if DEFINITION.match(line) and not line.startswith("[~]"):
            errors.append(f"{where(offset + body_start + number + 1)}: link definition outside the top block")

    # Targets and label names.
    local = [(path.parent / d.split("#")[0]) for d, _ in definitions.values() if not SCHEME.match(d)]
    resolved_targets = [t.resolve() for t in local if t.exists() and t.name != "README.md"]
    for label, (destination, line) in definitions.items():
        if SCHEME.match(destination):
            continue
        target = path.parent / destination.split("#")[0]
        if not exact_exists(target):
            errors.append(f"{where(line)}: [{label}] target {destination} does not exist (casing included)")
            continue
        resolved = target.resolve()
        if not any(resolved == root or root in resolved.parents for root in allowed_roots):
            errors.append(f"{where(line)}: [{label}] target {destination} leaves the allowed trees")
            continue
        clashes = [t for t in resolved_targets if t.stem == resolved.stem]
        expected = expected_label(target, trees, clashes)
        if expected is not None and label != expected:
            errors.append(f"{where(line)}: [{label}] should be labelled [{expected}]")

    # Prose: link forms, emphasis boundaries, URLs, retired terms.
    prose = scrub(body)
    line_of = lambda position: offset + body_start + prose.count("\n", 0, position) + 1
    used = set()
    for match in TERM_LINK.finditer(prose):
        label = match.group(1)
        used.add(label)
        line = line_of(match.start())
        if label not in definitions:
            errors.append(f"{where(line)}: [~][{label}] has no definition")
        close = match.start() - 1
        opening = prose.rfind("*", 0, close) if close >= 0 and prose[close] == "*" else -1
        if opening < 0 or "\n\n" in prose[opening:close]:
            errors.append(f"{where(line)}: [~][{label}] must follow an *emphasized keyphrase*")
            continue
        if opening > 0 and WORD.match(prose[opening - 1]):
            errors.append(f"{where(line)}: word fragment before *keyphrase*[~][{label}]")
        after = prose[match.end():match.end() + 2]
        if after[:1] and (WORD.match(after[0]) or (after[0] in "'’" and WORD.match(after[1:2] or " "))):
            errors.append(f"{where(line)}: word fragment after *keyphrase*[~][{label}]; move it inside")
    for label, (_, line) in definitions.items():
        if label not in used:
            errors.append(f"{where(line)}: [{label}] is never used")
    for pattern, message in ((INLINE_LINK, "inline link"), (FULL_REFERENCE, "[keyphrase][label] link"),
                             (URL, "URL in prose")):
        for match in pattern.finditer(prose):
            errors.append(f"{where(line_of(match.start()))}: {message}; use *keyphrase*[~][label]")
    if tree == trees[0] and "benchmark" not in path.relative_to(tree).parts:
        for pattern, replacement in terms:
            for match in pattern.finditer(prose):
                errors.append(f"{where(line_of(match.start()))}: retired term \"{match.group(0)}\"; {replacement}")

    # Object-key patterns outside the reference must prefix one of its layouts,
    # and a page quoting one links to the reference.
    if tree == trees[0] and path.name != OBJECT_KEYS and layouts:
        reference = (tree / OBJECT_KEYS).resolve()
        linked = any(not SCHEME.match(d) and (path.parent / d.split("#")[0]).resolve() == reference
                     for d, _ in definitions.values())
        quoted = [span for span in code_spans(body) if KEY_SPAN.match(span)]
        for span in quoted:
            normal = PLACEHOLDER.sub("{}", span)
            if not any(layout.startswith(normal) for layout in layouts):
                errors.append(f"{path}: key pattern `{span}` is not a prefix of a layout in {OBJECT_KEYS}")
        if quoted and not linked:
            errors.append(f"{path}: quotes key pattern `{quoted[0]}` without linking to {OBJECT_KEYS}")
    return errors


def lint(*trees):
    trees = [Path(tree) for tree in trees]
    errors, files = [], 0
    terms = retired_terms(trees[0])
    layouts = key_layouts(trees[0])
    for position, tree in enumerate(trees):
        if not tree.is_dir():
            raise ValueError(f"not a directory: {tree}")
        allowed = [t.resolve() for t in trees[:position + 1]]
        for path in sorted(tree.rglob("*.md")):
            files += 1
            errors += lint_file(path, tree, trees, allowed, terms, layouts)
    return {"errors": errors, "files": files}


def main(args):
    try:
        result = lint(*(args or [DEFAULT_TREE]))
    except (OSError, ValueError) as error:
        print(error, file=sys.stderr)
        return 1
    if result["errors"]:
        print("\n".join(result["errors"]), file=sys.stderr)
        return 1
    print(f"Docs OK: {result['files']} files.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
