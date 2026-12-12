---
name: basinsync-doc-lint
description: Lint basinsync Markdown reference links, label names, link targets, retired terms, and object-key patterns in docs/ and overlay trees.
---

[check_docs]: <scripts/check_docs.py>
[object-keys]: <../../object-keys.md>
[retired-terms]: <retired-terms.txt>

# Documentation lint

Run the bundled *Python linter*[~][check_docs] after editing documentation.
Python 3.9+ is required, without third-party packages. With no arguments it
lints the `docs/` tree that holds this skill. Arguments select trees instead:
the first is the public tree, and each later overlay tree may link into earlier
trees but not the reverse.

```sh
python3 scripts/check_docs.py              # docs/ alone
python3 scripts/check_docs.py docs .docs   # from the repository root
python3 scripts/test_check_docs.py
```

It checks every Markdown file for:

- **Definitions:** one block at the top, after any frontmatter and before the
  body, sorted by label, each destination in angle brackets, none duplicated,
  none unused, and none outside that block.
- **Links in prose:** each `[~][label]` resolves and directly follows an
  `*emphasized keyphrase*`, with no word fragment stranded on either side
  (possessives and suffixes go inside the emphasis). Inline links,
  `[keyphrase][label]` links, and bare or autolinked URLs are refused. Code is
  ignored.
- **Targets:** local targets exist with exact casing and stay inside the
  public tree, or for an overlay, inside it and earlier trees.
- **Labels:** a tutorial's label is its folder path from the tree root, such
  as `diy/0zg0/261022-shallow-epilogue-commits`; a tree's own `README.md` is
  labelled by the tree (`docs`); any other local label is the target's
  filename without its extension, case preserved. When two targets in one file
  share a filename, each label is the shortest trailing path that tells them
  apart, such as `basinsync-doc-lint/SKILL`. External labels are free.
- **Retired terms:** the *retired-terms table*[~][retired-terms] lists words
  that no longer describe the protocol. They are refused in the public tree's
  prose outside `benchmark/` folders, which record past measurements.
- **Object keys:** a `kernelspace/` or `userspace/` pattern in the public tree
  outside the *object-key reference*[~][object-keys] must be a prefix of one
  of its layouts, with `${...}` placeholders matching any placeholder, and the
  page must link to the reference. Placeholders are not matched by position, so
  a quote cannot show it uses the right component.

It does not judge whether a term should be linked, whether a link's keyphrase
is apt, or whether a page belongs in the public tree.
