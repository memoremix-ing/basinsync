[basinsync-doc-lint/SKILL]: <skills/basinsync-doc-lint/SKILL.md>
[basinsync-tutorial-dag/SKILL]: <skills/basinsync-tutorial-dag/SKILL.md>
[envbuf]: <glossary/envbuf.md>
[heap]: <glossary/heap.md>
[kernelspace]: <glossary/kernelspace.md>
[lexidecimal]: <glossary/lexidecimal.md>
[margin]: <glossary/margin.md>
[object-keys]: <object-keys.md>
[userspace]: <glossary/userspace.md>

# Prompt-to-documentation

Document the user's prompt and subsequent clarifications, preserving every stated
requirement while freely rewording, reordering, and splitting material across
concise tutorials, reference pages, and glossary entries. Assume a seasoned
developer: leave routine implementation details and engineering implications
implicit, and err on the side of documenting too little. Add detail beyond the
prompt only when a concrete implementation problem exposes underspecification;
record the smallest clarification that resolves it, without turning incidental
implementation choices into requirements.

Keep milestone scope, temporary limitations, and deferred work in the relevant
`diy/` tutorial; shared references and glossary entries should describe enduring
concepts and interfaces. Keep benchmark reports and measurements in the corresponding
tutorial's `benchmark/` folder.

Use `Datashed` for the tenancy domain and `Basin` for the data-state `Reservoir`.
Use *UserSpace*[~][userspace] for client-driven `Flow` state and *KernelSpace*[~][kernelspace]
for server-driven `Basin`/`Jet` state; *Heap*[~][heap] is their common node-storage concept.
Call concatenated *EnvBufs*[~][envbuf] a feed and their enclosed
bytes a message (`message_length`), distinguishing that count from S3 `Content-Length`.
Call skippable format `110` envelopes *margins*[~][margin]; reserve padding for alignment filler inside envelopes.

# Tutorial dependencies

Tutorial paths alternate canonical unsigned *Lexidecimal*[~][lexidecimal]
height folders and dated (`YYMMDD-`) named folders, and frontmatter lists each
tutorial's prerequisites at strictly smaller heights. Date existing tutorials
from `jj` history and keep the date through renames. The *tutorial DAG
skill*[~][basinsync-tutorial-dag/SKILL] states the layout and its linter checks it.

# Documentation links

Link with `*keyphrase*[~][label]`, so the keyphrase stays copyable without
link navigation, and keep every definition at the top of its file, so each
document's relationships are visible without searching its prose. The
*documentation lint skill*[~][basinsync-doc-lint/SKILL] gives the exact rules (link forms,
definitions, label names, targets, retired terms, and object-key patterns), and
its linter checks them; run it after editing. When a concept is removed, add
its words to the skill's retired-terms table.

Link introduced domain terms wherever they occur in prose, including lowercase,
plural, and synonymous forms, using the corresponding glossary entry; omit
self-links in the defining entry. The linter cannot judge this, so check it
when editing.

Keep `docs/` sufficient for a clean-room rebuild: describe requirements,
interfaces, and formats, not this repository's source layout, vendored
dependencies, or test harness. Put repository-specific notes in the sibling
`.docs/` directory, which may link into `docs/` but never the reverse.
External links may point only to genuinely independent resources; do not
replace a repository-code link with a hosted URL to the same implementation.
Use small code blocks when needed to convey prompted requirements or
established clarifications. Self-contained means a seasoned developer can fill
in the gaps without project source, not that every implementation step or test
must be documented.

Keep object-key layouts in the *object-key reference*[~][object-keys]; other
pages link there and quote at most a prefix of a layout.

Tutorial and command requirements belong in these docs. Implementations should
follow them.
