---
prerequisites:
  - 0zge/261226-flow-branching
  - 0zge/261226-kernel-compaction
---

[basin]: <../../../glossary/basin.md>
[basin-rows]: <../../../basin-rows.md>
[delta-event]: <../../../glossary/delta-event.md>
[development]: <../../../development.md>
[flexbuffers]: <../../../glossary/flexbuffers.md>
[follower]: <../../../glossary/follower.md>
[recovery-anchor]: <../../../glossary/recovery-anchor.md>
[timeline]: <../../../glossary/timeline.md>
[turso-state]: <../../../turso-state.md>

# Rows in events

Have each *event*[~][delta-event] say what it changes as *rows by name*[~][basin-rows], so that no engine's files are needed to
follow the *Basin*[~][basin], and its schemas can change in the middle of a
*Timeline*[~][timeline].

1. Write *FlexBuffers*[~][flexbuffers] that share keys, lists of keys, and texts.
2. Give every table a collection, with ids that stay.
3. Take each transaction's old rows from the version before it, and its new ones from the one after. Write them in an `ingestrows` command.
4. Keep the state's digest while leading, *following*[~][follower], and recovering, and count it anew from a
   *backup*[~][recovery-anchor].
5. Refuse an event whose rows aren't what its *pages*[~][turso-state] make of the ones before.

For now an event has both, with `ingestrows` right before `ingestturso`, and pages are what is replayed. A later tutorial
drops them. A server refuses any schema but those that it was built with, though the format lets them change.

Test that each event replayed from its rows alone gives what its pages give, in every collection; that random changes of schemas among
edits of rows replay, undo, and add up to one change; that a reader of its own, in another language, comes to every
state; and that an event is refused for each rule that it breaks. Run the
*development checks*[~][development].
