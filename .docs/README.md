[SKILL]: <skills/basinsync-test-assessment/SKILL.md>
[cleanroom]: <cleanroom.md>
[development]: <development.md>
[diy/0zg9/261121-durable-test-suites]: <diy/0zg9/261121-durable-test-suites/README.md>
[diy/0zgf/261230-test-suite-audit]: <diy/0zgf/261230-test-suite-audit/README.md>
[docs]: <../docs/README.md>
[neutral-events]: <neutral-events.md>
[storage-plan]: <storage-plan.md>
[turso]: <turso.md>
[verification]: <verification.md>

# Repository notes

The *documentation*[~][docs] in `docs/` must suffice for a clean-room rebuild of
basinsync. Material about this repository's own implementation (source layout,
vendored dependencies, test harness, and tutorials about them) lives here
instead, so clean rooms can be given `docs/` alone. Links may point into
`docs/`, never the reverse; tutorials here follow the same DAG rules and may
depend on `docs/diy`.

Build this repository with the *repository development notes*[~][development];
its *Turso materialization*[~][turso] notes cover the engine-specific parts.

Keep the test suites small and resilient with
*Durable test suites*[~][diy/0zg9/261121-durable-test-suites]. An *audit*[~][diy/0zgf/261230-test-suite-audit] says what
they show and cost, and a *skill*[~][SKILL] how to weigh a new one.

A *design note*[~][neutral-events] is about events that any storage engine can replay, and a *plan*[~][storage-plan] about building it.

Weigh proof tools for the riskiest protocols in the *verification notes*[~][verification].

Check the documentation by rebuilding from it in a *clean room*[~][cleanroom].
