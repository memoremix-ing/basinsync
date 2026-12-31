#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
python3 docs/skills/basinsync-tutorial-dag/scripts/check_dag.py docs/diy .docs/diy
python3 docs/skills/basinsync-tutorial-dag/scripts/test_check_dag.py
python3 docs/skills/basinsync-doc-lint/scripts/check_docs.py docs .docs
python3 docs/skills/basinsync-doc-lint/scripts/test_check_docs.py
python3 scripts/lint_tests.py
python3 scripts/test_lint_tests.py
python3 scripts/test_mutants.py
python3 specs/check.py
mkdir -p .local/bin
CGO_ENABLED=0 GOBIN="$PWD/.local/bin" go install github.com/versity/versitygw/cmd/versitygw@v1.11.0
cargo fmt --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
python3 rsocket/interop/run.py
cargo build --locked --examples
cargo build --locked
bun install --frozen-lockfile
bun run check
bun run test
bun run test:integration
python3 scripts/mutants.py
