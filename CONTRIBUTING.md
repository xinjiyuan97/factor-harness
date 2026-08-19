# Contributing

## Contract-first rule

Changes to IDs, timestamps, fixed-point storage, canonical hashing, schema metadata, FactorSpec, manifests, or error wire names are contract changes. Update the relevant design document, schema, fixture, and compatibility test in the same change.

Never reuse an existing schema version for different bytes. Backward-compatible optional additions increment the minor version; removals or semantic/type changes increment the major version.

## Local checks

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p fh-schema --example fingerprint -- schemas/*.schema.json

cd python
uv sync --group dev
uv run maturin develop
uv run ruff check .
uv run pytest
```

## Ownership boundaries

- Rust owns facts, time semantics, deterministic execution, state, policy, and audit.
- Python owns research ergonomics, Agent orchestration, and reporting.
- Python builders may emit versioned specifications but must not create a second execution semantics.
