# Contract Schemas

These JSON Schema Draft 2020-12 documents are the machine-readable v1 contracts described in `docs/`.

Every schema must contain:

- `x-fh-schema-id`: stable lowercase logical identity.
- `x-fh-schema-version`: semantic contract version.
- a strict object root.

The canonical BLAKE3 fingerprint is computed by `fh-schema`; a schema version may never be reused for a different fingerprint.

The checked-in registry currently contains 17 strict contracts. `fingerprints.json` must contain
exactly one entry for every `*.schema.json`; the contract test discovers files dynamically, so a
new schema cannot silently bypass fingerprint verification. Data Snapshot Set and Factor Version
have dedicated `1.0.0` schemas and golden JSON documents under `fixtures/contracts/`. Information
Event and Event Feature Plan contracts freeze news/policy revision and aggregation inputs. Skill
Manifest freezes model guidance, tool allowlists, capabilities, and immutable version identity.
