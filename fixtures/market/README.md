# Golden Market Fixtures

These deliberately small CSV files are human-auditable source fixtures for contract and future Arrow/Parquet tests. They use UTC timestamps and exact fixed-point storage units with price scale 8 and quantity scale 0.

The fixtures contain:

- two instruments (`1001`, `1002`),
- one daily close and two one-minute bars,
- a deterministic quote/trade sequence,
- explicit `receive_time` and `available_at` delays.

Milestone 1 will materialize versioned Parquet equivalents and attach dataset manifests without changing these economic facts.
