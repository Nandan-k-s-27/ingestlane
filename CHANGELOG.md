# Changelog

This project follows [Semantic Versioning](https://semver.org). Before 1.0 a minor version may break the API.

## 0.1.0 (unreleased)

- REST, database and object storage connectors, found through entry points.
- Windows with a saved upper bound, checkpoints after every batch, rollback of unfinished work.
- Typed validation with a rejects file, and a stop when most of a batch is invalid.
- `validate`, `run`, `state` and `connectors` commands.
- `ingestlane.testing.SourceContract`, the test suite for third-party connectors.
