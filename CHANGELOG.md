# Changelog

This project follows [Semantic Versioning](https://semver.org). Before 1.0 a minor version may break the API.

## 0.1.0 (unreleased)

- REST, database and object storage connectors, found through entry points.
- Windows with a saved upper bound, checkpoints after every batch, rollback of unfinished work.
- Typed validation with a rejects file, and a stop when most of a batch is invalid.
- `validate`, `run`, `state` and `connectors` commands.
- `ingestlane.testing.SourceContract`, the test suite for third-party connectors.

- `run_complete` and `run_failed` log events, for monitoring.
- A container image definition that runs as an unprivileged user, and an [operations guide](docs/operations.md).

Changes after the first audit that may need a change in a definition:

- REST: a page with records but without the field of `next_cursor_path` stops the run. If the API leaves the field out
  on its last page, set `next_cursor_optional: true`.
- REST: a slash at the end of `path` or `base_url` is sent. Before, it was removed.
- REST: more parameter names count as secrets (`key`, `sig`, `pwd`, `access_key`, …), and `author` or `max_tokens` no
  longer do.
- Database: with a DATE cursor and no overlap, the rows of today are delivered tomorrow. Rows added to a date after it
  was read by an earlier version are not found again.
- Database: in SQLite, text in a timestamp cursor that is not a UTC time, such as `+05:30`, stops the run. An unfinished
  window with a timestamp or a decimal in its key is read again once.
- The limit for invalid records also looks at the window so far, not only at one batch. If only that total is too high,
  the next run reads the window from its start.
- REST: on the own host, a secret of `params` is removed from the link to the next page and added again. Use
  `{env: NAME}` in `params` only for secrets.
- Object storage: a destination below the folder that the source reads is refused in more spellings.
- Connectors: without `identity` all settings belong to the checkpoint, and `Batch.high` may not exceed the window.
- A cursor column with a `path` now belongs to the checkpoint, so such a pipeline needs a reset or a new name once.

Fixed: silent loss with Parquet files that lack every column, SQLite timestamps with `T` or `Z`, date cursors, and
stores that list milliseconds; mixed columns after a definition changed during a crash; secrets in saved links and in
the log of httpx2; decimals with more than 38 digits; quadratic paging through equal timestamps; rows lost in SQLite tables with a
timestamp or a rounded decimal in the key.
