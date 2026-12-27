# Write a connector

A connector is a class with four methods in any package. It does not import the runner and does not inherit
anything. Checkpoints, validation, the window filter and the files are not its business.

The finished result of this page is [examples/custom_connector](../examples/custom_connector).

## 1. Settings

```python
class JsonFeedConfig(SourceConfig):
    identity: ClassVar[tuple[str, ...]] = ("file",)  # changing one of these makes a checkpoint meaningless

    type: Literal["jsonfeed"]
    file: Path
    batch_size: int = 100
```

Without `identity` every setting counts, so changing `batch_size` would make the checkpoint unusable. List the settings
that decide *which* data is read.

A misspelled setting is an error without any work from you. For a secret use the type `SecretRef`.

## 2. The class

```python
class JsonFeedSource:
    config_model = JsonFeedConfig

    @classmethod
    def create(cls, pipeline): ...  # build it from a validated definition
    def plan(self, bounds, now): ...  # fix the upper bound, or return None if nothing is new
    def read(self, bounds, position): ...  # yield Batch(records, position)
    def close(self): ...
```

`position` is a small JSON object that only you understand. It means "everything up to here is written".

**The one rule:** the same `bounds` and `position` must always continue at the same record.

- Order by something that never changes, and page by it. Not by index, offset or page number.
- If records can share the cursor value, add a unique key to the order.
- Do not yield records after `bounds.upper`. The runner drops them, but they would move your boundaries.
- If a saved position can expire, raise `PositionExpired` before the first batch. The window is then read again.
- Raise `SourceError` for problems a user can fix. Let bugs crash.

If the cursor is not a field of the record, set `cursor_in_records = False` on the settings and pass `high` to each
`Batch`. The object storage connector does this with the file's modification time. `high` must not lie after
`bounds.upper`; the run stops if it does.

## 3. Register it

```toml
[project.entry-points."ingestlane.sources"]
jsonfeed = "ingestlane_jsonfeed:JsonFeedSource"
```

After installing your package, `ingestlane connectors` lists it and `type: jsonfeed` works in YAML.

## 4. Test it

```python
from ingestlane.testing import SourceCase, SourceContract


class TestJsonFeed(SourceContract):
    def make(
        self, records: int
    ) -> SourceCase: ...  # prepare a source with this many records, and say how to open it
```

This gives you the tests the built-in connectors pass: every record once, the same boundaries on every read, and a
correct continuation after each batch.

Set `move_first` and `add_newer` on the `SourceCase` as well. They change the data while a window is half read, which
is what finds a connector that pages by index. Without them those two tests are skipped.
