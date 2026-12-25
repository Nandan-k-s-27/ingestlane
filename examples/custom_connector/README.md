# A connector in its own package

This is the finished result of [docs/write-a-connector.md](../../docs/write-a-connector.md). It reads a
[JSON Feed](https://www.jsonfeed.org/) file and changes nothing in ingestlane.

```bash
cd examples/custom_connector
uv run --with pytest pytest
uv run ingestlane connectors        # jsonfeed is in the list
```
