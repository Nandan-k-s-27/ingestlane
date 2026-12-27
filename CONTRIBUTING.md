# Contributing

You need [uv](https://docs.astral.sh/uv/). Docker is only needed for the integration tests.

```bash
uv sync --all-extras
uv run ruff format .
uv run ruff check .
uv run mypy
uv run pytest --ignore tests/integration --cov
uv run pytest tests/integration        # needs Docker
```

- A change in behaviour needs a test and a line in [CHANGELOG.md](CHANGELOG.md).
- Read [docs/design.md](docs/design.md) before changing the runner, a connector or the destination. No record may be
  lost or repeated because a run died.
- A new source type can live in its own package: see [docs/write-a-connector.md](docs/write-a-connector.md).
- A release is a tag `v` plus the version in `pyproject.toml`. Date the changelog section first.
