"""Finds connectors through entry points, so another package can add one without changing this one."""

from importlib.metadata import EntryPoint, entry_points
from typing import Any, Protocol, cast

from ingestlane.config import Pipeline, SourceConfig
from ingestlane.errors import ConfigError
from ingestlane.model import Source

GROUP = "ingestlane.sources"


class Connector(Protocol):
    """What the entry point must point at. A class with these two members is enough."""

    @property
    def config_model(self) -> type[SourceConfig]: ...

    def create(self, pipeline: Pipeline[Any]) -> Source: ...


def available() -> dict[str, list[EntryPoint]]:
    found: dict[str, list[EntryPoint]] = {}
    for point in entry_points(group=GROUP):
        found.setdefault(point.name, []).append(point)
    return dict(sorted(found.items()))


def load_connector(kind: str) -> Connector:
    """Import only the connector that is needed, and refuse to guess between two with the same name."""
    points = available()
    if kind not in points:
        known = ", ".join(points) or "none, is ingestlane installed?"
        raise ConfigError(f"unknown source type {kind!r}; available: {known}")
    targets = {point.value for point in points[kind]}
    if len(targets) > 1:
        raise ConfigError(f"source type {kind!r} is provided more than once: {', '.join(sorted(targets))}")
    try:
        connector = points[kind][0].load()
    except (ImportError, AttributeError) as exc:
        raise ConfigError(f"connector {kind!r} could not be imported: {exc}") from exc
    if not hasattr(connector, "config_model") or not hasattr(connector, "create"):
        raise ConfigError(f"connector {kind!r} must have config_model and create")
    model = connector.config_model
    identity = getattr(model, "identity", None)
    settings = {*model.model_fields, *model.model_computed_fields}
    if isinstance(identity, tuple) and (unknown := [name for name in identity if name not in settings]):
        raise ConfigError(f"connector {kind!r} lists {', '.join(unknown)} in identity, but has no such setting")
    return cast(Connector, connector)
