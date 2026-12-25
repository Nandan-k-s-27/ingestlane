"""Config-driven ingestion with checkpoints and typed validation."""

from importlib.metadata import version

from ingestlane.api import run_pipeline
from ingestlane.config import Pipeline, load_pipeline, parse_pipeline
from ingestlane.errors import IngestlaneError
from ingestlane.runner import RunSummary

__version__ = version("ingestlane")
__all__ = [
    "IngestlaneError",
    "Pipeline",
    "RunSummary",
    "__version__",
    "load_pipeline",
    "parse_pipeline",
    "run_pipeline",
]
