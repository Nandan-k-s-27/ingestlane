"""Every failure a user can act on. Anything else is a bug and is allowed to crash the run."""


class IngestlaneError(Exception):
    """Base class. The command line prints these without a traceback."""


class ConfigError(IngestlaneError):
    """The pipeline definition or its environment is wrong."""


class SourceError(IngestlaneError):
    """The source could not be read. The checkpoint still points at the last safe position."""


class PositionExpired(SourceError):
    """A saved position is no longer accepted by the source, so its window has to be read again."""


class DestinationError(IngestlaneError):
    """The destination could not be written."""


class CheckpointError(IngestlaneError):
    """The saved state is unreadable or does not belong to this definition."""


class PipelineLocked(CheckpointError):
    """Another process is running the same pipeline."""


class RejectThresholdExceeded(IngestlaneError):
    """Too many records failed validation, which usually means the source changed its schema."""
