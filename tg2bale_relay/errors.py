from __future__ import annotations


class RelayError(Exception):
    """Base class for all relay errors."""


class ConfigError(RelayError):
    """Invalid or missing configuration."""


class TransientError(RelayError):
    """Retryable failure.

    maybe_delivered=True means the remote side may have processed the request
    (timeout, 5xx after the body was sent). Retrying can duplicate a message.
    """

    def __init__(
        self,
        message: str,
        *,
        maybe_delivered: bool = False,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.maybe_delivered = maybe_delivered
        self.retry_after = retry_after


class PermanentError(RelayError):
    """Non-retryable failure."""


class MediaTooLargeError(PermanentError):
    """A file or part exceeds the destination limit."""


class VideoProcessingError(RelayError):
    """FFmpeg / ffprobe failure or invalid media."""
