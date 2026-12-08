# Step Functions Retry and Catch match these class names.


class TransientError(Exception):
    """Worth retrying."""


class PermanentError(Exception):
    """Not worth retrying; goes to the DLQ."""
