"""Errors the workflow distinguishes.

Step Functions matches Lambda failures on the exception class name, so the state machine's
Retry and Catch rules refer to these names. Keep them stable.
"""


class TransientError(Exception):
    """A failure worth retrying, such as a throttled call or a consistency race."""


class PermanentError(Exception):
    """A failure that will not succeed on retry; the workflow sends it to the DLQ."""
