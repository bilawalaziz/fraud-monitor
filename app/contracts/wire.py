"""Confluent wire format: a zero byte and a 4-byte schema id before the JSON payload."""

import struct

MAGIC = 0
_HEADER = struct.Struct(">bI")


def frame(schema_id: int, payload: bytes) -> bytes:
    return _HEADER.pack(MAGIC, schema_id) + payload


def unframe(value: bytes) -> tuple[int | None, bytes]:
    """(schema id, payload); plain JSON from a producer without the registry has no id."""
    if len(value) > _HEADER.size and value[0] == MAGIC:
        _, schema_id = _HEADER.unpack_from(value)
        return schema_id, value[_HEADER.size :]
    return None, value
