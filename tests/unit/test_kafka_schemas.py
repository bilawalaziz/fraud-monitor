import json

import pytest
from pydantic import BaseModel

from app.contracts.wire import frame, unframe
from app.kafka.schemas import json_schema, snapshots, topic_models


@pytest.mark.parametrize("model", list(topic_models().values()), ids=lambda m: m.__name__)
def test_a_contract_change_comes_with_a_new_schema_version(model: type[BaseModel]) -> None:
    """Fails until `python -m app.kafka.schemas snapshot` records the changed contract."""
    latest = snapshots(model)[-1]
    assert json.loads(latest.read_text(encoding="utf-8")) == json_schema(model)


def test_messages_with_and_without_a_schema_id_read_the_same() -> None:
    payload = b'{"review_id": "r-1"}'
    assert unframe(frame(7, payload)) == (7, payload)
    assert unframe(payload) == (None, payload)
