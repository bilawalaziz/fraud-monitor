import json
import uuid

import pytest

from app.contracts.review import ReviewRequest
from app.kafka.producer import resolve_schema_ids
from app.kafka.schemas import (
    SchemaRegistry,
    json_schema,
    snapshots,
    subject,
    topic_models,
)


def fresh(name: str) -> str:
    return f"{name}-{uuid.uuid4().hex[:6]}"


@pytest.mark.integration
def test_every_schema_version_is_accepted_after_the_one_before(schema_registry) -> None:
    """The CI gate: the committed versions register in order under BACKWARD."""
    registry = SchemaRegistry(schema_registry)
    for topic, model in topic_models().items():
        name = fresh(subject(topic))
        registry.set_compatibility(name)
        for path in snapshots(model):
            registry.register(name, json.loads(path.read_text(encoding="utf-8")))
        assert registry.lookup(name, json_schema(model)) is not None


@pytest.mark.integration
def test_dropping_a_field_is_refused_and_adding_an_optional_one_is_not(schema_registry) -> None:
    registry = SchemaRegistry(schema_registry)
    name = fresh("review-requests-value")
    registry.set_compatibility(name)
    registry.register(name, json_schema(ReviewRequest))

    dropped = json_schema(ReviewRequest)
    del dropped["properties"]["rules_version"]
    dropped["required"].remove("rules_version")
    added = json_schema(ReviewRequest)
    added["properties"]["channel"] = {"type": "string"}

    assert registry.incompatibilities(name, dropped)
    assert registry.incompatibilities(name, added) == []


@pytest.mark.integration
def test_the_app_refuses_to_start_with_a_schema_nobody_registered(
    schema_registry, monkeypatch: pytest.MonkeyPatch
) -> None:
    from app.core.config import settings

    monkeypatch.setattr(settings, "schema_registry_url", schema_registry)
    monkeypatch.setattr(settings, "kafka_review_requests_topic", fresh("unregistered"))
    with pytest.raises(RuntimeError, match="has no registered schema"):
        resolve_schema_ids()
    monkeypatch.setattr(settings, "schema_registry_auto_register", True)
    assert set(resolve_schema_ids()) == set(topic_models())
