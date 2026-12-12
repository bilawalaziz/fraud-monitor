"""Kafka message schemas from the contracts: snapshot them, then register or check them."""

import argparse
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from app.contracts.review import ReviewRequest
from app.core.config import settings
from app.workflow.state import PerformanceDigest, PredictionMessage

COMPATIBILITY = "BACKWARD"
# Every registered version, oldest first; the newest must match the contract.
SNAPSHOTS = Path(__file__).resolve().parents[1] / "contracts" / "schemas"
_DRAFT = "https://json-schema.org/draft/2020-12/schema"
_MEDIA = "application/vnd.schemaregistry.v1+json"


def topic_models() -> dict[str, type[BaseModel]]:
    return {
        settings.kafka_predictions_topic: PredictionMessage,
        settings.kafka_review_requests_topic: ReviewRequest,
        settings.kafka_digest_topic: PerformanceDigest,
    }


def subject(topic: str) -> str:
    return f"{topic}-value"


def _close(node: Any) -> None:
    # Closed objects let BACKWARD accept new optional fields; open ones reject them.
    if isinstance(node, dict):
        if "properties" in node:
            node.setdefault("additionalProperties", False)
        for child in node.values():
            _close(child)
    elif isinstance(node, list):
        for child in node:
            _close(child)


def json_schema(model: type[BaseModel]) -> dict[str, Any]:
    schema = model.model_json_schema()
    _close(schema)
    return {"$schema": _DRAFT, **schema}


def snapshots(model: type[BaseModel]) -> list[Path]:
    return sorted((SNAPSHOTS / model.__name__).glob("v*.json"), key=lambda p: int(p.stem[1:]))


def write_snapshot(model: type[BaseModel]) -> Path | None:
    """Adds the next version if the contract changed since the latest; None if it hasn't."""
    schema = json_schema(model)
    existing = snapshots(model)
    if existing and json.loads(existing[-1].read_text(encoding="utf-8")) == schema:
        return None
    path = SNAPSHOTS / model.__name__ / f"v{len(existing) + 1}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(schema, indent=2) + "\n", encoding="utf-8", newline="\n")
    return path


class RegistryError(RuntimeError):
    pass


class SchemaRegistry:
    def __init__(self, url: str, timeout: float = 10.0) -> None:
        self._url = url.rstrip("/")
        self._timeout = timeout

    def _call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(
            self._url + path, data=data, method=method, headers={"Content-Type": _MEDIA}
        )
        try:
            with urllib.request.urlopen(request, timeout=self._timeout) as resp:
                return resp.status, json.loads(resp.read() or b"null")
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read() or b"null")

    @staticmethod
    def _schema(schema: dict[str, Any]) -> dict[str, Any]:
        return {"schemaType": "JSON", "schema": json.dumps(schema)}

    def lookup(self, subject: str, schema: dict[str, Any]) -> int | None:
        """The id of this exact schema under the subject; None if it isn't registered."""
        status, body = self._call("POST", f"/subjects/{subject}", self._schema(schema))
        if status == 404:
            return None
        if status != 200:
            raise RegistryError(f"lookup {subject}: {status} {body}")
        return int(body["id"])

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        """Registers a new version; the registry refuses one that breaks the subject's rule."""
        status, body = self._call("POST", f"/subjects/{subject}/versions", self._schema(schema))
        if status != 200:
            raise RegistryError(f"register {subject}: {status} {body}")
        return int(body["id"])

    def set_compatibility(self, subject: str, level: str = COMPATIBILITY) -> None:
        status, body = self._call("PUT", f"/config/{subject}", {"compatibility": level})
        if status != 200:
            raise RegistryError(f"config {subject}: {status} {body}")

    def incompatibilities(self, subject: str, schema: dict[str, Any]) -> list[str]:
        """Why the schema can't follow the latest version; empty if it can or none exists."""
        status, body = self._call(
            "POST",
            f"/compatibility/subjects/{subject}/versions/latest?verbose=true",
            self._schema(schema),
        )
        if status == 404:
            return []
        if status != 200:
            raise RegistryError(f"compatibility {subject}: {status} {body}")
        return [] if body.get("is_compatible") else list(body.get("messages", []))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.kafka.schemas")
    parser.add_argument("action", choices=["snapshot", "register", "check"])
    parser.add_argument("--url", default=settings.schema_registry_url)
    args = parser.parse_args(argv)
    if args.action == "snapshot":
        for model in topic_models().values():
            written = write_snapshot(model)
            print(f"wrote {written}" if written else f"{model.__name__} unchanged")
        return 0
    if not args.url:
        parser.error("--url or SCHEMA_REGISTRY_URL is required")
    registry = SchemaRegistry(args.url)
    failed = False
    for topic, model in topic_models().items():
        name, schema = subject(topic), json_schema(model)
        if args.action == "check":
            problems = registry.incompatibilities(name, schema)
            print(f"{'FAIL' if problems else 'ok  '}  {name}  {' '.join(problems)}")
            failed |= bool(problems)
        else:
            registry.set_compatibility(name)
            print(f"registered {name} as id {registry.register(name, schema)}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
