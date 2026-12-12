from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any, Literal

import cel
from pydantic import BaseModel, Field, field_validator, model_validator

from app.workflow.state import PredictionMessage, RuleOutcome, RuleResult, RuleTrace

ROOTS = frozenset({"prediction", "customer", "model", "params"})
RULESETS = Path(__file__).parent / "rulesets"
DEFAULT_THRESHOLD = 0.5
DEFAULT_INPUTS: dict[str, dict[str, Any]] = {
    "prediction": {"value": 0.0, "confidence": 1.0},
    "customer": {"is_vip": False},
    "model": {"threshold": DEFAULT_THRESHOLD},
}
PACKAGED_RULESET = 1


class RuleError(ValueError):
    pass


class RuleTest(BaseModel):
    input: dict[str, dict[str, Any]]
    fires: bool


class RuleVersion(BaseModel):
    rule_id: str = Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")
    version: int = Field(ge=1)
    severity: Literal["warning", "critical"]
    when: str = Field(min_length=1, max_length=1000)
    params: dict[str, float | bool | str] = {}
    reason: str = Field(min_length=1)
    author: str = Field(min_length=1, max_length=128)
    change_note: str = ""
    tests: list[RuleTest]

    @field_validator("params", mode="before")
    @classmethod
    def numbers_as_floats(cls, params: Any) -> Any:
        if isinstance(params, Mapping):
            return {k: _float(v) for k, v in params.items()}
        return params


class RulesetSpec(BaseModel):
    number: int = Field(ge=1)
    rules: list[RuleVersion] = Field(min_length=1)

    @model_validator(mode="after")
    def one_version_per_rule(self) -> "RulesetSpec":
        ids = [r.rule_id for r in self.rules]
        if len(ids) != len(set(ids)):
            raise ValueError("a ruleset holds one version of each rule")
        return self


@dataclass(frozen=True)
class CompiledRule:
    spec: RuleVersion
    program: cel.Program


@dataclass(frozen=True)
class Ruleset:
    number: int
    rules: tuple[CompiledRule, ...]


@dataclass(frozen=True)
class Evaluation:
    results: list[RuleResult]
    trace: RuleTrace


def _float(value: Any) -> Any:
    # CEL refuses int and double in one arithmetic operation.
    return float(value) if isinstance(value, int) and not isinstance(value, bool) else value


def build_inputs(prediction: PredictionMessage, context: Mapping[str, Any]) -> dict[str, Any]:
    """The only rule inputs, with the defaults for a missing model or profile."""
    model = context.get("model_meta") or {}
    profile = context.get("customer_profile") or {}
    threshold = model.get("threshold")
    return {
        "prediction": {
            "value": float(prediction.predicted_value),
            "confidence": float(prediction.confidence),
        },
        "customer": {"is_vip": bool(profile.get("is_vip", False))},
        "model": {"threshold": float(DEFAULT_THRESHOLD if threshold is None else threshold)},
    }


def _test_inputs(given: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    inputs = {root: dict(fields) for root, fields in DEFAULT_INPUTS.items()}
    for root, fields in given.items():
        unknown = set(fields) - set(inputs.get(root, {}))
        if root not in inputs or unknown:
            raise RuleError(f"test input names unknown fields: {root} {sorted(unknown)}")
        inputs[root].update({k: _float(v) for k, v in fields.items()})
    return inputs


def _run(rule: CompiledRule, inputs: Mapping[str, Any]) -> bool:
    result = rule.program.execute({**inputs, "params": rule.spec.params})
    if not isinstance(result, bool):
        raise TypeError(f"the condition gave {type(result).__name__}, not bool")
    return result


def compile_rule(spec: RuleVersion) -> CompiledRule:
    name = f"{spec.rule_id} v{spec.version}"
    try:
        program = cel.compile(spec.when)
    except ValueError as exc:
        raise RuleError(f"{name}: {exc}") from exc
    unknown = set(program.variables()) - ROOTS
    if unknown:
        raise RuleError(f"{name}: unknown inputs {sorted(unknown)}")
    if {t.fires for t in spec.tests} != {True, False}:
        raise RuleError(f"{name}: needs a test where it fires and one where it doesn't")
    rule = CompiledRule(spec, program)
    for number, test in enumerate(spec.tests, start=1):
        try:
            fired = _run(rule, _test_inputs(test.input))
        except RuleError:
            raise
        except Exception as exc:
            raise RuleError(f"{name}: test {number}: {type(exc).__name__}: {exc}") from exc
        if fired is not test.fires:
            raise RuleError(f"{name}: test {number} expected fires={test.fires}")
    return rule


def load_ruleset(spec: RulesetSpec) -> Ruleset:
    return Ruleset(spec.number, tuple(compile_rule(r) for r in spec.rules))


@cache
def packaged_ruleset(number: int) -> Ruleset:
    text = (RULESETS / f"{number}.json").read_text(encoding="utf-8")
    return load_ruleset(RulesetSpec.model_validate_json(text))


class LiveRuleset:
    """The ruleset new transactions use, replaced whole and never edited."""

    def __init__(self, ruleset: Ruleset) -> None:
        self.ruleset = ruleset
        self.shadow: Ruleset | None = None
        self._loaded = {ruleset.number: ruleset}

    def _load(self, spec: RulesetSpec) -> Ruleset:
        ruleset = self._loaded.get(spec.number) or load_ruleset(spec)
        self._loaded[spec.number] = ruleset
        return ruleset

    def swap_to(self, spec: RulesetSpec) -> bool:
        """Compile and test the spec, then swap it in; False if it is already live."""
        if spec.number == self.ruleset.number:
            return False
        self.ruleset = self._load(spec)
        return True

    def set_shadow(self, spec: RulesetSpec | None) -> None:
        self.shadow = None if spec is None else self._load(spec)

    def get(self, number: int | None) -> Ruleset:
        """A ruleset loaded earlier, so a retry keeps the one it started with."""
        return self._loaded.get(number, self.ruleset) if number is not None else self.ruleset


live = LiveRuleset(packaged_ruleset(PACKAGED_RULESET))


def current_ruleset() -> Ruleset:
    return live.ruleset


def evaluate(ruleset: Ruleset, inputs: dict[str, Any]) -> Evaluation:
    results: list[RuleResult] = []
    outcomes: list[RuleOutcome] = []
    for rule in ruleset.rules:
        spec, error = rule.spec, None
        try:
            fired = _run(rule, inputs)
        except Exception as exc:
            # A rule that can't decide sends the case to a person.
            fired, error = True, f"{type(exc).__name__}: {exc}"[:500]
        outcomes.append(
            RuleOutcome(
                rule_id=spec.rule_id,
                version=spec.version,
                fired=fired,
                severity=spec.severity,
                error=error,
            )
        )
        details: dict[str, Any] = {"version": spec.version, "reason": spec.reason}
        if spec.params:
            details["params"] = spec.params
        if error:
            details["error"] = error
        results.append(
            RuleResult(
                rule_name=spec.rule_id, passed=not fired, severity=spec.severity, details=details
            )
        )
    return Evaluation(results, RuleTrace(ruleset=ruleset.number, rules=outcomes, inputs=inputs))
