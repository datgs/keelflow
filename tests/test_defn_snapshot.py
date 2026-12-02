"""Canonical definition snapshot tests — the gate for the drift plan.

Covers, per plan validation:
- round-trip equality over the data projection for YAML-loaded and
  code-built definitions (guards, `${{ }}` input refs, needs wiring);
- byte-stability of canonicalization (same input → same bytes/hash);
- runtime objects excluded without error;
- needs ordering noise never false-positives; any semantic edit drifts.
"""
from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import BaseModel

from keelflow.compiler.loader import load_workflow
from keelflow.engine.defn_snapshot import (
    canonical_json,
    definition_hash,
    project_definition,
    roundtrip_equal,
    snapshot_definition,
)
from keelflow.engine.registry import InMemoryRegistry
from keelflow.sdk.specs import JobTypeSpec, StepSpec, WorkflowDefinition


class _P(BaseModel):
    pass


class _H:  # minimal handler-shaped object; registry only stores it
    pass


def _registry() -> InMemoryRegistry:
    reg = InMemoryRegistry()
    for t in ("post.entries@v1", "human.review@v1", "wait.vendor@v1"):
        reg.register_job_type(JobTypeSpec(type=t, input_schema=_P, handler=_H))
    return reg


def _code_built() -> WorkflowDefinition:
    return WorkflowDefinition(
        name="post.wf@v1",
        steps=(
            StepSpec(id="post", type="post.entries@v1"),
            StepSpec(
                id="review", type="human.review@v1", needs=("post",),
                input={"amount": "${{ inputs.amount }}", "note": "x"},
                if_expr="${{ inputs.amount }} > 1000",
            ),
            StepSpec(
                id="vendor", type="wait.vendor@v1",
                needs=("post", "review"),
                input={"deep": {"nested": [1, 2, {"k": "v"}]}},
            ),
        ),
        validation_grace_seconds=300.0,
    )


def _yaml_text() -> str:
    return yaml.safe_dump({
        "name": "post.wf@v1",
        "steps": [
            {"id": "post", "type": "post.entries@v1"},
            {
                "id": "review", "type": "human.review@v1",
                "needs": ["post"],
                "input": {"amount": "${{ inputs.amount }}", "note": "x"},
                "if": "${{ inputs.amount }} > 1000",
            },
            {
                "id": "vendor", "type": "wait.vendor@v1",
                "needs": ["post", "review"],
                "input": {"deep": {"nested": [1, 2, {"k": "v"}]}},
            },
        ],
    })


def test_roundtrip_code_built():
    assert roundtrip_equal(_code_built())


def test_roundtrip_yaml_loaded(tmp_path: Path):
    f = tmp_path / "wf.yaml"
    f.write_text(_yaml_text())
    defn = load_workflow(f, _registry())
    assert roundtrip_equal(defn)


def test_yaml_and_code_built_project_identically(tmp_path: Path):
    """Same authored document via both paths must project the same data."""
    f = tmp_path / "wf.yaml"
    f.write_text(_yaml_text())
    yaml_defn = load_workflow(f, _registry())
    assert project_definition(yaml_defn) == project_definition(
        WorkflowDefinition(
            name="post.wf@v1",
            steps=_code_built().steps,
        ))


def test_canonical_json_byte_stable():
    defn = _code_built()
    first = canonical_json(project_definition(defn))
    for _ in range(10):
        assert canonical_json(project_definition(defn)) == first
    assert definition_hash(defn) == definition_hash(defn)


def test_canonical_json_sorts_keys():
    data = {"z": 1, "a": {"b": 1, "a": 2}}
    out = canonical_json(data)
    assert out.index('"a"') < out.index('"z"')
    assert out == '{"a":{"a":2,"b":1},"z":1}'


def test_runtime_objects_excluded_without_error():
    async def _hook(key, inputs):
        return True

    defn = WorkflowDefinition(
        name="x.wf@v1",
        steps=(StepSpec(id="s", type="post.entries@v1"),),
        inputs_schema=_P,
        validation_hook=_hook,
    )
    projected = project_definition(defn)
    assert "inputs_schema" not in projected
    assert "validation_hook" not in projected
    assert roundtrip_equal(defn)


def test_needs_order_noise_does_not_drift():
    a = WorkflowDefinition(
        name="w@v1",
        steps=(StepSpec(id="s", type="t", needs=("b", "a")),))
    b = WorkflowDefinition(
        name="w@v1",
        steps=(StepSpec(id="s", type="t", needs=("a", "b")),))
    assert definition_hash(a) == definition_hash(b)


@pytest.mark.parametrize("mutate", ["guard", "input", "needs", "type", "grace"])
def test_semantic_edits_drift(mutate):
    base = _code_built()
    steps = list(base.steps)
    review = steps[1]
    if mutate == "guard":
        steps[1] = StepSpec(
            id=review.id, type=review.type, input=review.input,
            needs=review.needs, if_expr="${{ inputs.amount }} > 2000")
    elif mutate == "input":
        steps[1] = StepSpec(
            id=review.id, type=review.type,
            input={**review.input, "extra": 1},
            needs=review.needs, if_expr=review.if_expr)
    elif mutate == "needs":
        steps[1] = StepSpec(
            id=review.id, type=review.type, input=review.input,
            needs=(), if_expr=review.if_expr)
    elif mutate == "type":
        steps[1] = StepSpec(
            id=review.id, type="post.entries@v1", input=review.input,
            needs=review.needs, if_expr=review.if_expr)
    edited = WorkflowDefinition(
        name=base.name, steps=tuple(steps),
        validation_grace_seconds=(
            301.0 if mutate == "grace" else base.validation_grace_seconds))
    assert definition_hash(edited) != definition_hash(base)


def test_step_add_remove_drifts():
    base = _code_built()
    fewer = WorkflowDefinition(name=base.name, steps=base.steps[:2])
    assert definition_hash(fewer) != definition_hash(base)


def test_snapshot_envelope_format_version_not_hashed():
    snap = snapshot_definition(_code_built())
    assert snap["format_version"] == 1
    assert set(snap) == {"format_version", "definition"}
    # envelope metadata is outside the hash input by construction:
    # definition_hash covers project_definition only.
    assert snap["definition"] == project_definition(_code_built())
