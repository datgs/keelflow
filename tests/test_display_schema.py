"""Display config validation tests — spec/09 positive + negative cases.

Positive: an AI-sized realistic config validates and round-trips.
Negative: every closed-schema violation fails at load with a
machine-actionable error (file, key path, expectation).
"""
from __future__ import annotations

import pytest
import yaml
from pydantic import BaseModel

from keelflow.compiler.display_schema import (
    DisplayConfigError,
    load_display_file,
    validate_display_config,
)
from keelflow.engine.registry import InMemoryRegistry
from keelflow.sdk.specs import JobTypeSpec, StateMachineDefinition, TransitionSpec


class _P(BaseModel):
    pass


class _H:
    pass


def _registry() -> InMemoryRegistry:
    reg = InMemoryRegistry()
    reg.register_job_type(JobTypeSpec(
        type="inv.post_ledger@v1", input_schema=_P, handler=_H))
    reg.register_state_machine(StateMachineDefinition(
        name="invoice@v1", entity="invoice",
        states=("draft", "posted"),
        transitions=(TransitionSpec("draft", "posted", "post"),),
        initial="draft"))
    return reg


REALISTIC = {
    "input": {
        "hide": ["internal_notes"],
        "pinned": ["amount"],
        "entries": {
            "amount": {
                "type": "currency", "label": "Invoice amount",
                "params": {"currency": "USD"}, "pinned": True},
            "due_at": {"type": "datetime", "params": {"format": "date"}},
            "side": {"type": "badge",
                     "params": {"tones": {"debit": "info",
                                          "credit": "success"},
                                "tone": "neutral"}},
            "gl_lines": {
                "type": "table",
                "params": {"columns": [
                    {"key": "account", "label": "Account", "type": "text"},
                    {"key": "amount", "type": "currency",
                     "params": {"currency": "USD"}},
                ]}},
        },
    },
    "output": {
        "entries": {"journal_ref": {"type": "code", "pinned": True}},
    },
}


def test_realistic_job_config_validates():
    out = validate_display_config("x.yaml", REALISTIC, kind="job")
    assert out is REALISTIC  # pure validation, no normalization


def test_entity_config_validates():
    cfg = {"metadata": {"entries": {
        "outstanding": {"type": "currency", "params": {"currency": "USD"}}}}}
    validate_display_config("invoice.yaml", cfg, kind="entity")


@pytest.mark.parametrize("cfg,kind,fragment", [
    # unknown top-level section
    ({"bogus": {}}, "job", "unknown sections"),
    ({"input": {}}, "entity", "unknown sections"),
    # unknown section key
    ({"input": {"bogus": []}}, "job", "unknown keys"),
    # unknown entry key
    ({"input": {"entries": {"x": {"bogus": 1}}}}, "job", "unknown keys"),
    # unknown type
    ({"input": {"entries": {"x": {"type": "chart"}}}}, "job",
     "unknown type 'chart'"),
    # params for wrong type
    ({"input": {"entries": {"x": {"type": "text",
                                  "params": {"currency": "USD"}}}}},
     "job", "no param 'currency'"),
    # currency missing required param
    ({"input": {"entries": {"x": {"type": "currency"}}}}, "job",
     "requires params.currency"),
    # params without type
    ({"input": {"entries": {"x": {"params": {}}}}}, "job",
     "params without type"),
    # bad tone
    ({"input": {"entries": {"x": {"type": "badge",
                                  "params": {"tone": "purple"}}}}},
     "job", "tone must be one of"),
    # bad tones values
    ({"input": {"entries": {"x": {"type": "badge",
                                  "params": {"tones": {"a": "purple"}}}}}},
     "job", "tones values must be in"),
    # bad datetime format
    ({"input": {"entries": {"x": {"type": "datetime",
                                  "params": {"format": "unix"}}}}},
     "job", "format must be one of"),
    # table without columns
    ({"input": {"entries": {"x": {"type": "table", "params": {}}}}},
     "job", "requires params.columns"),
    # table column with nested type
    ({"input": {"entries": {"x": {"type": "table", "params": {"columns": [
        {"key": "a", "type": "table"}]}}}}},
     "job", "must be a scalar type"),
    # table column unknown key
    ({"input": {"entries": {"x": {"type": "table", "params": {"columns": [
        {"key": "a", "bogus": 1}]}}}}},
     "job", "unknown keys"),
    # hide not a list of strings
    ({"input": {"hide": "amount"}}, "job", "must be a list of strings"),
    # pinned flag not boolean
    ({"input": {"entries": {"x": {"pinned": "yes"}}}}, "job",
     "pinned must be a boolean"),
    # non-scalar item_type
    ({"input": {"entries": {"x": {"type": "list",
                                  "params": {"item_type": "table"}}}}},
     "job", "must be a scalar type"),
])
def test_negative_cases(cfg, kind, fragment):
    try:
        validate_display_config("test.yaml", cfg, kind=kind)
    except DisplayConfigError as exc:
        assert fragment in str(exc), f"{fragment!r} not in {exc}"
        assert "test.yaml" in str(exc)  # file attribution
    else:
        pytest.fail("expected DisplayConfigError")


def test_load_display_file_job(tmp_path):
    f = tmp_path / "inv.post_ledger@v1.yaml"
    f.write_text(yaml.safe_dump(REALISTIC))
    subject, cfg = load_display_file(f, _registry())
    assert subject == "inv.post_ledger@v1"
    assert cfg["input"]["entries"]["amount"]["type"] == "currency"


def test_load_display_file_entity(tmp_path):
    f = tmp_path / "invoice.yaml"
    f.write_text(yaml.safe_dump({"metadata": {"entries": {}}}))
    subject, _cfg = load_display_file(f, _registry())
    assert subject == "invoice"


def test_load_display_file_unknown_job_type_fails(tmp_path):
    f = tmp_path / "nope.missing@v1.yaml"
    f.write_text(yaml.safe_dump({"input": {}}))
    with pytest.raises(DisplayConfigError) as exc:
        load_display_file(f, _registry())
    assert "unregistered job type" in str(exc.value)


def test_load_display_file_unknown_entity_fails(tmp_path):
    f = tmp_path / "customer.yaml"
    f.write_text(yaml.safe_dump({"metadata": {}}))
    with pytest.raises(DisplayConfigError) as exc:
        load_display_file(f, _registry())
    assert "no registered state machine owns it" in str(exc.value)
