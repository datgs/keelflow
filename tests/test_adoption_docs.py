"""Executable guard for the adopter documentation.

The quickstart is the canonical first-use path; if its code stops
importing or its workflow definition stops validating, the docs are
wrong regardless of how they read. Staleness here is worse than absence
(the plan's core premise).

What this proves:
- every python block in quickstart.md parses as valid Python;
- the canonical myflow module imports and its registry builds
  (definition validation is load-time behavior);
- the YAML workflow example in docs/guide.md §13 still compiles —
  the guard grammar claim in the decision guide depends on it;
- the docs referenced by llms.txt routes actually exist in the
  package directory.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
ADOPTION = ROOT / "src" / "keelflow" / "adoption"


def _python_blocks(path: Path) -> list[str]:
    return re.findall(r"```python\n(.*?)\n```", path.read_text(), re.S)


def test_quickstart_python_blocks_parse():
    blocks = _python_blocks(ADOPTION / "quickstart.md")
    assert len(blocks) >= 2, "quickstart lost its canonical scripts"
    for i, block in enumerate(blocks):
        compile(block, f"quickstart-block-{i}", "exec")


def test_quickstart_myflow_imports_and_registry_builds(tmp_path, monkeypatch):
    """Execute the module-level code of the canonical example — imports,
    payload models, handler classes, and definition validation are all
    load-time behavior; only main() needs a database."""
    block = _python_blocks(ADOPTION / "quickstart.md")[0]
    mod = tmp_path / "myflow.py"
    mod.write_text(block)
    monkeypatch.setenv("KEELFLOW_DSN", "postgresql://unused/unused")
    sys.path.insert(0, str(tmp_path))
    try:
        import importlib

        m = importlib.import_module("myflow")
        registry = m.build_registry()
    finally:
        sys.path.remove(str(tmp_path))
        sys.modules.pop("myflow", None)
    wf = registry.workflow("doc.publish@v1")
    assert [s.id for s in wf.steps] == ["extract", "review"]
    assert registry.job_type("human.review@v1").is_human
    assert registry.job_type("doc.extract@v1").retry.max_attempts == 3


def test_guide_yaml_workflow_example_still_compiles():
    """docs/guide.md §13 carries a YAML workflow example; the decision
    guide promises YAML is the validated authoring path. If the example
    drifts out of what the compiler accepts, both are wrong."""
    from keelflow.compiler.loader import load_workflow
    from keelflow.engine.registry import InMemoryRegistry

    guide = (ROOT / "docs" / "guide.md").read_text()
    blocks = re.findall(r"```yaml\n(.*?)\n```", guide, re.S)
    assert blocks, "guide lost its YAML examples"
    wf_yaml = next(b for b in blocks if "workflow:" in b)
    f = ROOT / "tests" / "_tmp_guide_wf.yaml"
    f.write_text(wf_yaml)
    try:
        # the loader cross-checks referenced job types against the
        # registry — register stubs for the example's fictional types
        # so the test validates the documented SHAPE (steps, needs,
        # guard grammar) rather than the fictional names.
        from pydantic import BaseModel

        from keelflow.sdk import JobHandler, JobResult, JobTypeSpec

        class P(BaseModel):
            pass

        class H(JobHandler):
            async def run(self, ctx, payload):
                return JobResult(status="done")

        reg = InMemoryRegistry()
        for t in ("wms.pick@v1", "wms.pack@v1", "human.qa@v1"):
            reg.register_job_type(JobTypeSpec(
                type=t, input_schema=P, handler=H,
                is_human=t.startswith("human.")))
        load_workflow(f, reg)
    finally:
        f.unlink()


def test_llms_routes_point_at_existing_files():
    llms = (ROOT / "llms.txt").read_text()
    assert (ADOPTION / "decision-guide.md").exists()
    assert (ADOPTION / "quickstart.md").exists()
    assert (ADOPTION / "reference.md").exists()
    assert (ADOPTION / "recovery.md").exists()
    for name in ("decision-guide.md", "quickstart.md", "reference.md",
                 "recovery.md"):
        assert f"adoption/{name}" in llms, (
            f"llms.txt lost its route to {name}")


def test_adoption_docs_have_no_invented_display_types():
    """The decision/reference docs mention display types. Guard the
    closed vocabulary: any type named in backticks inside a display
    context must exist in the compiler vocabulary — the exact invented-
    config failure mode this documentation exists to prevent."""
    from keelflow.compiler.display_schema import TYPES

    ref = (ADOPTION / "reference.md").read_text()
    m = re.search(r"17 types: ([^)]+)\)", ref)
    assert m, "reference lost the display type enumeration"
    listed = [t.strip() for t in m.group(1).split(",")]
    assert sorted(listed) == sorted(TYPES), (
        f"docs/validator vocabulary drift: docs={sorted(listed)} "
        f"compiler={sorted(TYPES)}")
