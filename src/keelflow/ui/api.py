"""JSON API endpoint handlers — thin mapping over UiContractService.

Each handler takes query params, calls the contract, returns
(jsonable-body, status). Cursor encoding is opaque base64url JSON —
clients must treat cursors as opaque tokens (they may gain fields).
"""
from __future__ import annotations

import base64
import json
from typing import Any

from ..contract.service import UiContractService
from .serialize import to_jsonable


class ApiError(ValueError):
    def __init__(self, code: str, message: str, status: int = 400):
        super().__init__(message)
        self.code = code
        self.status = status


def encode_cursor(cursor: tuple[Any, Any] | None) -> str | None:
    if cursor is None:
        return None
    ts, rid = cursor
    raw = json.dumps([ts.isoformat() if hasattr(ts, "isoformat") else str(ts),
                      str(rid)])
    return base64.urlsafe_b64encode(raw.encode()).decode()


def decode_cursor(token: str | None) -> tuple[Any, Any] | None:
    if not token:
        return None
    try:
        ts, rid = json.loads(base64.urlsafe_b64decode(token.encode()))
    except Exception as exc:  # noqa: BLE001 — opaque token, any failure is 400
        raise ApiError("bad-cursor", f"cursor is not a valid token: {exc}")
    from datetime import datetime

    try:
        return datetime.fromisoformat(ts), rid
    except ValueError as exc:
        raise ApiError("bad-cursor", f"cursor timestamp invalid: {exc}")


def _int(params: dict[str, list[str]], key: str, default: int,
         lo: int = 1, hi: int = 500) -> int:
    raw = params.get(key, [None])[0]
    if raw is None:
        return default
    try:
        v = int(raw)
    except ValueError:
        raise ApiError("bad-param", f"{key} must be an integer")
    if not lo <= v <= hi:
        raise ApiError("bad-param", f"{key} must be within {lo}..{hi}")
    return v


def _list(params: dict[str, list[str]], key: str) -> list[str] | None:
    raw = params.get(key, [None])[0]
    if not raw:
        return None
    return [p for p in raw.split(",") if p]


def error_body(code: str, message: str) -> dict[str, Any]:
    return {"error": {"code": code, "message": message}}


async def api_definitions(
    contract: UiContractService, uow, params: dict[str, list[str]]
) -> tuple[Any, int]:
    kind = params.get("kind", [None])[0]
    if kind not in (None, "workflow", "state-machine"):
        raise ApiError("bad-param", "kind must be workflow|state-machine")
    return [to_jsonable(d) for d in contract.list_definitions(kind)], 200


async def api_definition_detail(
    contract: UiContractService, uow, params, kind: str, name: str
) -> tuple[Any, int]:
    d = contract.get_definition(kind, name)
    if d is None:
        return error_body("not-found", f"{kind} {name!r} not found"), 404
    return to_jsonable(d), 200


async def api_runs(
    contract: UiContractService, uow, params: dict[str, list[str]]
) -> tuple[Any, int]:
    page = await contract.list_runs(
        uow,
        workflows=_list(params, "workflow"),
        statuses=_list(params, "status"),
        outcomes=_list(params, "outcome"),
        search=params.get("search", [None])[0],
        limit=_int(params, "limit", 50),
        cursor=decode_cursor(params.get("cursor", [None])[0]),
    )
    return {
        "items": [to_jsonable(i) for i in page["items"]],
        "next_cursor": encode_cursor(page["next_cursor"]),
    }, 200


async def api_run_detail(
    contract: UiContractService, uow, params, run_id: str
) -> tuple[Any, int]:
    d = await contract.get_run_detail(uow, run_id)
    if d is None:
        return error_body("not-found", f"run {run_id!r} not found"), 404
    return to_jsonable(d), 200


async def api_entities_search(
    contract: UiContractService, uow, params: dict[str, list[str]]
) -> tuple[Any, int]:
    hits = await contract.search_entities(
        uow,
        entity_type=params.get("type", [None])[0],
        search=params.get("q", [None])[0],
        limit=_int(params, "limit", 20, hi=100),
    )
    return hits, 200


async def api_entity_detail(
    contract: UiContractService, uow, params,
    entity_type: str, entity_id: str,
) -> tuple[Any, int]:
    d = await contract.get_entity_detail(uow, entity_type, entity_id)
    if d is None:
        return error_body(
            "not-found", f"entity {entity_type}:{entity_id} not found"), 404
    return to_jsonable(d), 200


# ── actions (POST) ───────────────────────────────────────────────
#
# No-auth console posture: the actor is whoever the deployment says the
# console operator is (CLI --actor), not a logged-in user. Actions go
# through the same engine services as any other caller — the console
# has no privileged backdoor.


async def api_resume_run(contract, uow, params, run_id: str, ctx) -> tuple[Any, int]:
    try:
        await contract.resume_run(uow, run_id, ctx)
    except KeyError as exc:
        return error_body("not-found", str(exc)), 404
    except ValueError as exc:
        return error_body("not-resumable", str(exc)), 409
    return {"ok": True, "run_id": run_id}, 200


async def api_resume_step(contract, uow, params, run_id: str, step_id: str, ctx) -> tuple[Any, int]:
    try:
        await contract.resume_step(uow, run_id, step_id, ctx)
    except KeyError as exc:
        return error_body("not-found", str(exc)), 404
    except ValueError as exc:
        return error_body("not-resumable", str(exc)), 409
    return {"ok": True, "run_id": run_id, "step_id": step_id}, 200


async def api_entity_history(
    contract, uow, params, entity_type: str, entity_id: str
) -> tuple[Any, int]:
    raw_after = params.get("after", [None])[0]
    after_id = None
    if raw_after:
        try:
            after_id = int(raw_after)
        except ValueError:
            raise ApiError("bad-param", "after must be an integer audit id")
    page = await contract.entity_history_page(
        uow, entity_type, entity_id,
        limit=_int(params, "limit", 50, hi=200), after_id=after_id)
    return page, 200
