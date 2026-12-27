"""Private experiment records, independent of the disposable Spark report cache."""
import json
import logging
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import duckdb

from emrscope.analyze import DB_NAME
from emrscope.api.source import stage_frames
from emrscope.config import emrscope_home
from emrscope.parse.loader import open_db
from emrscope.redact import redact_text
from emrscope.results import run_dir

_ID = re.compile(r"[0-9a-f]{32}")
_FIELDS = """id account run_key stage_id repo branch tag base build_sha digest checksum region
    run comparison url submitted analysed_at platform model usage diagnosis rationale risk local_experiment
    diff path parents build_progress review assessment status created_at updated_at events legacy
    baseline_metrics baseline_stage jar_paths launch_approval scope stage_ids paths recommendations coverage
    baseline_stages""".split()
_RECEIPT = "id account run_key stage_id repo branch tag build_sha digest checksum region run comparison url".split()
_STAGE_METRICS = """stage_id attempt duration_ms tasks failed_tasks median_task_ms max_task_ms input_bytes
    output_bytes shuffle_read_bytes shuffle_write_bytes memory_spill_bytes disk_spill_bytes gc_ratio cpu_efficiency""".split()


def _directory(account: str, key: str) -> Path:
    if not re.fullmatch(r"\d{12}", account):
        raise ValueError("Invalid experiment account.")
    root = emrscope_home() / "experiments" / account
    directory = run_dir(key, root)
    if not directory or root.is_symlink() or (root / key).is_symlink():
        raise ValueError("Invalid experiment directory.")
    return directory


def _read(path: Path, account: str, key: str, trial_id: str) -> dict | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError):
        logging.warning("Unreadable experiment record %s", trial_id)
        return None
    if (not isinstance(data, dict) or data.get("account") != account or data.get("run_key") != key
            or data.get("id") != trial_id or not isinstance(data.get("stage_id"), int)
            or not isinstance(data.get("digest"), str)):
        return None
    return data


def save(trial: dict, status: str | None = None, *, event: str | None = None) -> None:
    directory = _directory(trial["account"], trial["run_key"])
    if not _ID.fullmatch(trial["id"]):
        raise ValueError("Invalid experiment ID.")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    now = datetime.now(timezone.utc).isoformat()
    trial.setdefault("created_at", now)
    trial["updated_at"] = now
    if status and status != trial.get("status"):
        event = status
        trial["status"] = status
    if event:
        trial.setdefault("events", []).append({"at": now, "status": event})
    data = {k: trial[k] for k in _FIELDS if k in trial}
    for field in ("diagnosis", "rationale", "risk"):
        if field in data:
            data[field] = redact_text(data[field])
    with tempfile.NamedTemporaryFile("w", dir=directory, delete=False) as f:
        tmp = Path(f.name)
        try:
            json.dump({"version": 1, **data}, f, allow_nan=False)
            f.flush()
            tmp.replace(directory / f"{trial['id']}.json")
        finally:
            tmp.unlink(missing_ok=True)


def get(root: Path, account: str, key: str, trial_id: str) -> dict | None:
    if not _ID.fullmatch(trial_id):
        return None
    path = _directory(account, key) / f"{trial_id}.json"
    if path.exists():
        data = _read(path, account, key, trial_id)
        return {k: data[k] for k in _FIELDS if k in data} if data and data.get("version") == 1 else None
    cache = run_dir(key, root)
    if not cache:
        return None
    receipt = cache / f"experiment-{trial_id}.json"
    data = _read(receipt, account, key, trial_id)
    if not data:
        return None
    trial = {k: data[k] for k in _RECEIPT if k in data}
    trial.update(legacy=True, submitted=True, created_at=datetime.fromtimestamp(
        receipt.stat().st_mtime, timezone.utc).isoformat())
    save(trial, "published" if trial.get("url") else (trial.get("comparison") or {}).get("status", "unconfirmed"))
    return trial


def records(root: Path, account: str, key: str | None = None) -> list[dict]:
    base = _directory(account, key or "index").parent
    keys = {key} if key else {p.parent.name for p in base.glob("*/*.json")}
    if not key:
        keys.update(p.parent.name for p in root.glob("*/experiment-*.json"))
    rows = []
    for baseline in keys:
        if not run_dir(baseline, base) or (base / baseline).is_symlink():
            continue
        ids = {p.stem for p in (base / baseline).glob("*.json")}
        cache = run_dir(baseline, root)
        if cache:
            ids.update(p.stem.removeprefix("experiment-") for p in cache.glob("experiment-*.json"))
        for trial_id in ids:
            if trial := get(root, account, baseline, trial_id):
                rows.append(trial)
    return sorted(rows, key=lambda r: r["created_at"], reverse=True)


def delete(root: Path, trial: dict) -> None:
    key, trial_id = trial["run_key"], trial["id"]
    cache = run_dir(key, root)
    if cache:
        receipt = cache / f"experiment-{trial_id}.json"
        if _read(receipt, trial["account"], key, trial_id):
            receipt.unlink()
    (_directory(trial["account"], key) / f"{trial_id}.json").unlink()


def evidence(trial: dict) -> dict:
    comparison = trial.get("comparison") or {}
    review = trial.get("review") or {}
    result = {k: comparison[k] for k in ("status", "states", "baseline_s", "candidate_s",
                                        "metrics", "analysis", "stage_impact", "cost_estimate") if k in comparison}
    if comparison.get("additional_impacts"):
        result["other_stages"] = [
            {"stage": impact["source_stage"], "confidence": impact["confidence"],
             "before_ms": impact.get("baseline", {}).get("duration_ms"),
             "after_ms": impact.get("metrics", {}).get("duration_ms")}
            for impact in comparison["additional_impacts"]]
    return {"stage": trial["stage_id"], "stages": trial.get("stage_ids"), "scope": trial.get("scope", "stage"),
            "state": trial.get("status"),
            "rationale": redact_text(trial.get("rationale", ""))[:800],
            "diff": trial.get("diff", "")[:2200],
            "validation": {k: review[k] for k in ("inputs_verified", "outputs_verified", "outcome",
                                                    "baseline_cost", "candidate_cost") if k in review},
            "result": result}


def impact(root: Path, trial: dict, reports: list) -> dict:
    baseline = trial.get("baseline_stage")
    if not baseline or not reports[1]:
        return {"confidence": "unavailable", "reason": "Missing baseline signature or candidate Spark report."}
    paired = not trial["run"].get("historical")
    if paired:
        if not reports[0]:
            return {"confidence": "unavailable", "reason": "Paired baseline report not available."}
        matched = match_stage(root, baseline, reports[0])
        if "metrics" not in matched:
            return matched
        baseline = snapshot(root, reports[0], matched["metrics"]["stage_id"])
    candidate = match_stage(root, baseline, reports[1])
    if paired and matched["confidence"] != "high" and candidate["confidence"] == "high":
        candidate.update(confidence="possible", reason="The paired baseline stage match is tentative.")
    return {"baseline": baseline["metrics"], "source": baseline["frames"][0][0],
            "method": baseline["frames"][0][1], "action": baseline["action"], **candidate}


def _signature(stage: dict) -> dict | None:
    frames = stage.get("app_frames") or stage_frames(None, stage.get("name"))
    if not frames:
        return None
    action = re.match(r"(\w+) at ", stage.get("name") or "")
    return {"frames": [[f["file"], f.get("method"), f.get("class"), f.get("line")] for f in frames[:4]],
            "action": action[1] if action else None,
            "shuffle": [bool(stage.get(k)) for k in ("shuffle_read_bytes", "shuffle_write_bytes")]}


def stage_operators(root: Path, key: str, ids: list[int]) -> dict:
    directory = run_dir(key, root)
    if not ids or not directory or not (directory / DB_NAME).is_file():
        return {}
    try:
        with open_db(directory / DB_NAME) as con:
            rows = con.execute("""
                select stage_id, attempt_id, list(distinct node_name order by node_name)
                from stage_sql join sql_plan_nodes using(execution_id)
                where list_contains(?, stage_id) and node_name in
                    ('Exchange','Union','Sort','SortMergeJoin','BroadcastHashJoin','Window','HashAggregate')
                group by stage_id, attempt_id""", [ids]).fetchall()
            return {(stage, attempt): ops for stage, attempt, ops in rows}
    except duckdb.Error:
        logging.info("SQL operator evidence unavailable for %s", key)
        return {}


def snapshot(root: Path, report: dict, stage_id: int) -> dict | None:
    stages = (report.get("summaries") or {}).get("stages", [])
    stage = next((s for s in stages if s["stage_id"] == stage_id), None)
    if not stage or not (signature := _signature(stage)):
        return None
    operators = stage_operators(root, report["run_key"], [stage_id])
    return {**signature, "operators": operators.get((stage_id, stage.get("attempt")), []),
            "metrics": {k: stage[k] for k in _STAGE_METRICS if k in stage}}


def match_stage(root: Path, reference: dict, report: dict) -> dict:
    """Match a source operation, not the scheduler's stage number or the desired outcome."""
    summaries = report.get("summaries") or {}
    if summaries.get("stages_truncated"):
        return {"confidence": "unavailable", "reason": "Stage list truncated; uniqueness is unknown."}
    matches = []
    top = reference["frames"][0]
    for stage in summaries.get("stages", []):
        signature = _signature(stage)
        if not signature or signature["action"] != reference["action"]:
            continue
        other = signature["frames"][0]
        if top[:3] != other[:3] or (not top[1] and top[3] != other[3]):
            continue
        if reference["shuffle"] != signature["shuffle"]:
            continue
        matches.append((stage, signature))
    if not matches:
        return {"confidence": "unavailable", "reason": "No matching source operation and shuffle direction."}
    ops = stage_operators(root, report["run_key"], [s["stage_id"] for s, _ in matches])
    ranked = []
    for stage, signature in matches:
        stack = [f[:3] for f in signature["frames"]] == [f[:3] for f in reference["frames"]]
        sql = bool(reference["operators"]) and ops.get((stage["stage_id"], stage.get("attempt"))) == reference["operators"]
        ranked.append((int(stack) + int(sql), stage))
    best = max(score for score, _ in ranked)
    winners = [s for score, s in ranked if score == best]
    if len(winners) != 1:
        return {"confidence": "ambiguous", "reason": f"{len(winners)} stages have equally strong evidence."}
    return {"confidence": "high" if top[1] and best == 2 else "possible",
            "reason": "Source, action and shuffle direction match." +
                      (" Caller stack and SQL operator sets also match." if best == 2 else ""),
            "metrics": {k: winners[0][k] for k in _STAGE_METRICS if k in winners[0]}}
