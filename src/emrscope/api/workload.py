"""Execution-wide Spark evidence and pinned application source for reviewed proposals."""
import re
import tarfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from emrscope.api import history, optimise
from emrscope.api.source import redact_code, stage_frames

CODE_LIMIT = 96 * 1024
_SPARK = re.compile(r"\.(?:join|groupBy|union\w*|repartition|coalesce|cache|persist|unpersist|"
                    r"collect|count|save|write|read|filter|distinct|orderBy|sql|parquet)\b")
_MAIN = re.compile(r"\b(?:def|void)\s+main\s*\(|\bextends\s+App\b")


class Opportunity(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    title: str = Field(min_length=1, max_length=180)
    evidence: str = Field(min_length=1, max_length=1500)
    impact: str = Field(min_length=1, max_length=800)
    confidence: Literal["high", "medium", "low"]
    risk: str = Field(min_length=1, max_length=800)
    stage_ids: list[int] = Field(min_length=1, max_length=6)
    paths: list[str] = Field(min_length=1, max_length=6)


class Ranking(BaseModel):
    model_config = ConfigDict(extra="forbid")
    diagnosis: str = Field(min_length=1, max_length=4000)
    recommendations: list[Opportunity] = Field(max_length=5)


class Patch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    diagnosis: str = Field(min_length=1, max_length=4000)
    rationale: str = Field(default="", max_length=3000)
    risk: str = Field(default="", max_length=1500)
    edits: list[optimise.Replacement] = Field(max_length=12)


def parse(answer: str, model: type[Ranking] | type[Patch]):
    try:
        return model.model_validate_json(answer.strip().removeprefix("```json").removesuffix("```").strip())
    except ValidationError:
        raise ValueError("Copilot returned an invalid execution proposal. No files changed.") from None


def _sources(repo: str, sha: str) -> tuple[dict[str, str], int]:
    sources, omitted, size = {}, 0, 0
    try:
        with optimise.source_archive(repo, sha) as archive:
            for item in archive:
                path = item.name.partition("/")[2]
                if not optimise.SOURCE_PATH.fullmatch(path):
                    continue
                if not item.isfile() or item.mode & 0o111 or not 0 < item.size <= 512 * 1024:
                    omitted += 1
                    continue
                size += item.size
                if size > 32 * 1024 * 1024 or path in sources:
                    raise ValueError("Application source exceeds 32 MiB or has duplicate paths.")
                data = archive.extractfile(item).read()
                try:
                    text = data.decode("utf-8-sig")
                except UnicodeDecodeError:
                    omitted += 1
                    continue
                if "\0" in text:
                    omitted += 1
                    continue
                sources[path] = text
    except tarfile.TarError:
        raise ValueError("Cannot read the pinned GitHub archive.") from None
    if not sources:
        raise ValueError("No readable Scala or Java application sources in this commit.")
    return sources, omitted


def context(report: dict, root: Path, repo: str, sha: str) -> dict:
    summaries = report.get("summaries") or {}
    stages = summaries.get("stages") or []
    if not report.get("deep") or not stages:
        raise ValueError("Re-analyse with Spark event logs before optimising the execution.")
    sources, omitted = _sources(repo, sha)
    filenames = defaultdict(list)
    for path in sources:
        filenames[Path(path).name].append(path)
    sites = defaultdict(Counter)
    groups = defaultdict(list)
    linked = {}
    for s in stages:
        frames = s.get("app_frames") or stage_frames(None, s.get("name"))
        matches = []
        for f in frames:
            paths = filenames.get(f["file"], [])
            if len(paths) == 1:
                sites[paths[0]][(f["line"] - 1) // 100] += max(s.get("duration_ms") or 0, 1)
                matches.append((paths[0], f["line"], f.get("method")))
        if matches:
            linked[s["stage_id"]] = matches[:4]
            groups[matches[0]].append(s)

    # Runtime frames, entry points and one-hop class references are hints, not a static call graph.
    entry = {p for p, text in sources.items() if _MAIN.search(text)}
    symbols = {Path(p).stem for p in sources}
    references = {p: set(re.findall(r"\b[A-Za-z_]\w*\b", sources[p])) & symbols
                  for p in set(sites) | entry}
    related = set().union(*references.values())
    windows = []
    for path, text in sources.items():
        lines = text.splitlines()
        for start in range(0, len(lines), 100):
            chunk = "\n".join(lines[start:start + 100])
            elapsed = sites[path][start // 100]
            score = (bool(elapsed or _MAIN.search(chunk)), bool(_MAIN.search(chunk)), elapsed, Path(path).stem in related,
                     min(len(_SPARK.findall(chunk)), 20), -start)
            windows.append((score, path, start))
    frames, redacted, used = [], {}, 0
    ordered = sorted(windows, reverse=True)
    # Give each linked file a chance before allocating more windows to the same utility.
    first = {}
    for window in ordered:
        if window[0][0]:
            first.setdefault(window[1], window)
    for _, path, start in [*first.values(), *(w for w in ordered if first.get(w[1]) != w)]:
        if len(frames) >= 100 or used >= CODE_LIMIT:
            break
        if path not in redacted:
            redacted[path] = redact_code(sources[path]).splitlines()
        lines = redacted[path][start:start + 100]
        code = "\n".join(lines)
        if not code.strip() or used + len(code.encode()) > CODE_LIMIT:
            continue
        used += len(code.encode())
        frames.append({"path": path, "start_line": start + 1, "end_line": start + len(lines), "code": code})
    if not frames:
        raise ValueError("No readable application excerpts fit the source budget.")

    # Rank across the whole saved summary, not just the first slow stage.
    selected = {}
    for metric in ("duration_ms", "shuffle_write_bytes", "shuffle_read_bytes", "disk_spill_bytes", "tasks"):
        for stage in sorted(stages, key=lambda s: s.get(metric) or 0, reverse=True)[:12]:
            if stage.get(metric):
                selected[stage["stage_id"]] = stage
    jobs = sorted(summaries.get("jobs", []), key=lambda j: j.get("duration_ms") or 0, reverse=True)[:15]
    by_id = {s["stage_id"]: s for s in stages}
    longest_jobs = []
    for job in jobs:
        work = [by_id[sid] for sid in job.get("stage_ids", []) if sid in by_id]
        slowest = sorted(work, key=lambda s: s.get("duration_ms") or 0, reverse=True)[:3]
        for stage in slowest:
            selected[stage["stage_id"]] = stage
        longest_jobs.append({"job_id": job["job_id"], "elapsed_ms": job.get("duration_ms"),
                             "stage_count": job.get("stage_count"), "tasks": job.get("tasks"),
                             "slowest_stages": [s["stage_id"] for s in slowest]})
    repeated = []
    for (path, line, method), work in sorted(groups.items(), key=lambda g: -len(g[1]))[:20]:
        if len(work) < 2:
            break
        repeated.append({"path": path, "line": line, "method": method, "stages": len(work),
                         "jobs": len({s["job_id"] for s in work if s.get("job_id") is not None}),
                         "summed_stage_ms": sum(s.get("duration_ms") or 0 for s in work),
                         "examples": [s["stage_id"] for s in work[:3]]})
        for stage in work[:3]:
            selected[stage["stage_id"]] = stage
    operators = history.stage_operators(root, report["run_key"], list(selected))
    metrics = ("stage_id", "attempt", "job_id", "duration_ms", "tasks", "median_task_ms", "input_bytes",
               "output_bytes", "shuffle_read_bytes", "shuffle_write_bytes", "disk_spill_bytes", "cpu_efficiency")
    hotspots = [{**{k: s.get(k) for k in metrics}, "calls": linked.get(sid, []),
                 "initial_sql_operators": operators.get((sid, s.get("attempt")), [])}
                for sid, s in selected.items()]
    return {"coverage": {"indexed_files": len(sources), "omitted_files": omitted,
                         "shared_files": len({f["path"] for f in frames}), "shared_bytes": used,
                         "stages": len(stages), "linked_stages": len(linked),
                         "stages_truncated": bool(summaries.get("stages_truncated"))},
            "hotspots": hotspots, "longest_jobs": longest_jobs, "repeated_sites": repeated, "frames": frames,
            "entry_points": sorted(entry)[:20],
            "possible_dependencies": {p: sorted(refs - {Path(p).stem})[:20] for p, refs in
                                      sorted(references.items())[:40] if refs - {Path(p).stem}}}
