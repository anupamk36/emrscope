"""Local reductions. Log excerpts require separate confirmation. Storage paths of the
focused stages' SQL executions are included (approved for Copilot); code never is here."""
import math
from datetime import datetime
from pathlib import Path
from statistics import median

import duckdb

from emrscope.analyze import DB_NAME
from emrscope.api.drilldown import stage_io_paths
from emrscope.parse.loader import open_db
from emrscope.parse.logscan import PATTERNS, STREAMS, observe, safe_log_stats
from emrscope.results import list_results, load_result, run_dir
from emrscope.units import parse_memory_mb


def _settings(conf: dict) -> dict:
    out = {}
    for key in ("executor.instances", "executor.cores", "sql.shuffle.partitions",
                "dynamicAllocation.minExecutors", "dynamicAllocation.maxExecutors",
                "default.parallelism", "task.cpus"):
        value = conf.get("spark." + key, "")
        if str(value).isdecimal() and len(str(value)) <= 9:
            out[key] = int(value)
    for key in ("executor.memory", "executor.memoryOverhead", "driver.memory",
                "driver.memoryOverhead", "driver.maxResultSize"):
        if "spark." + key in conf:
            try:
                value = conf["spark." + key]
                if key == "driver.maxResultSize" and str(value).strip().isdecimal():
                    out[key + "_bytes"] = int(value)
                else:
                    out[key + "_mb"] = parse_memory_mb(value)
            except (ValueError, OverflowError):
                continue  # Redacted or unresolved values have no usable numeric equivalent.
    for key in ("dynamicAllocation.enabled", "sql.adaptive.enabled",
                "sql.adaptive.skewJoin.enabled", "speculation"):
        value = str(conf.get("spark." + key)).lower()
        if value in ("true", "false"):
            out[key] = value == "true"
    return out


def _numbers(source: dict, keys: str) -> dict:
    return {k: source[k] for k in keys.split()
            if type(source.get(k)) in (int, float) and math.isfinite(source[k])}


def _profile(report: dict) -> dict:
    out = {}
    details = report["run"].get("details", {})
    if report["run"].get("ref", {}).get("platform") == "serverless":
        for key in ("total", "billed"):
            usage = _numbers(details.get(key) or {}, "vCPUHour memoryGBHour storageGBHour")
            if usage:
                out[f"serverless_{key}"] = usage
    summaries = report.get("summaries") or {}
    health = _numbers(summaries.get("health") or {}, """
        duration_ms jobs stages tasks failed_tasks executors_peak cpu_efficiency
        slot_utilisation gc_ratio memory_spill_bytes disk_spill_bytes shuffle_read_bytes input_bytes
    """)
    if report.get("deep") and health:
        out["run_health"] = health
    return out


def _events(db: Path, focus: list[int]) -> dict:
    with open_db(db) as con:
        def rows(sql: str, params=None) -> list[dict]:
            cur = con.execute(sql, params or [])
            names = [c[0] for c in cur.description]
            return [dict(zip(names, row)) for row in cur.fetchall()]

        stages = rows("""
            with task_stats as (
            select stage_id, stage_attempt, count(*) as tasks,
                   countif(failed) as failed_tasks, countif(killed) as killed_tasks,
                   median(run_ms) as median_ms, quantile_disc(run_ms, .95) as p95_ms,
                   max(run_ms) as max_ms, max(peak_exec_mem) as peak_task_execution_bytes,
                   sum(cpu_ns) / 1e6 as cpu_ms, sum(result_size) as result_bytes,
                   sum(run_ms) as task_ms, sum(gc_ms) as gc_ms,
                   sum(output_bytes) as output_bytes, max(input_bytes) as max_task_input_bytes,
                   sum(shuffle_write_bytes) as shuffle_write_bytes,
                   sum(input_bytes) as input_bytes, sum(disk_spill) as disk_spill_bytes,
                   sum(memory_spill) as memory_spill_bytes,
                   sum(shuffle_read_bytes) as shuffle_bytes,
                   sum(shuffle_fetch_wait_ms) as fetch_wait_ms
            from tasks group by stage_id, stage_attempt)
            select coalesce(s.stage_id,t.stage_id) as stage_id,
                   coalesce(s.attempt_id,t.stage_attempt) as stage_attempt,
                   s.complete_ms - s.submit_ms as elapsed_ms,
                   s.failure_reason is not null as stage_failed,
                   t.* exclude(stage_id, stage_attempt), count(*) over() as available
            from stages s full join task_stats t
              on t.stage_id = s.stage_id and t.stage_attempt = s.attempt_id
            order by list_contains(?, coalesce(s.stage_id,t.stage_id)) desc,
                     stage_failed desc, failed_tasks desc nulls last,
                     elapsed_ms desc nulls last, task_ms desc nulls last, stage_id, stage_attempt
            limit 250""", [focus])
        out = {"stage_attempt_count": stages[0]["available"] if stages else 0}
        for stage in stages:
            del stage["available"]
        out["top_stage_attempts"] = stages[:20]
        if len(stages) > 20:
            columns = ["stage_id", "stage_attempt", "elapsed_ms", "tasks", "failed_tasks",
                       "median_ms", "max_ms", "task_ms", "shuffle_bytes", "disk_spill_bytes"]
            out["additional_stage_attempts"] = {
                "columns": columns, "rows": [[s[k] for k in columns] for s in stages[20:]]}
        if focus:
            out["requested_stages"] = focus
            out["stage_task_samples"] = rows("""
                select stage_id, stage_attempt, task_id, task_index,
                       try_cast(executor_id as bigint) as executor_number, failed, killed,
                       run_ms, cpu_ns / 1e6 as cpu_ms, gc_ms, input_bytes, output_bytes,
                       shuffle_read_bytes, shuffle_write_bytes, shuffle_fetch_wait_ms,
                       memory_spill, disk_spill, peak_exec_mem, result_size
                from tasks where list_contains(?, stage_id)
                qualify row_number() over (partition by stage_id order by
                        failed desc nulls last, run_ms desc nulls last, task_id) <= 8
                order by stage_id, failed desc nulls last, run_ms desc nulls last, task_id""", [focus])
        out["executor_sample"] = rows("""
            with work as (
                select executor_id, count(*) as tasks, countif(failed) as failures,
                       sum(run_ms) as task_ms, sum(gc_ms) as gc_ms, sum(cpu_ns)/1e6 as cpu_ms,
                       sum(shuffle_read_bytes) as shuffle_bytes, sum(disk_spill) as disk_spill_bytes
                from tasks group by executor_id),
            peaks as (select executor_id, max(jvm_heap_peak) as heap_peak_bytes,
                      max(jvm_offheap_peak) as offheap_peak_bytes from executor_peaks group by executor_id)
            select try_cast(executor_id as bigint) as executor_number, cores,
                   removed_ms - added_ms as lifetime_ms, removed_ms is not null as removed,
                   tasks, failures, task_ms, gc_ms, cpu_ms, shuffle_bytes, disk_spill_bytes,
                   heap_peak_bytes, offheap_peak_bytes, count(*) over() as total_executors
            from executors full join work using(executor_id) left join peaks using(executor_id)
            order by failures desc nulls last, task_ms desc nulls last, executor_number limit 16""")
        out["longest_sql_executions"] = rows("""
            select execution_id, end_ms - start_ms as elapsed_ms from sql_executions
            order by elapsed_ms desc nulls last, execution_id limit 10""")
        operators = ("SortMergeJoin", "BroadcastHashJoin", "BroadcastNestedLoopJoin",
                     "CartesianProduct", "Exchange", "HashAggregate", "Sort", "Window")
        counts = dict(con.execute(
            "select node_name, count(*) from sql_plan_nodes group by node_name").fetchall())
        out["initial_sql_operators"] = {k: counts[k] for k in operators if k in counts}
        if focus and ("stage_sql",) in con.execute("show tables").fetchall():
            out["stage_sql_executions"] = rows("""
                select stage_id, attempt_id, execution_id,
                       list(distinct node_name order by node_name) filter (where node_name is not null)
                           as initial_execution_operators
                from stage_sql left join
                  (select execution_id, node_name from sql_plan_nodes where list_contains(?, node_name))
                  using (execution_id)
                where list_contains(?, stage_id)
                group by stage_id, attempt_id, execution_id
                order by stage_id, attempt_id desc limit 20""", [list(operators), focus])
            # Infer a possible shuffle boundary, not an operator-to-stage assignment.
            # Share counts and timings only, never the plan text or partition keys.
            out["single_exchange_pairs"] = rows("""
                with linked as (
                    select * from stage_sql where execution_id in (
                        select execution_id from stage_sql where list_contains(?, stage_id))
                ), plans as (
                    select execution_id, countif(node_name = 'Union') as unions
                    from sql_plan_nodes where execution_id in (select execution_id from linked)
                    group by execution_id
                    having countif(node_name like '%Exchange%') = 1
                       and countif(node_name = 'Exchange' and contains(simple_string, 'REPARTITION_BY_COL')) = 1
                ), work as (
                    select execution_id, stage_id, attempt_id, num_tasks, submit_ms, complete_ms,
                           sum(shuffle_write_bytes) as written, sum(shuffle_read_bytes) as bytes_read,
                           count(*) = num_tasks and count(distinct task_index) = num_tasks
                               and bool_and(not failed and not killed) and failure_reason is null as clean
                    from linked join stages using(stage_id, attempt_id)
                    join tasks using(stage_id) where stage_attempt = attempt_id
                    group by execution_id, stage_id, attempt_id, num_tasks, submit_ms, complete_ms, failure_reason
                )
                select execution_id, unions, w.stage_id as writer_stage, w.attempt_id as writer_attempt,
                       w.num_tasks as writer_tasks, w.written as shuffle_bytes,
                       r.stage_id as reader_stage, r.num_tasks as reader_tasks
                from plans join work w using(execution_id) join work r using(execution_id)
                where execution_id in (select execution_id from linked group by execution_id having count(*) = 2)
                  and w.stage_id != r.stage_id and w.complete_ms <= r.submit_ms and w.clean and r.clean
                  and w.bytes_read = 0 and w.written > 0 and w.written = r.bytes_read and r.written = 0
                order by execution_id limit 3""", [focus])
        if focus:
            # Storage paths of each focused stage's SQL execution (scope: the execution).
            out["stage_io_paths"] = [{"stage_id": sid, **stage_io_paths(con, sid)}
                                     for sid in focus[:3]]
        return out


def _timeline(run: dict) -> tuple[datetime, float] | None:
    try:
        start = datetime.fromisoformat(run["started_at"])
        end = datetime.fromisoformat(run["ended_at"])
        if start.tzinfo and end.tzinfo and end > start:
            return start, (end - start).total_seconds()
    except (KeyError, ValueError, TypeError):
        return None
    return None


def _history(run: dict, root: Path) -> dict:
    current = _timeline(run)
    if not current or not run.get("name") or run["state"] not in {
            "SUCCESS", "COMPLETED", "FAILED", "CANCELLED", "CANCELED"}:
        return {}
    previous = []
    ref = run["ref"]
    for item in list_results(root):
        if (item["state"] not in {"SUCCESS", "COMPLETED"} or item["name"] != run["name"]
                or item["platform"] != ref["platform"]
                or not item["ref"].startswith(ref["container_id"] + "/")):
            continue
        old = (load_result(item["run_key"], root) or {}).get("run", {})
        timing = _timeline(old)
        if timing and timing[0] < current[0] and old["ref"] != ref:
            previous.append(timing)
    out = {"current_elapsed_s": current[1]}
    if previous:
        recent = sorted(previous, reverse=True)[:10]
        out.update(prior_successes=len(recent), prior_median_elapsed_s=median(t[1] for t in recent))
    return out


def local_context(report: dict, root: Path, key: str, *, traces: bool = False,
                  stages: list[int] | None = None) -> dict:
    run = report["run"]
    out = _history(run, root)
    out.update(_profile(report))
    platform = run.get("ref", {}).get("platform")
    if platform in ("provisioned", "serverless"):
        out["platform"] = platform
    if "deep" in report:
        out["analysis"] = "deep" if report["deep"] else "reduced"
        out["event_log_available"] = report.get("event_log") is not None
        out["rule_errors"] = len(report.get("rule_errors", []))
    if report.get("log_matches"):
        counts = {}
        for entry in report["log_matches"]:
            pattern = entry.get("pattern_id")
            if pattern in PATTERNS and type(entry.get("count")) is int:
                counts[pattern] = counts.get(pattern, 0) + entry["count"]
        out["driver_pattern_counts"] = counts
    settings = _settings(report.get("effective_conf", {}))
    if settings:
        out["spark_settings"] = settings
    logs = run.get("details", {}).get("container_logs")
    if run.get("state_reason"):
        reason: dict = {}
        observe(reason, run["state_reason"])
        if reason:
            out["emr_diagnostics"] = safe_log_stats(reason)
    drivers = run.get("details", {}).get("driver_streams")
    if traces:
        excerpts = {}
        for source, streams in (("driver", drivers or {}), ("container", (logs or {}).get("streams", {}))):
            for name, stats in streams.items():
                if name in STREAMS and stats.get("stack_excerpts"):
                    excerpts[f"{source}.{name}"] = [
                        text[-6000:] for text in stats["stack_excerpts"][-3:] if isinstance(text, str)]
        if excerpts:
            out["stack_excerpts"] = excerpts
    if drivers:
        out["driver_logs"] = {k: safe_log_stats(v) for k, v in drivers.items() if k in STREAMS}
    if logs and type(logs.get("files")) is int:
        counts = logs["patterns"]
        out["container_logs"] = {"files": logs["files"], "partial": logs.get("partial") is True,
                                 "matches": {k: counts[k] for k in PATTERNS
                                             if type(counts.get(k)) is int}}
        out["container_logs"].update(_numbers(logs, "available_files failure_linked_files"))
        if logs.get("streams"):
            out["container_logs"]["streams"] = {
                k: safe_log_stats(v) for k, v in logs["streams"].items() if k in STREAMS}
    directory = run_dir(key, root)
    if report.get("deep"):
        if not directory or not (directory / DB_NAME).is_file():
            out["event_cache_unavailable"] = True
            return out
        try:
            out.update(_events(directory / DB_NAME, stages or []))
        except duckdb.Error:
            out["event_cache_unavailable"] = True
    return out
