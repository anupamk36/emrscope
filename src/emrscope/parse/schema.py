"""DuckDB DDL and matching Arrow schemas for the event-log tables."""
from __future__ import annotations

import pyarrow as pa

# (column, duckdb type, arrow type)
_I, _S, _B = ("BIGINT", pa.int64()), ("VARCHAR", pa.string()), ("BOOLEAN", pa.bool_())

_COLUMNS: dict[str, list[tuple[str, tuple]]] = {
    "app": [("app_id", _S), ("app_name", _S), ("spark_version", _S), ("user_name", _S),
            ("start_ms", _I), ("end_ms", _I)],
    "env_config": [("key", _S), ("value", _S)],
    "executors": [("executor_id", _S), ("host", _S), ("cores", _I), ("added_ms", _I),
                  ("removed_ms", _I), ("removed_reason", _S)],
    "jobs": [("job_id", _I), ("submit_ms", _I), ("end_ms", _I), ("succeeded", _B)],
    # One row per stage a job lists in SparkListenerJobStart "Stage IDs" (skipped ones too).
    "job_stages": [("job_id", _I), ("stage_id", _I)],
    "stage_sql": [("stage_id", _I), ("attempt_id", _I), ("execution_id", _I)],
    # call_stack: Stage Info "Details" (the long call site), cut to 16 KiB. Caches loaded
    # before it existed lack the column; readers fall back to the call site in the name.
    "stages": [("stage_id", _I), ("attempt_id", _I), ("name", _S), ("num_tasks", _I),
               ("submit_ms", _I), ("complete_ms", _I), ("failure_reason", _S),
               ("call_stack", _S)],
    "tasks": [("stage_id", _I), ("stage_attempt", _I), ("task_id", _I), ("task_index", _I),
              ("attempt", _I), ("executor_id", _S), ("launch_ms", _I), ("finish_ms", _I),
              ("failed", _B), ("killed", _B), ("end_reason", _S), ("run_ms", _I),
              ("cpu_ns", _I), ("gc_ms", _I), ("result_size", _I), ("input_bytes", _I),
              ("output_bytes", _I), ("shuffle_read_bytes", _I), ("shuffle_fetch_wait_ms", _I),
              ("shuffle_write_bytes", _I), ("memory_spill", _I), ("disk_spill", _I),
              ("peak_exec_mem", _I)],
    "executor_peaks": [("executor_id", _S), ("jvm_heap_peak", _I), ("jvm_offheap_peak", _I)],
    "sql_executions": [("execution_id", _I), ("description", _S), ("start_ms", _I),
                       ("end_ms", _I), ("physical_plan", _S)],
    "sql_plan_nodes": [("execution_id", _I), ("node_name", _S), ("simple_string", _S)],
}

TABLE_NAMES = list(_COLUMNS)
DDL = [
    f"CREATE TABLE {t} ({', '.join(f'{c} {ty[0]}' for c, ty in cols)})"
    for t, cols in _COLUMNS.items()
]
ARROW_SCHEMAS = {
    t: pa.schema([(c, ty[1]) for c, ty in cols]) for t, cols in _COLUMNS.items()
}
COLUMN_NAMES = {t: [c for c, _ in cols] for t, cols in _COLUMNS.items()}
