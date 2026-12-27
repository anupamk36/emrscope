"""Test-only builder producing Spark 3.x event logs with real field names."""
from __future__ import annotations

import gzip
from dataclasses import dataclass
from pathlib import Path

import lz4.frame
import orjson
import zstandard

SQL_START = "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart"
SQL_END = "org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd"


@dataclass
class TaskSpec:
    executor_id: str = "1"
    launch_ms: int = 0
    duration_ms: int = 1000
    cpu_ms: int | None = None  # None -> 0.8 * duration_ms; -1 omits the field
    gc_ms: int = 0
    input_bytes: int = 0
    shuffle_read_bytes: int = 0
    shuffle_write_bytes: int = 0
    output_bytes: int = 0
    memory_spill: int = 0
    disk_spill: int = 0
    result_size: int = 0
    failed: bool = False
    reason: str = "Success"


class EventLogBuilder:
    def __init__(self, app_id="application_1_0001", app_name="test",
                 spark_version="3.5.1", start_ms=0):
        self.app_id = app_id
        self._events: list[dict] = [
            {"Event": "SparkListenerLogStart", "Spark Version": spark_version},
            {"Event": "SparkListenerApplicationStart", "App Name": app_name,
             "App ID": app_id, "Timestamp": start_ms, "User": "hadoop"},
        ]
        self._next_task_id = 0

    def conf(self, props: dict[str, str]):
        self._events.append({
            "Event": "SparkListenerEnvironmentUpdate",
            "Spark Properties": dict(props),
            "JVM Information": {}, "Hadoop Properties": {},
            "System Properties": {}, "Classpath Entries": {},
        })
        return self

    def executor(self, exec_id, cores, added_ms, removed_ms=None, reason=None):
        self._events.append({
            "Event": "SparkListenerExecutorAdded", "Timestamp": added_ms,
            "Executor ID": exec_id,
            "Executor Info": {"Host": f"host-{exec_id}", "Total Cores": cores},
        })
        if removed_ms is not None:
            ev = {"Event": "SparkListenerExecutorRemoved", "Timestamp": removed_ms,
                  "Executor ID": exec_id}
            if reason is not None:
                ev["Removed Reason"] = reason
            self._events.append(ev)
        return self

    def stage(self, stage_id, tasks, name="stage", attempt=0, failure_reason=None,
              details="", sql_id=None):
        info = {"Stage ID": stage_id, "Stage Attempt ID": attempt, "Stage Name": name,
                "Number of Tasks": len(tasks), "RDD Info": [], "Parent IDs": [],
                "Details": details, "Accumulables": []}
        launches = [t.launch_ms for t in tasks]
        finishes = [t.launch_ms + t.duration_ms for t in tasks]
        sub = min(launches) if tasks else 0
        comp = max(finishes) if tasks else 0
        self._events.append({"Event": "SparkListenerStageSubmitted",
                             "Stage Info": {**info, "Submission Time": sub},
                             "Properties": {} if sql_id is None else
                             {"spark.sql.execution.id": str(sql_id)}})
        for idx, t in enumerate(tasks):
            tid = self._next_task_id
            self._next_task_id += 1
            ti = {"Task ID": tid, "Index": idx, "Attempt": 0,
                  "Launch Time": t.launch_ms, "Executor ID": t.executor_id,
                  "Host": f"host-{t.executor_id}", "Locality": "PROCESS_LOCAL",
                  "Speculative": False, "Getting Result Time": 0}
            self._events.append({
                "Event": "SparkListenerTaskStart", "Stage ID": stage_id,
                "Stage Attempt ID": attempt,
                "Task Info": {**ti, "Finish Time": 0, "Failed": False, "Killed": False}})
            metrics = {
                "Executor Run Time": t.duration_ms,
                "JVM GC Time": t.gc_ms,
                "Result Size": t.result_size,
                "Memory Bytes Spilled": t.memory_spill,
                "Disk Bytes Spilled": t.disk_spill,
                "Peak Execution Memory": 0,
                "Input Metrics": {"Bytes Read": t.input_bytes},
                "Output Metrics": {"Bytes Written": t.output_bytes},
                "Shuffle Read Metrics": {"Remote Bytes Read": t.shuffle_read_bytes,
                                         "Local Bytes Read": 0, "Fetch Wait Time": 0},
                "Shuffle Write Metrics": {"Shuffle Bytes Written": t.shuffle_write_bytes},
            }
            if t.cpu_ms != -1:
                cpu_ms = 0.8 * t.duration_ms if t.cpu_ms is None else t.cpu_ms
                metrics["Executor CPU Time"] = int(cpu_ms * 1_000_000)
            reason = t.reason
            if t.failed and reason == "Success":
                reason = "ExceptionFailure"
            self._events.append({
                "Event": "SparkListenerTaskEnd", "Stage ID": stage_id,
                "Stage Attempt ID": attempt, "Task Type": "ResultTask",
                "Task End Reason": {"Reason": reason},
                "Task Info": {**ti, "Finish Time": t.launch_ms + t.duration_ms,
                              "Failed": t.failed, "Killed": False},
                "Task Metrics": metrics})
        done = {**info, "Submission Time": sub, "Completion Time": comp}
        if failure_reason is not None:
            done["Failure Reason"] = failure_reason
        self._events.append({"Event": "SparkListenerStageCompleted", "Stage Info": done})
        return self

    def stage_executor_metrics(self, exec_id, stage_id, jvm_heap, jvm_offheap):
        self._events.append({
            "Event": "SparkListenerStageExecutorMetrics", "Executor ID": exec_id,
            "Stage ID": stage_id, "Stage Attempt ID": 0,
            "Executor Metrics": {"JVMHeapMemory": jvm_heap,
                                 "JVMOffHeapMemory": jvm_offheap}})
        return self

    def sql(self, execution_id, nodes, start_ms, end_ms, description="q"):
        children = [{"nodeName": n, "simpleString": s, "children": [], "metadata": {},
                     "metrics": []} for n, s in nodes]
        root = children[0] if children else {"nodeName": "", "simpleString": "",
                                             "children": [], "metadata": {}, "metrics": []}
        root = {**root, "children": children[1:]}
        self._events.append({
            "Event": SQL_START, "executionId": execution_id,
            "description": description, "details": "",
            "physicalPlanDescription": "\n".join(s for _, s in nodes),
            "sparkPlanInfo": root, "time": start_ms})
        self._events.append({"Event": SQL_END, "executionId": execution_id,
                             "time": end_ms})
        return self

    def job(self, job_id, stage_ids, submit_ms, end_ms, succeeded=True):
        self._events.append({"Event": "SparkListenerJobStart", "Job ID": job_id,
                             "Submission Time": submit_ms, "Stage IDs": list(stage_ids),
                             "Stage Infos": [], "Properties": {}})
        self._events.append({
            "Event": "SparkListenerJobEnd", "Job ID": job_id, "Completion Time": end_ms,
            "Job Result": {"Result": "JobSucceeded" if succeeded else "JobFailed"}})
        return self

    def raw(self, event):
        self._events.append(event)
        return self

    def end(self, end_ms):
        self._events.append({"Event": "SparkListenerApplicationEnd", "Timestamp": end_ms})
        return self

    def events(self):
        return list(self._events)

    @staticmethod
    def _suffix(compression):
        return {"none": "", "gz": ".gz", "zstd": ".zstd", "lz4": ".lz4"}[compression]

    @staticmethod
    def _dump(path: Path, events: list[dict], compression: str):
        data = b"".join(orjson.dumps(e) + b"\n" for e in events)
        if compression == "gz":
            data = gzip.compress(data)
        elif compression == "zstd":
            data = zstandard.ZstdCompressor().compress(data)
        elif compression == "lz4":
            data = lz4.frame.compress(data)
        path.write_bytes(data)

    def write(self, dest: Path, compression: str = "none", rolling_chunks: int = 1) -> Path:
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        suffix = self._suffix(compression)
        if rolling_chunks <= 1:
            path = dest / f"{self.app_id}{suffix}"
            self._dump(path, self._events, compression)
            return path
        d = dest / f"eventlog_v2_{self.app_id}"
        d.mkdir(parents=True, exist_ok=True)
        evs = self._events
        n = len(evs)
        size, extra = divmod(n, rolling_chunks)
        pos = 0
        for i in range(rolling_chunks):
            take = size + (1 if i < extra else 0)
            self._dump(d / f"events_{i}_{self.app_id}{suffix}", evs[pos:pos + take],
                       compression)
            pos += take
        (d / f"appstatus_{self.app_id}").write_bytes(b"")
        return d
