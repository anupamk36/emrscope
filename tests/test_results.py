import json
from datetime import datetime, timezone

from emrscope.analyze import AnalysisResult, analyze
from emrscope.config import Config
from emrscope.model import Platform, Run, RunRef
from emrscope.results import list_results, load_result, save_result
from emrscope.rules.base import Finding, Severity

REF = RunRef(Platform.PROVISIONED, "j-ABC", "s-XYZ")


def make_result(ref=REF, severities=(Severity.CRITICAL, Severity.WARNING, Severity.WARNING)):
    findings = [Finding(rule_id=f"R{i}", category="resource", severity=s, title="t",
                        detail="d", recommendation="r",
                        config_changes={"spark.executor.cores": str(i)})
                for i, s in enumerate(severities)]
    run = Run(ref=ref, name="producer", state="COMPLETED")
    return AnalysisResult(run=run, findings=findings, log_matches=[], deep=False,
                          event_log=None, notes=[], rule_errors=[], unsupported_reason=None,
                          effective_conf={})


class NoLogCollector:
    def describe(self, ref):
        return Run(ref=ref, name="producer", state="COMPLETED")

    def download_event_log(self, run, dest, **kw):
        return None

    def download_driver_logs(self, run, dest):
        return []

    def metrics(self, run):
        return {}


def test_save_and_load_roundtrip(tmp_path):
    cache_dir = tmp_path / REF.key
    cache_dir.mkdir()
    path = save_result(make_result(), cache_dir)
    assert path == cache_dir / "result.json"
    assert [p.name for p in cache_dir.iterdir()] == ["result.json"]  # no tmp left behind
    data = load_result(REF.key, tmp_path)
    assert data["run_key"] == REF.key
    assert datetime.fromisoformat(data["analysed_at"]).tzinfo == timezone.utc
    assert data["run"]["name"] == "producer" and len(data["findings"]) == 3
    # the most severe finding (R0, critical) wins the config-change conflict
    assert data["config_changes"] == {"spark.executor.cores": "0"}


def test_analyze_saves_result(tmp_path):
    cache_dir = tmp_path / REF.key
    analyze(REF, NoLogCollector(), Config(), cache_dir)
    data = json.loads((cache_dir / "result.json").read_text())
    assert data["run_key"] == REF.key and data["deep"] is False


def test_list_results_summaries_sorted_and_corrupt_skipped(tmp_path):
    older = RunRef(Platform.SERVERLESS, "00app", "00old")
    newer = RunRef(Platform.PROVISIONED, "j-NEW", "s-1")
    tie = RunRef(Platform.PROVISIONED, "j-AAA", "s-1")
    for ref in (older, newer, tie):
        (tmp_path / ref.key).mkdir()
        save_result(make_result(ref), tmp_path / ref.key)
    stamps = {older: "2026-12-01T00:00:00+00:00", newer: "2026-12-02T00:00:00+00:00",
              tie: "2026-12-02T00:00:00+00:00"}
    for ref, stamp in stamps.items():
        p = tmp_path / ref.key / "result.json"
        p.write_text(json.dumps({**json.loads(p.read_text()), "analysed_at": stamp}))
    (tmp_path / "corrupt").mkdir()
    (tmp_path / "corrupt" / "result.json").write_text('{"run_key": "corrupt", "run": {')
    (tmp_path / "wrongshape").mkdir()
    (tmp_path / "wrongshape" / "result.json").write_text("[1, 2]")
    (tmp_path / "nofile").mkdir()

    out = list_results(tmp_path)
    assert [r["run_key"] for r in out] == [tie.key, newer.key, older.key]
    assert out[2] == {"run_key": older.key, "ref": "00app/00old", "name": "producer",
                      "platform": "serverless", "state": "COMPLETED",
                      "analysed_at": "2026-12-01T00:00:00+00:00",
                      "counts": {"critical": 1, "warning": 2, "info": 0}}


def test_list_results_missing_root(tmp_path):
    assert list_results(tmp_path / "absent") == []


def test_load_result_rejects_unsafe_keys(tmp_path):
    root = tmp_path / "cache"
    root.mkdir()
    (tmp_path / "result.json").write_text('{"secret": true}')  # one level above the root
    for key in ("..", ".", "../cache", "a/b", "", "x y"):
        assert load_result(key, root) is None
    assert load_result("missing", root) is None
