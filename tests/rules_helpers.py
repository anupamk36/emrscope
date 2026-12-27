from __future__ import annotations

from emrscope.config import DEFAULT_THRESHOLDS
from emrscope.model import Platform, Run, RunRef
from emrscope.parse.loader import load_event_log, open_db
from emrscope.parse.reader import discover_event_log_files
from emrscope.rules.base import AnalysisContext


def ctx_from(builder, tmp_path, conf=None, log_matches=(), metrics=None, run=None):
    p = builder.write(tmp_path / "log")
    res = load_event_log(discover_event_log_files(p), tmp_path / "e.duckdb")
    db = open_db(res.db_path)
    merged = {k: v for k, v in db.execute("select key, value from env_config").fetchall()}
    merged.update(conf or {})
    run = run or Run(ref=RunRef(Platform.PROVISIONED, "j-T", "s-T"), name="t",
                     state="COMPLETED")
    return AnalysisContext(run=run, conf=merged, db=db, log_matches=list(log_matches),
                           metrics=metrics or {}, thresholds=dict(DEFAULT_THRESHOLDS))
