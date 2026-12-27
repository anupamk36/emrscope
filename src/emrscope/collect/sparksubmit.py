from __future__ import annotations

import shlex
from collections.abc import Sequence

_DIRECT = {
    "--executor-memory": "spark.executor.memory",
    "--executor-cores": "spark.executor.cores",
    "--num-executors": "spark.executor.instances",
    "--driver-memory": "spark.driver.memory",
    "--driver-cores": "spark.driver.cores",
}


def _kv(s: str, out: dict[str, str]) -> None:
    k, sep, v = s.partition("=")
    if sep:
        out[k] = v


def parse_spark_submit_args(args: Sequence[str] | str) -> dict[str, str]:
    toks = shlex.split(args) if isinstance(args, str) else list(args)
    out: dict[str, str] = {}
    i = 0
    while i < len(toks):
        t = toks[i]
        if t == "--conf" and i + 1 < len(toks):
            _kv(toks[i + 1], out)
            i += 2
        elif t.startswith("--conf="):
            _kv(t[len("--conf="):], out)
            i += 1
        elif t in _DIRECT and i + 1 < len(toks):
            out[_DIRECT[t]] = toks[i + 1]
            i += 2
        else:
            i += 1
    return out
