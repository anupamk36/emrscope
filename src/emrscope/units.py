from __future__ import annotations

import re

_MULT_MB = {"k": 1 / 1024, "m": 1, "g": 1024, "t": 1024 * 1024, "p": 1024**3}
_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]?)[bB]?\s*$")


def parse_memory_mb(value: str, default_unit: str = "m") -> int:
    m = _RE.match(str(value))
    if not m:
        raise ValueError(f"Invalid memory value: {value!r}")
    unit = (m.group(2) or default_unit).lower()
    if unit not in _MULT_MB:
        raise ValueError(f"Invalid memory unit in {value!r}")
    return int(float(m.group(1)) * _MULT_MB[unit])


def fmt_bytes(n: int) -> str:
    x = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(x) < 1024 or unit == "TiB":
            return f"{int(x)} B" if unit == "B" else f"{x:.1f} {unit}"
        x /= 1024
    raise AssertionError("unreachable")


def fmt_duration(ms: int) -> str:
    s = int(ms) // 1000
    if s < 1:
        return f"{int(ms)}ms"
    h, rem = divmod(s, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h {m}m {s}s"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"
