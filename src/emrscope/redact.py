from __future__ import annotations

import re

_SECRET_KEY = re.compile(
    r"(?i)(password|passwd|secret|token|credential|access[._-]?key|private[._-]?key|api[._-]?key)"
)
_PWD_VALUE = re.compile(r"(?i)(password=)[^&;\s]*")
_TEXT_RULES = [
    (re.compile(r"(A3T|AKIA|ASIA)[A-Z0-9]{16}"), "***"),
    (re.compile(r"(?i)((?:secret|token|password)\s*[=:]\s*)\S+"), r"\1***"),
    (re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+"), "***@***"),
    (re.compile(r"Bearer \S+"), "Bearer ***"),
]


def redact_conf(conf: dict[str, str]) -> dict[str, str]:
    out = {}
    for k, v in conf.items():
        if _SECRET_KEY.search(k):
            out[k] = "***"
        else:
            out[k] = _PWD_VALUE.sub(r"\1***", v) if isinstance(v, str) else v
    return out


def redact_text(s: str) -> str:
    for rx, repl in _TEXT_RULES:
        s = rx.sub(repl, s)
    return s
