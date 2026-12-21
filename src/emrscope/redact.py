"""Secret redaction for config values and free text (log lines, notes, error messages)."""
from __future__ import annotations

import re

# One key vocabulary for config keys and for `key=value` / `key: value` pairs in text.
# `pass` and `pwd` count only as a whole key word (db.pass, mysql_pwd, PWD) or a camelCase
# part (dbPwd), never inside a word (passthrough, bypass, compass, byPass).
_KEY = (r"(?:secret|token|password|passwd|credential|signature|authorization|"
        r"access[._-]?key|secret[._-]?key|api[._-]?key|private[._-]?key|"
        r"(?<![a-zA-Z])(?:pass|pwd)(?![a-zA-Z])|"
        r"(?-i:(?<=[a-z])(?<![Bb]y)(?:Pass|Pwd|PASS|PWD))(?![a-z]))")
_SECRET_KEY = re.compile(rf"(?i){_KEY}")
# The key (plus the rest of its identifier, e.g. fs.s3a.secret.key or
# aws_secret_access_key, and an optional closing quote), the separator, then the value:
# a quoted string, or everything up to the end of the line ("Bearer x", "my secret phrase").
#
# The match starts where the identifier starts (the lookbehind) and finds the key inside it
# once (the atomic group): the same output as matching from the key itself, without
# rescanning a long identifier from every key word in it.
_KEY_VALUE = re.compile(
    rf"""(?i)((?<![\w.-])(?>[\w.-]*?{_KEY})[\w.-]*+["']?\s*[=:]\s*)"""
    r"""("[^"\r\n]*"?|'[^'\r\n]*'?|[^\r\n]*)""")
_AWS_KEY_ID = re.compile(r"(A3T|AKIA|ASIA)[A-Z0-9]{16}")
# An address starts where a run of address characters starts, or right after the previous
# address (`a@b.c+d@e.f`); see _redact_emails. Trying every position inside a long run of
# word characters would make the plain pattern quadratic.
_EMAIL = re.compile(r"(?<![\w.+-])[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_EMAIL_AT = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
_BEARER = re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]+")
# Basic credentials are base64 (length a multiple of 4), which keeps ordinary words such
# as "basic information" out of it.
_BASIC = re.compile(r"(?i)\b(basic)\s+(?:[A-Za-z0-9+/]{4}){2,}"
                    r"(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?(?![A-Za-z0-9+/=])")


# URI userinfo, `scheme://user:password@host`. The authority ends at whitespace, a quote or a
# backtick; the host ends at the first `/`, `?` or `#` after the first `@`, and the userinfo
# runs to the last `@` before that, so a raw `@` in a password is masked too. A `/`, `?` or
# `#` before the first `@` is part of the password (AWS secret keys hold `/`), unless what
# precedes it is `host:port` (http://host:8080/a@b is a path). User and password are each at
# most USERINFO_MAX characters.
USERINFO_MAX = 2048
_URI_SCHEME = re.compile(r"(?i)[a-z][a-z0-9+.-]{0,30}://")
_AUTHORITY_END = re.compile(r"""[\s"'`]""")
_HOST_END = re.compile(r"[/?#]")
_NOT_USER = re.compile(r"[/?#\[\]]")  # a path, a query, or an IPv6 host: not a user name
_PORT = re.compile(r"[0-9]+")


def _mask_userinfo(line: str) -> str:
    """`scheme://user:password@host` with `user:password@` as `***@`, in linear time.

    Every search either starts past the region an earlier one covered or reuses its result:
    the authority end is shared by every start before it, the first `@` by every start before
    it, and the host end (with the last `@` before it) by every first `@` before it."""
    parts, last, prev = [], 0, -3
    auth_end = -1  # end of the authority run holding the current start
    first_at = -1  # first `@` at or after the current start (auth_end: there is none)
    host_end = at = -1  # where the host ends after first_at; the last `@` before it
    c = line.find("://")
    while c >= 0:
        s = c + 3
        # A scheme has no `:` or `/`: it starts after the previous `://` and the last match.
        if _URI_SCHEME.search(line, max(last, prev + 3, c - 31), s):
            if s > auth_end:
                m = _AUTHORITY_END.search(line, s)
                auth_end, first_at = (m.start() if m else len(line)), -1
            if first_at < s:
                a = line.find("@", s, auth_end)
                first_at = a if a >= 0 else auth_end
            if first_at < auth_end:
                if first_at >= host_end:
                    m = _HOST_END.search(line, first_at, auth_end)
                    host_end = m.start() if m else auth_end
                    at = line.rfind("@", first_at, host_end)
                if _is_userinfo(line, s, at):
                    parts += [line[last:s], "***@"]
                    last = at + 1
        prev = c
        c = line.find("://", max(s, last))
    return "".join(parts) + line[last:]


def _is_userinfo(line: str, s: int, at: int) -> bool:
    """line[s:at] is `user:password`, not `host:port/path` or a path."""
    if at - s > 2 * USERINFO_MAX + 1:
        return False
    colon = line.find(":", s, min(at, s + USERINFO_MAX + 1))
    if colon <= s or at - colon - 1 > USERINFO_MAX or _NOT_USER.search(line, s, colon):
        return False
    end = _HOST_END.search(line, colon + 1, at)
    return end is None or _PORT.fullmatch(line, colon + 1, end.start()) is None


def _redact_emails(s: str) -> str:
    """The same as _EMAIL_AT.sub("***@***", s), in linear time."""
    if "@" not in s:
        return s
    parts, pos, last, glued = [], 0, 0, False
    while True:
        m = (_EMAIL_AT.match(s, pos) if glued else None) or _EMAIL.search(s, pos)
        if m is None:
            break
        parts += [s[last:m.start()], "***@***"]
        last = pos = m.end()
        glued = True
    return "".join(parts) + s[last:]


def _mask_value(m: re.Match) -> str:
    value = m[2]
    quote = value[:1] if value[:1] in ("'", '"') else ""
    return f"{m[1]}{quote}***{quote}"


def _looks_secret(value: str) -> bool:
    return any(rx.search(value) for rx in (_KEY_VALUE, _AWS_KEY_ID, _BEARER, _BASIC))


def redact_conf(conf: dict[str, str]) -> dict[str, str]:
    """Mask values of secret-looking keys, and whole values that embed a secret (such as
    extraJavaOptions=-Dapi.token=T1); other values get redact_text (e.g. emails)."""
    out = {}
    for k, v in conf.items():
        if _SECRET_KEY.search(k):
            out[k] = "***"
        elif isinstance(v, str):
            out[k] = "***" if _looks_secret(v) else redact_text(v)
        else:
            out[k] = v
    return out


def redact_text(s: str) -> str:
    s = _AWS_KEY_ID.sub("***", s)
    s = _KEY_VALUE.sub(_mask_value, s)
    s = _redact_emails(s)
    s = _BEARER.sub(r"\1 ***", s)
    s = _BASIC.sub(r"\1 ***", s)
    # Last, over what the other passes left: it only removes text, so nothing they masked
    # comes back (https://u:pw@db.example.com/x becomes https://***@***/x).
    return _mask_userinfo(s) if "@" in s and "://" in s else s
