"""Local, best-effort Spark source mapping: application frames of a stage's call stack, the
deployed version of a run, and the code of the methods those frames run in.

Chat shares up to CODE_FRAMES enclosing methods with source consent. Proposals have
separate consent for MAX_FRAMES plus up to four same-file helpers and twice the byte
budget. Excerpts are redacted before sharing.
"""
from __future__ import annotations

import re
from pathlib import Path

from pygments.lexers import get_lexer_by_name
from pygments.token import Comment, Keyword, Name, String

from emrscope.config import load_config
from emrscope.redact import _KEY as _SECRET_NAME
from emrscope.redact import _mask_userinfo, redact_text

_LANGUAGES = {".scala": "scala", ".java": "java", ".kt": "kotlin", ".py": "python"}
_OPERATIONS = {
    "join", "joinWith", "crossJoin", "groupBy", "groupby", "groupByKey", "reduceByKey",
    "aggregateByKey", "combineByKey", "cogroup", "partitionBy", "repartition",
    "repartitionByRange", "repartitionAndSortWithinPartitions", "distinct", "dropDuplicates",
    "orderBy", "sort", "sortBy", "sortByKey", "rollup", "cube", "pivot", "intersect",
    "except", "subtract", "coalesce", "broadcast",
}

MAX_FRAMES = 8  # application frames kept per stage (summaries, drill-down)
CODE_FRAMES = 4  # frames whose enclosing method is sent to Copilot
MAX_METHOD_LINES = 120
MAX_CODE_BYTES = 24 * 1024

# A filename:line call site, as Spark writes it in stage names ("save at IOOperations.scala:21").
CALL_SITE = re.compile(r"(?<![\w.$-])([\w$.-]+\.(?:scala|java|kt|py)):(\d{1,9})\b")
_PY_SITE = re.compile(r"(?<![\w.$-])([\w$.-]+\.py):(\d{1,9})\b")
# A JVM frame: [classloader/][module@version/]class.method(File.scala:21)
_JVM_FRAME = re.compile(r"^\s*(?:at\s+)?(?:\S*/)?([\w$.<>]+)\.([\w$<>]+)\(([^()]*)\)\s*$")
_FILE_LINE = re.compile(r"^([\w$.-]+\.(?:scala|java|kt|py)):(\d{1,9})$")
_FRAMEWORK = ("org.apache.spark.", "org.apache.hadoop.", "scala.", "java.", "javax.", "jdk.",
              "sun.", "py4j.", "com.amazonaws.", "software.amazon.", "com.databricks.",
              "io.delta.")
_SYNTHETIC = {"anonfun", "adapted", "lzycompute", "lambda", "sp"}
_VERSION = r"\d+\.\d+\.\d+(?:-[0-9A-Za-z.]+)?"
_TRAILING_VERSION = re.compile(rf"-({_VERSION})$")


def _method(raw: str) -> str:
    """`$anonfun$processGenericData$13` -> `processGenericData`; `lambda$main$0` -> `main`."""
    parts = [p for p in raw.split("$") if p and not p.isdigit() and p not in _SYNTHETIC
             and not re.fullmatch(r"mc[A-Z]+", p)]
    return parts[-1] if parts else raw


def app_frames(call_stack: str | None) -> list[dict]:
    """Application frames of a Spark call stack, innermost first, one per (file, line), at
    most MAX_FRAMES. Framework frames and frames without file:line are dropped."""
    frames: list[dict] = []
    seen: set[tuple[str, int]] = set()
    for text in (call_stack or "").splitlines():
        jvm = _JVM_FRAME.match(text)
        if jvm:
            cls, raw, where = jvm.groups()
            site = _FILE_LINE.match(where.strip())
            if cls.startswith(_FRAMEWORK) or not site:
                continue
            frame = {"file": site[1], "line": int(site[2]), "method": _method(raw),
                     "class": cls.rstrip("$")}
        else:
            py = _PY_SITE.search(text)
            if not py:
                continue
            frame = {"file": py[1], "line": int(py[2]), "method": None, "class": None}
        key = (frame["file"], frame["line"])
        if frame["line"] > 0 and key not in seen:
            seen.add(key)
            frames.append(frame)
            if len(frames) == MAX_FRAMES:
                break
    return frames


def stage_frames(call_stack: str | None, name: str | None) -> list[dict]:
    """app_frames, or the single call site in the stage name when the stack is missing (a
    cache loaded before call stacks were kept) or has no application frame (PySpark)."""
    frames = app_frames(call_stack)
    if frames:
        return frames
    sites = CALL_SITE.findall(name or "")
    if len(sites) == 1 and int(sites[0][1]) > 0:
        return [{"file": sites[0][0], "line": int(sites[0][1]), "method": None, "class": None}]
    return []


def version_and_source(report: dict) -> tuple[str, str] | None:
    """(version, where it came from): the configured version tag, else a trailing -x.y.z of the
    Spark app name, else of the run name."""
    run = report.get("run") or {}
    tag_key = load_config().version_tag
    tag = str((run.get("tags") or {}).get(tag_key) or "").strip()
    if re.fullmatch(_VERSION, tag):
        return tag, tag_key
    for value, source in (((report.get("event_log") or {}).get("app_name"), "app_name"),
                          (run.get("name"), "run_name")):
        match = _TRAILING_VERSION.search(str(value or "").strip())
        if match:
            return match[1], source
    return None


def deployed_version(report: dict) -> str | None:
    found = version_and_source(report)
    return found[0] if found else None


def nearby_operations(text: str, suffix: str, line: int) -> list[dict]:
    # Lines as enclosing_method and GitHub's #L anchors count them (_split_lines).
    lines = _split_lines(text)
    if not 1 <= line <= len(lines):
        raise ValueError("Call site outside file")
    # Lex from the beginning so a multiline comment or string cannot start outside the window.
    lexer = get_lexer_by_name(_LANGUAGES[suffix], stripnl=False)
    candidates = []
    previous = ""
    number = 1
    for kind, token in lexer.get_tokens("".join(f"{row}\n" for row in lines[:line])):
        if number >= line - 80 and token.strip() and kind not in Comment:
            if token in ("def", "fun", "class", "object"):
                candidates.clear()
            if previous == "." and kind in Name and token in _OPERATIONS:
                candidates.append({"line": number, "operation": token})
            previous = token
        number += token.count("\n")
    return candidates[-12:]


# ---- enclosing methods ---------------------------------------------------------------
_BOUNDARY_WORDS = {"def", "fun", "class", "object", "trait", "interface", "enum"}


def _split_lines(text: str) -> list[str]:
    """Lines as pygments and GitHub's #L anchors count them: split on newlines only."""
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    return lines


class _Lexed:
    """Significant tokens (line, kind, text) plus, per line, whether it holds code and
    whether it continues an open bracket, string or comment from an earlier line."""

    def __init__(self, text: str, suffix: str):
        # Split on newlines only, as pygments and GitHub's #L anchors count lines.
        self.lines = _split_lines(text)
        n = len(self.lines)
        self.tokens: list[tuple[int, object, str]] = []
        self.code = [False] * (n + 2)
        self.cont = [False] * (n + 2)
        lexer = get_lexer_by_name(_LANGUAGES[suffix], stripnl=False)
        # Brace blocks are bodies in Scala, Java and Kotlin, but continue a line in Python.
        opening, closing = ("([{", ")]}") if suffix == ".py" else ("([", ")]")
        line, depth = 1, 0
        for kind, value in lexer.get_tokens(text):
            blank = not value.strip()
            if not blank and kind not in Comment:
                self.tokens.append((line, kind, value))
                if line <= n:
                    self.code[line] = True
                if kind not in String:
                    depth += sum(value.count(c) for c in opening)
                    depth -= sum(value.count(c) for c in closing)
                    depth = max(depth, 0)
            for i, ch in enumerate(value):
                if ch == "\n":
                    line += 1
                    if line <= n:
                        inside = not blank and i < len(value) - 1
                        self.cont[line] = inside or depth > 0

    def indent(self, line: int) -> int:
        text = self.lines[line - 1]
        return len(text) - len(text.lstrip())

    def boundaries(self, suffix: str, upto: int) -> list[int]:
        out = []
        for i, (line, kind, value) in enumerate(self.tokens):
            if line > upto:
                break
            after_dot = i > 0 and self.tokens[i - 1][2] == "."
            if (value in _BOUNDARY_WORDS and kind in Keyword and not after_dot) or (
                    suffix == ".java" and kind in Name.Function):
                out.append(i)
        return out

    def indent_end(self, start: int) -> int:
        """The last code line before the next line indented no deeper than `start`."""
        base, end = self.indent(start), start
        for line in range(start + 1, len(self.lines) + 1):
            if not self.code[line] and not self.cont[line]:
                continue  # blank or comment-only
            if not self.cont[line] and self.indent(line) <= base:
                break
            end = line
        return end

    def brace_end(self, i: int) -> int:
        depth = 0
        for line, kind, value in self.tokens[i:]:
            if kind in String:
                continue
            depth += value.count("{") - value.count("}")
            if depth <= 0:
                return line
        return len(self.lines)

    def definition_end(self, i: int, suffix: str) -> int:
        start = self.tokens[i][0]
        if suffix == ".py":
            return self.indent_end(start)
        depth = 0
        for j in range(i + 1, len(self.tokens)):
            _line, kind, value = self.tokens[j]
            if kind in String:
                continue
            if value in ("(", "["):
                depth += 1
            elif value in (")", "]"):
                depth -= 1
            elif depth <= 0:
                if value == "{":
                    return self.brace_end(j)
                if value == "=":
                    nxt = self.tokens[j + 1] if j + 1 < len(self.tokens) else None
                    if nxt and nxt[2] == "{":
                        return self.brace_end(j + 1)
                    return self.indent_end(start)  # an expression body
                if value == ";":
                    return self.tokens[j][0]  # an abstract declaration
                if value in _BOUNDARY_WORDS and kind in Keyword:
                    return self.indent_end(start)  # no body before the next definition
        return self.indent_end(start)


def enclosing_method(text: str, suffix: str, line: int,
                     max_lines: int = MAX_METHOD_LINES) -> dict:
    """The innermost def/fun/method, else class/object, whose body contains `line`: brace
    balance for Scala, Java and Kotlin, indentation for Python. Longer than max_lines, the
    window is centred on the line and `truncated` is set. Code is returned unredacted."""
    lexed = _Lexed(text, suffix)
    total = len(lexed.lines)
    if not 1 <= line <= total:
        raise ValueError("Call site outside file")
    start, end = 1, total  # no enclosing definition: the module / script
    for i in reversed(lexed.boundaries(suffix, line)):
        candidate = lexed.definition_end(i, suffix)
        if candidate >= line:
            start, end = lexed.tokens[i][0], candidate
            break
    truncated = end - start + 1 > max_lines
    if truncated:
        first = max(start, line - max_lines // 2)
        last = min(end, first + max_lines - 1)
        start, end = max(start, last - max_lines + 1), last
    return {"start_line": start, "end_line": end, "truncated": truncated,
            "code": "\n".join(lexed.lines[start - 1:end])}


# ---- code redaction ------------------------------------------------------------------
# redact_text handles `key = value` text; code hardcodes secrets in other shapes too. Every
# pattern stays within one line, so line numbers (and GitHub #L links) are unchanged.
_LIT = r""""(?:[^"\\\n]|\\.)*+"|'(?:[^'\\\n]|\\.)*+'"""
# A secret-named string literal, then `,` or `->`, then the value literal:
# option("password", "x"), Map("password" -> "x"), conf.set("fs.s3a.secret.key", "x").
_NAMED_PAIR = re.compile(
    rf"""(?i)((["'])[^"'\n]*{_SECRET_NAME}[^"'\n]*+\2\s*+(?:,|->)\s*+)(["'])(?:(?!\3)[^\\\n]|\\.)*+\3""")
# A literal passed or assigned on a line that mentions `secret`: withSecret("x").
_PASSED_LIT = re.compile(rf"((?:[(,=:]|->)\s*)({_LIT})")
_KEY_WORD = re.compile(_SECRET_NAME, re.IGNORECASE)
_GH_TOKEN = re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})")
_AWS_ID = re.compile(r"(?:A3T|AKIA|ASIA)[A-Z0-9]{16}")
_AWS_SECRET = re.compile(r"(?<![A-Za-z0-9/+=])[A-Za-z0-9/+]{40}(?![A-Za-z0-9/+=])")
_PEM_ONE_LINE = re.compile(r"(-----BEGIN [A-Z0-9 ]+-----).*?(-----END [A-Z0-9 ]+-----)")
_PEM_BEGIN = re.compile(r"-----BEGIN [A-Z0-9 ]+-----")
_PEM_END = re.compile(r"-----END [A-Z0-9 ]+-----")
# A line inside a PEM block, as code writes it: decoration (indentation, a `|` margin, a
# comment marker, quotes, `+`, `.append(`), then a base64 run or an armour header, then
# decoration (`\n`, quotes, `+ "\n" +`, `+ NL +`, `);`). Only the run or the header value is
# masked. Anchored, with every long repeat possessive: linear in the line length.
_PEM_LINE = re.compile(
    r"""(?:\s|\||//|#|\*|\+|,|\(|(?:[\w$]*+\.)++append\(|[A-Za-z]{0,3}["'])*+"""
    r"""(?:(?P<key>[A-Z][A-Za-z0-9]*+(?:-[A-Za-z0-9]++)*+:\x20)(?P<value>[^"'\\]*+)"""
    r"""|(?P<run>=[A-Za-z0-9+/]{4}|[A-Za-z0-9+/]*+={0,2}))"""
    r"""(?:\\[rn])*+["']*+"""
    r"""(?:\s|\+\s*(?:[A-Za-z_][\w$.]*+(?:\(\))?|["'](?:\\[rn])*["'])|[+,);\\])*+\Z""")
_PEM_BLANK = re.compile(r"[\s|/#*]*\Z")  # blank, or only a margin or comment marker
_B64_SIGN = re.compile(r"[0-9+/]")  # a 64-character base64 line almost always has one
_B64_RUN = re.compile(r"[A-Za-z0-9+/=]{8,}")
# Lines without any of these need no redact_text.
_REDACT_TRIGGER = re.compile(rf"(?i){_SECRET_NAME}|bearer|basic|@|A3T|AKIA|ASIA")


def _pem_line(line: str, headers: bool, after_long: bool) -> tuple[str, str | None]:
    """(line with its base64 run or header value masked, kind) for a line in PEM mode; kind
    None means not a PEM body line. A run is body when it is 16+ characters with a digit,
    `+` or `/` (ordinary words and identifiers are not), padded (`==` tail, `=CRC`), or
    follows a long body line (the short last line). Headers count only right after BEGIN."""
    m = _PEM_LINE.match(line)
    if m is None:
        return line, None
    if m["key"] is not None:
        if not headers:
            return line, None
        start, end, kind = m.start("value"), m.end("value"), "header"
    elif m["run"]:
        run = m["run"]
        if not ((len(run) >= 16 and _B64_SIGN.search(run)) or after_long
                or (len(run) >= 4 and "=" in run)):
            return line, None
        start, end, kind = m.start("run"), m.end("run"), "long" if len(run) >= 16 else "body"
    elif _PEM_BLANK.match(line) or "\\n" in line or "\\r" in line:  # also "\n" +
        return line, "blank"
    else:
        return line, None
    return (line[:start] + "***" + line[end:] if end > start else line), kind


def _mask_passed(m: re.Match) -> str:
    literal = m[2]
    if re.search(rf"(?i){_SECRET_NAME}", literal):
        return m[0]  # a key name such as "fs.s3a.secret.key" stays readable
    return f"{m[1]}{literal[0]}***{literal[0]}"


def _mask_aws_secret(m: re.Match) -> str:
    return "***" if re.search(r"[0-9/+]", m[0]) else m[0]


MAX_REDACT_LINE = 4000  # longer lines are dropped whole: the patterns are not linear on them


def redact_code(text: str) -> str:
    """Mask secrets in source code, then apply redact_text line by line. The line count is
    unchanged, so a slice of the result lines up with the original line numbers."""
    lines = [f"*** (line omitted: {len(line)} chars)" if len(line) > MAX_REDACT_LINE else line
             for line in text.split("\n")]
    near_aws = {j for i, line in enumerate(lines)
                if ("AKIA" in line or "ASIA" in line or "A3T" in line) and _AWS_ID.search(line)
                for j in range(i - 2, i + 3)}
    out, in_pem, headers, after_long = [], False, False, False
    for i, line in enumerate(lines):
        low = line.lower()
        if in_pem:
            end = _PEM_END.search(line)
            if end:
                line, in_pem = _B64_RUN.sub("***", line[:end.start()]) + line[end.start():], False
            else:
                line, kind = _pem_line(line, headers, after_long)
                # Not a body line: PEM mode ends and the line is processed as ordinary code.
                in_pem, headers, after_long = kind is not None, kind == "header", kind == "long"
        if "-----begin" in low:
            line = _PEM_ONE_LINE.sub(r"\1***\2", line)
            begin = _PEM_BEGIN.search(line)
            if begin and not _PEM_END.search(line, begin.end()):
                line = line[:begin.end()] + _B64_RUN.sub("***", line[begin.end():])
                in_pem, headers, after_long = True, True, False
        if "@" in line and "://" in line:
            line = _mask_userinfo(line)
        if "gh" in line or "github_pat_" in line:
            line = _GH_TOKEN.sub("***", line)
        if "secret" in low:
            line = _PASSED_LIT.sub(_mask_passed, line)
        if i in near_aws:
            line = _AWS_SECRET.sub(_mask_aws_secret, line)
        out.append(line)
    # Over the joined text: the separator of a secret-named pair may cross newlines (the
    # usual formatter layout); newlines stay in the kept group, the value never spans one.
    joined = "\n".join(out)
    if _KEY_WORD.search(joined):
        joined = _NAMED_PAIR.sub(lambda m: f"{m[1]}{m[3]}***{m[3]}", joined)
    # redact_text per line: its bearer/basic patterns would otherwise join lines.
    return "\n".join(redact_text(line) if _REDACT_TRIGGER.search(line) else line
                     for line in joined.split("\n"))


def method_frames(items: list[tuple[dict, str | None]], *, related: bool = False) -> list[dict]:
    """Frames ({file, path, line, method}) with their enclosing method's redacted code, in
    order, while the total stays within the byte budget; the rest get `code_omitted`. A frame
    whose line is already inside an earlier frame's code is not sent twice. A frame with no
    text keeps the `code_omitted` reason its caller set."""
    out: list[dict] = []
    sent: list[tuple[str, int, int]] = []
    redacted: dict[str, list[str]] = {}  # whole files, so a window never starts mid-secret
    used = 0
    queue = list(items)
    for index, (meta, text) in enumerate(queue):
        frame = {k: meta.get(k) for k in ("file", "path", "line", "method")}
        if text is None:
            out.append({**frame, "code_omitted": meta.get("code_omitted", "unreadable")})
            continue
        suffix = Path(frame["path"]).suffix
        if suffix not in _LANGUAGES:
            out.append({**frame, "code_omitted": "unsupported language"})
            continue
        try:
            method = enclosing_method(text, suffix, frame["line"])
            candidates = nearby_operations(text, suffix, frame["line"])
        except ValueError:
            out.append({**frame, "code_omitted": "line not in file"})
            continue
        method.pop("code")
        if text not in redacted:
            redacted[text] = redact_code("\n".join(_split_lines(text))).split("\n")
        code = "\n".join(redacted[text][method["start_line"] - 1:method["end_line"]])
        frame.update(method)
        frame["nearby_candidates"] = candidates
        if any(p == frame["path"] and s <= frame["line"] <= e for p, s, e in sent):
            frame["code_omitted"] = "shown in an earlier frame"
        elif used + len(code.encode()) > MAX_CODE_BYTES * (2 if related else 1):
            frame["code_omitted"] = "size cap"
        else:
            used += len(code.encode())
            frame["code"] = code
            sent.append((frame["path"], frame["start_line"], frame["end_line"]))
            if index >= len(items):
                frame["inferred_helper"] = True
            elif related and suffix in {".scala", ".java"}:
                # One hop within an already-matched file; a name match is not proof of data flow.
                calls = set(re.findall(r"\b(\w+)\s*\(", code))
                for line, source in enumerate(redacted[text], 1):
                    if len(queue) >= len(items) + 4:
                        break
                    match = re.match(r"^\s*(?:(?:private|public|protected|static|final|override)\s+)*"
                                     r"(?:def|Dataset<[^>]+>|DataFrame)\s+(\w+)\s*\(", source)
                    if (match and match[1] in calls and not frame["start_line"] <= line <= frame["end_line"]
                            and not any(m["path"] == frame["path"] and m["line"] == line for m, _ in queue)):
                        queue.append(({**meta, "line": line, "method": match[1]}, text))
        out.append(frame)
    return out
