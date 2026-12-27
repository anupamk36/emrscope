import pytest

from emrscope.api.source import (MAX_CODE_BYTES, app_frames, deployed_version, enclosing_method,
                                 method_frames, redact_code, stage_frames, version_and_source)
from emrscope.redact import USERINFO_MAX, _mask_userinfo

# Stage Info.Details of EC2 stage 241 (save at IOOperations.scala:21), verbatim.
STACK_241 = """\
org.apache.spark.sql.DataFrameWriter.save(DataFrameWriter.scala:244)
com.example.classifier.logic.IOOperations$.sinkDF(IOOperations.scala:21)
com.example.classifier.logic.ClassifyData$.$anonfun$processGenericData$13(ClassifyData.scala:307)
scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.java:23)
scala.util.Try$.apply(Try.scala:213)
com.example.classifier.logic.ClassifyData$.$anonfun$processGenericData$12(ClassifyData.scala:307)
scala.collection.immutable.List.foreach(List.scala:431)
com.example.classifier.logic.ClassifyData$.processGenericData(ClassifyData.scala:299)
com.example.classifier.Main$.performEntityProcessing(Main.scala:149)
com.example.classifier.Main$.main(Main.scala:77)
com.example.classifier.Main.main(Main.scala)
java.base/jdk.internal.reflect.NativeMethodAccessorImpl.invoke0(Native Method)
org.apache.spark.deploy.SparkSubmit.doSubmit(SparkSubmit.scala:92)"""


def frame(cls, method, file, line):
    return {"file": file, "line": line, "method": method, "class": cls}


def test_app_frames_filters_framework_and_cleans_names():
    logic = "com.example.classifier.logic."
    assert app_frames(STACK_241) == [
        frame(logic + "IOOperations", "sinkDF", "IOOperations.scala", 21),
        frame(logic + "ClassifyData", "processGenericData", "ClassifyData.scala", 307),
        frame(logic + "ClassifyData", "processGenericData", "ClassifyData.scala", 299),
        frame("com.example.classifier.Main", "performEntityProcessing", "Main.scala", 149),
        frame("com.example.classifier.Main", "main", "Main.scala", 77),
    ]
    # Every listed framework prefix is dropped; module prefixes (app//, java.base/) too.
    framework = "\n".join(f"{p}X.f(X.scala:{i})" for i, p in enumerate((
        "org.apache.spark.", "org.apache.hadoop.", "scala.", "java.", "javax.", "jdk.", "sun.",
        "py4j.", "com.amazonaws.", "software.amazon.", "com.databricks.", "io.delta."), 1))
    assert app_frames(framework + "\napp//com.acme.Job.run(Job.java:5)\n") == [
        frame("com.acme.Job", "run", "Job.java", 5)]
    # At most 8 frames, innermost first, one per (file, line).
    deep = "\n".join(f"com.acme.Job.f{i}(Job.scala:{i})" for i in range(1, 12))
    assert [f["line"] for f in app_frames(deep)] == list(range(1, 9))
    # Python call sites in the stage-name form are kept.
    assert app_frames("count at /opt/jobs/etl.py:42\npy4j.Gateway.invoke(Gateway.java:282)") == [
        frame(None, None, "etl.py", 42)]
    assert app_frames(None) == [] and app_frames("") == []


def test_stage_frames_fall_back_to_the_stage_name_call_site():
    assert stage_frames(None, "save at IOOperations.scala:21") == [
        frame(None, None, "IOOperations.scala", 21)]
    assert stage_frames("py4j.Gateway.invoke(Gateway.java:282)", "count at etl.py:9") == [
        frame(None, None, "etl.py", 9)]
    assert stage_frames(None, "save at A.scala:1 and B.scala:2") == []
    assert stage_frames(STACK_241, "save at IOOperations.scala:21")[1]["line"] == 307


def test_deployed_version_sources():
    report = {"run": {"name": "Classifier-2.3.1", "tags": {"app_version": "2.5.0"}},
              "event_log": {"app_name": "DataClassified-2.4.0"}}
    assert deployed_version(report) == "2.5.0"
    assert version_and_source(report) == ("2.5.0", "app_version")
    report["run"]["tags"] = {"app_version": "latest"}  # not a version: next source
    assert version_and_source(report) == ("2.4.0", "app_name")
    report["event_log"]["app_name"] = "Producer-2.4.0-rc.1"
    assert version_and_source(report) == ("2.4.0-rc.1", "app_name")
    report["event_log"] = None
    assert version_and_source(report) == ("2.3.1", "run_name")
    report["run"]["name"] = "Classifier"
    assert deployed_version(report) is None and version_and_source(report) is None


SCALA = """\
package com.acme

object Foo {
  val a = 1

  def bar(df: DataFrame): Unit = {
    val m = Map("k" -> "}") // a brace in a string: } {
    df.write
      .save("s3://x")
  }

  def baz(x: Int): Int =
    x + 1

  def qux = 3
}
"""

PYTHON = '''\
import x


class Job:
    def run(self, df,
            key):
        """Docstring
at column zero."""
        out = df.groupBy(key).count()
# a comment at column zero
        return out.collect()

    def other(self):
        pass
'''

JAVA = """\
public class A {
    void f() {
        if (x) {
            g();
        }
    }
}
"""


def test_enclosing_method_scala_python_capped():
    m = enclosing_method(SCALA, ".scala", 9)
    assert (m["start_line"], m["end_line"], m["truncated"]) == (6, 10, False)
    assert m["code"].splitlines()[0] == "  def bar(df: DataFrame): Unit = {"
    assert m["code"].splitlines()[-1] == "  }"
    # An expression body without braces ends by indentation.
    assert (enclosing_method(SCALA, ".scala", 13)["start_line"],
            enclosing_method(SCALA, ".scala", 13)["end_line"]) == (12, 13)
    # A line outside any method falls back to the enclosing object.
    assert (enclosing_method(SCALA, ".scala", 4)["start_line"],
            enclosing_method(SCALA, ".scala", 4)["end_line"]) == (3, 16)
    m = enclosing_method(PYTHON, ".py", 11)
    assert (m["start_line"], m["end_line"], m["truncated"]) == (5, 11, False)
    m = enclosing_method(JAVA, ".java", 4)
    assert (m["start_line"], m["end_line"]) == (2, 6)

    # A 300-line method is cut to 120 lines centred on the call line.
    big = "object A {\n  def big(): Unit = {\n" + "".join(
        f"    val x{i} = {i}\n" for i in range(300)) + "  }\n}\n"
    m = enclosing_method(big, ".scala", 200)
    assert (m["start_line"], m["end_line"], m["truncated"]) == (140, 259, True)
    assert len(m["code"].splitlines()) == 120
    m = enclosing_method(big, ".scala", 5)  # near the start, the window shifts, not shrinks
    assert (m["start_line"], m["end_line"]) == (2, 121)

    # Four frames of about 10 KiB: two fit the 24 KiB total, the rest are omitted.
    body = "".join(f"    val v{i} = \"{'x' * 90}\"\n" for i in range(100))
    files = [(f"F{i}.scala", f"object F{i} {{\n  def m(): Unit = {{\n{body}  }}\n}}\n")
             for i in range(4)]
    frames = method_frames([({"file": name, "path": f"src/{name}", "line": 50,
                              "method": "m"}, text) for name, text in files])
    assert [f.get("code_omitted") for f in frames] == [None, None, "size cap", "size cap"]
    assert sum(len(f["code"].encode()) for f in frames if "code" in f) <= MAX_CODE_BYTES
    assert all("code" not in f for f in frames[2:])
    assert frames[0]["start_line"] == 2 and frames[0]["truncated"] is False
    assert set(frames[0]) == {"file", "path", "line", "method", "start_line", "end_line",
                              "truncated", "code", "nearby_candidates"}


def test_proposal_includes_redacted_same_file_helper_without_expanding_chat():
    code = """object Job {
  def run(df: DataFrame): Unit = {
    transform(df).write.save()
  }
  private def transform(df: DataFrame): DataFrame = {
    val password = "private-value"
    df.distinct()
  }
}"""
    items = [({"file": "Job.scala", "path": "Job.scala", "line": 3, "method": "run"}, code)]
    assert len(method_frames(items)) == 1
    _, helper = method_frames(items, related=True)
    assert helper["inferred_helper"] and "df.distinct()" in helper["code"]
    assert "private-value" not in helper["code"]


def test_method_frames_redact_secrets_and_keep_candidates():
    text = ('object Job {\n  def run(df: DataFrame) = {\n    val password = "hunter2"\n'
            '    df.join(other, "k").write.save("s3://out")\n  }\n}\n')
    (f,) = method_frames([({"file": "Job.scala", "path": "Job.scala", "line": 4,
                            "method": "run"}, text)])
    assert "hunter2" not in f["code"] and 'password = "***"' in f["code"]
    assert f["nearby_candidates"] == [{"line": 4, "operation": "join"}]


# ---- fix round 1: code-specific redaction, unsupported languages ----------------------
AWS_ID, AWS_SECRET = "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
GH_TOKEN = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1l2M3n4O5p6Q7r8"


@pytest.mark.parametrize("line, secret, kept", [
    ('df.write.option("password", "hunter2")', "hunter2", 'option("password", "***")'),
    ('Map("password" -> "hunter2", "user" -> "etl")', "hunter2", '"password" -> "***"'),
    (f'conf.set("fs.s3a.secret.key", "{AWS_SECRET}")', AWS_SECRET, '"fs.s3a.secret.key", "***"'),
    (f'val gh = "{GH_TOKEN}"', GH_TOKEN, 'val gh = "***"'),
    # No "gh" anywhere on the line: a guard on "gh" would skip it.
    ('val pat = "github_pat_11ABCDEFG0123456789_ABCDEFJKLMNOPQRSTUVWXYZ"', "github_pat_11ABC",
     'val pat = "***"'),
    ('GitHub(pat = "github_pat_11ABCDEFG0aBcDeFgHiJkL_mNoPqRs")', "github_pat_11ABC",
     'GitHub(pat = "***")'),
    (f'new BasicAWSCredentials("{AWS_ID}", "{AWS_SECRET}")', AWS_SECRET, "BasicAWSCredentials("),
    (f'spark.read.json("s3a://{AWS_ID}:{AWS_SECRET}@bucket/in")', AWS_SECRET, "s3a://***@bucket/in"),
    ('val uri = "jdbc:postgresql://etl:hunter2@db:5432/x"', "hunter2", "postgresql://***@db:5432"),
    # Userinfo longer than 256 characters (a JWT password).
    ('"jdbc:postgresql://user:eyJ' + "a" * 300 + '.sig!x@localhost/db"', "eyJaaaa",
     '"jdbc:postgresql://***@localhost/db"'),
    ('"https://user:' + "b" * 280 + '!@localhost:8080/x"', "bbbb", '"https://***@localhost:8080/x"'),
    ('val creds = Creds(secretKey = loadKey(), "hunter2")', "hunter2", "Creds(secretKey = "),
    ('client.withSecret("hunter2")', "hunter2", 'withSecret("***")'),
])
def test_redact_code_masks_spark_secret_idioms(line, secret, kept):
    out = redact_code(line)
    assert secret not in out and kept in out


def test_redact_code_aws_pair_across_lines_and_pem_keep_line_numbers():
    text = "\n".join([
        "val creds = new BasicAWSCredentials(",
        f'  "{AWS_ID}",',
        f'  "{AWS_SECRET}")',
        'val key = """-----BEGIN RSA PRIVATE KEY-----',
        "MIIEowIBAAKCAQEA7bq98YlnQ1nG0v2zj2y5Jm8Cq2ZK1HtE3bWl",
        "q2ZK1HtE3bWlMIIEowIBAAKCAQEA7bq98YlnQ1nG0v2zj2y5Jm8C",
        '-----END RSA PRIVATE KEY-----"""',
        'val one = "-----BEGIN PRIVATE KEY-----\\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\\n-----END PRIVATE KEY-----"',
        'df.write.save("s3://out/path")  // unrelated literals stay',
    ])
    out = redact_code(text)
    assert len(out.split("\n")) == len(text.split("\n"))
    for secret in (AWS_ID, AWS_SECRET, "MIIEowIBAAKCAQEA", "q2ZK1HtE3bWl", "MIIEvQIBADANBgkqhkiG9w0"):
        assert secret not in out
    lines = out.split("\n")
    assert lines[3].endswith("-----BEGIN RSA PRIVATE KEY-----")
    assert lines[6].startswith("-----END RSA PRIVATE KEY-----")
    assert lines[8] == text.split("\n")[8]


def test_method_frames_redacts_code_idioms_and_skips_unsupported_languages():
    text = ('object Job {\n  def run(df: DataFrame) = {\n'
            '    df.write.option("password", "hunter2")\n'
            '      .join(other, "k").save("s3://out")\n  }\n}\n')
    (f,) = method_frames([({"file": "Job.scala", "path": "Job.scala", "line": 4,
                            "method": "run"}, text)])
    assert "hunter2" not in f["code"]
    assert len(f["code"].split("\n")) == f["end_line"] - f["start_line"] + 1 == 4
    assert f["nearby_candidates"] == [{"line": 4, "operation": "join"}]
    # Only Scala, Java, Kotlin and Python frames come from a stack ...
    assert app_frames("com.acme.Util.f(Util.groovy:3)\ncom.acme.Job.run(Job.scala:4)") == [
        {"file": "Job.scala", "line": 4, "method": "run", "class": "com.acme.Job"}]
    # ... and any other file type is skipped, not lexed.
    (g,) = method_frames([({"file": "Util.groovy", "path": "src/Util.groovy", "line": 3,
                            "method": "f"}, "class Util {\n  def f() {\n    x()\n  }\n}\n")])
    assert g == {"file": "Util.groovy", "path": "src/Util.groovy", "line": 3, "method": "f",
                 "code_omitted": "unsupported language"}


# ---- fix round 2: multi-line pairs, per-line redact_text, windows, long lines ----------
@pytest.mark.parametrize("text, secret", [
    ('df.write\n  .option(\n    "password",\n    "hunter2")\n  .save(out)', "hunter2"),
    ('df.write.option("password",\n  "hunter2").save(out)', "hunter2"),
    ('conf.set(\n  "fs.s3a.secret.key",\n  "hunter2")', "hunter2"),
    (f'hc.set(\n  "fs.s3a.access.key",\n  "{AWS_ID}"\n)\nhc.set(\n  "fs.s3a.secret.key",\n'
     f'  "{AWS_SECRET}"\n)', AWS_SECRET),
])
def test_redact_code_masks_pairs_split_across_lines(text, secret):
    out = redact_code(text)
    assert secret not in out and AWS_ID not in out
    assert len(out.split("\n")) == len(text.split("\n"))


def test_redact_code_keeps_line_count_through_redact_text():
    text = "  // refresh the bearer\n  token.refresh()\n  x()\n  // basic\n  QWxhZGRpbjpvcGVu\n  y()"
    out = redact_code(text)
    assert out.split("\n")[1:3] == ["  token.refresh()", "  x()"]
    assert len(out.split("\n")) == len(text.split("\n"))
    source = "object A {\n  def f(): Unit = {\n" + text + "\n  }\n}\n"
    (f,) = method_frames([({"file": "A.scala", "path": "A.scala", "line": 4, "method": "f"},
                           source)])
    assert len(f["code"].split("\n")) == f["end_line"] - f["start_line"] + 1 == 8


def test_method_frames_redact_before_cutting_the_window():
    # A 300-line method whose 120-line window starts inside a PEM body.
    body = ['    val key = """-----BEGIN RSA PRIVATE KEY-----']
    body += [f"MIIEowIBAAKCAQEA{i:04}q98YlnQ1nG0v2zj2y5Jm8Cq2ZK1HtE3bWl" for i in range(200)]
    body += ['-----END RSA PRIVATE KEY-----"""']
    body += [f"    val x{i} = {i}" for i in range(98)]
    source = "object A {\n  def big(): Unit = {\n" + "\n".join(body) + "\n  }\n}\n"
    (f,) = method_frames([({"file": "A.scala", "path": "A.scala", "line": 230, "method": "big"},
                           source)])
    assert f["truncated"] is True and f["start_line"] == 170
    assert "MIIEowIBAAKCAQEA" not in f["code"]
    assert len(f["code"].split("\n")) == f["end_line"] - f["start_line"] + 1


def test_redact_code_omits_very_long_lines_quickly():
    import time

    long = 'val blob = "' + "s3a://u:" * 12_500 + '"'  # about 100 KB on one line
    text = f"a()\n{long}\nb()"
    start = time.monotonic()
    out = redact_code(text)
    assert time.monotonic() - start < 1
    assert out.split("\n") == ["a()", f"*** (line omitted: {len(long)} chars)", "b()"]


# ---- fix round 3: PEM mode bounded to PEM-looking lines, long-line cost ----------------
def test_unclosed_pem_begin_does_not_swallow_later_code():
    run = 'object Job { def run() = { spark.read.parquet("s3://b/x").count() } }'
    text = ('object Pem { def isKey(l: String) = l.startsWith("-----BEGIN PRIVATE KEY-----") }\n'
            + run + "\n")
    (f,) = method_frames([({"file": "Job.scala", "path": "Job.scala", "line": 2,
                            "method": "run"}, text)])
    assert (f["start_line"], f["end_line"], f["code"]) == (2, 2, run)
    assert redact_code(text).split("\n")[0] == text.split("\n")[0]  # the BEGIN line is kept


@pytest.mark.parametrize("after", ["    parse", "  else", "  )", "  }", "  processGenericData",
                                   "    key: String,", '    .option("header", "true")'])
def test_unclosed_pem_begin_keeps_ordinary_code(after):
    text = f'if (l.startsWith("-----BEGIN PRIVATE KEY-----"))\n{after}\nrun()'
    assert redact_code(text).split("\n")[1:] == [after, "run()"]


def _key_lines(n_bytes: int) -> list[str]:
    """A base64 body in 64-character lines (148 bytes: a short `==` tail; 147: no padding)."""
    import base64

    data = base64.b64encode(bytes((i * 37 + 11) % 256 for i in range(n_bytes))).decode()
    return [data[i:i + 64] for i in range(0, len(data), 64)]


KEY, KEY_NOPAD = _key_lines(148), _key_lines(147)
BEGIN, END = "-----BEGIN PRIVATE KEY-----", "-----END PRIVATE KEY-----"
PEM_LAYOUTS = {
    "bare, encrypted": ["-----BEGIN RSA PRIVATE KEY-----", "Proc-Type: 4,ENCRYPTED",
                        "DEK-Info: AES-128-CBC,5E1A6D7F0B2C3D4E5F60718293A4B5C6", "", *KEY,
                        "-----END RSA PRIVATE KEY-----"],
    "concat \\n": [f'val k = "{BEGIN}\\n" +', *(f'  "{x}\\n" +' for x in KEY), f'  "{END}"'],
    "scala stripMargin": [f'  val key = """{BEGIN}', *(f"    |{x}" for x in KEY),
                          f'    |{END}""".stripMargin'],
    "kotlin trimMargin": ['    val key = """', f"        |{BEGIN}", *(f"        |{x}" for x in KEY),
                          f"        |{END}", '        """.trimMargin()'],
    "// comment": [f"// {BEGIN}", *(f"// {x}" for x in KEY_NOPAD), f"// {END}"],
    "# comment": [f"# {BEGIN}", *(f"# {x}" for x in KEY), f"# {END}"],
    "javadoc": ["/**", " * Test key:", f" * {BEGIN}", *(f" * {x}" for x in KEY), f" * {END}", " */"],
    '+ "\\n" +': [f'val k = "{BEGIN}" + "\\n" +', *(f'  "{x}" + "\\n" +' for x in KEY_NOPAD),
                  f'  "{END}"'],
    "+ NL +": [f'String k = "{BEGIN}" + NL +', *(f'    "{x}" + NL +' for x in KEY),
               f'    "{END}" + NL;'],
    "leading +": [f'String k = "{BEGIN}\\n"', *(f'    + "{x}\\n"' for x in KEY_NOPAD),
                  f'    + "{END}\\n";'],
    "sb.append": [f'sb.append("{BEGIN}\\n");', *(f'sb.append("{x}\\n");' for x in KEY),
                  f'sb.append("{END}\\n");'],
    ".append chain": [f'  .append("{BEGIN}\\n")', *(f'  .append("{x}\\n")' for x in KEY),
                      f'  .append("{END}\\n")'],
    "python bytes": ["KEY = (", f'    b"{BEGIN}\\n"', *(f'    b"{x}\\n"' for x in KEY),
                     f'    b"{END}\\n"', ")"],
    "pgp armour": ["-----BEGIN PGP PRIVATE KEY BLOCK-----", "Version: GnuPG v2",
                   "Comment: GPGTools - https://gpgtools.org", "", *KEY, "=Xb3c",
                   "-----END PGP PRIVATE KEY BLOCK-----"],
    "pgp stripMargin": ['val k = """-----BEGIN PGP PRIVATE KEY BLOCK-----', "  |Version: BCPG v1.58",
                        "  |", *(f"  |{x}" for x in KEY_NOPAD), "  |=Xb3c",
                        '  |-----END PGP PRIVATE KEY BLOCK-----""".stripMargin'],
}


@pytest.mark.parametrize("layout", list(PEM_LAYOUTS))
def test_real_pem_blocks_stay_masked(layout):
    import re

    lines = PEM_LAYOUTS[layout] + ["run()"]
    out = redact_code("\n".join(lines)).split("\n")
    assert len(out) == len(lines) and out[-1] == "run()"
    text = "\n".join(out)
    assert not re.search(r"[A-Za-z0-9+/]{16,}", text), text  # no body text left
    assert KEY[-1] not in text and "5E1A6D7F" not in text and "ENCRYPTED" not in text
    for before, after in zip(lines, out):
        if "-----BEGIN" in before or "-----END" in before or "***" not in after:
            assert after == before  # markers and ordinary lines are untouched
        else:  # only the base64 run (or header value) is masked; the decoration stays
            head, tail = after.split("***")
            assert before.startswith(head) and before.endswith(tail), (before, after)


LONG_LINE_FILES = {  # 512 KiB of lines just under the 4,000-character cap
    "token-3999": ("token-" * 700)[:3999],
    "password-3999": ('"password"password' * 230)[:3999],
    "hex-3999": 'val h = "' + ("0123456789abcdef" * 250)[:3988] + '"',
    "token-1999": ("token-" * 400)[:1999],
    "password-1999": ('"password"password' * 120)[:1999],
    "userinfo-3999": ("s3a://u:" * 500)[:3998] + "@",  # every start scans to the 2,048 bound
    "userinfo-long-3999": "s3a://u:" + "p" * 3990 + "@",
}


@pytest.mark.parametrize("name", list(LONG_LINE_FILES))
def test_redact_code_long_lines_stay_fast(name):
    import time

    line = LONG_LINE_FILES[name]
    text = "\n".join([line] * (512 * 1024 // (len(line) + 1)))
    start = time.monotonic()
    out = redact_code(text)
    assert time.monotonic() - start < 1.5
    assert len(out.split("\n")) == len(text.split("\n"))


PEM_MODE_LINES = {  # after an unclosed BEGIN, each line is checked as a possible PEM body
    "bare": ("MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7+/" * 80)[:3999],
    "margin": ("    |" + "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC+/" * 120)[:3999],
    "dots": ("a." * 2000)[:3999],
    "append-chain": ('sb.append("' * 400)[:3999],
    "quote-plus": ('"MIIEvQIBADANBgkqhkiG9w0BAQEF" + "\\n" + ' * 100)[:3999],
}


@pytest.mark.parametrize("name", list(PEM_MODE_LINES))
def test_redact_code_pem_mode_stays_fast(name):
    import time

    line = PEM_MODE_LINES[name]
    text = BEGIN + "\n" + "\n".join([line] * (512 * 1024 // (len(line) + 1)))
    start = time.monotonic()
    out = redact_code(text)
    assert time.monotonic() - start < 1.5
    assert len(out.split("\n")) == len(text.split("\n"))


# ---- fix round 4: every per-line trigger guard covers what its pattern masks -----------
# Each case is masked by the pattern behind one guard; a guard that skipped it (a missing
# alternative, or a case-sensitive check) would leave the secret in the output.
@pytest.mark.parametrize("text, secret", [
    ('k = "-----BEGIN EC PRIVATE KEY-----MHcCAQEEIBkg4LVWM9nuwNSk3yBy-----END EC PRIVATE KEY-----"',
     "MHcCAQEEIBkg4LVWM9nu"),
    ("-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAABG5vbmU\n"
     "-----END OPENSSH PRIVATE KEY-----", "b3BlbnNzaC1rZXktdjEA"),
    ('x = "-----BEGIN ENCRYPTED PRIVATE KEY-----MIIFHDBOBgkqhkiG9w0BBQ0wQTAp"', "MIIFHDBOBgkqhkiG9w0"),
])
def test_guard_pem_begin(text, secret):
    out = redact_code(text)
    assert secret not in out and len(out.split("\n")) == len(text.split("\n"))


@pytest.mark.parametrize("text, secret", [
    ('"HTTPS://etl:hunter2@db.example.com/x"', "hunter2"),
    ('"S3A://AKIDX:hunter2@bucket/in"', "hunter2"),
    ('"Jdbc:MySQL://etl:hunter2@db:3306/x"', "hunter2"),
    ('"ftp://etl:hunter2@files/x"', "hunter2"),
    ('"mongodb+srv://etl:hunter2@cluster0/x"', "hunter2"),
])
def test_guard_userinfo(text, secret):
    assert secret not in redact_code(text)


@pytest.mark.parametrize("token", [
    "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1", "gho_" + "A1b2C3d4E5f6G7h8I9j0K1",
    "ghu_" + "A1b2C3d4E5f6G7h8I9j0K1", "ghs_" + "A1b2C3d4E5f6G7h8I9j0K1",
    "ghr_" + "A1b2C3d4E5f6G7h8I9j0K1", "github_pat_" + "11ABCDEFG0aBcDeFJkL_mNoPqRs",
])
def test_guard_github_token(token):
    assert token[:12] not in redact_code(f"Client(auth = {token})")


@pytest.mark.parametrize("text, secret", [
    ('client.withSecret("hunter2")', "hunter2"),
    ('client.withSECRET("hunter2")', "hunter2"),
    ('SecretValue("hunter2")', "hunter2"),
    ('vault.put(id, CLIENT_SECRET_ARN, "hunter2")', "hunter2"),
])
def test_guard_passed_secret_literal(text, secret):
    assert secret not in redact_code(text)


@pytest.mark.parametrize("key_id", ["AKIAIOSFODNN7EXAMPLE", "ASIAEXAMPLEEXAMPLE00",
                                    "A3T5N275ITF3VY5XFI2Q"])
def test_guard_aws_key_id_window(key_id):
    text = f'val id = "{key_id}"\nval x = 1\nval s = "{AWS_SECRET}"'
    out = redact_code(text)
    assert key_id not in out and AWS_SECRET not in out


@pytest.mark.parametrize("text, secret", [
    ('.option(\n  "PASSWORD",\n  "hunter2")', "hunter2"),
    ('Map(\n  "Api-Key" ->\n    "hunter2")', "hunter2"),
    ('hc.set(\n  "fs.s3a.ACCESS.KEY",\n  "hunter2")', "hunter2"),
    ('conf.set(\n  "Spark.Authorization",\n  "hunter2")', "hunter2"),
])
def test_guard_named_pair(text, secret):
    out = redact_code(text)
    assert secret not in out and len(out.split("\n")) == len(text.split("\n"))


@pytest.mark.parametrize("text, secret", [
    ("// AUTHORIZATION: BEARER abc.def-ghi", "abc.def"),
    ("log(BEARER abc.def-ghi)", "abc.def"),
    ("log(BASIC dXNlcjpwYXNzd29yZA==)", "dXNlcjpwYXNz"),
    ("// mail Ops.Team@Example.COM", "Ops.Team"),
    ("API_KEY=xyz123", "xyz123"),
    ("Passwd: hunter2", "hunter2"),
    ("x-Api-Key: hunter2", "hunter2"),
    ("PRIVATE_KEY: hunter2", "hunter2"),
    ("id A3T5N275ITF3VY5XFI2Q", "A3T5N275ITF3VY5XFI2Q"),
])
def test_guard_redact_text(text, secret):
    assert secret not in redact_code(text)


def _reference_mask_userinfo(line):
    """The userinfo rule written plainly (quadratic): for each `scheme://`, the authority runs
    to whitespace, a quote or a backtick; the host ends at the first `/`, `?` or `#` after
    the first `@`; the userinfo runs to the last `@` before that and is `user:password`
    unless the text before a `/`, `?` or `#` in it is `host:port`."""
    import re

    out, last, prev = "", 0, -3
    c = line.find("://")
    while c >= 0:
        s = c + 3
        lo = max(last, prev + 3, c - 31)
        if re.search(r"(?i)[a-z][a-z0-9+.-]{0,30}\Z", line[lo:c]):
            end = re.search(r"""[\s"'`]""", line[s:])
            auth = line[s:s + end.start()] if end else line[s:]
            a1 = auth.find("@")
            if a1 >= 0:
                host = re.search(r"[/?#]", auth[a1:])
                info = auth[:auth.rfind("@", 0, a1 + host.start() if host else len(auth))]
                colon = info.find(":")
                path = re.search(r"[/?#]", info[colon + 1:]) if colon >= 0 else None
                if (1 <= colon <= USERINFO_MAX and len(info) - colon - 1 <= USERINFO_MAX
                        and not re.search(r"[/?#\[\]]", info[:colon])
                        and not (path and re.fullmatch(r"[0-9]+", info[colon + 1:colon + 1 + path.start()]))):
                    out += line[last:s] + "***@"
                    last = s + len(info) + 1
        prev = c
        c = line.find("://", max(s, last))
    return out + line[last:]


def test_mask_userinfo_matches_the_plain_rule():
    """_mask_userinfo is a linear form of the plain rule: the same output, at the bounds too."""
    import random

    rng = random.Random(20261217)
    alphabet = ["ab://", "user:", "pw@", "s", "3", "a", "://", ":", "/", "@", "u", "p", " ", '"',
                "'", "`", "-", ".", "+", "A", "\u017f", "\u212a", "1", "x" * 40, "?", "#", "[",
                "]", "8080", "@@", ":/", "%40"]
    cases = ["".join(rng.choice(alphabet) for _ in range(rng.randint(0, 40))) for _ in range(20000)]
    m = USERINFO_MAX
    for u in (m - 1, m, m + 1):
        for pw in (m - 1, m, m + 1):
            cases += ["x s3a://" + "u" * u + ":" + "p" * pw + "@b y",
                      "s3a://" + "u" * u + ":" + "s3a://u:" * (pw // 8) + "@",
                      "s3a://" + "u" * u + ":" + "p@" * (pw // 2) + "@h/x"]
    cases += [("s3a://u:" * k) + "@" + ("s3a://u:" * k) + " @h://a:b@" for k in (0, 1, 255, 300)]
    for s in cases:
        assert _mask_userinfo(s) == _reference_mask_userinfo(s), s[:80]

def test_nearby_operations_counts_lines_as_github_does():
    """A form feed (or another str.splitlines separator) inside a line is not a line break:
    nearby_operations numbers lines the way enclosing_method and GitHub's #L anchors do."""
    from emrscope.api.source import nearby_operations

    text = ("object Job {\n"
            "  // section\x0c break\n"
            "  def run(df: DataFrame) = {\n"
            "    df.join(other, \"k\")\n"
            "      .groupBy(\"k\")\n"
            "      .count()\n"
            "  }\n"
            "}\n")
    assert nearby_operations(text, ".scala", 5) == [{"line": 4, "operation": "join"},
                                                    {"line": 5, "operation": "groupBy"}]
    assert enclosing_method(text, ".scala", 5)["start_line"] == 3
    with pytest.raises(ValueError):
        nearby_operations(text, ".scala", 9)  # 8 lines, as GitHub shows them


@pytest.mark.parametrize("line, secret, kept", [
    ('val pwd = "hunter2"', "hunter2", 'val pwd = "***"'),
    ('Map("pass" -> "hunter2", "user" -> "etl")', "hunter2", '"pass" -> "***"'),
    ('.option("pwd", "hunter2")', "hunter2", '.option("pwd", "***")'),
    ('val dbPwd = "hunter2"', "hunter2", 'val dbPwd = "***"'),
    ('jdbc = "jdbc:mysql://root:P@ssw0rd@db:3306/x"', "ssw0rd", '"jdbc:mysql://***@db:3306/x"'),
])
def test_redact_code_masks_pwd_pass_and_raw_at_passwords(line, secret, kept):
    out = redact_code(line)
    assert secret not in out and kept in out


@pytest.mark.parametrize("line", [
    'val passthrough = "yes"', 'Map("bypass" -> "cache")', 'val compass = "north"',
    'val url = "http://host:8080/a@b"', 'df.option("byPass", "on")',
])
def test_redact_code_keeps_words_containing_pass(line):
    assert redact_code(line) == line
