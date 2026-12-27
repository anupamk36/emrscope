from emrscope.redact import redact_conf, redact_text


def test_redact_conf_masks_secret_keys():
    out = redact_conf({"spark.executor.memory": "4g", "spark.hadoop.fs.s3a.secret.key": "abc",
                       "db.password": "x", "spark.jdbc.url": "jdbc:pg://h/db?user=u&password=p"})
    assert out["spark.executor.memory"] == "4g"
    assert out["spark.hadoop.fs.s3a.secret.key"] == "***"
    assert out["db.password"] == "***"
    assert out["spark.jdbc.url"] == "***"  # a value embedding a secret is masked whole


def test_redact_text_masks_keys_and_emails():
    s = redact_text("key ASIAEXAMPLEEXAMPLE00 by a.b@example.com token=eyJhbGci")
    assert "ASIAEXAMPLEEXAMPLE00" not in s and "a.b@example.com" not in s and "eyJhbGci" not in s


import pytest


@pytest.mark.parametrize("text,expected", [
    ("secret: Bearer abc", "secret: ***"),
    ("password=my secret phrase", "password=***"),
    ("header bearer abc.def-ghi", "header bearer ***"),
    ("Authorization: Bearer abc", "Authorization: ***"),
    ("Authorization: Basic dXNlcjpwYXNz", "Authorization: ***"),
    ("sent basic dXNlcjpwYXNz to proxy", "sent basic *** to proxy"),
    ("spark.hadoop.fs.s3a.secret.key=AbC/123", "spark.hadoop.fs.s3a.secret.key=***"),
    ("aws_secret_access_key = wJalrXUtnFEMI", "aws_secret_access_key = ***"),
    ('{"password": "p w", "user": "u"}', '{"password": "***", "user": "u"}'),
    ("X-Amz-Credential=ASIAX/2026&X-Amz-Security-Token=IQo&X-Amz-Signature=ab12",
     "X-Amz-Credential=***"),
])
def test_redact_text_leaks_from_final_review(text, expected):
    assert redact_text(text) == expected


def test_redact_text_keeps_ordinary_text():
    for s in ("basic information about the job", "AWS credentials for profile 'app' have "
              "expired. Run: aws sso login --profile app", "Access denied for ListClusters"):
        assert redact_text(s) == s


def test_redact_conf_masks_values_embedding_secrets_and_redacts_others():
    out = redact_conf({"spark.executor.extraJavaOptions": "-Dapi.token=T1 -Xmx2g",
                       "spark.driver.extraJavaOptions": "-XX:+UseG1GC",
                       "spark.yarn.tags": "owner=a.b@example.com",
                       "spark.proxy.header": "Bearer abc"})
    assert out == {"spark.executor.extraJavaOptions": "***",
                   "spark.driver.extraJavaOptions": "-XX:+UseG1GC",
                   "spark.yarn.tags": "owner=***@***", "spark.proxy.header": "***"}


# The patterns as they were before they were made linear (task 20, fix round 3).
_OLD_EMAIL = __import__("re").compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")


def _old_redact_text(s):
    import re

    from emrscope import redact

    key_value = re.compile(rf"""(?i)({redact._KEY}[\w.-]*["']?\s*[=:]\s*)("[^"\r\n]*"?|'[^'\r\n]*'?|[^\r\n]*)""")
    s = redact._AWS_KEY_ID.sub("***", s)
    s = key_value.sub(redact._mask_value, s)
    s = _OLD_EMAIL.sub("***@***", s)
    s = redact._BEARER.sub(r"\1 ***", s)
    return redact._BASIC.sub(r"\1 ***", s)


@pytest.mark.parametrize("text", [
    "a.b@example.com", "x a@b.co y", "a@b.c+d@e.f", "a@b.c.@d.e", "a@b.c+d@e.f+g@h.i",
    "***@***+d@e.f", "-x@y.z", "first.last+tag@sub.example.org,second@x.io", "no at sign",
    "a@b", "@b.com", "u@h.c@d.e", "token=abc a@b.cd", "my_secret_key: 'v' then mail q@r.st",
    "aws_secret_access_key=x", "fs.s3a.secret.key = 'v' token-token=1", "Password: hunter2",
])
def test_linear_patterns_match_the_old_ones(text):
    assert redact_text(text) == _old_redact_text(text)


def test_linear_patterns_match_the_old_ones_on_random_text():
    import random

    rng = random.Random(20)
    pieces = ["a", "b1", ".", "+", "-", "_", "@", " ", "=", ":", "'", '"', "token", "password",
              "secret", "key", "com", "x.y", "\n", "access-key"]
    for _ in range(5000):
        text = "".join(rng.choice(pieces) for _ in range(rng.randint(1, 25)))
        assert redact_text(text) == _old_redact_text(text), text


# ---- final fix 2: URL userinfo in redact_text, raw `@` in passwords, pwd/pass keys -------
@pytest.mark.parametrize("text, expected", [
    ("Failed jdbc:mysql://root:hunter2@db:3306/x", "Failed jdbc:mysql://***@db:3306/x"),
    # A raw `@` in the password: mask up to the last `@` before the host ends.
    ("jdbc:mysql://root:P@ssw0rd@db:3306/x", "jdbc:mysql://***@db:3306/x"),
    ("jdbc:mysql://root:a@b@c@db/x?user=q", "jdbc:mysql://***@db/x?user=q"),
    ("jdbc:mysql://root:P%40ssw0rd@db:3306/x", "jdbc:mysql://***@db:3306/x"),
    # A `/`, `?` or `#` in a password (an AWS secret key in an s3a URI).
    ("s3a://AKID:wJalr/K7MDENG/bPxRfi@bucket/in@x", "s3a://***@bucket/in@x"),
    ("ftp://u:p#ss?w@files/x", "ftp://***@files/x"),
    # IPv6 hosts.
    ("http://u:hunter2@[::1]:8080/x", "http://***@[::1]:8080/x"),
    ("see http://[::1]:8080/a@b now", "see http://[::1]:8080/a@b now"),
    ("http://[2001:db8::1]/x", "http://[2001:db8::1]/x"),
    # A port, a path or a query is not userinfo.
    ("http://host:8080/a@b", "http://host:8080/a@b"),
    ("http://host:8080?to=a@b", "http://host:8080?to=a@b"),
    ("http://host/a:b@c", "http://host/a:b@c"),
    # Only digits make a port: a password may start with `/`.
    ("jdbc:x://u:/pw@db/x", "jdbc:x://***@db/x"),
    # Quotes and whitespace end the URI.
    ("'mongodb+srv://etl:hunter2@cluster0/x' and u:v@w", "'mongodb+srv://***@cluster0/x' and u:v@w"),
    ("two: s3://a:b@c/x s3://d:e@f/y", "two: s3://***@c/x s3://***@f/y"),
])
def test_redact_text_masks_url_userinfo(text, expected):
    assert redact_text(text) == expected


def test_redact_text_userinfo_with_an_email_like_host_stays_masked():
    out = redact_text("connect https://etl:hunter2@db.example.com/x failed")
    assert "hunter2" not in out and "etl" not in out
    assert out == "connect https://***@***/x failed"  # the host was masked as an email before


def _pre_fix2_redact_text(s):
    """redact_text as it was before final fix 2 (no userinfo pass, the old key words)."""
    import re

    from emrscope import redact

    old_key = (r"(?:secret|token|password|passwd|credential|signature|authorization|"
               r"access[._-]?key|secret[._-]?key|api[._-]?key|private[._-]?key)")
    key_value = re.compile(rf"""(?i)((?<![\w.-])(?>[\w.-]*?{old_key})[\w.-]*+["']?\s*[=:]\s*)"""
                           r"""("[^"\r\n]*"?|'[^'\r\n]*'?|[^\r\n]*)""")
    s = redact._AWS_KEY_ID.sub("***", s)
    s = key_value.sub(redact._mask_value, s)
    s = redact._redact_emails(s)
    s = redact._BEARER.sub(r"\1 ***", s)
    return redact._BASIC.sub(r"\1 ***", s)


def test_redact_text_never_masks_less_than_before():
    """Text without a URI or the new key words is redacted exactly as before; with a URI, the
    only change is the userinfo pass over the old output, which only removes text."""
    import random
    import re

    from emrscope.redact import _mask_userinfo

    rng = random.Random(202612172)
    pieces = ["a", "b1", ".", "+", "-", "_", "@", " ", "=", ":", "'", '"', "token", "password",
              "secret", "key", "com", "x.y", "\n", "access-key", "://", "s3a", "/", "?", "#",
              "[", "]", "8080", "jdbc:mysql", "Bearer", "AKIAIOSFODNN7EXAMPLE", "pass", "pwd",
              "compass", "bypass", "passthrough"]
    new_words = re.compile(r"(?i)(?<![a-z])(?:pass|pwd)(?![a-z])|(?<=[a-z])(?:Pass|Pwd)(?![a-z])")
    checked = 0
    for _ in range(20000):
        text = "".join(rng.choice(pieces) for _ in range(rng.randint(1, 30)))
        if new_words.search(text):
            continue
        checked += 1
        old = _pre_fix2_redact_text(text)
        if "://" not in text:
            assert redact_text(text) == old, text
        else:
            assert redact_text(text) == _mask_userinfo(old), text
    assert checked > 5000


@pytest.mark.parametrize("text, expected", [
    ('val pwd = "x"', 'val pwd = "***"'),
    ("db.pass=hunter2", "db.pass=***"),
    ("PWD: hunter2", "PWD: ***"),
    ("spark.jdbc.pass = hunter2", "spark.jdbc.pass = ***"),
    ('val dbPwd = "x"', 'val dbPwd = "***"'),
    ("mysql_pass2: x", "mysql_pass2: ***"),
])
def test_redact_text_masks_pwd_and_pass_keys(text, expected):
    assert redact_text(text) == expected


@pytest.mark.parametrize("text", [
    "passthrough=true", "bypass: cache", "compass=north", "passive: yes", "encompassing: x",
    "spark.sql.passthrough.enabled=true", "pwdx=1", "repwd=1",
])
def test_redact_text_keeps_words_that_contain_pass(text):
    assert redact_text(text) == text


def test_redact_conf_masks_pwd_and_pass_keys_only():
    out = redact_conf({"spark.jdbc.pwd": "x", "db.pass": "y", "spark.sql.passthrough": "true",
                       "spark.bypass.enabled": "false"})
    assert out == {"spark.jdbc.pwd": "***", "db.pass": "***", "spark.sql.passthrough": "true",
                   "spark.bypass.enabled": "false"}


@pytest.mark.parametrize("name, line", [
    ("userinfo-repeat", "s3a://u:" * 65_536 + "@"),
    ("userinfo-at-runs", "s3a://u:p@" * 52_000 + "/"),
    ("at-then-far-host-end", "a://u:" + "@" * 400_000 + "/x"),
    ("schemes-no-at", "ab://" * 100_000),
    ("long-password", "s3a://u:" + "p" * 500_000 + "@h"),
])
def test_redact_text_userinfo_stays_linear(name, line):
    import time

    start = time.monotonic()
    redact_text(line)
    assert time.monotonic() - start < 1.5, name
