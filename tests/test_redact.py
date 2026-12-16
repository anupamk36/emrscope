from emrscope.redact import redact_conf, redact_text


def test_redact_conf_masks_secret_keys():
    out = redact_conf({"spark.executor.memory": "4g", "spark.hadoop.fs.s3a.secret.key": "abc",
                       "db.password": "x", "spark.jdbc.url": "jdbc:pg://h/db?user=u&password=p"})
    assert out["spark.executor.memory"] == "4g"
    assert out["spark.hadoop.fs.s3a.secret.key"] == "***"
    assert out["db.password"] == "***"
    assert "password=***" in out["spark.jdbc.url"]


def test_redact_text_masks_keys_and_emails():
    s = redact_text("key ASIA5N275ITF3VY5XFI2 by a.b@roche.com token=eyJhbGci")
    assert "ASIA5N275ITF3VY5XFI2" not in s and "a.b@roche.com" not in s and "eyJhbGci" not in s
