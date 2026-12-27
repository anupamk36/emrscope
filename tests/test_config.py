import pytest

from emrscope.config import load_config


def test_defaults_when_no_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path); monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))
    cfg = load_config()
    assert cfg.thresholds["skew_ratio"] == 5.0
    assert cfg.thresholds["mem_util_low"] == 0.5


def test_yaml_overrides_merge(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "emrscope.yaml").write_text("thresholds:\n  skew_ratio: 3\n")
    cfg = load_config()
    assert cfg.thresholds["skew_ratio"] == 3.0
    assert cfg.thresholds["gc_ratio_high"] == 0.10      # untouched default


def test_unknown_threshold_key_rejected(tmp_path):
    p = tmp_path / "c.yaml"; p.write_text("thresholds:\n  skew_ration: 3\n")
    with pytest.raises(ValueError, match="skew_ration"):
        load_config(p)


def test_source_defaults_are_off(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path); monkeypatch.setenv("EMRSCOPE_HOME", str(tmp_path / "home"))
    cfg = load_config()
    assert cfg.source_owner is None and cfg.source_pull_requests is False


def test_source_block_parses(tmp_path):
    p = tmp_path / "c.yaml"; p.write_text("source:\n  owner: example-org\n  pull_requests: true\n")
    cfg = load_config(p)
    assert cfg.source_owner == "example-org" and cfg.source_pull_requests is True


@pytest.mark.parametrize("body, message", [
    ("source:\n  owner: 'bad owner!'\n", "source.owner"),
    ("source:\n  owner: -leading\n", "source.owner"),
    ("source:\n  pull_requests: 'yes'\n", "source.pull_requests"),
    ("source:\n  ownr: example-org\n", "Unknown source key"),
    ("source: example-org\n", "'source' must be a mapping"),
    ("source:\n  repo_template: app\n", "repo_template"),
    ("source:\n  repo_template: '{name}/x'\n", "repo_template"),
])
def test_invalid_source_settings_rejected(tmp_path, body, message):
    p = tmp_path / "c.yaml"; p.write_text(body)
    with pytest.raises(ValueError, match=message):
        load_config(p)


_ENV = """environments:
  - name: qa
    account: "123456789012"
    region: us-east-1
    jar_root: s3://my-resources/code/
    log_roots: {provisioned: [s3://my-logs/emr/]}
    paired_fixture: {jar: app.jar, main_class: com.example.Main}
tags: {component: team_job, version: team_version}
"""


def test_environments_and_tags_parse(tmp_path):
    p = tmp_path / "c.yaml"; p.write_text(_ENV)
    cfg = load_config(p)
    env = cfg.environments_for("123456789012", "us-east-1")[0]
    assert env.name == "qa" and env.paired_fixture.jar == "app.jar" and not env.production
    assert env.provisioned_log_roots == ("s3://my-logs/emr/",) and env.serverless_log_roots == ()
    assert cfg.regions_for("123456789012") == ["us-east-1"] and cfg.regions_for("999999999999") == []
    assert (cfg.component_tag, cfg.version_tag) == ("team_job", "team_version")


@pytest.mark.parametrize("old, new, message", [
    ('account: "123456789012"', "account: 123456789012", "account"),
    ("region: us-east-1", "region: nowhere", "region"),
    ("jar_root: s3://my-resources/code/", "jar_root: s3://my-resources/code", "jar_root"),
    ("provisioned: [s3://my-logs/emr/]", "provisioned: [http://x/]", "log_roots"),
    ("{jar: app.jar, main_class: com.example.Main}", "{jar: app.jar}", "paired_fixture"),
    ("name: qa", "nme: qa", "Unknown key"),
    ("version: team_version", "vrsion: x", "tags"),
])
def test_invalid_environment_settings_rejected(tmp_path, old, new, message):
    p = tmp_path / "c.yaml"; p.write_text(_ENV.replace(old, new))
    with pytest.raises(ValueError, match=message):
        load_config(p)
