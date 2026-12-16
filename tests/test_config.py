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
