import pytest

from tests.helpers.envconfig import write_config


@pytest.fixture(autouse=True)
def test_config(tmp_path_factory, monkeypatch):
    """Every test starts from the same synthetic environments, never the developer's own config."""
    home = tmp_path_factory.mktemp("cfg-home")
    write_config(home)
    monkeypatch.setenv("EMRSCOPE_HOME", str(home))
    return home
