import pytest

from emrscope.model import Platform, Run, RunRef, parse_run_ref


def test_provisioned_step():
    r = parse_run_ref("j-1/s-2")
    assert r == RunRef(Platform.PROVISIONED, "j-1", "s-2")
    assert r.key == "j-1__s-2"
    assert str(r) == "j-1/s-2"


def test_provisioned_yarn_app():
    r = parse_run_ref("j-1/application_123_0001")
    assert r.platform == Platform.PROVISIONED
    assert r.run_id == "application_123_0001"
    assert r.key == "j-1__application_123_0001"


def test_cluster_only():
    r = parse_run_ref("j-1")
    assert r.platform == Platform.PROVISIONED
    assert r.run_id is None
    assert r.key == "j-1"
    assert str(r) == "j-1"


def test_serverless():
    r = parse_run_ref("00abc/00def")
    assert r == RunRef(Platform.SERVERLESS, "00abc", "00def")
    assert r.key == "00abc__00def"
    assert str(r) == "00abc/00def"


@pytest.mark.parametrize("s", ["", "foo", "a/b/c", "00abc/j-1", "j-1/xyz"])
def test_unrecognised(s):
    with pytest.raises(ValueError, match="Unrecognised run reference") as e:
        parse_run_ref(s)
    assert str(e.value).endswith(
        "expected <cluster-id>/<step-id>, <cluster-id>/<application_id> or <serverless-app-id>/<job-run-id>"
    )


def _run(name, tags):
    return Run(ref=parse_run_ref("j-1/s-2"), name=name, state="COMPLETED", tags=tags)


def test_job_identity_tag():
    t = {"ris_dp_component": "dsqa-euc1-intdev-Astack-dca-dataClassifierRwd-emr"}
    assert _run("x", t).job_identity([]) == t["ris_dp_component"]


def test_job_identity_normalize():
    assert _run("load_20261216", {}).job_identity([r"_\d{8}$"]) == "load"
