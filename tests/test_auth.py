import pytest
from botocore.exceptions import ClientError, NoCredentialsError, TokenRetrievalError

from emrscope.auth import AuthError, aws_errors, make_session


def test_expired_token_message():
    with pytest.raises(AuthError) as e:
        with aws_errors("dca"):
            raise ClientError({"Error": {"Code": "ExpiredToken"}}, "ListObjectsV2")
    assert str(e.value) == (
        "AWS credentials for profile 'dca' have expired. Run: aws sso login --profile dca"
    )


def test_expired_token_no_profile():
    with pytest.raises(AuthError) as e:
        with aws_errors(None):
            raise ClientError({"Error": {"Code": "ExpiredToken"}}, "ListObjectsV2")
    assert str(e.value) == "AWS credentials have expired. Run: aws sso login"


def test_sso_token_error_message():
    with pytest.raises(AuthError) as e:
        with aws_errors("dca"):
            raise TokenRetrievalError(provider="sso", error_msg="x")
    assert str(e.value) == (
        "AWS credentials for profile 'dca' have expired. Run: aws sso login --profile dca"
    )


def test_no_credentials():
    with pytest.raises(AuthError) as e:
        with aws_errors(None):
            raise NoCredentialsError()
    assert "No AWS credentials found" in str(e.value)


def test_access_denied_names_operation():
    with pytest.raises(AuthError) as e:
        with aws_errors("dca"):
            raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
    assert "GetObject" in str(e.value)
    assert "emrscope iam-policy" in str(e.value)


def test_other_errors_pass_through():
    with pytest.raises(ClientError):
        with aws_errors("dca"):
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    with pytest.raises(ValueError):
        with aws_errors("dca"):
            raise ValueError("x")


def test_missing_profile(tmp_path, monkeypatch):
    cfg = tmp_path / "config"
    cfg.write_text("")
    creds = tmp_path / "credentials"
    creds.write_text("")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(cfg))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(creds))
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    with pytest.raises(AuthError) as e:
        make_session("nope", None)
    assert str(e.value) == (
        "AWS profile 'nope' not found. Configure it with: aws configure sso --profile nope"
    )


@pytest.mark.parametrize("raised,kind", [
    (ClientError({"Error": {"Code": "ExpiredToken"}}, "ListClusters"), "expired"),
    (TokenRetrievalError(provider="sso", error_msg="x"), "expired"),
    (NoCredentialsError(), "no_credentials"),
    (ClientError({"Error": {"Code": "AccessDeniedException"}}, "ListClusters"), "denied"),
])
def test_aws_errors_sets_kind(raised, kind):
    with pytest.raises(AuthError) as e:
        with aws_errors("dca"):
            raise raised
    assert e.value.kind == kind


def test_missing_profile_kind(tmp_path, monkeypatch):
    for name in ("config", "credentials"):
        (tmp_path / name).write_text("")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    with pytest.raises(AuthError) as e:
        make_session("nope", None)
    assert e.value.kind == "profile_missing"


def test_auth_error_default_kind():
    e = AuthError("legacy message")
    assert str(e) == "legacy message" and e.kind == "expired"


@pytest.mark.parametrize("code,kind", [("400", "expired"), ("Bad Request", "expired"),
                                       ("InvalidToken", "expired"), ("403", "denied"),
                                       ("Forbidden", "denied")])
def test_bodiless_head_codes_are_auth_errors(code, kind):
    # HEAD has no error body: an expired token arrives as a bare "400", a denial as "403".
    with pytest.raises(AuthError) as e:
        with aws_errors("dca"):
            raise ClientError({"Error": {"Code": code}}, "HeadObject")
    assert e.value.kind == kind


def test_make_client_uses_adaptive_retries():
    from emrscope.auth import RETRY_CONFIG, make_client

    seen = {}

    class S:
        def client(self, name, config=None):
            seen[name] = config
            return object()

    make_client(S(), "s3")
    assert seen["s3"] is RETRY_CONFIG
    assert RETRY_CONFIG.retries == {"mode": "adaptive", "total_max_attempts": 10}


def test_every_collector_client_gets_the_retry_config():
    from emrscope.auth import RETRY_CONFIG
    from emrscope.collect.provisioned import ProvisionedCollector
    from emrscope.collect.serverless import ServerlessCollector

    seen = {}

    class S:
        profile_name = None

        def client(self, name, config=None):
            seen[name] = config
            return object()

    ProvisionedCollector(S())
    ServerlessCollector(S())
    assert seen == dict.fromkeys(["emr", "s3", "cloudwatch", "emr-serverless"], RETRY_CONFIG)
