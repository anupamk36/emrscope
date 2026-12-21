"""AWS session handling via boto3's credential chain, with friendly errors."""
from __future__ import annotations

from contextlib import contextmanager
from typing import Literal, NamedTuple

import boto3
from botocore.config import Config
from botocore.exceptions import (
    ClientError,
    NoCredentialsError,
    ProfileNotFound,
    SSOTokenLoadError,
    TokenRetrievalError,
    UnauthorizedSSOTokenError,
)

_EXPIRED_CODES = {
    "ExpiredToken",
    "ExpiredTokenException",
    "InvalidClientTokenId",
    "UnrecognizedClientException",
}
_DENIED_CODES = {"AccessDenied", "AccessDeniedException", "UnauthorizedOperation"}
# HEAD responses have no body, so botocore reports only the HTTP status as the code.
# A bodiless 400 is S3's expired/invalid-token answer; a bodiless 403 is a denial.
_BARE_EXPIRED_CODES = {"400", "Bad Request"}
_BARE_DENIED_CODES = {"403", "Forbidden"}
_S3_EXPIRED_CODES = {"InvalidToken", "InvalidAccessKeyId", "TokenRefreshRequired"}

# Every AWS client emrscope creates: adaptive retries back off on throttling
# (ThrottlingException on ListSteps, S3 SlowDown) instead of failing after the default 3.
RETRY_CONFIG = Config(retries={"mode": "adaptive", "total_max_attempts": 10},
                      max_pool_connections=16)


AuthKind = Literal["expired", "denied", "no_credentials", "profile_missing"]


class AuthError(Exception):
    """User-facing authentication/authorisation problem; str() is the message.

    kind says what went wrong, so callers can tell a re-login (expired) from a missing
    permission (denied) or missing setup (no_credentials, profile_missing).
    """

    def __init__(self, message: str = "", kind: AuthKind = "expired"):
        super().__init__(message)
        self.kind: AuthKind = kind


class CallerIdentity(NamedTuple):
    account: str
    arn: str


def make_session(profile: str | None, region: str | None) -> boto3.Session:
    try:
        return boto3.Session(profile_name=profile, region_name=region)
    except ProfileNotFound:
        raise AuthError(
            f"AWS profile '{profile}' not found. "
            f"Configure it with: aws configure sso --profile {profile}",
            kind="profile_missing",
        ) from None


def make_client(session, service: str):
    """The one client factory: every collector and check gets the shared retry config."""
    return session.client(service, config=RETRY_CONFIG)


def verify(session: boto3.Session) -> CallerIdentity:
    profile = session.profile_name if session.profile_name != "default" else None
    with aws_errors(profile):
        ident = make_client(session, "sts").get_caller_identity()
    return CallerIdentity(account=ident["Account"], arn=ident["Arn"])


def _expired(profile: str | None) -> AuthError:
    if profile:
        return AuthError(
            f"AWS credentials for profile '{profile}' have expired. "
            f"Run: aws sso login --profile {profile}",
            kind="expired",
        )
    return AuthError("AWS credentials have expired. Run: aws sso login", kind="expired")


@contextmanager
def aws_errors(profile: str | None):
    try:
        yield
    except (TokenRetrievalError, SSOTokenLoadError, UnauthorizedSSOTokenError):
        raise _expired(profile) from None
    except NoCredentialsError:
        raise AuthError(
            "No AWS credentials found. Configure an SSO profile with "
            "`aws configure sso` and pass --profile.",
            kind="no_credentials",
        ) from None
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in _EXPIRED_CODES or code in _S3_EXPIRED_CODES or code in _BARE_EXPIRED_CODES:
            raise _expired(profile) from None
        if code in _DENIED_CODES or code in _BARE_DENIED_CODES:
            raise AuthError(
                f"Access denied for {e.operation_name}. "
                "See `emrscope iam-policy` for required permissions.",
                kind="denied",
            ) from None
        raise
