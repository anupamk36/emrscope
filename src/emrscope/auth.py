"""AWS session handling via boto3's credential chain, with friendly errors."""
from __future__ import annotations

from contextlib import contextmanager
from typing import NamedTuple

import boto3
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


class AuthError(Exception):
    """User-facing authentication/authorisation problem; str() is the message."""


class CallerIdentity(NamedTuple):
    account: str
    arn: str


def make_session(profile: str | None, region: str | None) -> boto3.Session:
    try:
        return boto3.Session(profile_name=profile, region_name=region)
    except ProfileNotFound:
        raise AuthError(
            f"AWS profile '{profile}' not found. "
            f"Configure it with: aws configure sso --profile {profile}"
        ) from None


def verify(session: boto3.Session) -> CallerIdentity:
    profile = session.profile_name if session.profile_name != "default" else None
    with aws_errors(profile):
        ident = session.client("sts").get_caller_identity()
    return CallerIdentity(account=ident["Account"], arn=ident["Arn"])


def _expired(profile: str | None) -> AuthError:
    if profile:
        return AuthError(
            f"AWS credentials for profile '{profile}' have expired. "
            f"Run: aws sso login --profile {profile}"
        )
    return AuthError("AWS credentials have expired. Run: aws sso login")


@contextmanager
def aws_errors(profile: str | None):
    try:
        yield
    except (TokenRetrievalError, SSOTokenLoadError, UnauthorizedSSOTokenError):
        raise _expired(profile) from None
    except NoCredentialsError:
        raise AuthError(
            "No AWS credentials found. Configure an SSO profile with "
            "`aws configure sso` and pass --profile."
        ) from None
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in _EXPIRED_CODES:
            raise _expired(profile) from None
        if code in _DENIED_CODES:
            raise AuthError(
                f"Access denied for {e.operation_name}. "
                "See `emrscope iam-policy` for required permissions."
            ) from None
        raise
