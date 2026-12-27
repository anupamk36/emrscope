"""Importing this package registers every rule module."""
from . import (  # noqa: F401
    base, config_lint, contention, failures, resource, skew, sqlplan, timeline,
)
