"""The default set of checks and a runner."""

from collections.abc import Sequence

from lakehouse.checks.base import Check, Finding, RepoContext
from lakehouse.checks.pipelines import PipelineCheck
from lakehouse.checks.registry import ProfileCheck, RegistryCheck
from lakehouse.checks.secrets import SecretScan
from lakehouse.checks.streams import StreamCheck, StreamStateCheck
from lakehouse.checks.versions import VersionCheck


def default_checks() -> list[Check]:
    """The checks `make validate` runs, in order."""
    return [
        RegistryCheck(),
        ProfileCheck(),
        PipelineCheck(),
        StreamCheck(),
        StreamStateCheck(),
        VersionCheck(),
        SecretScan(),
    ]


def run_checks(ctx: RepoContext, checks: Sequence[Check] | None = None) -> list[Finding]:
    """Run checks and collect their findings.

    Args:
        ctx: Repository to check.
        checks: Checks to run; defaults to ``default_checks()``.

    Returns:
        All findings, in check order.
    """
    findings: list[Finding] = []
    for check in checks if checks is not None else default_checks():
        findings.extend(check.run(ctx))
    return findings
