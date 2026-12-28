"""Cheap secret smell test (CI also runs gitleaks)."""

import re
from pathlib import Path

from lakehouse.checks.base import Check, Finding, RepoContext

_PATTERN = re.compile(
    r"(AKIA[0-9A-Z]{16}|-----BEGIN (RSA |EC )?PRIVATE KEY-----|password\s*[:=]\s*[\"']?[A-Za-z0-9/+]{16,})", re.I
)
_SKIP_DIRS = {
    ".git",
    ".terraform",
    "node_modules",
    ".venv",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
}
_SELF = Path("src/lakehouse/checks/secrets.py")


class SecretScan(Check):
    """No obvious credentials in tracked-looking files."""

    name = "secrets"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Scan text files for credential-looking strings."""
        out: list[Finding] = []
        stack = [ctx.root]
        while stack:
            for path in sorted(stack.pop().iterdir()):
                rel = path.relative_to(ctx.root)
                if path.is_dir():
                    if path.name not in _SKIP_DIRS:
                        stack.append(path)
                elif rel != _SELF:
                    try:
                        text = path.read_text(encoding="utf-8")
                    except (UnicodeDecodeError, OSError):
                        continue
                    if _PATTERN.search(text):
                        out.append(self.finding(f"possible secret in {rel}"))
        return out
