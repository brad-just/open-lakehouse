from pathlib import Path

from lakehouse.checks import RepoContext, run_checks

ROOT = Path(__file__).resolve().parents[2]


def test_repository_passes_all_checks() -> None:
    assert run_checks(RepoContext(ROOT)) == []


def test_missing_component_file_is_reported(tmp_path: Path) -> None:
    (tmp_path / "components").mkdir()
    (tmp_path / "components/registry.yaml").write_text(
        "repositories: {r: 'https://x'}\ncomponents:\n"
        "  a: {repo: r, chart: c, version: '1.0.0', namespace: n, enabled: true}\n"
    )
    (tmp_path / "profiles").mkdir()
    messages = [f.message for f in run_checks(RepoContext(tmp_path))]
    assert any("components/a/values.yaml.gotmpl missing" in m for m in messages)


def test_secret_scan_flags_private_keys(tmp_path: Path) -> None:
    (tmp_path / "components").mkdir()
    (tmp_path / "components/registry.yaml").write_text("repositories: {}\ncomponents: {}\n")
    (tmp_path / "profiles").mkdir()
    (tmp_path / "leak.txt").write_text("-----BEGIN " + "RSA PRIVATE KEY-----\n")
    assert any(f.check == "secrets" for f in run_checks(RepoContext(tmp_path)))
