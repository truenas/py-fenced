from pathlib import Path
import tomllib

ROOT = Path(__file__).parent.parent


def test_debian_changelog_version_matches_pyproject() -> None:
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    first_line = (ROOT / "debian" / "changelog").read_text().splitlines()[0]
    assert first_line.startswith(f"fenced ({version}-")
