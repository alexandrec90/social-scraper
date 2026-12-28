"""`pyproject.toml` declares its dependencies in a form Dependabot can update."""

import re
import tomllib
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parent.parent / "pyproject.toml"


def names_only_with_an_extra(requirements: list[str]) -> set[str]:
    """The packages declared as `name[extra]` and never as plain `name`."""
    bare: set[str] = set()
    with_extra: set[str] = set()
    for requirement in requirements:
        match = re.match(r"\s*([A-Za-z0-9._-]+)\s*(\[)?", requirement)
        assert match, f"not a requirement: {requirement!r}"
        name = re.sub(r"[-_.]+", "-", match[1]).lower()
        (with_extra if match[2] else bare).add(name)
    return with_extra - bare


def declared() -> list[str]:
    """Every requirement the project declares: runtime, extras and groups."""
    document = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))
    project = document["project"]
    lists = [
        project["dependencies"],
        *project.get("optional-dependencies", {}).values(),
        *document.get("dependency-groups", {}).values(),
    ]
    return [entry for group in lists for entry in group if isinstance(entry, str)]


def test_an_extra_without_its_bare_name_is_found() -> None:
    requirements = ["psycopg[binary]>=3.2", "Foo_Bar[x]", "foo-bar>=1", "httpx>=0.27"]
    assert names_only_with_an_extra(requirements) == {"psycopg"}


def test_every_dependency_with_an_extra_is_declared_bare_too() -> None:
    """Dependabot looks `name[extra]` up in `uv.lock` under that whole name, finds no
    version, and skips it on every run without an error (dependabot-core#16431)."""
    requirements = declared()
    assert "psycopg[binary]" in requirements
    assert names_only_with_an_extra(requirements) == set()
