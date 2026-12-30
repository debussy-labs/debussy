"""The CI pins install what the package requires.

CI installs Debussy with ``--no-deps`` on top of ``ci/requirements-ci-*.txt``, so the
installer does not compare the two.
"""

from pathlib import Path

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = Path(__file__).resolve().parents[1]


def _requirements(path):
    lines = (line.strip() for line in path.read_text().splitlines())
    return [Requirement(line) for line in lines if line and not line.startswith("#")]


@pytest.mark.parametrize("python_version", ["3.11", "3.12", "3.13", "3.14"])
def test_the_ci_pins_meet_the_core_requirements(python_version):
    pins = {
        canonicalize_name(pin.name): str(pin.specifier).removeprefix("==")
        for pin in _requirements(ROOT / "ci" / f"requirements-ci-{python_version}.txt")
    }

    unmet = [
        str(requirement)
        for requirement in _requirements(ROOT / "requirements.txt")
        if not requirement.specifier.contains(
            pins[canonicalize_name(requirement.name)], prereleases=True
        )
    ]

    assert unmet == []
