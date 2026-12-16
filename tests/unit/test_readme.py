"""Keep the local quick start executable from a source checkout."""

import re
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    "index, expected",
    [
        (0, ["{'units': 5, 'price': 4}"]),
        (1, ["{'revenue': 20}", "{'revenue': 25}"]),
        (2, []),
    ],
)
def test_readme_example(index, expected):
    if index in (1, 2):
        pytest.importorskip("pandas")
        pytest.importorskip("pyarrow")
    root = Path(__file__).resolve().parents[2]
    source = (root / "README.md").read_text(encoding="utf-8")
    local_example = re.findall(r"```python\n(.*?)```", source, re.DOTALL)[index]
    output = subprocess.check_output(
        [sys.executable, "-c", local_example], cwd=root, text=True
    )
    assert output.splitlines() == expected
