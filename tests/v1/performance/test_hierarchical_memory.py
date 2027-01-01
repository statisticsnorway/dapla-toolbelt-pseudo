import os
import re
import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.performance
def test_hierarchical_depseudonymization_memory_budget() -> None:
    repro = Path(__file__).parents[3] / "minimal_to_dict_repro.py"

    result = subprocess.run(
        [sys.executable, str(repro), "--rows", "10_000", "--items", "2"],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONHASHSEED": "0"},
    )

    match = re.search(r"RSS increase:\s+([\d.]+) MiB", result.stdout)
    assert match, result.stdout

    rss_increase_mib = float(match.group(1))
    assert rss_increase_mib <= 256, (
        f"hierarchical matching used {rss_increase_mib:.1f} MiB; "
        f"budget is 256 MiB\n\n{result.stdout}"
    )
