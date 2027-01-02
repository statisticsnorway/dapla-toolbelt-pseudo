import gc
import json
import logging
import os
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from typing import TypeVar

import polars as pl
import psutil
import pytest

from dapla_pseudo import Pseudonymize
from dapla_pseudo.constants import PseudoFunctionTypes
from dapla_pseudo.v1.client import PseudoClient
from dapla_pseudo.v1.models.api import RawPseudoMetadata
from dapla_pseudo.v1.models.core import DaeadKeywordArgs
from dapla_pseudo.v1.models.core import PseudoFunction
from dapla_pseudo.v1.models.core import PseudoRule

logger = logging.getLogger(__name__)


@pytest.fixture(autouse=True)
def pseudo_client_patch(monkeypatch: pytest.MonkeyPatch) -> None:
    async def return_input(
        self: PseudoClient, path: str, timeout: int, pseudo_requests: list[Any]
    ) -> list[tuple[str, list, RawPseudoMetadata]]:
        return [
            (
                request.name,
                request.values,
                RawPseudoMetadata(logs=[], metrics=[], datadoc=None),
            )
            for request in pseudo_requests
        ]

    monkeypatch.setattr(PseudoClient, "post_to_field_endpoint", return_input)


@pytest.fixture
def hierarchical_parquet(tmp_path: Path) -> Path:
    rows = 50_000
    items = 2
    path = tmp_path / "minimal_nested.parquet"
    records = []
    for row in range(rows):
        records.append(
            {
                "records": [
                    {
                        "id": f"{row:011d}",
                        "enterprise": f"{row % 10000:09d}",
                        "income": [
                            {"amount": row + item, "benefit": "salary"}
                            for item in range(items)
                        ],
                    }
                    for _ in range(items)
                ]
            }
        )

    source = path.with_suffix(".ndjson")
    with source.open("w") as file:
        for record in records:
            file.write(json.dumps(record) + "\n")
    pl.read_ndjson(source).write_parquet(path)
    return path


@pytest.fixture
def pseudo_rules() -> list[PseudoRule]:
    function = PseudoFunction(
        function_type=PseudoFunctionTypes.DAEAD,
        kwargs=DaeadKeywordArgs(),
    )
    return [
        PseudoRule(pattern=path, path=path, func=function)
        for path in (
            "/records/id",
            "/records/enterprise",
            "/records/income/amount",
            "/records/income/benefit",
        )
    ]


@pytest.mark.performance
def test_pseudonymize(
    hierarchical_parquet: Path, pseudo_rules: list[PseudoRule]
) -> None:
    dataframe = pl.read_parquet(hierarchical_parquet)

    result = log_peak_memory(
        lambda: (
            Pseudonymize.from_polars(dataframe)
            .add_rules(pseudo_rules)
            .run(hierarchical=True)
            .to_polars()
        ),
        label="pseudonymize without slices",
    )

    assert result.equals(dataframe)


def pseudonymize_in_slices(
    dataframe: pl.DataFrame, rules: list[PseudoRule], slice_size: int
) -> pl.DataFrame:
    slices = []
    for offset in range(0, dataframe.height, slice_size):
        slices.append(
            Pseudonymize.from_polars(dataframe.slice(offset, slice_size))
            .add_rules(rules)
            .run(hierarchical=True)
            .to_polars()
        )
    return pl.concat(slices)


@pytest.mark.performance
def test_pseudonymize_in_slices(
    hierarchical_parquet: Path, pseudo_rules: list[PseudoRule]
) -> None:
    dataframe = pl.read_parquet(hierarchical_parquet)

    result = log_peak_memory(
        lambda: pseudonymize_in_slices(dataframe, pseudo_rules, slice_size=10_000),
        label="pseudonymize in slices",
    )

    assert result.equals(dataframe)


def rss_mib() -> float:
    return psutil.Process(os.getpid()).memory_info().rss / 1024**2


T = TypeVar("T")


def log_peak_memory(function: Callable[[], T], label: str) -> T:
    gc.collect()
    before = rss_mib()
    peak = before
    stop = threading.Event()

    def sample() -> None:
        nonlocal peak
        while not stop.is_set():
            peak = max(peak, rss_mib())
            time.sleep(0.001)

    sampler = threading.Thread(target=sample)
    sampler.start()
    try:
        result = function()
    finally:
        stop.set()
        sampler.join()
    peak_increase_percent = (peak - before) / before * 100
    logger.info(
        "%s RSS: %.1f MiB -> peak %.1f MiB (+%.1f%%)",
        label,
        before,
        peak,
        peak_increase_percent,
    )
    return result
