import gc
import json
import logging
import os
import threading
import time
from pathlib import Path
from typing import Callable, TypeVar

import polars as pl
import psutil
import pytest
from dapla_pseudo import Pseudonymize
from dapla_pseudo.constants import PseudoFunctionTypes
from dapla_pseudo.v1.client import PseudoClient
from dapla_pseudo.v1.models.api import RawPseudoMetadata
from dapla_pseudo.v1.models.core import DaeadKeywordArgs, PseudoFunction, PseudoRule
from dapla_pseudo.v1.mutable_dataframe import MutableDataFrame

logger = logging.getLogger(__name__)
T = TypeVar("T")


def rss_mib() -> float:
    return psutil.Process(os.getpid()).memory_info().rss / 1024**2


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


def peak_rss_mib(function: Callable[[], T]) -> tuple[T, float]:
    peak = rss_mib()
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
    return result, peak


def write_parquet(rows: int, items: int, path: Path) -> None:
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


@pytest.mark.performance
def test_pseudonymize_memory_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    parquet = tmp_path / "minimal_nested.parquet"
    write_parquet(rows=50_000, items=2, path=parquet)
    dataframe = pl.read_parquet(parquet)

    async def return_input(
        self: PseudoClient, path: str, timeout: int, pseudo_requests: list
    ) -> list:
        return [
            (
                request.name,
                request.values,
                RawPseudoMetadata(logs=[], metrics=[], datadoc=None),
            )
            for request in pseudo_requests
        ]

    monkeypatch.setattr(PseudoClient, "post_to_field_endpoint", return_input)
    function = PseudoFunction(
        function_type=PseudoFunctionTypes.DAEAD,
        kwargs=DaeadKeywordArgs(),
    )
    rules = [
        PseudoRule(pattern=path, path=path, func=function)
        for path in (
            "/records/id",
            "/records/enterprise",
            "/records/income/amount",
            "/records/income/benefit",
        )
    ]

    gc.collect()
    before = rss_mib()
    result, peak = peak_rss_mib(
        lambda: pseudonymize_in_slices(dataframe, rules, slice_size=10_000)
    )
    peak_increase_percent = (peak - before) / before * 100
    logger.info(
        "pseudonymization RSS: %.1f MiB -> peak %.1f MiB (+%.1f%%)",
        before,
        peak,
        peak_increase_percent,
    )

    assert result.equals(dataframe)

