import gc
import json
import os
from pathlib import Path

import polars as pl
import psutil
import pytest
from dapla_pseudo.constants import PseudoFunctionTypes
from dapla_pseudo.v1.models.core import DaeadKeywordArgs, PseudoFunction, PseudoRule
from dapla_pseudo.v1.mutable_dataframe import MutableDataFrame


def rss_mib() -> float:
    return psutil.Process(os.getpid()).memory_info().rss / 1024**2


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
def test_hierarchical_depseudonymization_memory_budget(tmp_path: Path) -> None:
    parquet = tmp_path / "minimal_nested.parquet"
    write_parquet(rows=10_000, items=2, path=parquet)
    dataframe = pl.read_parquet(parquet)
    gc.collect()
    before = rss_mib()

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

    mutable = MutableDataFrame(dataframe, hierarchical=True)
    mutable.match_rules(rules, None)
    rss_increase_mib = rss_mib() - before

    assert rss_increase_mib <= 256, (
        f"hierarchical matching used {rss_increase_mib:.1f} MiB; "
        "budget is 256 MiB"
    )
