# Plan: reduce memory use of hierarchical matching

## Problem

In `src/dapla_pseudo/v1/mutable_dataframe.py`, `match_rules` in the hierarchical branch converts matched Polars columns into Python objects (`to_list()`) before traversing them. This roughly doubles RSS for the matched data, and the original code measures about 70% increase on the nested test and about 54% on the wide test.

## Goal

Keep matched nested data in Polars. Convert only the leaf values that go into pseudo-service requests to Python, and write results back with Polars expressions.

Target: the performance tests in `tests/v1/performance/test_hierarchical_memory.py` pass with the 25% budget.

## Constraints

- Keep the public interface of `MutableDataFrame` (`match_rules`, `get_matched_fields`, `update`, `to_polars`) so `utils.py` and `baseclasses.py` do not change.
- No chunking or pipeline refactor.
- No comments in code; keep the code simple and readable. Ideally the code will become simpler than it currently is.
- Check Polars APIs against the documentation before using them (Polars version in `.venv` is 2.1.0).

## Verification

- Unit tests: `.venv/bin/python -m pytest tests/v1/unit/test_mutable_dataframe.py`. These must all pass, and each hierarchical test must still produce the same output as before.
- Correctness: for a fixed dataset and rules, compare the output DataFrame of the new implementation with the original implementation (for example, with `pl.testing.assert_frame_equal`).
- Memory: `.venv/bin/python -m pytest tests/v1/performance/test_hierarchical_memory.py -m performance -s`. Both tests must stay under the 25% budget. Run each several times, because RSS varies by about 1 to 2 percentage points between runs.

