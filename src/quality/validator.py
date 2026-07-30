"""
Great Expectations quality gate runner.

Validates a PySpark DataFrame against a named expectation suite.
Raises DataQualityError if any expectations fail, blocking pipeline promotion.
"""
from __future__ import annotations
import json
from pathlib import Path
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from src.utils.logger import get_logger

log = get_logger(__name__)

SUITES_DIR = Path(__file__).parent / "expectations"


class DataQualityError(Exception):
    """Raised when one or more Great Expectations validations fail."""


def run_quality_gate(
    df: DataFrame,
    suite_name: str,
    spark: Optional[SparkSession] = None,
    fail_on_error: bool = True,
) -> dict:
    """
    Validate `df` against the named expectation suite.

    Args:
        df:            PySpark DataFrame to validate.
        suite_name:    Name of the suite JSON file (without .json extension).
        spark:         Active SparkSession (used for pandas conversion).
        fail_on_error: If True, raises DataQualityError on any failure.

    Returns:
        Validation result dict with keys: suite, passed, failed_expectations.
    """
    import great_expectations as ge

    suite_path = SUITES_DIR / f"{suite_name}.json"
    if not suite_path.exists():
        raise FileNotFoundError(f"Expectation suite not found: {suite_path}")

    log.info("Running quality gate", extra={"suite": suite_name})

    # Convert to pandas for GE validation (sample for large frames)
    row_count = df.count()
    sample_df = df.limit(100_000).toPandas() if row_count > 100_000 else df.toPandas()

    ge_df = ge.from_pandas(sample_df)

    with open(suite_path) as f:
        suite = json.load(f)

    results = []
    for expectation in suite.get("expectations", []):
        exp_type = expectation["expectation_type"]
        kwargs   = expectation.get("kwargs", {})
        method   = getattr(ge_df, exp_type, None)
        if method is None:
            log.warning("Unknown expectation type", extra={"type": exp_type})
            continue
        result = method(**kwargs)
        results.append(result)

    failed = [r for r in results if not r["success"]]
    passed = len(results) - len(failed)

    log.info(
        "Quality gate complete",
        extra={"suite": suite_name, "passed": passed, "failed": len(failed)},
    )

    if failed and fail_on_error:
        details = [
            {"expectation": r["expectation_config"]["expectation_type"], "result": r["result"]}
            for r in failed
        ]
        raise DataQualityError(
            f"Quality gate '{suite_name}' failed: {len(failed)} expectation(s) not met.\n"
            + json.dumps(details, indent=2)
        )

    return {"suite": suite_name, "passed": passed, "failed_expectations": failed}
