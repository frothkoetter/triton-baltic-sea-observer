"""Optional PySpark checks on Iceberg tables (CML Spark 3.4+)."""

from __future__ import annotations

import os

from contract_model import DataContract
from trino_checks import CheckResult, _sql_for_rule


def _spark_session():
    try:
        from pyspark.sql import SparkSession
    except ImportError as exc:
        raise RuntimeError(
            "pyspark not installed — pip install pyspark or set DQ_EXECUTION_MODE=trino"
        ) from exc

    app = os.environ.get("DQ_SPARK_APP_NAME", "triton-contract-dq")
    builder = (
        SparkSession.builder.appName(app)
        .enableHiveSupport()
    )
    extra = os.environ.get("DQ_SPARK_CONF_JSON", "").strip()
    if extra:
        import json

        for k, v in json.loads(extra).items():
            builder = builder.config(k, v)
    catalog = os.environ.get("TRINO_CATALOG", "iceberg")
    schema = os.environ.get("TRINO_SCHEMA", "defense")
    builder = builder.config(
        "spark.sql.defaultCatalog", os.environ.get("DQ_SPARK_CATALOG", catalog)
    )
    return builder.getOrCreate()


def _run_spark_sql(spark, sql: str) -> bool:
    """Expect scalar ok column (1 = pass)."""
    df = spark.sql(sql)
    row = df.collect()[0]
    val = row[0]
    if val is None:
        return False
    return int(val) != 0


def run_spark_checks(contract: DataContract) -> list[CheckResult]:
    spark = _spark_session()
    results: list[CheckResult] = []

    for rule in contract.quality:
        sql = _sql_for_rule(contract, rule)
        if not sql:
            results.append(
                CheckResult(rule.name, False, "No SQL mapping for rule", rule.severity)
            )
            continue
        # Spark SQL uses same catalog.schema.table names when configured
        try:
            ok = _run_spark_sql(spark, sql)
            results.append(
                CheckResult(
                    rule.name,
                    ok,
                    sql if not ok else "passed",
                    rule.severity,
                )
            )
        except Exception as exc:
            results.append(CheckResult(rule.name, False, str(exc), rule.severity))

    return results