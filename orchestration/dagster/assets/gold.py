"""
Gold layer + API read snapshot.

DuckDB allows a single writer, and a writer blocks readers in other processes.
To keep the API from ever hitting lock errors, the pipeline writes to the main
database file and then publishes a point-in-time copy that only the API reads.

  silver_* assets  ->  gold_dbt_models (dbt run)  ->  api_read_snapshot (copy)
"""
import os
import shutil
import subprocess

import duckdb
from dagster import AssetExecutionContext, AssetKey, Backoff, RetryPolicy, asset

DUCKDB_PATH = os.getenv("DUCKDB_PATH", "/app/transform/dbt/agora.duckdb")
# The file must be named agora.duckdb: DuckDB names the catalog after the file,
# and queries reference tables as agora.main.<table>.
SNAPSHOT_PATH = os.getenv("DUCKDB_SNAPSHOT_PATH", "/app/snapshot/agora.duckdb")
DBT_BIN = os.getenv("DBT_BIN", "/opt/dbt/bin/dbt")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/app/transform/dbt")
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/app/transform/dbt/agora")

duckdb_retry = RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL)


def _dbt(context: AssetExecutionContext, *args: str) -> None:
    cmd = [
        DBT_BIN, "run", *args,
        "--target", "docker",
        "--profiles-dir", DBT_PROFILES_DIR,
        "--project-dir", DBT_PROJECT_DIR,
    ]
    context.log.info("Running: " + " ".join(cmd))
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    for line in result.stdout.splitlines()[-15:]:
        context.log.info(line)
    if result.returncode != 0:
        context.log.error(result.stderr[-4000:])
        raise RuntimeError(f"dbt exited with code {result.returncode}")


@asset(
    group_name="gold",
    deps=[
        AssetKey("silver_equity_ohlcv_daily"),
        AssetKey("silver_equity_fundamentals"),
        AssetKey("silver_macro_pulse"),
    ],
    retry_policy=duckdb_retry,
    description="Rebuild dbt Gold models (fct_prices full refresh, then everything else)",
)
def gold_dbt_models(context: AssetExecutionContext) -> None:
    # fct_prices is incremental/append; a full refresh keeps it free of duplicates
    # after Silver rebuilds. Same sequence scripts/startup.ps1 used to run by hand.
    _dbt(context, "--select", "fct_prices", "--full-refresh")
    _dbt(context, "--exclude", "fct_prices")


def publish_read_snapshot(src: str = DUCKDB_PATH, dst: str = SNAPSHOT_PATH) -> int:
    """Copy src to dst atomically. Returns the snapshot size in bytes."""
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    tmp = dst + ".tmp"
    # Holding a write connection blocks other writers for the duration of the
    # copy; CHECKPOINT flushes the WAL so the main file alone is consistent.
    conn = duckdb.connect(src)
    try:
        conn.execute("CHECKPOINT")
        shutil.copyfile(src, tmp)
    finally:
        conn.close()
    # Atomic on the same filesystem: readers see the old file or the new one,
    # never a partial copy. Open handles to the old file stay valid.
    os.replace(tmp, dst)
    return os.path.getsize(dst)


@asset(
    group_name="gold",
    deps=[
        AssetKey("gold_dbt_models"),
        AssetKey("silver_instruments_cdc"),
        AssetKey("silver_cik_mapping"),
    ],
    retry_policy=duckdb_retry,
    description="Publish a read-only copy of the warehouse for the API",
)
def api_read_snapshot(context: AssetExecutionContext) -> dict:
    size = publish_read_snapshot()
    context.log.info(f"Published {SNAPSHOT_PATH} ({size / 1e6:.1f} MB)")
    return {"path": SNAPSHOT_PATH, "bytes": size}
