"""
Agora Terminal -- Dagster Definitions
All software-defined assets for the financial data pipeline
"""
from dagster import (
    Definitions,
    load_assets_from_modules,
    define_asset_job,
    ScheduleDefinition,
    RetryPolicy,
    Backoff,
    DefaultScheduleStatus,
)
from assets import fundamentals, equity, macro, data_quality, cdc, cik_mapping, gold, freshness

duckdb_retry = RetryPolicy(max_retries=3, delay=30, backoff=Backoff.EXPONENTIAL)

all_assets = load_assets_from_modules(
    [fundamentals, equity, macro, data_quality, cdc, cik_mapping, gold, freshness],
)

# Every job that writes to DuckDB ends by publishing the API read snapshot,
# so the API never opens the file the pipeline is writing to.
GOLD = ["gold_dbt_models", "api_read_snapshot"]
fundamentals_job = define_asset_job(name="fundamentals_daily", selection=["silver_equity_fundamentals", *GOLD])
macro_job = define_asset_job(name="macro_daily", selection=["silver_macro_pulse", *GOLD])
equity_job = define_asset_job(name="equity_daily", selection=["silver_equity_ohlcv_daily", *GOLD])
data_quality_job = define_asset_job(name="data_quality_daily", selection=["silver_data_quality", "gold_data_quality"])
cdc_job = define_asset_job(name="cdc_instruments", selection=["silver_instruments_cdc", "api_read_snapshot"])
cik_job = define_asset_job(name="cik_mapping_weekly", selection=["silver_cik_mapping", "api_read_snapshot"])
gold_job = define_asset_job(name="gold_refresh", selection=GOLD)
freshness_job = define_asset_job(name="freshness_check", selection=["data_freshness"])

fundamentals_schedule = ScheduleDefinition(job=fundamentals_job, cron_schedule="0 2 * * *", name="fundamentals_daily_schedule")
macro_schedule = ScheduleDefinition(job=macro_job, cron_schedule="0 1 * * *", name="macro_daily_schedule")
equity_schedule = ScheduleDefinition(job=equity_job, cron_schedule="0 0 * * *", name="equity_daily_schedule")
data_quality_schedule = ScheduleDefinition(job=data_quality_job, cron_schedule="0 12 * * *", name="data_quality_daily_schedule")
cdc_schedule = ScheduleDefinition(job=cdc_job, cron_schedule="*/15 * * * *", name="cdc_instruments_schedule")
cik_schedule = ScheduleDefinition(job=cik_job, cron_schedule="0 4 * * 0", name="cik_mapping_weekly_schedule")
# After the 00:00-02:00 UTC ingestion jobs have had time to finish (fundamentals takes ~30 min)
freshness_schedule = ScheduleDefinition(job=freshness_job, cron_schedule="0 6 * * *", name="freshness_daily_schedule",
                                        default_status=DefaultScheduleStatus.RUNNING)

defs = Definitions(
    assets=all_assets,
    jobs=[fundamentals_job, macro_job, equity_job, data_quality_job, cdc_job, cik_job, gold_job, freshness_job],
    schedules=[fundamentals_schedule, macro_schedule, equity_schedule, data_quality_schedule, cdc_schedule, cik_schedule, freshness_schedule],
)