"""
Data freshness checks + email alerting.

The data_quality assets check the *shape* of the data; they kept passing for
months while prices silently stopped updating. This asset checks *recency*,
reading the API snapshot -- exactly what users see -- so it also catches the
snapshot itself going stale. Any failed check emails an alert and fails the run.
"""
import os
import time
from datetime import date, datetime, timedelta

import duckdb
import requests
from dagster import AssetExecutionContext, Failure, MetadataValue, Output, asset

SNAPSHOT_PATH = os.getenv("DUCKDB_SNAPSHOT_PATH", "/app/snapshot/agora.duckdb")

RESEND_API_KEY = os.getenv("RESEND_API_KEY", "")
ALERT_FROM_EMAIL = os.getenv("ALERT_FROM_EMAIL", "alerts@agora-terminal.com")
ALERT_TO_EMAIL = os.getenv("ALERT_TO_EMAIL", "")

# Thresholds (env-overridable, e.g. to force a failure when testing)
MAX_PRICE_LAG_WEEKDAYS = int(os.getenv("FRESHNESS_MAX_PRICE_LAG_WEEKDAYS", "2"))
MIN_LATEST_DAY_COVERAGE = float(os.getenv("FRESHNESS_MIN_LATEST_DAY_COVERAGE", "0.9"))
MAX_MACRO_FETCH_AGE_HOURS = int(os.getenv("FRESHNESS_MAX_MACRO_FETCH_AGE_HOURS", "48"))
MIN_FUNDAMENTALS_FRESH_SHARE = float(os.getenv("FRESHNESS_MIN_FUNDAMENTALS_FRESH_SHARE", "0.9"))
MAX_SNAPSHOT_AGE_HOURS = int(os.getenv("FRESHNESS_MAX_SNAPSHOT_AGE_HOURS", "2"))


def weekdays_between(last: date, today: date) -> int:
    """Weekdays strictly after `last` and strictly before `today`.

    Data through Friday checked on Monday -> 0 (nothing missing yet).
    US market holidays are not modelled; the default threshold of 2 absorbs them.
    """
    n, d = 0, last + timedelta(days=1)
    while d < today:
        if d.weekday() < 5:
            n += 1
        d += timedelta(days=1)
    return n


def send_alert(subject: str, body: str) -> bool:
    """Email via Resend. Returns False (never raises) if not configured or it fails."""
    if not RESEND_API_KEY or not ALERT_TO_EMAIL:
        return False
    try:
        res = requests.post(
            "https://api.resend.com/emails",
            headers={"Authorization": f"Bearer {RESEND_API_KEY}"},
            json={
                "from": ALERT_FROM_EMAIL,
                "to": [ALERT_TO_EMAIL],
                "subject": f"[Agora] {subject}",
                "text": body,
            },
            timeout=15,
        )
        return res.status_code == 200
    except requests.RequestException:
        return False


def run_checks(today: date | None = None) -> list[dict]:
    today = today or date.today()
    now = datetime.now()
    checks: list[dict] = []

    def check(name: str, ok: bool, detail: str) -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    age_h = (time.time() - os.path.getmtime(SNAPSHOT_PATH)) / 3600
    check("api_snapshot_age", age_h <= MAX_SNAPSHOT_AGE_HOURS,
          f"snapshot published {age_h:.1f}h ago (max {MAX_SNAPSHOT_AGE_HOURS}h)")

    conn = duckdb.connect(SNAPSHOT_PATH, read_only=True)
    try:
        last_price, total_syms = conn.execute(
            "SELECT max(trade_date), count(DISTINCT symbol) FROM agora.main_gold.fct_prices"
        ).fetchone()
        latest_syms = conn.execute(
            "SELECT count(DISTINCT symbol) FROM agora.main_gold.fct_prices WHERE trade_date = ?",
            [last_price],
        ).fetchone()[0]
        last_silver = conn.execute(
            "SELECT max(trade_date) FROM agora.main.silver_equity_ohlcv_daily"
        ).fetchone()[0]
        macro_fetched = conn.execute(
            "SELECT max(fetched_at) FROM agora.main.silver_macro_pulse"
        ).fetchone()[0]
        fund_total, fund_fresh = conn.execute(
            "SELECT count(*), count(*) FILTER (WHERE updated_at > now() - INTERVAL 7 DAY) "
            "FROM agora.main.silver_equity_fundamentals"
        ).fetchone()
    finally:
        conn.close()

    lag = weekdays_between(last_price, today)
    check("gold_prices_recency", lag <= MAX_PRICE_LAG_WEEKDAYS,
          f"fct_prices through {last_price}, {lag} trading day(s) missing (max {MAX_PRICE_LAG_WEEKDAYS})")

    check("gold_matches_silver", last_price >= last_silver,
          f"gold through {last_price}, silver through {last_silver} (dbt not run if gold is behind)")

    coverage = latest_syms / total_syms if total_syms else 0
    check("latest_day_coverage", coverage >= MIN_LATEST_DAY_COVERAGE,
          f"{latest_syms}/{total_syms} symbols have a price on {last_price} "
          f"({coverage:.0%}, min {MIN_LATEST_DAY_COVERAGE:.0%})")

    macro_age_h = (now - macro_fetched).total_seconds() / 3600 if macro_fetched else float("inf")
    check("macro_fetch_recency", macro_age_h <= MAX_MACRO_FETCH_AGE_HOURS,
          f"FRED last fetched {macro_age_h:.0f}h ago (max {MAX_MACRO_FETCH_AGE_HOURS}h)")

    share = fund_fresh / fund_total if fund_total else 0
    check("fundamentals_recency", share >= MIN_FUNDAMENTALS_FRESH_SHARE,
          f"{fund_fresh}/{fund_total} symbols updated in last 7 days "
          f"({share:.0%}, min {MIN_FUNDAMENTALS_FRESH_SHARE:.0%})")

    return checks


@asset(
    group_name="data_quality",
    description="Fail and email an alert if served data stops updating",
)
def data_freshness(context: AssetExecutionContext) -> Output[dict]:
    try:
        checks = run_checks()
    except Exception as e:  # unreadable snapshot is itself a freshness failure
        checks = [{"name": "snapshot_readable", "ok": False, "detail": f"{type(e).__name__}: {e}"}]

    for c in checks:
        (context.log.info if c["ok"] else context.log.error)(
            f"[{'PASS' if c['ok'] else 'FAIL'}] {c['name']}: {c['detail']}"
        )

    failed = [c for c in checks if not c["ok"]]
    if failed:
        body = "Data freshness check failed:\n\n" + "\n".join(
            f"- {c['name']}: {c['detail']}" for c in failed
        ) + "\n\nAll checks:\n" + "\n".join(
            f"  [{'PASS' if c['ok'] else 'FAIL'}] {c['name']}: {c['detail']}" for c in checks
        )
        sent = send_alert(f"Stale data: {len(failed)} freshness check(s) failed", body)
        context.log.warning("Alert email sent" if sent else
                            "Alert email NOT sent (RESEND_API_KEY / ALERT_TO_EMAIL unset or send failed)")
        raise Failure(description=body, metadata={"alert_sent": MetadataValue.bool(sent)})

    return Output(
        value={"checks": checks},
        metadata={c["name"]: MetadataValue.text(c["detail"]) for c in checks},
    )
