"""Render the dashboard: one self-contained HTML file with the gold marts embedded as JSON."""

import json
from pathlib import Path

import duckdb

from .config import PROJECT_ROOT

TEMPLATE = PROJECT_ROOT / "dashboard" / "template.html"
PLACEHOLDER = "/*DATA*/null"

QUERIES = {
    "months": """
        select strftime(month_local, '%Y-%m') as month, is_complete, hours, price_hours,
               round(generation_mwh) as generation, round(renewable_mwh) as renewable,
               round(load_mwh) as load, avg_price_eur_mwh as price,
               negative_price_hours as negative, min_price_eur_mwh as min_price,
               solar_value_eur as solar_value, solar_priced_mwh as solar_mwh
        from '{gold}/agg_power_monthly.parquet' order by 1""",
    "by_hour": """
        select strftime(month_local, '%Y-%m') as month, hour_of_day_local as hour,
               price_hours as hours, negative_price_hours as negative
        from '{gold}/agg_negative_prices_by_hour.parquet' order by all""",
    "by_share": """
        select strftime(month_local, '%Y-%m') as month, share_bucket as bucket,
               price_hours as hours, negative_price_hours as negative
        from '{gold}/agg_negative_prices_by_renewable_share.parquet' order by all""",
    "by_weather": """
        select strftime(month_local, '%Y-%m') as month, wind_bin as wind, radiation_bin as sun,
               price_hours as hours, negative_price_hours as negative
        from '{gold}/agg_negative_prices_by_weather.parquet' order by all""",
    "through": """
        select strftime(max(hour_local) filter (where generation_mwh is not null) + interval 1 hour,
                        '%Y-%m-%d %H:%M') as power,
               strftime(max(date_local) filter (where global_radiation_w_m2 is not null),
                        '%Y-%m-%d') as weather
        from '{gold}/fct_power_hourly.parquet'""",
}


def load(gold: Path) -> dict[str, list[dict]]:
    data = {}
    with duckdb.connect() as con:
        for name, sql in QUERIES.items():
            cursor = con.execute(sql.format(gold=gold.as_posix()))
            columns = [c[0] for c in cursor.description]
            data[name] = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    if not data["months"]:
        raise RuntimeError(f"no monthly data in {gold}, run `lakehouse build` first")
    return data


def render(gold: Path, out: Path) -> Path:
    template = TEMPLATE.read_text(encoding="utf-8")
    if template.count(PLACEHOLDER) != 1:
        raise RuntimeError(f"{TEMPLATE} must contain {PLACEHOLDER} exactly once")
    # default=float turns Decimal sums into numbers; "<\/" cannot close the script element early.
    payload = json.dumps(load(gold), default=float, separators=(",", ":")).replace("</", "<\\/")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(template.replace(PLACEHOLDER, payload), encoding="utf-8")
    return out
