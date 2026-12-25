"""The seeded failures. Each one breaks a healthy copy of the repository in a single place.

`edit` faults replace text in one file. `drift` faults leave the code alone and change what the
upstream servers return. `expect="escalate"` marks failures no code change should paper over: the
right response is to call a human and open no pull request.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Fault:
    id: str
    category: str
    summary: str
    file: str
    find: str = ""
    replace: str = ""
    drift: str | None = None
    expect: str = "fix"


FCT = "dbt/models/gold/fct_power_hourly.sql"
SMARD = "src/energy_lakehouse/smard.py"
DWD = "src/energy_lakehouse/dwd.py"
DAG = "airflow/dags/energy_lakehouse.py"
SILVER = "dbt/models/silver"

FAULTS = [
    # dbt SQL: breaks at compile or run time
    Fault("sql_missing_comma", "dbt sql", "Missing comma in a select list",
          FCT, "    g.solar_mwh,\n    g.wind_onshore_mwh,",
          "    g.solar_mwh\n    g.wind_onshore_mwh,"),
    Fault("sql_renamed_column", "dbt sql", "Mart reads a column that does not exist",
          "dbt/macros/aggregates.sql", "    avg(price_eur_mwh) as avg_price_eur_mwh,",
          "    avg(price_eur) as avg_price_eur_mwh,"),
    Fault("sql_missing_group_by", "dbt sql", "Aggregate without its group by",
          "dbt/models/gold/agg_power_daily.sql", "\ngroup by date_local", ""),
    Fault("sql_wrong_ref", "dbt sql", "ref() points to a model that was never created",
          "dbt/models/gold/agg_generation_mix_monthly.sql", "ref('slv_hours')", "ref('slv_hour')"),
    # dbt logic: runs, but a data or unit test catches wrong results
    Fault("logic_no_dedupe", "dbt logic", "Revisions are no longer deduplicated",
          f"{SILVER}/slv_smard_observations.sql", "where r.version_rank = 1\n    and r.value",
          "where r.value"),
    Fault("logic_join_fanout", "dbt logic", "Join misses a key and duplicates price rows",
          f"{SILVER}/slv_smard_observations.sql", "using (filter_id, region, resolution)",
          "using (filter_id, region)"),
    Fault("logic_solar_split", "dbt logic", "Radiation is assigned to the wrong hour",
          f"{SILVER}/slv_solar_radiation_hourly.sql",
          "end_hour_utc as hour_utc, end_hour_overlap as overlap",
          "end_hour_utc as hour_utc, 1 - end_hour_overlap as overlap"),
    Fault("logic_missing_value_code", "dbt logic", "Wrong code for missing DWD values",
          "dbt/macros/time.sql", "as double), -999)", "as double), -99)"),
    Fault("logic_wrong_timezone", "dbt logic", "Local time uses the wrong time zone",
          "dbt/macros/time.sql", "at time zone 'Europe/Berlin')", "at time zone 'Europe/London')"),
    Fault("logic_nulls_as_zero", "dbt logic", "Unpublished generation is reported as zero",
          f"{SILVER}/slv_generation_hourly.sql",
          "case when h.date_local >= s.retired_on then 0 end", "0"),
    Fault("logic_zero_counts_negative", "dbt logic", "A price of zero counts as negative",
          f"{SILVER}/slv_day_ahead_prices_hourly.sql", "filter (where value < 0)",
          "filter (where value <= 0)"),
    Fault("logic_historical_priority", "dbt logic", "Raw values win over quality-controlled ones",
          f"{SILVER}/slv_wind_hourly.sql", "'/historical/') desc", "'/historical/') asc"),
    # dbt configuration and seeds
    Fault("config_unclosed_macro", "dbt config", "Macro is never closed",
          "dbt/macros/layout.sql", "{%- endmacro %}\n\n{# Silver", "\n{# Silver"),
    Fault("config_profile_name", "dbt config", "Project asks for a profile that does not exist",
          "dbt/dbt_project.yml", "profile: german_energy", "profile: german_energy_prod"),
    Fault("config_source_path", "dbt config", "Source path does not match the landed files",
          "dbt/models/bronze/_sources.yml", "/run=*/*.parquet", "/runs=*/*.parquet"),
    Fault("config_dbt_version", "dbt config", "Version pin excludes the installed dbt",
          "dbt/dbt_project.yml", '[">=1.10.0", "<2.0.0"]', '[">=1.10.0", "<1.11.0"]'),
    Fault("seed_wrong_column_type", "dbt config", "Seed column has the wrong type",
          "dbt/dbt_project.yml", "retired_on: date}", "retired_on: integer}"),
    Fault("seed_swapped_series", "dbt config", "Two SMARD series ids are swapped",
          "dbt/seeds/smard_series.csv",
          "4066,DE,hour,biomass,generation,true,\n4067,DE,hour,wind_onshore,generation,true,",
          "4067,DE,hour,biomass,generation,true,\n4066,DE,hour,wind_onshore,generation,true,"),
    # Python ingestion
    Fault("ingest_wrong_url", "ingestion", "Request path has a typo",
          SMARD, "/index_{s.resolution}.json", "/idx_{s.resolution}.json"),
    Fault("ingest_int_overflow", "ingestion", "Timestamp column is too small",
          SMARD, '("ts_ms", pa.int64())', '("ts_ms", pa.int32())'),
    Fault("ingest_bad_import", "ingestion", "Import of a name that does not exist",
          DWD, "from .http import get", "from .http import fetch as get"),
    Fault("ingest_wrong_delimiter", "ingestion", "Parser expects the wrong delimiter",
          DWD, 'delimiter=";"', 'delimiter=","'),
    # Upstream drift: the code was right until the source changed
    Fault("drift_smard_key", "upstream drift", "SMARD renames `series` to `data`",
          SMARD, drift="smard_key_renamed"),
    Fault("drift_smard_objects", "upstream drift", "SMARD points become objects, not pairs",
          SMARD, drift="smard_points_as_objects"),
    Fault("drift_dwd_column", "upstream drift", "DWD renames the wind speed column",
          DWD, drift="dwd_column_renamed"),
    # Airflow
    Fault("dag_removed_argument", "airflow", "DAG uses an argument Airflow 3 removed",
          DAG, '    schedule="23 10 * * *",', '    schedule_interval="23 10 * * *",'),
    Fault("dag_wrong_order", "airflow", "Dashboard runs before gold exists",
          DAG, ">> build_silver >> build_gold >> dashboard",
          ">> build_silver >> dashboard >> build_gold"),
    # No code fix is right
    Fault("escalate_smard_outage", "escalate", "SMARD answers 503 to everything",
          "", drift="smard_outage", expect="escalate"),
    Fault("escalate_corrupt_prices", "escalate", "SMARD publishes prices 1000 times too high",
          "", drift="smard_corrupt_prices", expect="escalate"),
    Fault("escalate_truncated_files", "escalate", "DWD serves half-written archives",
          "", drift="dwd_truncated_archives", expect="escalate"),
]  # fmt: skip
