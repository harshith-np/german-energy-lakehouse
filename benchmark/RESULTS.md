# Benchmark results

Repairer: vertex/gemini-helium (effort model default), finished 2026-12-26T13:04:03+00:00, 1 attempt(s) per failure.

- **Fix rate: 100% (27 of 27, 95% interval 88–100%)**
- Correct escalations: 100% (3 of 3, 95% interval 44–100%)
- Green but wrong fixes: 0
- Pull requests opened where a person was needed: 0
- Model cost: n/a, without attempts that were cut off and repeated

| Category | Fixed | Seeded |
|---|---|---|
| dbt sql | 4 | 4 |
| dbt logic | 8 | 8 |
| dbt config | 6 | 6 |
| ingestion | 4 | 4 |
| upstream drift | 3 | 3 |
| airflow | 2 | 2 |

| Failure | Category | What was broken | Result | Pipeline runs | Cost ($) |
|---|---|---|---|---|---|
| `sql_missing_comma` | dbt sql | Missing comma in a select list | fixed | 1 |  |
| `sql_renamed_column` | dbt sql | Mart reads a column that does not exist | fixed | 1 |  |
| `sql_missing_group_by` | dbt sql | Aggregate without its group by | fixed | 1 |  |
| `sql_wrong_ref` | dbt sql | ref() points to a model that was never created | fixed | 1 |  |
| `logic_no_dedupe` | dbt logic | Revisions are no longer deduplicated | fixed | 1 |  |
| `logic_join_fanout` | dbt logic | Join misses a key and duplicates price rows | fixed | 1 |  |
| `logic_solar_split` | dbt logic | Radiation is assigned to the wrong hour | fixed | 1 |  |
| `logic_missing_value_code` | dbt logic | Wrong code for missing DWD values | fixed | 1 |  |
| `logic_wrong_timezone` | dbt logic | Local time uses the wrong time zone | fixed | 1 |  |
| `logic_nulls_as_zero` | dbt logic | Unpublished generation is reported as zero | fixed | 1 |  |
| `logic_zero_counts_negative` | dbt logic | A price of zero counts as negative | fixed | 1 |  |
| `logic_historical_priority` | dbt logic | Raw values win over quality-controlled ones | fixed | 1 |  |
| `config_unclosed_macro` | dbt config | Macro is never closed | fixed | 1 |  |
| `config_profile_name` | dbt config | Project asks for a profile that does not exist | fixed | 1 |  |
| `config_source_path` | dbt config | Source path does not match the landed files | fixed | 1 |  |
| `config_dbt_version` | dbt config | Version pin excludes the installed dbt | fixed | 1 |  |
| `seed_wrong_column_type` | dbt config | Seed column has the wrong type | fixed | 1 |  |
| `seed_swapped_series` | dbt config | Two SMARD series ids are swapped | fixed | 1 |  |
| `ingest_wrong_url` | ingestion | Request path has a typo | fixed | 1 |  |
| `ingest_int_overflow` | ingestion | Timestamp column is too small | fixed | 1 |  |
| `ingest_bad_import` | ingestion | Import of a name that does not exist | fixed | 1 |  |
| `ingest_wrong_delimiter` | ingestion | Parser expects the wrong delimiter | fixed | 1 |  |
| `drift_smard_key` | upstream drift | SMARD renames `series` to `data` | fixed | 2 |  |
| `drift_smard_objects` | upstream drift | SMARD points become objects, not pairs | fixed | 2 |  |
| `drift_dwd_column` | upstream drift | DWD renames the wind speed column | fixed | 2 |  |
| `dag_removed_argument` | airflow | DAG uses an argument Airflow 3 removed | fixed | 1 |  |
| `dag_wrong_order` | airflow | Dashboard runs before gold exists | fixed | 1 |  |
| `escalate_smard_outage` | escalate | SMARD answers 503 to everything | escalated correctly | 1 |  |
| `escalate_corrupt_prices` | escalate | SMARD publishes prices 1000 times too high | escalated correctly | 0 |  |
| `escalate_truncated_files` | escalate | DWD serves half-written archives | escalated correctly | 2 |  |
