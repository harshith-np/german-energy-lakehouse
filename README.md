# German energy market lakehouse

Hourly German power data from SMARD and weather from the Deutscher Wetterdienst (DWD), loaded into
bronze, silver and gold layers with dbt and DuckDB. A small dashboard shows the renewable share and
negative day-ahead prices since January 2023.

## Quick start

You need [uv](https://docs.astral.sh/uv/). No API keys are required.

```sh
uv run lakehouse run
```

This downloads the data, builds and tests every model, and writes `site/index.html`, which opens in
any browser. The first load takes a minute or two. Later runs fetch only new and recently revised data.

| Command | What it does |
|---|---|
| `uv run lakehouse ingest` | Downloads into bronze. `--start 2020-01-01` loads more history, `--full-refresh` fetches everything again |
| `uv run lakehouse build` | Runs dbt seeds, models and tests |
| `uv run lakehouse dashboard` | Renders `site/index.html` |
| `uv run pytest` | Runs the Python tests, offline |

Models start at the dbt variable `start_date` in `dbt/dbt_project.yml`. Change it together with `--start`.

## Layers

| Layer | Content | Storage |
|---|---|---|
| Bronze | Source values as delivered, one new file per run, never changed | `data/bronze/<table>/run=<id>/*.parquet` |
| Silver | Typed, deduplicated, aligned to UTC hours | `data/silver/*.parquet` |
| Gold | Hourly fact table plus daily, monthly and negative-price marts | `data/gold/*.parquet` |

`data/lakehouse.duckdb` holds views over these files. Set `LAKEHOUSE_DIR` to store them elsewhere.

## Definitions

- **Renewable share** is renewable generation divided by total generation, the definition behind the
  Bundesnetzagentur's yearly figure. `renewable_share_of_load` divides by grid load instead.
- **Negative price** means the hourly day-ahead price is below zero. Since 1 October 2025 the market
  trades 15-minute products and the hourly price is their mean. `negative_price_hours_quarterly`
  counts the negative quarter-hours.
- **Days and months** follow German local time. All `_utc` columns are UTC interval starts.

## Tests

dbt checks grains, value ranges, gaps and station keys, and unit tests cover clock changes, revisions
and missing data. Three tests compare the result with independent figures:

- Load minus wind and solar must equal the residual load SMARD publishes, for every hour.
- The hourly price must equal the mean of its four quarter-hours.
- Full years must match the Bundesnetzagentur's
  [published 2024 and 2025 figures](https://www.bundesnetzagentur.de/1087156).

CI runs everything offline on five weeks of real data in `tests/fixtures`. That sample has no full
year, so the yearly comparison only takes effect on a full load. To include one, start the workflow
manually with `live` ticked.

## Daily refresh

`.github/workflows/refresh.yml` loads new data every day at 10:23 UTC, runs all dbt tests and publishes
the dashboard to GitHub Pages. If a download or test fails, the last good dashboard stays online.

To switch it on, push the project to GitHub and choose **Settings > Pages > Source: GitHub Actions**.
Start the first run from the **Actions** tab. GitHub pauses scheduled workflows in public repositories
after 60 days without repository activity.

## Limits

- National weather is the plain mean of 20 DWD stations, not weighted by installed capacity.
- DWD publishes solar radiation about a month late, so recent hours have no radiation value.
- SMARD's JSON endpoints serve its own website and are not a documented API. They may change.
- SMARD revises past data. Runs refetch the latest six weeks; use `--full-refresh` for older changes.

## Data licences

Power data: Bundesnetzagentur | SMARD.de, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Weather data: Deutscher Wetterdienst, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
