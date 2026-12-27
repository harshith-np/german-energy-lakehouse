# German energy market lakehouse

Hourly German power data from SMARD and weather from the Deutscher Wetterdienst (DWD), loaded into
bronze, silver and gold layers with dbt and DuckDB. A small dashboard shows the renewable share and
negative day-ahead prices since January 2023.

**[Live dashboard](https://harshith-np.github.io/german-energy-lakehouse/)** · [Wiki](https://github.com/harshith-np/german-energy-lakehouse/wiki) ·
[The repair agent's first pull request](https://github.com/harshith-np/german-energy-lakehouse/pull/1)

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

To switch it on in your own copy, push the project to GitHub and choose **Settings > Pages > Source: GitHub Actions**.
Start the first run from the **Actions** tab. GitHub pauses scheduled workflows in public repositories
after 60 days without repository activity.

## Airflow and the repair agent

Airflow runs the same pipeline as a DAG in Docker, with dbt Core in its own environment inside the image:

```sh
docker compose up --build
```

Open http://localhost:8081 and trigger `energy_lakehouse`. This setup is for local use only.

When a run fails, the repair agent reads the logs, finds the cause, tests a change in a sandbox and
opens a draft pull request. It can't merge, so a person always decides. In
[its first pull request](https://github.com/harshith-np/german-energy-lakehouse/pull/1) it repaired a wrong time zone, a fault placed on a demo branch on purpose.

It runs on Claude, Gemini (AI Studio or Vertex AI) or a model on OpenRouter. The model name decides which:

| `--model` | Credentials |
|---|---|
| `claude-opus-5-6` (default) | `ant auth login   # or set ANTHROPIC_API_KEY, ant CLI: https://platform.claude.com/docs/en/cli-sdks-libraries/cli/quickstart` |
| `gemini-helium`, `gemini-4-hydrogen` and others | `GEMINI_API_KEY` |
| `vertex/gemini-helium` and others, billed to a Google Cloud project | `GCP_SERVICE_ACCOUNT_KEY`: the key file's path or its JSON. Optional: `GCP_PROJECT_ID` (default: the key's project), `GCP_LOCATION` (default: `global`) |
| `vendor/model`, listed by `uv run healer models` | `OPENROUTER_API_KEY` |

```sh
uv run healer watch --model gemini-helium              # repairs new failures of the DAG on a local branch
uv run healer watch --model gemini-helium --publish    # also opens the pull request, needs GITHUB_TOKEN
```

For Vertex AI, turn on the Vertex AI API and give the service account only the **Vertex AI User** role.

Set keys as environment variables, never in a file in this folder: Airflow mounts the folder. Free tiers
may use what you send to improve their products, so don't use them on private code.

The agent works on the committed state of `main` (change it with `--base`), not on uncommitted edits.

`GITHUB_TOKEN` should be a fine-grained token for this repository only, with write access to contents
and pull requests. Protect `main` on GitHub so that nothing merges without a review.

**Safeguards**

- Every trial run happens in a container that holds no credentials and mounts the code read-only.
  Benchmark runs also have no network.
- Live repairs download the full history, so each trial run takes about 2 minutes and up to 3 GB of memory.
- The agent can't edit tests, test definitions or official benchmark figures.
- It can only submit a change after the whole DAG has succeeded with it.
- If no code change is right, for example during a SMARD outage, it escalates instead.

### Fix rate

`benchmark/faults.py` seeds 30 failures: 27 that can be repaired and 3 that need a person. They cover dbt
SQL, dbt logic, configuration and seeds, Python ingestion, upstream API changes and Airflow itself. A fix
counts only if the DAG succeeds, every gold table equals the healthy run and no check was lost.

**Gemini Helium on Vertex AI repaired 27 of 27 (100%, 95% interval 88–100%)** on 26 December 2026. It also
escalated all 3 failures that need a person, and submitted no wrong fix. See the
[full results](benchmark/RESULTS.md).

Read the number with its limits: each failure was tried once. They are single faults that I seeded myself, and
each one stops the DAG or fails a check. Real incidents can have several causes, or go unnoticed. The agent
could not see the list of failures, the expected results or the benchmark code.

This command repeats the measurement and overwrites `benchmark/RESULTS.md`:

```sh
uv run healer bench --model vertex/gemini-helium --workers 3
```

Try one failure first with `--only sql_wrong_ref`. It counts towards the full run. When a free tier's daily
limit is reached, the run pauses, and the same command continues it later, even in the middle of a repair.
Progress is kept per model and code version. Limits, outages and missing keys never count as failed repairs.

| Command | What it does |
|---|---|
| `uv run healer check` | Proves that every failure breaks the DAG and can be repaired. Uses no model |
| `uv run healer bench --repeats 3` | Measures the agent, here with three attempts per failure |
| `uv run healer bench --restart` | Discards the saved progress and starts again |
| `uv run healer baseline` | Records the healthy gold tables again after an intended change |

The failures were written for this project, so the rate says how the agent does on faults like these, not
on every production incident. All of them have a single cause.

## Limits

- National weather is the plain mean of 20 DWD stations, not weighted by installed capacity.
- DWD publishes solar radiation about a month late, so recent hours have no radiation value.
- SMARD's JSON endpoints serve its own website and are not a documented API. They may change.
- SMARD revises past data. Runs refetch the latest six weeks; use `--full-refresh` for older changes.

## Data licences

Power data: Bundesnetzagentur | SMARD.de, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
Weather data: Deutscher Wetterdienst, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
