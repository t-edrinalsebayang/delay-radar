# delay-radar

Flight departure delay pipeline for Jakarta (CGK) and Bali (DPS).

```
Aviationstack /flights (dep_iata = CGK, DPS)
  -> extract-load (Python)            raw tables: flights, airports, airlines   [bronze]
  -> dbt                              silver_dim_airlines, silver_dim_airports, silver_fct_flights
  -> dbt                              gold_fct_airline_ontime_performance
                                      gold_fct_departure_delays_by_hour
                                      gold_fct_airport_departure_performance
  Airflow runs extract-load, then dbt build (dags/delay_radar_pipeline.py).
```

## Layout

```
delay-radar/
├── extract-load/                    # uv project 1: loader
│   └── src/extract_load/main.py     # production script
├── delay_radar_transformation/      # uv project 2: dbt
│   ├── pyproject.toml               # dbt-core, dbt-clickhouse
│   ├── dbt_project.yml
│   ├── profiles.yml                 # ClickHouse via environment variables
│   └── models/{silver,gold}/
├── dags/
│   └── delay_radar_pipeline.py      # Airflow DAG
├── src/delay_radar/
│   ├── airflow.sh                   # run any Airflow command with project settings
│   └── run_pipeline.sh              # extract-load, then dbt build, no Airflow
├── docker-compose.yml               # local ClickHouse
├── pyproject.toml                   # uv project 3: Airflow
└── .env                             # secrets, git-ignored
```

Airflow, the loader and dbt each have their own environment, so their dependency
pins cannot conflict. The DAG calls the other two through `uv run --project`.

## Run

```bash
docker compose up -d                                   # skip if you use ClickHouse Cloud
bash src/delay_radar/run_pipeline.sh                   # one manual run, no Airflow
bash src/delay_radar/airflow.sh dags test delay_radar_pipeline   # one run through the DAG
bash src/delay_radar/airflow.sh                        # start Airflow (standalone), UI on :8080
```

`airflow.sh` with no arguments runs `airflow standalone`. It creates `airflow_home/`
with a SQLite metadata database and prints the admin login on first start. Unpause the
`delay_radar_pipeline` DAG in the UI to put it on its schedule (`PIPELINE_CRON`).

## Things to know

- **Standalone is for local use.** It runs the scheduler, API server and DAG processor in
  one process on SQLite. A production setup needs Postgres and separate services.
- **API quota.** Each run makes 2 requests (CGK, DPS), and a retry repeats both. Check your
  plan's monthly limit before changing `PIPELINE_CRON`.
- **Sampling.** A run sees only flights that are *active* at that moment, and only the first
  100 per airport. Delay and on-time metrics describe that sample, not full airport traffic.
  A daily run captures a small slice of the day.
- **On-time definition.** Delayed means `departure_delay >= 15` minutes
  (`delay_threshold_minutes` in `dbt_project.yml`). Flights with no delay value are
  excluded from `ontime_rate`.
- **Raw is append-only.** Each run adds a snapshot; silver keeps the latest row per flight.
