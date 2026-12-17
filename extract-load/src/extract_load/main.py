"""Extract-Load stage: Aviationstack /flights -> ClickHouse raw (bronze) tables.

One API call per departure airport. The flights payload also carries the airline
and airport attributes, so the `airlines` and `airports` raw tables are derived
from the same response (no extra API calls, which matters on a metered plan).

Raw tables are append-only. Every run adds a new snapshot stamped with
`ingested_at`; deduplication happens in the dbt silver layer.
"""

import os
from datetime import datetime, timezone

import clickhouse_connect
import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv()

DEPARTURE_AIRPORTS_IATA = ["CGK", "DPS"]

# Bronze table specs: column -> ClickHouse type, plus the sorting key.
# Sorting-key columns must be non-Nullable.
RAW_TABLES = {
    "flights": {
        "columns": {
            "flight_date": "String",
            "departure_airport_iata": "String",
            "flight_status": "Nullable(String)",
            "departure_delay": "Nullable(Int32)",
            "scheduled_departure": "Nullable(String)",
            "estimated_departure": "Nullable(String)",
            "actual_departure": "Nullable(String)",
            "flight_number": "Nullable(String)",
            "flight_iata": "Nullable(String)",
            "airline_iata": "Nullable(String)",
            "airline_name": "Nullable(String)",
            "arrival_airport_iata": "Nullable(String)",
            "ingested_at": "DateTime64(3, 'UTC')",
        },
        "order_by": "(flight_date, departure_airport_iata, ingested_at)",
    },
    "airports": {
        "columns": {
            "iata_code": "String",
            "airport_name": "Nullable(String)",
            "icao_code": "Nullable(String)",
            "timezone": "Nullable(String)",
            "ingested_at": "DateTime64(3, 'UTC')",
        },
        "order_by": "(iata_code, ingested_at)",
    },
    "airlines": {
        "columns": {
            "iata_code": "String",
            "airline_name": "Nullable(String)",
            "icao_code": "Nullable(String)",
            "ingested_at": "DateTime64(3, 'UTC')",
        },
        "order_by": "(iata_code, ingested_at)",
    },
}

# Non-Nullable String columns get '' instead of NULL when the API omits a value.
NON_NULL_DEFAULTS = {
    "flight_date": "",
    "departure_airport_iata": "",
    "iata_code": "",
}


# --------------------------------------------------------------------- ClickHouse
def get_client():
    """Create the database if needed, then return a client bound to it."""
    conn = dict(
        host=os.getenv("CLICKHOUSE_HOST"),
        port=int(os.getenv("CLICKHOUSE_PORT")),
        username=os.getenv("CLICKHOUSE_USERNAME"),
        password=str(os.getenv("CLICKHOUSE_PASSWORD")),
    )
    database = os.getenv("CLICKHOUSE_DATABASE")

    admin = clickhouse_connect.get_client(**conn)
    admin.command(f"CREATE DATABASE IF NOT EXISTS {database}")
    admin.close()
    return clickhouse_connect.get_client(**conn, database=database)


def create_raw_table(client, table_name: str) -> None:
    spec = RAW_TABLES[table_name]
    cols = ",\n    ".join(f"{name} {ch_type}" for name, ch_type in spec["columns"].items())
    client.command(f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        {cols}
    ) ENGINE = MergeTree()
    ORDER BY {spec["order_by"]}
    """)


# ------------------------------------------------------------------------ Extract
def fetch_flights(dep_iata: str) -> list[dict]:
    api_url = str(os.getenv("AVIATIONSTACK_FLIGHTS_URL"))
    api_access_key = os.getenv("AVIATIONSTACK_ACCESS_KEY")
    params = {
        "access_key": api_access_key,
        "limit": 100,
        "offset": 0,
        "dep_iata": dep_iata,
        "flight_status": "active",
    }
    response = requests.get(api_url, params=params, timeout=30)
    response.raise_for_status()
    # response.json() already returns a Python dict -- no need for pd.read_json
    response_data = response.json()
    if "error" in response_data:  # Aviationstack reports some failures in the body
        raise RuntimeError(f"Aviationstack error for {dep_iata}: {response_data['error']}")
    pagination = response_data.get("pagination", {})
    print(f"{dep_iata}: got {pagination.get('count')} of {pagination.get('total')} active flights")
    return response_data["data"]


# ---------------------------------------------------------------------- Transform
def flatten_flight(item: dict) -> dict:
    dep = item.get("departure") or {}
    arr = item.get("arrival") or {}
    airline = item.get("airline") or {}
    flight = item.get("flight") or {}
    return {
        "flight_date": item.get("flight_date"),
        "departure_airport_iata": dep.get("iata"),
        "flight_status": item.get("flight_status"),
        "departure_delay": dep.get("delay"),
        "scheduled_departure": dep.get("scheduled"),
        "estimated_departure": dep.get("estimated"),
        "actual_departure": dep.get("actual"),
        "flight_number": flight.get("number"),
        "flight_iata": flight.get("iata"),
        "airline_iata": airline.get("iata"),
        "airline_name": airline.get("name"),
        "arrival_airport_iata": arr.get("iata"),
    }


def collect_airports(flights: list[dict]) -> pd.DataFrame:
    """Distinct airports seen on either side of a flight."""
    seen: dict[str, dict] = {}
    for item in flights:
        for side in ("departure", "arrival"):
            info = item.get(side) or {}
            iata = info.get("iata")
            if iata and iata not in seen:
                seen[iata] = {
                    "iata_code": iata,
                    "airport_name": info.get("airport"),
                    "icao_code": info.get("icao"),
                    "timezone": info.get("timezone"),
                }
    return pd.DataFrame(list(seen.values()))


def collect_airlines(flights: list[dict]) -> pd.DataFrame:
    seen: dict[str, dict] = {}
    for item in flights:
        info = item.get("airline") or {}
        iata = info.get("iata")
        if iata and iata not in seen:
            seen[iata] = {
                "iata_code": iata,
                "airline_name": info.get("name"),
                "icao_code": info.get("icao"),
            }
    return pd.DataFrame(list(seen.values()))


def build_dataframes(flights: list[dict]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    ingested_at = datetime.now(timezone.utc)
    flights_df = pd.DataFrame([flatten_flight(f) for f in flights])
    airports_df = collect_airports(flights)
    airlines_df = collect_airlines(flights)
    for df in (flights_df, airports_df, airlines_df):
        df["ingested_at"] = ingested_at
    return flights_df, airports_df, airlines_df


def to_rows(table_name: str, df: pd.DataFrame) -> list[list]:
    """Convert a DataFrame to plain Python rows matching the table schema (NaN -> None).

    Built in plain Python on purpose: pandas would turn an int column with
    missing values back into float/NaN.
    """
    columns = list(RAW_TABLES[table_name]["columns"])
    rows = []
    for record in df.reindex(columns=columns).to_dict("records"):
        row = []
        for col in columns:
            value = record[col]
            if value is not None and not isinstance(value, datetime) and pd.isna(value):
                value = None
            if col == "departure_delay" and value is not None:
                value = int(value)
            if col in NON_NULL_DEFAULTS:
                value = NON_NULL_DEFAULTS[col] if value is None else str(value)
            if isinstance(value, pd.Timestamp):
                value = value.to_pydatetime()
            row.append(value)
        rows.append(row)
    return rows


# --------------------------------------------------------------------------- Load
def extract_to_clickhouse(client, table_name: str, df: pd.DataFrame) -> None:
    try:
        create_raw_table(client, table_name)
        columns = list(RAW_TABLES[table_name]["columns"])
        rows = to_rows(table_name, df)
        if not rows:
            print(f"{table_name}: no rows to insert")
            return
        client.insert(table_name, rows, column_names=columns)
        print(f"{table_name}: inserted {len(rows)} rows")
    except Exception as e:
        print(f"Error extracting {table_name} data to ClickHouse: {e}")
        raise  # fail loudly so the orchestrator does not run dbt on stale data


def main() -> None:
    flights: list[dict] = []
    for dep_iata in DEPARTURE_AIRPORTS_IATA:
        flights.extend(fetch_flights(dep_iata))

    flights_data_df, airports_data_df, airlines_data_df = build_dataframes(flights)

    client = get_client()
    extract_to_clickhouse(client, "flights", flights_data_df)
    extract_to_clickhouse(client, "airports", airports_data_df)
    extract_to_clickhouse(client, "airlines", airlines_data_df)


if __name__ == "__main__":
    main()
