{{ config(order_by='(flight_date, departure_airport_iata)') }}

-- One row per flight. Raw holds one row per flight per snapshot, so the latest
-- snapshot (highest ingested_at) wins for each flight_key.
--
-- Input columns are renamed in `src` so no output alias shadows a source column
-- (avoids cyclic-alias errors on older ClickHouse versions).

with src as (
    select
        flight_date            as flight_date_str,
        departure_airport_iata as dep_iata,
        arrival_airport_iata   as arr_iata_raw,
        flight_status          as status_raw,
        flight_iata            as flight_iata_raw,
        flight_number          as flight_number_raw,
        airline_iata           as airline_iata_raw,
        airline_name           as airline_name_raw,
        scheduled_departure    as scheduled_str,
        estimated_departure    as estimated_str,
        actual_departure       as actual_str,
        departure_delay        as delay_raw,
        ingested_at            as ingested_at_raw
    from {{ source('raw', 'flights') }}
    where flight_date != '' and departure_airport_iata != ''
),

typed as (
    select
        toDateOrZero(flight_date_str)                               as flight_date,
        dep_iata                                                    as departure_airport_iata,
        ifNull(arr_iata_raw, '')                                    as arrival_airport_iata,
        ifNull(status_raw, 'unknown')                               as flight_status,
        ifNull(flight_iata_raw, '')                                 as flight_iata,
        flight_number_raw                                           as flight_number,
        ifNull(airline_iata_raw, '')                                as airline_iata,
        airline_name_raw                                            as airline_name,
        parseDateTimeBestEffortOrNull(scheduled_str, 'UTC')         as scheduled_departure_at,
        parseDateTimeBestEffortOrNull(estimated_str, 'UTC')         as estimated_departure_at,
        parseDateTimeBestEffortOrNull(actual_str, 'UTC')            as actual_departure_at,
        delay_raw                                                   as departure_delay_min,
        ingested_at_raw                                             as ingested_at
    from src
),

keyed as (
    select
        concat(
            toString(flight_date), '|',
            departure_airport_iata, '|',
            arrival_airport_iata, '|',
            if(flight_iata != '', flight_iata, ifNull(flight_number, '')), '|',
            ifNull(toString(scheduled_departure_at), '')
        ) as flight_key,
        *
    from typed
)

select
    flight_key,
    flight_date,
    departure_airport_iata,
    arrival_airport_iata,
    flight_status,
    flight_iata,
    flight_number,
    airline_iata,
    airline_name,
    scheduled_departure_at,
    estimated_departure_at,
    actual_departure_at,
    departure_delay_min,
    toUInt8(departure_delay_min is not null)                                              as has_delay_data,
    toUInt8(ifNull(departure_delay_min >= {{ var('delay_threshold_minutes') }}, 0))       as is_delayed,
    ingested_at
from keyed
order by flight_key, ingested_at desc
limit 1 by flight_key
