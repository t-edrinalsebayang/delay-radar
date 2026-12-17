{{ config(order_by='airline_iata') }}

-- Latest known attributes per airline (raw is append-only, so keep the newest snapshot).
select
    iata_code     as airline_iata,
    airline_name  as airline_name,
    icao_code     as airline_icao,
    ingested_at   as last_seen_at
from {{ source('raw', 'airlines') }}
where iata_code != ''
order by iata_code, ingested_at desc
limit 1 by iata_code
