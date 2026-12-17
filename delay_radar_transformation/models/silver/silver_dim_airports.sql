{{ config(order_by='airport_iata') }}

-- Latest known attributes per airport (departure and arrival sides combined).
select
    iata_code     as airport_iata,
    airport_name  as airport_name,
    icao_code     as airport_icao,
    timezone      as airport_timezone,
    ingested_at   as last_seen_at
from {{ source('raw', 'airports') }}
where iata_code != ''
order by iata_code, ingested_at desc
limit 1 by iata_code
