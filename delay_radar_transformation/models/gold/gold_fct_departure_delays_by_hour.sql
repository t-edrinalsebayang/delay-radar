{{ config(order_by='(flight_date, departure_airport_iata, scheduled_hour_wib)') }}

-- Departure delays by scheduled hour of day (WIB, Asia/Jakarta) per departure airport.
-- One fixed reporting timezone keeps the hour buckets comparable across airports;
-- DPS local time is WITA (UTC+8), one hour ahead of these buckets.

select
    flight_date,
    departure_airport_iata,
    toHour(assumeNotNull(scheduled_departure_at), 'Asia/Jakarta')  as scheduled_hour_wib,
    count()                                                        as flights,
    sum(has_delay_data)                                            as flights_with_delay_data,
    sum(is_delayed)                                                as delayed_flights,
    round(avg(departure_delay_min), 1)                             as avg_departure_delay_min,
    round(1 - sum(is_delayed) / nullIf(sum(has_delay_data), 0), 3) as ontime_rate
from {{ ref('silver_fct_flights') }}
where scheduled_departure_at is not null
group by flight_date, departure_airport_iata, scheduled_hour_wib
