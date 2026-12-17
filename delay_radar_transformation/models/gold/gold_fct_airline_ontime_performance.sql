{{ config(order_by='(flight_date, airline_iata)') }}

-- Daily on-time performance per airline. Flights without a delay value are
-- excluded from the rate (not counted as on time).

with agg as (
    select
        flight_date,
        airline_iata,
        count()                          as flights,
        sum(has_delay_data)              as flights_with_delay_data,
        sum(is_delayed)                  as delayed_flights,
        round(avg(departure_delay_min), 1) as avg_departure_delay_min,
        max(departure_delay_min)         as max_departure_delay_min
    from {{ ref('silver_fct_flights') }}
    where airline_iata != ''
    group by flight_date, airline_iata
)

select
    agg.flight_date                                                       as flight_date,
    agg.airline_iata                                                      as airline_iata,
    coalesce(dim.airline_name, 'Unknown')                                 as airline_name,
    agg.flights                                                           as flights,
    agg.flights_with_delay_data                                           as flights_with_delay_data,
    agg.delayed_flights                                                   as delayed_flights,
    agg.avg_departure_delay_min                                           as avg_departure_delay_min,
    agg.max_departure_delay_min                                           as max_departure_delay_min,
    round(1 - agg.delayed_flights / nullIf(agg.flights_with_delay_data, 0), 3) as ontime_rate
from agg
left join {{ ref('silver_dim_airlines') }} as dim
    on agg.airline_iata = dim.airline_iata
