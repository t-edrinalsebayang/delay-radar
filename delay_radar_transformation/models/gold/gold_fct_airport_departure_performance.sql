{{ config(order_by='(flight_date, departure_airport_iata)') }}

-- Daily departure performance per airport, with airport attributes from the silver dimension.

with agg as (
    select
        flight_date,
        departure_airport_iata,
        count()                                as flights,
        uniqExactIf(arrival_airport_iata, arrival_airport_iata != '') as distinct_destinations,
        uniqExactIf(airline_iata, airline_iata != '')                 as distinct_airlines,
        sum(has_delay_data)                    as flights_with_delay_data,
        sum(is_delayed)                        as delayed_flights,
        round(avg(departure_delay_min), 1)     as avg_departure_delay_min,
        quantile(0.9)(departure_delay_min)     as p90_departure_delay_min,
        max(departure_delay_min)               as max_departure_delay_min
    from {{ ref('silver_fct_flights') }}
    group by flight_date, departure_airport_iata
)

select
    agg.flight_date                                                       as flight_date,
    agg.departure_airport_iata                                            as departure_airport_iata,
    coalesce(dim.airport_name, 'Unknown')                                 as airport_name,
    dim.airport_timezone                                                  as airport_timezone,
    agg.flights                                                           as flights,
    agg.distinct_destinations                                             as distinct_destinations,
    agg.distinct_airlines                                                 as distinct_airlines,
    agg.flights_with_delay_data                                           as flights_with_delay_data,
    agg.delayed_flights                                                   as delayed_flights,
    agg.avg_departure_delay_min                                           as avg_departure_delay_min,
    agg.p90_departure_delay_min                                           as p90_departure_delay_min,
    agg.max_departure_delay_min                                           as max_departure_delay_min,
    round(1 - agg.delayed_flights / nullIf(agg.flights_with_delay_data, 0), 3) as ontime_rate
from agg
left join {{ ref('silver_dim_airports') }} as dim
    on agg.departure_airport_iata = dim.airport_iata
