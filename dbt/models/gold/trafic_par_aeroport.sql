with flights as (
    select * from {{ ref('stg_flights') }}
)

select
    origin_airport as aeroport,
    count(*) as nb_departs,
    countif(cancelled) as nb_annules,
    round(avg(if(not cancelled, departure_delay, null)), 1) as retard_depart_moyen_min,
    round(
        100 * countif(not cancelled and departure_delay > 15)
        / nullif(countif(not cancelled), 0),
        2
    ) as pct_departs_en_retard
from flights
group by origin_airport
order by nb_departs desc
