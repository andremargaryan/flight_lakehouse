with flights as (
    select * from {{ ref('stg_flights') }}
)

select
    airline_code,
    airline_name,
    count(*) as nb_vols,
    countif(cancelled) as nb_annules,
    round(100 * countif(cancelled) / count(*), 2) as pct_annules,
    round(avg(if(not cancelled, departure_delay, null)), 1) as retard_depart_moyen_min,
    round(avg(if(not cancelled, arrival_delay, null)), 1) as retard_arrivee_moyen_min,
    round(
        100 * countif(not cancelled and arrival_delay > 15)
        / nullif(countif(not cancelled), 0),
        2
    ) as pct_vols_en_retard
from flights
group by airline_code, airline_name
order by nb_vols desc
