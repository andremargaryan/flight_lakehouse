with source as (
    select * from {{ source('raw', 'flights') }}
)

select
    flight_date,
    airline_code,
    airline_name,
    origin_airport,
    destination_airport,
    departure_delay,
    arrival_delay,
    distance,
    cancelled,
    diverted
from source
