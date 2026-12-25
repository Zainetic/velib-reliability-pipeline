select
    station_id,
    feed_last_updated_utc,
    num_bikes_available,
    num_mechanical_available,
    num_ebike_available
from {{ ref('fct_station_availability') }}
where num_mechanical_available + num_ebike_available != num_bikes_available
