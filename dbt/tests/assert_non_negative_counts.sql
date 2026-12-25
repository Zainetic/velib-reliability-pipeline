select
    station_id,
    feed_last_updated_utc,
    num_bikes_available,
    num_mechanical_available,
    num_ebike_available,
    num_docks_available,
    capacity
from {{ ref('fct_station_availability') }}
where
    num_bikes_available < 0
    or num_mechanical_available < 0
    or num_ebike_available < 0
    or num_docks_available < 0
    or coalesce(capacity, 0) < 0
