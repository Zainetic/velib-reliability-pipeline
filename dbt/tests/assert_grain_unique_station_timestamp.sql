select
    station_id,
    feed_last_updated_utc,
    count(*) as row_count
from {{ ref('fct_station_availability') }}
group by 1, 2
having count(*) > 1
