select
    i.slot_utc,
    i.slot_paris,
    i.slot_date_paris,
    d.day_type,
    i.is_observed,
    i.observed_snapshot_count,
    i.feed_last_updated_utc,
    i.stations_observed
from {{ ref('int_expected_intervals') }} i
inner join {{ ref('dim_date') }} d
    on i.slot_date_paris = d.date_paris
order by i.slot_utc
