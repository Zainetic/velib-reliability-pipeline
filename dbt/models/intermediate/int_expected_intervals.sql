with bounds as (
    select
        min(snapshot_slot_utc) as min_slot_utc,
        max(snapshot_slot_utc) as max_slot_utc
    from {{ ref('stg_station_status') }}
),

spine as (
    select
        unnest(generate_series(min_slot_utc, max_slot_utc, interval 5 minute)) as slot_utc
    from bounds
    where min_slot_utc is not null
),

per_snapshot as (
    select
        snapshot_slot_utc,
        feed_last_updated_utc,
        count(*) as station_count
    from {{ ref('stg_station_status') }}
    group by 1, 2
),

observed_slots as (
    select
        snapshot_slot_utc,
        count(distinct feed_last_updated_utc) as observed_snapshot_count,
        min(feed_last_updated_utc) as feed_last_updated_utc,
        max(station_count) as stations_observed
    from per_snapshot
    group by 1
)

select
    s.slot_utc,
    s.slot_utc at time zone 'Europe/Paris' as slot_paris,
    cast(s.slot_utc at time zone 'Europe/Paris' as date) as slot_date_paris,
    (o.snapshot_slot_utc is not null) as is_observed,
    coalesce(o.observed_snapshot_count, 0) as observed_snapshot_count,
    o.feed_last_updated_utc,
    coalesce(o.stations_observed, 0) as stations_observed
from spine s
left join observed_slots o
    on s.slot_utc = o.snapshot_slot_utc
order by s.slot_utc
