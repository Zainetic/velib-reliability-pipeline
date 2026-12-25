with ranked as (
    select
        station_id,
        station_code,
        station_name,
        lat,
        lon,
        capacity,
        has_credit_card_terminal,
        feed_last_updated_utc,
        row_number() over (
            partition by station_id
            order by feed_last_updated_utc desc
        ) as rn_latest
    from {{ ref('stg_station_information') }}
),

stats as (
    select
        station_id,
        min(feed_last_updated_utc) as first_seen_utc,
        max(feed_last_updated_utc) as last_seen_utc,
        count(*) as info_snapshot_count,
        min(capacity) as min_observed_capacity,
        max(capacity) as max_observed_capacity,
        (min(capacity) != max(capacity)) as has_capacity_changed
    from {{ ref('stg_station_information') }}
    group by 1
)

select
    r.station_id,
    r.station_code,
    r.station_name,
    r.lat,
    r.lon,
    r.capacity,
    r.has_credit_card_terminal,
    s.first_seen_utc,
    s.last_seen_utc,
    s.info_snapshot_count,
    s.min_observed_capacity,
    s.max_observed_capacity,
    s.has_capacity_changed
from ranked r
inner join stats s
    on r.station_id = s.station_id
where r.rn_latest = 1
order by r.station_id
