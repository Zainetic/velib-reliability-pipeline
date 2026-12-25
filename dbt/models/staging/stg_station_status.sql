with source_data as (
    select
        feed_last_updated_utc,
        station_id,
        station_code,
        num_bikes_available,
        num_mechanical_available,
        num_ebike_available,
        num_docks_available,
        is_installed,
        is_renting,
        is_returning,
        last_reported_utc,
        station_opening_hours,
        source_key
    from {{ source('raw', 'station_status') }}
)

select
    feed_last_updated_utc,
    feed_last_updated_utc at time zone 'Europe/Paris' as feed_last_updated_paris,
    cast(feed_last_updated_utc at time zone 'Europe/Paris' as date) as snapshot_date_paris,
    -- Round to nearest 5-minute UTC slot so upstream ticks like :59:52Z align with :00:00Z
    to_timestamp(round(epoch(feed_last_updated_utc) / 300.0) * 300) as snapshot_slot_utc,
    station_id,
    station_code,
    num_bikes_available,
    num_mechanical_available,
    num_ebike_available,
    num_docks_available,
    (is_installed = 1) as is_installed,
    (is_renting = 1) as is_renting,
    (is_returning = 1) as is_returning,
    (is_installed = 1 and (is_renting = 1 or is_returning = 1)) as is_operating,
    last_reported_utc,
    cast(epoch(feed_last_updated_utc) - epoch(last_reported_utc) as bigint) as last_reported_age_seconds,
    station_opening_hours,
    source_key
from source_data
