with source_data as (
    select
        feed_last_updated_utc,
        station_id,
        station_code,
        name,
        lat,
        lon,
        capacity,
        has_credit_card_terminal,
        station_opening_hours,
        source_key
    from {{ source('raw', 'station_information') }}
)

select
    feed_last_updated_utc,
    feed_last_updated_utc at time zone 'Europe/Paris' as feed_last_updated_paris,
    station_id,
    station_code,
    name as station_name,
    lat,
    lon,
    capacity,
    has_credit_card_terminal,
    station_opening_hours,
    source_key
from source_data
