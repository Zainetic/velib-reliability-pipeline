with info_versions as (
    select
        station_id,
        station_code,
        station_name,
        lat,
        lon,
        capacity,
        has_credit_card_terminal,
        feed_last_updated_utc as valid_from_utc,
        lead(feed_last_updated_utc) over (
            partition by station_id
            order by feed_last_updated_utc
        ) as valid_to_utc,
        row_number() over (
            partition by station_id
            order by feed_last_updated_utc
        ) as version_num
    from {{ ref('stg_station_information') }}
),

joined as (
    select
        s.feed_last_updated_utc,
        s.feed_last_updated_paris,
        s.snapshot_date_paris,
        s.snapshot_slot_utc,
        s.station_id,
        s.station_code,
        i.station_name,
        i.lat,
        i.lon,
        i.capacity,
        i.has_credit_card_terminal,
        s.num_bikes_available,
        s.num_mechanical_available,
        s.num_ebike_available,
        s.num_docks_available,
        s.is_installed,
        s.is_renting,
        s.is_returning,
        s.is_operating,
        s.last_reported_utc,
        s.last_reported_age_seconds,
        (s.last_reported_age_seconds > ({{ var('stale_threshold_minutes') }} * 60)) as is_stale,
        case
            when s.is_installed and s.is_renting then (s.num_bikes_available = 0)
            else null
        end as is_empty_total,
        case
            when s.is_installed and s.is_renting then (s.num_mechanical_available = 0)
            else null
        end as is_empty_mechanical,
        case
            when s.is_installed and s.is_renting then (s.num_ebike_available = 0)
            else null
        end as is_empty_ebike,
        case
            when s.is_installed and s.is_returning then (s.num_docks_available = 0)
            else null
        end as is_full,
        (s.num_bikes_available + s.num_docks_available) as bikes_plus_docks,
        case
            when i.capacity is not null
                then (s.num_bikes_available + s.num_docks_available) - i.capacity
            else null
        end as bikes_plus_docks_minus_capacity,
        case
            when i.capacity is not null
                then (s.num_bikes_available + s.num_docks_available) != i.capacity
            else null
        end as has_capacity_mismatch,
        (s.num_mechanical_available + s.num_ebike_available = s.num_bikes_available) as bike_type_sum_matches,
        extract(hour from s.feed_last_updated_paris)::integer as paris_hour,
        strftime(s.feed_last_updated_paris, '%H:%M') as paris_time_hhmm,
        (extract(isodow from s.feed_last_updated_paris) between 1 and 5) as is_weekday,
        s.station_opening_hours,
        s.source_key
    from {{ ref('stg_station_status') }} s
    left join info_versions i
        on s.station_id = i.station_id
        and (
            (s.feed_last_updated_utc >= i.valid_from_utc or i.version_num = 1)
            and (s.feed_last_updated_utc < i.valid_to_utc or i.valid_to_utc is null)
        )
)

select
    *,
    (
        is_weekday
        and paris_time_hhmm >= '{{ var("rush_morning_start") }}'
        and paris_time_hhmm < '{{ var("rush_morning_end") }}'
    ) as is_morning_rush,
    (
        is_weekday
        and paris_time_hhmm >= '{{ var("rush_evening_start") }}'
        and paris_time_hhmm < '{{ var("rush_evening_end") }}'
    ) as is_evening_rush,
    (
        is_weekday
        and (
            (
                paris_time_hhmm >= '{{ var("rush_morning_start") }}'
                and paris_time_hhmm < '{{ var("rush_morning_end") }}'
            )
            or (
                paris_time_hhmm >= '{{ var("rush_evening_start") }}'
                and paris_time_hhmm < '{{ var("rush_evening_end") }}'
            )
        )
    ) as is_rush_hour
from joined
