with source_data as (
    select
        observed_hour_utc,
        temperature_c,
        precipitation_mm,
        rain_mm,
        wind_speed_kmh,
        weather_code,
        source_url,
        loaded_at_utc
    from {{ source('raw', 'weather_hourly') }}
)

select
    observed_hour_utc,
    observed_hour_utc at time zone 'Europe/Paris' as observed_hour_paris,
    cast(observed_hour_utc at time zone 'Europe/Paris' as date) as observed_date_paris,
    temperature_c,
    precipitation_mm,
    rain_mm,
    wind_speed_kmh,
    weather_code,
    (coalesce(precipitation_mm, 0) > 0) as is_precipitating,
    case
        when weather_code in (0, 1, 2, 3) then 'clear_or_cloudy'
        when weather_code in (45, 48) then 'fog'
        when weather_code in (51, 53, 55, 56, 57, 61, 63, 65, 66, 67, 80, 81, 82) then 'drizzle_or_rain'
        when weather_code in (71, 73, 75, 77, 85, 86) then 'snow'
        when weather_code in (95, 96, 99) then 'thunderstorm'
        else 'other'
    end as weather_category,
    source_url,
    loaded_at_utc
from source_data
