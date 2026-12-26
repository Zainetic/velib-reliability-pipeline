with hourly_facts as (
    select
        date_trunc('hour', feed_last_updated_utc) as observed_hour_utc,
        count(distinct feed_last_updated_utc)::bigint as n_snapshots_in_hour,
        sum(case when is_operating then 1 else 0 end)::bigint as operating_snapshots,
        count(is_empty_total)::bigint as renting_snapshots,
        count(is_full)::bigint as returning_snapshots,
        sum(case when is_empty_total then 1 else 0 end)::bigint as empty_total_snapshots,
        sum(case when is_empty_mechanical then 1 else 0 end)::bigint as empty_mechanical_snapshots,
        sum(case when is_empty_ebike then 1 else 0 end)::bigint as empty_ebike_snapshots,
        sum(case when is_full then 1 else 0 end)::bigint as full_snapshots,
        sum(
            case
                when is_operating and (coalesce(is_empty_total, false) or coalesce(is_full, false))
                    then 1
                else 0
            end
        )::bigint as unavailable_snapshots
    from {{ ref('fct_station_availability') }}
    group by 1
)

select
    h.observed_hour_utc,
    h.observed_hour_utc at time zone 'Europe/Paris' as observed_hour_paris,
    cast(h.observed_hour_utc at time zone 'Europe/Paris' as date) as observed_date_paris,
    extract(hour from h.observed_hour_utc at time zone 'Europe/Paris')::integer as paris_hour,
    d.day_name,
    d.day_type,
    d.is_public_holiday,
    d.public_holiday_name,
    d.is_paris_school_holiday,
    d.school_holiday_name,
    w.temperature_c,
    case
        when w.temperature_c is null then 'unknown'
        when w.temperature_c < 5 then '<5°C'
        when w.temperature_c < 10 then '5–10°C'
        when w.temperature_c < 15 then '10–15°C'
        when w.temperature_c < 20 then '15–20°C'
        else '>=20°C'
    end as temp_band,
    w.precipitation_mm,
    w.rain_mm,
    w.is_precipitating,
    w.wind_speed_kmh,
    case
        when w.wind_speed_kmh is null then 'unknown'
        when w.wind_speed_kmh < 10 then '<10 km/h'
        when w.wind_speed_kmh < 20 then '10–20 km/h'
        when w.wind_speed_kmh < 30 then '20–30 km/h'
        else '>=30 km/h'
    end as wind_band,
    w.weather_code,
    coalesce(w.weather_category, 'unknown') as weather_category,
    h.n_snapshots_in_hour,
    h.operating_snapshots,
    h.renting_snapshots,
    h.returning_snapshots,
    h.empty_total_snapshots,
    h.empty_mechanical_snapshots,
    h.empty_ebike_snapshots,
    h.full_snapshots,
    h.unavailable_snapshots,
    round(h.empty_total_snapshots * 1.0 / nullif(h.renting_snapshots, 0), 4) as empty_rate_total,
    round(h.empty_mechanical_snapshots * 1.0 / nullif(h.renting_snapshots, 0), 4) as empty_rate_mechanical,
    round(h.empty_ebike_snapshots * 1.0 / nullif(h.renting_snapshots, 0), 4) as empty_rate_ebike,
    round(h.full_snapshots * 1.0 / nullif(h.returning_snapshots, 0), 4) as full_rate,
    round(h.unavailable_snapshots * 1.0 / nullif(h.operating_snapshots, 0), 4) as unavailability_rate
from hourly_facts h
inner join {{ ref('dim_date') }} d
    on cast(h.observed_hour_utc at time zone 'Europe/Paris' as date) = d.date_paris
left join {{ ref('stg_weather_hourly') }} w
    on h.observed_hour_utc = w.observed_hour_utc
order by h.observed_hour_utc
