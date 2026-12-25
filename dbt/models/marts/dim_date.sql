with date_spine as (
    select
        cast(d as date) as date_paris
    from generate_series(date '2026-12-01', date '2027-06-30', interval 1 day) as t(d)
),

offsets as (
    select
        date_paris,
        cast(
            (
                epoch(cast(date_paris as timestamp) + interval 12 hour)
                - epoch((cast(date_paris as timestamp) + interval 12 hour) at time zone 'Europe/Paris')
            ) / 3600 as integer
        ) as utc_offset_hours_noon,
        cast(
            (
                epoch(cast(date_paris as timestamp))
                - epoch(cast(date_paris as timestamp) at time zone 'Europe/Paris')
            ) / 3600 as integer
        ) as utc_offset_hours_start,
        cast(
            (
                epoch(cast(date_paris as timestamp) + interval 23 hour)
                - epoch((cast(date_paris as timestamp) + interval 23 hour) at time zone 'Europe/Paris')
            ) / 3600 as integer
        ) as utc_offset_hours_end
    from date_spine
)

select
    date_paris,
    extract(year from date_paris)::integer as year,
    extract(quarter from date_paris)::integer as quarter,
    extract(month from date_paris)::integer as month,
    strftime(date_paris, '%B') as month_name,
    extract(day from date_paris)::integer as day_of_month,
    extract(week from date_paris)::integer as iso_week,
    extract(isodow from date_paris)::integer as day_of_week_iso,
    strftime(date_paris, '%A') as day_name,
    (extract(isodow from date_paris) in (6, 7)) as is_weekend,
    (extract(isodow from date_paris) between 1 and 5) as is_weekday,
    utc_offset_hours_noon,
    (utc_offset_hours_noon = 2) as is_dst_paris,
    (utc_offset_hours_start != utc_offset_hours_end) as is_dst_transition_day
from offsets
order by date_paris
