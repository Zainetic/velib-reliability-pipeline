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
),

public_holidays as (
    select
        holiday_date,
        holiday_name
    from {{ ref('stg_public_holidays') }}
),

school_holidays_by_day as (
    select
        d.date_paris,
        string_agg(distinct s.holiday_name, ' / ' order by s.holiday_name) as school_holiday_name
    from date_spine d
    inner join {{ ref('stg_school_holidays') }} s
        on d.date_paris >= s.start_date_paris
        and d.date_paris < s.end_date_paris_exclusive
    group by 1
),

enriched as (
    select
        o.date_paris,
        extract(year from o.date_paris)::integer as year,
        extract(quarter from o.date_paris)::integer as quarter,
        extract(month from o.date_paris)::integer as month,
        strftime(o.date_paris, '%B') as month_name,
        extract(day from o.date_paris)::integer as day_of_month,
        extract(week from o.date_paris)::integer as iso_week,
        extract(isodow from o.date_paris)::integer as day_of_week_iso,
        strftime(o.date_paris, '%A') as day_name,
        (extract(isodow from o.date_paris) in (6, 7)) as is_weekend,
        (extract(isodow from o.date_paris) between 1 and 5) as is_weekday,
        o.utc_offset_hours_noon,
        (o.utc_offset_hours_noon = 2) as is_dst_paris,
        (o.utc_offset_hours_start != o.utc_offset_hours_end) as is_dst_transition_day,
        (p.holiday_date is not null) as is_public_holiday,
        p.holiday_name as public_holiday_name,
        (sh.date_paris is not null) as is_paris_school_holiday,
        sh.school_holiday_name
    from offsets o
    left join public_holidays p
        on o.date_paris = p.holiday_date
    left join school_holidays_by_day sh
        on o.date_paris = sh.date_paris
)

select
    *,
    case
        when is_public_holiday then 'public_holiday'
        when is_weekend then 'weekend'
        when is_paris_school_holiday then 'school_holiday_weekday'
        else 'normal_weekday'
    end as day_type
from enriched
order by date_paris
