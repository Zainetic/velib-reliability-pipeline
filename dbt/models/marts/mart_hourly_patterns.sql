with enriched as (
    select
        d.day_type,
        f.paris_hour,
        case
            when f.is_morning_rush then 'morning_rush'
            when f.is_evening_rush then 'evening_rush'
            else 'off_peak'
        end as rush_period,
        f.snapshot_date_paris,
        f.feed_last_updated_utc,
        f.is_operating,
        f.is_empty_total,
        f.is_empty_mechanical,
        f.is_empty_ebike,
        f.is_full
    from {{ ref('fct_station_availability') }} f
    inner join {{ ref('dim_date') }} d
        on f.snapshot_date_paris = d.date_paris
),

agg as (
    select
        day_type,
        paris_hour,
        rush_period,
        count(distinct snapshot_date_paris)::bigint as n_distinct_days,
        count(distinct feed_last_updated_utc)::bigint as n_distinct_snapshots,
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
    from enriched
    group by 1, 2, 3
)

select
    day_type || '|' || lpad(cast(paris_hour as varchar), 2, '0') || '|' || rush_period as hourly_pattern_key,
    day_type,
    paris_hour,
    rush_period,
    n_distinct_days,
    n_distinct_snapshots,
    operating_snapshots,
    renting_snapshots,
    returning_snapshots,
    empty_total_snapshots,
    empty_mechanical_snapshots,
    empty_ebike_snapshots,
    full_snapshots,
    unavailable_snapshots,
    round(empty_total_snapshots * 1.0 / nullif(renting_snapshots, 0), 4) as empty_rate_total,
    round(empty_mechanical_snapshots * 1.0 / nullif(renting_snapshots, 0), 4) as empty_rate_mechanical,
    round(empty_ebike_snapshots * 1.0 / nullif(renting_snapshots, 0), 4) as empty_rate_ebike,
    round(full_snapshots * 1.0 / nullif(returning_snapshots, 0), 4) as full_rate,
    round(unavailable_snapshots * 1.0 / nullif(operating_snapshots, 0), 4) as unavailability_rate
from agg
order by day_type, paris_hour, rush_period
