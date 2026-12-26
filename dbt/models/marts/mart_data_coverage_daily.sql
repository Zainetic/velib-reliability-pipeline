with interval_daily as (
    select
        slot_date_paris,
        count(*)::bigint as expected_slots,
        sum(case when is_observed then 1 else 0 end)::bigint as observed_slots,
        sum(case when not is_observed then 1 else 0 end)::bigint as missing_slots,
        round(avg(case when is_observed then stations_observed end), 1) as avg_stations_observed,
        min(case when is_observed then stations_observed end)::bigint as min_stations_observed,
        max(case when is_observed then stations_observed end)::bigint as max_stations_observed
    from {{ ref('int_expected_intervals') }}
    group by 1
),

fact_daily as (
    select
        snapshot_date_paris as slot_date_paris,
        sum(case when is_installed then 1 else 0 end)::bigint as installed_snapshots,
        sum(case when is_installed and is_stale then 1 else 0 end)::bigint as stale_installed_snapshots,
        sum(case when has_capacity_mismatch then 1 else 0 end)::bigint as capacity_mismatch_snapshots,
        count(has_capacity_mismatch)::bigint as capacity_checked_snapshots,
        count(distinct case when is_operating then station_id end)::bigint as operating_station_count,
        (
            count(distinct station_id)
            - count(distinct case when is_operating then station_id end)
        )::bigint as non_operating_station_count
    from {{ ref('fct_station_availability') }}
    group by 1
)

select
    i.slot_date_paris,
    d.day_name,
    d.day_type,
    i.expected_slots,
    i.observed_slots,
    i.missing_slots,
    round(i.observed_slots * 1.0 / nullif(i.expected_slots, 0), 4) as interval_coverage_pct,
    (
        (i.observed_slots * 1.0 / nullif(i.expected_slots, 0)) >= {{ var('min_coverage_pct') }}
    ) as meets_min_coverage,
    i.avg_stations_observed,
    i.min_stations_observed,
    i.max_stations_observed,
    coalesce(f.installed_snapshots, 0)::bigint as installed_snapshots,
    coalesce(f.stale_installed_snapshots, 0)::bigint as stale_installed_snapshots,
    round(f.stale_installed_snapshots * 1.0 / nullif(f.installed_snapshots, 0), 4) as stale_rate_installed,
    coalesce(f.capacity_mismatch_snapshots, 0)::bigint as capacity_mismatch_snapshots,
    coalesce(f.capacity_checked_snapshots, 0)::bigint as capacity_checked_snapshots,
    round(f.capacity_mismatch_snapshots * 1.0 / nullif(f.capacity_checked_snapshots, 0), 4) as capacity_mismatch_rate,
    coalesce(f.operating_station_count, 0)::bigint as operating_station_count,
    coalesce(f.non_operating_station_count, 0)::bigint as non_operating_station_count
from interval_daily i
inner join {{ ref('dim_date') }} d
    on i.slot_date_paris = d.date_paris
left join fact_daily f
    on i.slot_date_paris = f.slot_date_paris
order by i.slot_date_paris
