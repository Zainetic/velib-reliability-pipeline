with daily_intervals as (
    select
        slot_date_paris as date_paris,
        count(*)::bigint as expected_slots,
        sum(case when is_observed then 1 else 0 end)::bigint as observed_slots,
        sum(case when not is_observed then 1 else 0 end)::bigint as missing_slots
    from {{ ref('int_expected_intervals') }}
    group by 1
),

daily_facts as (
    select
        snapshot_date_paris as date_paris,
        count(distinct station_id)::bigint as distinct_stations_observed,
        count(distinct case when is_operating then station_id end)::bigint as operating_station_count,
        count(*)::bigint as total_snapshots,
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
        )::bigint as unavailable_snapshots,
        sum(case when is_installed and is_stale then 1 else 0 end)::bigint as stale_installed_snapshots,
        sum(case when is_installed then 1 else 0 end)::bigint as installed_snapshots,
        sum(case when has_capacity_mismatch then 1 else 0 end)::bigint as capacity_mismatch_snapshots,
        count(has_capacity_mismatch)::bigint as capacity_checked_snapshots
    from {{ ref('fct_station_availability') }}
    group by 1
)

select
    f.date_paris,
    d.day_name,
    d.day_type,
    d.is_public_holiday,
    d.is_paris_school_holiday,
    coalesce(i.expected_slots, 0)::bigint as expected_slots,
    coalesce(i.observed_slots, 0)::bigint as observed_slots,
    coalesce(i.missing_slots, 0)::bigint as missing_slots,
    round(coalesce(i.observed_slots, 0) * 1.0 / nullif(i.expected_slots, 0), 4) as interval_coverage_pct,
    f.distinct_stations_observed,
    f.operating_station_count,
    (f.distinct_stations_observed - f.operating_station_count)::bigint as excluded_non_operating_station_count,
    f.total_snapshots,
    f.operating_snapshots,
    f.renting_snapshots,
    f.returning_snapshots,
    f.empty_total_snapshots,
    f.empty_mechanical_snapshots,
    f.empty_ebike_snapshots,
    f.full_snapshots,
    f.unavailable_snapshots,
    f.stale_installed_snapshots,
    f.installed_snapshots,
    f.capacity_mismatch_snapshots,
    f.capacity_checked_snapshots,
    round(f.empty_total_snapshots * 1.0 / nullif(f.renting_snapshots, 0), 4) as empty_rate_total,
    round(f.empty_mechanical_snapshots * 1.0 / nullif(f.renting_snapshots, 0), 4) as empty_rate_mechanical,
    round(f.empty_ebike_snapshots * 1.0 / nullif(f.renting_snapshots, 0), 4) as empty_rate_ebike,
    round(f.full_snapshots * 1.0 / nullif(f.returning_snapshots, 0), 4) as full_rate,
    round(f.unavailable_snapshots * 1.0 / nullif(f.operating_snapshots, 0), 4) as unavailability_rate,
    round(f.stale_installed_snapshots * 1.0 / nullif(f.installed_snapshots, 0), 4) as stale_rate_installed,
    round(f.capacity_mismatch_snapshots * 1.0 / nullif(f.capacity_checked_snapshots, 0), 4) as capacity_mismatch_rate
from daily_facts f
inner join {{ ref('dim_date') }} d
    on f.date_paris = d.date_paris
left join daily_intervals i
    on f.date_paris = i.date_paris
order by f.date_paris
