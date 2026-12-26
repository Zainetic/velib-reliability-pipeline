with network_slots as (
    select
        count(*)::bigint as expected_network_slots
    from {{ ref('int_expected_intervals') }}
),

station_agg as (
    select
        station_id,
        count(distinct snapshot_slot_utc)::bigint as observed_snapshots,
        sum(case when is_operating then 1 else 0 end)::bigint as operating_snapshots,
        count(is_empty_total)::bigint as renting_snapshots,
        count(is_full)::bigint as returning_snapshots,
        sum(case when is_rush_hour and is_empty_total is not null then 1 else 0 end)::bigint as rush_renting_snapshots,
        sum(case when is_rush_hour and is_full is not null then 1 else 0 end)::bigint as rush_returning_snapshots,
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
        sum(case when is_rush_hour and is_empty_total then 1 else 0 end)::bigint as rush_empty_total_snapshots,
        sum(case when is_rush_hour and is_full then 1 else 0 end)::bigint as rush_full_snapshots,
        sum(case when is_installed and is_stale then 1 else 0 end)::bigint as stale_installed_snapshots,
        sum(case when is_installed then 1 else 0 end)::bigint as installed_snapshots,
        sum(case when has_capacity_mismatch then 1 else 0 end)::bigint as capacity_mismatch_snapshots,
        count(has_capacity_mismatch)::bigint as capacity_checked_snapshots
    from {{ ref('fct_station_availability') }}
    group by 1
),

base as (
    select
        ds.station_id,
        ds.station_code,
        ds.station_name,
        ds.lat,
        ds.lon,
        ds.capacity,
        ds.has_credit_card_terminal,
        ds.has_capacity_changed,
        ns.expected_network_slots,
        coalesce(sa.observed_snapshots, 0)::bigint as observed_snapshots,
        coalesce(sa.operating_snapshots, 0)::bigint as operating_snapshots,
        coalesce(sa.renting_snapshots, 0)::bigint as renting_snapshots,
        coalesce(sa.returning_snapshots, 0)::bigint as returning_snapshots,
        coalesce(sa.rush_renting_snapshots, 0)::bigint as rush_renting_snapshots,
        coalesce(sa.rush_returning_snapshots, 0)::bigint as rush_returning_snapshots,
        coalesce(sa.empty_total_snapshots, 0)::bigint as empty_total_snapshots,
        coalesce(sa.empty_mechanical_snapshots, 0)::bigint as empty_mechanical_snapshots,
        coalesce(sa.empty_ebike_snapshots, 0)::bigint as empty_ebike_snapshots,
        coalesce(sa.full_snapshots, 0)::bigint as full_snapshots,
        coalesce(sa.unavailable_snapshots, 0)::bigint as unavailable_snapshots,
        coalesce(sa.rush_empty_total_snapshots, 0)::bigint as rush_empty_total_snapshots,
        coalesce(sa.rush_full_snapshots, 0)::bigint as rush_full_snapshots,
        coalesce(sa.stale_installed_snapshots, 0)::bigint as stale_installed_snapshots,
        coalesce(sa.installed_snapshots, 0)::bigint as installed_snapshots,
        coalesce(sa.capacity_mismatch_snapshots, 0)::bigint as capacity_mismatch_snapshots,
        coalesce(sa.capacity_checked_snapshots, 0)::bigint as capacity_checked_snapshots,
        round(
            coalesce(sa.observed_snapshots, 0) * 1.0 / nullif(ns.expected_network_slots, 0), 4
        ) as snapshot_coverage_pct,
        round(
            coalesce(sa.operating_snapshots, 0) * 1.0 / nullif(ns.expected_network_slots, 0), 4
        ) as operating_coverage_pct,
        (
            coalesce(sa.operating_snapshots, 0) > 0
            and (coalesce(sa.operating_snapshots, 0) * 1.0 / nullif(ns.expected_network_slots, 0))
                >= {{ var('min_coverage_pct') }}
        ) as is_eligible_for_ranking,
        case
            when coalesce(sa.operating_snapshots, 0) = 0 then 'not_installed_or_operating'
            when (coalesce(sa.operating_snapshots, 0) * 1.0 / nullif(ns.expected_network_slots, 0))
                < {{ var('min_coverage_pct') }}
                then 'below_min_coverage'
            else 'included'
        end as exclusion_reason,
        round(sa.empty_total_snapshots * 1.0 / nullif(sa.renting_snapshots, 0), 4) as empty_rate_total,
        round(sa.empty_mechanical_snapshots * 1.0 / nullif(sa.renting_snapshots, 0), 4) as empty_rate_mechanical,
        round(sa.empty_ebike_snapshots * 1.0 / nullif(sa.renting_snapshots, 0), 4) as empty_rate_ebike,
        round(sa.full_snapshots * 1.0 / nullif(sa.returning_snapshots, 0), 4) as full_rate,
        round(sa.unavailable_snapshots * 1.0 / nullif(sa.operating_snapshots, 0), 4) as unavailability_rate,
        round(sa.rush_empty_total_snapshots * 1.0 / nullif(sa.rush_renting_snapshots, 0), 4) as rush_hour_empty_rate,
        round(sa.rush_full_snapshots * 1.0 / nullif(sa.rush_returning_snapshots, 0), 4) as rush_hour_full_rate,
        round(sa.stale_installed_snapshots * 1.0 / nullif(sa.installed_snapshots, 0), 4) as stale_rate_installed,
        round(sa.capacity_mismatch_snapshots * 1.0 / nullif(sa.capacity_checked_snapshots, 0), 4) as capacity_mismatch_rate
    from {{ ref('dim_station') }} ds
    left join station_agg sa
        on ds.station_id = sa.station_id
    cross join network_slots ns
)

select
    *,
    case
        when is_eligible_for_ranking then round(unavailability_rate * capacity, 4)
        else null
    end as priority_score,
    case
        when is_eligible_for_ranking then
            row_number() over (
                partition by is_eligible_for_ranking
                order by (unavailability_rate * capacity) desc, unavailability_rate desc, station_id asc
            )
        else null
    end as priority_rank,
    case
        when is_eligible_for_ranking then
            row_number() over (
                partition by is_eligible_for_ranking
                order by unavailability_rate desc, capacity desc, station_id asc
            )
        else null
    end as unavailability_rank
from base
order by
    is_eligible_for_ranking desc,
    priority_rank asc nulls last,
    station_id asc
