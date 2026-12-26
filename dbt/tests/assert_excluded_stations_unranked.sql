-- Excluded stations must never receive a ranking; eligible stations must always be ranked.
select
    station_id,
    is_eligible_for_ranking,
    exclusion_reason,
    priority_rank,
    unavailability_rank
from {{ ref('mart_station_reliability') }}
where
    (not is_eligible_for_ranking and (priority_rank is not null or unavailability_rank is not null))
    or (is_eligible_for_ranking and (priority_rank is null or unavailability_rank is null))
