-- Verify dim_date correctly captures the Europe/Paris spring-forward DST change on 2027-03-28.
with checks as (
    select
        max(case when date_paris = date '2027-03-27' then utc_offset_hours_noon end) as mar27_offset,
        max(case when date_paris = date '2027-03-28' then utc_offset_hours_noon end) as mar28_offset,
        max(case when date_paris = date '2027-03-28' then is_dst_transition_day end) as mar28_is_transition
    from {{ ref('dim_date') }}
)
select *
from checks
where
    mar27_offset != 1
    or mar28_offset != 2
    or mar28_is_transition is not true
