-- Verify official French public & Paris (Zone C) school holiday boundary dates in dim_date.
with checks as (
    select
        date_paris,
        day_type,
        is_public_holiday,
        is_paris_school_holiday
    from {{ ref('dim_date') }}
    where date_paris in (
        date '2026-12-25',
        date '2026-12-28',
        date '2027-01-01',
        date '2027-01-04'
    )
)
select *
from checks
where
    (date_paris = date '2026-12-25' and not (day_type = 'public_holiday' and is_public_holiday and is_paris_school_holiday))
    or (date_paris = date '2026-12-28' and not (day_type = 'school_holiday_weekday' and not is_public_holiday and is_paris_school_holiday))
    or (date_paris = date '2027-01-01' and not (day_type = 'public_holiday' and is_public_holiday and is_paris_school_holiday))
    or (date_paris = date '2027-01-04' and not (day_type = 'normal_weekday' and not is_public_holiday and not is_paris_school_holiday))
