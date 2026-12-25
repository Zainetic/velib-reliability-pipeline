with raw_count as (
    select count(*) as n from {{ source('raw', 'station_status') }}
),
fact_count as (
    select count(*) as n from {{ ref('fct_station_availability') }}
)
select
    r.n as raw_rows,
    f.n as fact_rows
from raw_count r
cross join fact_count f
where r.n != f.n
