-- Every non-null rate across analytical marts must lie strictly within [0.0, 1.0].
with checks as (
    select 'mart_overview_daily' as mart_name, empty_rate_total as r from {{ ref('mart_overview_daily') }}
    union all
    select 'mart_overview_daily', empty_rate_mechanical from {{ ref('mart_overview_daily') }}
    union all
    select 'mart_overview_daily', empty_rate_ebike from {{ ref('mart_overview_daily') }}
    union all
    select 'mart_overview_daily', full_rate from {{ ref('mart_overview_daily') }}
    union all
    select 'mart_overview_daily', unavailability_rate from {{ ref('mart_overview_daily') }}
    union all
    select 'mart_overview_daily', interval_coverage_pct from {{ ref('mart_overview_daily') }}
    union all
    select 'mart_station_reliability', empty_rate_total from {{ ref('mart_station_reliability') }}
    union all
    select 'mart_station_reliability', empty_rate_mechanical from {{ ref('mart_station_reliability') }}
    union all
    select 'mart_station_reliability', empty_rate_ebike from {{ ref('mart_station_reliability') }}
    union all
    select 'mart_station_reliability', full_rate from {{ ref('mart_station_reliability') }}
    union all
    select 'mart_station_reliability', unavailability_rate from {{ ref('mart_station_reliability') }}
    union all
    select 'mart_station_reliability', operating_coverage_pct from {{ ref('mart_station_reliability') }}
    union all
    select 'mart_hourly_patterns', empty_rate_total from {{ ref('mart_hourly_patterns') }}
    union all
    select 'mart_hourly_patterns', full_rate from {{ ref('mart_hourly_patterns') }}
    union all
    select 'mart_hourly_patterns', unavailability_rate from {{ ref('mart_hourly_patterns') }}
    union all
    select 'mart_weather_holiday_hourly', empty_rate_total from {{ ref('mart_weather_holiday_hourly') }}
    union all
    select 'mart_weather_holiday_hourly', full_rate from {{ ref('mart_weather_holiday_hourly') }}
    union all
    select 'mart_weather_holiday_hourly', unavailability_rate from {{ ref('mart_weather_holiday_hourly') }}
    union all
    select 'mart_data_coverage_daily', interval_coverage_pct from {{ ref('mart_data_coverage_daily') }}
    union all
    select 'mart_data_coverage_daily', stale_rate_installed from {{ ref('mart_data_coverage_daily') }}
    union all
    select 'mart_data_coverage_daily', capacity_mismatch_rate from {{ ref('mart_data_coverage_daily') }}
)
select *
from checks
where r is not null and (r < 0.0 or r > 1.0)
