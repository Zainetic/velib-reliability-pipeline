select
    school_year,
    holiday_name,
    start_date_paris,
    end_date_paris_exclusive,
    population,
    zone,
    location
from {{ source('raw', 'school_holidays') }}
