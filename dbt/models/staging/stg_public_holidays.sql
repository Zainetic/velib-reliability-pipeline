select
    holiday_date,
    holiday_name,
    zone
from {{ source('raw', 'public_holidays') }}
