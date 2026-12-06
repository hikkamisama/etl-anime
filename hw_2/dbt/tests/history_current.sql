{{ config(tags=['history']) }}
select image_id
from {{ ref('image_history') }}
group by image_id
having count(*) filter (where is_current) <> 1
