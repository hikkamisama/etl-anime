{{ config(tags=['history']) }}
select coalesce(h.image_id, i.image_id) as image_id
from (select * from {{ ref('image_history') }} where is_current) h
full outer join {{ ref('images') }} i using (image_id)
where h.image_id is null or i.image_id is null
   or h.content_hash is distinct from i.content_hash
