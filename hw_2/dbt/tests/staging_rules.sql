{{ config(tags=['staging']) }}
select image_id
from {{ ref('images_clean') }}
where image_id <= 0
   or image_url !~ '^https?://[^/[:space:]]+'
   or tag_count <> cardinality(tags)
   or (dominant_color_hex is not null and dominant_color_hex !~ '^#[0-9a-f]{6}$')
   or jsonb_typeof(color_palette) <> 'array'
