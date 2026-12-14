{{ config(schema='int', materialized='view', tags=['colors'],
          pre_hook="{{ install_color_group() }}") }}

with images as (
    select *, decode(substr(dominant_color_hex, 2), 'hex') as rgb
    from {{ ref('images') }} where rating = 'safe'
)
select image_id, batch_id, content_hash, tag_count, source_url is not null as has_source,
       int.color_group(get_byte(rgb,0), get_byte(rgb,1), get_byte(rgb,2)) as dominant_color_group,
       (select count(distinct int.color_group(
           (c->>0)::int, (c->>1)::int, (c->>2)::int
       ))::int from jsonb_array_elements(color_palette) c) as palette_diversity
from images
