{{ config(schema='mart', materialized='incremental', incremental_strategy='append',
          pre_hook="{{ refresh_groups() }}", tags=['mart'],
          indexes=[{'columns': ['dominant_color_group','palette_diversity'], 'unique': true}]) }}

-- depends_on: {{ source('etl', 'batches') }}
select dominant_color_group, palette_diversity, count(*) as image_count,
       sum(tag_count) as total_tags, count(*) filter (where has_source) as with_source_count
from {{ ref('image_colors') }}
{% if is_incremental() %}
join touched_groups using (dominant_color_group, palette_diversity)
{% endif %}
group by dominant_color_group, palette_diversity
