{{ config(schema='int', materialized='incremental', unique_key='image_id',
          incremental_strategy='delete+insert', tags=['colors'],
          indexes=[{'columns': ['image_id'], 'unique': true}]) }}

-- Keep both keys across a retry between publishing the details and the mart.
select f.*,
{% if is_incremental() %}
       old.dominant_color_group as previous_color_group,
       old.palette_diversity as previous_diversity
from {{ ref('image_features') }} f
left join {{ this }} old using (image_id)
where old.content_hash is distinct from f.content_hash
{% else %}
       null::text as previous_color_group,
       null::int as previous_diversity
from {{ ref('image_features') }} f
{% endif %}
