{{ config(materialized='view', schema='ods', tags=['history']) }}

select image_id, image_url, rating, artist_name, source_url, tags, tag_count,
       dominant_color_hex, color_palette, content_hash, batch_id, observed_at,
       dbt_scd_id as version_id,
       dbt_valid_from as valid_from,
       dbt_valid_to as valid_to,
       dbt_valid_to is null as is_current
from {{ ref('image_history_scd') }}
