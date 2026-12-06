{{ config(
    materialized='incremental', schema='ods', unique_key='image_id',
    incremental_strategy='delete+insert', full_refresh=false,
    on_schema_change='fail', tags=['warehouse'],
    indexes=[{'columns': ['image_id'], 'unique': true}]
) }}

select s.*, current_timestamp as loaded_at
from {{ ref('images_clean') }} s
join {{ source('etl', 'batches') }} b using (batch_id)
where b.status = 'processing'
{% if is_incremental() %}
    and not exists (
        select 1 from {{ this }} old
        where old.image_id = s.image_id and old.content_hash = s.content_hash
    )
{% endif %}
