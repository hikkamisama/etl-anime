{{ config(materialized='table', schema='stg', tags=['staging']) }}

with records as (
    select p.batch_id, b.observed_at, item
    from {{ source('raw', 'image_batches') }} p
    join {{ source('etl', 'batches') }} b using (batch_id)
    cross join lateral jsonb_array_elements(p.payload->'items') item
    where p.batch_id = '{{ var("batch_id") }}'
), normalized as (
    select
        (item->>'id')::bigint as image_id,
        trim(item->>'url') as image_url,
        item->>'rating' as rating,
        nullif(trim(item->>'artist_name'), '') as artist_name,
        case when item->>'source_url' ~ '^https?://[^/[:space:]]+'
            then item->>'source_url' end as source_url,
        array(
            select distinct lower(trim(tag))
            from jsonb_array_elements_text(
                coalesce(nullif(item->'tags', 'null'::jsonb), '[]'::jsonb)
            ) tag
            where trim(tag) <> '' order by 1
        ) as tags,
        case when jsonb_typeof(item->'color_dominant') = 'array' then
            '#' || lpad(to_hex((item->'color_dominant'->>0)::int), 2, '0')
                || lpad(to_hex((item->'color_dominant'->>1)::int), 2, '0')
                || lpad(to_hex((item->'color_dominant'->>2)::int), 2, '0')
        end::char(7) as dominant_color_hex,
        coalesce(nullif(item->'color_palette', 'null'::jsonb), '[]'::jsonb) as color_palette,
        batch_id,
        observed_at
    from records
)
select *, cardinality(tags) as tag_count,
    md5(jsonb_build_array(
        image_url, rating, artist_name, source_url, tags,
        dominant_color_hex, color_palette
    )::text) as content_hash
from normalized
