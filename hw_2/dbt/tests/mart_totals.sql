{{ config(tags=['mart']) }}
with ods as (
    select count(*) as images, sum(cardinality(tags)) as tags, count(source_url) as sources
    from {{ ref('images') }} where rating = 'safe'
), mart as (
    select sum(image_count) as images, sum(total_tags) as tags, sum(with_source_count) as sources
    from {{ ref('palette_stats') }}
)
select * from ods cross join mart
where (ods.images, ods.tags, ods.sources) is distinct from (mart.images, mart.tags, mart.sources)
