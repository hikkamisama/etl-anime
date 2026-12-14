{{ config(tags=['mart']) }}
with expected as (
    select dominant_color_group, palette_diversity, count(*) as image_count,
           sum(tag_count) as total_tags, count(*) filter (where has_source) as with_source_count
    from {{ ref('image_colors') }} group by 1, 2
)
(select * from expected except all select * from {{ ref('palette_stats') }})
union all
(select * from {{ ref('palette_stats') }} except all select * from expected)
