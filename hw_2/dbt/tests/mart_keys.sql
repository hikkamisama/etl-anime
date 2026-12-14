{{ config(tags=['mart']) }}
select dominant_color_group, palette_diversity
from {{ ref('palette_stats') }}
group by 1, 2
having count(*) <> 1 or min(image_count) <= 0 or min(total_tags) < 0
    or min(with_source_count) < 0 or max(with_source_count - image_count) > 0
    or palette_diversity not between 0 and 9
