{% macro refresh_groups() %}
{% if is_incremental() %}
    -- Runs inside the model transaction. A group can lose its last image.
    create temporary table touched_groups on commit drop as
    with changed as (
        select c.*
        from {{ ref('image_colors') }} c
        join {{ source('etl', 'batches') }} b using (batch_id)
        where b.status = 'processing' and b.batch_id = '{{ var("batch_id") }}'
    )
    select dominant_color_group, palette_diversity from changed
    union
    select previous_color_group, previous_diversity
    from changed where previous_color_group is not null;

    delete from {{ this }} m using touched_groups g
    where m.dominant_color_group = g.dominant_color_group
      and m.palette_diversity = g.palette_diversity
{% endif %}
{% endmacro %}
