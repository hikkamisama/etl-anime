{{ config(tags=['history']) }}
with versions as (
    select *, lead(valid_from) over (
        partition by image_id order by valid_from, version_id
    ) as next_valid_from
    from {{ ref('image_history') }}
)
select image_id from versions
where (valid_to is not null and valid_to <= valid_from)
   or (next_valid_from is not null and (valid_to is null or valid_to > next_valid_from))
