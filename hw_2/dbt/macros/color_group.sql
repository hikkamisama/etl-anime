{% macro install_color_group() %}
create or replace function int.color_group(r integer, g integer, b integer)
returns text language plpgsql immutable parallel safe as $$
declare
    peak integer := greatest(r,g,b);
    delta integer := peak - least(r,g,b);
    hue numeric;
begin
    if r is null or g is null or b is null then return 'unknown'; end if;
    -- HSV saturation < 15%, including black. Compare integers at the boundary.
    if peak = 0 or 20 * delta < 3 * peak then return 'neutral'; end if;
    hue := case peak
        when r then 60.0 * (g-b) / delta
        when g then 120 + 60.0 * (b-r) / delta
        else 240 + 60.0 * (r-g) / delta end;
    if hue < 0 then hue := hue + 360; end if;
    return case
        when hue < 15 or hue >= 345 then 'red'
        when hue < 45 then 'orange'
        when hue < 75 then 'yellow'
        when hue < 165 then 'green'
        when hue < 195 then 'cyan'
        when hue < 255 then 'blue'
        when hue < 285 then 'purple'
        else 'pink' end;
end;
$$
{% endmacro %}
