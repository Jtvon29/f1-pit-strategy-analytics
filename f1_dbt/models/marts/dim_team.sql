-- Grain: one row per team_id + valid_from (type 2 history)
-- team_id is the stable franchise lineage (e.g. sauber spans Alfa Romeo, Kick Sauber, Audi).
-- constructor_id / team_name are the identity used during each valid_from..valid_to window.
-- valid_to is exclusive; a null valid_to means the row is current.

with team_history as (

    select * from {{ ref('team_history') }}

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['team_id', 'valid_from']) }} as team_key,
        team_id,
        constructor_id,
        team_name,
        cast(valid_from as date) as valid_from,
        cast(valid_to as date) as valid_to,
        valid_to is null as is_current

    from team_history

)

select * from final
