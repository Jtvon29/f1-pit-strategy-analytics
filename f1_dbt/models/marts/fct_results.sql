-- Grain: one row per season + round + driver (a driver's race result)

with results as (

    select * from {{ ref('stg_results') }}

),

races as (

    select race_key, season, round, cast(event_date as date) as race_date
    from {{ ref('dim_race') }}

),

teams as (

    select * from {{ ref('dim_team') }}

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['r.season', 'r.round', 'r.driver_id']) }} as result_key,
        d.race_key,
        r.driver_id,
        t.team_key,
        r.season,
        r.round,
        r.driver_number,
        r.grid_position,
        r.position,
        r.classified_position,
        r.status,
        r.points,
        r.laps as laps_completed,
        r.q1_ms,
        r.q2_ms,
        r.q3_ms,
        r.time_ms

    from results as r
    inner join races as d
        on r.season = d.season
        and r.round = d.round
    left join teams as t
        on r.team_id = t.constructor_id
        and d.race_date >= t.valid_from
        and (t.valid_to is null or d.race_date < t.valid_to)

)

select * from final
