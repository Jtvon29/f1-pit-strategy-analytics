-- Grain: one row per season + round + driver + stop number

with pit_stops as (

    select * from {{ ref('stg_pit_stops') }}

),

results as (

    select season, round, driver_id, team_id
    from {{ ref('stg_results') }}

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
        {{ dbt_utils.generate_surrogate_key(['p.season', 'p.round', 'p.driver_id', 'p.stop']) }} as pit_stop_key,
        d.race_key,
        p.driver_id,
        t.team_key,
        p.season,
        p.round,
        p.stop as stop_number,
        p.lap as lap_number,
        p.time as pit_time_of_day,
        p.duration_ms

    from pit_stops as p
    inner join results as r
        on p.season = r.season
        and p.round = r.round
        and p.driver_id = r.driver_id
    inner join races as d
        on p.season = d.season
        and p.round = d.round
    left join teams as t
        on r.team_id = t.constructor_id
        and d.race_date >= t.valid_from
        and (t.valid_to is null or d.race_date < t.valid_to)

)

select * from final
