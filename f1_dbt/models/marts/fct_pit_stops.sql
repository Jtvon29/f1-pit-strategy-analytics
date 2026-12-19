-- Grain: one row per season + round + driver + stop number
-- compound_after is null when there is no following lap (e.g. stop on the final lap or a retirement).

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

laps as (

    select
        season,
        round,
        driver_id,
        lap_number,
        stint,
        compound,
        tyre_life,
        fresh_tyre
    from {{ ref('fct_laps') }}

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
        p.duration_ms,
        lb.stint as stint_before,
        lb.compound as compound_before,
        lb.tyre_life as tyre_life_before,
        la.compound as compound_after,
        la.fresh_tyre as fresh_tyre_after

    from pit_stops as p
    inner join results as r
        on p.season = r.season
        and p.round = r.round
        and p.driver_id = r.driver_id
    inner join races as d
        on p.season = d.season
        and p.round = d.round
    left join teams as t
        on r.team_id = t.team_id
        and d.race_date >= t.valid_from
        and (t.valid_to is null or d.race_date < t.valid_to)
    -- tyre state on the lap the stop happened (old set) and the next lap (new set)
    left join laps as lb
        on p.season = lb.season
        and p.round = lb.round
        and p.driver_id = lb.driver_id
        and p.lap = lb.lap_number
    left join laps as la
        on p.season = la.season
        and p.round = la.round
        and p.driver_id = la.driver_id
        and p.lap + 1 = la.lap_number

)

select * from final
