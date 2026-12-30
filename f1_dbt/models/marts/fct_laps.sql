-- Grain: one row per season + round + driver + lap_number
-- stg_laps only carries the driver abbreviation, so driver_id and team are
-- resolved through stg_results for the same season + round.

with laps as (

    select * from {{ ref('stg_laps') }}

),

results as (

    select season, round, abbreviation, driver_id, team_id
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
        {{ dbt_utils.generate_surrogate_key(['l.season', 'l.round', 'r.driver_id', 'l.lap_number']) }} as lap_key,
        d.race_key,
        r.driver_id,
        t.team_key,
        l.season,
        l.round,
        l.lap_number,
        l.stint,
        l.compound,
        l.tyre_life,
        l.fresh_tyre,
        l.position,
        l.track_status,
        l.is_personal_best,
        l.is_accurate,
        l.deleted,
        l.deleted_reason,
        l.fast_f1_generated,
        l.lap_time_ms,
        l.sector1_time_ms,
        l.sector2_time_ms,
        l.sector3_time_ms,
        l.speed_i1,
        l.speed_i2,
        l.speed_fl,
        l.speed_st,
        l.lap_start_date,
        l.lap_start_time_ms,
        l.pit_out_time_ms,
        l.pit_in_time_ms,
        l.time_ms

    from laps as l
    inner join results as r
        on l.season = r.season
        and l.round = r.round
        and l.driver = r.abbreviation
    inner join races as d
        on l.season = d.season
        and l.round = d.round
    left join teams as t
        on r.team_id = t.constructor_id
        and d.race_date >= t.valid_from
        and (t.valid_to is null or d.race_date < t.valid_to)

)

select * from final
