with results as (

    select
        DriverNumber as driver_number,
        BroadcastName as broadcast_name,
        Abbreviation as abbreviation,
        DriverId as driver_id,
        TeamName as team_name,
        TeamColor as team_color,
        TeamId as team_id,
        FirstName as first_name,
        LastName as last_name,
        FullName as full_name,
        HeadshotUrl as headshot_url,
        CountryCode as country_code,
        Position as position,
        ClassifiedPosition as classified_position,
        GridPosition as grid_position,
        Status as status,
        Points as points,
        Laps as laps,
        Q1_ms as q1_ms,
        Q2_ms as q2_ms,
        Q3_ms as q3_ms,
        Time_ms as time_ms,
        season,
        round,
        _source,
        _ingested_at

    from {{ source('bronze', 'results') }}

)

select * from results
