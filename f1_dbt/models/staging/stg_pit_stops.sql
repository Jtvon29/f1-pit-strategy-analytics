with pit_stops as (

    select
        driverId as driver_id,
        stop,
        lap,
        time,
        duration_ms,
        season,
        round,
        _source,
        _ingested_at

    from {{ source('bronze', 'pit_stops') }}

)

select * from pit_stops
