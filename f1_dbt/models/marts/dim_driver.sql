-- Grain: one row per driver (driver_id)
-- Attributes reflect the driver's most recent appearance in results.

with results as (

    select * from {{ ref('stg_results') }}

),

latest_per_driver as (

    select *
    from results
    qualify row_number() over (
        partition by driver_id
        order by season desc, round desc, _ingested_at desc
    ) = 1

),

first_last_seasons as (

    select
        driver_id,
        min(season) as first_season,
        max(season) as last_season
    from results
    group by driver_id

),

final as (

    select
        l.driver_id,
        l.abbreviation,
        l.driver_number,
        l.first_name,
        l.last_name,
        l.full_name,
        l.broadcast_name,
        l.country_code,
        l.headshot_url,
        s.first_season,
        s.last_season

    from latest_per_driver as l
    inner join first_last_seasons as s
        on l.driver_id = s.driver_id

)

select * from final
