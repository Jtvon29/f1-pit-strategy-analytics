-- Grain: one row per season + round (one race weekend)

with events as (

    select * from {{ ref('stg_events') }}

),

-- Bronze may hold the same event more than once if it was re-ingested;
-- keep the most recently ingested row per season + round.
deduped as (

    select *
    from events
    qualify row_number() over (
        partition by season, round
        order by _ingested_at desc
    ) = 1

),

final as (

    select
        {{ dbt_utils.generate_surrogate_key(['season', 'round']) }} as race_key,
        season,
        round,
        event_name,
        official_event_name,
        event_format,
        country,
        location,
        event_date,
        session1,
        session1_date,
        session1_date_utc,
        session2,
        session2_date,
        session2_date_utc,
        session3,
        session3_date,
        session3_date_utc,
        session4,
        session4_date,
        session4_date_utc,
        session5,
        session5_date,
        session5_date_utc,
        f1_api_support

    from deduped

)

select * from final
