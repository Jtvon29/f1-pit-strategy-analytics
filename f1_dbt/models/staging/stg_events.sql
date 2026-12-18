with events as (

    select
        RoundNumber as round_number,
        Country as country,
        Location as location,
        OfficialEventName as official_event_name,
        EventDate as event_date,
        EventName as event_name,
        EventFormat as event_format,
        Session1 as session1,
        Session1Date as session1_date,
        Session1DateUtc as session1_date_utc,
        Session2 as session2,
        Session2Date as session2_date,
        Session2DateUtc as session2_date_utc,
        Session3 as session3,
        Session3Date as session3_date,
        Session3DateUtc as session3_date_utc,
        Session4 as session4,
        Session4Date as session4_date,
        Session4DateUtc as session4_date_utc,
        Session5 as session5,
        Session5Date as session5_date,
        Session5DateUtc as session5_date_utc,
        F1ApiSupport as f1_api_support,
        season,
        round,
        _source,
        _ingested_at

    from {{ source('bronze', 'events') }}

)

select * from events
