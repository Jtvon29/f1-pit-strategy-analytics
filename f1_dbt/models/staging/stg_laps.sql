with laps as (

    select
        Driver as driver,
        DriverNumber as driver_number,
        LapNumber as lap_number,
        Stint as stint,
        SpeedI1 as speed_i1,
        SpeedI2 as speed_i2,
        SpeedFL as speed_fl,
        SpeedST as speed_st,
        IsPersonalBest as is_personal_best,
        Compound as compound,
        TyreLife as tyre_life,
        FreshTyre as fresh_tyre,
        Team as team,
        LapStartDate as lap_start_date,
        TrackStatus as track_status,
        Position as position,
        Deleted as deleted,
        DeletedReason as deleted_reason,
        FastF1Generated as fast_f1_generated,
        IsAccurate as is_accurate,
        Time_ms as time_ms,
        LapTime_ms as lap_time_ms,
        PitOutTime_ms as pit_out_time_ms,
        PitInTime_ms as pit_in_time_ms,
        Sector1Time_ms as sector1_time_ms,
        Sector2Time_ms as sector2_time_ms,
        Sector3Time_ms as sector3_time_ms,
        Sector1SessionTime_ms as sector1_session_time_ms,
        Sector2SessionTime_ms as sector2_session_time_ms,
        Sector3SessionTime_ms as sector3_session_time_ms,
        LapStartTime_ms as lap_start_time_ms,
        season,
        round,
        _source,
        _ingested_at

    from {{ source('bronze', 'laps') }}

)

select * from laps
