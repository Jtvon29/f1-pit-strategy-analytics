-- Lap rows should not exceed the result's completed laps.
-- Tolerance: drivers who did not finish may have one extra lap row (the lap they
-- stopped on is recorded but not counted as completed). Disqualified drivers are
-- excluded because their result lap count is reduced after the fact.
-- Returns one row per offending driver and race.

select l.race_key, l.driver_id, max(r.status) as status,
       count(*) as lap_rows, max(r.laps_completed) as laps_completed
from {{ ref('fct_laps') }} l
join {{ ref('fct_results') }} r using (race_key, driver_id)
where r.status <> 'Disqualified'
group by l.race_key, l.driver_id
having count(*) > max(r.laps_completed)
    + max(case when r.status = 'Finished'
                or r.status like '+%Lap%'
                or r.status = 'Lapped'
               then 0 else 1 end)
