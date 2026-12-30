-- Lap rows should not exceed the result's completed laps.
-- Tolerance: -- Tolerance: a driver may have one extra lap row when their last lap has no lap
-- time, because they started that lap but never completed it. Status can't be used
-- for this: a driver who stops late can still be classified, and lapped finishers
-- can have an untimed lap after the flag. Disqualified drivers are excluded
-- because their result lap count is reduced after the fact.

select l.race_key, l.driver_id, max(r.status) as status,
       count(*) as lap_rows, max(r.laps_completed) as laps_completed
from {{ ref('fct_laps') }} l
join {{ ref('fct_results') }} r using (race_key, driver_id)
where r.status <> 'Disqualified'
group by l.race_key, l.driver_id
having count(*) > max(r.laps_completed)
    + case when max_by(l.lap_time_ms, l.lap_number) is null
               then 1 else 0 end
