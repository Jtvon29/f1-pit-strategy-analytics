-- Diagnostic for tests/assert_laps_not_more_than_result.sql
-- Lists every driver and race where fct_laps has more than one lap row beyond the
-- result's laps_completed, with lap-number detail to see which laps are the extras.
--
-- Background: the lap table has the retirement lap as an extra row for drivers who
-- did not finish, which is why the test allows one extra lap for them. One driver
-- was disqualified after the race for receiving unwarranted assistance from
-- trackside marshals. They raced 30 laps, but the disqualification leaves them with
-- 0 laps in the result, so the lap table has 30 more rows than the result. The test
-- excludes disqualified drivers for that reason.
--
-- Not a test and not built by dbt. Compile it with `dbt compile --select laps_vs_result_diagnostic`
-- or run it with `dbt show --select laps_vs_result_diagnostic`.

select r.season, r.round, l.driver_id, r.status, r.laps_completed,
       count(*)                     as lap_rows,
       count(distinct l.lap_number) as distinct_laps,
       min(l.lap_number)            as first_lap,
       max(l.lap_number)            as last_lap
from {{ ref('fct_laps') }} l
join {{ ref('fct_results') }} r
  on l.race_key = r.race_key and l.driver_id = r.driver_id
group by all
having count(*) > max(r.laps_completed) + 1
