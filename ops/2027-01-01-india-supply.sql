-- India job supply: boards to switch back on. RUN BY THE OWNER, after the code is live.
-- The next scheduled crawl picks the boards up.
-- Nothing is deleted. Undo is at the end of this file.
begin;

-- 0. Remember what was off (used by the undo).
create table if not exists crawler.board_reenable_20270101 as
  select board_slug, monitor_type, is_enabled, consecutive_failures, now() as saved_at
  from crawler.job_board
  where not is_enabled
    and (monitor_type in ('lever', 'successfactors')
         or (monitor_type = 'rss' and monitor_config->>'preset' = 'successfactors'));

-- 1. Look before you leap: expect about 421 lever, 190 rss, 2 successfactors.
select monitor_type, count(*) from crawler.board_reenable_20270101 group by 1 order by 1;

-- 2. Switch on. Boards that answered "gone" stay off.
update crawler.job_board b
   set is_enabled = true, consecutive_failures = 0, last_error = null, updated_at = now()
  from crawler.board_reenable_20270101 r
 where r.board_slug = b.board_slug
   and not b.is_enabled
   and coalesce(b.gone_count, 0) = 0;

commit;

-- UNDO (only if needed):
-- update crawler.job_board b set is_enabled = false, updated_at = now()
--   from crawler.board_reenable_20270101 r where r.board_slug = b.board_slug;
-- drop table crawler.board_reenable_20270101;
