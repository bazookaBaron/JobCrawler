-- India job supply: boards to switch back on. THE OWNER RUNS THIS, after the code is live.
-- They were switched off in bulk on 2026-11-22. The next scheduled crawl picks them up.
-- Every board below returned India jobs when read on 2027-01-01. Nothing is deleted.
-- Safe to run twice. Undo is at the end.
begin;

create table if not exists crawler.board_reenable_20270101 (
  board_slug text primary key, was_enabled boolean not null, saved_at timestamptz not null default now());
revoke all on crawler.board_reenable_20270101 from public;
alter table crawler.board_reenable_20270101 enable row level security;

with pick(board_slug) as (values
  -- SuccessFactors: 51 boards with 5 or more India jobs
  ('aa-successfactors-apply-careers-dynatrace-com'), ('aa-successfactors-assaabloy-jobs2web-com'), ('aa-successfactors-basf-jobs'),
  ('aa-successfactors-careers-asianpaints-com'), ('aa-successfactors-careers-bureauveritas-com'), ('aa-successfactors-careers-capgemini-com'),
  ('aa-successfactors-careers-dolby-com'), ('aa-successfactors-careers-endress-com'), ('aa-successfactors-careers-ey-com'),
  ('aa-successfactors-careers-holcimgroup-com'), ('aa-successfactors-careers-liebherr-com'), ('aa-successfactors-careers-luminousindia-com'),
  ('aa-successfactors-careers-mccormick-com'), ('aa-successfactors-careers-novonordisk-com'), ('aa-successfactors-careers-oerlikon-com'),
  ('aa-successfactors-careers-orica-com'), ('aa-successfactors-careers-providence-in'), ('aa-successfactors-careers-reckitt-com'),
  ('aa-successfactors-careers-skyworksinc-com'), ('aa-successfactors-careers-sunpharma-com'), ('aa-successfactors-careers-swissre-com'),
  ('aa-successfactors-careers-tatamotors-com'), ('aa-successfactors-careers-te-com'), ('aa-successfactors-careers-vestas-com'),
  ('aa-successfactors-job-schindler-com'), ('aa-successfactors-joblistings-colt-net'), ('aa-successfactors-jobs-ametek-com'),
  ('aa-successfactors-jobs-barco-com'), ('aa-successfactors-jobs-boehringer-ingelheim-com'), ('aa-successfactors-jobs-bt-com'),
  ('aa-successfactors-jobs-cargill-com'), ('aa-successfactors-jobs-colgate-com'), ('aa-successfactors-jobs-danfoss-com'),
  ('aa-successfactors-jobs-engie-com'), ('aa-successfactors-jobs-exxonmobil-com'), ('aa-successfactors-jobs-ferrero-com'),
  ('aa-successfactors-jobs-innomotics-com'), ('aa-successfactors-jobs-komaxgroup-com'), ('aa-successfactors-jobs-lr-org'),
  ('aa-successfactors-jobs-mahindracareers-com'), ('aa-successfactors-jobs-mcdonalds-com'), ('aa-successfactors-jobs-teradyne-com'),
  ('aa-successfactors-jobs-tetrapak-com'), ('aa-successfactors-jobs-tuvsud-com'), ('aa-successfactors-jobs-volkswagen-group-com'),
  ('aa-successfactors-jobs-volvogroup-com'), ('aa-successfactors-jobs-worldline-com'), ('aa-successfactors-jobsearch-alstom-com'),
  ('aa-successfactors-join-cnh-com'), ('aa-successfactors-southasiacareers-deloitte-com'), ('aa-successfactors-www-jobs-atlascopcogroup-com'),
  -- Lever: 70 boards with India jobs that are off today
  ('aa-lever-100ms'), ('aa-lever-acceldata'), ('aa-lever-aeratechnology'), ('aa-lever-aleph'),
  ('aa-lever-biocatch'), ('aa-lever-brevo'), ('aa-lever-brillio-2'), ('aa-lever-cagents'),
  ('aa-lever-coupa'), ('aa-lever-cred'), ('aa-lever-crypto'), ('aa-lever-dozee'),
  ('aa-lever-emma-sleep'), ('aa-lever-endpointclinical'), ('aa-lever-entrata'), ('aa-lever-factor'),
  ('aa-lever-fampay'), ('aa-lever-floqast'), ('aa-lever-gohighlevel'), ('aa-lever-greenlight'),
  ('aa-lever-gushwork'), ('aa-lever-hevodata'), ('aa-lever-highstreetit'), ('aa-lever-ion'),
  ('aa-lever-jumpcloud'), ('aa-lever-kobie'), ('aa-lever-levelai'), ('aa-lever-lyrahealth'),
  ('aa-lever-matillion'), ('aa-lever-meesho'), ('aa-lever-megaport'), ('aa-lever-merklescience'),
  ('aa-lever-mindtickle'), ('aa-lever-moonpay'), ('aa-lever-netomi'), ('aa-lever-nium'),
  ('aa-lever-novaspace'), ('aa-lever-omnidian'), ('aa-lever-onit'), ('aa-lever-pditechnologies'),
  ('aa-lever-peoplegrove'), ('aa-lever-perforce'), ('aa-lever-pocketfm'), ('aa-lever-portcast'),
  ('aa-lever-protolabs'), ('aa-lever-repurposeglobal'), ('aa-lever-resilinc'), ('aa-lever-rws'),
  ('aa-lever-safe'), ('aa-lever-saviynt'), ('aa-lever-shakudo'), ('aa-lever-smarsh'),
  ('aa-lever-spreetail'), ('aa-lever-sprinto'), ('aa-lever-sunsrce'), ('aa-lever-termgrid'),
  ('aa-lever-thinkahead'), ('aa-lever-tryjeeves'), ('aa-lever-unlimit'), ('aa-lever-uvcyber'),
  ('aa-lever-valgenesis'), ('aa-lever-velaura'), ('aa-lever-wahed-com'), ('aa-lever-weloglobal'),
  ('aa-lever-wmg'), ('aa-lever-xsolla'), ('aa-lever-yassir'), ('aa-lever-z1tech'),
  ('aa-lever-zeta'), ('aa-lever-zimperium')
)
insert into crawler.board_reenable_20270101 (board_slug, was_enabled)
select b.board_slug, b.is_enabled from crawler.job_board b join pick using (board_slug)
on conflict (board_slug) do nothing;

update crawler.job_board b
   set is_enabled = true, consecutive_failures = 0, last_error = null, updated_at = now()
  from crawler.board_reenable_20270101 r
 where r.board_slug = b.board_slug and not b.is_enabled;

-- Check: every row should say true.
select b.is_enabled, b.monitor_type, count(*)
  from crawler.job_board b join crawler.board_reenable_20270101 using (board_slug) group by 1, 2;
commit;

-- UNDO:
-- update crawler.job_board b set is_enabled = r.was_enabled, updated_at = now()
--   from crawler.board_reenable_20270101 r where r.board_slug = b.board_slug;
-- drop table crawler.board_reenable_20270101;
