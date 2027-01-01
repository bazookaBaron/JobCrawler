-- Pay estimates, kept apart from stated pay, and the one view the site should read.
-- Safe to run again. Adds a table and a view; changes no existing data.
create table if not exists crawler.company_pay_estimate (
  company_slug text not null, role_family text not null, country text not null, currency text not null,
  pay_low integer not null, pay_median integer not null, pay_high integer not null,
  companies integer not null,            -- how many similar companies it rests on
  basis text not null,                   -- type+level | level | role
  as_of date not null,
  primary key (company_slug, role_family, country)
);
alter table crawler.company_pay_estimate enable row level security;   -- no policy: server only, like company_pay
revoke all on crawler.company_pay_estimate from public, anon, authenticated;
grant select, insert, update, delete on crawler.company_pay_estimate to service_role;

-- Display rules: full-time yearly pay in the country's own currency; nothing older than a year; no internships;
-- adverts first, then visa filings (3 or more, so no one person's pay shows), then reported averages (5 or more);
-- an estimate only when the company and role have no other figure, and always labelled as one.
create or replace view crawler.company_pay_shown with (security_invoker = true) as
with stated as (
  select company_slug, role_family, country, currency,
         case when source = 'advert' then 'advert' when source in ('lca', 'perm') then 'filing' else 'reported' end as kind,
         min(pay_low) as pay_low, max(pay_high) as pay_high,
         round(sum(pay_median::numeric * samples) / sum(samples)) as pay_typical,
         sum(samples) as samples, max(as_of) as as_of
  from crawler.company_pay
  where as_of > current_date - 365 and samples > 0 and coalesce(level, '') <> 'intern'
    and (country = 'US' and currency = 'USD' or country = 'IN' and currency = 'INR' or country = 'EU')
  group by 1, 2, 3, 4, 5
), best as (
  select distinct on (company_slug, role_family, country) *
  from stated
  where kind = 'advert' or kind = 'filing' and samples >= 3 or kind = 'reported' and samples >= 5
  order by company_slug, role_family, country, array_position(array['advert', 'filing', 'reported'], kind), samples desc
)
select company_slug, role_family, country, currency, pay_low::bigint as pay_low, pay_typical::bigint as pay_typical,
       pay_high::bigint as pay_high, kind,
       pay_high > pay_low as is_range, samples::bigint as samples,
       case kind when 'advert' then 'Stated in ' || samples || case when samples = 1 then ' job advert' else ' job adverts' end
                 when 'filing' then 'From ' || samples || ' US visa filings'
                 else 'Average reported by ' || samples || ' people' end as label,
       as_of
from best
union all
select e.company_slug, e.role_family, e.country, e.currency, e.pay_low, e.pay_median, e.pay_high, 'estimate',
       true, e.companies, 'Estimate from ' || e.companies || ' similar companies', e.as_of
from crawler.company_pay_estimate e
where e.as_of > current_date - 365
  and not exists (select 1 from best b where b.company_slug = e.company_slug and b.role_family = e.role_family
                  and b.country = e.country);
revoke all on crawler.company_pay_shown from public, anon, authenticated;
grant select on crawler.company_pay_shown to service_role;
