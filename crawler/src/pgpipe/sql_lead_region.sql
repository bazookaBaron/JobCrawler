-- Owner runs this once before the first load of leads_balance.py (additive, safe to repeat).
-- country stays 'US' | 'IN' | 'EU' | null; regions holds every region a multi-country employer hires in.
alter table crawler.company_contact add column if not exists country_how text;
alter table crawler.company_contact add column if not exists regions text[];
alter table crawler.company add column if not exists contacts_checked_at timestamptz;
