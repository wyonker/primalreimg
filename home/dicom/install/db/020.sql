-- License: AGPL 3.0 or later (see LICENSE)
-- Version 1.00.00
-- 2026-12-28
-- Database step 20 (PRIMAL 6.01.01).

-- The colors each user sees (Options, Theme): light, dark, or auto to match their computer.
alter table user add column if not exists theme varchar(8) not null default 'light';
