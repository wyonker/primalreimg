-- License: AGPL 3.0 or later (see LICENSE)
-- Version 1.00.00
-- 2026-12-30
-- Database step 21 (PRIMAL 6.02.00).

-- The PRIMAL version each server has finished installing or upgrading to (version_done: prim_server doesn't run
-- after an upgrade with something to do until this says it is finished), and the last one the primal account was
-- told about (version_seen).
create table if not exists server_version (servername varchar(64) not null primary key,
	version_done varchar(16) not null default '',
	version_seen varchar(16) not null default '',
	tdone datetime null default null);

-- Who asked for access in the last day, and from which address: each may ask once every 24 hours.
create table if not exists access_try (id bigint(10) UNSIGNED not null AUTO_INCREMENT primary key,
	loginid varchar(36) not null default '',
	ip varchar(45) not null default '',
	ttry datetime not null,
	index loginid (loginid), index ip (ip), index ttry (ttry));
alter table access_request add column if not exists ip varchar(45) not null default '' after note;

-- AD checks an AD account's password, so PRIMAL keeps none for it.  The primal account is always a local one.
update user set password = '' where ad_user = 1 and loginid <> 'primal';
