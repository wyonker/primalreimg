# PRIMAL Reimagined change log

## 6.02.00 (2026-12-30)

**This upgrade has steps to do.**  `prim_server` doesn't run again until they are done.  Install the packages, then log
in as primal: the page shows each command to run on the server, and Finish starts PRIMAL.

Before you upgrade:

- Do it while nothing is being received: the version you upgrade from can cut off a study that is still coming in.
- Save a copy of `/opt/primal/scripts/get_key_image.bash` if this server uses it.  It is no longer part of PRIMAL, and
  the upgrade removes it.  `keyimage.conf.example` is gone too.
- Make sure someone knows the primal account's password.  `primal_setup password` sets a new one after the upgrade.

Changed:

- Script rules run only from `/usr/local/primal`.  You make that folder and put your scripts in it; PRIMAL never does.  A
  script rule can't be saved until its script is there, is executable and its name ends in `.bash`.
- `prim_server` lets studies that are still coming in finish, for up to 10 minutes, before it stops or restarts.
- The web pages guide you through a new install and through upgrades.  They run nothing as root: they show one command at
  a time, and go on once it has worked.  After any upgrade primal's first login says what changed.
- While an upgrade isn't finished, only primal can log in.
- A new install has no users until its last step, where `primal_setup` asks for the primal account's password.  There is no
  setup code any more, and no default password.  The AD settings are asked for there too.
- `primal_setup password` sets a new password for the primal account and turns it back on.
- Every failed login gives the same message, with a link to request access.  The audit log has the real reason.
- AD is only asked about accounts that have AD User ticked.
- Requesting access never contacts AD.  Each name and each computer address can ask once every 24 hours.  Requests for a name
  that has an account, or that was declined, are dropped and logged.
- PRIMAL keeps no password for AD accounts: any still stored are removed.

## 6.01.03 (2026-12-29)

- `prim_server` is no longer built with DCMTK: it runs the DCMTK programs installed on the server, so DCMTK can be
  updated without rebuilding PRIMAL.  It uses the first complete DCMTK in `/opt/primal/bin` (the `primal-dcmtk`
  package), `/usr/local/bin` or `/usr/bin`, and the log says which.  Without one it does not start.
- A processing rule now runs over the whole study before the next rule starts, so the log lists the files rule by rule.

## 6.01.02 (2026-12-28)

- `primal_setup` now upgrades servers that have a PRIMAL from before the packages: it runs `install.bash` to clear
  the old services away and `migrate_layout.bash` to move the studies, when they are needed.
- `install.bash` no longer builds or installs anything.  The packages are on the Releases page.

## 6.01.01 (2026-12-28)

Initial release.
