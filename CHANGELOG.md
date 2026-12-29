# PRIMAL Reimagined change log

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
