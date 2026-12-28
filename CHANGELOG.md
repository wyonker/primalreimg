# PRIMAL Reimagined change log

## 6.01.02 (2026-12-28)

- `primal_setup` now upgrades servers that have a PRIMAL from before the packages: it runs `install.bash` to clear
  the old services away and `migrate_layout.bash` to move the studies, when they are needed.
- `install.bash` no longer builds or installs anything.  The packages are on the Releases page.

## 6.01.01 (2026-12-28)

Initial release.
