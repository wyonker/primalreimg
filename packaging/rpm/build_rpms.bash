#!/bin/bash
#Version 1.02.00
#2026-12-29
# Author:  Will Yonker
# License: AGPL 3.0 or later (see LICENSE)
#
# Builds the PRIMAL RPMs: primal-dcmtk (+ -devel), primal-server and primal-web.
#
#   packaging/rpm/build_rpms.bash [target ...]   build in clean mock build roots, one per target
#                                                (default: almalinux-9-x86_64 almalinux-10-x86_64)
#   packaging/rpm/build_rpms.bash --local        build on this machine with rpmbuild (needs the
#                                                BuildRequires installed)
#   --dcmtk <file>                               the DCMTK source (dcmtk-<version>.tar.gz) to build
#                                                from; otherwise dcmtk-<version>.tar.gz in the top
#                                                folder or packaging/rpm/out, else it is downloaded
#   --no-dcmtk                                   build only PRIMAL, which doesn't need DCMTK to build; the
#                                                primal-dcmtk packages an earlier build left in
#                                                out/<target> stay there
#
# mock: dnf install mock (EPEL) and add yourself to the mock group.  Results go to packaging/rpm/out/<target>/
# (out/local/ with --local).
# The primal version is etc/primal/primal.version; DCMTK's version and SHA-256 are below: to move
# to another release, change them together with primal-dcmtk.spec, after testing prim_server with it.

set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
OUT="$HERE/out"
TOP="$OUT/rpmbuild"

DCMTK_VERSION="3.7.1"
DCMTK_SHA256="eb8ea1ae79a8423033efec28ebb2306a2bbb9d59bad1c6e529f3d50015276afc"
DCMTK_URL="https://dicom.offis.de/download/dcmtk/dcmtk${DCMTK_VERSION//./}/dcmtk-${DCMTK_VERSION}.tar.gz"
VERSION=$(head -1 "$REPO/etc/primal/primal.version" | tr -d '\r[:space:]')
SPEC_DCMTK_VERSION=$(sed -n 's/^Version:[[:space:]]*//p' "$HERE/primal-dcmtk.spec")

fDie() { echo "ERROR:  $1" >&2; exit 1; }
[[ "$VERSION" =~ ^[0-9]+(\.[0-9]+)*$ ]] || fDie "etc/primal/primal.version ('$VERSION') is not a version number."
[ "$DCMTK_VERSION" == "$SPEC_DCMTK_VERSION" ] || fDie "build_rpms.bash builds DCMTK $DCMTK_VERSION but primal-dcmtk.spec is $SPEC_DCMTK_VERSION; change them together."

LOCAL=0
SKIP_DCMTK=0
TARGETS=""
DCMTK_GIVEN=""
while [ $# -gt 0 ]
do
	case "$1" in
		--local) LOCAL=1 ;;
		--dcmtk)
			[ $# -ge 2 ] || fDie "--dcmtk needs the path to dcmtk-${DCMTK_VERSION}.tar.gz."
			DCMTK_GIVEN="$2"; shift ;;
		--no-dcmtk) SKIP_DCMTK=1 ;;
		-*) fDie "Unknown option $1" ;;
		*) TARGETS="$TARGETS $1" ;;
	esac
	shift
done
TARGETS=${TARGETS:-"almalinux-9-x86_64 almalinux-10-x86_64"}

#Empty a target's folder for the new packages.  With --no-dcmtk its primal-dcmtk packages stay.
fEmpty() {
	mkdir -p "$1"
	if [ $SKIP_DCMTK -eq 1 ]
	then
		find "$1" -mindepth 1 -maxdepth 1 ! -name "primal-dcmtk-*.rpm" -exec rm -rf {} +
	else
		find "$1" -mindepth 1 -maxdepth 1 -exec rm -rf {} +
	fi
}

rm -rf "$TOP"
mkdir -p "$TOP"/{SOURCES,SPECS,SRPMS,RPMS,BUILD,BUILDROOT}

echo "== Sources"
DCMTK_TGZ="$OUT/dcmtk-${DCMTK_VERSION}.tar.gz"
if [ $SKIP_DCMTK -eq 1 ]
then
	: #DCMTK is not compiled, so its source isn't needed.
elif [ -n "$DCMTK_GIVEN" ]
then
	#The given file is checked before it is used, and never deleted.
	[ -f "$DCMTK_GIVEN" ] || fDie "$DCMTK_GIVEN is not a file."
	echo "${DCMTK_SHA256}  $DCMTK_GIVEN" | sha256sum -c --status || fDie "$DCMTK_GIVEN is not DCMTK ${DCMTK_VERSION} (its SHA-256 does not match)."
	[ "$(readlink -f "$DCMTK_GIVEN")" == "$(readlink -f "$DCMTK_TGZ" 2>/dev/null)" ] || cp "$DCMTK_GIVEN" "$DCMTK_TGZ"
elif [ ! -e "$DCMTK_TGZ" ] && [ -e "$REPO/dcmtk-${DCMTK_VERSION}.tar.gz" ]
then
	cp "$REPO/dcmtk-${DCMTK_VERSION}.tar.gz" "$DCMTK_TGZ"
fi
if [ $SKIP_DCMTK -eq 0 ]
then
	if [ ! -e "$DCMTK_TGZ" ]
	then
		curl -fL --retry 3 -o "$DCMTK_TGZ.part" "$DCMTK_URL" && mv "$DCMTK_TGZ.part" "$DCMTK_TGZ"
	fi
	echo "${DCMTK_SHA256}  $DCMTK_TGZ" | sha256sum -c --status || { rm -f "$DCMTK_TGZ"; fDie "dcmtk-${DCMTK_VERSION}.tar.gz does not match its SHA-256; deleted it.  Run again to download it."; }
	cp "$DCMTK_TGZ" "$TOP/SOURCES/"
fi

#The files the packages are built from, as they are in this working tree.
FILES="LICENSE CHANGELOG.md install.bash migrate_layout.bash etc/primal/primal.db etc/primal/primal.version etc/primal/keyimage.conf.example etc/primal/config.php
	home/source/prim_server.cpp home/source/file_crypto.cpp home/source/file_crypto.h home/source/get_key_image.bash
	home/dicom/install/install.sql home/dicom/install/db home/dicom/install/primal_db.bash var/www/html/primal
	packaging/rpm/prim_server.service packaging/rpm/primal.sudoers packaging/rpm/primal.logrotate
	packaging/rpm/primal-profile.sh packaging/rpm/primal-httpd.conf packaging/rpm/README.rpm
	packaging/rpm/primal_selinux packaging/rpm/primal_setup packaging/rpm/prim_service_web"
(cd "$REPO" && tar -czf "$TOP/SOURCES/primal-$VERSION.tar.gz" --transform "s,^,primal-$VERSION/," $FILES)
cp "$HERE/primal-dcmtk.spec" "$TOP/SPECS/"
#mock rebuilds from the source RPM, so the version goes into the spec itself.
{ echo "%global primal_version $VERSION"; cat "$HERE/primal.spec"; } > "$TOP/SPECS/primal.spec"

echo "== Source RPMs"
[ $SKIP_DCMTK -eq 1 ] || rpmbuild -bs --define "_topdir $TOP" "$TOP/SPECS/primal-dcmtk.spec" >/dev/null
rpmbuild -bs --define "_topdir $TOP" "$TOP/SPECS/primal.spec" >/dev/null
SRPM_DCMTK=$(ls "$TOP"/SRPMS/primal-dcmtk-*.src.rpm 2>/dev/null || true)
SRPM_PRIMAL=$(ls "$TOP"/SRPMS/primal-${VERSION}-*.src.rpm)
ls -1 "$TOP/SRPMS"

if [ $LOCAL -eq 1 ]
then
	echo "== rpmbuild on this machine"
	[ $SKIP_DCMTK -eq 1 ] || rpmbuild --rebuild --define "_topdir $TOP" "$SRPM_DCMTK"
	rpmbuild --rebuild --define "_topdir $TOP" "$SRPM_PRIMAL"
	DEST="$OUT/local"
	fEmpty "$DEST"
	find "$TOP/RPMS" -name '*.rpm' -exec cp {} "$DEST/" \;
	cp "$TOP"/SRPMS/*.src.rpm "$DEST/"
	echo "== Packages in $DEST"
	ls -1 "$DEST"
	exit 0
fi

command -v mock >/dev/null || fDie "mock is not installed (dnf install mock, from EPEL), or use --local."
for TARGET in $TARGETS
do
	echo "== mock $TARGET"
	DEST="$OUT/$TARGET"
	fEmpty "$DEST"
	#SRPM_DCMTK is empty (and so left out) with --no-dcmtk.
	mock -r "$TARGET" --chain --localrepo "$DEST/repo" $SRPM_DCMTK "$SRPM_PRIMAL" > "$DEST/mock.log" 2>&1 \
		|| fDie "mock $TARGET failed; see $DEST/mock.log and the build.log files under $DEST/repo."
	find "$DEST/repo" -name '*.rpm' -exec cp {} "$DEST/" \;
	echo "Packages in $DEST:"
	ls -1 "$DEST"/*.rpm | sed 's#.*/#  #'
done
