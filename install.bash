#!/bin/bash
#Version 38
#2026-12-28
# Author:  Will Yonker
# License: AGPL 3.0 or later (see LICENSE)

# Clears away what PRIMAL installs from before the RPM packages left on a server: the old receiver scripts
# and prim_* services, their cron jobs and boot lines, and old web pages.  Study data isn't touched:
# migrate_layout.bash moves that.
# It builds and installs nothing.  The packages are on the project's Releases page (or build them with
# packaging/rpm/build_rpms.bash) and are installed with dnf.
# Nobody has to run this by hand: /opt/primal/bin/primal_setup runs it when the server needs it.  Packaged by
# primal-server in /opt/primal/share.
#
#   install.bash            clear the old install away
#   install.bash --check    change nothing; exit 0 if there is an old install to clear away, 1 if not

case "${1:-}" in
	""|--check) ;;
	*) echo "Usage: $0 [--check]"; exit 2 ;;
esac
if [ "`id -u`" != "0" ]
then
	echo "You must be root to run this script.  Exiting."
	exit 2
fi

OLD_SERVICES="prim_qr_server prim_receive_server prim_send_server prim_process_server"

#Is there anything of an old install left to clear away?
fOldInstall()
{
	local SVC
	for SVC in $OLD_SERVICES
	do
		[ ! -e "/etc/systemd/system/$SVC.service" ] || return 0
	done
	#install.bash 22-24's own unit, which overrides the packaged one.
	if [ -f /etc/systemd/system/prim_server.service ] && ! rpm -qf /etc/systemd/system/prim_server.service >/dev/null 2>&1
	then
		return 0
	fi
	#The old receiver scripts (migrate_layout.bash removes them).
	[ ! -x /home/dicom/startup.bash ] || return 0
	[ ! -e /usr/local/bin/prim_server ] || return 0
	grep -qs "/home/dicom/startup.bash" /etc/rc.d/rc.local && return 0
	grep -qs "^apache ALL=(ALL) NOPASSWD: /home/dicom/startup.bash$" /etc/sudoers && return 0
	grep -qs "rec_check\|age.bash" /var/spool/cron/root && return 0
	return 1
}

if [ "${1:-}" == "--check" ]
then
	fOldInstall
	exit $?
fi
#Without the packages, stopping the old services would leave the server with no PRIMAL at all.
if ! rpm -q primal-server >/dev/null 2>&1
then
	echo "ERROR:  Install the PRIMAL packages first (see README.txt), then run /opt/primal/bin/primal_setup.  Exiting..."
	exit 1
fi

#prim_server is started by systemd (prim_server.service).  Remove what earlier versions added to start
#the old receiver pipeline at boot and to run its helpers from cron.
if [ -e "/etc/rc.d/rc.local" ] && grep -q "/home/dicom/startup.bash" /etc/rc.d/rc.local
then
	echo "Removing the old PRIMAL startup lines from rc.local"
	sed -i '\#/home/dicom/startup.bash#d; /^ulimit -q 3276800$/d' /etc/rc.d/rc.local
fi
if [ -e "/var/spool/cron/root" ] && grep -q "rec_check" /var/spool/cron/root
then
	echo "Removing rec_check from root's crontab"
	sed -i '/rec_check/d' /var/spool/cron/root
fi
#prim_server removes old studies from each receiver's sent folder itself (the receiver's "Store sent files"
#setting, ret_period, in minutes), so age.bash, which used the old primal.conf's PRIRET days, is removed.
if [ -e "/var/spool/cron/root" ] && grep -q "age.bash" /var/spool/cron/root
then
	echo "Removing age.bash from root's crontab: prim_server now removes old sent studies, using each"
	echo "receiver's 'Store sent files' setting (minutes) on the web page."
	sed -i '/age.bash/d' /var/spool/cron/root
fi

echo "Stopping the old PRIMAL services"
	#The old receiver scripts and services would compete with prim_server for the same ports and studies.
	if [ -x /home/dicom/startup.bash ]
	then
		(cd /home/dicom && ./startup.bash stop ALL) >/dev/null 2>&1
	fi
	pkill -f '/home/dicom/scp.bash' 2>/dev/null
	for SVC in prim_qr_server prim_receive_server prim_send_server prim_process_server
	do
		if [ -e "/etc/systemd/system/$SVC.service" ]
		then
			echo "Retiring $SVC"
			systemctl disable --now "$SVC.service" >/dev/null 2>&1
			rm -f "/etc/systemd/system/$SVC.service"
		fi
		rm -f "/usr/local/bin/$SVC"
	done
	rm -f /usr/local/bin/prim_send_worker /usr/local/bin/prim_store_server /usr/local/bin/prim_server
	#Remove DCMTK copies and old dictionaries that earlier PRIMAL installs put in /home/dicom.
	rm -f /home/dicom/bin/storescp /home/dicom/bin/storescu /home/dicom/bin/primalscu /home/dicom/bin/dcmdump /home/dicom/bin/dcmodify /home/dicom/bin/dcmsend /home/dicom/bin/*.cfg
	rm -fr /home/dicom/share/dcmtk
	#prim_server is started again at the end, once the database is ready.
	if systemctl is-active --quiet prim_server.service
	then
		systemctl stop prim_server.service
	fi
	#install.bash 22-24 wrote its own unit here, which would override the packaged one.
	if [ -e /etc/systemd/system/prim_server.service ] && ! rpm -qf /etc/systemd/system/prim_server.service >/dev/null 2>&1
	then
		echo "Removing /etc/systemd/system/prim_server.service (the package installs its own)"
		systemctl disable prim_server.service >/dev/null 2>&1
		rm -f /etc/systemd/system/prim_server.service
	fi
	systemctl daemon-reload

echo "Removing old web files and permissions"
	#The pages were in /var/www/html/primal before 5.07.00 (and earlier versions copied them in themselves):
	#remove what is left there that no package installs (primal-web carries config.php over to /etc/primal;
	#a config.php still there is kept.  An old migration folder is no longer used, but is left for the admin to remove).
	for FILE in /var/www/html/primal/*
	do
		[ -e "$FILE" ] || continue
		case "`basename "$FILE"`" in
			config.php|config.php.rpmnew|config.php.rpmsave|migration|MOVED.txt) continue ;;
		esac
		if ! rpm -qf "$FILE" >/dev/null 2>&1
		then
			echo "Removing old web file $FILE"
			rm -rf "$FILE"
		fi
	done
	#Earlier versions gave /etc/primal to apache.  primal.db holds the database password: root and the
	#primal group (which apache is in) only, as the package sets it.
	chown -R root:root /etc/primal
	chmod 755 /etc/primal
	chown root:primal /etc/primal/primal.db
	chmod 640 /etc/primal/primal.db
	#The web pages' database login: root and apache only.
	if [ -f /etc/primal/config.php ]
	then
		chown root:apache /etc/primal/config.php
		chmod 640 /etc/primal/config.php
	fi

#The web interface starts, stops and restarts prim_server through /etc/sudoers.d/primal (from the
#primal-web package).  Remove the old rule that let apache run /home/dicom/startup.bash (a script apache
#owns) as root.
if grep -q "^apache ALL=(ALL) NOPASSWD: /home/dicom/startup.bash$" /etc/sudoers
then
	SUDOTMP=`mktemp`
	grep -v "^apache ALL=(ALL) NOPASSWD: /home/dicom/startup.bash$" /etc/sudoers > "$SUDOTMP"
	if visudo -cqf "$SUDOTMP"
	then
		install -o root -g root -m 0440 "$SUDOTMP" /etc/sudoers
		echo "Removed the old startup.bash rule from /etc/sudoers"
	else
		echo "Error:  could not remove the old startup.bash rule from /etc/sudoers; please remove it with visudo."
	fi
	rm -f "$SUDOTMP"
fi

exit 0
