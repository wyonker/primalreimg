Installation:

PRIMAL Reimagined (PRIMAL-RE) runs on RHEL, AlmaLinux and Rocky Linux 9 and 10.

Hardware Requirements:
4 CPU cores
8GB RAM
30GB hard disk (encrypted), plus room for the studies

* Give the server its full name (hostnamectl set-hostname <name>)
* DCMTK: as of today, 12/29/2026, we recommend you download and install primal-dcmtk.  This is because the
  version of DCMTK that is in the repo is older, doesn't have all the features and, more importantly, has
  security vulnerabilities that the version we build (3.7.1) does not have.  However, PRIMAL will use
  whatever DCMTK you make available to it.  Download it for your release (el9 or el10) from
     https://github.com/wyonker/primalreimg/releases
  and install it with dnf, from the folder it is in:
     sudo dnf install ./primal-dcmtk-3*.rpm
* Download primal-server and primal-web from the same page, install them, and start the web server:
     sudo dnf install ./primal-server-*.rpm ./primal-web-*.rpm mariadb-server
     sudo systemctl enable --now httpd php-fpm
* Open https://<server>/primal/ and follow the setup page.  It shows the commands to run.
* To upgrade, install the new packages the same way, then log in to PRIMAL as primal.  It says if there is
  anything to do.

The whole description, and how to build the packages, is in packaging/rpm/README.rpm.
