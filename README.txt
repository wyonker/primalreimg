Installation:

PRIMAL Reimagined (PRIMAL-RE) runs on RHEL, AlmaLinux and Rocky Linux 9 and 10.

Hardware Requirements:
4 CPU cores
8GB RAM
30GB hard disk (encrypted), plus room for the studies

* Give the server its full name (hostnamectl set-hostname <name>)
* Download the three PRIMAL packages for your release (el9 or el10) from
     https://github.com/wyonker/primalreimg/releases
* Install them with dnf, from the folder they are in, and start the web server:
     sudo dnf install ./primal-*.rpm mariadb-server
     sudo systemctl enable --now httpd php-fpm
* Open https://<server>/primal/ and follow the setup page.  It shows the commands to run.

The whole description, and how to build the packages, is in packaging/rpm/README.rpm.
