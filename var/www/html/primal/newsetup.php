<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 3.00.00
	//2026-12-30
	//Written by Will Yonker
	//The guided setup of a new server, after its packages are installed.  config.php sends here while it still has the
	//packaged placeholder login, and the login page while the setup isn't finished.  Once it is, this page only goes to
	//the login page; upgrades have their own (upgrade.php).
	//It needs no login, because there are no users yet, so it asks for nothing and says nothing about this server: it
	//shows the commands (/opt/primal/bin/primal_setup) for someone with root to run, and how each one ended
	//(setup_steps.php).  primal_setup asks the questions itself, in the terminal.
session_start();
header('Expires: Mon, 20 Dec 1998 01:00:00 GMT');
header('Last-Modified: ' . gmdate('D, d M Y H:i:s') . ' GMT');
header('Cache-Control: no-cache, must-revalidate');
header('Pragma: no-cache');
require_once('functions.php');
require_once('setup_steps.php');

$bPlaceholder = preg_match('/^[ \t]*\$DBUser[ \t]*=[ \t]*"test"/m', (string)@file_get_contents('/etc/primal/config.php')) === 1;
if(!fSetupPending() && (!$bPlaceholder || fSetupState('KIND') === 'done')) {
	header('Location: login.php');
	exit();
}

$arrSteps = array('database' => 'Databases', 'server' => 'This server', 'finish' => 'Start PRIMAL');
$intStep = fStAsked($arrSteps, 'new');
fStTop($arrSteps, $intStep, 'newsetup.php', 'new');
if($intStep == 1) {
	echo '<p>PRIMAL\'s packages are installed on this server.  This page guides you through the rest.  It can\'t run anything as root'
		. ' itself, so it shows the commands for someone with root to run.</p>';
	echo '<div class="warn"><h3>First: check that this server\'s disks are encrypted</h3>';
	echo '<p>PRIMAL can\'t see whether they are.  Received studies, the database and its backups hold patient information, and PRIMAL doesn\'t'
		. ' encrypt them on this server\'s disks.  Anyone who gets hold of a disk, a virtual machine\'s disk file or a storage snapshot that'
		. ' isn\'t encrypted can read them.</p>';
	echo '<p>Use LUKS on this server, or encryption on the virtual machine host or the storage.  LUKS is chosen when Linux is installed, so'
		. ' it is far easier to do before there are any studies.</p></div>';
	echo '<p>On this server, run:</p>' . fStCommand('sudo ' . ST_TOOL);
	echo '<p>It creates PRIMAL\'s databases and their logins.  If it stops with an error, fix what it says and run it again; that does no harm.</p>';
} elseif($intStep == 2) {
	echo '<p>The next command asks for:</p><ul>';
	echo '<li><b>This server\'s name</b> in PRIMAL\'s database.  Servers that share a database each need their own, and it shouldn\'t change later.</li>';
	echo '<li><b>The encryption key</b> for studies sent to an Archive destination: whether to make it now.  Keep a copy of it somewhere safe:'
		. ' if it is lost, archived studies can never be decrypted.</li>';
	echo '<li><b>AD logins</b>, if users will log in with their Active Directory password: the domain, its domain controllers\' names as in their'
		. ' certificates, and the file with the CA certificate that signed them (copy it to this server first, readable by everyone).  They can also be'
		. ' set up later.</li></ul>';
	echo '<p>For AD logins, first install PHP\'s LDAP module and let the web server reach AD (an SELinux setting for the whole server):</p>'
		. fStCommand("sudo dnf install php-ldap\nsudo setsebool -P httpd_can_connect_ldap on");
	echo '<p>On this server, run:</p>' . fStCommand('sudo ' . ST_TOOL . ' server');
} else {
	echo '<p>The last command starts PRIMAL.  Then it asks you to choose a password for <b>primal</b>, PRIMAL\'s administrator account, and'
		. ' makes the account: at least 8 characters, with a capital letter and a number.  Until then nobody can log in.</p>';
	echo '<p>On this server, run:</p>' . fStCommand('sudo ' . ST_TOOL . ' finish');
	echo '<p>When it is done this page goes to the login page.  Log in as primal; it asks for an email address for PRIMAL\'s notices.  Then, in Setup,'
		. ' add your first receiver with the + button, and its destinations, and tick the receiver under Receiver Access on Edit User for each user who'
		. ' may see its studies, primal too.  A receiver\'s DICOM port also has to be open in the firewall, for example:</p>'
		. fStCommand('sudo firewall-cmd --permanent --add-port=104/tcp && sudo firewall-cmd --reload');
}
fStBottom($arrSteps, $intStep, 'newsetup.php', 'new', 'What it printed on the server says why.  Fix that and run it again.');
echo '</div>';
Display_Footer(false);
echo '</body></html>';
?>
