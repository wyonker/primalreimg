<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 1.00.00
	//2026-12-30
	//Written by Will Yonker
	//After an upgrade or a new install, the primal account's first login comes here (functions.php and login2.php).
	//  - Nothing to do: what is new, and OK, which goes on to the study list.
	//  - Something to do (the versions listed in /opt/primal/share/versions.conf): the steps, one at a time, each with the
	//    command someone with root runs (setup_steps.php).  Until Finish is pressed prim_server doesn't run and nobody
	//    but primal can log in.  Finish marks the version as finished in the database and starts prim_server.
session_start();
header('Expires: Mon, 20 Dec 1998 01:00:00 GMT');
header('Last-Modified: ' . gmdate('D, d M Y H:i:s') . ' GMT');
header('Cache-Control: no-cache, must-revalidate');
header('Pragma: no-cache');
require_once('config.php');
require_once('functions.php');
require_once('setup_steps.php');

$arrPending = fUpgradesPending();
//While there are steps to do, a primal login that must change its password (active -1) may do them first.
$bIn = strcasecmp((string)($_SESSION['loginid'] ?? ''), 'primal') == 0
	&& (($_SESSION['active'] ?? '') == '1' || (!empty($arrPending) && ($_SESSION['active'] ?? '') == '-1'));
if(!$bIn) {
	header('Location: login.php');
	exit();
}
$strInstalled = fInstalledVersion();

//The change log's part about the versions after $strFrom (every version from the installed one on when it is '').
function fUpChanges($strFrom, $strInstalled) {
	$arrOut = array();
	$bIn = false;
	foreach(@file('/opt/primal/share/CHANGELOG.md') ?: array() as $strLine) {
		if(preg_match('/^##\s+(.*)$/', $strLine, $m)) {
			$strVersion = fClHeadingVersion($m[1]);
			$bIn = $strVersion !== '' && ($strFrom === '' ? $strVersion === $strInstalled : version_compare($strVersion, $strFrom, '>'));
		}
		if($bIn) {
			$arrOut[] = $strLine;
		}
	}
	return fClRender($arrOut, '');
}

if(empty($arrPending)) {
	if($_SERVER['REQUEST_METHOD'] == 'POST') {
		fServerVersionSet(false);
		unset($_SESSION['show_upgrade']);
		header('Location: index.php');
		exit();
	}
	echo '<!DOCTYPE html><html lang="en"><head><title>' . PRIMAL_NAME . '</title><!-- Written by Will Yonker--><link rel="stylesheet" href="default.css"></head><body><h1>' . PRIMAL_NAME . '</h1>';
	echo '<div style="max-width:60em; margin:0 auto; text-align:left"><h2>PRIMAL ' . fStH($strInstalled) . ' is installed</h2>';
	//No list after a new install (never seen before): there is nothing it changed from.
	$strSeen = fServerVersion('version_seen');
	echo '<p>There is nothing you need to do.' . ($strSeen === '' ? '  Setup, Change Log says what each version changed.' : '') . '</p>' . ($strSeen === '' ? '' : fUpChanges($strSeen, $strInstalled));
	echo '<form method="post" action="upgrade.php"><p><button type="submit" name="ok">OK</button></p></form></div>';
	Display_Footer(false);
	echo '</body></html>';
	exit();
}

//The steps: which ones this server needs is known once the first has run.
$arrSteps = array('database' => 'Databases');
if(fStDone('database', 'upgrade')) {
	if(fSetupState('scripts') !== 'none') {
		$arrSteps['scripts'] = 'Rule scripts';
	}
	if(fSetupState('move') !== 'none') {
		$arrSteps['move'] = 'Move the studies';
	}
}
$arrSteps['button'] = 'Finish';
$bReady = fStDone('database', 'upgrade') && fStDone('scripts', 'upgrade') && fStDone('move', 'upgrade');

if($_SERVER['REQUEST_METHOD'] == 'POST' && isset($_POST['finish'])) {
	if(!$bReady) {
		header('Location: upgrade.php');
		exit();
	}
	fServerVersionSet(true);
	fAudit('service', '', 'upgrade to PRIMAL ' . $strInstalled . ' finished; its commands were run by: ' . fSetupState('BY'));
	$strError = fPrimServerControl('start');
	//Everyone logs in again, as usual, from here on.
	session_unset();
	session_regenerate_id(true);
	$_SESSION['retry'] = $strError === '' ? 13 : 14;
	if($strError !== '') {
		error_log('PRIMAL upgrade.php: ' . $strError);
	}
	header('Location: login.php');
	exit();
}

$intStep = fStAsked($arrSteps, 'upgrade');
$strStep = array_keys($arrSteps)[$intStep - 1];
fStTop($arrSteps, $intStep, 'upgrade.php', 'upgrade');
if($strStep == 'database') {
	echo '<p>PRIMAL ' . fStH($strInstalled) . ' is installed, and it has something for you to do before it runs again:</p><ul>';
	foreach($arrPending as $strVersion => $strWhat) {
		echo '<li><b>' . fStH($strVersion) . '</b>: ' . fStH($strWhat) . '</li>';
	}
	echo '</ul><p><b>PRIMAL isn\'t receiving, processing or sending studies until the last step.</b>  Studies that were waiting carry on then.</p>';
	echo '<details><summary>Everything that changed</summary>' . fUpChanges(fServerVersion('version_done'), $strInstalled) . '</details>';
	echo '<p>On this server, run:</p>' . fStCommand('sudo ' . ST_TOOL);
	echo '<p>It backs the databases up, brings them up to date, and works out what else this server needs.</p>';
} elseif($strStep == 'scripts') {
	echo '<p>Script rules now run only from <code>/usr/local/primal</code>.  PRIMAL never puts anything there: the folder and the scripts in it are yours.</p>';
	$arrCommands = array('sudo mkdir -p /usr/local/primal');
	foreach(preg_split('/ +/', fSetupState('SCRIPTS'), -1, PREG_SPLIT_NO_EMPTY) as $strItem) {
		list($strName, $strFrom) = explode(':', $strItem, 2) + array('', '');
		//Checked again here, as they are shown as commands to run as root.
		if(!preg_match('/^[A-Za-z0-9_][A-Za-z0-9._-]*$/D', $strName) || !in_array($strFrom, array('', '/opt/primal/scripts/' . $strName, '/home/dicom/scripts/' . $strName), true)) {
			continue;
		}
		if($strFrom === '') {
			echo '<p class="err">' . fStH($strName) . ' isn\'t on this server any more.  Use your own copy of it.</p>';
		}
		$arrCommands[] = 'sudo install -m 755 ' . ($strFrom === '' ? '<your copy of ' . $strName . '>' : $strFrom) . ' /usr/local/primal/' . $strName;
	}
	if(count($arrCommands) > 1) {
		echo '<p>Copy the scripts this server\'s rules use:</p>' . fStCommand(implode("\n", $arrCommands));
	}
	echo '<p>Then run this, which checks them:</p>' . fStCommand('sudo ' . ST_TOOL . ' scripts');
} elseif($strStep == 'move') {
	echo '<p>This server\'s studies are still in <code>/home/dicom</code>.  The next command moves them to <code>/var/opt/primal</code>, updates their'
		. ' paths in the database and removes the old scripts.  On another disk they are copied, checked and only then removed, which can take a while.</p>';
	echo '<p>On this server, run:</p>' . fStCommand('sudo ' . ST_TOOL . ' move');
} else {
	echo '<p>Everything is done.  Finish starts PRIMAL again and lets everyone log in.</p>';
	echo '<form method="post" action="upgrade.php"><p class="nav"><a class="button" href="upgrade.php?step=' . ($intStep - 1) . '">Back</a> &nbsp; <button type="submit" name="finish">Finish</button></p></form>';
}
if($strStep != 'button') {
	fStBottom($arrSteps, $intStep, 'upgrade.php', 'upgrade', fSetupState('WHY'));
}
echo '<p><small><a href="logout.php">Log out</a></small></p></div>';
Display_Footer(false);
echo '</body></html>';
?>
