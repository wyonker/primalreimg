<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 1.00.00
	//2026-12-30
	//Written by Will Yonker
	//What the setup page (newsetup.php) and the upgrade page (upgrade.php) share: showing one step at a time, each with
	//the command someone with root runs on the server.  primal_setup writes how it ended to /etc/primal/setup.state, and
	//Next only works once the step is done.  Nothing here runs a command.
define('ST_TOOL', '/opt/primal/bin/primal_setup');

function fStH($strValue) {
	return htmlspecialchars((string)$strValue, ENT_QUOTES);
}
function fStCommand($strCommand) {
	return '<pre class="cmd">' . fStH($strCommand) . '</pre>';
}
//How a step ended: ok (or none: this server doesn't need it), failed, running, or '' when it hasn't been run for the
//installed version yet.
function fStStatus($strStep, $strKind) {
	if(fSetupState('KIND') !== $strKind || ($strKind === 'upgrade' && fSetupState('VERSION') !== fInstalledVersion())) {
		return '';
	}
	$strStatus = fSetupState($strStep);
	return in_array($strStatus, array('ok', 'none', 'failed', 'running'), true) ? $strStatus : '';
}
function fStDone($strStep, $strKind) {
	return in_array(fStStatus($strStep, $strKind), array('ok', 'none'), true);
}
//The step to show, from ?step=: never past the first one that isn't done.
function fStAsked($arrSteps, $strKind) {
	$intLast = 1;
	foreach(array_keys($arrSteps) as $intN => $strStep) {
		$intLast = $intN + 1;
		if(!fStDone($strStep, $strKind)) {
			break;
		}
	}
	$intStep = (int)($_GET['step'] ?? 0);
	return $intStep >= 1 && $intStep <= $intLast ? $intStep : $intLast;
}
//The top of the page.  It reloads itself while it waits for a command, so that it shows how the command ended.
function fStTop($arrSteps, $intStep, $strUrl, $strKind) {
	$strStep = array_keys($arrSteps)[$intStep - 1];
	$strStatus = fStStatus($strStep, $strKind);
	echo '<!DOCTYPE html><html lang="en"><head><title>' . PRIMAL_NAME . '</title><!-- Written by Will Yonker--><link rel="stylesheet" href="default.css">';
	if($strStatus !== 'ok' && $strStatus !== 'none' && $strStep !== 'button') {
		//auto=1 doesn't count as activity (functions.php); a running command does.
		echo '<meta http-equiv="refresh" content="5;url=' . $strUrl . '?step=' . $intStep . ($strStatus === 'running' ? '' : '&amp;auto=1') . '">';
	}
	echo '<style>
	.guide { max-width: 50em; }
	.guide pre.cmd { background: #000; color: #bfe3f7; padding: 10px; white-space: pre-wrap; overflow-wrap: anywhere; user-select: all; }
	.guide .warn { border: 2px solid var(--error); background:var(--error-back); padding: 4px 12px; margin: 12px 0; }
	.guide .err { border: 2px solid var(--error); background:var(--error-back); color:var(--error); font-weight: bold; padding: 8px 12px; }
	.guide .good { border: 2px solid var(--edge); background:var(--panel); font-weight: bold; padding: 8px 12px; }
	.guide .steps b { color: var(--head-text); background: var(--head); padding: 2px 6px; }
	.guide .nav { margin-top: 20px; }
</style></head><body><h1>' . PRIMAL_NAME . '</h1><div class="guide"><p class="steps">';
	$intN = 0;
	foreach($arrSteps as $strTitle) {
		$intN++;
		echo ($intN > 1 ? ' &rsaquo; ' : '') . ($intN == $intStep ? '<b>' : '') . $intN . '. ' . fStH($strTitle) . ($intN == $intStep ? '</b>' : '');
	}
	echo '</p><h2>Step ' . $intStep . ': ' . fStH(array_values($arrSteps)[$intStep - 1]) . '</h2>';
}
//How the step's command ended, then Back and Next.  $strWhy: why it failed, when that may be shown.
function fStBottom($arrSteps, $intStep, $strUrl, $strKind, $strWhy) {
	$strStatus = fStStatus(array_keys($arrSteps)[$intStep - 1], $strKind);
	$bDone = $strStatus === 'ok' || $strStatus === 'none';
	if($bDone) {
		echo '<p class="good">Done.  Click Next.</p>';
	} elseif($strStatus === 'failed') {
		echo '<p class="err">The command didn\'t finish.  ' . fStH($strWhy) . '</p>';
	} elseif($strStatus === 'running') {
		echo '<p>The command is running...</p>';
	} else {
		echo '<p>Waiting for the command to be run.  This page shows when it is done.</p>';
	}
	echo '<p class="nav">' . ($intStep > 1 ? '<a class="button" href="' . $strUrl . '?step=' . ($intStep - 1) . '">Back</a> &nbsp; ' : '')
		. ($bDone && $intStep < count($arrSteps) ? '<a class="button" href="' . $strUrl . '?step=' . ($intStep + 1) . '">Next</a>' : '<span class="button off">Next</span>') . '</p>';
}
?>
