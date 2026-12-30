<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 1.00.02
	//2026-12-30
	//Change Log (security level 250, linked from setup.php): what changed in each PRIMAL version, from
	///opt/primal/share/CHANGELOG.md, which primal-web installs from the same source as the pages, so it
	//always matches what is installed.  Every version is on the one page, newest first, and the section of
	//the version this server runs (/etc/primal/primal.version) is marked.  The developers' notes at the top
	//of the file (how versions and upgrades work) are left out: the page starts at the first version.
	//
	//The file is Markdown; the page renders what it uses: # headings, - * and 1. lists (nested by indent,
	//with continuation lines), paragraphs, ``` blocks, `code`, **bold** and *italic*.  (functions.php fClRender)
session_start();
require_once('config.php');
require_once('functions.php');
Display_Header();

if(!isset($_SESSION['active']) || $_SESSION['active'] != '1') {
	header("Location: login.php");
	exit();
}
define('CL_LEVEL', 250);
define('CL_FILE', '/opt/primal/share/CHANGELOG.md');
if((int)($_SESSION['login_sec_level'] ?? 0) < CL_LEVEL) {
	echo '<HTML><HEAD><TITLE>' . PRIMAL_NAME . '</TITLE><link rel="stylesheet" href="default.css"></HEAD><BODY>';
	echo '<p>The change log needs security level ' . CL_LEVEL . '.  <a href="index.php">Back to the study list</a></p></BODY></HTML>';
	exit();
}

$arrVersion = @file('/etc/primal/primal.version', FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES);
$strInstalled = ($arrVersion !== false && isset($arrVersion[0])) ? trim($arrVersion[0]) : '';
$arrLines = @file(CL_FILE);

echo '<HTML><HEAD><TITLE>' . PRIMAL_NAME . '</TITLE><link rel="stylesheet" href="default.css">';
echo '<style> .cl { max-width: 60em; margin: 0 auto; text-align: left; } .cl h3 { border-top: 1px solid var(--edge); padding-top: 0.6em; }'
	. ' .cl h3.clthis { background:var(--warning-back); } .clmark { font-size: 12px; font-weight: normal; color:var(--warning); margin-left: 1em; }'
	. ' .cl code { font-size: 90%; background:var(--panel); padding: 0 2px; } .clpre { background:var(--panel); padding: 6px; font-size: 12px; overflow-x: auto; }'
	. ' .cl li { margin: 2px 0; } .clnote { text-align: center; } </style>';
echo '</HEAD><BODY>';
Display_Header2();
echo '<H2>Change Log</H2>';
if($arrLines === false) {
	echo '<p class="clnote">The change log (' . htmlspecialchars(CL_FILE) . ') isn\'t installed on this server, or the web server can\'t read it.'
		. '  It comes with the primal-web package.  <a href="setup.php">Back to Setup</a></p>';
	echo '</BODY></HTML>';
	exit();
}
//From the first version's heading on.
$intStart = 0;
foreach($arrLines as $intLine => $strLine) {
	if(preg_match('/^##\s+\d+\.\d+/', $strLine)) {
		$intStart = $intLine;
		break;
	}
}
echo '<p class="clnote">What changed in each version of PRIMAL, newest first.';
if($strInstalled !== '') {
	echo '  This server runs <a href="#v' . htmlspecialchars($strInstalled, ENT_QUOTES) . '">' . htmlspecialchars($strInstalled) . '</a>.';
}
echo '  <a href="setup.php">Back to Setup</a></p>';
echo '<div class="cl">' . fClRender(array_slice($arrLines, $intStart), $strInstalled) . '</div>';
Display_Footer();
echo '</BODY></HTML>';
?>
