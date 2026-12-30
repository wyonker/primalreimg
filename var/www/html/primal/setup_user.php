<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 2.01.00
	//2026-12-30
	//Written by Will Yonker
	//Setup User: the users at or below your own security level, to search, sort and open (update_user.php), and the
	//access requests of people who have no account (request_access.php), who PRIMAL hasn't checked.  A declined request is kept, so that person
	//can't ask again until Allow again removes it; its reason is only shown here.
	//Address: sort (level, login or name) and dir (asc or desc), page (1 is the first).
session_start();
header('Expires: Mon, 20 Dec 1998 01:00:00 GMT');
header('Last-Modified: ' . gmdate('D, d M Y H:i:s') . ' GMT');
header('Cache-Control: no-cache, must-revalidate');
header('Pragma: no-cache');
require_once('config.php');
require_once('functions.php');
fRequireLevel(PRIMAL_SETUP_LEVEL);

const SU_PAGE = 30;
//What the list can be searched and sorted by: name => heading, column of user.
const SU_FIELDS = array('level' => array('Security Level', 'login_sec_level'), 'login' => array('User ID', 'loginid'), 'name' => array('Full Name', 'username'));

function fH($strValue) {
	return htmlspecialchars((string)$strValue, ENT_QUOTES);
}
//Runs a statement with its values (all as text) and returns its rows, if it has any.
function fSuRun($strQuery, $arrValues = array()) {
	global $conn;
	$stmt = $conn->prepare($strQuery);
	if(!$stmt) {
		error_log('PRIMAL setup_user.php: ' . $conn->error);
		return array();
	}
	if(!empty($arrValues)) {
		$stmt->bind_param(str_repeat('s', count($arrValues)), ...$arrValues);
	}
	$stmt->execute();
	$result = $stmt->get_result();
	return $result ? $result->fetch_all(MYSQLI_ASSOC) : array();
}
function fSuDone($strWhere = 'setup_user.php') {
	header('Location: ' . $strWhere);
	exit();
}

$strMe = (string)$_SESSION['loginid'];
if($_SERVER['REQUEST_METHOD'] == 'POST') {
	$strAsker = is_string($_POST['asker'] ?? null) ? $_POST['asker'] : '';
	if(isset($_POST['decline']) && fLoginIDValid($strAsker)) {
		$strReason = mb_substr(trim(str_replace("\r", '', (string)($_POST['reason'] ?? ''))), 0, 500);
		fSuRun('UPDATE access_request SET status = 1, tdecided = NOW(), decided_by = ?, reason = ? WHERE loginid = ? AND status = 0', array($strMe, $strReason, $strAsker));
		write_to_log('Access request from ' . $strAsker . ' declined by ' . $strMe . '.');
		fAudit('access_request', '', $strAsker . ' declined');
	} elseif(isset($_POST['allow']) && fLoginIDValid($strAsker)) {
		fSuRun('DELETE FROM access_request WHERE loginid = ? AND status = 1', array($strAsker));
		write_to_log('Declined access request from ' . $strAsker . ' cleared by ' . $strMe . '; they may ask again.');
		fAudit('access_request', '', $strAsker . ' may ask again');
	} elseif(isset($_POST['find'])) {
		$_SESSION['user_search'] = array();
		foreach(SU_FIELDS as $strField => $arrField) {
			$strValue = trim((string)($_POST['find_' . $strField] ?? ''));
			if($strValue !== '') {
				$_SESSION['user_search'][$strField] = $strValue;
			}
		}
	} elseif(isset($_POST['clear'])) {
		unset($_SESSION['user_search']);
	}
	fSuDone();
}

//The users: not those above your own level, then the search (the whole value, or a pattern when it has a *).
$arrSearch = array_intersect_key((array)($_SESSION['user_search'] ?? array()), SU_FIELDS);
$strWhere = ' WHERE login_sec_level <= ?';
$arrValues = array((string)(int)$_SESSION['login_sec_level']);
foreach($arrSearch as $strField => $strValue) {
	$bPattern = strpos($strValue, '*') !== false;
	$strWhere .= $bPattern ? ' AND CAST(' . SU_FIELDS[$strField][1] . ' AS CHAR) LIKE ?' : ' AND ' . SU_FIELDS[$strField][1] . ' = ?';
	$arrValues[] = $bPattern ? str_replace('*', '%', addcslashes($strValue, '%_\\')) : $strValue;
}
$strSort = is_string($_GET['sort'] ?? null) && isset(SU_FIELDS[$_GET['sort']]) ? $_GET['sort'] : '';
$strDir = ($_GET['dir'] ?? '') === 'desc' ? 'desc' : 'asc';
$intTotal = (int)(fSuRun('SELECT COUNT(*) AS users FROM user' . $strWhere, $arrValues)[0]['users'] ?? 0);
$intPage = fPageAsked($intTotal, SU_PAGE);
$arrUsers = fSuRun('SELECT loginid, login_sec_level, username, active, ad_user FROM user' . $strWhere
	. ' ORDER BY ' . ($strSort === '' ? '' : SU_FIELDS[$strSort][1] . ' ' . $strDir . ', ') . 'loginid LIMIT ' . (($intPage - 1) * SU_PAGE) . ', ' . SU_PAGE, $arrValues);

echo '<!DOCTYPE html><html lang="en"><head><title>' . PRIMAL_NAME . '</title><!-- Written by Will Yonker--><link rel="stylesheet" href="default.css"></head><body>';
Display_Header2();
echo '<h2>User Management</h2><h3><a href="setup.php">Setup</a></h3>';

//Access requests: the ones waiting, then the declined ones, folded.
$arrWaiting = fSuRun('SELECT * FROM access_request WHERE status = 0 ORDER BY trequest');
$arrDeclined = fSuRun('SELECT * FROM access_request WHERE status = 1 ORDER BY trequest');
if(!empty($arrWaiting)) {
	echo '<h3>' . count($arrWaiting) . ' access request' . (count($arrWaiting) == 1 ? '' : 's') . ' waiting</h3>';
	echo '<p><b>PRIMAL hasn\'t checked who these are from.</b>  The names and email addresses are only what was typed in.  An AD account is safe to make, since'
		. ' logging in takes that person\'s AD password.  Before you make a local account, check with the person that they asked.</p>';
	fSuRequests($arrWaiting, array('loginid' => 'User name', 'username' => 'Name', 'email' => 'Email', 'note' => 'What they need', 'ip' => 'From', 'trequest' => 'Asked'),
		'<input type="text" name="reason" maxlength="500" placeholder="Reason (administrators only)"> <button type="submit" name="decline"'
		. ' onclick="return confirm(\'Decline this request?  They won\\\'t be able to ask again unless you allow it.\')">Decline</button>');
}
if(!empty($arrDeclined)) {
	echo '<details><summary>' . count($arrDeclined) . ' declined request' . (count($arrDeclined) == 1 ? '' : 's') . '</summary>';
	fSuRequests($arrDeclined, array('loginid' => 'User name', 'username' => 'Name', 'trequest' => 'Asked', 'tdecided' => 'Declined', 'decided_by' => 'By', 'reason' => 'Reason'),
		'<button type="submit" name="allow">Allow again</button>');
	echo '</details>';
}

$arrSortArgs = $strSort === '' ? array() : array('sort' => $strSort, 'dir' => $strDir);
$strPager = fPager('setup_user.php', $arrSortArgs, $intPage, SU_PAGE, $intTotal, 'user', 'users');
echo '<form action="setup_user.php" method="post">' . $strPager . '<table border="1"><tr>';
foreach(SU_FIELDS as $strField => list($strHeading, )) {
	//Ascending, then descending, then back to the order by User ID; always from the first page.
	$strArrow = $strField !== $strSort ? '' : ($strDir == 'asc' ? ' &uarr;' : ' &darr;');
	$arrNext = $strField !== $strSort ? array('sort' => $strField, 'dir' => 'asc') : ($strDir == 'asc' ? array('sort' => $strField, 'dir' => 'desc') : array());
	echo '<th><input type="text" name="find_' . $strField . '" aria-label="Search by ' . $strHeading . '" value="' . fH($arrSearch[$strField] ?? '') . '"><br>'
		. '<a href="setup_user.php' . (empty($arrNext) ? '' : '?' . fH(http_build_query($arrNext))) . '">' . $strHeading . $strArrow . '</a></th>';
}
echo '<th>Active</th><th>AD User</th></tr>';
foreach($arrUsers as $arrUser) {
	$strOpen = '<a href="update_user.php?' . fH(http_build_query(array('e' => $arrUser['loginid']))) . '">';
	echo '<tr><td>' . (int)$arrUser['login_sec_level'] . '</td><td>' . $strOpen . fH($arrUser['loginid']) . '</a></td><td>' . $strOpen . fH($arrUser['username']) . '</a></td><td>'
		. fH($arrUser['active']) . '</td><td>' . ((int)$arrUser['ad_user'] === 1 ? 'Yes' : 'No') . '</td></tr>';
}
echo '</table>' . (fPageCount($intTotal, SU_PAGE) > 1 ? $strPager : '<br>');
echo '<div class="btn-group" style="gap:0.5em"><button type="submit" name="find">Search</button><button type="submit" name="clear">Clear</button>'
	. '<a class="button" href="add_user.php">Add User</a></div></form>';
Display_Footer();
echo '</body></html>';

//A table of access requests: the columns, then Create account and what else can be done ($strActions, in a form).
function fSuRequests($arrRequests, $arrColumns, $strActions) {
	echo '<table border="1"><tr><th>' . implode('</th><th>', $arrColumns) . '</th><th></th></tr>';
	foreach($arrRequests as $arrRequest) {
		echo '<tr>';
		foreach($arrColumns as $strColumn => $strHeading) {
			echo '<td' . ($strColumn == 'note' || $strColumn == 'reason' ? ' style="white-space:normal; max-width:25em"' : '') . '>' . nl2br(fH($arrRequest[$strColumn])) . '</td>';
		}
		echo '<td><a class="button" href="add_user.php?' . fH(http_build_query(array('ar' => $arrRequest['loginid']))) . '">Create account</a>'
			. ' <form action="setup_user.php" method="post" style="display:inline"><input type="hidden" name="asker" value="' . fH($arrRequest['loginid']) . '">' . $strActions . '</form></td></tr>';
	}
	echo '</table><br>';
}
