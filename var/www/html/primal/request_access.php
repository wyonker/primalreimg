<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 2.00.00
	//2026-12-30
	//Written by Will Yonker
	//Asking for a PRIMAL account, from the login page after a failed login.  Nobody is logged in here, and AD is never
	//asked, so who is asking isn't checked: the administrators are told so (the email, and Setup User, where the request
	//waits for an account to be made or to be declined).
	//Each name, and each computer address, may ask once every 24 hours (table access_try).  Asking too soon, for a name
	//that has an account, or for one that was declined, does nothing except an entry in the audit log.  The page says the
	//request was sent every time, so that it doesn't show which names have an account.
    session_start();
    header( "Expires: Mon, 20 Dec 1998 01:00:00 GMT" );
    header( "Last-Modified: " . gmdate("D, d M Y H:i:s") . " GMT" );
    header( "Cache-Control: no-cache, must-revalidate" );
    header( "Pragma: no-cache" );
	require_once ('config.php');
	require_once ('functions.php');

if(fSetupPending() || !empty(fUpgradesPending())) {
	header("Location: login.php");
	exit();
}
//Stores a request unless something stops it.  Returns why it wasn't stored, for the audit log, or ''.
function fArStore($strLoginID, $strName, $strEmail, $strNote) {
	global $conn;
	$strIP = substr((string)($_SERVER['REMOTE_ADDR'] ?? ''), 0, 45);
	$conn->query("DELETE FROM access_try WHERE ttry < NOW() - INTERVAL 24 HOUR");
	//Every request counts, whatever comes of it.  Counted first, so that requests sent at the same time all count.
	$stmt = $conn->prepare("INSERT INTO access_try (loginid, ip, ttry) VALUES (?, ?, NOW())");
	$stmt->bind_param("ss", $strLoginID, $strIP);
	$stmt->execute();
	$intMine = $conn->insert_id;
	$stmt = $conn->prepare("SELECT SUM(loginid = ?) AS name_tries, SUM(ip = ?) AS ip_tries FROM access_try WHERE id < ?");
	$stmt->bind_param("ssi", $strLoginID, $strIP, $intMine);
	$stmt->execute();
	$rowTries = $stmt->get_result()->fetch_assoc();
	if((int)$rowTries['name_tries'] > 0 || (int)$rowTries['ip_tries'] > 0) {
		//Asking too soon doesn't start the 24 hours over.
		$conn->query("DELETE FROM access_try WHERE id = " . (int)$intMine);
		return ((int)$rowTries['name_tries'] > 0 ? 'that name' : 'this address') . ' asked less than 24 hours ago';
	}
	$stmt = $conn->prepare("SELECT 1 FROM user WHERE loginid = ?");
	$stmt->bind_param("s", $strLoginID);
	$stmt->execute();
	if($stmt->get_result()->num_rows > 0) {
		return 'that name already has an account';
	}
	$stmt = $conn->prepare("SELECT status FROM access_request WHERE loginid = ?");
	$stmt->bind_param("s", $strLoginID);
	$stmt->execute();
	$row = $stmt->get_result()->fetch_assoc();
	if($row && (int)$row['status'] == 1) {
		return 'an earlier request was declined';
	}
	$stmt = $conn->prepare("INSERT INTO access_request (loginid, username, email, note, ip, status, trequest) VALUES (?, ?, ?, ?, ?, 0, NOW())"
		. " ON DUPLICATE KEY UPDATE username = VALUES(username), email = VALUES(email), note = VALUES(note), ip = VALUES(ip), trequest = VALUES(trequest)");
	$stmt->bind_param("sssss", $strLoginID, $strName, $strEmail, $strNote, $strIP);
	$stmt->execute();
	fQueueMail('access_request', "PRIMAL access request from " . $strLoginID,
		"Someone asks for a PRIMAL account on " . fPrimalServerName() . ".\n\n"
		. "User name: " . $strLoginID . "\n"
		. "Name:      " . $strName . "\n"
		. "Email:     " . ($strEmail === '' ? "(none given)" : $strEmail) . "\n"
		. "Note:      " . ($strNote === '' ? "(none)" : $strNote) . "\n"
		. "From:      " . $strIP . "\n\n"
		. "PRIMAL has NOT checked who this is.  An AD account is safe to make, since logging in takes that person's AD\n"
		. "password.  Before you make a local account, check with the person that they asked.\n\n"
		. "To create the account or decline the request, open Setup, then Users, on " . fPrimalServerName() . ".\n");
	return '';
}

$strLoginID = '';
$strName = '';
$strEmail = '';
$strNote = '';
$strError = '';
$bSent = false;
if($_SERVER['REQUEST_METHOD'] == 'POST') {
	if(isset($_POST['cancel'])) {
		header("Location: login.php");
		exit();
	}
	$strLoginID = trim((string)($_POST['loginid'] ?? ''));
	$strName = trim((string)($_POST['name'] ?? ''));
	$strEmail = trim((string)($_POST['email'] ?? ''));
	$strNote = trim(str_replace("\r", '', (string)($_POST['note'] ?? '')));
	if(!fLoginIDValid($strLoginID)) {
		$strError = "Error:  Enter your user name: up to 36 letters, numbers, dots, dashes or underscores.";
	} elseif($strName === '' || strlen($strName) > 64 || preg_match('/[\x00-\x1f\x7f<>"]/', $strName)) {
		$strError = "Error:  Enter your name (up to 64 characters).";
	} elseif($strEmail !== '' && !fEmailValid($strEmail)) {
		$strError = "Error:  That email address doesn't look right.  Leave it blank if you'd rather.";
	} elseif(strlen($strNote) > 500 || preg_match('/[\x00-\x08\x0b-\x1f\x7f]/', $strNote)) {
		$strError = "Error:  The note can be up to 500 characters.";
	} else {
		$strWhy = fArStore($strLoginID, $strName, $strEmail, $strNote);
		write_to_log("Access request for " . $strLoginID . ($strWhy === '' ? "." : " dropped: " . $strWhy . "."));
		fAudit('access_request', '', $strWhy === '' ? 'asked for access' : 'asked for access; dropped: ' . $strWhy, $strLoginID);
		$bSent = true;
	}
}
function fArH($strValue) {
	return htmlspecialchars((string)$strValue, ENT_QUOTES);
}

echo '<!DOCTYPE html><html lang="en"><head><title>' . PRIMAL_NAME . '</title><!-- Written by Will Yonker--><link rel="stylesheet" href="default.css"></head><body>';
echo '<h1>' . PRIMAL_NAME . '</h1><h2>Request access</h2>';
if($bSent) {
	echo '<p style="max-width:40em">Your request has been sent to the PRIMAL administrators.</p>';
	echo '<p><a href="login.php">Back to the login page</a></p>';
} else {
	echo '<p style="max-width:40em">Ask the PRIMAL administrators for an account.  You can ask once every 24 hours.</p>';
	if($strError !== '') {
		echo '<div style="color:var(--error);">' . fArH($strError) . '</div><br>';
	}
	echo '<form action="request_access.php" method="post"><table>';
	echo '<tr><td>User name<br><small>(your network login, if you have one)</small></td><td><input type="text" name="loginid" size="40" maxlength="36" value="' . fArH($strLoginID) . '"></td></tr>';
	echo '<tr><td>Your name</td><td><input type="text" name="name" size="40" maxlength="64" value="' . fArH($strName) . '"></td></tr>';
	echo '<tr><td>Email (optional)</td><td><input type="text" name="email" size="40" maxlength="254" value="' . fArH($strEmail) . '"></td></tr>';
	echo '<tr><td style="vertical-align:top">What you need<br><small>(optional)</small></td><td><textarea name="note" rows="4" cols="40" maxlength="500"'
		. ' placeholder="For example, which receivers and why">' . fArH($strNote) . '</textarea></td></tr>';
	echo '</table><br><div class="btn-group"><button type="submit" name="send">Send request</button><button type="submit" name="cancel">Cancel</button></div></form>';
}
Display_Footer();
echo '</body></html>';
?>
