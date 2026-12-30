<?php
    //License: AGPL 3.0 or later (see LICENSE)
	//Version 1.04.00
	//2026-12-30
	//Written by Will Yonker
	//The login form's target (login.php).  Every login needs an account in the user table, which holds its
	//security level, receivers, permissions, page size and timeout:
	//  - A local login checks the password stored there (hashed, functions.php fPasswordCheck).
	//  - An AD login (the AD box ticked) needs an account that has AD User ticked, and its password is checked with AD.
	//    AD isn't asked about any other name.  AD groups aren't looked at.  An AD account has no local password (one
	//    still stored is wiped here), and can't log in without the AD box.  The primal account is always a local one.
	//Both count failed logins toward the lockout (functions.php fLockMinutes), and every login, failed or not, goes
	//in the audit log with the reason.  Whoever is logging in is told the same thing every time (login.php).
	//AD is reached over LDAPS only (port 636), with its certificate checked: the password never crosses the network
	//in the clear.  When there is no secure connection the login fails, and doesn't count toward the lockout.
	//While an upgrade isn't finished only primal can log in, to finish it.  The database may not be upgraded yet, so
	//that login must work with an older user table: it needs no column but loginid and password.

    session_start();
    header( "Expires: Mon, 20 Dec 1998 01:00:00 GMT" );
    header( "Last-Modified: " . gmdate("D, d M Y H:i:s") . " GMT" );
    header( "Cache-Control: no-cache, must-revalidate" );
    header( "Pragma: no-cache" );
	require_once ('config.php');
	require_once ('functions.php');
	date_default_timezone_set('America/New_York');
	$_SESSION['callerid']=$_SERVER['PHP_SELF'];
	$name_entered = (string)($_POST['username'] ?? '');
	$password_entered = (string)($_POST['password'] ?? '');
	$bAD = isset($_POST['cbLDAP']);

if(fSetupPending()) {
	//Not set up yet: there are no users.
	header('Location: newsetup.php');
	exit();
}
//Back to the login page with message $intRetry (login.php).
function fLoginBack($intRetry) {
	$_SESSION['retry'] = $intRetry;
	$_SESSION['active'] = 0;
	header("location: login.php");
	exit();
}
//Whether AD takes the name and password (a bind as DOMAIN\name): true or false.  Groups aren't read.
//null when AD couldn't be asked (no secure connection, or an answer that isn't about the password); $strWhy says why.
//The servers are $LDAPServer in /etc/primal/config.php (one, or several with spaces between them, tried in order),
//or the domain name; $LDAPCACert is the file with the CA that signed their certificates, when the system doesn't
//trust it already.
function fAdBind($strName, $strPassword, &$strWhy) {
	global $LDAPDomain, $LDAPShortName, $LDAPServer, $LDAPCACert;
	if(!function_exists('ldap_connect')) {
		$strWhy = "PHP's LDAP module (php-ldap) is not installed";
		return null;
	}
	$strServers = trim((string)($LDAPServer ?? ''));
	$arrUris = array();
	foreach(preg_split('/[\s,]+/', $strServers !== '' ? $strServers : (string)$LDAPDomain, -1, PREG_SPLIT_NO_EMPTY) as $strServer) {
		if(!preg_match('/^[A-Za-z0-9._-]+(:[0-9]{1,5})?$/', $strServer)) {
			$strWhy = "'" . $strServer . "' in \$LDAPServer (/etc/primal/config.php) is not a server name; give the name alone, without ldap://";
			return null;
		}
		$arrUris[] = 'ldaps://' . $strServer . (strpos($strServer, ':') === false ? ':636' : '') . '/';
	}
	//The certificate check, set before connecting: these are the library's settings, not one connection's.
	$strCA = trim((string)($LDAPCACert ?? ''));
	if($strCA !== '' && !is_readable($strCA)) {
		$strWhy = "the web server can't read the CA certificate " . $strCA . " (\$LDAPCACert in /etc/primal/config.php)";
		return null;
	}
	if(!ldap_set_option(null, LDAP_OPT_X_TLS_REQUIRE_CERT, LDAP_OPT_X_TLS_HARD)
		|| ($strCA !== '' && !ldap_set_option(null, LDAP_OPT_X_TLS_CACERTFILE, $strCA))) {
		$strWhy = "the certificate check could not be turned on";
		return null;
	}
	$ad = @ldap_connect(implode(' ', $arrUris));
	if(!$ad) {
		$strWhy = "could not use " . implode(' ', $arrUris);
		return null;
	}
	ldap_set_option($ad, LDAP_OPT_PROTOCOL_VERSION, 3);
	ldap_set_option($ad, LDAP_OPT_REFERRALS, 0);
	ldap_set_option($ad, LDAP_OPT_NETWORK_TIMEOUT, 10);
	if(!@ldap_bind($ad, $LDAPShortName . "\\" . $strName, $strPassword)) {
		//49, invalid credentials: a wrong password, or an account AD has locked, disabled or expired.
		$intError = ldap_errno($ad);
		$strDetail = '';
		ldap_get_option($ad, LDAP_OPT_DIAGNOSTIC_MESSAGE, $strDetail);
		$strWhy = implode(' ', $arrUris) . ": " . ldap_error($ad) . ((string)$strDetail !== '' ? " (" . $strDetail . ")" : "");
		@ldap_unbind($ad);
		return $intError == 49 ? false : null;
	}
	@ldap_unbind($ad);
	return true;
}
//A wrong password (or one AD refused) for an account.  After PRIMAL_LOGIN_TRIES in a row it is locked, each
//lockout twice as long as the one before it.  Back to the login page.
function fLoginFailed($row) {
	global $conn;
	$intFailed = (int)($row['failed_logins'] ?? 0) + 1;
	$bLock = $intFailed >= PRIMAL_LOGIN_TRIES;
	$intMinutes = fLockMinutes($row['lockouts'] ?? 0);
	try {
		if($bLock) {
			$stmt = $conn->prepare("UPDATE user SET failed_logins = 0, lockouts = lockouts + 1, locked_until = NOW() + INTERVAL ? MINUTE WHERE loginid = ?");
			$stmt->bind_param("is", $intMinutes, $row['loginid']);
		} else {
			$stmt = $conn->prepare("UPDATE user SET failed_logins = ? WHERE loginid = ?");
			$stmt->bind_param("is", $intFailed, $row['loginid']);
		}
		$stmt->execute();
	} catch(Throwable $e) {
		//A user table from before it had a lockout.
		write_to_log("Failed login for " . $row['loginid'] . " not counted: " . $e->getMessage());
	}
	$strWhat = $bLock ? 'locked for ' . $intMinutes . ' minutes after ' . $intFailed . ' failed logins in a row' : $intFailed . ' in a row';
	write_to_log("Failed login for " . $row['loginid'] . ": " . $strWhat . ".");
	fAudit('login_failed', '', $strWhat, $row['loginid']);
	fLoginBack(1);
}

//An empty name or password never logs in.  For AD this matters: a bind with a name and an empty password is an
//anonymous bind, which many directory servers accept, so it would look like a good login.  Login IDs are
//letters, numbers, dots, dashes and underscores (fLoginIDValid), which also keeps them out of AD's special
//characters.
if($password_entered === '' || !fLoginIDValid($name_entered)) {
	fAudit('login_failed', '', $password_entered === '' ? 'no password' : 'not a valid login ID', $name_entered);
	fLoginBack(1);
}

//The account.  The login ID goes to the database as a parameter, never as part of the query's text.
//The lockout is worked out from the row, not in the query, for a user table from before it had one.
$stmt = $conn->prepare("SELECT *, NOW() AS db_now FROM user WHERE loginid = ?");
$stmt->bind_param("s", $name_entered);
$stmt->execute();
$result = $stmt->get_result();
$row = ($result && $result->num_rows == 1) ? $result->fetch_assoc() : null;
$bPrimal = $row && strcasecmp((string)$row['loginid'], 'primal') == 0;
$bADAccount = $row && (int)($row['ad_user'] ?? 0) == 1 && !$bPrimal;

if(!$row) {
	//AD isn't asked: without a PRIMAL account there is nothing to log in to.
	write_to_log("Failed login for " . $name_entered . ": no such account.");
	fAudit('login_failed', '', 'no such account', $name_entered);
	fLoginBack(1);
}
if(!$bPrimal && !empty(fUpgradesPending())) {
	write_to_log("Login refused for " . $row['loginid'] . ": an upgrade isn't finished.");
	fAudit('login_refused', '', 'only primal can log in until the upgrade is finished', $row['loginid']);
	fLoginBack(1);
}
if($bADAccount && (string)$row['password'] !== '') {
	//Marked as AD in the database, but with a local password still stored: PRIMAL keeps none for an AD account.
	$stmt = $conn->prepare("UPDATE user SET password = '' WHERE loginid = ? AND ad_user = 1");
	$stmt->bind_param("s", $row['loginid']);
	$stmt->execute();
	$row['password'] = '';
	write_to_log("The local password still stored for the AD account " . $row['loginid'] . " was removed.");
	fAudit('user_change', '', $row['loginid'] . ': local password removed (an AD account)', $row['loginid']);
}
if(($row['locked_until'] ?? null) !== null && $row['locked_until'] > $row['db_now']) {
	//Locked: the password isn't even checked (nor sent to AD), and tries now don't count toward the next lockout.
	write_to_log("Login refused: " . $row['loginid'] . " is locked.");
	fAudit('login_refused', '', 'the account is locked', $row['loginid']);
	fLoginBack(1);
}

$bRehash = false;
if($bAD && !$bADAccount) {
	//A local account: AD isn't asked.
	write_to_log("AD login for " . $row['loginid'] . " refused: the PRIMAL account is a local one.");
	fAudit('login_refused', '', 'AD login, but the account doesn\'t have AD User ticked', $row['loginid']);
	fLoginBack(1);
}
if($bAD) {
	$strAdWhy = '';
	$bAdOK = fAdBind($name_entered, $password_entered, $strAdWhy);
	if($bAdOK === null) {
		//AD wasn't asked, so this says nothing about the password: no failed login is counted.
		write_to_log("AD login for " . $name_entered . " not checked: " . $strAdWhy . ".");
		fAudit('login_refused', '', 'AD could not be asked over a secure connection', $name_entered);
		fLoginBack(1);
	}
	if(!$bAdOK) {
		write_to_log("Failed AD login for " . $name_entered . ".");
		fLoginFailed($row);
	}
} else {
	if($bADAccount) {
		//An AD account logs in only through AD.
		write_to_log("Login refused for " . $row['loginid'] . ": an AD account, without the AD box.");
		fLoginFailed($row);
	}
	if(!fPasswordCheck($password_entered, $row['password'], $bRehash)) {
		fLoginFailed($row);
	}
}

//A good login: the failed logins and the lockout times start over.
if((int)($row['failed_logins'] ?? 0) != 0 || (int)($row['lockouts'] ?? 0) != 0 || ($row['locked_until'] ?? null) !== null) {
	$stmt = $conn->prepare("UPDATE user SET failed_logins = 0, lockouts = 0, locked_until = NULL WHERE loginid = ?");
	$stmt->bind_param("s", $row['loginid']);
	$stmt->execute();
}
if($bRehash && empty(fUpgradesPending())) {
	//An old base64 password (or an outdated hash): stored again as a hash now.
	$stmt = $conn->prepare("UPDATE user SET password = ? WHERE loginid = ?");
	$strHash = fPasswordHash($password_entered);
	$stmt->bind_param("ss", $strHash, $row['loginid']);
	$stmt->execute();
}
$intActive = (int)$row['active'];
if($bAD) {
	//-1 asks for a new local password, which an AD account doesn't have: it logs in as an active one.
	if($intActive == -1) {
		$intActive = 1;
	}
} elseif($password_entered === PRIMAL_DEFAULT_PASSWORD && $intActive == 1) {
	//Still the default password (the install's primal account): it has to be changed now, as for an account
	//set to Active -1.
	$intActive = -1;
}
if($intActive != 1 && $intActive != -1) {
	//Not active: can't log in.
	write_to_log("Login refused for " . $row['loginid'] . ": the account is not active.");
	fAudit('login_refused', '', 'the account is not active', $row['loginid']);
	fLoginBack(1);
}

//A new session ID for the logged-in session, so one set before the login can't be used.
session_regenerate_id(true);
$_SESSION['loginid'] = $row['loginid'];
$_SESSION['login_sec_level'] = $row['login_sec_level'];
$_SESSION['login_username'] = $row['username'];
$_SESSION['active'] = $intActive;
$_SESSION['login_type'] = $bAD ? 'AD' : 'LOCAL';
//Logged out after this many minutes without activity (0: never; functions.php).
$_SESSION['session_timeout'] = isset($row['session_timeout']) ? (int)$row['session_timeout'] : PRIMAL_SESSION_TIMEOUT_DEFAULT;
$_SESSION['last_activity'] = time();
$_SESSION['page_size'] = fPageSize($row['page_size'] ?? '');
$_SESSION['theme'] = fTheme($row['theme'] ?? '');
$_SESSION['login_sec_bit'] = $row['sec_bit'] ?? '';
$_SESSION['rec_sec'] = $row['rec_sec'] ?? '';
$_SESSION['retry'] = 0;
if(!empty(fUpgradesPending())) {
	//Only primal gets here (above).  A password to change, or an email address, is asked for at the login after Finish.
	fAudit('login', '', 'local, to finish the upgrade to PRIMAL ' . fInstalledVersion());
	header("location: upgrade.php");
	exit();
}
//The first login of primal after an upgrade or a new install: upgrade.php says so.
if($bPrimal && fServerVersion('version_seen') !== fInstalledVersion()) {
	$_SESSION['show_upgrade'] = 1;
}
//The primal account must have an email address: asked for before anything else (functions.php).
if(strcasecmp($row['loginid'], 'primal') == 0 && trim((string)($row['email'] ?? '')) === '') {
	$_SESSION['need_email'] = 1;
}
fAudit('login', '', ($bAD ? 'AD' : 'local') . ', security level ' . $row['login_sec_level'] . ($intActive == -1 ? '; must change the password first' : ''));
if($intActive == -1) {
	$_SESSION['perror'] = 5;
	$_SESSION['callerid'] = $_SERVER['PHP_SELF'];
	header("location: password.php");
	exit();
}
write_to_log(($bAD ? "AD user " : "User ") . $row['loginid'] . " logged in with security level " . $row['login_sec_level'] . ".");
check_db_version();
header("location: " . (!empty($_SESSION['need_email']) ? "primal_email.php" : (!empty($_SESSION['show_upgrade']) ? "upgrade.php" : "index.php")));
?>
