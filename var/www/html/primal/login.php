<?php
	//License: AGPL 3.0 or later (see LICENSE)
    //Version 1.11.00
    //2026-12-30
    //Written by Will Yonker
    
    session_start();
    header( "Expires: Mon, 20 Dec 1998 01:00:00 GMT" );
    header( "Last-Modified: " . gmdate("D, d M Y H:i:s") . " GMT" );
    header( "Cache-Control: no-cache, must-revalidate" );
    header( "Pragma: no-cache" );
	require_once ('config.php');
	require_once ('functions.php');
	date_default_timezone_set('America/New_York');
	if(fSetupPending()) {
		//Not set up yet: the setup page.
		header('Location: newsetup.php');
		exit();
	}
echo <<<EOT
<HTML>
<!DOCTYPE html>
<HEAD>
	<TITLE>$strPrimalName</TITLE>
	<!-- Written by Will Yonker-->
    <link rel="stylesheet" href="default.css">
</HEAD>
<BODY>
   <H1>$strPrimalName</H1>
   <br><br><br>
   <h2>Login Screen</h2><br />
EOT;
if(!empty(fUpgradesPending())) {
	echo '<div class="note warn"><b>PRIMAL was upgraded, and the upgrade isn\'t finished.</b>  Log in as primal to finish it.  Until then nobody else can log in.</div>';
}
echo <<<EOT
   <form name="form1" method="post" action="login2.php">
      <table>
         <tr><td>User Name:</td><td>
         <input type="text" name="username"></td></tr>
         <tr><td>Password:</td><td>
         <input type="password" name="password"></td></tr>
         <tr><td>AD Auth?</td>
         <td><input type="checkbox" id="cbLDAP" name="cbLDAP"></td></tr>
      </table> <br>
      <input type="submit" value="Submit">
      &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;
      <input type="reset" value="Clear" /><br><br>
      <br>
EOT;
if(isset($_SESSION['retry'])) {
    if ($_SESSION['retry'] == 1) {
        //The same for every failed login, so that it doesn't show which names have an account.  The audit log has the reason.
        $err_msg = "Invalid username, password, login type or account is locked.  Please contact your PRIMAL administrator.";
    } elseif ($_SESSION['retry'] == 6) {
        $err_msg = "Password changed.  Log in with the new password.";
    } elseif ($_SESSION['retry'] == 8) {
        $intIdle = max(1, (int)($_SESSION['timeout_minutes'] ?? 1));
        $err_msg = "Logged out after " . $intIdle . ($intIdle == 1 ? " minute" : " minutes") . " without activity.  Log in again.";
    } elseif ($_SESSION['retry'] == 13) {
        $err_msg = "The upgrade is finished and PRIMAL is starting.  Log in.";
    } elseif ($_SESSION['retry'] == 14) {
        $err_msg = "The upgrade is finished, but PRIMAL could not be started.  Log in and start it on Server Overview.";
    }
    echo '<div style="color:var(--error);"><blink>' . htmlspecialchars($err_msg ?? '') . "</blink></div><br>";
    if ($_SESSION['retry'] == 1) {
        echo '<a href="request_access.php">Request access</a><br><br>';
    }
    //Shown once.
    unset($_SESSION['retry'], $_SESSION['timeout_minutes']);
}

echo '   </form>';
Display_Footer();
echo '</BODY>';
echo '</HTML>';
?>
