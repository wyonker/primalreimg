<?php
	//License: AGPL 3.0 or later (see LICENSE)
	//Version 2.00.00
	//2026-12-28
	//Written by Will Yonker
	//The study list, and one study's receives (index.php?g=<PRIMAL ID of its group>).
	//
	//A study may arrive in several receives (some senders send each series by itself); prim_server gives those the
	//same receive.group_puid.  The list has a line for each study and destination.  A study's own page has a line
	//for each receive and each of its sends, resends included.  Both are built the same way: fSlReceives reads the
	//receives with everything that belongs to them, and fSlSummary adds up the ones that share a line.
	//
	//Address: sort (fSlSorts) and dir (asc or desc), page (1 is the first), auto=1 for a reload the page does by itself.
session_start();
header('Expires: Mon, 20 Dec 1998 01:00:00 GMT');
header('Last-Modified: ' . gmdate('D, d M Y H:i:s') . ' GMT');
header('Cache-Control: no-cache, must-revalidate');
header('Pragma: no-cache');
if(($_SESSION['active'] ?? '') != '1') {
	header('Location: login.php');
	exit();
}
require_once('config.php');
require_once('functions.php');
Check_DB_Version();

const SL_GROUP = 'COALESCE(r.group_puid, r.puid)';   //The study a receive belongs to.
const SL_MAX_LINES = 1000;                           //On one study's page.
const SL_MAX_MORE = 10;                              //Search lines besides the three fixed ones.

function fH($strValue) {
	return htmlspecialchars((string)$strValue, ENT_QUOTES);
}
function fQ($strValue) {
	return "'" . $GLOBALS['conn']->real_escape_string((string)$strValue) . "'";
}
//All rows of a query.  When it fails the page says so (the details go to the web server's log).
function fSlRows($strQuery) {
	global $conn, $strSlError;
	try {
		$result = $conn->query($strQuery);
		if($result) {
			return $result->fetch_all(MYSQLI_ASSOC);
		}
		$strWhy = $conn->error;
	} catch(mysqli_sql_exception $e) {
		$strWhy = $e->getMessage();
	}
	error_log('PRIMAL index.php: ' . $strWhy);
	$strSlError = 'The studies could not be read from the database.';
	return array();
}

//===== Columns and sorting =====

//The columns, by their number in page_columns: heading, the line's value, what turns it red, and its sort.
function fSlColumns() {
	return array(
		1 => array('Start Receive', 'recstart', 'recbad', 'received'),
		2 => array('Patient Name', 'name', '', 'name'),
		3 => array('Patient ID', 'pid', '', 'pid'),
		4 => array('Accession #', 'accn', '', 'accn'),
		5 => array('DOB', 'dob', '', 'dob'),
		6 => array('MOD', 'mod', '', 'mod'),
		7 => array('Study Date', 'studydate', '', 'studydate'),
		8 => array('End Receive', 'recend', 'recbad', 'recend'),
		9 => array('#<br>images<br>rec', 'images', 'recbad', 'images'),
		10 => array('Start Process Date', 'procstart', 'procbad', ''),
		11 => array('End Process Date', 'procend', 'procbad', ''),
		12 => array('Destination', 'dest', 'sendbad', ''),
		13 => array('Start Send Date', 'sendstart', 'sendbad', 'sent'),
		14 => array('End Send Date', 'sendend', 'sendbad', ''),
		15 => array('#<br>images<br>sent', 'sentimages', 'sendbad', ''),
		16 => array('PRIMAL ID', 'puid', '', ''),
		17 => array('Sender<br>AET', 'sender', 'recbad', 'sender'),
		19 => array('Status', 'status', '', ''));
}
//What each sort orders studies by.
function fSlSorts() {
	return array(
		'received' => 'MIN(r.tstartrec)',
		'name' => 'MIN(a.pname)',
		'pid' => 'MIN(a.pid)',
		'accn' => 'MIN(t.AccessionNum)',
		'dob' => 'MIN(a.dob)',
		'mod' => "MIN((SELECT e.Modality FROM series AS e WHERE e.puid = r.puid AND e.Modality <> ''"
			. ' GROUP BY e.Modality ORDER BY SUM(e.SeriesNumImg) DESC, e.Modality LIMIT 1))',
		'studydate' => 'MIN(t.StudyDate)',
		'recend' => 'MAX(r.tendrec)',
		'images' => 'SUM(r.rec_images)',
		'sent' => 'MIN((SELECT MIN(s.tstartsend) FROM send AS s WHERE s.puid = r.puid AND s.servername = r.servername))',
		'sender' => 'MIN(r.senderAET)');
}
//The numbers of the columns this user sees, in their order (the Options page).  Someone who has never changed
//them has these hidden: End Receive, both process dates, both send dates and PRIMAL ID.
function fSlShown($strLogin) {
	$arrHidden = array(8, 10, 11, 13, 14, 16);
	$arrMine = fSlRows('SELECT * FROM user_columns WHERE user_id = ' . fQ($strLogin) . ' LIMIT 1');
	$arrOrder = array();
	foreach(fSlRows('SELECT id, dorder FROM page_columns ORDER BY id') as $arrRow) {
		$intID = (int)$arrRow['id'];
		$varHidden = $arrMine[0]['Column' . $intID . '_Visible'] ?? null;   //1 hides it, whatever its name says.
		if($varHidden === null ? !in_array($intID, $arrHidden, true) : (int)$varHidden === 0) {
			$arrOrder[$intID] = (int)($varHidden === null ? $arrRow['dorder'] : $arrMine[0]['Column' . $intID . '_Order']);
		}
	}
	asort($arrOrder);
	return array_values(array_intersect(array_keys($arrOrder), array_keys(fSlColumns())));
}

//===== Search =====

//What can be searched: name => label, SQL, kind (text or date), and the table it is in besides receive (r2), patient
//(a2) and study (t2).  The DICOM tags are the ones prim_server stores.
function fSlFields() {
	return array(
		'Study list' => array(
			'pname' => array('Patient Name', 'a2.pname', 'text', ''),
			'pid' => array('Patient ID', 'a2.pid', 'text', ''),
			'accn' => array('Accession #', 't2.AccessionNum', 'text', ''),
			'dob' => array('DOB', 'a2.dob', 'date', ''),
			'modality' => array('MOD (Modality)', 'x2.Modality', 'text', 'series'),
			'studydate' => array('Study Date', 't2.StudyDate', 'date', ''),
			'startrec' => array('Start Receive', 'r2.tstartrec', 'date', ''),
			'endrec' => array('End Receive', 'r2.tendrec', 'date', ''),
			'startproc' => array('Start Process', 'x2.tstartproc', 'date', 'process'),
			'dest' => array('Destination', 'x2.tdest', 'text', 'send'),
			'startsend' => array('Start Send', 'x2.tstartsend', 'date', 'send'),
			'puid' => array('PRIMAL ID', 'r2.puid', 'text', ''),
			'sender' => array('Sender AET', 'r2.senderAET', 'text', ''),
			'calling' => array('Calling AET', 'r2.callingAET', 'text', '')),
		'DICOM tags' => array(
			'studydesc' => array('(0008,1030) Study Description', 't2.StudyDesc', 'text', ''),
			'siuid' => array('(0020,000D) Study Instance UID', 'r2.SIUID', 'text', ''),
			'seriesdesc' => array('(0008,103E) Series Description', 'x2.SeriesDesc', 'text', 'series'),
			'seriuid' => array('(0020,000E) Series Instance UID', 'x2.SERIUID', 'text', 'series'),
			'sopiuid' => array('(0008,0018) SOP Instance UID', 'x2.SOPIUID', 'text', 'image'),
			'tsuid' => array('(0002,0010) Transfer Syntax UID', 'x2.TransferSyntaxUID', 'text', 'image')));
}
//These three always have a box in the pop-up; the others are added a line at a time.
const SL_FIXED = array('pname', 'pid', 'accn');

function fSlField($strName) {
	$arrAll = array_merge(...array_values(fSlFields()));
	return $arrAll[$strName] ?? null;
}
//One line of a search as array(field, from, to), or null when it says nothing.  Text has no "to".  Of two dates
//the earlier becomes "from"; "to" alone means up to that day.
function fSlCriterion($strName, $strFrom, $strTo = '') {
	$arrField = fSlField((string)$strName);
	$strFrom = substr(trim((string)$strFrom), 0, 128);
	$strTo = substr(trim((string)$strTo), 0, 10);
	if($arrField === null) {
		return null;
	}
	if($arrField[2] == 'text') {
		return $strFrom === '' ? null : array($strName, $strFrom, '');
	}
	foreach(array($strFrom, $strTo) as $strDate) {
		if($strDate !== '' && !(preg_match('/^(\d{4})-(\d\d)-(\d\d)$/', $strDate, $arrD) && checkdate((int)$arrD[2], (int)$arrD[3], (int)$arrD[1]))) {
			return null;
		}
	}
	if($strFrom === '' && $strTo === '') {
		return null;
	}
	return ($strFrom !== '' && $strTo !== '' && $strTo < $strFrom) ? array($strName, $strTo, $strFrom) : array($strName, $strFrom, $strTo);
}
//The search a posted form asks for: the fixed boxes, then the added lines.
function fSlPostedSearch() {
	$arrSearch = array();
	foreach(SL_FIXED as $strName) {
		$arrSearch[] = fSlCriterion($strName, is_string($_POST['find_' . $strName] ?? null) ? $_POST['find_' . $strName] : '');
	}
	$arrMore = array();
	foreach((array)($_POST['more_field'] ?? array()) as $intLine => $strName) {
		$arrMore[] = fSlCriterion((string)$strName, (string)($_POST['more_from'][$intLine] ?? ''), (string)($_POST['more_to'][$intLine] ?? ''));
	}
	return array_values(array_filter(array_merge($arrSearch, array_slice(array_values(array_filter($arrMore)), 0, SL_MAX_MORE))));
}
//A line in words, for the page (HTML) or the audit log.
function fSlSaid($arrLine, $bHtml) {
	list($strName, $strFrom, $strTo) = $arrLine;
	list($strLabel, , $strKind) = fSlField($strName);
	if(!$bHtml) {
		return $strLabel . ' "' . $strFrom . ($strTo !== '' ? '" to "' . $strTo : '') . '"';
	}
	if($strKind == 'text') {
		$strSays = 'is "' . fH($strFrom) . '"';
	} elseif($strTo === '') {
		$strSays = 'on ' . fH($strFrom);
	} else {
		$strSays = $strFrom === '' ? 'on or before ' . fH($strTo) : 'from ' . fH($strFrom) . ' to ' . fH($strTo);
	}
	return '<b>' . fH($strLabel) . '</b> ' . $strSays;
}
//A line as SQL.  It finds whole studies, so each line of a search may match a different receive of one.  Text is
//the whole value, with * or % for any text.
function fSlCondition($arrLine) {
	list($strName, $strFrom, $strTo) = $arrLine;
	list(, $strSql, $strKind, $strTable) = fSlField($strName);
	$arrIs = array();
	if($strKind == 'text') {
		$arrIs[] = strpbrk($strFrom, '*%') === false ? $strSql . ' = ' . fQ($strFrom)
			: $strSql . ' LIKE ' . fQ(strtr($strFrom, array('\\' => '\\\\', '_' => '\\_', '*' => '%')));
	} else {
		if($strFrom !== '') {
			$arrIs[] = $strSql . ' >= ' . fQ($strFrom);
		}
		$arrIs[] = $strSql . ' < ' . fQ($strTo !== '' ? $strTo : $strFrom) . ' + INTERVAL 1 DAY';
	}
	//series has no server name; the others do.
	$strJoin = $strTable === '' ? '' : ' JOIN ' . $strTable . ' AS x2 ON x2.puid = r2.puid' . ($strTable == 'series' ? '' : ' AND x2.servername = r2.servername');
	return SL_GROUP . ' IN (SELECT COALESCE(r2.group_puid, r2.puid) FROM receive AS r2 LEFT JOIN patient AS a2 ON a2.id = r2.upid'
		. ' LEFT JOIN study AS t2 ON t2.ID = r2.studyID' . $strJoin . ' WHERE ' . implode(' AND ', $arrIs) . ')';
}

//===== Reading the studies =====

//The receives that match, oldest first, each with its process row, images per modality and sends (oldest first).
function fSlReceives($strWhere) {
	$arrReceives = array();
	foreach(fSlRows('SELECT r.id, r.puid, ' . SL_GROUP . ' AS study, r.rec_id, r.tstartrec, r.tendrec, r.rec_images, r.rerror, r.senderAET, r.reprocess_of,'
		. ' a.pname, a.pid, a.dob, t.AccessionNum, t.StudyDate FROM receive AS r LEFT JOIN patient AS a ON a.id = r.upid'
		. ' LEFT JOIN study AS t ON t.ID = r.studyID WHERE ' . $strWhere . ' ORDER BY r.tstartrec, r.id') as $arrRow) {
		$arrReceives[$arrRow['id']] = $arrRow + array('process' => null, 'modalities' => array(), 'sends' => array());
	}
	if(empty($arrReceives)) {
		return array();
	}
	$strThese = 'r.id IN (' . implode(',', array_keys($arrReceives)) . ')';
	foreach(fSlRows('SELECT r.id AS rid, p.tstartproc, p.tendproc, p.perror FROM receive AS r JOIN process AS p ON p.puid = r.puid'
		. ' AND p.servername = r.servername WHERE ' . $strThese . ' ORDER BY p.id') as $arrRow) {
		$arrReceives[$arrRow['rid']]['process'] = $arrRow;
	}
	foreach(fSlRows('SELECT r.id AS rid, e.Modality AS modality, SUM(e.SeriesNumImg) AS images FROM receive AS r JOIN series AS e ON e.puid = r.puid'
		. ' WHERE ' . $strThese . " AND e.Modality <> '' GROUP BY r.id, e.Modality") as $arrRow) {
		$arrReceives[$arrRow['rid']]['modalities'][$arrRow['modality']] = (int)$arrRow['images'];
	}
	foreach(fSlRows('SELECT r.id AS rid, s.id, s.tdestnum, s.tdest, s.complete, s.serror, s.tstartsend, s.tendsend, s.timages FROM receive AS r'
		. ' JOIN send AS s ON s.puid = r.puid AND s.servername = r.servername WHERE ' . $strThese . ' ORDER BY s.id') as $arrRow) {
		$arrReceives[$arrRow['rid']]['sends'][] = $arrRow;
	}
	return array_values($arrReceives);
}
//The values there are of one field, and the first, last and total of them ('' when there are none).
function fSlValues($arrRows, $strField) {
	return array_values(array_filter(array_column($arrRows, $strField), function($varValue) { return $varValue !== null; }));
}
function fSlFirst($arrRows, $strField) {
	$arrValues = fSlValues($arrRows, $strField);
	sort($arrValues, SORT_STRING | SORT_FLAG_CASE);   //Upper and lower case are the same, as in the database.
	return (string)($arrValues[0] ?? '');
}
//$bAll: only when every one of them has a value (the step has ended for all).
function fSlLast($arrRows, $strField, $bAll = true) {
	$arrValues = fSlValues($arrRows, $strField);
	return (empty($arrValues) || ($bAll && count($arrValues) < count($arrRows))) ? '' : max(array_map('strval', $arrValues));
}
function fSlTotal($arrRows, $strField) {
	$arrValues = fSlValues($arrRows, $strField);
	return empty($arrValues) ? '' : array_sum($arrValues);
}
//The values that receives have in common on a line: one receive's, or all of a study's together.
function fSlSummary($arrReceives) {
	$arrProcess = array_values(array_filter(array_column($arrReceives, 'process')));
	$arrModalities = array();
	foreach($arrReceives as $arrReceive) {
		foreach($arrReceive['modalities'] as $strModality => $intImages) {
			$arrModalities[$strModality] = ($arrModalities[$strModality] ?? 0) + $intImages;
		}
	}
	//The modality with the most images, and + for any others.
	ksort($arrModalities, SORT_STRING);
	$strMain = empty($arrModalities) ? '' : array_search(max($arrModalities), $arrModalities, true) . (count($arrModalities) > 1 ? '+' : '');
	$arrSenders = array_unique(fSlValues($arrReceives, 'senderAET'));
	sort($arrSenders, SORT_STRING | SORT_FLAG_CASE);
	return array(
		'study' => $arrReceives[0]['study'], 'puid' => $arrReceives[0]['puid'], 'receiver' => $arrReceives[0]['rec_id'], 'parts' => count($arrReceives),
		'reprocessed' => (string)max(array_map('strval', array_column($arrReceives, 'reprocess_of'))),
		'recstart' => fSlFirst($arrReceives, 'tstartrec'), 'recend' => fSlLast($arrReceives, 'tendrec'),
		'images' => fSlTotal($arrReceives, 'rec_images'), 'recbad' => (bool)array_filter(array_column($arrReceives, 'rerror')),
		'sender' => implode(' ', $arrSenders), 'mod' => $strMain,
		'name' => fSlFirst($arrReceives, 'pname'), 'pid' => fSlFirst($arrReceives, 'pid'), 'dob' => fSlFirst($arrReceives, 'dob'),
		'accn' => fSlFirst($arrReceives, 'AccessionNum'), 'studydate' => fSlFirst($arrReceives, 'StudyDate'),
		'procstart' => fSlFirst($arrProcess, 'tstartproc'),
		'procend' => count($arrProcess) < count($arrReceives) ? '' : fSlLast($arrProcess, 'tendproc'),
		'procbad' => (bool)array_filter(array_column($arrProcess, 'perror')));
}
function fSlSent($arrSends) {
	return array('dest' => $arrSends[0]['tdest'], 'sendstart' => fSlFirst($arrSends, 'tstartsend'), 'sendend' => fSlLast($arrSends, 'tendsend', false),
		'sentimages' => fSlTotal($arrSends, 'timages'), 'sendbad' => (bool)array_filter(array_column($arrSends, 'serror')));
}
//A study's lines in the list, one for each destination.  Only a receive's latest send to a destination counts: a
//resend takes the place of the one before it.
function fSlStudyLines($arrReceives) {
	$arrLatest = array();
	foreach($arrReceives as $intReceive => $arrReceive) {
		foreach($arrReceive['sends'] as $arrSend) {
			$arrLatest[$arrSend['tdestnum'] . "\t" . $arrSend['tdest']][$intReceive] = $arrSend;
		}
	}
	uasort($arrLatest, function($arrA, $arrB) {
		return min(array_column($arrA, 'id')) <=> min(array_column($arrB, 'id'));
	});
	$arrSummary = fSlSummary($arrReceives);
	$arrLines = array();
	foreach($arrLatest as $arrSends) {
		$arrSends = array_values($arrSends);
		$intEnded = count(array_filter($arrSends, function($arrSend) { return (int)$arrSend['complete'] === 1; }));
		$intGood = count(array_filter($arrSends, function($arrSend) { return (int)$arrSend['complete'] === 1 && (int)$arrSend['serror'] === 0; }));
		$arrLine = fSlSent($arrSends);
		if($intEnded < count($arrSends)) {
			$arrLine['sendend'] = '';
		}
		if(count($arrReceives) > 1) {
			$arrLine['sentparts'] = $intGood . ' of ' . count($arrSends) . ' parts';
		}
		$arrLines[] = $arrSummary + $arrLine;
	}
	return empty($arrLines) ? array($arrSummary) : $arrLines;
}

//===== The request =====

$strStudy = is_string($_GET['g'] ?? null) && preg_match('/^[\w.-]{1,32}$/', $_GET['g']) ? $_GET['g'] : '';
$bList = ($strStudy === '');
$strSort = is_string($_GET['sort'] ?? null) && isset(fSlSorts()[$_GET['sort']]) ? $_GET['sort'] : 'received';
$strDir = ($_GET['dir'] ?? '') === 'asc' ? 'asc' : 'desc';
$arrSortArgs = array('sort' => $strSort, 'dir' => $strDir);

if(isset($_POST['find']) || isset($_POST['clear'])) {
	//Kept until it is cleared.  The list is then loaded again, so that its reloads don't repeat the post.
	$_SESSION['study_search'] = isset($_POST['find']) ? fSlPostedSearch() : array();
	if(!empty($_SESSION['study_search'])) {
		fAudit('search', '', implode(', ', array_map(function($arrLine) { return fSlSaid($arrLine, false); }, $_SESSION['study_search'])));
	}
	header('Location: index.php?' . http_build_query($arrSortArgs + (isset($_POST['find']) ? array('found' => 1) : array())));
	exit();
}
$arrSearch = is_array($_SESSION['study_search'] ?? null) ? $_SESSION['study_search'] : array();
if(!$bList && ($_GET['auto'] ?? '') !== '1') {
	fAuditView('case_view', $strStudy);
}

$strMine = fReceiverWhere('r.rec_id');
$intSize = fPageSize($_SESSION['page_size'] ?? '');
$intPage = 1;
$intTotal = 0;
$arrLines = array();
if($bList) {
	$strFrom = ' FROM receive AS r LEFT JOIN patient AS a ON a.id = r.upid LEFT JOIN study AS t ON t.ID = r.studyID WHERE '
		. implode(' AND ', array_merge(array($strMine), array_map('fSlCondition', $arrSearch)));
	$intTotal = (int)(fSlRows('SELECT COUNT(DISTINCT ' . SL_GROUP . ') AS studies' . $strFrom)[0]['studies'] ?? 0);
	$intPage = fPageAsked($intTotal, $intSize);
	$arrStudies = array_column(fSlRows('SELECT ' . SL_GROUP . ' AS study' . $strFrom . ' GROUP BY study ORDER BY ' . fSlSorts()[$strSort] . ' ' . $strDir
		. ', MIN(r.tstartrec) DESC, study LIMIT ' . (($intPage - 1) * $intSize) . ', ' . $intSize), 'study');
	$strThese = $strMine . ' AND ' . SL_GROUP . ' IN (' . implode(',', array_map('fQ', $arrStudies)) . ')';
	//In the order they were found.
	$arrByStudy = array_fill_keys($arrStudies, array());
	foreach(empty($arrStudies) ? array() : fSlReceives($strThese) as $arrReceive) {
		$arrByStudy[$arrReceive['study']][] = $arrReceive;
	}
	foreach(array_filter($arrByStudy) as $arrReceives) {
		array_push($arrLines, ...fSlStudyLines($arrReceives));
	}
} else {
	$strThese = $strMine . ' AND ' . SL_GROUP . ' = ' . fQ($strStudy);
	foreach(fSlReceives($strThese) as $arrReceive) {
		$intTotal++;
		foreach(empty($arrReceive['sends']) ? array(null) : $arrReceive['sends'] as $arrSend) {
			$arrLines[] = fSlSummary(array($arrReceive)) + ($arrSend === null ? array() : fSlSent(array($arrSend)));
		}
	}
	$arrLines = array_slice($arrLines, 0, SL_MAX_LINES);
}
$arrStates = empty($arrLines) ? array() : fStudyStates($strThese, $bList ? SL_GROUP : 'r.puid');

//===== The page =====

echo '<!DOCTYPE html><html lang="en"><head><title>' . PRIMAL_NAME . '</title><!-- Written by Will Yonker--><link rel="stylesheet" href="default.css"></head><body>';
Display_Header2();
echo '<br><div class="toolbar"><div>';
if($bList) {
	fSlShowSearch('index.php?' . http_build_query($arrSortArgs), $arrSearch, ($_GET['found'] ?? '') === '1');
}
echo '</div>' . ((int)($_SESSION['login_sec_level'] ?? 0) >= PRIMAL_SETUP_LEVEL ? '<a class="button" href="setup.php">Setup</a>' : '') . '</div>';
if(isset($strSlError)) {
	echo '<p class="err">' . fH($strSlError) . '</p>';
}
if(count(fUserReceivers()) == 0) {
	echo '<p>You don\'t have access to any receiver yet.  ' . ((int)$_SESSION['login_sec_level'] >= PRIMAL_SETUP_LEVEL
		? 'Tick receivers under Receiver Access on Edit User, in Setup.' : 'An administrator can give you access; then log in again.') . '</p>';
}
$strPager = '';
if($bList) {
	$strPager = fPager('index.php', $arrSortArgs, $intPage, $intSize, $intTotal, 'study', 'studies');
	echo $strPager;
} else {
	echo '<p><b>The receives of study ' . fH($strStudy) . '</b>, one line for each receive and each of its sends.  <a href="index.php">Back to the study list</a></p>';
}
$arrShown = array();
foreach(fSlShown((string)($_SESSION['loginid'] ?? '')) as $intColumn) {
	$arrShown[$intColumn] = fSlColumns()[$intColumn];
}
echo '<table border="1"><tr>';
foreach($arrShown as list($strHeading, , , $strBy)) {
	if($strBy === '' || !$bList) {
		echo '<th>' . $strHeading . '</th>';
		continue;
	}
	//Ascending first, then descending; always from the first page.
	$strArrow = $strBy !== $strSort ? '' : ($strDir == 'asc' ? ' &uarr;' : ' &darr;');
	$strNext = ($strBy === $strSort && $strDir == 'asc') ? 'desc' : 'asc';
	echo '<th><a href="index.php?' . fH(http_build_query(array('sort' => $strBy, 'dir' => $strNext))) . '">' . $strHeading . $strArrow . '</a></th>';
}
echo '</tr>';
foreach($arrLines as $arrLine) {
	$strGone = fReceiverGone($arrLine['receiver']);
	echo $strGone === '' ? '<tr>' : '<tr class="gone">';
	foreach($arrShown as list(, $strValue, $strBad)) {
		if($strValue == 'status') {
			echo fSlStatusCell($arrStates[$bList ? $arrLine['study'] : $arrLine['puid']] ?? array());
		} else {
			echo ($strBad !== '' && !empty($arrLine[$strBad]) ? '<td class="bad">' : '<td>') . fSlCell($strValue, $arrLine, $bList, $strGone) . '</td>';
		}
	}
	echo '</tr>';
}
echo '</table>';
if($bList) {
	echo fPageCount($intTotal, $intSize) > 1 ? $strPager : '<br>';
} else {
	echo '<div class="pager">' . $intTotal . ($intTotal == 1 ? ' receive' : ' receives') . '</div>';
}

//Reload the same page after the user's Refresh Delay (0: never), but not while the search is open.
$intRefresh = fRefreshDelay($conn, (string)($_SESSION['loginid'] ?? ''));
if($intRefresh > 0) {
	$strAgain = 'index.php?' . http_build_query(($bList ? $arrSortArgs + array('page' => $intPage) : array('g' => $strStudy)) + array('auto' => 1));
	echo '<script>(function() { const wait = ' . ($intRefresh * 1000) . '; setTimeout(function again() { if(document.querySelector("dialog[open]")) { setTimeout(again, wait); }'
		. ' else { location.href = ' . json_encode($strAgain) . '; } }, wait); })();</script>';
	echo '<noscript><meta http-equiv="refresh" content="' . $intRefresh . '; URL=' . fH($strAgain) . '"></noscript>';
}
Display_Footer();
echo '</body></html>';

//===== Parts of the page =====

//The status letters of a line's receives, what they mean on hover, red when one is stuck.
function fSlStatusCell($arrStates) {
	$arrLetters = array();
	foreach($arrStates as $arrState) {
		$arrLetters[] = $arrState['letter'] !== '' ? $arrState['letter'] : (count($arrStates) > 1 ? '-' : '');
	}
	return '<td' . (in_array(true, array_column($arrStates, 'stuck'), true) ? ' class="bad"' : '') . ' title="'
		. fH(implode("\n", array_unique(array_column($arrStates, 'text')))) . '">' . fH(implode(' ', array_unique($arrLetters))) . '</td>';
}
function fSlCell($strValue, $arrLine, $bList, $strGone) {
	$strText = fH($arrLine[$strValue] ?? '');
	$bParts = $bList && $arrLine['parts'] > 1;
	$strParts = 'index.php?' . http_build_query(array('g' => $arrLine['study']));
	$arrUnder = array();
	if($strValue == 'name') {
		//Opens the study, or the page of its receives when there are several.
		$strOpen = $bParts ? $strParts : 'resend.php?' . http_build_query(array('p' => $arrLine['puid']));
		$strText = '<a href="' . fH($strOpen) . '">' . ($strText === '' ? '(no name)' : $strText) . '</a>';
		if($arrLine['reprocessed'] !== '') {
			$arrUnder[] = '<span title="Reprocessed from ' . fH($arrLine['reprocessed']) . '">reprocessed</span>';
		}
		if($strGone !== '') {
			$arrUnder[] = $strGone;
		}
	} elseif($bParts && ($strValue == 'images' || $strValue == 'puid')) {
		$arrUnder[] = '<a href="' . fH($strParts) . '">' . $arrLine['parts'] . ' parts</a>';
	} elseif($bParts && $strValue == 'sentimages' && isset($arrLine['sentparts'])) {
		$arrUnder[] = $arrLine['sentparts'];
	}
	foreach($arrUnder as $strUnder) {
		$strText .= '<br><small>' . $strUnder . '</small>';
	}
	return $strText;
}

//The Search button, the search in use with its Clear button, and the pop-up.  In the pop-up every line added sends
//more_field, more_from and more_to, so the three lists line up; emptying a line removes it.
function fSlShowSearch($strAction, $arrSearch, $bOpen) {
	$strForm = '<form method="post" action="' . fH($strAction) . '"';
	echo '<button type="button" id="searchOpen">Search</button>';
	if(!empty($arrSearch)) {
		echo ' ' . $strForm . ' style="display:inline"><button type="submit" name="clear">Clear</button></form><div class="said">Showing the studies where '
			. implode(' and ', array_map(function($arrLine) { return fSlSaid($arrLine, true); }, $arrSearch)) . '.</div>';
	}
	$arrFixed = array_fill_keys(SL_FIXED, '');
	$strLines = '';
	$intMore = 0;
	foreach($arrSearch as $intLine => $arrLine) {
		//The fixed boxes' own lines come first (fSlPostedSearch).
		if($intLine < count(SL_FIXED) && isset($arrFixed[$arrLine[0]]) && $arrFixed[$arrLine[0]] === '' && $intMore == 0) {
			$arrFixed[$arrLine[0]] = $arrLine[1];
		} else {
			$strLines .= fSlSearchLine($arrLine);
			$intMore++;
		}
	}
	echo '<dialog id="searchDialog">' . $strForm . '><p><b>Search</b>: the studies that match every box that is filled in.</p>';
	foreach($arrFixed as $strName => $strValue) {
		echo '<div class="line"><label>' . fH(fSlField($strName)[0]) . ' <input type="text" name="find_' . $strName . '" maxlength="128" value="' . fH($strValue) . '"></label></div>';
	}
	echo '<div id="searchLines">' . $strLines . '</div>';
	echo '<div class="line" id="searchNew"><label>Any field <select name="more_field[]">';
	foreach(fSlFields() as $strGroup => $arrFields) {
		echo '<optgroup label="' . fH($strGroup) . '">';
		foreach($arrFields as $strName => $arrField) {
			echo '<option value="' . $strName . '" data-kind="' . $arrField[2] . '">' . fH($arrField[0]) . '</option>';
		}
		echo '</optgroup>';
	}
	echo '</select></label> <label><span>is</span> <input type="text" name="more_from[]" maxlength="128"></label>'
		. ' <label hidden>to <input type="date" name="more_to[]"></label> <button type="button">Add</button></div>'
		. '<div id="searchFull" hidden><small>Only ' . SL_MAX_MORE . ' Any field searches are kept: empty one to add another.</small></div>'
		. '<div><small>Text must match the whole value; use * for any text (DOE* finds DOE^JANE).  Not case-sensitive.<br>'
		. 'A date: fill in the first box for that day, or both for the days from one to the other.</small></div>'
		. '<p style="text-align:right"><button type="submit" name="find">Search</button> <button type="submit" name="clear">Clear</button>'
		. ' <button type="button" id="searchCancel">Cancel</button></p></form></dialog>';
	//Copied by Add for a line of each kind.
	echo '<template id="searchText">' . fSlSearchLine(array('', '', ''), 'text') . '</template><template id="searchDate">' . fSlSearchLine(array('', '', ''), 'date') . '</template>';
	echo '<script>const searchMost = ' . SL_MAX_MORE . ', searchAgain = ' . ($bOpen ? 'true' : 'false') . ';</script>';
	echo <<<'EOT'
<script>
(function() {
	const byId = function(id) { return document.getElementById(id); };
	const dialog = byId("searchDialog"), lines = byId("searchLines"), fresh = byId("searchNew");
	const field = fresh.querySelector("select"), from = fresh.querySelector("[name='more_from[]']"), to = fresh.querySelector("[name='more_to[]']");
	byId("searchOpen").addEventListener("click", function() { dialog.showModal(); });
	byId("searchCancel").addEventListener("click", function() { dialog.close(); });
	dialog.addEventListener("click", function(event) { if(event.target === dialog) { dialog.close(); } });

	//The new line's boxes suit the field picked: text, or two dates.
	function setKind() {
		const isDate = field.selectedOptions[0].dataset.kind === "date";
		if((from.type === "date") !== isDate) {
			from.value = to.value = "";
			from.type = isDate ? "date" : "text";
		}
		from.previousElementSibling.textContent = isDate ? "on" : "is";
		to.parentNode.hidden = !isDate;
		return isDate;
	}
	field.addEventListener("change", setKind);
	setKind();   //A browser may have kept the field from before a reload.

	//Add makes the new line one of the lines above it, without searching yet.
	fresh.querySelector("button").addEventListener("click", function() {
		const isDate = setKind(), value = from.value.trim();
		if(value === "" && !(isDate && to.value !== "")) {
			from.focus();
			return;
		}
		if(lines.children.length >= searchMost) {
			byId("searchFull").hidden = false;
			return;
		}
		const line = byId(isDate ? "searchDate" : "searchText").content.firstElementChild.cloneNode(true);
		line.querySelector("[name='more_field[]']").value = field.value;
		line.querySelector("span").textContent = field.selectedOptions[0].textContent;
		line.querySelector("[name='more_from[]']").value = value;
		line.querySelector("[name='more_to[]']").value = to.value;
		lines.appendChild(line);
		from.value = to.value = "";
		from.focus();
	});

	//After a search the pop-up opens again, to search further.  A reload doesn't open it.
	if(searchAgain) {
		dialog.showModal();
		const address = new URL(location.href);
		address.searchParams.delete("found");
		history.replaceState(null, "", address);
	}
})();
</script>
EOT;
}
//A line that was added to the search: the field's name and its box, or its two dates.
function fSlSearchLine($arrLine, $strKind = '') {
	list($strName, $strFrom, $strTo) = $arrLine;
	$arrField = fSlField($strName);
	$bDate = ($arrField[2] ?? $strKind) == 'date';
	return '<div class="line"><input type="hidden" name="more_field[]" value="' . fH($strName) . '"><label><span>' . fH($arrField[0] ?? '') . '</span>' . ($bDate ? ' on' : '')
		. ' <input type="' . ($bDate ? 'date' : 'text') . '" name="more_from[]" maxlength="128" value="' . fH($strFrom) . '"></label>'
		. ($bDate ? ' <label>to <input type="date" name="more_to[]" value="' . fH($strTo) . '"></label>' : '<input type="hidden" name="more_to[]" value="">') . '</div>';
}
