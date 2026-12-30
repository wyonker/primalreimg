/*
    This file is part of PRIMAL.

    PRIMAL is free software: you can redistribute it and/or modify
    it under the terms of the GNU Affero General Public License as published by
    the Free Software Foundation, either version 3 of the License, or
    (at your option) any later version.

    PRIMAL is distributed in the hope that it will be useful,
    but WITHOUT ANY WARRANTY; without even the implied warranty of
    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
    GNU Affero General Public License for more details.

    You should have received a copy of the GNU Affero General Public License
    along with PRIMAL.  If not, see <https://www.gnu.org/licenses/>.
*/

/*
The intent of this new executable is to replace prim_recv, prim_process and prim_send.  
With a large chunck of stuff now being in the DB, let work needs to be done here.
*/

#undef min
#undef max
#include <algorithm>
#include <array>
#include <atomic>
#include <map>
#include <set>
#include <tuple>
#include <glob.h>
#include <list>
#include <vector>
#include <string>
#include <iostream>
#include <fstream>
#include <sstream>
#include <filesystem>
#include <chrono>
#include <functional>
#include <random>
//#include <mysql/my_global.h>
#include <mysql/mysql.h>
#include <thread>
#include <future>
#include <chrono>
#include <mutex>
#include <dirent.h>
#include <math.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <mqueue.h>
#include <signal.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>
#include <fcntl.h>
#include <spawn.h>
#include <sys/wait.h>
#include <poll.h>
#define PCRE2_CODE_UNIT_WIDTH 8
#include <pcre2.h>
#include <stdexcept>
#include <system_error>

// PHI file encryption (envelope encryption with DB-sourced master key).
// Defining PRIMAL_WITH_MYSQL exposes the MySQL-backed MasterKeySession.
#define PRIMAL_WITH_MYSQL 1
#include "file_crypto.h"

namespace {
    volatile sig_atomic_t do_shutdown = 0;
    std::atomic<bool> shutdown_requested = false;
    static_assert( std::atomic<bool>::is_always_lock_free );
}

std::mutex mtx;
using namespace std;
using file_time_type = std::chrono::time_point<std::chrono::file_clock>;
namespace fs = std::filesystem;
std::vector<std::string > vecRCcon1;
std::vector<std::string > vecRCopt1;
std::vector<std::string > vecRCcon2;
std::vector<std::string > vecRCact1;

const std::string strVersionNum = "4.20.00";
const std::string strVersionDate = "2026-12-30";

//const std::string strProcChainType = "PRIMRCSEND";

//#include "prim_functions.h"

const std::string WHITESPACE = " \n\r\t\f\v";

// Trim from the start (in-place)
void ltrim(std::string &s) {
    size_t start = s.find_first_not_of(WHITESPACE);
    s.erase(0, start);
}

// Trim from the end (in-place)
void rtrim(std::string &s) {
    size_t end = s.find_last_not_of(WHITESPACE);
    if (end != std::string::npos) {
        s.erase(end + 1);
    } else {
        s.clear(); // String is entirely whitespace
    }
}

// Trim from both ends (in-place)
void trim(std::string &s) {
    rtrim(s);
    ltrim(s);
}

std::vector<int> vecPIDs;

struct my_msgbuf {
    long mtype;
    char mtext[200];
};

struct DataBase {
    std::string DBTYPE, DBNAME, DBUSER, DBPASS, DBHOST;
    int intDBPORT;
    std::string SERVERNAME;     //This server's name in the shared database (optional; see fServerName).
    //The local HL7 inbox (mirth_primal.hl7_msg, connectHL7DB): always on this machine's database server, even when
    //the primal database is a central one.  HL7DBHOST (default localhost), HL7DBPORT (3306), HL7DBUSER and
    //HL7DBPASS (default DBUSER and DBPASS).
    std::string HL7DBHOST = "localhost", HL7DBUSER, HL7DBPASS;
    int intHL7DBPORT = 3306;
    bool bHL7User = false, bHL7Pass = false;
} mainDB;

struct PatientData {
    std::string strPName, strLastPName;
    std::string strPUID, strLastPUID;
    std::string strSEX, strLastSEX;
    std::string strMRN, strLastMRN;
    std::string strDOB, strLastDOB;
    std::string strPatientComments, strLastPatientComments;
    std::string strACCN, strLastACCN;
    std::string strMod, strLastMod;
    std::string strSIUID="NULL", strLastSIUID;
    std::string strStudyDate, strLastStudyDate;
    std::string strStartDate, strStudyTime;
    std::string strStudyDesc, strLastStudyDesc;
    time_t tmStartDT; //In seconds since Epoch
    time_t tmEndDT; //In seconds since Epoch
    std::string strEndDate;
    std::size_t intNumFiles, intLastNumFiles;
    std::size_t intEOS, intStartReceive=0;
    std::string strPath;
    std::string strDirName;
    std::string strRec;
    std::string strDest;
    std::string strStartRec, strLastStartRec;
    std::string strEndRec, strLastEndRec;
    std::size_t intIsError;
    std::string calledAETitle;
    std::string callingAETitle;
    std::string lastStudyInstanceUID;
    std::size_t intMoved=0, intLastMoved=0;
    std::string strRequestedProcedureID;
} pData;

std::string GetDate() {
    time_t t = time(0);
    struct tm * now = localtime( & t );
    std::string strDate;

    strDate = std::to_string(now->tm_year + 1900);
    strDate += "-";
    if ((now->tm_mon + 1) < 10) {
        strDate += "0";
        strDate += to_string(now->tm_mon + 1);
    } else {
        strDate += to_string(now->tm_mon + 1);
    }
    strDate += "-";
    if ((now->tm_mday) < 10) {
        strDate += "0";
        strDate += to_string(now->tm_mday);
    } else {
        strDate += to_string(now->tm_mday);
    }
    strDate += " ";
    if (now->tm_hour < 10) {
        strDate += "0";
        strDate += to_string(now->tm_hour);
    } else {
        strDate += to_string(now->tm_hour);
    }
    strDate += ":";
    if (now->tm_min < 10) {
        strDate += "0";
        strDate += to_string(now->tm_min);
    } else {
        strDate += to_string(now->tm_min);
    }
    strDate += ":";
    if (now->tm_sec < 10) {
        strDate += "0";
        strDate += to_string(now->tm_sec);
    } else {
        strDate += to_string(now->tm_sec);
    }
    return strDate;
}

std::string fSecToTime(int intSec) {
    std::string strReturn;
    int intDay, intHour, intMin;

    if (intSec < 60) {
        strReturn = std::to_string(intSec) + "s";
    } else if(intSec < 3600) {
        intMin = intSec / 60;
        intSec = intSec % 60;
        strReturn = std::to_string(intMin) + "m " + std::to_string(intSec) + "s";
    } else if(intSec < 86400) {
        intHour = intSec / 3600;
        intSec = intSec % 3600;
        intMin = intSec / 60;
        intSec = intSec % 60;
        strReturn = std::to_string(intHour) + "h " + std::to_string(intMin) + "m " + std::to_string(intSec) + "s";
    } else {
        intDay = intSec / 86400;
        intSec = intSec % 86400;
        intHour = intSec / 3600;
        intSec = intSec % 3600;
        intMin = intSec / 60;
        intSec = intSec % 60;
        strReturn = std::to_string(intDay) + "d " + std::to_string(intHour) + "h " + std::to_string(intMin) + "m " + std::to_string(intSec) + "s";
    }
    return strReturn;
}

std::string exec(const char* cmd) {
    std::array<char, 256> buffer;
    std::string result;
    //std::unique_ptr<FILE, decltype(&pclose)> pipe(popen(cmd, "r"), pclose);
    std::unique_ptr<FILE, void(*)(FILE*)> pipe(popen(cmd, "r"), [](FILE* f) { pclose(f); });
    if (!pipe) {
        throw std::runtime_error("popen() failed!");
    }
    while (fgets(buffer.data(), buffer.size(), pipe.get()) != nullptr) {
        result += buffer.data();
    }
    return result;
}

//Where PRIMAL is installed (the primal-server and primal-dcmtk packages, or install.bash): prim_server
//under <root>.  Study data is not here: each receiver's folders are in
//conf_rec (by default under /var/opt/primal).
#ifndef PRIM_ROOT
#define PRIM_ROOT "/opt/primal"
#endif

//The DCMTK on this machine, found by fFindDcmtk when prim_server starts.  prim_server isn't built with DCMTK:
//everything it does with DICOM files it does by running DCMTK's programs.
static std::string g_strDcmtkBin;       //The folder of its programs, e.g. /opt/primal/bin.
static std::string g_strDcmtkVersion;   //e.g. 3.7.1.
static std::string g_strDcmtkDict;      //Its data dictionary files, separated by : (as in DCMDICTPATH).
static std::string g_strStorescpCfg;    //Its storescp.cfg, or "" if it has none.

int fRunCommand(const std::vector<std::string>& vecArgs, std::string& strOutput, int intTimeoutSeconds = 0,
                const std::string& strWorkDir = "", const std::vector<std::string>& vecEnv = {});

//Run a program directly, without a shell, wait for it, and return its exit status.  Each argument
//reaches the program exactly as given, so quotes, $, backticks and backslashes in rule values are
//never interpreted.  stdout and stderr are both captured in strOutput.  Returns -1 if the program
//couldn't be started or didn't exit normally (strOutput then says why).
//Optional: intTimeoutSeconds > 0 kills the program (and anything it started) if it runs longer;
//strWorkDir runs it in that folder; vecEnv adds or replaces environment variables ("NAME=value").
int fRunCommand(const std::vector<std::string>& vecArgs, std::string& strOutput, int intTimeoutSeconds,
                const std::string& strWorkDir, const std::vector<std::string>& vecEnv) {
    strOutput.clear();
    if(vecArgs.empty()) {
        strOutput = "no command given";
        return -1;
    }
    int fds[2];
    if(pipe2(fds, O_CLOEXEC) != 0) {
        strOutput = "could not create a pipe: " + std::string(strerror(errno));
        return -1;
    }
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, STDIN_FILENO, "/dev/null", O_RDONLY, 0);
    posix_spawn_file_actions_adddup2(&actions, fds[1], STDOUT_FILENO);
    posix_spawn_file_actions_adddup2(&actions, fds[1], STDERR_FILENO);
    if(!strWorkDir.empty()) {
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 29))
        posix_spawn_file_actions_addchdir_np(&actions, strWorkDir.c_str());
#else
        posix_spawn_file_actions_destroy(&actions);
        close(fds[0]);
        close(fds[1]);
        strOutput = "running a program in a given folder is not supported on this system";
        return -1;
#endif
    }
    //Its own process group, so a timeout can stop everything it started.
    posix_spawnattr_t attr;
    posix_spawnattr_init(&attr);
    posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETPGROUP);
    posix_spawnattr_setpgroup(&attr, 0);
    std::vector<char*> vecArgv;
    for(const std::string& strArg : vecArgs) {
        vecArgv.push_back(const_cast<char*>(strArg.c_str()));
    }
    vecArgv.push_back(nullptr);
    //Environment: ours, with vecEnv's variables added or replaced.
    std::vector<std::string> vecEnvAll;
    for(char** pp = environ; pp && *pp; pp++) {
        std::string strVar(*pp);
        const std::string strName = strVar.substr(0, strVar.find('=') + 1);
        if(std::none_of(vecEnv.begin(), vecEnv.end(), [&](const std::string& s) { return s.compare(0, strName.size(), strName) == 0; })) {
            vecEnvAll.push_back(strVar);
        }
    }
    vecEnvAll.insert(vecEnvAll.end(), vecEnv.begin(), vecEnv.end());
    std::vector<char*> vecEnvp;
    for(std::string& s : vecEnvAll) {
        vecEnvp.push_back(s.data());
    }
    vecEnvp.push_back(nullptr);
    pid_t pid = 0;
    int rc = posix_spawn(&pid, vecArgv[0], &actions, &attr, vecArgv.data(), vecEnvp.data());
    posix_spawn_file_actions_destroy(&actions);
    posix_spawnattr_destroy(&attr);
    close(fds[1]);
    if(rc != 0) {
        close(fds[0]);
        strOutput = "could not start " + vecArgs[0] + ": " + strerror(rc);
        return -1;
    }
    const auto tpDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(intTimeoutSeconds);
    bool bTimedOut = false;
    char buffer[4096];
    while(true) {
        int intWaitMs = -1;
        if(intTimeoutSeconds > 0) {
            auto msLeft = std::chrono::duration_cast<std::chrono::milliseconds>(tpDeadline - std::chrono::steady_clock::now()).count();
            if(msLeft <= 0) {
                bTimedOut = true;
                break;
            }
            intWaitMs = static_cast<int>(std::min<long long>(msLeft, 1000));
        }
        struct pollfd pfd = { fds[0], POLLIN, 0 };
        int intReady = poll(&pfd, 1, intWaitMs);
        if(intReady < 0 && errno == EINTR) {
            continue;
        }
        if(intReady == 0) {
            continue;   //Nothing yet; check the deadline again.
        }
        ssize_t n = read(fds[0], buffer, sizeof(buffer));
        if(n > 0) {
            strOutput.append(buffer, n);
        } else if(n < 0 && errno == EINTR) {
            continue;
        } else {
            break;      //End of output (or a read error).
        }
    }
    close(fds[0]);
    if(bTimedOut) {
        kill(-pid, SIGKILL);
    }
    int status = 0;
    while(waitpid(pid, &status, 0) < 0) {
        if(errno != EINTR) {
            strOutput += "\nwaitpid failed: " + std::string(strerror(errno));
            return -1;
        }
    }
    if(bTimedOut) {
        strOutput += "\n" + vecArgs[0] + " was stopped after running longer than " + std::to_string(intTimeoutSeconds) + " seconds";
        return -1;
    }
    if(WIFEXITED(status)) {
        return WEXITSTATUS(status);
    }
    strOutput += "\n" + vecArgs[0] + " was killed by signal " + std::to_string(WIFSIGNALED(status) ? WTERMSIG(status) : 0);
    return -1;
}

//First non-empty line of a program's output, for one-line log messages.
static std::string fFirstLine(const std::string& strText) {
    std::istringstream iss(strText);
    std::string strLine;
    while(std::getline(iss, strLine)) {
        trim(strLine);
        if(!strLine.empty()) {
            return strLine;
        }
    }
    return "(no output)";
}

//The files matching a pattern (* and ?), sorted.
static std::vector<std::string> fGlob(const std::string& strPattern) {
    std::vector<std::string> vecFound;
    glob_t globbed;
    if(glob(strPattern.c_str(), 0, nullptr, &globbed) == 0) {
        for(std::size_t i = 0; i < globbed.gl_pathc; i++) {
            vecFound.push_back(globbed.gl_pathv[i]);
        }
    }
    globfree(&globbed);
    return vecFound;
}

//Find the DCMTK to use: the first of <root>/bin (the primal-dcmtk package), /usr/local/bin and /usr/bin that
//has every program prim_server runs.  Its version and dictionary files are what dcmdump itself reports.
//Returns false, with the reason, if there is none.
static bool fFindDcmtk(std::string& strWhy) {
    static const std::vector<std::string> vecPrograms = { "dcmdump", "dcmodify", "dcmconv", "dcmsend", "storescp", "dsr2xml", "dump2dcm" };
    strWhy.clear();
    for(const std::string& strDir : { std::string(PRIM_ROOT "/bin"), std::string("/usr/local/bin"), std::string("/usr/bin") }) {
        std::string strMissing;
        for(const std::string& strProgram : vecPrograms) {
            if(access((strDir + "/" + strProgram).c_str(), X_OK) != 0) {
                strMissing += (strMissing.empty() ? "" : ", ") + strProgram;
            }
        }
        if(!strMissing.empty()) {
            strWhy += (strWhy.empty() ? "" : "; ") + strDir + " doesn't have " + strMissing;
            continue;
        }
        g_strDcmtkBin = strDir;
        break;
    }
    if(g_strDcmtkBin.empty()) {
        return false;
    }
    //With -d, dcmdump says which version it is and which dictionary files it loads (the file named isn't there).
    std::string strOutput, strLine;
    fRunCommand({ g_strDcmtkBin + "/dcmdump", "-d", "/dev/null/none" }, strOutput);
    std::istringstream iss(strOutput);
    while(std::getline(iss, strLine)) {
        const std::size_t posVersion = strLine.find("$dcmtk: dcmdump v");
        if(posVersion != std::string::npos) {
            const std::size_t posStart = posVersion + 17;
            g_strDcmtkVersion = strLine.substr(posStart, strLine.find(' ', posStart) - posStart);
        }
        const std::size_t posFile = strLine.find("Loading file: ");
        if(posFile != std::string::npos) {
            std::string strFile = strLine.substr(posFile + 14);
            trim(strFile);
            g_strDcmtkDict += (g_strDcmtkDict.empty() ? "" : ":") + strFile;
        }
    }
    //storescp.cfg: in the etc or share folder beside its bin folder (or /etc for /usr/bin).  The folder is
    //usually named for the version; with more than one, the one of this version.
    const std::string strPrefix = fs::path(g_strDcmtkBin).parent_path().string();
    for(const std::string& strPattern : { strPrefix + "/etc/dcmtk/storescp.cfg", strPrefix + "/etc/dcmtk*/storescp.cfg", std::string("/etc/dcmtk*/storescp.cfg"),
                                          strPrefix + "/share/dcmtk*/storescp.cfg" }) {
        for(const std::string& strFile : fGlob(strPattern)) {
            if(g_strStorescpCfg.empty() || (!g_strDcmtkVersion.empty() && strFile.find("dcmtk-" + g_strDcmtkVersion + "/") != std::string::npos)) {
                g_strStorescpCfg = strFile;
            }
        }
        if(!g_strStorescpCfg.empty()) {
            break;
        }
    }
    return true;
}

std::size_t fWriteLog(std::string strLogMessage, std::string strLogFile) {
    std::ofstream fpLogFile;
    std::string strLogDate=GetDate();
    fpLogFile.open(strLogFile, std::ios_base::app);
    //std::cout << strLogDate << "   " << strLogMessage << std::endl;
    fpLogFile << strLogDate << "   " << strLogMessage << std::endl;
    fpLogFile << std::flush;
    fpLogFile.close();
    return 0;
}

//Files this server reads its identity from.  (Variables, so tests can point them elsewhere.)
std::string g_strDBConfFile = "/etc/primal/primal.db";   //Database settings and SERVERNAME.
std::string g_strMachineIdFile = "/etc/machine-id";        //This machine's unique ID (systemd).

int ReadDBConfFile() {
    // Load the DB config exactly once. The connection parameters do not change
    // at runtime, so loading once makes the global mainDB effectively immutable
    // after startup, which removes the data race between the receive/process/send
    // threads that all call this. std::call_once supplies the memory barriers so
    // every thread sees the fully-populated mainDB.
    static std::once_flag onceFlag;
    std::call_once(onceFlag, []() {
    std::string strLine, strKey, strValue;
    std::size_t intPOS, intStartPOS, intEndConf=0;
    std::ifstream infile(g_strDBConfFile, std::ifstream::in);

    while(!infile.eof() && intEndConf != 1)
    {
        getline(infile,strLine); // Saves the line in STRING.
        intPOS=strLine.find("=");
        if(intPOS!=std::string::npos) {
            strKey=strLine.substr(0,intPOS);
            strValue=strLine.substr(intPOS+1);
            //Remove leading space and tabs
            intStartPOS = strKey.find_first_not_of(" \t");
            if( string::npos != intStartPOS )
                strKey = strKey.substr( intStartPOS );
            intStartPOS = strKey.find_last_not_of(" \t");
            if( string::npos != intStartPOS )
                strKey = strKey.substr(0, intStartPOS + 1 );
            intStartPOS = strValue.find_first_not_of(" \t");
            if( string::npos != intStartPOS )
                strValue = strValue.substr( intStartPOS );
            intStartPOS = strValue.find_last_not_of(" \t");
            if( string::npos != intStartPOS )
                strValue = strValue.substr(0, intStartPOS + 1 );
            if (strKey.compare("DBTYPE") == 0) {
                mainDB.DBTYPE=strValue;
            } else if (strKey.compare("DBNAME") == 0) {
                mainDB.DBNAME=strValue;
            } else if (strKey.compare("DBUSER") == 0) {
                mainDB.DBUSER=strValue;
            } else if (strKey.compare("DBPASS") == 0) {
                mainDB.DBPASS=strValue;
            } else if (strKey.compare("DBHOST") == 0) {
                mainDB.DBHOST=strValue;
            } else if (strKey.compare("DBPORT") == 0) {
                mainDB.intDBPORT=atoi(strValue.c_str());
            } else if (strKey.compare("SERVERNAME") == 0) {
                mainDB.SERVERNAME=strValue;
            } else if (strKey == "HL7DBHOST") {
                mainDB.HL7DBHOST = strValue;
            } else if (strKey == "HL7DBPORT") {
                mainDB.intHL7DBPORT = atoi(strValue.c_str());
            } else if (strKey == "HL7DBUSER") {
                mainDB.HL7DBUSER = strValue;
                mainDB.bHL7User = true;
            } else if (strKey == "HL7DBPASS") {
                mainDB.HL7DBPASS = strValue;
                mainDB.bHL7Pass = true;
            }
        }
    }
    infile.close();
    });

    return 0;
}

//True if /etc/primal/primal.db sets SERVERNAME (multi-server mode).
bool fServerNameConfigured() {
    ReadDBConfFile();
    std::string strName = mainDB.SERVERNAME;
    trim(strName);
    return !strName.empty();
}

//This server's name: the servername stored on its receive, process and send rows, and matched against
//conf_rec.conf_server to decide which receivers it runs.  Several servers can share one database, so
//each needs its own name: set SERVERNAME= in /etc/primal/primal.db.  Without it, the OS hostname is
//used (single-server mode).
const std::string& fServerName() {
    static const std::string strServerName = []() {
        std::string strName;
        if(fServerNameConfigured()) {
            strName = mainDB.SERVERNAME;
            trim(strName);
        } else {
            strName = exec("hostname");
            trim(strName);
        }
        return strName;
    }();
    return strServerName;
}

//Check the server name at startup.  Returns false (and logs why) if prim_server must not start.
//A usable server name: 1 to 64 letters, digits, dots, hyphens or underscores, and not localhost...
//(not unique; also what a fresh install's hostname often is).  strError says why not.
bool fValidServerName(const std::string& strName, std::string& strError) {
    if(strName.empty() || strName.size() > 64) {
        strError = "a server name must be 1 to 64 characters";
        return false;
    }
    if(!std::all_of(strName.begin(), strName.end(), [](unsigned char c) { return std::isalnum(c) || c == '.' || c == '-' || c == '_'; })) {
        strError = "a server name may only contain letters, digits, '.', '-' and '_'";
        return false;
    }
    std::string strLower = strName;
    std::transform(strLower.begin(), strLower.end(), strLower.begin(), [](unsigned char c) { return std::tolower(c); });
    if(strLower.rfind("localhost", 0) == 0) {
        strError = "'" + strName + "' is not unique; each server needs its own name";
        return false;
    }
    return true;
}

//Check the server name at startup.  Returns false (and logs why) if prim_server must not start.
bool fCheckServerName() {
    const std::string& strName = fServerName();
    std::string strError;
    if(!fValidServerName(strName, strError)) {
        if(fServerNameConfigured()) {
            fWriteLog("ERROR: SERVERNAME=" + strName + " in " + g_strDBConfFile + ": " + strError + ".", "/var/log/primal/primal.log");
        } else {
            fWriteLog("ERROR: SERVERNAME is not set in " + g_strDBConfFile + " and this machine's hostname ('" + strName + "') can't be used: " + strError + ".  Set SERVERNAME= there (primal_setup does).", "/var/log/primal/primal.log");
        }
        return false;
    }
    if(fServerNameConfigured()) {
        fWriteLog("This server's name is " + strName + " (SERVERNAME in " + g_strDBConfFile + ").", "/var/log/primal/primal.log");
    } else {
        fWriteLog("This server's name is " + strName + " (from hostname; SERVERNAME is not set in " + g_strDBConfFile + " yet).", "/var/log/primal/primal.log");
    }
    return true;
}

// Centralized DB connection. Loads config (once), inits the handle, enables
// reconnect, and connects with the correct NULL-check ordering. Returns NULL on
// failure (the caller must handle it). strSchema empty => the main DB
// (mainDB.DBNAME); pass e.g. "mirth_primal" for the HL7 database.
MYSQL* connectMainDB(const std::string& strSchema, const std::string& strLogPrefix) {
    ReadDBConfFile();
    MYSQL* conn = mysql_init(NULL);
    if (!conn) {
        fWriteLog(strLogPrefix + "  MySQL Initilization failed.", "/var/log/primal/primal.log");
        return nullptr;
    }
    mysql_options(conn, MYSQL_OPT_RECONNECT, "1");
    //Everything is UTF-8: the tables are utf8mb4 (database step 5) and fReadDcmInfo converts each
    //file's text to UTF-8 before it is recorded.
    mysql_options(conn, MYSQL_SET_CHARSET_NAME, "utf8mb4");
    const std::string strDB = strSchema.empty() ? mainDB.DBNAME : strSchema;
    if (!mysql_real_connect(conn, mainDB.DBHOST.c_str(), mainDB.DBUSER.c_str(),
                            mainDB.DBPASS.c_str(), strDB.c_str(), mainDB.intDBPORT, NULL, 0)) {
        fWriteLog(strLogPrefix + "  MySQL connection failed: " + std::string(mysql_error(conn)),
                  "/var/log/primal/primal.log");
        mysql_close(conn);
        return nullptr;
    }
    return conn;
}

//The local HL7 inbox's database (mirth_primal on this machine's database server; see DataBase).  An HL7
//engine on this machine writes there, so it is never the central primal database's server unless
//HL7DBHOST says so.  Creates the inbox table if it is missing: primal_db upgrade only reaches the primal
//database's server, which may be a central one.  Returns NULL on failure (logged).
MYSQL* connectHL7DB(const std::string& strLogPrefix) {
    ReadDBConfFile();
    MYSQL* conn = mysql_init(NULL);
    if(!conn) {
        fWriteLog(strLogPrefix + "  MySQL Initilization failed.", "/var/log/primal/primal.log");
        return nullptr;
    }
    mysql_options(conn, MYSQL_OPT_RECONNECT, "1");
    mysql_options(conn, MYSQL_SET_CHARSET_NAME, "utf8mb4");
    const std::string& strUser = mainDB.bHL7User ? mainDB.HL7DBUSER : mainDB.DBUSER;
    const std::string& strPass = mainDB.bHL7Pass ? mainDB.HL7DBPASS : mainDB.DBPASS;
    if(!mysql_real_connect(conn, mainDB.HL7DBHOST.c_str(), strUser.c_str(), strPass.c_str(), NULL, mainDB.intHL7DBPORT, NULL, 0)) {
        fWriteLog(strLogPrefix + "  Connecting to the local HL7 inbox (mirth_primal on " + mainDB.HL7DBHOST + ") failed: " + std::string(mysql_error(conn)),
                  "/var/log/primal/primal.log");
        mysql_close(conn);
        return nullptr;
    }
    //primal_db upgrade only reaches the primal database's server, which may be a central one, so the inbox
    //is created here if it is missing (as in database step 7, db/007.sql, and install.sql).
    static const char* pszSetup[] = {
        "CREATE DATABASE IF NOT EXISTS mirth_primal CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;",
        "CREATE TABLE IF NOT EXISTS mirth_primal.hl7_msg (id bigint(10) UNSIGNED UNIQUE not null AUTO_INCREMENT, rec_id bigint(20) UNSIGNED, "
        "tarrive datetime not null default CURRENT_TIMESTAMP, message mediumtext not null, status tinyint(1) not null default 0, servername varchar(64), "
        "tclaimed datetime, tdone datetime, puid varchar(32), error varchar(256), primary key (id), INDEX status (status, rec_id)) "
        "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;",
        "USE mirth_primal;" };
    for(const char* pszSql : pszSetup) {
        if(mysql_query(conn, pszSql) != 0) {
            fWriteLog(strLogPrefix + "  The local HL7 inbox (mirth_primal.hl7_msg on " + mainDB.HL7DBHOST + ") can't be set up: " + std::string(mysql_error(conn)),
                      "/var/log/primal/primal.log");
            mysql_close(conn);
            return nullptr;
        }
    }
    return conn;
}

static std::string fRowStr(MYSQL_ROW row, int intCol);
static std::string fSqlEscape(MYSQL* mconnect, const std::string& strIn);

//---------------------------------------------------------------------------------------------------
//Server registration.  Every PRIMAL server sharing the database has a row in the server table: its
//name (SERVERNAME in primal.db) and the machine it runs on (/etc/machine-id).  The name is how a server
//finds its own work (receivers, receive/process/send rows), so it must be unique and must not change
//while the server is in use; renaming is a deliberate step (prim_server -rename).
//---------------------------------------------------------------------------------------------------

//This machine's unique ID (from systemd's /etc/machine-id, or D-Bus's copy); "" if there is none.
static std::string fMachineId() {
    for(const std::string& strPath : { g_strMachineIdFile, std::string("/var/lib/dbus/machine-id") }) {
        std::ifstream in(strPath);
        std::string strId;
        if(in && std::getline(in, strId)) {
            trim(strId);
            if(!strId.empty()) {
                return strId;
            }
        }
    }
    return "";
}

//Set SERVERNAME=<name> in primal.db: replaces an existing SERVERNAME line, or adds one.  The file is
//rewritten through a temporary file with the same permissions.  Returns false with the reason.
static bool fPinServerName(const std::string& strName, std::string& strError) {
    std::ifstream in(g_strDBConfFile);
    if(!in) {
        strError = "cannot read " + g_strDBConfFile;
        return false;
    }
    std::vector<std::string> vecLines;
    std::string strLine;
    bool bReplaced = false;
    while(std::getline(in, strLine)) {
        std::string strKey = strLine.substr(0, strLine.find('='));
        trim(strKey);
        if(strLine.find('=') != std::string::npos && strKey == "SERVERNAME") {
            if(!bReplaced) {
                vecLines.push_back("SERVERNAME=" + strName);
                bReplaced = true;
            }
            continue;
        }
        vecLines.push_back(strLine);
    }
    in.close();
    if(!bReplaced) {
        vecLines.push_back("");
        vecLines.push_back("#This server's name in the PRIMAL database.  Set once; to change it use prim_server -rename.");
        vecLines.push_back("SERVERNAME=" + strName);
    }
    const std::string strTmp = g_strDBConfFile + ".primaltmp";
    {
        std::ofstream out(strTmp, std::ios::trunc);
        if(!out) {
            strError = "cannot write " + strTmp;
            return false;
        }
        for(const std::string& s : vecLines) {
            out << s << "\n";
        }
        if(!out.good()) {
            strError = "cannot write " + strTmp;
            return false;
        }
    }
    std::error_code ec;
    fs::permissions(strTmp, fs::status(g_strDBConfFile, ec).permissions(), ec);
    fs::rename(strTmp, g_strDBConfFile, ec);
    if(ec) {
        fs::remove(strTmp, ec);
        strError = "cannot replace " + g_strDBConfFile + ": " + ec.message();
        return false;
    }
    mainDB.SERVERNAME = strName;
    return true;
}

//Register this server in the server table, or check its registration.  Returns false (and logs why)
//if prim_server must not start:
//  - the name is registered to another machine (e.g. a cloned VM, or two servers given one name),
//  - this machine is registered under a different name (primal.db was edited; use prim_server -rename),
//  - the server has been retired (active = 0), or the database/table can't be reached.
//First registration of a server: if SERVERNAME isn't set, the name (the hostname) is written into
//primal.db so it can't drift if the hostname changes; and if this is the only server registered,
//receivers still assigned to "localhost" or blank are assigned to it (an existing install upgrading).
bool fRegisterServer() {
    const std::string& strName = fServerName();
    const std::string strMachineId = fMachineId();
    if(strMachineId.empty()) {
        fWriteLog("ERROR: Cannot read this machine's ID (" + g_strMachineIdFile + "); it is needed to register the server.", "/var/log/primal/primal.log");
        return false;
    }
    MYSQL* mconnect = connectMainDB("", "SRV");
    if(!mconnect) {
        return false;
    }
    std::string strHost = exec("hostname");
    trim(strHost);
    const std::string strNameSql = "'" + fSqlEscape(mconnect, strName) + "'";
    const std::string strIdSql = "'" + fSqlEscape(mconnect, strMachineId) + "'";
    bool bOK = true;
    std::string strQuery = "SELECT servername, machine_id, active FROM server WHERE servername=" + strNameSql + " OR machine_id=" + strIdSql + ";";
    if(mysql_query(mconnect, strQuery.c_str()) != 0) {
        if(mysql_errno(mconnect) == 1146) {
            fWriteLog("ERROR: The database has no server table.  Run \"primal_db upgrade\" (it backs up the databases and keeps their rows), then start prim_server again.", "/var/log/primal/primal.log");
        } else {
            fWriteLog("ERROR: Cannot check this server's registration: " + std::string(mysql_error(mconnect)), "/var/log/primal/primal.log");
        }
        mysql_close(mconnect);
        return false;
    }
    bool bRegistered = false;
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(result) {
        MYSQL_ROW row;
        while((row = mysql_fetch_row(result))) {
            const std::string strRowName = fRowStr(row, 0), strRowId = fRowStr(row, 1), strActive = fRowStr(row, 2);
            if(strRowName == strName && strRowId != strMachineId) {
                fWriteLog("ERROR: Server name " + strName + " is already registered to another machine (machine-id " + strRowId + "; this one is " + strMachineId + ").  "
                          "Each server needs its own name: set a different SERVERNAME in " + g_strDBConfFile + ".", "/var/log/primal/primal.log");
                bOK = false;
            } else if(strRowName != strName) {
                fWriteLog("ERROR: This machine is registered as server " + strRowName + ", but its name is now " + strName + ".  A server's name must not change "
                          "while it is in use; to rename it, stop prim_server and run: prim_server -rename " + strRowName + " " + strName, "/var/log/primal/primal.log");
                bOK = false;
            } else if(strActive == "0") {
                fWriteLog("ERROR: Server " + strName + " has been retired (server.active = 0) and will not start.", "/var/log/primal/primal.log");
                bOK = false;
            } else {
                bRegistered = true;
            }
        }
        mysql_free_result(result);
    }
    if(bOK && !bRegistered) {
        strQuery = "INSERT INTO server SET servername=" + strNameSql + ", machine_id=" + strIdSql + ", hostname='" + fSqlEscape(mconnect, strHost) + "', version='"
                 + fSqlEscape(mconnect, strVersionNum) + "', first_seen=NOW(), last_seen=NOW();";
        if(mysql_query(mconnect, strQuery.c_str()) != 0) {
            fWriteLog("ERROR: Cannot register server " + strName + ": " + std::string(mysql_error(mconnect)), "/var/log/primal/primal.log");
            bOK = false;
        } else {
            fWriteLog("Registered this server as " + strName + " (machine-id " + strMachineId + ").", "/var/log/primal/primal.log");
            //An existing single-server install upgrading: its receivers are still "localhost" or blank.
            strQuery = "SELECT COUNT(*) FROM server;";
            if(mysql_query(mconnect, strQuery.c_str()) == 0) {
                MYSQL_RES* resCount = mysql_store_result(mconnect);
                MYSQL_ROW rowCount = resCount ? mysql_fetch_row(resCount) : nullptr;
                const bool bOnlyServer = rowCount && fRowStr(rowCount, 0) == "1";
                if(resCount) {
                    mysql_free_result(resCount);
                }
                if(bOnlyServer) {
                    strQuery = "UPDATE conf_rec SET conf_server=" + strNameSql + " WHERE conf_name NOT LIKE '!%' AND (conf_server IS NULL OR TRIM(conf_server) IN ('', 'localhost'));";
                    if(mysql_query(mconnect, strQuery.c_str()) == 0 && mysql_affected_rows(mconnect) > 0) {
                        fWriteLog("Assigned " + std::to_string(mysql_affected_rows(mconnect)) + " receiver(s) that had Server 'localhost' or blank to " + strName + ".", "/var/log/primal/primal.log");
                    }
                }
            }
        }
    } else if(bOK) {
        strQuery = "UPDATE server SET hostname='" + fSqlEscape(mconnect, strHost) + "', version='" + fSqlEscape(mconnect, strVersionNum) + "', last_seen=NOW() WHERE servername=" + strNameSql + ";";
        mysql_query(mconnect, strQuery.c_str());
    }
    mysql_close(mconnect);
    if(bOK && !fServerNameConfigured()) {
        std::string strError;
        if(fPinServerName(strName, strError)) {
            fWriteLog("Wrote SERVERNAME=" + strName + " into " + g_strDBConfFile + ", so the name stays fixed.", "/var/log/primal/primal.log");
        } else {
            fWriteLog("WARN: Could not write SERVERNAME=" + strName + " into " + g_strDBConfFile + " (" + strError + ").  Set it there yourself, or the name will change if the hostname does.", "/var/log/primal/primal.log");
        }
    }
    return bOK;
}

//Update this server's last_seen in the server table, at most once a minute.  Called from fEndReceive.
void fServerHeartbeat(MYSQL* mconnect) {
    static std::chrono::steady_clock::time_point tpLast;
    auto tpNow = std::chrono::steady_clock::now();
    if(tpLast != std::chrono::steady_clock::time_point() && tpNow - tpLast < std::chrono::seconds(60)) {
        return;
    }
    tpLast = tpNow;
    std::string strQuery = "UPDATE server SET last_seen=NOW() WHERE servername='" + fSqlEscape(mconnect, fServerName()) + "';";
    mysql_query(mconnect, strQuery.c_str());
}

//prim_server -rename <old> <new>: rename this server, deliberately.  Must be run on the server being
//renamed, with prim_server stopped.  In one transaction it renames the server row, the receivers
//assigned to it (conf_rec.conf_server) and the servername on its receive, process, send, image and
//study rows; then it sets SERVERNAME in primal.db.  Returns the exit code (0 = renamed).
int fRenameServer(const std::string& strOld, const std::string& strNew) {
    auto fail = [](const std::string& strMessage) {
        std::cerr << "ERROR: " << strMessage << std::endl;
        fWriteLog("RENAME ERROR: " + strMessage, "/var/log/primal/primal.log");
        return 1;
    };
    std::string strError;
    if(!fValidServerName(strNew, strError)) {
        return fail("New name " + strNew + ": " + strError + ".");
    }
    //prim_server must be stopped: a running one would carry on under the old name.
    std::string strPids;
    fRunCommand({ "/usr/bin/pgrep", "-x", "prim_server" }, strPids);
    std::istringstream issPids(strPids);
    for(std::string strPid; std::getline(issPids, strPid); ) {
        trim(strPid);
        if(!strPid.empty() && atoi(strPid.c_str()) != getpid()) {
            return fail("prim_server is running (PID " + strPid + "); stop it first.");
        }
    }
    const std::string strMachineId = fMachineId();
    MYSQL* mconnect = connectMainDB("", "RENAME");
    if(!mconnect) {
        return fail("cannot connect to the database.");
    }
    const std::string strOldSql = "'" + fSqlEscape(mconnect, strOld) + "'", strNewSql = "'" + fSqlEscape(mconnect, strNew) + "'";
    auto scalar = [&](const std::string& strQuery, std::string& strValue) {
        strValue.clear();
        if(mysql_query(mconnect, strQuery.c_str()) != 0) {
            return false;
        }
        MYSQL_RES* result = mysql_store_result(mconnect);
        MYSQL_ROW row = result ? mysql_fetch_row(result) : nullptr;
        bool bFound = row != nullptr;
        if(row) {
            strValue = fRowStr(row, 0);
        }
        if(result) {
            mysql_free_result(result);
        }
        return bFound;
    };
    std::string strValue;
    if(!scalar("SELECT machine_id FROM server WHERE servername=" + strOldSql + ";", strValue)) {
        mysql_close(mconnect);
        return fail("no server named " + strOld + " is registered.");
    }
    if(strValue != strMachineId) {
        mysql_close(mconnect);
        return fail("server " + strOld + " is registered to another machine; run the rename on that server.");
    }
    if(scalar("SELECT servername FROM server WHERE servername=" + strNewSql + ";", strValue)) {
        mysql_close(mconnect);
        return fail("a server named " + strNew + " is already registered.");
    }
    const std::vector<std::pair<std::string, std::string>> vecUpdates = {
        { "server",   "UPDATE server SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "server_version", "UPDATE server_version SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "receivers", "UPDATE conf_rec SET conf_server=" + strNewSql + " WHERE conf_server=" + strOldSql + ";" },
        { "receive",  "UPDATE receive SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "process",  "UPDATE process SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "send",     "UPDATE send SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "reprocess", "UPDATE reprocess SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "hl7msg",   "UPDATE hl7msg SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "tag_edit", "UPDATE tag_edit SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "image",    "UPDATE image SET servername=" + strNewSql + " WHERE servername=" + strOldSql + ";" },
        { "study",    "UPDATE study SET ServerName=" + strNewSql + " WHERE ServerName=" + strOldSql + ";" } };
    mysql_query(mconnect, "START TRANSACTION;");
    std::string strSummary;
    for(const auto& update : vecUpdates) {
        if(mysql_query(mconnect, update.second.c_str()) != 0) {
            std::string strSqlError = mysql_error(mconnect);
            mysql_query(mconnect, "ROLLBACK;");
            mysql_close(mconnect);
            return fail("renaming " + update.first + " rows failed (" + strSqlError + "); nothing was changed.");
        }
        strSummary += (strSummary.empty() ? "" : ", ") + update.first + " " + std::to_string(mysql_affected_rows(mconnect));
    }
    //primal.db last, before committing: if it can't be written, the database isn't changed either.
    if(!fPinServerName(strNew, strError)) {
        mysql_query(mconnect, "ROLLBACK;");
        mysql_close(mconnect);
        return fail(strError + "; nothing was changed.");
    }
    if(mysql_query(mconnect, "COMMIT;") != 0) {
        std::string strSqlError = mysql_error(mconnect);
        std::string strUndoError;
        fPinServerName(strOld, strUndoError);
        mysql_close(mconnect);
        return fail("commit failed (" + strSqlError + "); nothing was changed.");
    }
    mysql_close(mconnect);
    std::string strMessage = "Renamed server " + strOld + " to " + strNew + " (rows changed: " + strSummary + ") and set SERVERNAME=" + strNew + " in " + g_strDBConfFile + ".";
    std::cout << strMessage << std::endl;
    fWriteLog(strMessage, "/var/log/primal/primal.log");
    return 0;
}

//----- Disk space guard.
//When any disk PRIMAL uses (its receivers' folders, archive folders, the logs, the database) is disk_stop_pct
//full (config, default 95), PRIMAL stops on this server: receivers' listeners are stopped and their folders not
//read, and processing, sending, requests (reprocess, tag edits, restores, key moves) and retention wait.  Only
//the disk watch (fDiskWatch, every 15 seconds) carries on, and everything starts again once every disk is
//below disk_resume_pct (default 90), so it doesn't stop and start on every file.  config disk_override = 1
//(the overview page's "Keep running") lets it carry on regardless, until no disk is at the stop level.  A
//send that waits for room doesn't use up a retry.  Before 95%, retention can remove the oldest sent
//studies early (disk_prune_pct, default 80; fAgePass).  The percentage is the one df shows.  disk_status
//shows the web pages what the watch saw.
static std::atomic<int> g_intDiskStopPct{95};
static std::atomic<int> g_intDiskResumePct{90};
static std::atomic<int> g_intDiskPrunePct{80};  //0: off.  Otherwise retention removes sent studies early (fAgePass).

struct DiskInfo {
    bool bOK = false;
    unsigned long long intDev = 0;
    std::string strMount;
    int intPct = 0;
    unsigned long long intFreeMB = 0;
};
//How full the disk holding strPath is, as df shows it: used / (used + available), rounded up.  A path that
//doesn't exist yet is looked up through its nearest existing parent.  bOK is false if it can't be read.
static DiskInfo fDiskInfo(const std::string& strPath) {
    DiskInfo info;
    if(strPath.empty()) {
        return info;
    }
    fs::path pathAt = fs::path(strPath).lexically_normal();
    struct stat st;
    while(stat(pathAt.c_str(), &st) != 0) {
        if(!pathAt.has_parent_path() || pathAt.parent_path() == pathAt) {
            return info;
        }
        pathAt = pathAt.parent_path();
    }
    struct statvfs vfs;
    if(statvfs(pathAt.c_str(), &vfs) != 0 || vfs.f_blocks == 0) {
        return info;
    }
    const unsigned long long intUsed = static_cast<unsigned long long>(vfs.f_blocks - vfs.f_bfree);
    const unsigned long long intAvail = static_cast<unsigned long long>(vfs.f_bavail);
    if(intUsed + intAvail == 0) {
        return info;
    }
    info.intPct = static_cast<int>((intUsed * 100 + intUsed + intAvail - 1) / (intUsed + intAvail));
    info.intFreeMB = intAvail * static_cast<unsigned long long>(vfs.f_frsize) / (1024ULL * 1024ULL);
    info.intDev = static_cast<unsigned long long>(st.st_dev);
    //Its mount point: the highest folder above it still on the same device.
    fs::path pathMount = pathAt;
    while(pathMount.has_parent_path() && pathMount.parent_path() != pathMount) {
        struct stat stUp;
        if(stat(pathMount.parent_path().c_str(), &stUp) != 0 || stUp.st_dev != st.st_dev) {
            break;
        }
        pathMount = pathMount.parent_path();
    }
    info.strMount = pathMount.string();
    info.bOK = true;
    return info;
}

//What PRIMAL last saw of each disk it uses, by device.
struct DiskState {
    std::string strMount;
    int intPct = 0;
    unsigned long long intFreeMB = 0;
    bool bFull = false;
    std::set<std::string> setUses;                  //What PRIMAL keeps there ("receiver 97 inbound", ...).
    std::map<std::string, time_t> mapWaiting;       //What is waiting for room there, and when it last asked.
};
static std::mutex g_mtxDisk;
static std::map<unsigned long long, DiskState> g_mapDisks;
//config disk_override = 1 (the Server Overview page's "Keep running" button): PRIMAL carries on with a full
//disk.  prim_server sets it back to 0 once no disk is at the stop level, so it never stays on unnoticed.
static std::atomic<bool> g_bDiskOverride{false};

//Whether PRIMAL is stopped: any disk it uses is at the stop level, and there is no override.  pWhy says
//which disk; strWaiting (what is held back) is listed on that disk.  Call with g_mtxDisk held.
static bool fDiskStoppedLocked(std::string* pWhy, const std::string& strWaiting) {
    if(g_bDiskOverride) {
        return false;
    }
    for(auto& disk : g_mapDisks) {
        DiskState& state = disk.second;
        if(!state.bFull) {
            continue;
        }
        if(!strWaiting.empty()) {
            state.mapWaiting[strWaiting] = time(nullptr);
        }
        if(pWhy) {
            *pWhy = "PRIMAL is stopped: the disk " + state.strMount + " is " + std::to_string(state.intPct) + "% full (" + std::to_string(state.intFreeMB)
                    + " MB free), at or above the stop level of " + std::to_string(g_intDiskStopPct.load()) + "%.  It carries on once that disk is below "
                    + std::to_string(g_intDiskResumePct.load()) + "%, or when \"Keep running\" is chosen on the Server Overview page";
        }
        return true;
    }
    return false;
}

//Whether there is room to add data to the disk holding strPath (see "Disk space guard" above).  strUse says
//what PRIMAL keeps there, for the overview page; strWaiting, when there is no room, what is held back.
//pWhy, when given, says why not.  A disk that can't be read counts as having room.
static bool fDiskRoom(const std::string& strPath, const std::string& strUse, std::string* pWhy = nullptr, const std::string& strWaiting = "") {
    const DiskInfo info = fDiskInfo(strPath);
    if(!info.bOK) {
        return true;
    }
    const int intStop = g_intDiskStopPct, intResume = g_intDiskResumePct;
    std::lock_guard<std::mutex> lock(g_mtxDisk);
    DiskState& state = g_mapDisks[info.intDev];
    state.strMount = info.strMount;
    state.intPct = info.intPct;
    state.intFreeMB = info.intFreeMB;
    if(!strUse.empty()) {
        state.setUses.insert(strUse);
    }
    if(state.bFull && info.intPct < intResume) {
        state.bFull = false;
        state.mapWaiting.clear();
        fWriteLog("DISK  " + info.strMount + " is " + std::to_string(info.intPct) + "% full, below the resume level of " + std::to_string(intResume)
                  + "%.", "/var/log/primal/primal.log");
    } else if(!state.bFull && info.intPct >= intStop) {
        state.bFull = true;
        fWriteLog("DISK  ERROR: " + info.strMount + " is " + std::to_string(info.intPct) + "% full (" + std::to_string(info.intFreeMB) + " MB free), at or above the stop level of "
                  + std::to_string(intStop) + "%.", "/var/log/primal/primal.log");
    }
    //Any full disk stops all of PRIMAL on this server (logs may share it), unless overridden.
    return !fDiskStoppedLocked(pWhy, strWaiting);
}

//Whether PRIMAL is stopped for a full disk (without looking at the disks again; the disk watch does that).
static bool fDiskStopped(std::string* pWhy = nullptr, const std::string& strWaiting = "") {
    std::lock_guard<std::mutex> lock(g_mtxDisk);
    return fDiskStoppedLocked(pWhy, strWaiting);
}

//Log a disk wait once while it lasts: the first time strKey waits, and again after it went ahead (fDiskWaitOver).
static std::mutex g_mtxDiskWaitLog;
static std::set<std::string> g_setDiskWaitLogged;
static void fDiskWaitLog(const std::string& strKey, const std::string& strMessage) {
    std::lock_guard<std::mutex> lock(g_mtxDiskWaitLog);
    if(g_setDiskWaitLogged.insert(strKey).second) {
        fWriteLog(strMessage, "/var/log/primal/primal.log");
    }
}
static void fDiskWaitOver(const std::string& strKey) {
    std::lock_guard<std::mutex> lock(g_mtxDiskWaitLog);
    g_setDiskWaitLogged.erase(strKey);
}

//A receiver's DICOM listener (storescp), so it can be stopped while a disk is full and started again.
struct Listener {
    std::string strRecID, strCmd, strPort;
    int intPID = 0;
    bool bPaused = false;
};
static std::mutex g_mtxListeners;                       //Guards g_mapListeners and vecPIDs.
static std::map<std::string, Listener> g_mapListeners;  //By receiver id.

//Start a listener from its command; true if it is running half a second later.  Its PID goes into vecPIDs
//(the listeners fRecShutdown stops).  Call with g_mtxListeners held.
static bool fLaunchListener(Listener& listener) {
    fWriteLog("SRECV  " + listener.strCmd, "/var/log/primal/primal.log");
    std::string strReturn = exec(listener.strCmd.c_str());
    trim(strReturn);
    listener.intPID = atoi(strReturn.c_str());
    if(listener.intPID <= 0) {
        listener.intPID = 0;
        fWriteLog("SRECV  ERROR could not start storescp for receiver " + listener.strRecID + ".", "/var/log/primal/primal.log");
        return false;
    }
    vecPIDs.push_back(listener.intPID);
    //storescp exits at once if it can't start (port in use, bad folder): check it's still running.
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    if(kill(listener.intPID, 0) != 0) {
        fWriteLog("SRECV  ERROR storescp for receiver " + listener.strRecID + " on port " + listener.strPort + " exited at once; see its receive log.", "/var/log/primal/primal.log");
        return false;
    }
    fWriteLog("SRECV  Started storescp for receiver " + listener.strRecID + " on port " + listener.strPort + " with PID " + std::to_string(listener.intPID) + ".",
              "/var/log/primal/primal.log");
    return true;
}

//Stop a listener: SIGTERM, so associations in progress finish (its --fork children carry on to the end of
//theirs), then SIGKILL after 3 seconds if it is still there.  Call with g_mtxListeners held.
static void fStopListener(Listener& listener) {
    if(listener.intPID <= 0) {
        return;
    }
    const pid_t pid = listener.intPID;
    kill(pid, SIGTERM);
    for(int i = 0; i < 30 && kill(pid, 0) == 0; i++) {
        waitpid(pid, nullptr, WNOHANG);
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if(kill(pid, 0) == 0) {
        kill(pid, SIGKILL);
    }
    waitpid(pid, nullptr, WNOHANG);
    vecPIDs.erase(std::remove(vecPIDs.begin(), vecPIDs.end(), listener.intPID), vecPIDs.end());
    listener.intPID = 0;
}

//Whether a receiver's folders (and the database's disk) have room; defined with the disk watch.
static bool fRecHasRoom(MYSQL* mconnect, const std::string& strRecID, bool bInbound, const std::string& strWaiting, std::string& strWhy);
//Read config disk_stop_pct, disk_resume_pct and disk_prune_pct; defined with the disk watch.
static void fDiskConfig(MYSQL* mconnect);

//SQL condition matching this server's receivers in conf_rec: those whose Server (conf_server) is this
//server's name.  In single-server mode (no SERVERNAME in primal.db) receivers left at the default
//"localhost", or blank, are this server's too.
static std::string fThisServerRecCondition(MYSQL* mconnect) {
    std::string strCond = "conf_server = '" + fSqlEscape(mconnect, fServerName()) + "'";
    if(!fServerNameConfigured()) {
        strCond = "(" + strCond + " OR conf_server IS NULL OR TRIM(conf_server) IN ('', 'localhost'))";
    }
    return strCond;
}

static bool fQueryRows(MYSQL* mconnect, const std::string& strQuery, std::vector<std::vector<std::string>>& vecRows);
static void fProcQuery(MYSQL* mconnect, const std::string& strQuery);
static void fLogOnce(const std::string& strKey, const std::string& strMessage);
static std::string fSqlStr(MYSQL* mconnect, const std::string& strIn, std::size_t intMax);
static std::string fScalar(MYSQL* mconnect, const std::string& strSql, bool* bFound = nullptr);
static void fSetStatus(MYSQL* mconnect, const std::string& strPUID, char chStatus, bool bForce = false);
static void fSetMoveError(MYSQL* mconnect, const std::string& strPUID, const std::string& strWhy);
static std::string fNormDir(const std::string& strDir);
//The folders of this server's receivers.  Each receiver needs its receive, processing, outbound, sent and error
//folders, and an Archive destination its archive folder.  prim_server makes a receiver's folders once, when the
//receiver is new (conf_rec.new_dirs).  At no other time: a folder that has gone usually means storage that isn't
//mounted, and making it again would put studies on the wrong disk and hide the ones that are there.
//A receiver whose folders are made: its missing ones (vecMissing, as "receiver 3 (CT): sent folder", folder), and
//every folder needed (setNeeded).  False on an SQL error.
static bool fNeededFolders(MYSQL* mconnect, bool bNew, std::vector<std::pair<std::string, std::string>>& vecMissing, std::set<std::string>& setNeeded) {
    static const std::vector<std::string> vecNames = { "receive", "processing", "outbound", "sent", "error" };
    std::vector<std::vector<std::string>> vecRows, vecArc;
    if(!fQueryRows(mconnect, "SELECT conf_rec_id, conf_name, rec_dir, proc_dir, out_dir, sent_dir, error_dir FROM conf_rec WHERE active = 1 AND rec_type IN ('1', '2')"
                             " AND conf_name NOT LIKE '!%' AND new_dirs = " + std::string(bNew ? "1" : "0") + " AND " + fThisServerRecCondition(mconnect) + ";", vecRows)) {
        return false;
    }
    auto need = [&](const std::string& strWhat, std::string strDir) {
        trim(strDir);
        std::error_code ec;
        if(!strDir.empty() && setNeeded.insert(fNormDir(strDir)).second && !fs::is_directory(strDir, ec)) {
            vecMissing.emplace_back(strWhat, fNormDir(strDir));
        }
    };
    for(const auto& row : vecRows) {
        const std::string strRec = "receiver " + row[0] + " (" + row[1] + ")";
        for(size_t i = 0; i < vecNames.size(); i++) {
            need(strRec + ": " + vecNames[i] + " folder", row[i + 2]);
        }
        if(!fQueryRows(mconnect, "SELECT send_name, send_arc_dir FROM conf_send WHERE active = 1 AND send_type = '4' AND send_name NOT LIKE '!%' AND conf_rec_id = " + row[0] + ";", vecArc)) {
            return false;
        }
        for(const auto& arc : vecArc) {
            need(strRec + ": archive folder of destination " + arc[0], arc[1]);
        }
    }
    return true;
}

//Makes the folders of receivers added since (new_dirs = 1).  Not one that another receiver already needs.
static void fMakeNewFolders(MYSQL* mconnect) {
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT conf_rec_id, conf_name, rec_type, rec_dir, proc_dir, out_dir, sent_dir, error_dir FROM conf_rec WHERE new_dirs = 1 AND conf_name NOT LIKE '!%' AND "
                             + fThisServerRecCondition(mconnect) + ";", vecRows) || vecRows.empty()) {
        return;
    }
    std::vector<std::pair<std::string, std::string>> vecMissing;
    std::set<std::string> setNeeded;
    if(!fNeededFolders(mconnect, false, vecMissing, setNeeded)) {
        return;
    }
    for(const auto& row : vecRows) {
        bool bOK = true;
        for(size_t i = 3; i <= 7 && row[2] != "3"; i++) {
            std::string strDir = row[i];
            trim(strDir);
            std::error_code ec;
            if(strDir.empty() || fs::is_directory(strDir, ec)) {
                continue;
            }
            if(setNeeded.count(fNormDir(strDir))) {
                fLogOnce("newdir:" + row[0] + ":" + strDir, "SRECV  Folder " + strDir + " of new receiver " + row[0] + " (" + row[1] + ") is missing, but another receiver uses it, so it isn't made.");
                bOK = false;
                continue;
            }
            fs::create_directories(strDir, ec);
            if(ec) {
                fLogOnce("newdir:" + row[0] + ":" + strDir, "SRECV  ERROR: Cannot make folder " + strDir + " of new receiver " + row[0] + " (" + row[1] + "): " + ec.message() + ".");
                bOK = false;
            } else {
                fWriteLog("SRECV  Made folder " + strDir + " for new receiver " + row[0] + " (" + row[1] + ").", "/var/log/primal/primal.log");
            }
        }
        if(bOK) {
            fProcQuery(mconnect, "UPDATE conf_rec SET new_dirs = 0 WHERE conf_rec_id = " + row[0] + ";");
        }
    }
}

//At the start: every folder this server's active receivers need must be there, or prim_server doesn't start.  The
//reason goes to primal.log and to Server Overview (server.start_error).  Returns 0, or the exit status: with
//PRIM_EXIT_FOLDERS systemd doesn't start it again (RestartPreventExitStatus in prim_server.service), so that it only
//starts once an administrator says so.
#define PRIM_EXIT_FOLDERS 78
static int fCheckFolders() {
    MYSQL* mconnect = connectMainDB("", "SRV");
    if(!mconnect) {
        return 1;
    }
    std::vector<std::pair<std::string, std::string>> vecMissing;
    std::set<std::string> setNeeded;
    std::string strError;
    bool bOK = fNeededFolders(mconnect, false, vecMissing, setNeeded);
    if(bOK && vecMissing.empty()) {
        fMakeNewFolders(mconnect);
        setNeeded.clear();
        bOK = fNeededFolders(mconnect, true, vecMissing, setNeeded);
    }
    if(!bOK) {
        strError = "The receivers' folders can't be checked.  If PRIMAL was just upgraded, run: primal_db upgrade";
    } else if(!vecMissing.empty()) {
        std::string strMake;
        for(const auto& missing : vecMissing) {
            strError += (strError.empty() ? "Missing: " : "; ") + missing.first + " " + missing.second;
            strMake += " '" + missing.second + "'";
        }
        strError += ".  Mount the storage they are on.  If they were never made, make them: mkdir -p" + strMake + "  Then start PRIMAL.";
    }
    const std::string strWhere = " WHERE servername = '" + fSqlEscape(mconnect, fServerName()) + "'";
    if(strError.empty()) {
        fProcQuery(mconnect, "UPDATE server SET start_error = NULL, start_error_at = NULL" + strWhere + ";");
    } else {
        fWriteLog("ERROR: PRIMAL can't start.  " + strError, "/var/log/primal/primal.log");
        fProcQuery(mconnect, "UPDATE server SET start_error = " + fSqlStr(mconnect, strError, 4000) + ", start_error_at = NOW()" + strWhere + ";");
        std::cerr << "PRIMAL can't start.  " << strError << std::endl;
    }
    mysql_close(mconnect);
    return strError.empty() ? 0 : PRIM_EXIT_FOLDERS;
}

int fStartReceivers() {
    std::string strLogMessage, strQuery, strRecID, strRecNum, strServer, strType, strPort, strDir, strLog, strLL, strAET, strTO, strProcDir, strProcLog, strOutDir, strRecCompLevel, strOutLog, strSentDir;
    std::string strHoldDir, strErrorDir, strDupe, strPassThr, strRetry, strCMD, strStatus, strReturn, strLine;
    int intNumRows;

    MYSQL *mconnect;

    MYSQL_ROW row;
    MYSQL_RES *result;

    mconnect = connectMainDB("", "SRECV");
    if (!mconnect) {
        return -1;
    }

    strLogMessage="Starting the receive process.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    fDiskConfig(mconnect);

    //Start only this server's receivers (see fThisServerRecCondition).  With SERVERNAME set, receivers
    //left at "localhost" or blank belong to no server, so warn about them.
    const std::string strServerMatch = fThisServerRecCondition(mconnect);
    if(fServerNameConfigured()) {
        strQuery = "SELECT conf_rec_id, conf_name FROM conf_rec WHERE active = 1 AND conf_name NOT LIKE '!%' AND (conf_server IS NULL OR TRIM(conf_server) IN ('', 'localhost'));";
        mysql_query(mconnect, strQuery.c_str());
        MYSQL_RES* resUnassigned = mysql_store_result(mconnect);
        if(resUnassigned) {
            MYSQL_ROW rowUnassigned;
            while((rowUnassigned = mysql_fetch_row(resUnassigned))) {
                fWriteLog("SRECV  WARN receiver " + fRowStr(rowUnassigned, 0) + " (" + fRowStr(rowUnassigned, 1) + ") is active but its Server is 'localhost' or blank, so no server starts it.  Set its Server to the name of the server that should run it.", "/var/log/primal/primal.log");
            }
            mysql_free_result(resUnassigned);
        }
    }
    strQuery="SELECT * FROM conf_rec WHERE active = 1 AND conf_name NOT LIKE '!%' AND " + strServerMatch + ";";
    strLogMessage = "SRECV  Starting receivers for server " + fServerName() + ".";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    mysql_query(mconnect, strQuery.c_str());
    if(*mysql_error(mconnect)) {
        strLogMessage="SRECV SQL Error: ";
        strLogMessage+=mysql_error(mconnect);
        strLogMessage+="\nQuery: " + strQuery + "\n";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    }
    result = mysql_store_result(mconnect);
    if(result) {
        intNumRows=mysql_num_rows(result);
        if(intNumRows > 0) {
            while((row = mysql_fetch_row(result))) {
                strRecID = row[0];
                strRecNum = row[1];
                strServer = row[2];
                strType = row[3];
                strPort = row[4];
                strDir = row[5];
                strLog = row[6];
                strLL = row[7];
                if(strLL == "1") {
                    strLL = "fatal";
                } else if(strLL == "2") {
                    strLL = "error";
                } else if(strLL == "3") {
                    strLL = "warn";
                } else if(strLL == "4") {
                    strLL = "info";
                } else if(strLL == "5") {
                    strLL = "debug";
                } else if(strLL == "6") {
                    strLL = "trace";
                } else {
                    strLL = "debug";
                }
                strAET = row[8];
                strTO = row[9];
                strProcDir = row[10];
                strProcLog = row[11];
                strOutDir = row[12];
                strRecCompLevel = row[13];
                strOutLog = row[14];
                strSentDir = row[15];
                strHoldDir = row[16];
                strErrorDir = row[17];
                strDupe = row[18];
                strPassThr = row[19];
                strRetry = row[20];
                strLogMessage = "SRECV  Starting to receive " + strRecNum + " from " + strServer + ".";
                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                //Need to start the receive process.
                if(strType == "1") {
                    //storescp only writes the files, into <rec_dir>/<PUID>/ (-ss names each study folder
                    //<rec_id>_<YYYYMMDD>_<HHMMSSmmm>).  prim_server finds and records them itself
                    //(fIndexReceivers), so there is no per-file hook.  "echo $!" returns storescp's PID.
                    strCMD = g_strDcmtkBin + "/storescp --fork +cl " + strRecCompLevel + " -aet " + strAET + " -tos " + strTO + " -ll " + strLL + " -od " + strDir;
                    strCMD += " -ss " + strRecID + (g_strStorescpCfg.empty() ? std::string(" +xa") : " -xf " + g_strStorescpCfg + " Default") + " -fe \".dcm\" " + strPort + " >> " + strLog + " 2>&1 & echo $!";
                    Listener listener;
                    listener.strRecID = strRecID;
                    listener.strCmd = strCMD;
                    listener.strPort = strPort;
                    //A disk it fills already full: it starts paused, and the disk watch starts it once there is room.
                    std::string strWhy;
                    std::lock_guard<std::mutex> lockListeners(g_mtxListeners);
                    if(!fRecHasRoom(mconnect, strRecID, true, "receiver " + strRecID + " (" + strRecNum + ")", strWhy)) {
                        listener.bPaused = true;
                        fWriteLog("SRECV  Receiver " + strRecID + " not started: " + strWhy + ".", "/var/log/primal/primal.log");
                    } else {
                        fLaunchListener(listener);
                    }
                    g_mapListeners[strRecID] = listener;
                } else if(strType == "2") {
                    //Directory receiver: files are copied into rec_dir (FTP, SCP, SMB...); no listener to
                    //start.  fIndexReceivers picks them up.
                    strLogMessage = "SRECV  Receiver " + strRecID + " is a directory receiver watching " + strDir + ".";
                    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                } else if(strType == "3") {
                    //HL7 receiver: an HL7 engine writes messages to the local mirth_primal.hl7_msg; fHL7Intake reads them.
                    fWriteLog("SRECV  Receiver " + strRecID + " is an HL7 receiver reading mirth_primal.hl7_msg on this machine.", "/var/log/primal/primal.log");
                }
            }
        }
        mysql_free_result(result);
    }

    strLogMessage="SRECV  Finished the receive process.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    mysql_close(mconnect);
    mysql_thread_end();
    return 0;
}

//The storescp processes still receiving a study for this prim_server: the --fork children of its listeners, which
//carry on after their listener has stopped.  They are the storescp processes in prim_server's own control group,
//which is what systemd kills when prim_server exits.
static std::vector<int> fReceivingNow() {
    auto readAll = [](const std::string& strPath) {
        std::ifstream in(strPath);
        return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    };
    std::vector<int> vecFound;
    const std::string strOurs = readAll("/proc/self/cgroup");
    std::error_code ec;
    for(fs::directory_iterator it("/proc", ec), end; !ec && it != end; it.increment(ec)) {
        const std::string strPid = it->path().filename().string();
        if(!std::all_of(strPid.begin(), strPid.end(), [](unsigned char c) { return std::isdigit(c); })) {
            continue;
        }
        const std::string strDir = "/proc/" + strPid;
        if(readAll(strDir + "/comm") != "storescp\n" || readAll(strDir + "/cgroup") != strOurs) {
            continue;
        }
        //Finished ones not collected yet (state Z) don't count.
        const std::string strStat = readAll(strDir + "/stat");
        const std::size_t posEnd = strStat.rfind(')');
        if(posEnd == std::string::npos || posEnd + 2 >= strStat.size() || strStat[posEnd + 2] == 'Z') {
            continue;
        }
        vecFound.push_back(atoi(strPid.c_str()));
    }
    return vecFound;
}

//When prim_server stops: wait for the studies still coming in, so they aren't cut off.  Not for ever: a sender that
//hangs would keep prim_server from stopping, and systemd kills it after TimeoutStopSec (prim_server.service),
//which must be longer than this.
#ifndef PRIM_DRAIN_SECONDS
#define PRIM_DRAIN_SECONDS 600
#endif
static void fWaitForReceives() {
    const auto tpDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(PRIM_DRAIN_SECONDS);
    std::size_t intLast = 0;
    while(true) {
        const std::size_t intNow = fReceivingNow().size();
        if(intNow == 0) {
            if(intLast > 0) {
                fWriteLog("The studies that were coming in have finished.", "/var/log/primal/primal.log");
            }
            return;
        }
        if(std::chrono::steady_clock::now() >= tpDeadline) {
            fWriteLog("WARNING: " + std::to_string(intNow) + " connection(s) are still sending after " + std::to_string(PRIM_DRAIN_SECONDS)
                      + " seconds; stopping without them.  Their studies may be incomplete.", "/var/log/primal/primal.log");
            return;
        }
        if(intNow != intLast) {
            fWriteLog("Waiting for " + std::to_string(intNow) + " connection(s) still sending studies.  No new ones are taken.", "/var/log/primal/primal.log");
            intLast = intNow;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
}

int fRecShutdown() {
    std::string strLogMessage, strCMD;

    strLogMessage="Stopping the receive process.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    //Ask each storescp we started to stop gracefully first (SIGTERM) so it can
    //finish any in-flight association and close files cleanly.  The lock keeps the disk watch from
    //starting a paused one meanwhile.
    std::unique_lock<std::mutex> lockListeners(g_mtxListeners);
    for(auto& listener : g_mapListeners) {
        listener.second.bPaused = false;
    }
    for (auto pid : vecPIDs) {
        strLogMessage = "Sending SIGTERM to storescp process with PID: " + std::to_string(pid);
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        strCMD = "kill -TERM " + std::to_string(pid) + " 2>/dev/null";
        exec(strCMD.c_str());
    }
    //Give them a few seconds to exit, then force-kill any that remain.
    std::this_thread::sleep_for(std::chrono::seconds(3));
    for (auto pid : vecPIDs) {
        //kill -0 tests existence; only SIGKILL if still alive.
        strCMD = "kill -0 " + std::to_string(pid) + " 2>/dev/null && kill -9 " + std::to_string(pid) + " 2>/dev/null";
        strLogMessage = "Ensuring storescp process with PID " + std::to_string(pid) + " is stopped.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        exec(strCMD.c_str());
    }
    lockListeners.unlock();
    fWaitForReceives();
    strLogMessage="Finished stopping the processes.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    return 0;
}

static std::string fSqlEscape(MYSQL* mconnect, const std::string& strIn);
void fIndexReceivers(MYSQL* mconnect);
void fApplyPackageConf(MYSQL* mconnect, const std::string& strPUID, const fs::path& dirPath);
static void fReprocessRequests(MYSQL* mconnect);
static void fMoveRequests(MYSQL* mconnect);
static void fTagEditRequests(MYSQL* mconnect);
static void fRestoreRequests(MYSQL* mconnect);
static void fKeyRequests(MYSQL* mconnect);
static void fHL7Intake(MYSQL* mconnect);
static void fDiskWatch(MYSQL* mconnect);
static void fQueueMail(MYSQL* mconnect, const std::string& strKind, const std::string& strSubject, const std::string& strBody);
static bool fDirRecPaused(const std::string& strRecID);

void fEndReceive() {
    std::string strLogMessage, strQuery, strID, strPUID, strFullPath, strServerName, strRecID, strDateTime, strThisFilename, strTemp3, strRawDCMdump, strSerIUID, strSerDesc, strModality, strSopIUID, strStudyDateTime;
    std::string strQuery2, strRecTimeout, strQuery3, strQuery4, strThisServerName, strProcDir;
    int intNumRows, intRecTimeout;
    std::vector<std::string> filenames;
    struct PatientData pData2;

    MYSQL *mconnect;

    MYSQL_ROW row, row2;
    MYSQL_RES *result, *result2;

    mconnect = connectMainDB("", "RECV");
    if (!mconnect) {
        return;
    }

    strThisServerName = fServerName();

    strLogMessage="Starting the end receive process.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    while(1) {
        //First find and record any files that arrived since the last pass (this creates and counts up
        //the receive rows); then end the receives that have gone quiet.
        fServerHeartbeat(mconnect);
        fDiskWatch(mconnect);
        //A disk at the stop level: nothing else this pass (fDiskWatch starts it all again).
        if(fDiskStopped(nullptr, "receiving (files left where they are), requests")) {
            if(do_shutdown) {
                mysql_thread_end();
                return;
            }
            std::this_thread::sleep_for(std::chrono::seconds(3));
            continue;
        }
        fIndexReceivers(mconnect);
        fReprocessRequests(mconnect);
        fMoveRequests(mconnect);
        fTagEditRequests(mconnect);
        fRestoreRequests(mconnect);
        fKeyRequests(mconnect);
        fHL7Intake(mconnect);

        strQuery = "SELECT id, puid, fullpath, servername, rec_id, tstartrec FROM receive WHERE complete = 0 AND servername = '" + strThisServerName + "';";
        mysql_query(mconnect, strQuery.c_str());
        if(*mysql_error(mconnect)) {
            strLogMessage="RECV  SQL Error: ";
            strLogMessage+=mysql_error(mconnect);
            strLogMessage+="\nQuery: " + strQuery + "\n";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        }
        result = mysql_store_result(mconnect);
        if(result) {
            intNumRows=mysql_num_rows(result);
            if(intNumRows > 0) {
                while((row = mysql_fetch_row(result))) {
                    strID = row[0];
                    strPUID = row[1];
                    strFullPath = row[2];
                    strServerName = row[3];
                    strRecID = row[4];
                    strDateTime = row[5];
                    //Get the timeout.  Clear first so a missing conf_rec row doesn't
                    //reuse the previous study's timeout / proc_dir values.
                    strRecTimeout.clear();
                    strProcDir.clear();
                    strQuery2="SELECT rec_time_out, proc_dir FROM conf_rec WHERE conf_rec_id = \"" + strRecID + "\" limit 1;";
                    mysql_query(mconnect, strQuery2.c_str());
                    if(*mysql_error(mconnect)) {
                        strLogMessage="RECV  SQL Error: ";
                        strLogMessage+=mysql_error(mconnect);
                        strLogMessage+="\nQuery: " + strQuery2 + "\n";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    }
                    result2 = mysql_store_result(mconnect);
                    if(result2) {
                        while((row2 = mysql_fetch_row(result2))) {
                            strRecTimeout = row2[0];
                            strProcDir = row2[1];
                        }
                        mysql_free_result(result2);
                        result2 = NULL;
                    }
                    try {
                        intRecTimeout = stoi(strRecTimeout);
                    } catch (...) {
                        strLogMessage = strPUID + " RECV  Invalid timeout value, using default of 30 seconds.";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        strLogMessage = strPUID + " RECV  Query: " + strQuery2;
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        intRecTimeout = 30;
                    }
                    //Let's see if the directory exists
                    if (!std::filesystem::exists(std::filesystem::path(strFullPath))) {
                        strLogMessage = strPUID + " RECV  Directory does not exist.  Setting receive to complete.";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        strQuery3="UPDATE receive SET complete=1, tendrec=NOW(), rerror=1 WHERE puid = \"" + strPUID + "\";";
                        mysql_query(mconnect, strQuery3.c_str());
                        fSetStatus(mconnect, strPUID, 'm');
                        continue;
                    }
                    //First let's see if the time out has been reached.  Use the
                    //newest mtime among the study's files (not just the directory's
                    //own mtime), so a large final object still being written keeps
                    //the study "active" until it is fully received.
                    auto now = fs::file_time_type::clock::now();
                    std::chrono::seconds duration(intRecTimeout);
                    auto newest = fs::last_write_time(std::filesystem::path(strFullPath));
                    try {
                        for (const auto& entry : fs::directory_iterator(strFullPath)) {
                            if (entry.is_regular_file()) {
                                auto ft = fs::last_write_time(entry);
                                if (ft > newest) newest = ft;
                            }
                        }
                    } catch (const std::exception& e) {
                        strLogMessage = strPUID + " RECV  WARN scanning study directory: " + std::string(e.what());
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    }
                    if ((now - newest) > duration) {
                        strLogMessage = strPUID + " RECV  Ending receive";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        fSetStatus(mconnect, strPUID, 'r');
                        //Move the study into its own subdirectory of the receiver's processing
                        //directory: <proc_dir>/<PUID>.  fProcess looks for it there.
                        bool bMoved = false;
                        if(strProcDir.empty()) {
                            strLogMessage = strPUID + " RECV  Receiver " + strRecID + " has no proc_dir configured.  Cannot move study for processing.";
                            fSetMoveError(mconnect, strPUID, "its receiver has no processing folder");
                            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        } else {
                            fs::path fsRecPath(strFullPath);
                            fs::path fsProcPath = fs::path(strProcDir) / strPUID;
                            fApplyPackageConf(mconnect, strPUID, fsRecPath);
                            try {
                                fs::rename(fsRecPath, fsProcPath);
                                bMoved = true;
                                strLogMessage = strPUID + " RECV  Moved " + fsRecPath.string() + " to " + fsProcPath.string();
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                //Keep image.ilocation pointing at the study's current folder.
                                strQuery3 = "UPDATE image SET ilocation = \"" + fSqlEscape(mconnect, fsProcPath.string()) + "\" WHERE puid = \"" + strPUID
                                          + "\" AND servername = \"" + fSqlEscape(mconnect, strServerName) + "\";";
                                mysql_query(mconnect, strQuery3.c_str());
                                if(*mysql_error(mconnect)) {
                                    strLogMessage = strPUID + " RECV  SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strQuery3 + "\n";
                                    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                }
                            } catch (const std::exception& e) {
                                const auto* pFsError = dynamic_cast<const fs::filesystem_error*>(&e);
                                fSetMoveError(mconnect, strPUID, "Failed to move " + fsRecPath.string() + " to " + fsProcPath.string() + ": "
                                              + (pFsError ? pFsError->code().message() : std::string(e.what())));
                                strLogMessage = strPUID + " RECV  Error moving " + fsRecPath.string() + " to " + fsProcPath.string() + ": " + e.what();
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                            }
                        }
                        //Only queue the study for processing if it is where fProcess will look.
                        if(bMoved) {
                            strQuery3="UPDATE receive SET complete=1, tendrec=NOW() WHERE puid = \"" + strPUID + "\";";
                        } else {
                            strQuery3="UPDATE receive SET complete=1, tendrec=NOW(), rerror=1 WHERE puid = \"" + strPUID + "\";";
                        }
                        mysql_query(mconnect, strQuery3.c_str());
                        if(*mysql_error(mconnect)) {
                            strLogMessage="RECV  SQL Error: ";
                            strLogMessage+=mysql_error(mconnect);
                            strLogMessage+="\nQuery: " + strQuery3 + "\n";
                            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        }
                        if(bMoved) {
                            strQuery4="INSERT INTO process SET puid=\"" + strPUID + "\", servername=\"" + strServerName + "\", tstartproc=NOW(), complete=0;";
                            mysql_query(mconnect, strQuery4.c_str());
                            if(*mysql_error(mconnect)) {
                                strLogMessage="RECV  SQL Error: ";
                                strLogMessage+=mysql_error(mconnect);
                                strLogMessage+="\nQuery: " + strQuery4 + "\n";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                            }
                        }
                    } else {
                        strLogMessage = strPUID + " RECV  Not yet time to end receive.";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    }
                }
            }
            mysql_free_result(result);
            result = NULL;
        }
        if(do_shutdown) {
            mysql_thread_end();
            return;
        }
        std::this_thread::sleep_for(std::chrono::seconds(3));
    }
}

//User-entered rule patterns run through PCRE2, not std::regex.  std::regex can't bound its work:
//nested repeats such as "(a+)+b" backtrack exponentially and hang the thread, and long values
//overflow the stack and segfault.  PCRE2 keeps its backtracking on the heap and stops with an
//error after PRIM_REGEX_MATCH_LIMIT steps, so a bad rule fails instead of hanging or crashing.
const uint32_t PRIM_REGEX_MATCH_LIMIT = 1000000;

class PrimRegexError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

//Compiled PCRE2 pattern.  Throws PrimRegexError for an invalid pattern, or when a match or
//replace hits the match/heap limit.  Not thread-safe: use one instance per thread.
class PrimRegex {
public:
    explicit PrimRegex(const std::string& strPattern) {
        int intErr = 0;
        PCRE2_SIZE errOffset = 0;
        code = pcre2_compile(reinterpret_cast<PCRE2_SPTR>(strPattern.data()), strPattern.size(), 0, &intErr, &errOffset, nullptr);
        if(!code) {
            throw PrimRegexError(fErrorText(intErr) + " at offset " + std::to_string(errOffset));
        }
        mctx = pcre2_match_context_create(nullptr);
        mdata = pcre2_match_data_create_from_pattern(code, nullptr);
        if(!mctx || !mdata) {
            fFree();
            throw PrimRegexError("out of memory");
        }
        pcre2_set_match_limit(mctx, PRIM_REGEX_MATCH_LIMIT);
    }
    ~PrimRegex() { fFree(); }
    PrimRegex(const PrimRegex&) = delete;
    PrimRegex& operator=(const PrimRegex&) = delete;

    //True if the pattern matches anywhere in strSubject; optionally returns the matched text and its offset.
    bool search(const std::string& strSubject, std::string* pstrMatch = nullptr, std::size_t* pPos = nullptr) {
        int rc = pcre2_match(code, reinterpret_cast<PCRE2_SPTR>(strSubject.data()), strSubject.size(), 0, 0, mdata, mctx);
        if(rc == PCRE2_ERROR_NOMATCH) {
            return false;
        }
        if(rc < 0) {
            throw PrimRegexError(fErrorText(rc));
        }
        PCRE2_SIZE* ovector = pcre2_get_ovector_pointer(mdata);
        if(pstrMatch) {
            *pstrMatch = strSubject.substr(ovector[0], ovector[1] - ovector[0]);
        }
        if(pPos) {
            *pPos = ovector[0];
        }
        return true;
    }

    //Replace every match.  In strReplacement, $1 or ${1} inserts a group, $0 the whole match, $$ a literal $.
    std::string replace(const std::string& strSubject, const std::string& strReplacement) {
        PCRE2_SIZE bufLen = strSubject.size() + strReplacement.size() + 64;
        std::string strOut;
        for(int intTry = 0; intTry < 2; intTry++) {
            strOut.resize(bufLen);
            PCRE2_SIZE outLen = bufLen;
            int rc = pcre2_substitute(code, reinterpret_cast<PCRE2_SPTR>(strSubject.data()), strSubject.size(), 0,
                                      PCRE2_SUBSTITUTE_GLOBAL | PCRE2_SUBSTITUTE_OVERFLOW_LENGTH, mdata, mctx,
                                      reinterpret_cast<PCRE2_SPTR>(strReplacement.data()), strReplacement.size(),
                                      reinterpret_cast<PCRE2_UCHAR*>(strOut.data()), &outLen);
            if(rc >= 0) {
                strOut.resize(outLen);
                return strOut;
            }
            if(rc != PCRE2_ERROR_NOMEMORY) {
                throw PrimRegexError(fErrorText(rc));
            }
            bufLen = outLen;  //Buffer too small: outLen now holds the size needed.
        }
        throw PrimRegexError("replacement result did not fit");
    }

private:
    pcre2_code* code = nullptr;
    pcre2_match_context* mctx = nullptr;
    pcre2_match_data* mdata = nullptr;

    void fFree() {
        pcre2_match_data_free(mdata);
        pcre2_match_context_free(mctx);
        pcre2_code_free(code);
        mdata = nullptr;
        mctx = nullptr;
        code = nullptr;
    }
    static std::string fErrorText(int intErr) {
        PCRE2_UCHAR buffer[256];
        int len = pcre2_get_error_message(intErr, buffer, sizeof(buffer));
        if(len < 0) {
            return "PCRE2 error " + std::to_string(intErr);
        }
        return std::string(reinterpret_cast<char*>(buffer), len);
    }
};

//A tag rule's operator (conf_proc.proc_operator) by name.  setup.php has saved it as text (">", "equals",
//"!contains", "All"...), as a number (1-11, its add form before) and install.sql as "="; all are accepted.
//"" if it is not one a tag rule can use (including "script").
static std::string fRuleOperator(std::string strOp) {
    trim(strOp);
    std::transform(strOp.begin(), strOp.end(), strOp.begin(), [](unsigned char c) { return std::tolower(c); });
    static const std::map<std::string, std::string> mapOps = {
        {">", ">"}, {"1", ">"}, {"<", "<"}, {"2", "<"},
        {"equals", "equals"}, {"=", "equals"}, {"3", "equals"}, {"!equals", "!equals"}, {"!=", "!equals"}, {"4", "!equals"},
        {"contains", "contains"}, {"5", "contains"}, {"!contains", "!contains"}, {"6", "!contains"},
        {"regex", "regex"}, {"7", "regex"},
        {"begins", "begins"}, {"9", "begins"}, {"!begins", "!begins"}, {"10", "!begins"},
        {"all", "all"}, {"11", "all"}};
    auto it = mapOps.find(strOp);
    return it == mapOps.end() ? std::string() : it->second;
}

//A whole string as a number, for > and <.
static bool fRuleNumber(const std::string& str, double& dbl) {
    std::string strTrim = str;
    trim(strTrim);
    if(strTrim.empty()) {
        return false;
    }
    char* pEnd = nullptr;
    errno = 0;
    dbl = std::strtod(strTrim.c_str(), &pEnd);
    return errno == 0 && pEnd && *pEnd == '\0';
}

//Does a tag value meet a rule's condition?  strOp is from fRuleOperator; pRegex is the compiled condition,
//needed only for regex.  Only regex treats the condition as a pattern; the others compare it as plain text,
//case-sensitive: equals, !equals, contains, !contains, begins, !begins, all (always true), and > and < (as
//numbers when both are numbers, otherwise as text).  For regex, pstrMatch and pPos get the matched text and
//its offset.  Throws PrimRegexError if a regex fails while matching.
static bool fRuleCondMatch(const std::string& strOp, PrimRegex* pRegex, const std::string& strCond, const std::string& strValue,
                           std::string* pstrMatch = nullptr, std::size_t* pPos = nullptr) {
    if(strOp == "regex") {
        return pRegex && pRegex->search(strValue, pstrMatch, pPos);
    }
    if(strOp == "all") {
        return true;
    }
    if(strOp == "equals" || strOp == "!equals") {
        return (strValue == strCond) == (strOp == "equals");
    }
    if(strOp == "contains" || strOp == "!contains") {
        return (strValue.find(strCond) != std::string::npos) == (strOp == "contains");
    }
    if(strOp == "begins" || strOp == "!begins") {
        return (strValue.compare(0, strCond.size(), strCond) == 0) == (strOp == "begins");
    }
    if(strOp == ">" || strOp == "<") {
        double dblValue = 0, dblCond = 0;
        int intCmp;
        if(fRuleNumber(strValue, dblValue) && fRuleNumber(strCond, dblCond)) {
            intCmp = (dblValue > dblCond) ? 1 : (dblValue < dblCond ? -1 : 0);
        } else {
            intCmp = strValue.compare(strCond);
        }
        return strOp == ">" ? intCmp > 0 : intCmp < 0;
    }
    return false;
}

//The value a Modify rule sets the tag to, once the condition matches: for regex, the tag value with every
//match of the condition replaced by the action value ($1 or ${1} a group, $0 the whole match, $$ a $); for
//the other operators, the action value as it is.  Throws PrimRegexError if the replace fails.
static std::string fRuleNewValue(const std::string& strOp, PrimRegex* pRegex, const std::string& strValue, const std::string& strActionValue) {
    if(strOp == "regex" && pRegex) {
        return pRegex->replace(strValue, strActionValue);
    }
    return strActionValue;
}

//prim_server -testrule: the web page's rule test (setup_test.php).  Tests the operator, condition and action
//value it is given, not the saved rule, so a rule can be tried with changes before they are saved.  It uses
//the same code as a tag rule (fRuleCondMatch, fRuleNewValue).  The values come in the environment, so no
//shell quoting is needed: PRIMAL_TEST_VALUE (the value to test), PRIMAL_TEST_OPERATOR, PRIMAL_TEST_COND
//(the condition) and PRIMAL_TEST_ACTION (the action value).  Prints two lines, "condition<TAB>result" and
//"action<TAB>result": whether the condition matches, and the value a Modify rule would set the tag to.
//Needs no database and writes no log, so the web server can run it.
int fRuleTestValues() {
    auto fEnv = [](const char* pszName) { const char* psz = std::getenv(pszName); return std::string(psz ? psz : ""); };
    auto fOneLine = [](std::string str) { std::replace(str.begin(), str.end(), '\n', ' '); std::replace(str.begin(), str.end(), '\r', ' '); return str; };
    const std::string strValue = fEnv("PRIMAL_TEST_VALUE");
    const std::string strOperator = fEnv("PRIMAL_TEST_OPERATOR");
    const std::string strCond = fEnv("PRIMAL_TEST_COND");
    const std::string strAction = fEnv("PRIMAL_TEST_ACTION");
    const std::string strOp = fRuleOperator(strOperator);
    std::string strCondResult, strActionResult;
    std::unique_ptr<PrimRegex> pPattern;
    if(strOp.empty()) {
        strCondResult = "Operator '" + strOperator + "' can't be used in a tag rule";
        strActionResult = "Not run";
    } else if(strOp == "regex") {
        try {
            pPattern = std::make_unique<PrimRegex>(strCond);
        } catch(const PrimRegexError& e) {
            strCondResult = std::string("Invalid condition regex: ") + e.what();
            strActionResult = "Not run (invalid condition regex)";
        }
    }
    if(!strOp.empty() && (strOp != "regex" || pPattern)) {
        bool bMatch = false;
        try {
            std::string strMatched;
            std::size_t posMatch = 0;
            bMatch = fRuleCondMatch(strOp, pPattern.get(), strCond, strValue, &strMatched, &posMatch);
            if(!bMatch) {
                strCondResult = "No match";
            } else if(strOp == "regex") {
                strCondResult = "Match: " + strMatched + " at: " + std::to_string(posMatch);
            } else {
                strCondResult = "Match";
            }
        } catch(const PrimRegexError& e) {
            strCondResult = std::string("Condition regex failed while matching: ") + e.what();
        }
        if(!bMatch) {
            strActionResult = "No change (the condition does not match)";
        } else {
            try {
                strActionResult = fRuleNewValue(strOp, pPattern.get(), strValue, strAction);
            } catch(const PrimRegexError& e) {
                strActionResult = std::string("Action failed: ") + e.what();
            }
        }
    }
    std::cout << "condition\t" << fOneLine(strCondResult) << "\n" << "action\t" << fOneLine(strActionResult) << std::endl;
    return 0;
}

//Return column intCol of a MySQL row as a string; SQL NULL becomes "".
static std::string fRowStr(MYSQL_ROW row, int intCol) {
    return (row && row[intCol]) ? std::string(row[intCol]) : std::string();
}

//---------------------------------------------------------------------------------------------------
//DICOM files, through DCMTK's programs.  dcmdump reads them (fReadDcmFiles) and dcmodify changes them
//(fDcmModify).  Both take many files at once, so they are always given as many of a study's files as need the
//same thing: starting a program costs far more than the work it does on one file.
//---------------------------------------------------------------------------------------------------

//A tag, (gggg,eeee).
struct TagKey {
    uint16_t intGroup = 0xFFFF, intElement = 0xFFFF;
    constexpr TagKey() = default;
    constexpr TagKey(uint16_t intG, uint16_t intE) : intGroup(intG), intElement(intE) {}
    auto operator<=>(const TagKey&) const = default;
    bool isPrivate() const { return (intGroup & 1) != 0; }
    //"(gggg,eeee)", as DCMTK's programs write it and take it.
    std::string toString() const {
        char buffer[16];
        snprintf(buffer, sizeof(buffer), "(%04x,%04x)", intGroup, intElement);
        return buffer;
    }
};

static constexpr TagKey TAG_SpecificCharacterSet(0x0008, 0x0005);
static constexpr TagKey TAG_ImageType(0x0008, 0x0008);
static constexpr TagKey TAG_SOPClassUID(0x0008, 0x0016);
static constexpr TagKey TAG_SOPInstanceUID(0x0008, 0x0018);
static constexpr TagKey TAG_StudyDate(0x0008, 0x0020);
static constexpr TagKey TAG_SeriesDate(0x0008, 0x0021);
static constexpr TagKey TAG_ContentDate(0x0008, 0x0023);
static constexpr TagKey TAG_StudyTime(0x0008, 0x0030);
static constexpr TagKey TAG_SeriesTime(0x0008, 0x0031);
static constexpr TagKey TAG_ContentTime(0x0008, 0x0033);
static constexpr TagKey TAG_AccessionNumber(0x0008, 0x0050);
static constexpr TagKey TAG_Modality(0x0008, 0x0060);
static constexpr TagKey TAG_ConversionType(0x0008, 0x0064);
static constexpr TagKey TAG_Manufacturer(0x0008, 0x0070);
static constexpr TagKey TAG_InstitutionName(0x0008, 0x0080);
static constexpr TagKey TAG_ReferringPhysicianName(0x0008, 0x0090);
static constexpr TagKey TAG_CodeValue(0x0008, 0x0100);
static constexpr TagKey TAG_CodingSchemeDesignator(0x0008, 0x0102);
static constexpr TagKey TAG_CodeMeaning(0x0008, 0x0104);
static constexpr TagKey TAG_StudyDescription(0x0008, 0x1030);
static constexpr TagKey TAG_SeriesDescription(0x0008, 0x103E);
static constexpr TagKey TAG_ManufacturerModelName(0x0008, 0x1090);
static constexpr TagKey TAG_DerivationDescription(0x0008, 0x2111);
static constexpr TagKey TAG_PatientName(0x0010, 0x0010);
static constexpr TagKey TAG_PatientID(0x0010, 0x0020);
static constexpr TagKey TAG_IssuerOfPatientID(0x0010, 0x0021);
static constexpr TagKey TAG_PatientBirthDate(0x0010, 0x0030);
static constexpr TagKey TAG_PatientSex(0x0010, 0x0040);
static constexpr TagKey TAG_PatientIdentityRemoved(0x0012, 0x0062);
static constexpr TagKey TAG_DeidentificationMethod(0x0012, 0x0063);
static constexpr TagKey TAG_DeidentificationMethodCodeSequence(0x0012, 0x0064);
static constexpr TagKey TAG_DateOfSecondaryCapture(0x0018, 0x1012);
static constexpr TagKey TAG_TimeOfSecondaryCapture(0x0018, 0x1014);
static constexpr TagKey TAG_SecondaryCaptureDeviceManufacturer(0x0018, 0x1016);
static constexpr TagKey TAG_SecondaryCaptureDeviceSoftwareVersions(0x0018, 0x1019);
static constexpr TagKey TAG_StudyInstanceUID(0x0020, 0x000D);
static constexpr TagKey TAG_SeriesInstanceUID(0x0020, 0x000E);
static constexpr TagKey TAG_StudyID(0x0020, 0x0010);
static constexpr TagKey TAG_SeriesNumber(0x0020, 0x0011);
static constexpr TagKey TAG_InstanceNumber(0x0020, 0x0013);
static constexpr TagKey TAG_PatientOrientation(0x0020, 0x0020);
static constexpr TagKey TAG_BurnedInAnnotation(0x0028, 0x0301);
static constexpr TagKey TAG_LongitudinalTemporalInformationModified(0x0028, 0x0303);
static constexpr TagKey TAG_WindowCenter(0x0028, 0x1050);
static constexpr TagKey TAG_WindowWidth(0x0028, 0x1051);
static constexpr TagKey TAG_CompletionFlag(0x0040, 0xA491);
static constexpr TagKey TAG_VerificationFlag(0x0040, 0xA493);
static constexpr TagKey TAG_PixelData(0x7FE0, 0x0010);
static constexpr TagKey TAG_TransferSyntaxUID(0x0002, 0x0010);
static constexpr TagKey TAG_SourceApplicationEntityTitle(0x0002, 0x0016);

//A VR as a number made of its two letters, so it can be used in a switch.
typedef int VRCode;
static constexpr VRCode fVRCode(char chFirst, char chSecond) {
    return (static_cast<unsigned char>(chFirst) << 8) | static_cast<unsigned char>(chSecond);
}
static constexpr VRCode VR_UNKNOWN = 0;
static constexpr VRCode VR_AE = fVRCode('A', 'E');
static constexpr VRCode VR_AS = fVRCode('A', 'S');
static constexpr VRCode VR_AT = fVRCode('A', 'T');
static constexpr VRCode VR_CS = fVRCode('C', 'S');
static constexpr VRCode VR_DA = fVRCode('D', 'A');
static constexpr VRCode VR_DS = fVRCode('D', 'S');
static constexpr VRCode VR_DT = fVRCode('D', 'T');
static constexpr VRCode VR_FD = fVRCode('F', 'D');
static constexpr VRCode VR_FL = fVRCode('F', 'L');
static constexpr VRCode VR_IS = fVRCode('I', 'S');
static constexpr VRCode VR_LO = fVRCode('L', 'O');
static constexpr VRCode VR_LT = fVRCode('L', 'T');
static constexpr VRCode VR_OB = fVRCode('O', 'B');
static constexpr VRCode VR_OD = fVRCode('O', 'D');
static constexpr VRCode VR_OF = fVRCode('O', 'F');
static constexpr VRCode VR_OL = fVRCode('O', 'L');
static constexpr VRCode VR_OV = fVRCode('O', 'V');
static constexpr VRCode VR_OW = fVRCode('O', 'W');
static constexpr VRCode VR_PN = fVRCode('P', 'N');
static constexpr VRCode VR_SH = fVRCode('S', 'H');
static constexpr VRCode VR_SL = fVRCode('S', 'L');
static constexpr VRCode VR_SQ = fVRCode('S', 'Q');
static constexpr VRCode VR_SS = fVRCode('S', 'S');
static constexpr VRCode VR_ST = fVRCode('S', 'T');
static constexpr VRCode VR_SV = fVRCode('S', 'V');
static constexpr VRCode VR_TM = fVRCode('T', 'M');
static constexpr VRCode VR_UC = fVRCode('U', 'C');
static constexpr VRCode VR_UI = fVRCode('U', 'I');
static constexpr VRCode VR_UL = fVRCode('U', 'L');
static constexpr VRCode VR_UN = fVRCode('U', 'N');
static constexpr VRCode VR_UR = fVRCode('U', 'R');
static constexpr VRCode VR_US = fVRCode('U', 'S');
static constexpr VRCode VR_UT = fVRCode('U', 'T');
static constexpr VRCode VR_UV = fVRCode('U', 'V');

static std::string fVRName(VRCode vr) {
    return vr == VR_UNKNOWN ? "??" : std::string{ static_cast<char>(vr >> 8), static_cast<char>(vr & 0xFF) };
}

//Is it one of DICOM's VRs (PS3.5 6.2)?
static bool fIsVR(VRCode vr) {
    static const std::set<VRCode> setVRs = { VR_AE, VR_AS, VR_AT, VR_CS, VR_DA, VR_DS, VR_DT, VR_FD, VR_FL, VR_IS, VR_LO, VR_LT, VR_OB, VR_OD, VR_OF,
        VR_OL, VR_OV, VR_OW, VR_PN, VR_SH, VR_SL, VR_SQ, VR_SS, VR_ST, VR_SV, VR_TM, VR_UC, VR_UI, VR_UL, VR_UN, VR_UR, VR_US, VR_UT, VR_UV };
    return setVRs.count(vr) > 0;
}

//The VRs whose values are bytes, not text or numbers that can be long lists.
static bool fIsOtherVR(VRCode vr) {
    return vr == VR_OB || vr == VR_OW || vr == VR_OD || vr == VR_OF || vr == VR_OL || vr == VR_OV || vr == VR_UN;
}

//One element, as dcmdump gives it.
struct DcmElem {
    TagKey key;
    VRCode vr = VR_UNKNOWN;
    bool bPixels = false;                       //Compressed pixel data.
    bool bNotLoaded = false;                    //A long value dcmdump left out (fReadDcmFiles gets those that matter).
    std::string strValue;                       //Values separated by \; numbers in decimal, OB, OW and UN in hex.
    std::vector<std::vector<DcmElem>> vecItems; //A sequence's items.
};

//One file.
struct DcmDoc {
    bool bOK = false;
    bool bUtf8 = false;             //Its text was converted to UTF-8 (when that was asked for and could be done).
    std::string strError;           //Why it couldn't be read.
    std::string strXfer;            //Its transfer syntax.
    std::vector<DcmElem> vecMeta;   //The meta header.
    std::vector<DcmElem> vecData;   //The data set.
};

//A folder in /tmp for one job's files, removed with everything in it when the job ends.
struct TempFolder {
    fs::path path;
    TempFolder() {
        char szTemp[] = "/tmp/primal_dcm_XXXXXX";
        if(mkdtemp(szTemp) == nullptr) {
            throw std::runtime_error("cannot make a temporary folder: " + std::string(strerror(errno)));
        }
        path = szTemp;
    }
    ~TempFolder() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
    TempFolder(const TempFolder&) = delete;
    TempFolder& operator=(const TempFolder&) = delete;
    //Write a file in it; returns its path.
    std::string write(const std::string& strName, const std::string& strBytes) const {
        const fs::path filePath = path / strName;
        std::ofstream out(filePath, std::ios::binary);
        out.write(strBytes.data(), static_cast<std::streamsize>(strBytes.size()));
        out.close();
        if(!out) {
            throw std::runtime_error("cannot write " + filePath.string());
        }
        return filePath.string();
    }
};

//The path of one of DCMTK's programs.
static std::string fDcmtk(const std::string& strProgram) {
    return g_strDcmtkBin + "/" + strProgram;
}

//Why a DCMTK program failed, from its output: the last line the program itself wrote ("E: dcmdump: ..."), else
//the first error of the library in it, else the first line.  The file's name is left out.
static std::string fDcmtkError(const std::string& strOutput) {
    std::istringstream iss(strOutput);
    std::string strLine, strFirst, strOwn;
    while(std::getline(iss, strLine)) {
        if(strLine.rfind("E: ", 0) != 0 && strLine.rfind("F: ", 0) != 0) {
            continue;
        }
        strLine.erase(0, 3);
        trim(strLine);
        if(strLine.rfind("dcm", 0) == 0 || strLine.rfind("dsr", 0) == 0 || strLine.rfind("dump2dcm", 0) == 0) {
            const std::size_t posColon = strLine.find(": ");
            if(posColon != std::string::npos) {
                strOwn = strLine.substr(posColon + 2);
                strOwn = strOwn.substr(0, strOwn.find(": reading file"));
            }
        }
        if(strFirst.empty()) {
            strFirst = strLine;
        }
    }
    return !strOwn.empty() ? strOwn : !strFirst.empty() ? strFirst : fFirstLine(strOutput);
}

//Text from DCMTK's XML quoting (dcmdump +Qn, dsr2xml): &lt; &amp; &#10; and so on.
static std::string fXmlText(const std::string& strIn) {
    if(strIn.find('&') == std::string::npos) {
        return strIn;
    }
    std::string strOut;
    for(std::size_t i = 0; i < strIn.size(); i++) {
        const std::size_t posEnd = strIn[i] == '&' ? strIn.find(';', i) : std::string::npos;
        if(posEnd == std::string::npos || posEnd - i > 8) {
            strOut += strIn[i];
            continue;
        }
        const std::string strName = strIn.substr(i + 1, posEnd - i - 1);
        if(strName == "lt") {
            strOut += '<';
        } else if(strName == "gt") {
            strOut += '>';
        } else if(strName == "amp") {
            strOut += '&';
        } else if(strName == "quot") {
            strOut += '"';
        } else if(strName == "apos") {
            strOut += '\'';
        } else if(strName.size() > 1 && strName[0] == '#') {
            strOut += static_cast<char>(std::atoi(strName.c_str() + 1));
        } else {
            strOut += strIn[i];
            continue;
        }
        i = posEnd;
    }
    return strOut;
}

//"gggg,eeee" at a place in dcmdump's output.
static bool fTagAt(const std::string& strText, std::size_t pos, TagKey& key) {
    unsigned int intValue[2] = { 0, 0 };
    for(int i = 0; i < 9; i++) {
        const char c = pos + i < strText.size() ? strText[pos + i] : '\0';
        if(i == 4) {
            if(c != ',') {
                return false;
            }
            continue;
        }
        if(!std::isxdigit(static_cast<unsigned char>(c))) {
            return false;
        }
        intValue[i > 4] = intValue[i > 4] * 16 + (std::isdigit(static_cast<unsigned char>(c)) ? c - '0' : std::tolower(c) - 'a' + 10);
    }
    key = TagKey(static_cast<uint16_t>(intValue[0]), static_cast<uint16_t>(intValue[1]));
    return true;
}

//Take apart what dcmdump (with +F +L -Un +Qn, and +p when only some tags are printed) wrote: one DcmDoc per
//"# dcmdump (i/n): name" line.  Elements printed with the path of the sequence they are in are left out: only
//top-level ones are asked for by tag.
static std::vector<DcmDoc> fParseDcmdump(const std::string& strText) {
    std::vector<DcmDoc> vecDocs;
    std::vector<std::vector<DcmElem>*> vecOpen;     //The data set or the items being read, innermost last.
    bool bInPixels = false;
    std::size_t posNext = 0;
    while(posNext < strText.size()) {
        std::size_t posEnd = strText.find('\n', posNext);
        if(posEnd == std::string::npos) {
            posEnd = strText.size();
        }
        std::size_t pos = posNext;
        posNext = posEnd + 1;
        while(pos < posEnd && strText[pos] == ' ') {
            pos++;
        }
        if(posEnd - pos < 9) {
            continue;
        }
        if(strText[pos] == '#') {
            if(strText.compare(pos, 11, "# dcmdump (") == 0) {
                vecDocs.emplace_back();
                vecOpen.assign(1, &vecDocs.back().vecData);
                bInPixels = false;
            } else if(!vecDocs.empty() && vecDocs.back().strXfer.empty() && strText.compare(pos, 23, "# Used TransferSyntax: ") == 0) {
                //For a file with no meta header; replaced by its Transfer Syntax UID if it has one.
                const std::string strName = strText.substr(pos + 23, posEnd - pos - 23);
                vecDocs.back().strXfer = strName.find("Little Endian Implicit") != std::string::npos ? "1.2.840.10008.1.2"
                                       : strName.find("Little Endian Explicit") != std::string::npos ? "1.2.840.10008.1.2.1"
                                       : strName.find("Big Endian Explicit") != std::string::npos ? "1.2.840.10008.1.2.2" : "";
            }
            continue;
        }
        DcmElem elem;
        if(strText[pos] != '(' || vecDocs.empty() || !fTagAt(strText, pos + 1, elem.key) || strText.compare(pos + 10, 2, ") ") != 0) {
            continue;   //Not an element, or one inside a sequence, printed with its path: (gggg,eeee).(gggg,eeee).
        }
        DcmDoc& doc = vecDocs.back();
        if(elem.key.intGroup == 0xFFFE) {
            if(bInPixels) {
                bInPixels = elem.key.intElement != 0xE0DD;
            } else if(elem.key.intElement == 0xE000 && !vecOpen.back()->empty()) {
                DcmElem& sequence = vecOpen.back()->back();
                sequence.vecItems.emplace_back();
                vecOpen.push_back(&sequence.vecItems.back());
            } else if(elem.key.intElement == 0xE00D && vecOpen.size() > 1) {
                vecOpen.pop_back();
            }
            continue;
        }
        if(bInPixels) {
            continue;
        }
        elem.vr = fVRCode(strText[pos + 12], strText[pos + 13]);
        if(!fIsVR(elem.vr)) {
            elem.vr = VR_UN;
        }
        pos += 15;
        if(strText.compare(pos, 14, "(PixelSequence") == 0) {
            elem.bPixels = bInPixels = true;
        } else if(elem.vr != VR_SQ) {
            //The value, then "# length, multiplicity name".
            std::size_t posTail = strText.rfind('#', posEnd);
            if(posTail == std::string::npos || posTail < pos) {
                posTail = posEnd;
            }
            if(strText[pos] == '[') {
                const std::size_t posClose = strText.rfind(']', posTail);
                if(posClose != std::string::npos && posClose > pos) {
                    elem.strValue = fXmlText(strText.substr(pos + 1, posClose - pos - 1));
                }
            } else {
                while(posTail > pos && strText[posTail - 1] == ' ') {
                    posTail--;
                }
                if(strText.compare(pos, 11, "(not loaded") == 0) {
                    elem.bNotLoaded = true;
                } else if(strText.compare(pos, 10, "(no value ") != 0) {
                    elem.strValue = strText.substr(pos, posTail - pos);
                }
            }
        }
        if(elem.key.intGroup == 0x0002) {
            if(elem.key == TAG_TransferSyntaxUID && !elem.strValue.empty()) {
                doc.strXfer = elem.strValue;
            }
            doc.vecMeta.push_back(std::move(elem));
        } else {
            vecOpen.back()->push_back(std::move(elem));
        }
    }
    return vecDocs;
}

//Every element of a data set or item with this tag, at any depth, in order.
static void fFindTag(std::vector<DcmElem>& vecData, const TagKey& key, std::vector<DcmElem*>& vecFound) {
    for(DcmElem& elem : vecData) {
        if(elem.key == key) {
            vecFound.push_back(&elem);
        }
        for(auto& vecItem : elem.vecItems) {
            fFindTag(vecItem, key, vecFound);
        }
    }
}

//The tags whose long values dcmdump left out and are needed: text and numbers, also vrNeeded's, or every one
//(bAll).  Never the pixel data.
static void fFindNotLoaded(const std::vector<DcmElem>& vecData, VRCode vrNeeded, bool bAll, std::set<TagKey>& setFound) {
    for(const DcmElem& elem : vecData) {
        if(elem.bNotLoaded && elem.key.intGroup != TAG_PixelData.intGroup && (bAll || !fIsOtherVR(elem.vr) || elem.vr == vrNeeded)) {
            setFound.insert(elem.key);
        }
        for(const auto& vecItem : elem.vecItems) {
            fFindNotLoaded(vecItem, vrNeeded, bAll, setFound);
        }
    }
}

//fReadDcmFiles for the files from intFrom up to intTo, in one run of dcmdump.
static void fReadDcmBatch(const std::vector<fs::path>& vecFiles, std::size_t intFrom, std::size_t intTo, const std::vector<TagKey>& vecTags, bool bUtf8,
                          VRCode vrNeeded, std::vector<DcmDoc>& vecDocs) {
    //-M: long values (over 16 KB) are not read into memory or printed: without it dcmdump prints all the pixels.
    std::vector<std::string> vecOptions = { "+F", "+L", "-Un", "+Qn" };
    if(bUtf8) {
        vecOptions.push_back("+U8");
    }
    std::vector<std::string> vecArgs = { fDcmtk("dcmdump"), "-q", "-M", "+R", "16" };
    vecArgs.insert(vecArgs.end(), vecOptions.begin(), vecOptions.end());
    if(!vecTags.empty()) {
        vecArgs.push_back("+p");
        for(const TagKey& key : vecTags) {
            vecArgs.push_back("+P");
            vecArgs.push_back(key.toString().substr(1, 9));
        }
        vecArgs.push_back("+P");
        vecArgs.push_back("0002,0010");
    }
    const std::size_t intFixed = vecArgs.size();
    for(std::size_t i = intFrom; i < intTo; i++) {
        vecArgs.push_back(vecFiles[i].string());
    }
    std::string strOutput;
    fRunCommand(vecArgs, strOutput);    //Its exit status only says that some file couldn't be read: see below.
    std::vector<DcmDoc> vecRead = fParseDcmdump(strOutput);
    if(vecRead.size() != intTo - intFrom) {
        //It stopped part way.  Find the file it stops at by halves.
        if(intTo - intFrom > 1) {
            const std::size_t intMiddle = intFrom + (intTo - intFrom) / 2;
            fReadDcmBatch(vecFiles, intFrom, intMiddle, vecTags, bUtf8, vrNeeded, vecDocs);
            fReadDcmBatch(vecFiles, intMiddle, intTo, vecTags, bUtf8, vrNeeded, vecDocs);
        } else {
            vecDocs[intFrom] = DcmDoc();
            vecDocs[intFrom].strError = "cannot read DICOM file: dcmdump failed: " + fFirstLine(strOutput);
        }
        return;
    }
    for(std::size_t i = intFrom; i < intTo; i++) {
        DcmDoc& doc = vecDocs[i];
        doc = std::move(vecRead[i - intFrom]);
        doc.bOK = true;
        doc.bUtf8 = bUtf8;
        const std::string strFile = vecFiles[i].string();
        if(doc.vecData.empty() && doc.vecMeta.empty()) {
            //Nothing printed: it can't be read, its text can't be converted, or it has none of the tags.
            std::vector<std::string> vecOne(vecArgs.begin(), vecArgs.begin() + static_cast<std::ptrdiff_t>(intFixed));
            vecOne.erase(vecOne.begin() + 1);       //Without -q, so it says why.
            vecOne.push_back(strFile);
            if(fRunCommand(vecOne, strOutput) != 0) {
                if(bUtf8) {
                    fReadDcmBatch(vecFiles, i, i + 1, vecTags, false, vrNeeded, vecDocs);   //As it is, then.
                } else {
                    doc.bOK = false;
                    doc.strError = "cannot read DICOM file: " + fDcmtkError(strOutput);
                }
                continue;
            }
        }
        if(doc.strXfer.empty()) {
            //No meta header (a bare data set), and only some tags were printed: ask what it was read as.
            fRunCommand({ fDcmtk("dcmdump"), "-q", "-M", "+F", strFile }, strOutput);
            const std::vector<DcmDoc> vecOne = fParseDcmdump(strOutput);
            if(!vecOne.empty()) {
                doc.strXfer = vecOne[0].strXfer;
            }
        }
        std::set<TagKey> setNotLoaded;
        fFindNotLoaded(doc.vecData, vrNeeded, !vecTags.empty(), setNotLoaded);
        for(const TagKey& key : setNotLoaded) {
            std::vector<std::string> vecOne = { fDcmtk("dcmdump"), "-q", "+M" };
            vecOne.insert(vecOne.end(), vecOptions.begin(), vecOptions.end());
            if(!vecTags.empty()) {
                vecOne.push_back("+p");
            }
            vecOne.insert(vecOne.end(), { "+P", key.toString().substr(1, 9), strFile });
            fRunCommand(vecOne, strOutput);
            std::vector<DcmDoc> vecLong = fParseDcmdump(strOutput);
            std::vector<DcmElem*> vecTo, vecFrom;
            fFindTag(doc.vecData, key, vecTo);
            if(!vecLong.empty()) {
                fFindTag(vecLong[0].vecData, key, vecFrom);
            }
            if(vecTo.size() != vecFrom.size()) {
                doc.bOK = false;
                doc.strError = "cannot read the whole value of " + key.toString();
                break;
            }
            for(std::size_t n = 0; n < vecTo.size(); n++) {
                if(vecTo[n]->bNotLoaded) {
                    vecTo[n]->strValue = std::move(vecFrom[n]->strValue);
                    vecTo[n]->bNotLoaded = false;
                }
            }
        }
    }
}

//Read DICOM files with dcmdump, many at a time.  Returns one DcmDoc per file, in the same order; one that can't
//be read has bOK false and strError.  Files without a meta header (a bare data set) are accepted too.
//vecTags: only these top-level elements (much quicker); empty for everything.  bUtf8: convert the text from the
//file's Specific Character Set to UTF-8 (a file it can't be done for is read as it is, with DcmDoc's bUtf8
//false).  Long values of the VRs that hold bytes are left out (bNotLoaded) unless they are vrNeeded's or asked
//for by tag; pixel data always is.
static std::vector<DcmDoc> fReadDcmFiles(const std::vector<fs::path>& vecFiles, const std::vector<TagKey>& vecTags = {}, bool bUtf8 = false,
                                         VRCode vrNeeded = VR_UNKNOWN) {
    std::vector<DcmDoc> vecDocs(vecFiles.size());
    const std::size_t intBatch = 500;
    for(std::size_t i = 0; i < vecFiles.size(); i += intBatch) {
        fReadDcmBatch(vecFiles, i, std::min(i + intBatch, vecFiles.size()), vecTags, bUtf8, vrNeeded, vecDocs);
    }
    return vecDocs;
}

static const DcmElem* fFindElem(const std::vector<DcmElem>& vecData, const TagKey& key) {
    for(const DcmElem& elem : vecData) {
        if(elem.key == key) {
            return &elem;
        }
    }
    return nullptr;
}

//Value of an element of a data set, an item or the meta header (elements nested inside its sequences are not
//searched).  Multiple values are joined with \, numbers are given in decimal and UIDs as numbers; an element
//that is present but empty gives "".  Returns false if it isn't there.
static bool fGetDcmValue(const std::vector<DcmElem>& vecData, const TagKey& key, std::string& strValue) {
    const DcmElem* pElem = fFindElem(vecData, key);
    strValue = pElem ? pElem->strValue : std::string();
    return pElem != nullptr;
}

//A change to a file: dcmodify's options (-le: sequences of undefined length, as DICOM senders mostly write them; -nrc: private elements
//without a private creator too; +te: explicit VR), the operations ({"-i", "(gggg,eeee)=value"}), and lines for
//its data dictionary, which give an element a VR other than its own (fDictLine).
struct DcmChange {
    fs::path filePath;
    std::vector<std::string> vecOptions;
    std::vector<std::pair<std::string, std::string>> vecOps;
    std::set<std::string> setDict;
    fs::path tmpPath;           //The changed copy (fChangeCopies).
    std::string strError;       //Why it couldn't be made.
};

//A data dictionary line for a tag.  With a private creator it is for that creator's element, which would
//otherwise keep the VR DCMTK's own dictionary has for it.
static std::string fDictLine(const TagKey& key, VRCode vr, const std::string& strCreator = "") {
    std::string strTag = key.toString();
    if(!strCreator.empty()) {
        char buffer[16];
        snprintf(buffer, sizeof(buffer), "(%04x,\"", key.intGroup);
        strTag = buffer + strCreator;
        snprintf(buffer, sizeof(buffer), "\",%02x)", key.intElement & 0xFF);
        strTag += buffer;
    }
    return strTag + "\t" + fVRName(vr) + "\tPrimal\t1\tPrimal\n";
}

//Add the dictionary lines for an element of an item: for its tag, and for its private creator's if it has one.
static void fAddDictLines(const std::vector<DcmElem>& vecItem, const TagKey& key, VRCode vr, std::set<std::string>& setDict) {
    setDict.insert(fDictLine(key, vr));
    std::string strCreator;
    if(key.isPrivate() && key.intElement >= 0x1000 && fGetDcmValue(vecItem, TagKey(key.intGroup, key.intElement >> 8), strCreator)
       && !strCreator.empty() && strCreator.find_first_of("\"\t\r\n") == std::string::npos) {
        setDict.insert(fDictLine(key, vr, strCreator));
    }
}

//Run dcmodify on files: the same operations on each of them.  Values too long for a command line go through a
//file.  Returns false with the reason if any of it failed (dcmodify leaves a file it can't change as it was).
//strOutput: everything it printed.
static bool fDcmModify(const std::vector<std::string>& vecFiles, const std::vector<std::string>& vecOptions,
                       const std::vector<std::pair<std::string, std::string>>& vecOps, const std::set<std::string>& setDict,
                       const TempFolder& temp, std::string& strOutput, std::string& strWhy) {
    strOutput.clear();
    std::vector<std::string> vecEnv;
    if(!setDict.empty()) {
        if(g_strDcmtkDict.empty()) {
            strWhy = "DCMTK's data dictionary files weren't found, so an element's VR can't be changed";
            return false;
        }
        std::string strLines;
        for(const std::string& strLine : setDict) {
            strLines += strLine;
        }
        vecEnv.push_back("DCMDICTPATH=" + g_strDcmtkDict + ":" + temp.write("primal.dic", strLines));
    }
    //Linux takes 128 KB in one argument and 2 MB in all.
    const std::size_t intMaxValue = 100000, intMaxOps = 500000, intMaxFiles = 500;
    for(std::size_t intOp = 0; intOp < vecOps.size(); ) {
        std::vector<std::string> vecArgs = { fDcmtk("dcmodify"), "-nb" };
        vecArgs.insert(vecArgs.end(), vecOptions.begin(), vecOptions.end());
        std::size_t intBytes = 0;
        for(int intLong = 0; intOp < vecOps.size() && intBytes < intMaxOps; intOp++) {
            std::string strOp = vecOps[intOp].first, strArg = vecOps[intOp].second;
            if(strArg.size() > intMaxValue) {
                const std::size_t posEq = strArg.find('=');
                std::string strValue = strArg.substr(posEq + 1);
                if(strValue.size() % 2) {
                    strValue += ' ';
                }
                strArg = strArg.substr(0, posEq + 1) + temp.write("long" + std::to_string(intLong++), strValue);
                strOp += "f";       //-if, -mf: the value from a file.
            }
            intBytes += strArg.size() + 16;     //The argument, its pointer and the option's.
            vecArgs.push_back(strOp);
            vecArgs.push_back(strArg);
        }
        for(std::size_t i = 0; i < vecFiles.size(); i += intMaxFiles) {
            std::vector<std::string> vecRun = vecArgs;
            vecRun.insert(vecRun.end(), vecFiles.begin() + static_cast<std::ptrdiff_t>(i),
                          vecFiles.begin() + static_cast<std::ptrdiff_t>(std::min(i + intMaxFiles, vecFiles.size())));
            std::string strOne;
            const int intExit = fRunCommand(vecRun, strOne, 0, "", vecEnv);
            strOutput += strOne;
            if(intExit != 0) {
                strWhy = "dcmodify failed (exit " + std::to_string(intExit) + "): " + fDcmtkError(strOne);
                return false;
            }
        }
    }
    return true;
}

//Make a changed copy of each file beside it (<name>.primaltmp), the files with the same change together.  The
//files themselves aren't touched: fSwapIn puts a copy in its file's place.  A copy that can't be made is
//removed, and that change's strError says why.
static void fChangeCopies(std::vector<DcmChange>& vecChanges, const TempFolder& temp) {
    std::map<std::tuple<std::vector<std::string>, std::vector<std::pair<std::string, std::string>>, std::set<std::string>>, std::vector<DcmChange*>> mapGroups;
    for(DcmChange& change : vecChanges) {
        change.tmpPath = change.filePath.string() + ".primaltmp";
        mapGroups[{ change.vecOptions, change.vecOps, change.setDict }].push_back(&change);
    }
    auto run = [&](const std::vector<DcmChange*>& vecGroup, std::string& strWhy) {
        std::vector<std::string> vecPaths;
        for(const DcmChange* pChange : vecGroup) {
            std::error_code ec;
            fs::copy_file(pChange->filePath, pChange->tmpPath, fs::copy_options::overwrite_existing, ec);
            if(ec) {
                strWhy = "cannot copy the file: " + ec.message();
                return false;
            }
            vecPaths.push_back(pChange->tmpPath.string());
        }
        std::string strOutput;
        return fDcmModify(vecPaths, vecGroup[0]->vecOptions, vecGroup[0]->vecOps, vecGroup[0]->setDict, temp, strOutput, strWhy);
    };
    for(auto& group : mapGroups) {
        std::string strWhy;
        if(run(group.second, strWhy)) {
            continue;
        }
        //One at a time, to find which.
        for(DcmChange* pChange : group.second) {
            strWhy.clear();
            if(!run({ pChange }, strWhy)) {
                pChange->strError = strWhy;
                std::error_code ec;
                fs::remove(pChange->tmpPath, ec);
            }
        }
    }
}

//Put a changed copy in its file's place.
static bool fSwapIn(DcmChange& change) {
    std::error_code ec;
    fs::rename(change.tmpPath, change.filePath, ec);
    if(ec) {
        change.strError = "cannot replace the file: " + ec.message();
        fs::remove(change.tmpPath, ec);
        return false;
    }
    return true;
}

//The VR DCMTK's data dictionary gives a standard tag, or VR_UN if it doesn't know it.  dcmodify is asked: it adds
//the tag, empty, to a small file, and dcmdump shows what it became.
static VRCode fLookupVR(const TagKey& key) {
    static std::mutex mtxVRs;
    static std::map<TagKey, VRCode> mapVRs;
    std::lock_guard<std::mutex> lock(mtxVRs);
    auto it = mapVRs.find(key);
    if(it != mapVRs.end()) {
        return it->second;
    }
    TempFolder temp;
    const std::string strFile = (temp.path / "vr.dcm").string();
    std::string strOutput;
    if(fRunCommand({ fDcmtk("dump2dcm"), "-q", temp.write("vr.dump", "(0008,0016) UI [1.2.840.10008.5.1.4.1.1.7]\n"), strFile }, strOutput) != 0) {
        throw std::runtime_error("dump2dcm failed: " + fDcmtkError(strOutput));
    }
    fRunCommand({ fDcmtk("dcmodify"), "-q", "-nb", "-i", key.toString() + "=", strFile }, strOutput);
    const std::vector<DcmDoc> vecDocs = fReadDcmFiles({ strFile });
    if(!vecDocs[0].bOK) {
        throw std::runtime_error(vecDocs[0].strError);
    }
    const DcmElem* pElem = fFindElem(vecDocs[0].vecData, key);
    return mapVRs[key] = pElem ? pElem->vr : VR_UN;
}

bool fParseTagKey(const std::string& strTag, TagKey& tagKey);

//One processing rule from conf_proc, prepared once per study before the files are looped over.
//An HL7 rule's field reference (the rule's Tag): SEG-F[.C[.S]] in the usual notation, e.g. MSH-9, ORC-1,
//PID-3.1, OBR-4.2 or PID-5.1.1; SEG alone for the whole segment; MSG for the whole message.
struct Hl7Ref {
    bool bWholeMsg = false;
    std::string strSeg;     //Three letters or digits, e.g. OBR.
    int intField = 0;       //0: the whole segment.
    int intComp = 0;        //0: the whole field repetition, as written.
    int intSub = 0;         //0: the whole component.
};

//Parse a field reference (any case, spaces around ignored).  False if it isn't one.
static bool fParseHl7Ref(std::string strRef, Hl7Ref& ref) {
    ref = Hl7Ref();
    trim(strRef);
    std::transform(strRef.begin(), strRef.end(), strRef.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    if(strRef == "MSG") {
        ref.bWholeMsg = true;
        return true;
    }
    if(strRef.size() < 3 || !std::isupper(static_cast<unsigned char>(strRef[0]))
       || !std::isalnum(static_cast<unsigned char>(strRef[1])) || !std::isalnum(static_cast<unsigned char>(strRef[2]))) {
        return false;
    }
    ref.strSeg = strRef.substr(0, 3);
    if(strRef.size() == 3) {
        return true;
    }
    if(strRef[3] != '-') {
        return false;
    }
    int* pParts[3] = { &ref.intField, &ref.intComp, &ref.intSub };
    std::size_t intPos = 4;
    for(int i = 0; i < 3; i++) {
        std::size_t intEnd = intPos;
        while(intEnd < strRef.size() && std::isdigit(static_cast<unsigned char>(strRef[intEnd]))) {
            intEnd++;
        }
        if(intEnd == intPos || intEnd - intPos > 3) {
            return false;
        }
        *pParts[i] = std::stoi(strRef.substr(intPos, intEnd - intPos));
        if(*pParts[i] < 1) {
            return false;
        }
        if(intEnd == strRef.size()) {
            return true;
        }
        if(strRef[intEnd] != '.' || i == 2) {
            return false;
        }
        intPos = intEnd + 1;
    }
    return false;
}

struct ProcRule {
    int intId = 0;
    std::string strName, strType, strTag, strOperator, strCond, strAction, strActionValue;
    int intOrder = 0;
    int intDest = 0;
    bool bGlobal = false;                   //Belongs to the !Global! receiver.
    TagKey tagKey;                       //Tag rules: the tag, parsed from strTag.
    std::string strOp;                      //Tag rules: the operator by name (fRuleOperator).
    std::unique_ptr<PrimRegex> pRegexCond;  //Tag rules with the regex operator: the compiled condition.
    VRCode vrFrom = VR_UNKNOWN;           //VR rules: the VR to look for (the rule's Tag).
    VRCode vrTo = VR_UNKNOWN;             //VR rules with Modify: the VR to change it to (the Action Value).
    Hl7Ref hl7Ref;                          //HL7 rules: the field reference, parsed from strTag.
    bool bUsable = true;                    //False if the rule can't run (no tag, bad regex); logged once.
};

static VRCode fParseVR(std::string strVR);                                         //VR rules, below.
static bool fVRChangeAllowed(VRCode vrFrom, VRCode vrTo, std::string& strWhy);

//Load the active rules for a receiver, plus the active !Global! rules, in the order they run:
//global rules first, then the receiver's own, each by proc_order.  Tag rules get their tag key and
//condition regex prepared here, so a bad rule is reported once per study instead of once per file.
std::vector<ProcRule> fLoadRules(MYSQL* mconnect, const std::string& strRecID, const std::string& strPUID) {
    std::vector<ProcRule> vecRules;
    std::string strLogMessage;
    std::string strQuery = "SELECT p.conf_proc_id, p.proc_name, p.proc_type, p.proc_tag, p.proc_operator, p.proc_cond, "
                           "p.proc_action, p.proc_action_value, p.proc_order, p.proc_dest, (r.conf_name = '!Global!') "
                           "FROM conf_proc p JOIN conf_rec r ON r.conf_rec_id = p.conf_rec_id "
                           "WHERE p.active = 1 AND (p.conf_rec_id = " + strRecID + " OR r.conf_name = '!Global!') "
                           "ORDER BY (r.conf_name = '!Global!') DESC, p.proc_order, p.conf_proc_id;";
    mysql_query(mconnect, strQuery.c_str());
    if(*mysql_error(mconnect)) {
        strLogMessage = strPUID + " PROC SQL Error: ";
        strLogMessage += mysql_error(mconnect);
        strLogMessage += "\nQuery: " + strQuery + "\n";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return vecRules;
    }
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(!result) {
        return vecRules;
    }
    MYSQL_ROW row;
    while((row = mysql_fetch_row(result))) {
        ProcRule rule;
        try {
            rule.intId = std::stoi(fRowStr(row, 0));
            rule.intOrder = std::stoi(fRowStr(row, 8));
            rule.intDest = fRowStr(row, 9).empty() ? 0 : std::stoi(fRowStr(row, 9));
        } catch(const std::exception&) {
            strLogMessage = strPUID + " PROC rule id '" + fRowStr(row, 0) + "' has a non-numeric id, order or destination.  Skipping rule.";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
            continue;
        }
        rule.strName = fRowStr(row, 1);
        rule.strType = fRowStr(row, 2);
        rule.strTag = fRowStr(row, 3);
        rule.strOperator = fRowStr(row, 4);
        rule.strCond = fRowStr(row, 5);
        rule.strAction = fRowStr(row, 6);
        rule.strActionValue = fRowStr(row, 7);
        rule.bGlobal = (fRowStr(row, 10) == "1");

        if(rule.strType == "tag") {
            trim(rule.strTag);
            if(rule.strTag.empty() || rule.strTag == "null") {
                strLogMessage = strPUID + " PROC " + rule.strName + " does not have a tag specified.  Skipping rule.";
                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if(!fParseTagKey(rule.strTag, rule.tagKey)) {
                strLogMessage = strPUID + " PROC " + rule.strName + " has tag '" + rule.strTag + "', which is not in the form gggg,eeee.  Skipping rule.";
                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if((rule.strOp = fRuleOperator(rule.strOperator)).empty()) {
                strLogMessage = strPUID + " PROC " + rule.strName + " has the operator '" + rule.strOperator + "', which a tag rule can't use.  Skipping rule.";
                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if(rule.strOp == "regex") {
                //Only the regex operator makes the condition a pattern.  An invalid pattern throws
                //PrimRegexError; uncaught, that would end the server.
                try {
                    rule.pRegexCond = std::make_unique<PrimRegex>(rule.strCond);
                } catch(const PrimRegexError& e) {
                    strLogMessage = strPUID + " PROC " + rule.strName + " has an invalid condition regex '" + rule.strCond + "': " + e.what() + ".  Skipping rule.";
                    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    rule.bUsable = false;
                }
            }
        }
        if(rule.strType == "hl7") {
            //HL7 rules run on HL7 receivers' messages (fHL7Intake): the Tag is a field reference.
            if(!fParseHl7Ref(rule.strTag, rule.hl7Ref)) {
                fWriteLog(strPUID + " PROC " + rule.strName + " has HL7 field '" + rule.strTag + "', which isn't a field reference such as ORC-1, PID-3.1 or MSG.  Skipping rule.",
                          "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if((rule.strOp = fRuleOperator(rule.strOperator)).empty()) {
                fWriteLog(strPUID + " PROC " + rule.strName + " has the operator '" + rule.strOperator + "', which an HL7 rule can't use.  Skipping rule.", "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if(rule.strOp == "regex") {
                try {
                    rule.pRegexCond = std::make_unique<PrimRegex>(rule.strCond);
                } catch(const PrimRegexError& e) {
                    fWriteLog(strPUID + " PROC " + rule.strName + " has an invalid condition regex '" + rule.strCond + "': " + e.what() + ".  Skipping rule.",
                              "/var/log/primal/primal.log");
                    rule.bUsable = false;
                }
            }
        }
        if(rule.strType == "vr") {
            std::string strWhy;
            if((rule.vrFrom = fParseVR(rule.strTag)) == VR_UNKNOWN) {
                fWriteLog(strPUID + " PROC " + rule.strName + " has VR '" + rule.strTag + "', which isn't a DICOM VR.  Skipping rule.", "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if(rule.strAction == "7" && (rule.vrTo = fParseVR(rule.strActionValue)) == VR_UNKNOWN) {
                fWriteLog(strPUID + " PROC " + rule.strName + " has Action Value '" + rule.strActionValue + "', which isn't a DICOM VR.  Skipping rule.", "/var/log/primal/primal.log");
                rule.bUsable = false;
            } else if(rule.strAction == "7" && !fVRChangeAllowed(rule.vrFrom, rule.vrTo, strWhy)) {
                fWriteLog(strPUID + " PROC " + rule.strName + " can't change " + rule.strTag + " to " + rule.strActionValue + ": " + strWhy + ".  Skipping rule.",
                          "/var/log/primal/primal.log");
                rule.bUsable = false;
            }
        }
        vecRules.push_back(std::move(rule));
    }
    mysql_free_result(result);
    return vecRules;
}

//Parse a rule's tag, "gggg,eeee" (hex, either case, brackets and spaces allowed).  Returns false if
//it isn't one.
bool fParseTagKey(const std::string& strTag, TagKey& tagKey) {
    std::string strHex;
    for(char c : strTag) {
        if(!std::isspace(static_cast<unsigned char>(c)) && c != '(' && c != ')') {
            strHex += c;
        }
    }
    std::size_t posComma = strHex.find(',');
    if(posComma != 4 || strHex.size() != 9) {
        return false;
    }
    auto isHex4 = [](const std::string& s) { return std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isxdigit(c); }); };
    std::string strGroup = strHex.substr(0, 4), strElement = strHex.substr(5, 4);
    if(!isHex4(strGroup) || !isHex4(strElement)) {
        return false;
    }
    tagKey = TagKey(static_cast<uint16_t>(std::stoul(strGroup, nullptr, 16)), static_cast<uint16_t>(std::stoul(strElement, nullptr, 16)));
    return true;
}

//---------------------------------------------------------------------------------------------------
//SR->SC (rule action 8): a structured report (e.g. a radiation dose report) made into Secondary
//Capture images, so it shows with the rest of the study in a PACS viewer.  The report is laid out as
//text (a header with the patient and study, then every content item in its tree order, indented by
//level), drawn by Ghostscript (/usr/bin/gs) one page at a time, and each page is saved in the study
//folder as <SR file name without .dcm>.srimg<N>.dcm: a new series in the same study, modality SC, described
//as the rule's Action Value, or as the report's title when the Action Value is empty.
//The SR itself is left as it is.  If page 1 is already there (the rules ran before), nothing is made.
//---------------------------------------------------------------------------------------------------

//Random numbers from the system (getrandom on Linux), so the random values can't be worked out.
static uint32_t fRand() {
    thread_local std::random_device rd;
    return static_cast<uint32_t>(rd());
}

//A new UID: 2.25 and 128 random bits as a decimal number (ISO/IEC 9834-8, as DICOM PS3.5 B.2 allows).
static std::string fNewUID() {
    uint32_t w[4] = { fRand(), fRand(), fRand(), fRand() };   //w[0] is the most significant.
    std::string strDigits;
    bool bZero = false;
    while(!bZero) {
        uint64_t intRem = 0;
        bZero = true;
        for(uint32_t& x : w) {
            const uint64_t intCur = (intRem << 32) | x;
            x = static_cast<uint32_t>(intCur / 10);
            intRem = intCur % 10;
            bZero = bZero && x == 0;
        }
        strDigits.insert(strDigits.begin(), static_cast<char>('0' + intRem));
    }
    return "2.25." + strDigits;
}

#ifndef PRIM_GS
#define PRIM_GS "/usr/bin/gs"
#endif

//The file name of page intPage (1, 2, ...) made from an SR file.
static fs::path fSRImagePath(const fs::path& srPath, int intPage) {
    return srPath.parent_path() / (srPath.stem().string() + ".srimg" + std::to_string(intPage) + ".dcm");
}

//Is this data set a structured report (any SR storage SOP class, 1.2.840.10008.5.1.4.1.1.88.*)?
static bool fIsSRDataset(const DcmDoc& doc) {
    std::string strClass;
    return fGetDcmValue(doc.vecData, TAG_SOPClassUID, strClass) && strClass.rfind("1.2.840.10008.5.1.4.1.1.88.", 0) == 0;
}

//DICOM date YYYYMMDD as YYYY-MM-DD; anything else as it is.
static std::string fSRDate(const std::string& s) {
    if(s.size() >= 8 && std::all_of(s.begin(), s.begin() + 8, ::isdigit)) {
        return s.substr(0, 4) + "-" + s.substr(4, 2) + "-" + s.substr(6, 2);
    }
    return s;
}

//DICOM time HHMMSS(.ffffff) as HH:MM:SS (or HH:MM); anything else as it is.
static std::string fSRTime(const std::string& s) {
    if(s.size() >= 4 && std::all_of(s.begin(), s.begin() + 4, ::isdigit)) {
        std::string strOut = s.substr(0, 2) + ":" + s.substr(2, 2);
        if(s.size() >= 6 && ::isdigit((unsigned char) s[4]) && ::isdigit((unsigned char) s[5])) {
            strOut += ":" + s.substr(4, 2);
        }
        return strOut;
    }
    return s;
}

//DICOM person name Family^Given^Middle^Prefix^Suffix (first group only) as "Family, Given Middle".
static std::string fSRPName(const std::string& s) {
    std::string strName = s.substr(0, s.find('='));
    std::vector<std::string> vecParts;
    std::stringstream ss(strName);
    std::string strPart;
    while(std::getline(ss, strPart, '^')) {
        vecParts.push_back(strPart);
    }
    if(vecParts.empty()) {
        return strName;
    }
    std::string strOut = vecParts[0];
    std::string strRest;
    for(size_t i = 1; i < vecParts.size() && i < 3; i++) {
        if(!vecParts[i].empty()) {
            strRest += (strRest.empty() ? "" : " ") + vecParts[i];
        }
    }
    if(!strRest.empty()) {
        strOut += (strOut.empty() ? "" : ", ") + strRest;
    }
    return strOut;
}

//A measurement unit as shown: none for "no units" (UCUM 1); a UCUM code shown as its own meaning gets
//· for . and ² for a trailing 2 after a letter (Gym2 is shown as the vendor wrote it).
static std::string fSRUnit(const std::string& strValue, std::string strMeaning) {
    if(strValue == "1" || strMeaning == "no units") {
        return "";
    }
    if(strMeaning.empty()) {
        strMeaning = strValue;
    }
    if(strMeaning == strValue) {
        std::string strOut;
        for(size_t i = 0; i < strMeaning.size(); i++) {
            const char c = strMeaning[i];
            if(c == '.') {
                strOut += "\xC2\xB7";   //middle dot
            } else if(c == '2' && i > 0 && ::isalpha((unsigned char) strMeaning[i - 1]) && (i + 1 == strMeaning.size() || !::isalnum((unsigned char) strMeaning[i + 1]))) {
                strOut += "\xC2\xB2";   //superscript two
            } else {
                strOut += c;
            }
        }
        return strOut;
    }
    return strMeaning;
}

//A UTF-8 string as a PostScript string literal in ISO Latin-1 (the fonts are re-encoded to it):
//characters Latin-1 doesn't have are shown as ?.
static std::string fPsString(const std::string& strUtf8) {
    std::string strOut = "(";
    auto addByte = [&](unsigned int b) {
        if(b == '(' || b == ')' || b == '\\') {
            strOut += '\\';
            strOut += (char) b;
        } else if(b < 32 || b > 126) {
            char buf[8];
            snprintf(buf, sizeof(buf), "\\%03o", b);
            strOut += buf;
        } else {
            strOut += (char) b;
        }
    };
    for(size_t i = 0; i < strUtf8.size(); ) {
        const unsigned char c = strUtf8[i];
        unsigned int cp = 0;
        int intLen = 1;
        if(c < 0x80) {
            cp = c;
        } else if((c & 0xE0) == 0xC0) {
            cp = c & 0x1F; intLen = 2;
        } else if((c & 0xF0) == 0xE0) {
            cp = c & 0x0F; intLen = 3;
        } else if((c & 0xF8) == 0xF0) {
            cp = c & 0x07; intLen = 4;
        } else {
            cp = '?';
        }
        for(int k = 1; k < intLen; k++) {
            if(i + k >= strUtf8.size() || (strUtf8[i + k] & 0xC0) != 0x80) {
                cp = '?';
                intLen = k;
                break;
            }
            cp = (cp << 6) | (strUtf8[i + k] & 0x3F);
        }
        i += intLen;
        if(cp == '\t') {
            cp = ' ';
        }
        addByte(cp < 32 && cp != ' ' ? '?' : (cp < 256 ? cp : '?'));
    }
    return strOut + ")";
}

//One line of the report as it is laid out: its indent (0 = top level), and whether it is a heading.
struct SRLine {
    int intIndent = 0;
    bool bHeading = false;
    std::string strText;
};

//Split text into lines of at most intMax characters (at a space where there is one).
static std::vector<std::string> fWrapText(const std::string& strText, size_t intMax) {
    std::vector<std::string> vecOut;
    std::string strRest = strText;
    if(intMax < 10) {
        intMax = 10;
    }
    while(strRest.size() > intMax) {
        size_t intCut = strRest.rfind(' ', intMax);
        if(intCut == std::string::npos || intCut < intMax / 3) {
            intCut = intMax;
            while(intCut > 0 && (strRest[intCut] & 0xC0) == 0x80) {
                intCut--;   //Not inside a UTF-8 character.
            }
        }
        vecOut.push_back(strRest.substr(0, intCut));
        strRest = strRest.substr(intCut);
        if(!strRest.empty() && strRest[0] == ' ') {
            strRest.erase(0, 1);
        }
    }
    vecOut.push_back(strRest);
    return vecOut;
}

//One element of dsr2xml's output: its name, its own text, and the elements in it.  Attributes aren't needed.
struct XmlNode {
    std::string strName, strText;
    std::vector<XmlNode> vecNodes;
    const XmlNode* child(const char* pName) const {
        for(const XmlNode& node : vecNodes) {
            if(node.strName == pName) {
                return &node;
            }
        }
        return nullptr;
    }
    //The text of the element at a path below this one, or "".
    std::string text(std::initializer_list<const char*> path) const {
        const XmlNode* pNode = this;
        for(const char* pName : path) {
            pNode = pNode->child(pName);
            if(!pNode) {
                return "";
            }
        }
        return fXmlText(pNode->strText);
    }
};

//Read the elements from pos to the end tag of the one they are in.
static void fReadXml(const std::string& strXml, std::size_t& pos, XmlNode& parent) {
    while(pos < strXml.size()) {
        const std::size_t posTag = strXml.find('<', pos);
        const std::size_t posEnd = posTag == std::string::npos ? std::string::npos : strXml.find('>', posTag);
        if(posEnd == std::string::npos) {
            pos = strXml.size();
            return;
        }
        parent.strText += strXml.substr(pos, posTag - pos);
        pos = posEnd + 1;
        if(strXml[posTag + 1] == '/') {
            return;
        }
        if(strXml[posTag + 1] == '?' || strXml[posTag + 1] == '!') {
            continue;
        }
        XmlNode node;
        for(std::size_t i = posTag + 1; i < posEnd && strXml[i] != '/' && !isspace(static_cast<unsigned char>(strXml[i])); i++) {
            node.strName += strXml[i];
        }
        if(strXml[posEnd - 1] != '/') {
            fReadXml(strXml, pos, node);
        }
        parent.vecNodes.push_back(std::move(node));
    }
}

//A content item of an SR and the items under it as lines: a container is a heading, every other item
//"Name: value".  intLevel 0 is the root container, whose name is the document's title.
static void fSRItemLines(const XmlNode& item, int intLevel, std::string& strTitle, std::vector<SRLine>& vecLines) {
    static const std::set<std::string> setTypes = { "container", "text", "pname", "date", "time", "datetime", "uidref", "code", "num", "image",
                                                    "composite", "waveform", "scoord", "scoord3d", "tcoord" };
    const std::string& strType = item.strName;
    const std::string strName = item.text({ "concept", "meaning" });
    std::string strValue;
    if(strType == "text" || strType == "uidref" || strType == "date") {
        strValue = item.text({ "value" });
    } else if(strType == "pname") {
        strValue = fSRPName(item.text({ "value", "last" }) + "^" + item.text({ "value", "first" }) + "^" + item.text({ "value", "middle" }));
    } else if(strType == "time") {
        strValue = item.text({ "value" }).substr(0, 8);         //HH:MM:SS, without the fraction.
    } else if(strType == "datetime") {
        strValue = item.text({ "value" }).substr(0, 19);        //YYYY-MM-DDTHH:MM:SS.
        std::replace(strValue.begin(), strValue.end(), 'T', ' ');
    } else if(strType == "code") {
        strValue = item.text({ "meaning" });
    } else if(strType == "num") {
        strValue = item.text({ "value" });
        if(strValue.empty()) {
            strValue = item.text({ "qualifier", "meaning" });
        } else {
            const std::string strUnit = fSRUnit(item.text({ "unit", "value" }), item.text({ "unit", "meaning" }));
            if(!strUnit.empty()) {
                strValue += " " + strUnit;
            }
        }
    } else if(strType == "image") {
        strValue = "(image reference)";
    } else if(strType == "composite") {
        strValue = "(object reference)";
    } else if(strType == "waveform") {
        strValue = "(waveform reference)";
    } else if(strType != "container") {
        strValue = "(coordinates)";
    }
    if(intLevel == 0) {
        strTitle = strName;
    } else {
        SRLine line;
        line.intIndent = intLevel - 1;
        line.bHeading = strType == "container";
        line.strText = line.bHeading ? strName : strName.empty() ? strValue : strName + ": " + strValue;
        if(!line.strText.empty()) {
            vecLines.push_back(line);
        }
    }
    for(const XmlNode& node : item.vecNodes) {
        if(setTypes.count(node.strName) && node.child("relationship")) {
            fSRItemLines(node, intLevel + 1, strTitle, vecLines);
        }
    }
}

//The content items of an SR file as lines (fSRItemLines), and the document's title.  dsr2xml reads the report.
//Returns false with the reason if it can't.
static bool fSRLines(const fs::path& srPath, bool bUtf8, std::vector<SRLine>& vecLines, std::string& strTitle, std::string& strWhy) {
    std::vector<std::string> vecArgs = { fDcmtk("dsr2xml"), "-q", srPath.string() };
    if(bUtf8) {
        vecArgs.insert(vecArgs.begin() + 2, "+U8");
    }
    std::string strXml;
    if(fRunCommand(vecArgs, strXml) != 0) {
        vecArgs.erase(vecArgs.begin() + 1);     //Without -q, so it says why.
        fRunCommand(vecArgs, strXml);
        strWhy = fDcmtkError(strXml);
        return false;
    }
    std::size_t pos = strXml.find("<content>");
    if(pos == std::string::npos) {
        strWhy = "dsr2xml gave no content";
        return false;
    }
    pos += 9;
    XmlNode content;
    fReadXml(strXml, pos, content);
    if(const XmlNode* pRoot = content.child("container")) {
        fSRItemLines(*pRoot, 0, strTitle, vecLines);
    }
    return true;
}

//Read a binary PGM (P5, 8 bit) as Ghostscript's pgmraw writes it.
static bool fReadPgm(const fs::path& pgmPath, unsigned int& intWidth, unsigned int& intHeight, std::string& strPixels) {
    std::ifstream in(pgmPath, std::ios::binary);
    if(!in) {
        return false;
    }
    auto nextToken = [&](std::string& strToken) {
        strToken.clear();
        int c;
        while((c = in.get()) != EOF) {
            if(c == '#') {
                while((c = in.get()) != EOF && c != '\n') { }
            } else if(!isspace(c)) {
                strToken += (char) c;
                break;
            }
        }
        while((c = in.peek()) != EOF && !isspace(c)) {
            strToken += (char) in.get();
        }
        return !strToken.empty();
    };
    std::string strMagic, strW, strH, strMax;
    if(!nextToken(strMagic) || strMagic != "P5" || !nextToken(strW) || !nextToken(strH) || !nextToken(strMax) || strMax != "255") {
        return false;
    }
    in.get();   //The single whitespace before the pixels.
    intWidth = (unsigned int) std::stoul(strW);
    intHeight = (unsigned int) std::stoul(strH);
    if(intWidth == 0 || intHeight == 0 || intWidth > 10000 || intHeight > 10000) {
        return false;
    }
    strPixels.resize((size_t) intWidth * intHeight);
    in.read(strPixels.data(), (std::streamsize) strPixels.size());
    return in.gcount() == (std::streamsize) strPixels.size();
}

static std::string fTrunc(const std::string& strIn, std::size_t intMax);   //Defined with the indexer below.

//Make the Secondary Capture pages for one SR file.  Returns 5 if pages were made (files added to the
//folder), 0 if none were (not an SR, or made before), -1 on an error (logged).
static int fSRToImage(const std::string& strPUID, const ProcRule& rule, const fs::path& srPath) {
    const std::string strFilename = srPath.filename().string();
    const std::string strLogPrefix = strPUID + " PROC " + rule.strName + " file " + strFilename + " SR->SC: ";
    if(fs::exists(fSRImagePath(srPath, 1))) {
        fWriteLog(strLogPrefix + "already made (" + fSRImagePath(srPath, 1).filename().string() + ").  Skipping.", "/var/log/primal/primal.log");
        return 0;
    }
    //Everything as UTF-8 from here on (the page text and the new files' tags).
    const DcmDoc src = fReadDcmFiles({ srPath }, {}, true)[0];
    if(!src.bOK) {
        fWriteLog(strLogPrefix + src.strError, "/var/log/primal/primal.log");
        return -1;
    }
    if(!fIsSRDataset(src)) {
        fWriteLog(strLogPrefix + "not a structured report.  Skipping.", "/var/log/primal/primal.log");
        return 0;
    }
    if(!src.bUtf8) {
        fWriteLog(strLogPrefix + "cannot convert its text to UTF-8; characters may show wrongly.", "/var/log/primal/primal.log");
    }
    std::vector<SRLine> vecItems;
    std::string strTitle, strWhy;
    if(!fSRLines(srPath, src.bUtf8, vecItems, strTitle, strWhy)) {
        fWriteLog(strLogPrefix + "cannot read the structured report: " + strWhy + ".  Skipping.", "/var/log/primal/primal.log");
        return -1;
    }
    if(strTitle.empty()) {
        strTitle = "Structured Report";
    }
    //The new series' description: the rule's Action Value if it has one, otherwise the report's title.
    std::string strSeriesDesc = rule.strActionValue;
    trim(strSeriesDesc);
    if(strSeriesDesc.empty()) {
        strSeriesDesc = strTitle;
    }
    strSeriesDesc = fTrunc(strSeriesDesc, 64);   //LO: at most 64 characters.
    auto tagValue = [&](const TagKey& key) {
        std::string s;
        fGetDcmValue(src.vecData, key, s);
        return s;
    };

    //Page layout, in points (US Letter, 72 per inch).
    const double dblPageW = 612, dblPageH = 792, dblMargin = 36, dblIndent = 14;
    const double dblBodySize = 9.5, dblLineH = 12.5, dblHeadGap = 5;
    const double dblTop = 690, dblBottom = 48;
    const double dblCharW = dblBodySize * 0.5;      //Average Helvetica width; a longer line is squeezed to fit.
    const double dblTextW = dblPageW - 2 * dblMargin;

    //Wrap the items into lines that fit, then into pages.
    std::vector<SRLine> vecLines;
    for(const SRLine& item : vecItems) {
        const double dblAvail = dblTextW - item.intIndent * dblIndent;
        bool bFirst = true;
        for(const std::string& s : fWrapText(item.strText, (size_t) (dblAvail / dblCharW))) {
            SRLine line = item;
            line.strText = s;
            if(!bFirst) {
                line.intIndent++;   //Continued lines are indented a step more.
            }
            vecLines.push_back(line);
            bFirst = false;
        }
    }
    std::vector<std::vector<std::pair<double, SRLine>>> vecPages(1);
    double dblY = dblTop;
    for(const SRLine& line : vecLines) {
        double dblNeed = dblLineH + (line.bHeading ? dblHeadGap : 0);
        if(dblY - dblNeed < dblBottom && !vecPages.back().empty()) {
            vecPages.emplace_back();
            dblY = dblTop;
        }
        if(line.bHeading && !vecPages.back().empty()) {
            dblY -= dblHeadGap;
        }
        vecPages.back().push_back({dblY, line});
        dblY -= dblLineH;
    }
    const size_t intPages = vecPages.size();

    //The header on every page.
    const std::string strSOPUID = tagValue(TAG_SOPInstanceUID);
    std::string strHead1 = "Patient: " + fSRPName(tagValue(TAG_PatientName)) + "    ID: " + tagValue(TAG_PatientID)
                           + "    Birth date: " + fSRDate(tagValue(TAG_PatientBirthDate)) + "    Sex: " + tagValue(TAG_PatientSex);
    std::string strHead2 = "Study: " + fSRDate(tagValue(TAG_StudyDate)) + " " + fSRTime(tagValue(TAG_StudyTime))
                           + "    Accession: " + tagValue(TAG_AccessionNumber) + "    " + tagValue(TAG_StudyDescription);
    std::string strHead3 = "Report: " + fSRDate(tagValue(TAG_ContentDate)) + " " + fSRTime(tagValue(TAG_ContentTime))
                           + "    " + tagValue(TAG_Manufacturer) + " " + tagValue(TAG_ManufacturerModelName);
    const std::string strCompletion = tagValue(TAG_CompletionFlag), strVerification = tagValue(TAG_VerificationFlag);
    if(!strCompletion.empty() || !strVerification.empty()) {
        strHead3 += "    " + strCompletion + (strCompletion.empty() || strVerification.empty() ? "" : ", ") + strVerification;
    }

    //The PostScript: fonts re-encoded to ISO Latin-1 (- as a hyphen, not Latin-1's minus); fs shows a string squeezed to a width if it is wider.
    std::ostringstream ps;
    ps << "%!PS\n"
       << "<< /PageSize [" << dblPageW << " " << dblPageH << "] >> setpagedevice\n"
       << "/rf { findfont dup length dict begin {1 index /FID ne {def} {pop pop} ifelse} forall "
       << "/Encoding ISOLatin1Encoding 256 array copy dup 45 /hyphen put def currentdict end definefont pop } def\n"
       << "/R /Helvetica rf /B /Helvetica-Bold rf\n"
       << "/fR { /R findfont exch scalefont setfont } def /fB { /B findfont exch scalefont setfont } def\n"
       << "/fs { exch dup stringwidth pop dup 3 index gt { 3 -1 roll exch div gsave currentpoint translate 1 scale 0 0 moveto show grestore }"
       << " { pop exch pop show } ifelse } def\n";
    auto psText = [&](double x, double y, const std::string& strText, double dblMaxW) {
        ps << x << " " << y << " moveto " << fPsString(strText) << " " << dblMaxW << " fs\n";
    };
    for(size_t p = 0; p < intPages; p++) {
        ps << "15 fB\n";
        psText(dblMargin, 754, strTitle, dblTextW);
        ps << "9.5 fR\n";
        psText(dblMargin, 736, strHead1, dblTextW);
        psText(dblMargin, 723, strHead2, dblTextW);
        psText(dblMargin, 710, strHead3, dblTextW);
        ps << "0.6 setlinewidth " << dblMargin << " 703 moveto " << dblPageW - dblMargin << " 703 lineto stroke\n";
        for(const auto& entry : vecPages[p]) {
            const SRLine& line = entry.second;
            const double x = dblMargin + line.intIndent * dblIndent;
            ps << dblBodySize << (line.bHeading ? " fB\n" : " fR\n");
            psText(x, entry.first, line.strText, dblPageW - dblMargin - x);
        }
        ps << dblMargin << " 38 moveto " << dblPageW - dblMargin << " 38 lineto stroke\n7.5 fR\n";
        psText(dblMargin, 26, "Page " + std::to_string(p + 1) + " of " + std::to_string(intPages)
               + ".  Made by PRIMAL from the structured report " + strSOPUID + ", which is also in the study.", dblTextW);
        ps << "showpage\n";
    }

    //Ghostscript draws the pages, in a folder of their own.
    if(access(PRIM_GS, X_OK) != 0) {
        fWriteLog(strLogPrefix + "Ghostscript (" + std::string(PRIM_GS) + ") is not installed: install the ghostscript package.", "/var/log/primal/primal.log");
        return -1;
    }
    const TempFolder temp;
    const fs::path& tempPath = temp.path;
    {
        std::ofstream out(tempPath / "sr.ps", std::ios::binary);
        out << ps.str();
        if(!out) {
            fWriteLog(strLogPrefix + "cannot write " + (tempPath / "sr.ps").string(), "/var/log/primal/primal.log");
            return -1;
        }
    }
    std::string strOutput;
    int intExit = fRunCommand({PRIM_GS, "-q", "-dSAFER", "-dBATCH", "-dNOPAUSE", "-sDEVICE=pgmraw", "-r120",
                               "-dTextAlphaBits=4", "-dGraphicsAlphaBits=4", "-sOutputFile=" + (tempPath / "p%03d.pgm").string(),
                               (tempPath / "sr.ps").string()}, strOutput, 120);
    if(intExit != 0) {
        fWriteLog(strLogPrefix + "Ghostscript failed (exit " + std::to_string(intExit) + "): " + fFirstLine(strOutput), "/var/log/primal/primal.log");
        return -1;
    }

    //Each page as a Secondary Capture image: the SR's patient and study, a new series.
    const std::string strSeriesUID = fNewUID();
    char szDate[16], szTime[16];
    const std::time_t tNow = std::time(nullptr);
    std::tm tmNow{};
    localtime_r(&tNow, &tmNow);
    strftime(szDate, sizeof(szDate), "%Y%m%d", &tmNow);
    strftime(szTime, sizeof(szTime), "%H%M%S", &tmNow);
    std::string strSeriesNumber = tagValue(TAG_SeriesNumber);
    if(strSeriesNumber.empty()) {
        strSeriesNumber = "999";
    }
    const std::vector<TagKey> vecCopy = { TAG_SpecificCharacterSet, TAG_PatientName, TAG_PatientID, TAG_IssuerOfPatientID,
        TAG_PatientBirthDate, TAG_PatientSex, TAG_StudyInstanceUID, TAG_StudyDate, TAG_StudyTime, TAG_ReferringPhysicianName,
        TAG_StudyID, TAG_AccessionNumber, TAG_StudyDescription, TAG_InstitutionName };
    const std::vector<TagKey> vecType2 = { TAG_PatientName, TAG_PatientID, TAG_PatientBirthDate, TAG_PatientSex, TAG_StudyDate,
        TAG_StudyTime, TAG_ReferringPhysicianName, TAG_StudyID, TAG_AccessionNumber, TAG_PatientOrientation };
    int intMade = 0;
    for(size_t p = 1; p <= intPages; p++) {
        char szPgm[32];
        snprintf(szPgm, sizeof(szPgm), "p%03zu.pgm", p);
        unsigned int intW = 0, intH = 0;
        std::string strPixels;
        if(!fReadPgm(tempPath / szPgm, intW, intH, strPixels)) {
            fWriteLog(strLogPrefix + "cannot read page " + std::to_string(p) + " from Ghostscript.", "/var/log/primal/primal.log");
            return -1;
        }
        //dump2dcm makes a file of the pixels, and dcmodify adds the rest.  Written under a temporary name, so the
        //folder never holds half a .dcm file.
        const fs::path outPath = fSRImagePath(srPath, (int) p);
        fs::path partPath = outPath;
        partPath += ".part";
        std::error_code ec;
        auto failPage = [&](const std::string& strReason) {
            fs::remove(partPath, ec);
            fWriteLog(strLogPrefix + "cannot write " + outPath.string() + ": " + strReason, "/var/log/primal/primal.log");
            return -1;
        };
        const std::string strRaw = temp.write("page.raw", strPixels);
        const std::string strDump = temp.write("page.dump", "(0008,0016) UI [1.2.840.10008.5.1.4.1.1.7]\n"    //Secondary Capture Image Storage.
            "(0028,0002) US 1\n(0028,0004) CS [MONOCHROME2]\n(0028,0010) US " + std::to_string(intH) + "\n(0028,0011) US " + std::to_string(intW)
            + "\n(0028,0100) US 8\n(0028,0101) US 8\n(0028,0102) US 7\n(0028,0103) US 0\n(7fe0,0010) OB =" + strRaw + "\n");
        if(fRunCommand({ fDcmtk("dump2dcm"), "-q", "+te", strDump, partPath.string() }, strOutput) != 0) {
            return failPage("dump2dcm failed: " + fDcmtkError(strOutput));
        }
        std::vector<std::pair<std::string, std::string>> vecOps;
        auto put = [&](const TagKey& key, const std::string& strValue) {
            vecOps.emplace_back("-i", key.toString() + "=" + strValue);
        };
        for(const TagKey& key : vecCopy) {
            if(const DcmElem* pElem = fFindElem(src.vecData, key)) {
                put(key, pElem->strValue);
            }
        }
        for(const TagKey& key : vecType2) {
            if(!fFindElem(src.vecData, key) || std::find(vecCopy.begin(), vecCopy.end(), key) == vecCopy.end()) {
                put(key, "");
            }
        }
        const std::string strContentDate = tagValue(TAG_ContentDate), strContentTime = tagValue(TAG_ContentTime);
        put(TAG_SOPInstanceUID, fNewUID());
        put(TAG_SeriesInstanceUID, strSeriesUID);
        put(TAG_Modality, "SC");
        put(TAG_SeriesNumber, strSeriesNumber);
        put(TAG_SeriesDescription, strSeriesDesc);
        put(TAG_SeriesDate, strContentDate);
        put(TAG_SeriesTime, strContentTime);
        put(TAG_ContentDate, strContentDate);
        put(TAG_ContentTime, strContentTime);
        put(TAG_InstanceNumber, std::to_string(p));
        put(TAG_ImageType, "DERIVED\\SECONDARY");
        put(TAG_Manufacturer, "PRIMAL");
        put(TAG_ConversionType, "WSD");
        put(TAG_SecondaryCaptureDeviceManufacturer, "PRIMAL");
        put(TAG_SecondaryCaptureDeviceSoftwareVersions, strVersionNum);
        put(TAG_DateOfSecondaryCapture, szDate);
        put(TAG_TimeOfSecondaryCapture, szTime);
        put(TAG_DerivationDescription, ("Made by PRIMAL from structured report " + strSOPUID).substr(0, 1024));
        put(TAG_BurnedInAnnotation, "YES");
        put(TAG_WindowCenter, "128");
        put(TAG_WindowWidth, "256");
        if(!fDcmModify({ partPath.string() }, { "-le", "-nrc" }, vecOps, {}, temp, strOutput, strWhy)) {
            return failPage(strWhy);
        }
        fs::rename(partPath, outPath, ec);
        if(ec) {
            return failPage(ec.message());
        }
        intMade++;
    }
    fWriteLog(strLogPrefix + "made " + std::to_string(intMade) + " page(s), " + fSRImagePath(srPath, 1).filename().string()
              + (intMade > 1 ? " to " + fSRImagePath(srPath, intMade).filename().string() : "") + ", series '" + strSeriesDesc + "'.", "/var/log/primal/primal.log");
    return 5;
}


//---------------------------------------------------------------------------------------------------
//VR rules (rule type "vr"): the rule's Tag is a VR, such as UT.  A file matches if it has an element
//of that VR anywhere: at the top level, in sequences at any depth, and private elements too.  Pixel
//Data (7FE0,0010) is never looked at, and the meta header isn't part of the data set.  Pass, Drop and
//Stop act on a matching file as for a tag rule; the operator and condition are not used.
//Modify changes every such element to the VR in the Action Value, keeping its value:
//  - to UN from any VR but SQ: the value's bytes are kept exactly.
//  - between the free-text VRs SH, LO, UC, ST, LT and UT: the value has to fit the new VR (SH 16,
//    LO 64 characters a value, ST 1024 and LT 10240 characters; SH and LO have no line breaks).  If any
//    value in the file doesn't fit, the file is left unchanged and the rule fails, so the study is
//    marked in error and not sent.
//The file is saved in its own transfer syntax, or as Explicit VR Little Endian if it was implicit VR
//(where no VR is written, so the change wouldn't last).
//---------------------------------------------------------------------------------------------------

//The free-text VRs a VR rule may change between: the most characters a value may have (0: no limit), and
//whether the VR has several values separated by \ (and no line breaks).
static bool fTextVR(VRCode vr, std::size_t* pMax = nullptr, bool* pMulti = nullptr) {
    std::size_t intMax = 0;
    bool bMulti = false;
    switch(vr) {
        case VR_SH: intMax = 16; bMulti = true; break;
        case VR_LO: intMax = 64; bMulti = true; break;
        case VR_UC: intMax = 0; bMulti = true; break;
        case VR_ST: intMax = 1024; break;
        case VR_LT: intMax = 10240; break;
        case VR_UT: intMax = 0; break;
        default: return false;
    }
    if(pMax) {
        *pMax = intMax;
    }
    if(pMulti) {
        *pMulti = bMulti;
    }
    return true;
}

//A VR's two letters (any case, spaces around ignored), or VR_UNKNOWN if it isn't one.
static VRCode fParseVR(std::string strVR) {
    trim(strVR);
    std::transform(strVR.begin(), strVR.end(), strVR.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    if(strVR.size() != 2) {
        return VR_UNKNOWN;
    }
    const VRCode vr = fVRCode(strVR[0], strVR[1]);
    return fIsVR(vr) ? vr : VR_UNKNOWN;
}

//Can a VR rule's Modify change vrFrom to vrTo?  If not, strWhy says why.
static bool fVRChangeAllowed(VRCode vrFrom, VRCode vrTo, std::string& strWhy) {
    const std::string strFrom = fVRName(vrFrom), strTo = fVRName(vrTo);
    if(vrFrom == VR_SQ) {
        strWhy = "a sequence (SQ) can't be changed";
    } else if(vrFrom == vrTo) {
        strWhy = "the VR would stay " + strFrom;
    } else if(vrTo == VR_UN) {
        return true;
    } else if(fTextVR(vrFrom) && fTextVR(vrTo)) {
        return true;
    } else {
        strWhy = strFrom + " can only be changed to UN" + std::string(fTextVR(vrFrom) ? ", SH, LO, UC, ST, LT or UT" : "");
    }
    return false;
}

//An element of a data set: its path as dcmodify takes it, e.g. (0040,a730)[0].(0040,a160).
struct DcmFound {
    std::string strPath;
    const DcmElem* pElem;
};

//Every element of VR vr in a data set, at any depth (Pixel Data excepted).  pDict, if given, gets the dictionary
//lines dcmodify needs to change them to vrTo: for the elements, and for the private sequences they are in.
static void fFindVR(const std::vector<DcmElem>& vecData, const std::string& strPath, VRCode vr, std::vector<DcmFound>& vecFound,
                    std::set<std::string>* pDict = nullptr, VRCode vrTo = VR_UNKNOWN) {
    for(const DcmElem& elem : vecData) {
        const std::string strElem = strPath + elem.key.toString();
        if(elem.vr == VR_SQ) {
            const std::size_t intBefore = vecFound.size();
            for(std::size_t i = 0; i < elem.vecItems.size(); i++) {
                fFindVR(elem.vecItems[i], strElem + "[" + std::to_string(i) + "].", vr, vecFound, pDict, vrTo);
            }
            if(pDict && elem.key.isPrivate() && vecFound.size() > intBefore) {
                fAddDictLines(vecData, elem.key, VR_SQ, *pDict);
            }
        } else if(elem.vr == vr && !elem.bPixels && elem.key != TAG_PixelData) {
            vecFound.push_back({ strElem, &elem });
            if(pDict) {
                fAddDictLines(vecData, elem.key, vrTo, *pDict);
            }
        }
    }
}

//An element's value as its bytes in Little Endian (text without its padding), from the value dcmdump gives.
//False if it can't be read as its VR.
static bool fElementBytes(const DcmElem& elem, std::string& strBytes) {
    strBytes.clear();
    if(elem.bNotLoaded) {
        return false;
    }
    if(elem.strValue.empty()) {
        return true;
    }
    auto put = [&](auto value) {
        //This machine's byte order is little endian (PRIMAL is built for x86_64).
        strBytes.append(reinterpret_cast<const char*>(&value), sizeof(value));
    };
    enum { TEXT, HEX8, HEX16, AT, U16, S16, U32, S32, U64, S64, F32, F64 } kind = TEXT;
    switch(elem.vr) {
        case VR_OB: case VR_UN: kind = HEX8; break;
        case VR_OW: kind = HEX16; break;
        case VR_AT: kind = AT; break;
        case VR_US: kind = U16; break;
        case VR_SS: kind = S16; break;
        case VR_UL: case VR_OL: kind = U32; break;
        case VR_SL: kind = S32; break;
        case VR_UV: case VR_OV: kind = U64; break;
        case VR_SV: kind = S64; break;
        case VR_FL: case VR_OF: kind = F32; break;
        case VR_FD: case VR_OD: kind = F64; break;
        default: break;
    }
    if(kind == TEXT) {
        strBytes = elem.strValue;
        return true;
    }
    const char* pNext = elem.strValue.c_str();
    while(true) {
        char* pEnd = nullptr;
        errno = 0;
        switch(kind) {
            case HEX8: put(static_cast<uint8_t>(std::strtoul(pNext, &pEnd, 16))); break;
            case HEX16: put(static_cast<uint16_t>(std::strtoul(pNext, &pEnd, 16))); break;
            case AT: {
                TagKey key;
                if(*pNext != '(' || !fTagAt(pNext, 1, key) || pNext[10] != ')') {
                    return false;
                }
                put(key.intGroup);
                put(key.intElement);
                pEnd = const_cast<char*>(pNext) + 11;
                break;
            }
            case U16: put(static_cast<uint16_t>(std::strtoul(pNext, &pEnd, 10))); break;
            case S16: put(static_cast<int16_t>(std::strtol(pNext, &pEnd, 10))); break;
            case U32: put(static_cast<uint32_t>(std::strtoul(pNext, &pEnd, 10))); break;
            case S32: put(static_cast<int32_t>(std::strtol(pNext, &pEnd, 10))); break;
            case U64: put(static_cast<uint64_t>(std::strtoull(pNext, &pEnd, 10))); break;
            case S64: put(static_cast<int64_t>(std::strtoll(pNext, &pEnd, 10))); break;
            case F32: {
                //The largest value, printed rounded up, would read as infinity.
                float flt = std::strtof(pNext, &pEnd);
                if(std::isinf(flt) && errno == ERANGE) {
                    flt = std::copysign(std::numeric_limits<float>::max(), flt);
                }
                put(flt);
                break;
            }
            default: {
                double dbl = std::strtod(pNext, &pEnd);
                if(std::isinf(dbl) && errno == ERANGE) {
                    dbl = std::copysign(std::numeric_limits<double>::max(), dbl);
                }
                put(dbl);
                break;
            }
        }
        if(pEnd == pNext || (*pEnd != '\0' && *pEnd != '\\')) {
            return false;
        }
        if(*pEnd == '\0') {
            return true;
        }
        pNext = pEnd + 1;
    }
}

static std::string fValidUtf8(const std::string& strIn);   //Defined with the indexer below.

//Characters in a text value: UTF-8 characters if it is valid UTF-8, else bytes.
static std::size_t fTextChars(const std::string& strValue) {
    if(fValidUtf8(strValue) != strValue) {
        return strValue.size();
    }
    std::size_t intChars = 0;
    for(unsigned char c : strValue) {
        if((c & 0xC0) != 0x80) {
            intChars++;
        }
    }
    return intChars;
}

//Does a text value fit VR vrTo?  If not, strWhy says why.
static bool fTextFits(VRCode vrTo, std::string strValue, std::string& strWhy) {
    std::size_t intMax = 0;
    bool bMulti = false;
    fTextVR(vrTo, &intMax, &bMulti);
    const std::string strTo = fVRName(vrTo);
    while(!strValue.empty() && (strValue.back() == ' ' || strValue.back() == '\0')) {
        strValue.pop_back();
    }
    std::vector<std::string> vecValues;
    if(bMulti) {
        if(strValue.find_first_of("\r\n\f") != std::string::npos) {
            strWhy = "it has a line break, which " + strTo + " can't hold";
            return false;
        }
        std::stringstream ss(strValue);
        std::string strPart;
        while(std::getline(ss, strPart, '\\')) {
            vecValues.push_back(strPart);
        }
    } else {
        vecValues.push_back(strValue);
    }
    for(const std::string& strPart : vecValues) {
        const std::size_t intChars = fTextChars(strPart);
        if(intMax > 0 && intChars > intMax) {
            strWhy = "it is " + std::to_string(intChars) + " characters" + std::string(bMulti && vecValues.size() > 1 ? " (one of its values)" : "")
                   + ", more than " + strTo + " holds (" + std::to_string(intMax) + ")";
            return false;
        }
    }
    return true;
}

//The values a VR rule writes to files for dcmodify: files with the same value share one, so they can be changed
//together.
struct VRValues {
    const TempFolder& temp;
    std::map<std::string, std::string> mapFiles;
    std::string file(const std::string& strBytes) {
        auto it = mapFiles.find(strBytes);
        if(it == mapFiles.end()) {
            it = mapFiles.emplace(strBytes, temp.write("value" + std::to_string(mapFiles.size()), strBytes)).first;
        }
        return it->second;
    }
};

//A VR rule on one file.  Returns as the other rule functions do (see below); 1 means the file is to be changed
//as change says, which fApplyFileRules does for all the files together (fRunVRChanges).
static int fRuleVR(const std::string& strPUID, const ProcRule& rule, const fs::path& filePath, const DcmDoc& doc, VRValues& values, DcmChange& change) {
    const std::string strFilename = filePath.filename().string();
    const std::string strPrefix = strPUID + " PROC " + rule.strName + " file " + strFilename + " ";
    const std::string strFrom = fVRName(rule.vrFrom);
    std::vector<DcmFound> vecFound;
    fFindVR(doc.vecData, "", rule.vrFrom, vecFound, &change.setDict, rule.vrTo);
    if(vecFound.empty()) {
        fWriteLog(strPrefix + "has no " + strFrom + " elements.  Skipping.", "/var/log/primal/primal.log");
        return 0;
    }
    fWriteLog(strPrefix + "has " + std::to_string(vecFound.size()) + " " + strFrom + " element(s).  Processing.", "/var/log/primal/primal.log");
    if(rule.strAction == "1") {
        return 2;
    }
    if(rule.strAction == "2") {
        return 3;
    }
    if(rule.strAction == "3") {
        fWriteLog(strPrefix + "Stop: no more rules for this file.", "/var/log/primal/primal.log");
        return 4;
    }
    if(rule.strAction != "7") {
        fWriteLog(strPUID + " PROC " + rule.strName + " has an action of " + rule.strAction + ", which a VR rule can't use.  Skipping.", "/var/log/primal/primal.log");
        return 0;
    }

    //Modify: each element is taken out and put back with the new VR (from change.setDict) and its value.
    const std::string strTo = fVRName(rule.vrTo);
    change.filePath = filePath;
    change.vecOptions = { "-le", "-nrc" };
    if(doc.strXfer == "1.2.840.10008.1.2" || doc.strXfer == "1.2.840.10008.1.2.2") {
        //Implicit VR doesn't write VRs in the file, and big endian is retired.
        change.vecOptions.push_back("+te");
    }
    for(const DcmFound& found : vecFound) {
        std::string strBytes, strWhy;
        const std::string strTag = found.pElem->key.toString();
        if(!fElementBytes(*found.pElem, strBytes)) {
            fWriteLog(strPrefix + "the value of " + strTag + " (" + strFrom + ") can't be read to change it.  The file is not changed; the study will not be sent.",
                      "/var/log/primal/primal.log");
            return -1;
        }
        if(rule.vrTo != VR_UN && !fTextFits(rule.vrTo, strBytes, strWhy)) {
            fWriteLog(strPrefix + strTag + " can't be changed from " + strFrom + " to " + strTo + ": " + strWhy
                      + ".  The file is not changed; the study will not be sent.", "/var/log/primal/primal.log");
            return -1;
        }
        change.vecOps.emplace_back("-e", found.strPath);
        if(rule.vrTo == VR_UN && !strBytes.empty()) {
            if(strBytes.size() % 2) {
                //Values have an even length; text is padded with a space.
                strBytes += (rule.vrFrom == VR_OB) ? '\0' : ' ';
            }
            change.vecOps.emplace_back("-if", found.strPath + "=" + values.file(strBytes));
        } else {
            change.vecOps.emplace_back("-i", found.strPath + "=" + strBytes);
        }
    }
    return 1;
}

//Make the changes a VR rule's Modify found (fRuleVR).  The files that can't be changed keep strError.
static void fRunVRChanges(const std::string& strPUID, const ProcRule& rule, std::vector<DcmChange>& vecChanges, const TempFolder& temp) {
    const std::string strFrom = fVRName(rule.vrFrom), strTo = fVRName(rule.vrTo);
    fChangeCopies(vecChanges, temp);
    for(DcmChange& change : vecChanges) {
        const std::string strPrefix = strPUID + " PROC " + rule.strName + " file " + change.filePath.filename().string() + " ";
        if(!change.strError.empty() || !fSwapIn(change)) {
            fWriteLog(strPrefix + "can't be changed from " + strFrom + " to " + strTo + ": " + change.strError
                      + ".  The file is not changed; the study will not be sent.", "/var/log/primal/primal.log");
            continue;
        }
        fWriteLog(strPrefix + "changed " + std::to_string(change.vecOps.size() / 2) + " element(s) from " + strFrom + " to " + strTo + "."
                  + (change.vecOptions.back() == "+te" ? "  Saved as Explicit VR Little Endian, so the VRs are kept in the file." : ""),
                  "/var/log/primal/primal.log");
    }
}
//Rule functions work on one file.  They return 1 if the file is to be changed (fApplyFileRules then changes all
//such files together, and reads them again before the next rule), 0 if not, -1 on an error, and 2 for Pass, 3
//for Drop and 4 for Stop, 5 when SR->SC added files to the folder.

//A tag rule on one file.  strOldValue: the tag's value; strNewValue: the one Modify sets (when it returns 1).
int fRuleTag(const std::string& strPUID, const ProcRule& rule, const fs::path& filePath, const DcmDoc& doc, std::string& strTagValue, std::string& strNewValue) {
    std::string strLogMessage;
    const std::string strFilename = filePath.filename().string();

    if(!fGetDcmValue(doc.vecData, rule.tagKey, strTagValue)) {
        strLogMessage = strPUID + " PROC " + rule.strName + " file " + strFilename + " does not contain the specified tag.  Skipping.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return 0;
    }
    //The condition, by the rule's operator (only regex treats it as a pattern).  A valid pattern can
    //still fail while matching (it hit the match or heap limit, e.g. "(a+)+b"), so treat that as an
    //error for this file.
    bool bCondMatch = false;
    try {
        bCondMatch = fRuleCondMatch(rule.strOp, rule.pRegexCond.get(), rule.strCond, strTagValue);
    } catch(const PrimRegexError& e) {
        strLogMessage = strPUID + " PROC " + rule.strName + " file " + strFilename + " condition regex '" + rule.strCond + "' failed while matching: " + e.what() + ".  Skipping.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return -1;
    }
    if(!bCondMatch) {
        strLogMessage = strPUID + " PROC " + rule.strName + " file " + strFilename + " value '" + strTagValue + "' does not match condition.  Skipping.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return 0;
    }
    strLogMessage = strPUID + " PROC " + rule.strName + " file " + strFilename + " value '" + strTagValue + "' matches condition.  Processing.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    if(rule.strAction == "7") {
        //Modify: set the tag to fRuleNewValue's value, as the rule test page shows it.  For regex that is
        //the tag value with each match replaced by the action value; otherwise the action value itself.
        try {
            strNewValue = fRuleNewValue(rule.strOp, rule.pRegexCond.get(), strTagValue, rule.strActionValue);
        } catch(const PrimRegexError& e) {
            strLogMessage = strPUID + " PROC " + rule.strName + " file " + strFilename + " regex replace failed: " + e.what() + ".  Skipping.";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
            return -1;
        }
        if(strNewValue == strTagValue) {
            strLogMessage = strPUID + " PROC " + rule.strName + " file " + strFilename + " (" + rule.strTag + ") is already '" + strNewValue + "'.  Not changed.";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
            return 0;
        }
        return 1;
    }
    //Pass, Drop and Stop are acted on by fApplyFileRules (see FileMarks).
    if(rule.strAction == "1") {
        //Logged by fApplyFileRules, which decides whether it counts.
        return 2;
    }
    if(rule.strAction == "2") {
        //Logged by fApplyFileRules, which decides whether it counts.
        return 3;
    }
    if(rule.strAction == "3") {
        fWriteLog(strPUID + " PROC " + rule.strName + " file " + strFilename + " Stop: no more rules for this file.", "/var/log/primal/primal.log");
        return 4;
    }
    if(rule.strAction == "8") {
        return fSRToImage(strPUID, rule, filePath);
    }
    strLogMessage = strPUID + " PROC " + rule.strName + " has an action of " + rule.strAction + " which is not supported.  Skipping.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    return 0;
}

//A file a tag rule's Modify changes.
struct TagModify {
    fs::path filePath;
    std::string strOld, strNew;
    bool bOK = false;
};

//Set a tag rule's new values, the files that get the same value together.  dcmodify is run without a shell, so
//a value reaches it exactly as it is.
static void fRunTagModifies(const std::string& strPUID, const ProcRule& rule, std::vector<TagModify>& vecModifies) {
    std::map<std::string, std::vector<TagModify*>> mapGroups;
    for(TagModify& modify : vecModifies) {
        mapGroups[modify.strNew].push_back(&modify);
    }
    const TempFolder temp;
    auto run = [&](const std::vector<TagModify*>& vecGroup, std::string& strWhy) {
        std::vector<std::string> vecPaths;
        for(const TagModify* pModify : vecGroup) {
            vecPaths.push_back(pModify->filePath.string());
        }
        std::string strOutput;
        const bool bOK = fDcmModify(vecPaths, {}, { { "-m", rule.tagKey.toString() + "=" + vecGroup[0]->strNew } }, {}, temp, strOutput, strWhy);
        if(!strOutput.empty()) {
            fWriteLog(strPUID + " " + vecPaths[0] + (vecPaths.size() > 1 ? " and " + std::to_string(vecPaths.size() - 1) + " more" : "") + "\n" + strOutput,
                      "/var/log/primal/dcmodify.log");
        }
        return bOK;
    };
    for(const auto& group : mapGroups) {
        std::string strWhy;
        const bool bAll = run(group.second, strWhy);
        for(TagModify* pModify : group.second) {
            const std::string strPrefix = strPUID + " PROC " + rule.strName + " file " + pModify->filePath.filename().string() + " ";
            //If it failed, one at a time, to find which (setting the same value again does no harm).
            pModify->bOK = bAll || (group.second.size() > 1 && run({ pModify }, strWhy));
            if(pModify->bOK) {
                fWriteLog(strPrefix + "set (" + rule.strTag + ") from '" + pModify->strOld + "' to '" + pModify->strNew + "'.", "/var/log/primal/primal.log");
            } else {
                fWriteLog(strPrefix + strWhy, "/var/log/primal/primal.log");
            }
        }
    }
}

int fRuleDate(const std::string& strPUID, const ProcRule& rule, const fs::path& filePath) {
    (void) strPUID;
    (void) rule;
    (void) filePath;
    return 0;
}

int fRuleTime(const std::string& strPUID, const ProcRule& rule, const fs::path& filePath) {
    (void) strPUID;
    (void) rule;
    (void) filePath;
    return 0;
}

int fRuleDateTime(const std::string& strPUID, const ProcRule& rule, const fs::path& filePath) {
    (void) strPUID;
    (void) rule;
    (void) filePath;
    return 0;
}

//Script rules run a program from this folder and nowhere else; the rule's Tag is its file name.  The administrator makes
//the folder and puts the scripts there: no package installs anything in it.
#ifndef PRIM_SCRIPT_DIR
#define PRIM_SCRIPT_DIR "/usr/local/primal"
#endif
//How long a script may run before it is stopped (and the rule fails).
#ifndef PRIM_SCRIPT_TIMEOUT
#define PRIM_SCRIPT_TIMEOUT 600
#endif

//A script rule's script name is usable: a plain file name, not a path.
static bool fValidScriptName(const std::string& strName) {
    return !strName.empty() && strName != "." && strName != ".." && strName.find('/') == std::string::npos && strName.find('\0') == std::string::npos;
}

//Script rule: run PRIM_SCRIPT_DIR/<Tag> once for a study folder, at the rule's place in rule order:
//    <script> <study folder> <PUID> [<Action Value>]
//run directly (no shell), from inside the study folder, with PRIMAL_PUID, PRIMAL_STUDY_DIR,
//PRIMAL_DEST (0 for the shared study, else the destination's number), PRIMAL_RULE and PRIMAL_SERVERNAME set in its
//environment.  The script may change, add or remove files in the folder; later rules and the send see
//the folder as it leaves it.  Exit code 0 is success; anything else, or running longer than
//PRIM_SCRIPT_TIMEOUT seconds (it is then stopped), fails the rule.  Its output goes to
///var/log/primal/script.log.  Returns 1 (ran; files may have changed) or -1 (failed).
int fRuleScript(const std::string& strPUID, const ProcRule& rule, const fs::path& dirPath, int intDest) {
    std::string strScript = rule.strTag;
    trim(strScript);
    if(!fValidScriptName(strScript)) {
        fWriteLog(strPUID + " PROC " + rule.strName + " script '" + strScript + "' is not a file name in " + PRIM_SCRIPT_DIR + ".", "/var/log/primal/primal.log");
        return -1;
    }
    const fs::path scriptPath = fs::path(PRIM_SCRIPT_DIR) / strScript;
    if(access(scriptPath.c_str(), X_OK) != 0) {
        fWriteLog(strPUID + " PROC " + rule.strName + " script " + scriptPath.string() + (access(scriptPath.c_str(), F_OK) != 0 ? " does not exist: put the script there on this server." : " is not executable: chmod 755 it."), "/var/log/primal/primal.log");
        return -1;
    }
    std::vector<std::string> vecArgs = { scriptPath.string(), dirPath.string(), strPUID };
    if(!rule.strActionValue.empty()) {
        vecArgs.push_back(rule.strActionValue);
    }
    const std::vector<std::string> vecEnv = { "PRIMAL_PUID=" + strPUID, "PRIMAL_STUDY_DIR=" + dirPath.string(),
                                              "PRIMAL_DEST=" + std::to_string(intDest), "PRIMAL_RULE=" + rule.strName,
                                              "PRIMAL_SERVERNAME=" + fServerName() };
    fWriteLog(strPUID + " PROC " + rule.strName + " running " + scriptPath.string() + " on " + dirPath.string() + ".", "/var/log/primal/primal.log");
    auto tpStart = std::chrono::steady_clock::now();
    std::string strOutput;
    int intExit = fRunCommand(vecArgs, strOutput, PRIM_SCRIPT_TIMEOUT, dirPath.string(), vecEnv);
    long long lngSeconds = std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - tpStart).count();
    fWriteLog(strPUID + " " + rule.strName + " " + scriptPath.string() + " exit " + std::to_string(intExit) + " after " + std::to_string(lngSeconds) + "s\n" + strOutput,
              "/var/log/primal/script.log");
    if(intExit != 0) {
        fWriteLog(strPUID + " PROC " + rule.strName + " script " + strScript + " failed (exit " + std::to_string(intExit) + "): " + fFirstLine(strOutput)
                  + "  See /var/log/primal/script.log.", "/var/log/primal/primal.log");
        return -1;
    }
    fWriteLog(strPUID + " PROC " + rule.strName + " script " + strScript + " finished in " + std::to_string(lngSeconds) + "s.", "/var/log/primal/primal.log");
    return 1;
}

int fRuleHL7(const std::string& strPUID, const ProcRule& rule, const fs::path& filePath) {
    (void) strPUID;
    (void) rule;
    (void) filePath;
    return 0;
}

//Run a SELECT and return its rows as strings (NULL as "").  Logs and returns false on an SQL error.
static bool fQueryRows(MYSQL* mconnect, const std::string& strQuery, std::vector<std::vector<std::string>>& vecRows) {
    vecRows.clear();
    if(mysql_query(mconnect, strQuery.c_str()) != 0) {
        fWriteLog("SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strQuery + "\n", "/var/log/primal/primal.log");
        return false;
    }
    MYSQL_RES* res = mysql_store_result(mconnect);
    if(!res) {
        return true;
    }
    const unsigned int intFields = mysql_num_fields(res);
    while(MYSQL_ROW row = mysql_fetch_row(res)) {
        std::vector<std::string> vecRow;
        for(unsigned int i = 0; i < intFields; i++) {
            vecRow.push_back(fRowStr(row, i));
        }
        vecRows.push_back(vecRow);
    }
    mysql_free_result(res);
    return true;
}

//Run a query whose result isn't needed, logging any SQL error.
static void fProcQuery(MYSQL* mconnect, const std::string& strQuery) {
    mysql_query(mconnect, strQuery.c_str());
    if(*mysql_error(mconnect)) {
        std::string strLogMessage = "PROC SQL Error: ";
        strLogMessage += mysql_error(mconnect);
        strLogMessage += "\nQuery: " + strQuery + "\n";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    }
}

//The PUID is "<conf_rec_id>_<YYYYMMDD>_<HHMMSSmmm>" (storescp -ss <conf_rec_id>), so the receiver
//is everything before the first '_'.  Returns "" if the PUID doesn't start with a number.
static std::string fRecIdFromPUID(const std::string& strPUID) {
    std::size_t posSep = strPUID.find('_');
    std::string strRecID = (posSep == std::string::npos) ? std::string() : strPUID.substr(0, posSep);
    if(strRecID.empty() || !std::all_of(strRecID.begin(), strRecID.end(), [](unsigned char c) { return std::isdigit(c); })) {
        return std::string();
    }
    return strRecID;
}

//Escape a value for use inside a quoted SQL string.
static std::string fSqlEscape(MYSQL* mconnect, const std::string& strIn) {
    std::string strOut(strIn.size() * 2 + 1, '\0');
    strOut.resize(mysql_real_escape_string(mconnect, strOut.data(), strIn.c_str(), strIn.size()));
    return strOut;
}

//A receiver's configured directories and active flag, from conf_rec.
struct RecDirs {
    std::string strProcDir;     //Studies being processed (and ones that failed processing).
    std::string strOutDir;      //Processed studies waiting to be sent.
    std::string strSentDir;     //Studies whose sends have all finished.
    std::string strErrorDir;    //Studies none of whose destinations could be sent to (and unreadable files).
    std::string strActive;
};

//Load a receiver's RecDirs.  Returns false (and logs why) if the receiver isn't there or the query fails.
static bool fGetRecDirs(MYSQL* mconnect, const std::string& strRecID, const std::string& strPUID, const std::string& strPrefix, RecDirs& dirs) {
    std::string strQuery = "SELECT proc_dir, out_dir, sent_dir, active, error_dir FROM conf_rec WHERE conf_rec_id = " + strRecID + " LIMIT 1;";
    mysql_query(mconnect, strQuery.c_str());
    if(*mysql_error(mconnect)) {
        fWriteLog(strPUID + " " + strPrefix + " SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strQuery + "\n", "/var/log/primal/primal.log");
        return false;
    }
    bool bFound = false;
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(result) {
        MYSQL_ROW row = mysql_fetch_row(result);
        if(row) {
            bFound = true;
            dirs.strProcDir = fRowStr(row, 0);
            dirs.strOutDir = fRowStr(row, 1);
            dirs.strSentDir = fRowStr(row, 2);
            dirs.strActive = fRowStr(row, 3);
            dirs.strErrorDir = fRowStr(row, 4);
            trim(dirs.strProcDir);
            trim(dirs.strOutDir);
            trim(dirs.strSentDir);
            trim(dirs.strErrorDir);
        }
        mysql_free_result(result);
    }
    if(!bFound) {
        fWriteLog(strPUID + " " + strPrefix + " Receiver " + strRecID + " is not in conf_rec.", "/var/log/primal/primal.log");
    }
    return bFound;
}

//receive.status, the last step a study finished: r received, p processed, s sent somewhere; or its files are gone:
//x purged, a purged with an archive copy, m missing, d deleted.  Written before the study is moved on, so a study
//whose move failed can be told from one whose step failed.  r, p and s only ever go forward, except with bForce (its files are back).
static void fSetStatus(MYSQL* mconnect, const std::string& strPUID, char chStatus, bool bForce) {
    const std::string strFrom = bForce ? "" : chStatus == 'r' ? " AND status = ''" : chStatus == 'p' ? " AND status IN ('', 'r')" : chStatus == 's' ? " AND status IN ('', 'r', 'p')" : "";
    fProcQuery(mconnect, "UPDATE receive SET status = '" + std::string(1, chStatus) + "' WHERE puid = '" + fSqlEscape(mconnect, strPUID)
                         + "' AND servername = '" + fSqlEscape(mconnect, fServerName()) + "'" + strFrom + ";");
}
//Why the study couldn't be moved to its next folder, for its study page; "" clears it.
static void fSetMoveError(MYSQL* mconnect, const std::string& strPUID, const std::string& strWhy) {
    fProcQuery(mconnect, "UPDATE receive SET move_error = " + (strWhy.empty() ? std::string("NULL") : fSqlStr(mconnect, strWhy, 500)) + " WHERE puid = '"
                         + fSqlEscape(mconnect, strPUID) + "' AND servername = '" + fSqlEscape(mconnect, fServerName()) + "'"
                         + (strWhy.empty() ? " AND move_error IS NOT NULL;" : ";"));
}

//Move one directory.  Uses rename(); if source and target are on different filesystems (EXDEV),
//copies the tree and then removes the source.
static bool fMoveDir(const fs::path& fromPath, const fs::path& toPath, std::string& strError) {
    std::error_code ec;
    fs::rename(fromPath, toPath, ec);
    if(!ec) {
        return true;
    }
    if(ec != std::errc::cross_device_link) {
        strError = ec.message();
        return false;
    }
    fs::copy(fromPath, toPath, fs::copy_options::recursive, ec);
    if(ec) {
        strError = "copy across filesystems failed: " + ec.message();
        fs::remove_all(toPath, ec);
        return false;
    }
    fs::remove_all(fromPath, ec);
    if(ec) {
        strError = "copied, but could not remove the original: " + ec.message();
        return false;
    }
    return true;
}

//Move a study folder (<PUID>) and any per-destination copies (<PUID>.<dest>) from one directory to
//another, all or nothing: nothing moves if a target already exists, and if a move fails part way
//the ones already moved are moved back.  Then point the study's image.ilocation rows at the new
//<PUID> folder, and any send.slocation that pointed at a moved folder at its new place.
//Returns false (and logs why) on any failure.
static bool fMoveStudyDirsTry(MYSQL* mconnect, const std::string& strPUID, const std::string& strServerName,
                              const std::string& strFromDir, const std::string& strToDir, const std::string& strPrefix, std::string& strWhy) {
    std::error_code ec;
    auto fail = [&](const std::string& strText) {
        strWhy = strText;
        fWriteLog(strPUID + " " + strPrefix + " " + strText, "/var/log/primal/primal.log");
        return false;
    };
    if(!fs::is_directory(strToDir, ec)) {
        return fail("Not moving it: folder " + strToDir + " isn't there.");
    }
    std::vector<fs::path> vecToMove;
    for(const auto& entry : fs::directory_iterator(strFromDir, ec)) {
        const std::string strName = entry.path().filename().string();
        if(entry.is_directory() && (strName == strPUID || strName.rfind(strPUID + ".", 0) == 0)) {
            vecToMove.push_back(entry.path());
        }
    }
    if(ec) {
        return fail("Cannot read " + strFromDir + ": " + ec.message());
    }
    if(vecToMove.empty()) {
        return fail("Nothing to move: no " + strPUID + " folder in " + strFromDir + ".");
    }
    for(const fs::path& fromPath : vecToMove) {
        fs::path toPath = fs::path(strToDir) / fromPath.filename();
        if(fs::exists(toPath)) {
            return fail("Not moving: " + toPath.string() + " already exists.");
        }
    }
    std::vector<std::pair<fs::path, fs::path>> vecMoved;
    for(const fs::path& fromPath : vecToMove) {
        fs::path toPath = fs::path(strToDir) / fromPath.filename();
        std::string strError;
        if(!fMoveDir(fromPath, toPath, strError)) {
            fail("Failed to move " + fromPath.string() + " to " + toPath.string() + ": " + strError);
            for(auto it = vecMoved.rbegin(); it != vecMoved.rend(); ++it) {
                std::string strUndoError;
                if(!fMoveDir(it->second, it->first, strUndoError)) {
                    fWriteLog(strPUID + " " + strPrefix + " Could not move " + it->second.string() + " back: " + strUndoError, "/var/log/primal/primal.log");
                }
            }
            return false;
        }
        vecMoved.emplace_back(fromPath, toPath);
        fWriteLog(strPUID + " " + strPrefix + " Moved " + fromPath.string() + " to " + toPath.string() + ".", "/var/log/primal/primal.log");
    }
    //Keep send.slocation pointing at each destination's folder (only rows that pointed at a moved folder).
    for(const auto& moved : vecMoved) {
        std::string strSendQuery = "UPDATE send SET slocation = \"" + fSqlEscape(mconnect, moved.second.string()) + "\" WHERE puid = \"" + strPUID
                                 + "\" AND servername = \"" + fSqlEscape(mconnect, strServerName) + "\" AND slocation = \"" + fSqlEscape(mconnect, moved.first.string()) + "\";";
        mysql_query(mconnect, strSendQuery.c_str());
        if(*mysql_error(mconnect)) {
            fWriteLog(strPUID + " " + strPrefix + " SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strSendQuery + "\n", "/var/log/primal/primal.log");
        }
    }
    //Keep image.ilocation pointing at the study's current folder (copies have no image rows).
    std::string strNewLocation = (fs::path(strToDir) / strPUID).string();
    std::string strQuery = "UPDATE image SET ilocation = \"" + fSqlEscape(mconnect, strNewLocation) + "\" WHERE puid = \"" + strPUID
                         + "\" AND servername = \"" + fSqlEscape(mconnect, strServerName) + "\";";
    mysql_query(mconnect, strQuery.c_str());
    if(*mysql_error(mconnect)) {
        fWriteLog(strPUID + " " + strPrefix + " SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strQuery + "\n", "/var/log/primal/primal.log");
    }
    return true;
}

//The same, with why it failed kept for the study's page (receive.move_error).
static bool fMoveStudyDirs(MYSQL* mconnect, const std::string& strPUID, const std::string& strServerName,
                           const std::string& strFromDir, const std::string& strToDir, const std::string& strPrefix) {
    std::string strWhy;
    const bool bOK = fMoveStudyDirsTry(mconnect, strPUID, strServerName, strFromDir, strToDir, strPrefix, strWhy);
    fSetMoveError(mconnect, strPUID, bOK ? "" : strWhy);
    return bOK;
}

//One of a receiver's send destinations (conf_send).
struct SendDest {
    int intId = 0;
    std::string strName;
    bool bActive = true;
};

//All of a receiver's destinations, active or not, in send_order.  Returns false on an SQL error.
static bool fLoadDestinations(MYSQL* mconnect, const std::string& strRecID, const std::string& strPUID, std::vector<SendDest>& vecDests) {
    vecDests.clear();
    std::string strQuery = "SELECT conf_send_id, send_name, active FROM conf_send WHERE conf_rec_id = " + strRecID + " ORDER BY send_order, conf_send_id;";
    mysql_query(mconnect, strQuery.c_str());
    if(*mysql_error(mconnect)) {
        fWriteLog(strPUID + " PROC SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strQuery + "\n", "/var/log/primal/primal.log");
        return false;
    }
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(result) {
        MYSQL_ROW row;
        while((row = mysql_fetch_row(result))) {
            SendDest dest;
            try {
                dest.intId = std::stoi(fRowStr(row, 0));
            } catch(const std::exception&) {
                continue;
            }
            dest.strName = fRowStr(row, 1);
            dest.bActive = (fRowStr(row, 2) != "0");   //fSend treats only "0" as inactive.
            vecDests.push_back(dest);
        }
        mysql_free_result(result);
    }
    return true;
}

//The .dcm files in a study folder (storescp writes them with -fe ".dcm"), in a stable order.
static std::vector<fs::path> fListDcmFiles(const fs::path& dirPath) {
    std::vector<fs::path> vecFiles;
    for(const auto& entry : fs::directory_iterator(dirPath)) {
        if(!entry.is_regular_file()) {
            continue;
        }
        std::string strExt = entry.path().extension().string();
        std::transform(strExt.begin(), strExt.end(), strExt.begin(), [](unsigned char c) { return std::tolower(c); });
        if(strExt == ".dcm") {
            vecFiles.push_back(entry.path());
        }
    }
    std::sort(vecFiles.begin(), vecFiles.end());
    return vecFiles;
}

//What Stop, Pass and Drop rules have said about a study's files, by file name, across all the runs of rules
//for one folder: setStopped, the files a Stop rule matched (no more rules run on them); setDecided, the files
//a Pass or Drop rule has matched, and setDropped, those of them a Drop rule matched.  The first Pass or Drop
//that matches a file decides whether it is sent: later ones are ignored.  Neither ends the file's rules: the
//rules after them (Modify, Stop) still run.  A destination's copy starts from the shared study's marks, so
//its own rules can't undo a Pass or Drop for all destinations.  When all the rules for the folder have run,
//fDropMarkedFiles takes the dropped files out.
struct FileMarks {
    std::set<std::string> setStopped;
    std::set<std::string> setDecided;
    std::set<std::string> setDropped;
};

//Take the files marked dropped out of a folder: each is renamed <name>.dropped in the same folder.  It stays
//with the study (moved to out_dir and sent_dir, aged out with it), but it is no longer a .dcm file, so it is
//never sent (dcmsend sends *.dcm; the archive send skips .dropped files).  Returns false if one can't be
//renamed (that file would still be sent).
static bool fDropMarkedFiles(const std::string& strPUID, const fs::path& dirPath, const FileMarks& marks) {
    bool bAllOK = true;
    for(const std::string& strFilename : marks.setDropped) {
        fs::path filePath = dirPath / strFilename;
        if(!fs::is_regular_file(filePath)) {
            continue;   //A script rule removed or renamed it.
        }
        fs::path droppedPath = filePath;
        droppedPath += ".dropped";
        std::error_code ec;
        fs::rename(filePath, droppedPath, ec);
        if(ec) {
            fWriteLog(strPUID + " PROC Drop failed: cannot rename " + filePath.string() + " to " + droppedPath.filename().string() + ": " + ec.message(), "/var/log/primal/primal.log");
            bAllOK = false;
        } else {
            fWriteLog(strPUID + " PROC Dropped " + filePath.string() + ": renamed to " + droppedPath.filename().string() + "; it is not sent.", "/var/log/primal/primal.log");
        }
    }
    return bAllOK;
}

//Run per-file rules (tag, date...), in the order given, on every .dcm file in one folder.  A rule that
//fails on any file (file unreadable, dcmodify failed, regex hit its limit) makes this return false; the
//remaining files and rules still run, so every problem is in the log.
//marks carries each file's Stop and Drop from one run of rules to the next (after a script rule, or on a
//destination's copy); see FileMarks.
//bFilesAdded is set when a rule added files to the folder (SR->SC).
static bool fApplyFileRules(const std::string& strPUID, const fs::path& dirPath, const std::vector<const ProcRule*>& vecRules, FileMarks& marks,
                            bool& bFilesAdded) {
    std::string strLogMessage;
    std::vector<fs::path> vecFiles = fListDcmFiles(dirPath);
    strLogMessage = strPUID + " PROC Applying " + std::to_string(vecRules.size()) + " rule(s) to " + std::to_string(vecFiles.size()) + " file(s) in " + dirPath.string();
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    bool bAllOK = true;
    struct RuleFile {
        fs::path filePath;
        std::string strName;
        DcmDoc doc;
        bool bRead = false;         //doc is the file as it is now.
        bool bReadFailed = false;   //Logged; tag and VR rules can't run on this file.
    };
    std::vector<RuleFile> vecRuleFiles;
    for(const fs::path& filePath : vecFiles) {
        const std::string strFilename = filePath.filename().string();
        if(!marks.setStopped.count(strFilename)) {      //Else a Stop rule matched it earlier (logged then).
            vecRuleFiles.push_back({ filePath, strFilename, {}, false, false });
        }
    }
    //What the rules look at.
    std::vector<TagKey> vecTags;
    VRCode vrNeeded = VR_UNKNOWN;
    bool bWhole = false;
    for(const ProcRule* pRule : vecRules) {
        if(pRule->bUsable && pRule->strType == "tag") {
            vecTags.push_back(pRule->tagKey);
        } else if(pRule->bUsable && pRule->strType == "vr") {
            bWhole = true;      //A VR rule looks at every element.
        }
    }
    if(bWhole) {
        vecTags.clear();
    }

    //Each rule on every file before the next rule: a file's rules still run in order, and the files a rule
    //changes are changed together.  Files are read once, and again only after a rule changes them.
    for(const ProcRule* pRule : vecRules) {
        const ProcRule& rule = *pRule;
        if(!rule.bUsable) {
            continue;
        }
        const bool bTagRule = rule.strType == "tag", bVRRule = rule.strType == "vr";
        if(bVRRule && fIsOtherVR(rule.vrFrom) && rule.strAction == "7" && vrNeeded != rule.vrFrom) {
            //Its long values are needed too: read the files again.
            vrNeeded = rule.vrFrom;
            for(RuleFile& file : vecRuleFiles) {
                file.bRead = false;
            }
        }
        if(bTagRule || bVRRule) {
            std::vector<fs::path> vecRead;
            std::vector<RuleFile*> vecReadFiles;
            for(RuleFile& file : vecRuleFiles) {
                if(!file.bRead && !file.bReadFailed && !marks.setStopped.count(file.strName)) {
                    vecRead.push_back(file.filePath);
                    vecReadFiles.push_back(&file);
                }
            }
            std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecRead, vecTags, false, vrNeeded);
            for(std::size_t i = 0; i < vecDocs.size(); i++) {
                RuleFile& file = *vecReadFiles[i];
                file.doc = std::move(vecDocs[i]);
                file.bRead = file.doc.bOK;
                if(!file.doc.bOK) {
                    fWriteLog(strPUID + " PROC file " + file.strName + " " + file.doc.strError + "  Tag rules skipped for this file.", "/var/log/primal/primal.log");
                    file.bReadFailed = true;
                    bAllOK = false;
                }
            }
        }
        std::vector<TagModify> vecModifies;
        std::vector<DcmChange> vecChanges;
        std::vector<RuleFile*> vecChanging;
        std::unique_ptr<TempFolder> pTemp;
        std::unique_ptr<VRValues> pValues;
        if(bVRRule) {
            pTemp = std::make_unique<TempFolder>();
            pValues.reset(new VRValues{ *pTemp, {} });
        }
        for(RuleFile& file : vecRuleFiles) {
            const std::string& strFilename = file.strName;
            if(marks.setStopped.count(strFilename) || ((bTagRule || bVRRule) && file.bReadFailed)) {
                continue;
            }
            int intReturn = 0;
            if(bTagRule) {
                TagModify modify;
                modify.filePath = file.filePath;
                intReturn = fRuleTag(strPUID, rule, file.filePath, file.doc, modify.strOld, modify.strNew);
                if(intReturn == 1) {
                    vecModifies.push_back(std::move(modify));
                    vecChanging.push_back(&file);
                }
            } else if(bVRRule) {
                DcmChange change;
                intReturn = fRuleVR(strPUID, rule, file.filePath, file.doc, *pValues, change);
                if(intReturn == 1) {
                    vecChanges.push_back(std::move(change));
                    vecChanging.push_back(&file);
                }
            } else if(rule.strType == "date") {
                intReturn = fRuleDate(strPUID, rule, file.filePath);
            } else if(rule.strType == "time") {
                intReturn = fRuleTime(strPUID, rule, file.filePath);
            } else if(rule.strType == "datetime") {
                intReturn = fRuleDateTime(strPUID, rule, file.filePath);
            } else if(rule.strType == "hl7") {
                intReturn = fRuleHL7(strPUID, rule, file.filePath);
            } else {
                strLogMessage = strPUID + " PROC " + rule.strName + " unknown processing type: '" + rule.strType + "'";
                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
            }
            if(intReturn == 2 || intReturn == 3) {
                //Pass (2) or Drop (3): the first one to match decides; the rules go on either way.
                if(marks.setDecided.count(strFilename)) {
                    fWriteLog(strPUID + " PROC " + rule.strName + " file " + strFilename + " ignored: an earlier rule already "
                              + (marks.setDropped.count(strFilename) ? "dropped" : "passed") + " it.", "/var/log/primal/primal.log");
                } else {
                    marks.setDecided.insert(strFilename);
                    if(intReturn == 3) {
                        marks.setDropped.insert(strFilename);   //Taken out at the end (fDropMarkedFiles).
                    }
                    fWriteLog(strPUID + " PROC " + rule.strName + " file " + strFilename + (intReturn == 3 ? " Drop: it will not be sent." : " Pass: it will be sent."), "/var/log/primal/primal.log");
                }
            } else if(intReturn == 4) {
                marks.setStopped.insert(strFilename);   //Stop: the rest of the rules are not run on this file.
            } else if(intReturn == 5) {
                bFilesAdded = true;  //SR->SC made pages beside it; the file itself is unchanged.
            } else if(intReturn < 0) {
                bAllOK = false;
            }
        }
        if(!vecModifies.empty()) {
            fRunTagModifies(strPUID, rule, vecModifies);
        }
        if(!vecChanges.empty()) {
            fRunVRChanges(strPUID, rule, vecChanges, *pTemp);
        }
        for(std::size_t i = 0; i < vecChanging.size(); i++) {
            vecChanging[i]->bRead = false;      //Read it again for the next rule.
            if(bTagRule ? !vecModifies[i].bOK : !vecChanges[i].strError.empty()) {
                bAllOK = false;
            }
        }
    }
    return bAllOK;
}

static void fRecordNewFiles(MYSQL* mconnect, const std::string& strPUID, const fs::path& dirPath);

//Run rules, in the order given, on one folder (the study, or a destination's copy of it): each run of
//per-file rules goes through every .dcm file (fApplyFileRules), and each script rule runs once for the
//folder at its place in the order (fRuleScript), so later rules see what the script did.  intDest is 0
//for the shared study, else the destination.  If a script or SR->SC ran on the shared study, any DICOM
//files they added are recorded in the database.  Returns false if any rule failed (all rules still run).  marks:
//the files' Stop and Drop (fApplyFileRules); a script rule still runs, as it works on the folder.
static bool fApplyRules(MYSQL* mconnect, const std::string& strPUID, const fs::path& dirPath, const std::vector<const ProcRule*>& vecRules, int intDest,
                        FileMarks& marks) {
    bool bAllOK = true, bScriptRan = false, bFilesAdded = false;
    std::vector<const ProcRule*> vecFileRules;
    auto runFileRules = [&]() {
        if(!vecFileRules.empty()) {
            try {
                bAllOK = fApplyFileRules(strPUID, dirPath, vecFileRules, marks, bFilesAdded) && bAllOK;
            } catch(const std::exception& e) {
                fWriteLog(strPUID + " PROC The rules could not be applied: " + e.what() + ".", "/var/log/primal/primal.log");
                bAllOK = false;
            }
            vecFileRules.clear();
        }
    };
    for(const ProcRule* pRule : vecRules) {
        if(pRule->strType == "script") {
            runFileRules();
            if(fRuleScript(strPUID, *pRule, dirPath, intDest) < 0) {
                bAllOK = false;
            } else {
                bScriptRan = true;
            }
        } else {
            vecFileRules.push_back(pRule);
        }
    }
    runFileRules();
    if((bScriptRan || bFilesAdded) && intDest == 0 && mconnect) {
        fRecordNewFiles(mconnect, strPUID, dirPath);
    }
    return bAllOK;
}

//Would a destination's own rules make its copy of the study differ from the shared study?  Goes through
//each file's tag rules in order, against the file as it is now, from the shared study's marks: a Modify
//that matches and would give a new value is a change; the first Pass or Drop that matches decides whether the
//file is sent (only if the shared study's rules haven't), and a file dropped here but sent by the shared study is a change;
//a Stop that matches ends the file's rules.  This is exact: within a run of rules, the first change to a
//file must come from a rule that matches the file's current state.  Files the shared study's rules stopped
//get no more rules, so they are left out.
//Returns 1 (yes, and logs which rule and file), 0 (no), or -1 on an error (logged).
//An SR->SC that matches an SR whose pages aren't there yet is a change (it adds files).
//A VR rule matches a file with an element of its VR, and its Modify is always a change.
//A script rule may change anything, so it always counts as a change.  Other rule types that can
//change files must be added here when they are implemented.
static int fRulesWouldModify(const std::string& strPUID, const fs::path& dirPath, const std::vector<const ProcRule*>& vecRules, const FileMarks& marks) {
    for(const ProcRule* pRule : vecRules) {
        if(pRule->strType == "script") {
            fWriteLog(strPUID + " PROC " + pRule->strName + " is a script rule, which may change files.", "/var/log/primal/primal.log");
            return 1;
        }
    }
    std::vector<const ProcRule*> vecTagRules;
    bool bAnyChange = false;
    for(const ProcRule* pRule : vecRules) {
        if(pRule->bUsable && (pRule->strType == "tag" || pRule->strType == "vr")
           && (pRule->strAction == "1" || pRule->strAction == "2" || pRule->strAction == "3" || pRule->strAction == "7"
               || (pRule->strAction == "8" && pRule->strType == "tag"))) {
            vecTagRules.push_back(pRule);
            bAnyChange = bAnyChange || pRule->strAction != "3";
        }
    }
    if(!bAnyChange) {
        return 0;
    }
    //Only the tags the rules look at, unless a VR rule needs every element.
    std::vector<TagKey> vecTags = { TAG_SOPClassUID };
    for(const ProcRule* pRule : vecTagRules) {
        vecTags.push_back(pRule->tagKey);
    }
    if(std::any_of(vecTagRules.begin(), vecTagRules.end(), [](const ProcRule* pRule) { return pRule->strType == "vr"; })) {
        vecTags.clear();
    }
    std::vector<fs::path> vecFiles;
    for(const fs::path& filePath : fListDcmFiles(dirPath)) {
        if(!marks.setStopped.count(filePath.filename().string())) {
            vecFiles.push_back(filePath);
        }
    }
    const std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecFiles, vecTags);
    for(std::size_t i = 0; i < vecFiles.size(); i++) {
        const fs::path& filePath = vecFiles[i];
        const DcmDoc& doc = vecDocs[i];
        const std::string strFilename = filePath.filename().string();
        if(!doc.bOK) {
            fWriteLog(strPUID + " PROC file " + strFilename + " " + doc.strError, "/var/log/primal/primal.log");
            return -1;
        }
        const bool bDroppedShared = marks.setDropped.count(strFilename) > 0;
        bool bDropped = bDroppedShared;
        bool bDecided = marks.setDecided.count(strFilename) > 0;   //Only the first Pass or Drop counts.
        for(const ProcRule* pRule : vecTagRules) {
            std::string strTagValue;
            if(pRule->strType == "vr") {
                //A VR rule matches a file that has an element of its VR; its Modify always changes it.
                std::vector<DcmFound> vecFound;
                fFindVR(doc.vecData, "", pRule->vrFrom, vecFound);
                if(vecFound.empty()) {
                    continue;
                }
                if(pRule->strAction == "7") {
                    fWriteLog(strPUID + " PROC " + pRule->strName + " would change the " + pRule->strTag + " elements of " + strFilename + ".", "/var/log/primal/primal.log");
                    return 1;
                }
            } else if(!fGetDcmValue(doc.vecData, pRule->tagKey, strTagValue)) {
                continue;
            }
            try {
                if(pRule->strType == "tag" && !fRuleCondMatch(pRule->strOp, pRule->pRegexCond.get(), pRule->strCond, strTagValue)) {
                    continue;
                }
                if(pRule->strAction == "3") {
                    break;      //Stop: no more rules for this file.
                }
                if(pRule->strAction == "1" || pRule->strAction == "2") {
                    if(!bDecided) {
                        bDecided = true;
                        bDropped = (pRule->strAction == "2");
                    }
                    continue;
                }
                if(pRule->strAction == "8") {
                    //SR->SC adds pages unless the shared study already has them.
                    if(fIsSRDataset(doc) && !fs::exists(fSRImagePath(filePath, 1))) {
                        fWriteLog(strPUID + " PROC " + pRule->strName + " would make images of the structured report " + strFilename + ".", "/var/log/primal/primal.log");
                        return 1;
                    }
                    continue;
                }
                if(fRuleNewValue(pRule->strOp, pRule->pRegexCond.get(), strTagValue, pRule->strActionValue) != strTagValue) {
                    fWriteLog(strPUID + " PROC " + pRule->strName + " would change " + strFilename + " (value '" + strTagValue + "').", "/var/log/primal/primal.log");
                    return 1;
                }
            } catch(const PrimRegexError& e) {
                fWriteLog(strPUID + " PROC " + pRule->strName + " file " + strFilename + " condition regex '" + pRule->strCond + "' failed while matching: " + e.what(), "/var/log/primal/primal.log");
                return -1;
            }
        }
        if(bDropped != bDroppedShared) {
            fWriteLog(strPUID + " PROC The destination's rules would " + (bDropped ? "drop " : "send ") + strFilename + ", which the shared study " + (bDropped ? "sends." : "drops."), "/var/log/primal/primal.log");
            return 1;
        }
    }
    return 0;
}

//---------------------------------------------------------------------------------------------------
//Finding and recording received files.  prim_server does this itself, for every kind of receiver:
//  - DICOM receivers (rec_type 1): storescp writes each study into <rec_dir>/<PUID>/.
//  - Directory receivers (rec_type 2): files are copied into rec_dir by FTP, SCP, SMB or anything
//    else, with any names and in any subfolders.  Once a file has stopped changing it is moved into
//    a study folder <rec_dir>/<PUID>/<SOPInstanceUID>.dcm, grouped by Study Instance UID.
//Every pass, files in study folders that aren't in the image table yet are read with dcmdump and
//recorded in the patient, study, study_puid, series, image and receive tables.  fEndReceive then ends
//the receive once no file has arrived for rec_time_out seconds, as before.
//---------------------------------------------------------------------------------------------------

//One of this server's active receivers.
struct RecvConf {
    std::string strId, strType, strRecDir, strErrorDir, strAET;
    int intTimeout = 10;
};

//Study grouping: some senders send each series of a study in its own association, which storescp puts
//in its own PUID folder.  A new PUID of the same study (organization and Study Instance UID), on the same
//receiver, that starts while another of its PUIDs is still receiving or within this many minutes of it
//ending joins that PUID's group (receive.group_puid, the group's first PUID).  The study list shows
//each group as one line.  config study_group_minutes; 0 turns grouping off.  Read on every indexing pass.
static int g_intGroupMinutes = 10;

//Values read from one received DICOM file.
struct DcmInfo {
    std::string strSIUID, strSERUID, strSOPIUID, strStudyDesc, strAccn, strPName, strMRN, strDOB;
    std::string strSeriesDesc, strStudyDate, strStudyTime, strModality, strSourceAET, strXfer;
};

//Log a message only the first time its key is seen (for problems that repeat every pass).
static void fLogOnce(const std::string& strKey, const std::string& strMessage) {
    static std::set<std::string> setSeen;
    if(setSeen.insert(strKey).second) {
        fWriteLog(strMessage, "/var/log/primal/primal.log");
    }
}

//Cut a value to a column's size (intMax characters) so strict SQL mode doesn't reject the row.  Values
//are UTF-8: characters are counted, not bytes, and a character is never cut in two.
static std::string fTrunc(const std::string& strIn, std::size_t intMax) {
    std::size_t intChars = 0;
    for(std::size_t i = 0; i < strIn.size(); i++) {
        if((static_cast<unsigned char>(strIn[i]) & 0xC0) != 0x80) {   //The first byte of a character.
            if(intChars == intMax) {
                return strIn.substr(0, i);
            }
            intChars++;
        }
    }
    return strIn;
}

//Text as valid UTF-8: valid UTF-8 is kept as it is; any other byte is taken as a Latin-1 character (the
//most likely meaning of text whose character set wasn't given or couldn't be converted).
static std::string fValidUtf8(const std::string& strIn) {
    std::string strOut;
    strOut.reserve(strIn.size());
    for(std::size_t i = 0; i < strIn.size(); ) {
        const unsigned char c = strIn[i];
        int intLen = c < 0x80 ? 1 : (c & 0xE0) == 0xC0 ? 2 : (c & 0xF0) == 0xE0 ? 3 : (c & 0xF8) == 0xF0 ? 4 : 0;
        bool bValid = intLen > 0 && i + intLen <= strIn.size() && !(intLen == 2 && c < 0xC2) && !(c > 0xF4);
        for(int k = 1; bValid && k < intLen; k++) {
            bValid = (static_cast<unsigned char>(strIn[i + k]) & 0xC0) == 0x80;
        }
        if(bValid && intLen == 3) {   //No overlong forms or UTF-16 surrogates.
            const unsigned char c1 = strIn[i + 1];
            bValid = !(c == 0xE0 && c1 < 0xA0) && !(c == 0xED && c1 >= 0xA0);
        } else if(bValid && intLen == 4) {
            const unsigned char c1 = strIn[i + 1];
            bValid = !(c == 0xF0 && c1 < 0x90) && !(c == 0xF4 && c1 >= 0x90);
        }
        if(bValid) {
            strOut.append(strIn, i, intLen);
            i += intLen;
        } else {
            strOut += static_cast<char>(0xC0 | (c >> 6));
            strOut += static_cast<char>(0x80 | (c & 0x3F));
            i++;
        }
    }
    return strOut;
}

//Quoted, escaped SQL string value, cut to intMax characters.
static std::string fSqlStr(MYSQL* mconnect, const std::string& strIn, std::size_t intMax) {
    return "'" + fSqlEscape(mconnect, fTrunc(strIn, intMax)) + "'";
}

//Run a statement for the indexer; logs and returns false on an SQL error.
static bool fIndexQuery(MYSQL* mconnect, const std::string& strPUID, const std::string& strQuery) {
    if(mysql_query(mconnect, strQuery.c_str()) != 0) {
        fWriteLog(strPUID + " RECV  SQL Error: " + std::string(mysql_error(mconnect)) + "\nQuery: " + strQuery + "\n", "/var/log/primal/primal.log");
        return false;
    }
    return true;
}

//This server's active receivers (the same ones fStartReceivers starts).
static std::vector<RecvConf> fLoadThisServerReceivers(MYSQL* mconnect) {
    std::vector<RecvConf> vecRecs;
    std::string strQuery = "SELECT conf_rec_id, rec_type, rec_dir, error_dir, rec_aet, rec_time_out FROM conf_rec WHERE active = 1 AND conf_name NOT LIKE '!%' AND "
                         + fThisServerRecCondition(mconnect) + ";";
    if(!fIndexQuery(mconnect, "", strQuery)) {
        return vecRecs;
    }
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(result) {
        MYSQL_ROW row;
        while((row = mysql_fetch_row(result))) {
            RecvConf rec;
            rec.strId = fRowStr(row, 0);
            rec.strType = fRowStr(row, 1);
            rec.strRecDir = fRowStr(row, 2);
            rec.strErrorDir = fRowStr(row, 3);
            rec.strAET = fRowStr(row, 4);
            trim(rec.strRecDir);
            trim(rec.strErrorDir);
            rec.intTimeout = std::max(1, atoi(fRowStr(row, 5).c_str()));
            vecRecs.push_back(rec);
        }
        mysql_free_result(result);
    }
    return vecRecs;
}

//----- Disk space guard, the parts that read the database (see "Disk space guard" near the top).
static void fDiskConfig(MYSQL* mconnect) {
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT conf_name, conf_value FROM config WHERE conf_name IN ('disk_stop_pct', 'disk_resume_pct', 'disk_prune_pct', 'disk_override');", vecRows)) {
        return;
    }
    std::map<std::string, std::string> mapConf;
    for(const auto& row : vecRows) {
        if(row.size() >= 2) {
            mapConf[row[0]] = row[1];
        }
    }
    auto number = [](const std::string& strValue, int intMin, int intMax, int intDefault) {
        std::string strTrim = strValue;
        trim(strTrim);
        if(strTrim.empty() || strTrim.size() > 3 || !std::all_of(strTrim.begin(), strTrim.end(), [](unsigned char c) { return std::isdigit(c); })) {
            return intDefault;
        }
        const int intValue = std::stoi(strTrim);
        return (intValue < intMin || intValue > intMax) ? intDefault : intValue;
    };
    const int intStop = number(mapConf["disk_stop_pct"], 1, 100, 95);
    int intResume = number(mapConf["disk_resume_pct"], 1, 100, 90);
    if(intResume >= intStop) {
        fLogOnce("disk:resume:" + std::to_string(intResume) + ":" + std::to_string(intStop), "DISK  disk_resume_pct (" + std::to_string(intResume)
                 + ") must be below disk_stop_pct (" + std::to_string(intStop) + "); using " + std::to_string(std::max(1, intStop - 5)) + ".");
        intResume = std::max(1, intStop - 5);
    }
    if(intStop != g_intDiskStopPct || intResume != g_intDiskResumePct) {
        fWriteLog("DISK  PRIMAL stops when a disk it uses is " + std::to_string(intStop) + "% full, and carries on once it is below " + std::to_string(intResume) + "%.",
                  "/var/log/primal/primal.log");
    }
    g_intDiskStopPct = intStop;
    g_intDiskResumePct = intResume;
    g_intDiskPrunePct = number(mapConf["disk_prune_pct"], 0, 100, 80);
    const bool bOverride = (number(mapConf["disk_override"], 0, 1, 0) == 1);
    if(bOverride != g_bDiskOverride) {
        fWriteLog(bOverride ? "DISK  Override on (Keep running): PRIMAL carries on even with a disk at the stop level, until no disk is."
                            : "DISK  Override off: PRIMAL stops again when a disk reaches the stop level.", "/var/log/primal/primal.log");
    }
    g_bDiskOverride = bOverride;
}

//The database's own folder (MariaDB's datadir), when it is on this machine; "" otherwise.
static std::string fDbDataDir(MYSQL* mconnect) {
    static std::mutex mtx;
    static std::string strDir;
    static bool bRead = false;
    std::lock_guard<std::mutex> lock(mtx);
    if(!bRead) {
        const std::string& strHost = mainDB.DBHOST;
        if(strHost.empty() || strHost == "localhost" || strHost == "127.0.0.1" || strHost == "::1") {
            std::vector<std::vector<std::string>> vecRows;
            if(fQueryRows(mconnect, "SELECT @@datadir;", vecRows) && !vecRows.empty() && !vecRows[0].empty()) {
                strDir = vecRows[0][0];
            }
        }
        bRead = true;
    }
    return strDir;
}

//Whether the receiver's folders that a received study goes through have room, and the database's disk: its
//processing and outbound folders, and with bInbound its receive folder too (receiving; processing doesn't
//add there).  strWaiting is what waits if not; strWhy says why.
static bool fRecHasRoom(MYSQL* mconnect, const std::string& strRecID, bool bInbound, const std::string& strWaiting, std::string& strWhy) {
    strWhy.clear();
    if(strRecID.empty() || !std::all_of(strRecID.begin(), strRecID.end(), [](unsigned char c) { return std::isdigit(c); })) {
        return true;
    }
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT rec_dir, proc_dir, out_dir, conf_name FROM conf_rec WHERE conf_rec_id = " + strRecID + ";", vecRows)
       || vecRows.empty() || vecRows[0].size() < 4) {
        return true;
    }
    const auto& row = vecRows[0];
    const std::string strName = "receiver " + strRecID + " (" + row[3] + ")";
    bool bRoom = true;
    auto check = [&](const std::string& strDir, const std::string& strUse) {
        std::string strThisWhy;
        if(!strDir.empty() && !fDiskRoom(strDir, strUse, &strThisWhy, strWaiting) && bRoom) {
            bRoom = false;
            strWhy = strThisWhy;
        }
    };
    if(bInbound) {
        check(row[0], strName + " receive folder");
    }
    check(row[1], strName + " processing folder");
    check(row[2], strName + " outbound folder");
    check(fDbDataDir(mconnect), "the database (MariaDB)");   //New studies add database rows.
    return bRoom;
}

//Directory receivers (rec_type 2) waiting for room: fIndexReceivers doesn't take new files from them.
static std::mutex g_mtxPausedDirRecs;
static std::set<std::string> g_setPausedDirRecs;
static bool fDirRecPaused(const std::string& strRecID) {
    std::lock_guard<std::mutex> lock(g_mtxPausedDirRecs);
    return g_setPausedDirRecs.count(strRecID) > 0;
}

//The disk watch, from the end receive thread every 15 seconds: reads the disk_* settings, stops the listener
//of a receiver whose disks have no room and starts it again once they have, pauses directory receivers the
//same way, looks at every other folder PRIMAL writes to (sent, hold, error, archive folders, logs), and
//writes disk_status for the web pages.
static void fDiskWatch(MYSQL* mconnect) {
    static time_t tLast = 0;
    const time_t tNow = time(nullptr);
    if(do_shutdown || tNow - tLast < 15) {
        return;
    }
    tLast = tNow;
    fDiskConfig(mconnect);
    {
        std::lock_guard<std::mutex> lock(g_mtxDisk);
        for(auto& disk : g_mapDisks) {
            disk.second.setUses.clear();
            for(auto it = disk.second.mapWaiting.begin(); it != disk.second.mapWaiting.end(); ) {
                it = (tNow - it->second > 120) ? disk.second.mapWaiting.erase(it) : std::next(it);
            }
        }
    }

    //DICOM listeners.
    std::vector<std::string> vecRecIDs;
    {
        std::lock_guard<std::mutex> lock(g_mtxListeners);
        for(const auto& listener : g_mapListeners) {
            vecRecIDs.push_back(listener.first);
        }
    }
    for(const std::string& strRecID : vecRecIDs) {
        std::string strWhy;
        const bool bRoom = fRecHasRoom(mconnect, strRecID, true, "receiver " + strRecID + " (listener stopped)", strWhy);
        std::lock_guard<std::mutex> lock(g_mtxListeners);
        auto it = g_mapListeners.find(strRecID);
        if(it == g_mapListeners.end() || do_shutdown) {
            continue;
        }
        Listener& listener = it->second;
        if(!bRoom && !listener.bPaused) {
            fWriteLog("RECV  Stopping receiver " + strRecID + "'s listener (port " + listener.strPort + "): " + strWhy + ".", "/var/log/primal/primal.log");
            fStopListener(listener);
            listener.bPaused = true;
        } else if(bRoom && listener.bPaused) {
            fWriteLog("RECV  Starting receiver " + strRecID + "'s listener again: its disks have room.", "/var/log/primal/primal.log");
            listener.bPaused = false;
            fLaunchListener(listener);
        }
    }

    //Directory receivers, and everything else this server's receivers keep.
    std::set<std::string> setPausedDir;
    for(const RecvConf& rec : fLoadThisServerReceivers(mconnect)) {
        if(rec.strType == "2") {
            std::string strWhy;
            if(!fRecHasRoom(mconnect, rec.strId, true, "receiver " + rec.strId + " (not taking files)", strWhy)) {
                setPausedDir.insert(rec.strId);
            }
        }
    }
    {
        std::lock_guard<std::mutex> lock(g_mtxPausedDirRecs);
        for(const std::string& strRecID : setPausedDir) {
            if(!g_setPausedDirRecs.count(strRecID)) {
                fWriteLog("RECV  Receiver " + strRecID + " stops taking files from its folder until its disks have room.", "/var/log/primal/primal.log");
            }
        }
        for(const std::string& strRecID : g_setPausedDirRecs) {
            if(!setPausedDir.count(strRecID)) {
                fWriteLog("RECV  Receiver " + strRecID + " takes files from its folder again: its disks have room.", "/var/log/primal/primal.log");
            }
        }
        g_setPausedDirRecs = setPausedDir;
    }
    std::vector<std::vector<std::string>> vecDirs;
    if(fQueryRows(mconnect, "SELECT conf_rec_id, conf_name, rec_dir, proc_dir, out_dir, sent_dir, hold_dir, error_dir FROM conf_rec WHERE active = 1 AND conf_name NOT LIKE '!%' AND "
                            + fThisServerRecCondition(mconnect) + ";", vecDirs)) {
        static const char* arrUse[] = { "receive folder", "processing folder", "outbound folder", "sent folder", "hold folder", "error folder" };
        for(const auto& row : vecDirs) {
            for(size_t i = 2; i < row.size() && i < 8; i++) {
                if(!row[i].empty()) {
                    fDiskRoom(row[i], "receiver " + row[0] + " (" + row[1] + ") " + arrUse[i - 2]);
                }
            }
        }
    }
    std::vector<std::vector<std::string>> vecArc;
    if(fQueryRows(mconnect, "SELECT send_name, send_arc_dir FROM conf_send WHERE send_type = '4' AND active = 1;", vecArc)) {
        for(const auto& row : vecArc) {
            if(row.size() >= 2 && !row[1].empty()) {
                fDiskRoom(row[1], "archive " + row[0]);
            }
        }
    }
    fDiskRoom("/var/log/primal", "logs");
    if(!fDbDataDir(mconnect).empty()) {
        fDiskRoom(fDbDataDir(mconnect), "the database (MariaDB)");
    }

    //Stopped or running: say so when it changes.  An override ends by itself once no disk is at the stop level.
    {
        static bool bWasStopped = false;
        bool bAnyFull = false;
        {
            std::lock_guard<std::mutex> lock(g_mtxDisk);
            for(const auto& disk : g_mapDisks) {
                bAnyFull = bAnyFull || disk.second.bFull;
            }
        }
        std::string strWhy;
        const bool bStopped = fDiskStopped(&strWhy);
        if(bStopped && !bWasStopped) {
            fWriteLog("DISK  ERROR: " + strWhy + ".  Receiving, processing, sending, requests and retention wait.", "/var/log/primal/primal.log");
            fQueueMail(mconnect, "disk", "PRIMAL on " + fServerName() + " stopped: a disk is full",
                       "PRIMAL on " + fServerName() + " has stopped receiving, processing, sending, requests and retention:\n\n  " + strWhy
                       + ".\n\nIt carries on by itself once every disk it uses is below " + std::to_string(g_intDiskResumePct)
                       + "% full.  Server Overview shows the disks, and has Keep running to carry on anyway.  Another email follows when it carries on.\n");
        } else if(!bStopped && bWasStopped) {
            fWriteLog("DISK  PRIMAL carries on: " + std::string(g_bDiskOverride ? "overridden (Keep running)." : "every disk is below the resume level."),
                      "/var/log/primal/primal.log");
            fQueueMail(mconnect, "disk", "PRIMAL on " + fServerName() + " carries on",
                       "PRIMAL on " + fServerName() + " carries on: " + std::string(g_bDiskOverride ? "Keep running was turned on." : "every disk it uses is below the resume level.") + "\n");
        }
        bWasStopped = bStopped;
        if(g_bDiskOverride && !bAnyFull) {
            fProcQuery(mconnect, "UPDATE config SET conf_value = '0' WHERE conf_name = 'disk_override';");
            g_bDiskOverride = false;
            fWriteLog("DISK  Override off: no disk is at the stop level any more.", "/var/log/primal/primal.log");
        }
    }

    //disk_status, for the web pages.
    std::vector<DiskState> vecStates;
    {
        std::lock_guard<std::mutex> lock(g_mtxDisk);
        for(const auto& disk : g_mapDisks) {
            vecStates.push_back(disk.second);
        }
    }
    const std::string strServer = fSqlEscape(mconnect, fServerName());
    for(const DiskState& state : vecStates) {
        std::string strUses, strWaiting;
        for(const std::string& strUse : state.setUses) {
            strUses += (strUses.empty() ? "" : "; ") + strUse;
        }
        for(const auto& waiting : state.mapWaiting) {
            strWaiting += (strWaiting.empty() ? "" : "; ") + waiting.first;
        }
        const std::string strQuery = "REPLACE INTO disk_status SET servername = '" + strServer + "', mount = " + fSqlStr(mconnect, state.strMount, 256)
                                   + ", pct = " + std::to_string(std::min(100, std::max(0, state.intPct))) + ", free_mb = " + std::to_string(state.intFreeMB)
                                   + ", is_full = " + (state.bFull ? "1" : "0") + ", uses = " + fSqlStr(mconnect, strUses, 1024)
                                   + ", paused = " + fSqlStr(mconnect, strWaiting, 1024) + ", tchecked = NOW();";
        if(mysql_query(mconnect, strQuery.c_str()) != 0) {
            //Before primal_db upgrade has added the table, or with the database's own disk full: say so once.
            fLogOnce("disk_status:sql", "DISK  disk_status can't be written: " + std::string(mysql_error(mconnect)));
            return;
        }
    }
    //Disks no longer used (a folder moved elsewhere) drop off after a while.
    mysql_query(mconnect, ("DELETE FROM disk_status WHERE servername = '" + strServer + "' AND tchecked < NOW() - INTERVAL 10 MINUTE;").c_str());
}

//True for a study folder name: <rec_id>_<YYYYMMDD>_<HHMMSSmmm>.
static bool fIsPUIDFolderName(const std::string& strName, const std::string& strRecId) {
    const std::string strPrefix = strRecId + "_";
    if(strName.size() != strPrefix.size() + 18 || strName.compare(0, strPrefix.size(), strPrefix) != 0) {
        return false;
    }
    for(std::size_t i = strPrefix.size(); i < strName.size(); i++) {
        bool bSep = (i == strPrefix.size() + 8);
        if(bSep ? strName[i] != '_' : !std::isdigit(static_cast<unsigned char>(strName[i]))) {
            return false;
        }
    }
    return true;
}

//A new PUID, in the same form storescp uses: <rec_id>_<YYYYMMDD>_<HHMMSSmmm>.
static std::string fNewPUID(const std::string& strRecId) {
    auto now = std::chrono::system_clock::now();
    std::time_t t = std::chrono::system_clock::to_time_t(now);
    int intMs = static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count() % 1000);
    std::tm tmNow;
    localtime_r(&t, &tmNow);
    char buffer[64];
    std::snprintf(buffer, sizeof(buffer), "%04d%02d%02d_%02d%02d%02d%03d", tmNow.tm_year + 1900, tmNow.tm_mon + 1, tmNow.tm_mday,
                  tmNow.tm_hour, tmNow.tm_min, tmNow.tm_sec, intMs);
    return strRecId + "_" + buffer;
}

//Seconds since a file was last modified (a large number if it can't be read).
static long long fFileAgeSeconds(const fs::path& filePath) {
    std::error_code ec;
    auto ft = fs::last_write_time(filePath, ec);
    if(ec) {
        return 1LL << 40;
    }
    return std::chrono::duration_cast<std::chrono::seconds>(fs::file_time_type::clock::now() - ft).count();
}

//The values PRIMAL records from DICOM files, read many at a time: one result per file, in the same order.
struct DcmInfoResult {
    DcmInfo info;
    bool bOK = false;
    std::string strError;       //Why not: it can't be read as DICOM, or it has no Study or SOP Instance UID.
};
static std::vector<DcmInfoResult> fReadDcmInfos(const std::vector<fs::path>& vecFiles) {
    static const std::vector<TagKey> vecTags = { TAG_SpecificCharacterSet, TAG_StudyInstanceUID, TAG_SeriesInstanceUID, TAG_SOPInstanceUID, TAG_StudyDescription,
        TAG_AccessionNumber, TAG_PatientName, TAG_PatientID, TAG_PatientBirthDate, TAG_SeriesDescription, TAG_StudyDate, TAG_StudyTime, TAG_Modality,
        TAG_SourceApplicationEntityTitle };
    //The database is UTF-8: the files' text is converted from their Specific Character Set.
    const std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecFiles, vecTags, true);
    std::vector<DcmInfoResult> vecResults(vecFiles.size());
    for(std::size_t i = 0; i < vecFiles.size(); i++) {
        const DcmDoc& doc = vecDocs[i];
        DcmInfoResult& result = vecResults[i];
        if(!doc.bOK) {
            result.strError = doc.strError;
            continue;
        }
        if(!doc.bUtf8) {
            //An unknown or missing character set with non-ASCII text: fValidUtf8 below reads any byte that isn't
            //UTF-8 as Latin-1.
            std::string strCharset;
            fGetDcmValue(doc.vecData, TAG_SpecificCharacterSet, strCharset);
            fLogOnce("charset " + strCharset, "RECV  Cannot convert text in Specific Character Set '" + strCharset + "' to UTF-8 (first seen in "
                     + vecFiles[i].string() + "): bytes that aren't UTF-8 are read as Latin-1.");
        }
        auto get = [](const std::vector<DcmElem>& vecData, const TagKey& key) {
            std::string strValue;
            fGetDcmValue(vecData, key, strValue);
            trim(strValue);
            return fValidUtf8(strValue);
        };
        DcmInfo& info = result.info;
        info.strSIUID = get(doc.vecData, TAG_StudyInstanceUID);
        info.strSERUID = get(doc.vecData, TAG_SeriesInstanceUID);
        info.strSOPIUID = get(doc.vecData, TAG_SOPInstanceUID);
        info.strStudyDesc = get(doc.vecData, TAG_StudyDescription);
        info.strAccn = get(doc.vecData, TAG_AccessionNumber);
        info.strPName = get(doc.vecData, TAG_PatientName);
        info.strMRN = get(doc.vecData, TAG_PatientID);
        info.strDOB = get(doc.vecData, TAG_PatientBirthDate);
        info.strSeriesDesc = get(doc.vecData, TAG_SeriesDescription);
        info.strStudyDate = get(doc.vecData, TAG_StudyDate);
        info.strStudyTime = get(doc.vecData, TAG_StudyTime);
        info.strModality = get(doc.vecData, TAG_Modality);
        info.strSourceAET = get(doc.vecMeta, TAG_SourceApplicationEntityTitle);   //Sending AE title; storescp writes it into the meta header.
        info.strXfer = fValidUtf8(doc.strXfer);
        if(info.strSIUID.empty() || info.strSOPIUID.empty()) {
            result.strError = "no StudyInstanceUID or SOPInstanceUID";
            continue;
        }
        result.bOK = true;
    }
    return vecResults;
}

//Record one received file.  All of a file's rows are written in one transaction: if anything fails
//nothing is kept, and the file is tried again on the next pass.  A SOP Instance UID already recorded
//for this study (a resent image) only updates the image row, so the counts aren't increased twice.
static bool fRecordImage(MYSQL* mconnect, const RecvConf& rec, const std::string& strPUID, const fs::path& dirPath,
                         const std::string& strFilename, const DcmInfo& d) {
    const std::string strServer = fSqlStr(mconnect, fServerName(), 64);
    const std::string strPUIDSql = fSqlStr(mconnect, strPUID, 32);
    const std::string strLocation = fSqlStr(mconnect, dirPath.string(), 256);
    //Organization: the last 3 characters of the accession number.
    const std::string strOrg = d.strAccn.size() > 3 ? d.strAccn.substr(d.strAccn.size() - 3) : d.strAccn;
    //Patient name as stored: family^given (the first two components).
    std::string strFamily = d.strPName, strGiven;
    std::size_t posCaret = d.strPName.find('^');
    if(posCaret != std::string::npos) {
        strFamily = d.strPName.substr(0, posCaret);
        strGiven = d.strPName.substr(posCaret + 1);
        strGiven = strGiven.substr(0, strGiven.find('^'));
    }
    const std::string strPNameKey = strFamily + "^" + strGiven;
    //Dates: DICOM YYYYMMDD.  patient.dob is part of the primary key and can't be empty, so an empty or
    //invalid date of birth is stored as 1900-01-01, a date no living patient has (dob is a DATE column).
    auto isDate = [](const std::string& s) {
        return s.size() == 8 && std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isdigit(c); });
    };
    const std::string strDOB = isDate(d.strDOB) ? d.strDOB.substr(0, 4) + "-" + d.strDOB.substr(4, 2) + "-" + d.strDOB.substr(6, 2) : "1900-01-01";
    std::string strStudyDate = "NULL";
    if(isDate(d.strStudyDate)) {
        std::string strTime = "00:00:00";
        if(d.strStudyTime.size() >= 6 && std::all_of(d.strStudyTime.begin(), d.strStudyTime.begin() + 6, [](unsigned char c) { return std::isdigit(c); })) {
            strTime = d.strStudyTime.substr(0, 2) + ":" + d.strStudyTime.substr(2, 2) + ":" + d.strStudyTime.substr(4, 2);
        }
        strStudyDate = "'" + d.strStudyDate.substr(0, 4) + "-" + d.strStudyDate.substr(4, 2) + "-" + d.strStudyDate.substr(6, 2) + " " + strTime + "'";
    }

    if(!fIndexQuery(mconnect, strPUID, "START TRANSACTION;")) {
        return false;
    }
    auto fail = [&]() {
        mysql_query(mconnect, "ROLLBACK;");
        return false;
    };

    //Image first: a duplicate tells us not to count this file again.
    if(!fIndexQuery(mconnect, strPUID, "INSERT INTO image SET SOPIUID=" + fSqlStr(mconnect, d.strSOPIUID, 68) + ", SERIUID=" + fSqlStr(mconnect, d.strSERUID, 68)
                    + ", puid=" + strPUIDSql + ", servername=" + strServer + ", ifilename=" + fSqlStr(mconnect, strFilename, 128) + ", idate=NOW(), ilocation=" + strLocation
                    + ", TransferSyntaxUID=" + fSqlStr(mconnect, d.strXfer, 64)
                    + " ON DUPLICATE KEY UPDATE ifilename=VALUES(ifilename), ilocation=VALUES(ilocation), idate=NOW();")) {
        return fail();
    }
    if(mysql_affected_rows(mconnect) != 1) {
        fWriteLog(strPUID + " RECV  " + strFilename + " repeats SOP Instance UID " + d.strSOPIUID + ", already recorded for this study.", "/var/log/primal/primal.log");
        return fIndexQuery(mconnect, strPUID, "COMMIT;") || fail();
    }

    //Patient: an existing row matching name (family^given, as a prefix), date of birth, ID and organization.
    std::string strLike = strPNameKey;
    std::string strLikeEsc;
    for(char c : strLike) {
        if(c == '\\' || c == '%' || c == '_') {
            strLikeEsc += '\\';
        }
        strLikeEsc += c;
    }
    const std::string strPatientMatch = "dob='" + strDOB + "' AND pid=" + fSqlStr(mconnect, d.strMRN, 64) + " AND org=" + fSqlStr(mconnect, strOrg, 5);
    if(!fIndexQuery(mconnect, strPUID, "SELECT id FROM patient WHERE pname LIKE '" + fSqlEscape(mconnect, fTrunc(strLikeEsc, 193)) + "%' AND " + strPatientMatch + " LIMIT 1;")) {
        return fail();
    }
    std::string strUPID;
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(result) {
        MYSQL_ROW row = mysql_fetch_row(result);
        if(row) {
            strUPID = fRowStr(row, 0);
        }
        mysql_free_result(result);
    }
    if(strUPID.empty()) {
        if(!fIndexQuery(mconnect, strPUID, "INSERT INTO patient SET pname=" + fSqlStr(mconnect, strPNameKey, 194) + ", org=" + fSqlStr(mconnect, strOrg, 5)
                        + ", pid=" + fSqlStr(mconnect, d.strMRN, 64) + ", dob='" + strDOB + "' ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id);")) {
            return fail();
        }
        strUPID = std::to_string(mysql_insert_id(mconnect));
    }

    //Study (one row per organization and Study Instance UID), and its link to this PUID.
    if(!fIndexQuery(mconnect, strPUID, "INSERT INTO study SET SIUID=" + fSqlStr(mconnect, d.strSIUID, 68) + ", upid=" + strUPID + ", ServerName=" + strServer
                    + ", StudyDesc=" + fSqlStr(mconnect, d.strStudyDesc, 256) + ", StudyNumImg=1, AccessionNum=" + fSqlStr(mconnect, d.strAccn, 32)
                    + ", StudyDate=" + strStudyDate + ", StudyModType=" + fSqlStr(mconnect, d.strModality, 16) + ", org=" + fSqlStr(mconnect, strOrg, 16)
                    + " ON DUPLICATE KEY UPDATE StudyNumImg=StudyNumImg+1, ID=LAST_INSERT_ID(ID), upid=VALUES(upid), StudyDesc=VALUES(StudyDesc), AccessionNum=VALUES(AccessionNum), StudyDate=VALUES(StudyDate), StudyModType=VALUES(StudyModType);")) {
        return fail();
    }
    const std::string strStudyID = std::to_string(mysql_insert_id(mconnect));
    if(!fIndexQuery(mconnect, strPUID, "INSERT IGNORE INTO study_puid SET studyID=" + strStudyID + ", puid=" + strPUIDSql + ";")) {
        return fail();
    }

    //Series.
    if(!fIndexQuery(mconnect, strPUID, "INSERT INTO series SET SIUID=" + fSqlStr(mconnect, d.strSIUID, 68) + ", SERIUID=" + fSqlStr(mconnect, d.strSERUID, 68)
                    + ", puid=" + strPUIDSql + ", SeriesDesc=" + fSqlStr(mconnect, d.strSeriesDesc, 256) + ", Modality=" + fSqlStr(mconnect, d.strModality, 16)
                    + ", SeriesNumImg=1 ON DUPLICATE KEY UPDATE SeriesNumImg=SeriesNumImg+1, SIUID=VALUES(SIUID), SeriesDesc=VALUES(SeriesDesc), Modality=VALUES(Modality);")) {
        return fail();
    }

    //Group (see g_intGroupMinutes): another receive of this study on this receiver that is still receiving
    //or ended recently.  Only used when this PUID's receive row is created; it keeps its group after that.
    std::string strGroupSql = strPUIDSql;
    if(g_intGroupMinutes > 0) {
        if(!fIndexQuery(mconnect, strPUID, "SELECT COALESCE(group_puid, puid) FROM receive WHERE studyID=" + strStudyID + " AND rec_id=" + fSqlStr(mconnect, rec.strId, 20)
                        + " AND servername=" + strServer + " AND puid<>" + strPUIDSql + " AND COALESCE(tendrec, NOW()) >= NOW() - INTERVAL " + std::to_string(g_intGroupMinutes)
                        + " MINUTE ORDER BY tstartrec DESC, id DESC LIMIT 1;")) {
            return fail();
        }
        MYSQL_RES* resGroup = mysql_store_result(mconnect);
        if(resGroup) {
            MYSQL_ROW row = mysql_fetch_row(resGroup);
            if(row && row[0]) {
                strGroupSql = fSqlStr(mconnect, fRowStr(row, 0), 32);
            }
            mysql_free_result(resGroup);
        }
    }

    //Receive: created by the study's first file, counted up by the rest.  fEndReceive ends it.
    if(!fIndexQuery(mconnect, strPUID, "INSERT INTO receive SET puid=" + strPUIDSql + ", group_puid=" + strGroupSql + ", fullpath=" + strLocation + ", servername=" + strServer
                    + ", SIUID=" + fSqlStr(mconnect, d.strSIUID, 68) + ", upid=" + strUPID + ", studyID=" + strStudyID + ", rec_id=" + fSqlStr(mconnect, rec.strId, 20)
                    + ", tstartrec=NOW(), senderAET=" + fSqlStr(mconnect, d.strSourceAET, 128) + ", callingAET=" + fSqlStr(mconnect, rec.strAET, 32)
                    + ", rec_images=1 ON DUPLICATE KEY UPDATE rec_images=rec_images+1, studyID=VALUES(studyID), upid=VALUES(upid), SIUID=VALUES(SIUID);")) {
        return fail();
    }
    return fIndexQuery(mconnect, strPUID, "COMMIT;") || fail();
}

//Record the files in one study folder that aren't recorded yet.  Files modified in the last 2
//seconds may still be being written and are left for the next pass.
static void fIndexStudyFolder(MYSQL* mconnect, const RecvConf& rec, const fs::path& dirPath) {
    const std::string strPUID = dirPath.filename().string();
    std::vector<fs::path> vecFiles = fListDcmFiles(dirPath);
    if(vecFiles.empty()) {
        return;
    }
    std::set<std::string> setRecorded;
    if(!fIndexQuery(mconnect, strPUID, "SELECT ifilename FROM image WHERE puid=" + fSqlStr(mconnect, strPUID, 32) + " AND servername=" + fSqlStr(mconnect, fServerName(), 64) + ";")) {
        return;
    }
    MYSQL_RES* result = mysql_store_result(mconnect);
    if(result) {
        MYSQL_ROW row;
        while((row = mysql_fetch_row(result))) {
            setRecorded.insert(fRowStr(row, 0));
        }
        mysql_free_result(result);
    }
    std::vector<fs::path> vecNew;
    for(const fs::path& filePath : vecFiles) {
        if(!setRecorded.count(filePath.filename().string()) && fFileAgeSeconds(filePath) >= 2) {
            vecNew.push_back(filePath);
        }
    }
    int intRecorded = 0;
    const std::vector<DcmInfoResult> vecInfos = fReadDcmInfos(vecNew);
    for(std::size_t i = 0; i < vecNew.size(); i++) {
        const fs::path& filePath = vecNew[i];
        if(!vecInfos[i].bOK) {
            fLogOnce("read:" + filePath.string(), strPUID + " RECV  Cannot read " + filePath.string() + ": " + vecInfos[i].strError + "  It is not recorded (will keep trying until the study ends).");
            continue;
        }
        if(fRecordImage(mconnect, rec, strPUID, dirPath, filePath.filename().string(), vecInfos[i].info)) {
            intRecorded++;
        }
    }
    if(intRecorded > 0) {
        fWriteLog(strPUID + " RECV  Recorded " + std::to_string(intRecorded) + " new file(s) in " + dirPath.string() + ".", "/var/log/primal/primal.log");
    }
}

//Names of files that are still being copied (partial uploads) or hidden.
static bool fIsTempFileName(const std::string& strName) {
    if(strName.empty() || strName[0] == '.' || strName.rfind("~$", 0) == 0 || strName.back() == '~') {
        return true;
    }
    std::string strLower = strName;
    std::transform(strLower.begin(), strLower.end(), strLower.begin(), [](unsigned char c) { return std::tolower(c); });
    for(const char* strSuffix : { ".part", ".partial", ".tmp", ".temp", ".filepart", ".crdownload", ".lock" }) {
        std::string s(strSuffix);
        if(strLower.size() > s.size() && strLower.compare(strLower.size() - s.size(), s.size(), s) == 0) {
            return true;
        }
    }
    return false;
}

//Move one file; across filesystems (EXDEV, e.g. an SMB or NFS mount) copy it and remove the original.
static bool fMoveFile(const fs::path& fromPath, const fs::path& toPath, std::string& strError) {
    std::error_code ec;
    fs::rename(fromPath, toPath, ec);
    if(!ec) {
        return true;
    }
    if(ec != std::errc::cross_device_link) {
        strError = ec.message();
        return false;
    }
    fs::copy_file(fromPath, toPath, fs::copy_options::none, ec);
    if(ec) {
        strError = "copy across filesystems failed: " + ec.message();
        fs::remove(toPath, ec);
        return false;
    }
    fs::remove(fromPath, ec);
    return true;
}

//A target path in dirPath that doesn't exist yet: strName, or strName with _1, _2 ... before the extension.
static fs::path fUniquePath(const fs::path& dirPath, const std::string& strName) {
    fs::path target = dirPath / strName;
    std::string strStem = fs::path(strName).stem().string(), strExt = fs::path(strName).extension().string();
    for(int i = 1; fs::exists(target); i++) {
        target = dirPath / (strStem + "_" + std::to_string(i) + strExt);
    }
    return target;
}

//Kind of archive a dropped file is, from its name: "zip", "tar" (also compressed .tar.gz/.tgz/.tar.bz2/
//.tar.xz), "gz" (a single gzipped file), or "" if it isn't one.
static std::string fArchiveKind(const fs::path& filePath) {
    std::string strName = filePath.filename().string();
    std::transform(strName.begin(), strName.end(), strName.begin(), [](unsigned char c) { return std::tolower(c); });
    auto endsWith = [&](const char* s) {
        std::string strSuffix(s);
        return strName.size() > strSuffix.size() && strName.compare(strName.size() - strSuffix.size(), strSuffix.size(), strSuffix) == 0;
    };
    if(endsWith(".zip")) {
        return "zip";
    }
    for(const char* s : { ".tar", ".tar.gz", ".tgz", ".tar.bz2", ".tbz2", ".tbz", ".tar.xz", ".txz" }) {
        if(endsWith(s)) {
            return "tar";
        }
    }
    if(endsWith(".gz")) {
        return "gz";
    }
    return "";
}

//Move a dropped file that can't be used into <error_dir>/<rec_id>_unreadable/, logging why.
static void fMoveToErrorDir(const RecvConf& rec, const fs::path& filePath, const std::string& strReason) {
    if(rec.strErrorDir.empty()) {
        fLogOnce("unreadable:" + filePath.string(), rec.strId + " RECV  " + filePath.string() + ": " + strReason + ".  Receiver " + rec.strId + " has no error_dir; leaving it.");
        return;
    }
    std::error_code ec;
    fs::path errDir = fs::path(rec.strErrorDir) / (rec.strId + "_unreadable");
    fs::create_directory(errDir, ec);
    fs::path target = fUniquePath(errDir, filePath.filename().string());
    std::string strMoveError;
    if(fMoveFile(filePath, target, strMoveError)) {
        fWriteLog(rec.strId + " RECV  " + filePath.string() + ": " + strReason + "; moved to " + target.string() + ".", "/var/log/primal/primal.log");
    } else {
        fLogOnce("unreadable:" + filePath.string(), rec.strId + " RECV  Cannot move " + filePath.string() + " to " + target.string() + ": " + strMoveError);
    }
}

//Unpack a dropped archive into a new folder beside it, "<archive name>.unpacked", and remove the archive.
//Its contents are then picked up like any dropped files (so an archive of reports dropped with a
//study's images still goes with them).  The unpacking tools run without a shell.  Symlinks and
//special files that come out of an archive are deleted, so an archive can't point prim_server at
//other files on the server.  An archive that can't be unpacked goes to the error folder.
static void fUnpackArchive(const RecvConf& rec, const fs::path& archivePath) {
    const std::string strKind = fArchiveKind(archivePath);
    std::error_code ec;
    fs::path destDir = archivePath.parent_path() / (archivePath.filename().string() + ".unpacked");
    for(int i = 1; fs::exists(destDir); i++) {
        destDir = archivePath.parent_path() / (archivePath.filename().string() + ".unpacked_" + std::to_string(i));
    }
    fs::create_directories(destDir, ec);
    if(ec) {
        fLogOnce("unpack:" + archivePath.string(), rec.strId + " RECV  Cannot create " + destDir.string() + ": " + ec.message());
        return;
    }
    std::string strOutput;
    int intExit = -1;
    if(strKind == "zip") {
        intExit = fRunCommand({ "/usr/bin/unzip", "-q", "-n", archivePath.string(), "-d", destDir.string() }, strOutput);
    } else if(strKind == "tar") {
        intExit = fRunCommand({ "/usr/bin/tar", "-xf", archivePath.string(), "-C", destDir.string(), "--no-same-owner", "--no-same-permissions" }, strOutput);
    } else if(strKind == "gz") {
        fs::path copyPath = destDir / archivePath.filename();
        fs::copy_file(archivePath, copyPath, ec);
        intExit = ec ? -1 : fRunCommand({ "/usr/bin/gzip", "-d", copyPath.string() }, strOutput);
        if(ec) {
            strOutput = ec.message();
        }
    }
    if(intExit != 0) {
        fs::remove_all(destDir, ec);
        fMoveToErrorDir(rec, archivePath, "cannot unpack " + strKind + " archive (exit " + std::to_string(intExit) + "): " + fFirstLine(strOutput));
        return;
    }
    //Keep only plain files and folders from the archive.
    int intRemoved = 0, intFiles = 0;
    std::vector<fs::path> vecRemove;
    for(auto it = fs::recursive_directory_iterator(destDir, fs::directory_options::skip_permission_denied, ec); !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
        if(it->is_symlink() || (!it->is_regular_file() && !it->is_directory())) {
            vecRemove.push_back(it->path());
            if(it->is_directory()) {
                it.disable_recursion_pending();
            }
        } else if(it->is_regular_file()) {
            intFiles++;
        }
    }
    for(const fs::path& p : vecRemove) {
        fs::remove(p, ec);
        intRemoved++;
    }
    fs::remove(archivePath, ec);
    fWriteLog(rec.strId + " RECV  Unpacked " + archivePath.string() + " (" + std::to_string(intFiles) + " file(s)) into " + destDir.string() + "."
              + (intRemoved ? "  Removed " + std::to_string(intRemoved) + " link(s) or special file(s) from it." : ""), "/var/log/primal/primal.log");
}

//Directory receivers: remove subfolders of rec_dir that are empty and haven't changed for lngSettle
//seconds (a sender may create a folder before copying into it).  Kept: rec_dir itself, study folders,
//the error folder, symlinks, and folders on another filesystem (mount points).  A folder that must
//stay, such as a fixed upload folder, can hold a hidden file (e.g. .keep), which the intake ignores.
//A parent left empty goes on a later pass, once it too has been unchanged that long.
static void fRemoveEmptyDropFolders(const RecvConf& rec, long long lngSettle) {
    const fs::path recDir(rec.strRecDir);
    struct stat stRecDir;
    if(stat(recDir.c_str(), &stRecDir) != 0) {
        return;
    }
    std::vector<fs::path> vecDirs;
    std::error_code ec;
    for(auto it = fs::recursive_directory_iterator(recDir, fs::directory_options::skip_permission_denied, ec); !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
        const fs::path& p = it->path();
        if(it->is_symlink() || !it->is_directory()) {
            continue;
        }
        struct stat stDir;
        if((it.depth() == 0 && fIsPUIDFolderName(p.filename().string(), rec.strId))
           || (!rec.strErrorDir.empty() && p.string().rfind(rec.strErrorDir, 0) == 0)
           || lstat(p.c_str(), &stDir) != 0 || stDir.st_dev != stRecDir.st_dev) {
            it.disable_recursion_pending();
            continue;
        }
        vecDirs.push_back(p);
    }
    //Deepest first, so a folder's empty subfolders are checked before it.
    std::sort(vecDirs.begin(), vecDirs.end(), [](const fs::path& a, const fs::path& b) { return a.string().size() > b.string().size(); });
    std::vector<std::string> vecRemoved;
    for(const fs::path& dirPath : vecDirs) {
        if(fs::is_empty(dirPath, ec) && !ec && fFileAgeSeconds(dirPath) >= lngSettle && fs::remove(dirPath, ec) && !ec) {
            vecRemoved.push_back(dirPath.lexically_relative(recDir).string());
        }
    }
    if(!vecRemoved.empty()) {
        std::string strList;
        for(const std::string& strDir : vecRemoved) {
            strList += (strList.empty() ? "" : ", ") + strDir;
        }
        fWriteLog(rec.strId + " RECV  Removed " + std::to_string(vecRemoved.size()) + " empty folder(s) from " + recDir.string() + ": " + strList + ".", "/var/log/primal/primal.log");
    }
}

//Directory receivers: move files that have finished arriving in rec_dir (or any subfolder of it) into
//study folders.  A file is finished when it hasn't changed for rec_time_out seconds (at least 5).
//  - DICOM files are grouped by Study Instance UID: into the folder of that study's receive if it is
//    still open, otherwise into a new <PUID> folder, and named <SOPInstanceUID>.dcm.
//  - Other files (a readme, a PDF report...) travel with the DICOM files they were dropped with: they
//    go into the study folder of the DICOM files in the same folder, or else in a folder below it
//    (unpacked archives), or else in the nearest parent folder below rec_dir (files in a subfolder
//    never join unrelated drops in rec_dir itself).  If that held more than one study, each gets a copy.  They keep
//    their names; one ending in .dcm gets .notdicom added, since every .dcm file is treated as an image.
//    While anything in their folder is still arriving they wait.  A file with no DICOM files to go
//    with goes to <error_dir>/<rec_id>_unreadable/.
//  - Archives (.zip, .tar, .tar.gz, .tgz, .tar.bz2, .tar.xz, .gz) are unpacked first (fUnpackArchive).
//  - Symlinks are ignored.
//Moved files have their time set to now, so fEndReceive waits rec_time_out from the last file added.
static void fIntakeDropFiles(MYSQL* mconnect, const RecvConf& rec) {
    const long long lngSettle = std::max(rec.intTimeout, 5);
    const fs::path recDir(rec.strRecDir);
    const std::string strErrorDir = rec.strErrorDir;
    std::error_code ec;

    //Which study folders each drop folder's DICOM files went into ("<rec_id>|<folder>" -> PUIDs), kept
    //across passes so a non-DICOM file arriving after its images can still join them.  Studies whose
    //folder has left rec_dir (the receive ended) are dropped.
    static std::map<std::string, std::set<std::string>> mapDirStudies;
    for(auto it = mapDirStudies.begin(); it != mapDirStudies.end(); ) {
        if(it->first.rfind(rec.strId + "|", 0) == 0) {
            for(auto itPUID = it->second.begin(); itPUID != it->second.end(); ) {
                itPUID = fs::is_directory(recDir / *itPUID) ? std::next(itPUID) : it->second.erase(itPUID);
            }
        }
        it = it->second.empty() ? mapDirStudies.erase(it) : std::next(it);
    }
    auto dirKey = [&](const fs::path& dirPath) { return rec.strId + "|" + dirPath.string(); };

    //Collect finished files, skipping the study folders themselves.  Folders with a file still arriving
    //(and their parent folders) are "busy": their non-DICOM files wait.
    std::vector<fs::path> vecReady;
    std::set<std::string> setBusyDirs;
    for(auto it = fs::recursive_directory_iterator(recDir, fs::directory_options::skip_permission_denied, ec); !ec && it != fs::recursive_directory_iterator(); it.increment(ec)) {
        const fs::path& p = it->path();
        if(it.depth() == 0 && it->is_directory() && fIsPUIDFolderName(p.filename().string(), rec.strId)) {
            it.disable_recursion_pending();
            continue;
        }
        if(!strErrorDir.empty() && p.string().rfind(strErrorDir, 0) == 0) {
            it.disable_recursion_pending();
            continue;
        }
        if(it->is_symlink() || !it->is_regular_file()) {
            continue;   //Links are never followed or moved.
        }
        if(fIsTempFileName(p.filename().string()) || fFileAgeSeconds(p) < lngSettle) {
            for(fs::path d = p.parent_path(); ; d = d.parent_path()) {
                setBusyDirs.insert(d.string());
                if(d == recDir || !d.has_parent_path() || d == d.parent_path() || d.string().size() < recDir.string().size()) {
                    break;
                }
            }
        } else {
            vecReady.push_back(p);
        }
    }
    if(ec) {
        fLogOnce("scan:" + recDir.string(), rec.strId + " RECV  Cannot scan " + recDir.string() + ": " + ec.message());
    }
    std::sort(vecReady.begin(), vecReady.end());

    //Unpack archives first; their contents are picked up on the next pass.
    std::vector<fs::path> vecNotArchives;
    for(const fs::path& filePath : vecReady) {
        if(fArchiveKind(filePath).empty()) {
            vecNotArchives.push_back(filePath);
        } else {
            fUnpackArchive(rec, filePath);
            //Its contents arrive next pass: until then the files beside it (a package.conf, say) wait.
            setBusyDirs.insert(filePath.parent_path().string());
        }
    }
    vecReady.swap(vecNotArchives);

    //Sort the finished files into DICOM and other files.
    std::vector<std::pair<fs::path, DcmInfo>> vecDicom;
    std::vector<std::pair<fs::path, std::string>> vecOther;    //File, and why it isn't DICOM.
    const std::vector<DcmInfoResult> vecInfos = fReadDcmInfos(vecReady);
    for(std::size_t i = 0; i < vecReady.size(); i++) {
        if(vecInfos[i].bOK) {
            vecDicom.emplace_back(vecReady[i], vecInfos[i].info);
        } else {
            vecOther.emplace_back(vecReady[i], vecInfos[i].strError);
        }
    }

    //DICOM files first.
    std::map<std::string, std::string> mapStudyPUID;   //Study Instance UID -> PUID, for this pass.
    std::map<std::string, int> mapAdded;               //PUID -> files added this pass.
    for(const auto& dicom : vecDicom) {
        const fs::path& filePath = dicom.first;
        const DcmInfo& info = dicom.second;

        //The study's folder: from this pass, else its open receive, else a new one.
        std::string strPUID;
        auto itStudy = mapStudyPUID.find(info.strSIUID);
        if(itStudy != mapStudyPUID.end()) {
            strPUID = itStudy->second;
        } else {
            if(fIndexQuery(mconnect, "", "SELECT puid FROM receive WHERE rec_id=" + fSqlStr(mconnect, rec.strId, 20) + " AND servername=" + fSqlStr(mconnect, fServerName(), 64)
                           + " AND SIUID=" + fSqlStr(mconnect, info.strSIUID, 68) + " AND complete=0 ORDER BY tstartrec DESC LIMIT 1;")) {
                MYSQL_RES* result = mysql_store_result(mconnect);
                if(result) {
                    MYSQL_ROW row = mysql_fetch_row(result);
                    if(row && fs::is_directory(recDir / fRowStr(row, 0))) {
                        strPUID = fRowStr(row, 0);
                    }
                    mysql_free_result(result);
                }
            }
            if(strPUID.empty()) {
                do {
                    strPUID = fNewPUID(rec.strId);
                    if(fs::exists(recDir / strPUID)) {
                        std::this_thread::sleep_for(std::chrono::milliseconds(2));
                    }
                } while(fs::exists(recDir / strPUID));
                fs::create_directory(recDir / strPUID, ec);
                if(ec) {
                    fWriteLog(strPUID + " RECV  Cannot create " + (recDir / strPUID).string() + ": " + ec.message(), "/var/log/primal/primal.log");
                    continue;
                }
                fWriteLog(strPUID + " RECV  New study " + info.strSIUID + " from files in " + recDir.string() + ".", "/var/log/primal/primal.log");
            }
            mapStudyPUID[info.strSIUID] = strPUID;
        }

        //<SOPInstanceUID>.dcm (UIDs are digits and dots; anything else becomes _).
        std::string strName = info.strSOPIUID;
        for(char& c : strName) {
            if(!std::isalnum(static_cast<unsigned char>(c)) && c != '.') {
                c = '_';
            }
        }
        fs::path target = fUniquePath(recDir / strPUID, strName + ".dcm");
        std::string strMoveError;
        if(!fMoveFile(filePath, target, strMoveError)) {
            fLogOnce("move:" + filePath.string(), strPUID + " RECV  Cannot move " + filePath.string() + " to " + target.string() + ": " + strMoveError);
            continue;
        }
        fs::last_write_time(target, fs::file_time_type::clock::now(), ec);
        mapDirStudies[dirKey(filePath.parent_path())].insert(strPUID);
        mapAdded[strPUID]++;
    }

    //Then the other files: with the DICOM files of their folder, or the nearest parent folder that had some.
    for(const auto& other : vecOther) {
        const fs::path& filePath = other.first;
        //Its studies: those of the DICOM files in its own folder.  Otherwise, once its folder has
        //settled: those in folders below it (e.g. a package.conf beside the _DICOM.tar.gz whose images
        //were unpacked into a subfolder), else in the nearest folder above it.  The search never goes
        //up to rec_dir itself, which unrelated drops share; files directly in rec_dir only go with
        //DICOM files directly in rec_dir.
        std::set<std::string> setPUIDs;
        const fs::path ownDir = filePath.parent_path();
        auto itOwn = mapDirStudies.find(dirKey(ownDir));
        if(itOwn != mapDirStudies.end()) {
            setPUIDs = itOwn->second;
        }
        if(setPUIDs.empty() && setBusyDirs.count(ownDir.string())) {
            continue;   //Its folder is still arriving (or an archive in it is being unpacked); wait.
        }
        if(setPUIDs.empty() && ownDir != recDir) {
            const std::string strPrefix = dirKey(ownDir) + "/";
            for(auto itDir = mapDirStudies.lower_bound(strPrefix); itDir != mapDirStudies.end() && itDir->first.compare(0, strPrefix.size(), strPrefix) == 0; ++itDir) {
                setPUIDs.insert(itDir->second.begin(), itDir->second.end());
            }
        }
        for(fs::path d = ownDir.parent_path(); setPUIDs.empty() && ownDir != recDir && d != recDir && d.string().size() > recDir.string().size(); d = d.parent_path()) {
            auto itDir = mapDirStudies.find(dirKey(d));
            if(itDir != mapDirStudies.end()) {
                setPUIDs = itDir->second;
            }
            if(!d.has_parent_path() || d == d.parent_path()) {
                break;
            }
        }
        if(setPUIDs.empty()) {
            if(strErrorDir.empty()) {
                fLogOnce("unreadable:" + filePath.string(), rec.strId + " RECV  " + filePath.string() + " is not a DICOM file (" + other.second + "), no DICOM files came with it, and receiver " + rec.strId + " has no error_dir; leaving it.");
                continue;
            }
            fs::path errDir = fs::path(strErrorDir) / (rec.strId + "_unreadable");
            fs::create_directory(errDir, ec);
            fs::path target = fUniquePath(errDir, filePath.filename().string());
            std::string strMoveError;
            if(fMoveFile(filePath, target, strMoveError)) {
                fWriteLog(rec.strId + " RECV  " + filePath.string() + " is not a DICOM file (" + other.second + ") and no DICOM files came with it; moved to " + target.string() + ".", "/var/log/primal/primal.log");
            } else {
                fLogOnce("unreadable:" + filePath.string(), rec.strId + " RECV  Cannot move " + filePath.string() + " to " + target.string() + ": " + strMoveError);
            }
            continue;
        }

        //Keep its name, except that a .dcm name would be taken for an image.
        std::string strName = filePath.filename().string();
        std::string strExt = filePath.extension().string();
        std::transform(strExt.begin(), strExt.end(), strExt.begin(), [](unsigned char c) { return std::tolower(c); });
        if(strExt == ".dcm") {
            strName += ".notdicom";
        }
        //Copy it into every study but the first, then move it into the first.
        bool bOK = true;
        std::vector<std::string> vecPUIDs(setPUIDs.begin(), setPUIDs.end());
        for(std::size_t i = 1; i < vecPUIDs.size(); i++) {
            fs::path target = fUniquePath(recDir / vecPUIDs[i], strName);
            fs::copy_file(filePath, target, fs::copy_options::none, ec);
            if(ec) {
                fLogOnce("copy:" + filePath.string() + vecPUIDs[i], vecPUIDs[i] + " RECV  Cannot copy " + filePath.string() + " to " + target.string() + ": " + ec.message());
                bOK = false;
                continue;
            }
            fs::last_write_time(target, fs::file_time_type::clock::now(), ec);
            mapAdded[vecPUIDs[i]]++;
        }
        fs::path target = fUniquePath(recDir / vecPUIDs[0], strName);
        std::string strMoveError;
        if(!bOK || !fMoveFile(filePath, target, strMoveError)) {
            if(bOK) {
                fLogOnce("move:" + filePath.string(), vecPUIDs[0] + " RECV  Cannot move " + filePath.string() + " to " + target.string() + ": " + strMoveError);
            }
            continue;
        }
        fs::last_write_time(target, fs::file_time_type::clock::now(), ec);
        mapAdded[vecPUIDs[0]]++;
        std::string strStudies;
        for(const std::string& strPUID : vecPUIDs) {
            strStudies += (strStudies.empty() ? "" : ", ") + strPUID;
        }
        fWriteLog(vecPUIDs[0] + " RECV  Non-DICOM file " + filePath.string() + " kept with study " + strStudies + " as " + strName + ".", "/var/log/primal/primal.log");
    }

    for(const auto& added : mapAdded) {
        fWriteLog(added.first + " RECV  Moved " + std::to_string(added.second) + " file(s) from " + recDir.string() + " into " + (recDir / added.first).string() + ".", "/var/log/primal/primal.log");
    }

    fRemoveEmptyDropFolders(rec, lngSettle);
}

//Set or create top-level tags in a study's DICOM files.  Each file is changed in a copy, swapped in only once it
//is written, so a failure never leaves a half-written image.  Private tags (odd group, element gggg,bbxx with
//bb >= 0x10) get their private creator (gggg,00bb) added if the file has none: mapCreators gives the creator
//for a block if package.conf set one, otherwise "PRIMAL" is used.  Private values are stored as LO, since the
//dictionary doesn't know them.  Returns the files that couldn't be read or changed, with the reason.
static std::map<fs::path, std::string> fSetDicomTags(const std::vector<fs::path>& vecFiles, const std::vector<std::pair<TagKey, std::string>>& vecTags,
                                                     const std::map<TagKey, std::string>& mapCreators) {
    std::map<fs::path, std::string> mapFailed;
    auto creatorOf = [](const TagKey& key) { return TagKey(key.intGroup, key.intElement >> 8); };
    auto isPrivateData = [](const TagKey& key) { return key.isPrivate() && key.intElement >= 0x1000; };
    try {
        //The VR each tag is to have, and what the files have of the tags and their private creators.
        std::map<TagKey, VRCode> mapVRs;
        std::vector<TagKey> vecRead;
        for(const auto& tagValue : vecTags) {
            const TagKey& key = tagValue.first;
            VRCode vr = key.isPrivate() ? VR_LO : fLookupVR(key);
            if(vr == VR_UN) {
                vr = VR_LO;
            }
            if(vr == VR_SQ) {
                throw std::runtime_error("cannot set " + key.toString() + ": it is a sequence");
            }
            if(mapVRs.emplace(key, vr).second) {
                vecRead.push_back(key);
            }
            if(isPrivateData(key) && std::find(vecRead.begin(), vecRead.end(), creatorOf(key)) == vecRead.end()) {
                vecRead.push_back(creatorOf(key));
            }
        }
        const std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecFiles, vecRead);
        std::vector<DcmChange> vecChanges;
        for(std::size_t i = 0; i < vecFiles.size(); i++) {
            if(!vecDocs[i].bOK) {
                mapFailed[vecFiles[i]] = vecDocs[i].strError;
                continue;
            }
            DcmChange change;
            change.filePath = vecFiles[i];
            change.vecOptions = { "-le", "-nrc" };
            std::vector<DcmElem> vecNow = vecDocs[i].vecData;     //Its elements as they will be.
            for(const auto& tagValue : vecTags) {
                const TagKey& key = tagValue.first;
                const VRCode vr = mapVRs[key];
                if(isPrivateData(key) && !fFindElem(vecNow, creatorOf(key))) {
                    auto itCreator = mapCreators.find(creatorOf(key));
                    DcmElem creator;
                    creator.key = creatorOf(key);
                    creator.vr = VR_LO;
                    creator.strValue = itCreator != mapCreators.end() ? itCreator->second : "PRIMAL";
                    change.vecOps.emplace_back("-i", creator.key.toString() + "=" + creator.strValue);
                    vecNow.push_back(creator);
                }
                const DcmElem* pElem = fFindElem(vecNow, key);
                if(pElem && pElem->vr != vr) {
                    change.vecOps.emplace_back("-e", key.toString());       //Put back with its new VR.
                }
                if(key.isPrivate() || fLookupVR(key) == VR_UN) {
                    fAddDictLines(vecNow, key, vr, change.setDict);
                }
                change.vecOps.emplace_back("-i", key.toString() + "=" + tagValue.second);
                if(!pElem) {
                    DcmElem elem;
                    elem.key = key;
                    elem.vr = vr;
                    vecNow.push_back(elem);
                } else {
                    const_cast<DcmElem*>(pElem)->vr = vr;
                }
            }
            vecChanges.push_back(std::move(change));
        }
        const TempFolder temp;
        fChangeCopies(vecChanges, temp);
        for(DcmChange& change : vecChanges) {
            if(!change.strError.empty() || !fSwapIn(change)) {
                mapFailed[change.filePath] = change.strError;
            }
        }
    } catch(const std::exception& e) {
        for(const fs::path& filePath : vecFiles) {
            mapFailed.emplace(filePath, e.what());
        }
    }
    return mapFailed;
}

//Record a study's images again from its files, after package.conf tags changed them, so the database
//matches the images.  This receive's image, series and study_puid rows are removed, its images are
//taken off the study's image count (a study row no other receive links to is removed), rec_images is
//reset, and then every image is recorded again by fRecordImage.  Patient rows are shared and kept;
//the study and receive point at whichever patient the updated images match.  Returns false if the
//rows couldn't be removed or an image couldn't be recorded (logged).
static bool fReRecordStudy(MYSQL* mconnect, const std::string& strPUID, const fs::path& dirPath) {
    const std::string strPUIDSql = fSqlStr(mconnect, strPUID, 32);
    const std::string strServer = fSqlStr(mconnect, fServerName(), 64);
    auto queryRows = [&](const std::string& strQuery, std::vector<std::vector<std::string>>& vecRows) {
        vecRows.clear();
        if(!fIndexQuery(mconnect, strPUID, strQuery)) {
            return false;
        }
        MYSQL_RES* result = mysql_store_result(mconnect);
        if(result) {
            MYSQL_ROW row;
            unsigned int intFields = mysql_num_fields(result);
            while((row = mysql_fetch_row(result))) {
                std::vector<std::string> vecRow;
                for(unsigned int i = 0; i < intFields; i++) {
                    vecRow.push_back(fRowStr(row, i));
                }
                vecRows.push_back(vecRow);
            }
            mysql_free_result(result);
        }
        return true;
    };

    //The receiver and AE title fRecordImage needs, from the receive row.
    std::vector<std::vector<std::string>> vecRows;
    if(!queryRows("SELECT rec_id, callingAET FROM receive WHERE puid=" + strPUIDSql + " AND servername=" + strServer + " LIMIT 1;", vecRows) || vecRows.empty()) {
        fWriteLog(strPUID + " RECV  Cannot re-record the study: no receive row.", "/var/log/primal/primal.log");
        return false;
    }
    RecvConf rec;
    rec.strId = vecRows[0][0];
    rec.strAET = vecRows[0][1];
    if(!queryRows("SELECT COUNT(*) FROM image WHERE puid=" + strPUIDSql + " AND servername=" + strServer + ";", vecRows) || vecRows.empty()) {
        return false;
    }
    const std::string strImages = vecRows[0][0];
    std::vector<std::vector<std::string>> vecStudies;
    if(!queryRows("SELECT studyID FROM study_puid WHERE puid=" + strPUIDSql + ";", vecStudies)) {
        return false;
    }

    //Remove this receive's rows, all or nothing.
    if(!fIndexQuery(mconnect, strPUID, "START TRANSACTION;")) {
        return false;
    }
    bool bOK = true;
    for(const auto& study : vecStudies) {
        bOK = bOK && fIndexQuery(mconnect, strPUID, "UPDATE study SET StudyNumImg=GREATEST(StudyNumImg-" + strImages + ", 0) WHERE ID=" + study[0] + ";");
    }
    bOK = bOK && fIndexQuery(mconnect, strPUID, "DELETE FROM study_puid WHERE puid=" + strPUIDSql + ";");
    for(const auto& study : vecStudies) {
        bOK = bOK && fIndexQuery(mconnect, strPUID, "DELETE FROM study WHERE ID=" + study[0] + " AND NOT EXISTS (SELECT 1 FROM study_puid WHERE studyID=" + study[0] + ");");
    }
    bOK = bOK && fIndexQuery(mconnect, strPUID, "DELETE FROM series WHERE puid=" + strPUIDSql + ";");
    bOK = bOK && fIndexQuery(mconnect, strPUID, "DELETE FROM image WHERE puid=" + strPUIDSql + " AND servername=" + strServer + ";");
    bOK = bOK && fIndexQuery(mconnect, strPUID, "UPDATE receive SET rec_images=0 WHERE puid=" + strPUIDSql + " AND servername=" + strServer + ";");
    if(!bOK || !fIndexQuery(mconnect, strPUID, "COMMIT;")) {
        mysql_query(mconnect, "ROLLBACK;");
        fWriteLog(strPUID + " RECV  Cannot re-record the study: its old rows couldn't be removed; the database still has the values from before package.conf.", "/var/log/primal/primal.log");
        return false;
    }

    //Record every image again from the updated files.
    int intRecorded = 0, intFailed = 0;
    const std::vector<fs::path> vecFiles = fListDcmFiles(dirPath);
    const std::vector<DcmInfoResult> vecInfos = fReadDcmInfos(vecFiles);
    for(std::size_t i = 0; i < vecFiles.size(); i++) {
        const std::string strFilename = vecFiles[i].filename().string();
        const std::string& strError = vecInfos[i].strError;
        if(vecInfos[i].bOK && fRecordImage(mconnect, rec, strPUID, dirPath, strFilename, vecInfos[i].info)) {
            intRecorded++;
        } else {
            intFailed++;
            fWriteLog(strPUID + " RECV  Cannot re-record " + strFilename + (strError.empty() ? "" : ": " + strError), "/var/log/primal/primal.log");
        }
    }
    fWriteLog(strPUID + " RECV  Re-recorded " + std::to_string(intRecorded) + " image(s) after package.conf changed them" + (intFailed ? "; " + std::to_string(intFailed) + " failed" : "") + ".", "/var/log/primal/primal.log");
    return intFailed == 0;
}

//Record the DICOM files in a study folder that aren't in the image table yet, e.g. a key image a script
//rule added during processing.  They are recorded like received images (fRecordImage), counted on the
//study's receive.  Files that aren't DICOM are left unrecorded, as they are when received.
static void fRecordNewFiles(MYSQL* mconnect, const std::string& strPUID, const fs::path& dirPath) {
    const std::string strPUIDSql = fSqlStr(mconnect, strPUID, 32);
    const std::string strServer = fSqlStr(mconnect, fServerName(), 64);
    RecvConf rec;
    if(!fIndexQuery(mconnect, strPUID, "SELECT rec_id, callingAET FROM receive WHERE puid=" + strPUIDSql + " AND servername=" + strServer + " LIMIT 1;")) {
        return;
    }
    MYSQL_RES* result = mysql_store_result(mconnect);
    MYSQL_ROW row = result ? mysql_fetch_row(result) : nullptr;
    if(row) {
        rec.strId = fRowStr(row, 0);
        rec.strAET = fRowStr(row, 1);
    }
    if(result) {
        mysql_free_result(result);
    }
    if(rec.strId.empty()) {
        fWriteLog(strPUID + " PROC Cannot record files added by a script: the study has no receive row.", "/var/log/primal/primal.log");
        return;
    }
    std::set<std::string> setRecorded;
    if(!fIndexQuery(mconnect, strPUID, "SELECT ifilename FROM image WHERE puid=" + strPUIDSql + " AND servername=" + strServer + ";")) {
        return;
    }
    result = mysql_store_result(mconnect);
    if(result) {
        while((row = mysql_fetch_row(result))) {
            setRecorded.insert(fRowStr(row, 0));
        }
        mysql_free_result(result);
    }
    int intRecorded = 0;
    std::vector<fs::path> vecNew;
    for(const fs::path& filePath : fListDcmFiles(dirPath)) {
        if(!setRecorded.count(filePath.filename().string())) {
            vecNew.push_back(filePath);
        }
    }
    const std::vector<DcmInfoResult> vecInfos = fReadDcmInfos(vecNew);
    for(std::size_t i = 0; i < vecNew.size(); i++) {
        const std::string strFilename = vecNew[i].filename().string();
        if(!vecInfos[i].bOK) {
            fWriteLog(strPUID + " PROC New file " + strFilename + " is not recorded: " + vecInfos[i].strError, "/var/log/primal/primal.log");
            continue;
        }
        if(fRecordImage(mconnect, rec, strPUID, dirPath, strFilename, vecInfos[i].info)) {
            intRecorded++;
        }
    }
    if(intRecorded > 0) {
        fWriteLog(strPUID + " PROC Recorded " + std::to_string(intRecorded) + " DICOM file(s) added during processing.", "/var/log/primal/primal.log");
    }
}

//package.conf: a settings file a sender can drop with a study (prim_process_server writes them), in
//INI form: [section] lines, then "KEY = value" lines; keys in any case, blank lines and lines starting
//with # or ; are ignored.  Used here:
//    CASEID -> study.sCaseID        ID -> study.sClientID        NAME -> study.sClientName
//    [replace.create]  gggg,eeee = value   set (or create) that tag in every image of the study.
//    A (gggg,00bb) line there is a private creator: used for that private block if an image has none.
//Called once per study, by fEndReceive just before the study moves to processing, so rules can match
//on the new tag values.  After the tags are set the study is re-recorded (fReRecordStudy), so the
//database matches the updated images; CASEID, ID and NAME are applied after that, to the final row.
//The file itself stays in the study folder (resend.php shows it).
void fApplyPackageConf(MYSQL* mconnect, const std::string& strPUID, const fs::path& dirPath) {
    const fs::path confPath = dirPath / "package.conf";
    if(!fs::is_regular_file(confPath)) {
        return;
    }
    std::ifstream in(confPath);
    std::string strLine, strSection;
    std::map<std::string, std::string> mapValues;                     //Keys outside [replace.create].
    std::vector<std::pair<TagKey, std::string>> vecTags;           //[replace.create] tags, in order.
    std::map<TagKey, std::string> mapCreators;                     //[replace.create] private creators.
    while(std::getline(in, strLine)) {
        if(!strLine.empty() && strLine.back() == '\r') {
            strLine.pop_back();
        }
        trim(strLine);
        if(strLine.empty() || strLine[0] == '#' || strLine[0] == ';') {
            continue;
        }
        if(strLine.front() == '[' && strLine.back() == ']') {
            strSection = strLine.substr(1, strLine.size() - 2);
            trim(strSection);
            std::transform(strSection.begin(), strSection.end(), strSection.begin(), [](unsigned char c) { return std::tolower(c); });
            continue;
        }
        std::size_t posEq = strLine.find('=');
        if(posEq == std::string::npos) {
            continue;
        }
        std::string strKey = strLine.substr(0, posEq), strValue = strLine.substr(posEq + 1);
        trim(strKey);
        trim(strValue);
        if(strSection == "replace.create") {
            TagKey key;
            if(!fParseTagKey(strKey, key)) {
                fWriteLog(strPUID + " RECV  package.conf [replace.create] '" + strKey + "' is not a tag (gggg,eeee); ignored.", "/var/log/primal/primal.log");
            } else if(key.intGroup == 0x0002 || key.intElement == 0x0000 || key == TAG_PixelData) {
                fWriteLog(strPUID + " RECV  package.conf [replace.create] " + strKey + " can't be set (file meta, group length or pixel data); ignored.", "/var/log/primal/primal.log");
            } else if(key.isPrivate() && key.intElement >= 0x0010 && key.intElement <= 0x00FF) {
                mapCreators[key] = strValue;    //A private creator: used where an image has none.
            } else {
                vecTags.emplace_back(key, strValue);
            }
            continue;
        }
        std::transform(strKey.begin(), strKey.end(), strKey.begin(), [](unsigned char c) { return std::toupper(c); });
        mapValues[strKey] = strValue;
    }

    //[replace.create] tags, in every image.
    if(!vecTags.empty()) {
        std::string strTagList;
        for(const auto& tagValue : vecTags) {
            strTagList += (strTagList.empty() ? "" : ", ") + tagValue.first.toString() + "=" + tagValue.second;
        }
        const std::vector<fs::path> vecFiles = fListDcmFiles(dirPath);
        const std::map<fs::path, std::string> mapFailed = fSetDicomTags(vecFiles, vecTags, mapCreators);
        for(const auto& failed : mapFailed) {
            fWriteLog(strPUID + " RECV  package.conf tags not set in " + failed.first.filename().string() + ": " + failed.second, "/var/log/primal/primal.log");
        }
        const int intFailed = static_cast<int>(mapFailed.size()), intDone = static_cast<int>(vecFiles.size()) - intFailed;
        fWriteLog(strPUID + " RECV  package.conf [replace.create] set " + strTagList + " in " + std::to_string(intDone) + " image(s)"
                  + (intFailed ? ", failed in " + std::to_string(intFailed) : "") + ".", "/var/log/primal/primal.log");
        //The database was recorded from the images as received: record them again, so it matches.
        if(intDone > 0) {
            fReRecordStudy(mconnect, strPUID, dirPath);
        }
    }

    //Study fields.  Column, and its size, for each key.
    const std::vector<std::tuple<std::string, std::string, std::size_t>> vecFields = {
        { "CASEID", "sCaseID", 64 }, { "ID", "sClientID", 64 }, { "NAME", "sClientName", 256 } };
    std::string strSet, strApplied;
    for(const auto& field : vecFields) {
        auto it = mapValues.find(std::get<0>(field));
        if(it == mapValues.end()) {
            continue;
        }
        if(it->second.size() > std::get<2>(field)) {
            fWriteLog(strPUID + " RECV  package.conf " + std::get<0>(field) + " is longer than " + std::to_string(std::get<2>(field)) + " characters; cut to fit " + std::get<1>(field) + ".", "/var/log/primal/primal.log");
        }
        strSet += (strSet.empty() ? "" : ", ") + std::get<1>(field) + "=" + fSqlStr(mconnect, it->second, std::get<2>(field));
        strApplied += (strApplied.empty() ? "" : ", ") + std::get<0>(field) + "=" + fTrunc(it->second, std::get<2>(field));
    }
    if(!strSet.empty()) {
        if(fIndexQuery(mconnect, strPUID, "UPDATE study SET " + strSet + " WHERE ID IN (SELECT studyID FROM study_puid WHERE puid=" + fSqlStr(mconnect, strPUID, 32) + ");")) {
            fWriteLog(strPUID + " RECV  package.conf recorded on the study: " + strApplied + " (" + std::to_string(mysql_affected_rows(mconnect)) + " study row(s) updated).", "/var/log/primal/primal.log");
        }
    }

    if(strSet.empty() && vecTags.empty()) {
        fWriteLog(strPUID + " RECV  package.conf has no CASEID, ID, NAME or [replace.create] tags; nothing to apply.", "/var/log/primal/primal.log");
    }
}

//One pass over this server's receivers: move finished drop files into study folders (directory
//receivers), then record every new file in every study folder.  Called by fEndReceive each loop.
void fIndexReceivers(MYSQL* mconnect) {
    //study_group_minutes (0-1440); 10 when it is missing or not a number in that range.
    std::vector<std::vector<std::string>> vecGroup;
    int intGroup = 10;
    if(fQueryRows(mconnect, "SELECT conf_value FROM config WHERE conf_name = 'study_group_minutes' LIMIT 1;", vecGroup) && !vecGroup.empty() && !vecGroup[0].empty()) {
        const std::string& strValue = vecGroup[0][0];
        if(!strValue.empty() && strValue.size() <= 4 && std::all_of(strValue.begin(), strValue.end(), [](unsigned char c) { return std::isdigit(c); })
           && std::stoi(strValue) <= 1440) {
            intGroup = std::stoi(strValue);
        }
    }
    g_intGroupMinutes = intGroup;
    fMakeNewFolders(mconnect);
    for(const RecvConf& rec : fLoadThisServerReceivers(mconnect)) {
        if(rec.strType == "3") {
            continue;   //HL7 receivers have no folder; fHL7Intake reads their messages.
        }
        if(rec.strRecDir.empty() || !fs::is_directory(rec.strRecDir)) {
            fLogOnce("recdir:" + rec.strId + ":" + rec.strRecDir, rec.strId + " RECV  Receiver " + rec.strId + "'s rec_dir '" + rec.strRecDir + "' does not exist.");
            continue;
        }
        try {
            if(rec.strType == "2") {
                if(!fDirRecPaused(rec.strId)) {   //Its disks have no room (fDiskWatch): files wait in its folder.
                    fIntakeDropFiles(mconnect, rec);
                }
            }
            for(const auto& entry : fs::directory_iterator(rec.strRecDir)) {
                if(entry.is_directory() && fIsPUIDFolderName(entry.path().filename().string(), rec.strId)) {
                    fIndexStudyFolder(mconnect, rec, entry.path());
                }
            }
        } catch(const std::exception& e) {
            fWriteLog(rec.strId + " RECV  Error while looking for received files in " + rec.strRecDir + ": " + e.what(), "/var/log/primal/primal.log");
        }
    }
}

//---------------------------------------------------------------------------------------------------
//Reprocessing a study (the Reprocess button on resend.php, which adds a reprocess row with status 0).
//prim_server on the server that holds the study:
//  1. Makes a new PRIMAL ID on the study's receiver and copies the files of the study's own folder
//     (image.ilocation; not the per-destination copies) to <proc_dir>/<new ID>.  The files are taken as
//     they are now: nothing earlier processing did is undone.
//  2. Copies the study's receive, series, image and study_puid rows to the new ID.  The new receive is
//     already ended, its sender is REPROCESS, reprocess_of is the old ID, and it is its own group.
//  3. Adds a process row, so the processing thread runs the receiver's rules on it and sends it, as for
//     any received study.
//A study still being received or processed isn't copied.  The request ends as status 2 (new_puid) or 3
//(message says why).  Called on every pass of the end receive thread.
//---------------------------------------------------------------------------------------------------
static void fReprocessRequests(MYSQL* mconnect) {
    const std::string strServer = fServerName();
    const std::string strServerSql = fSqlStr(mconnect, strServer, 64);
    std::string strQuery = "SELECT id, puid FROM reprocess WHERE status = 0 AND servername = " + strServerSql + " ORDER BY id;";
    if(mysql_query(mconnect, strQuery.c_str()) != 0) {
        //Before primal_db upgrade has added the table: say so once.
        fLogOnce("reprocess:sql", "RECV  Reprocess requests can't be read: " + std::string(mysql_error(mconnect)));
        return;
    }
    std::vector<std::pair<std::string, std::string>> vecRequests;
    if(MYSQL_RES* result = mysql_store_result(mconnect)) {
        while(MYSQL_ROW row = mysql_fetch_row(result)) {
            vecRequests.emplace_back(fRowStr(row, 0), fRowStr(row, 1));
        }
        mysql_free_result(result);
    }
    //One value from a query, or "" (bFound says whether there was a row).
    auto scalar = [&](const std::string& strSql, bool* bFound = nullptr) {
        std::string strValue;
        if(bFound) {
            *bFound = false;
        }
        if(mysql_query(mconnect, strSql.c_str()) == 0) {
            if(MYSQL_RES* res = mysql_store_result(mconnect)) {
                if(MYSQL_ROW row = mysql_fetch_row(res)) {
                    strValue = fRowStr(row, 0);
                    if(bFound) {
                        *bFound = true;
                    }
                }
                mysql_free_result(res);
            }
        }
        return strValue;
    };
    for(const auto& request : vecRequests) {
        const std::string& strID = request.first;
        const std::string& strOld = request.second;
        const std::string strOldSql = fSqlStr(mconnect, strOld, 32);
        //It copies the study into its receiver's processing folder: left waiting while that disk has no room.
        {
            std::string strWhy;
            if(!fRecHasRoom(mconnect, fRecIdFromPUID(strOld), false, "reprocess of " + strOld, strWhy)) {
                fDiskWaitLog("reprocess:" + strID, strOld + " RECV  Reprocess request " + strID + " waits: " + strWhy + ".");
                continue;
            }
            fDiskWaitOver("reprocess:" + strID);
        }
        //Claim it, so it is done once.
        if(mysql_query(mconnect, ("UPDATE reprocess SET status = 1 WHERE id = " + strID + " AND status = 0;").c_str()) != 0
           || mysql_affected_rows(mconnect) != 1) {
            continue;
        }
        auto fail = [&](const std::string& strWhy) {
            fWriteLog(strOld + " RECV  Reprocess request " + strID + " failed: " + strWhy, "/var/log/primal/primal.log");
            mysql_query(mconnect, ("UPDATE reprocess SET status = 3, tdone = NOW(), message = " + fSqlStr(mconnect, strWhy, 256)
                                   + " WHERE id = " + strID + ";").c_str());
        };

        //The study: its receiver, and that it isn't still being received or processed.
        bool bFound = false;
        const std::string strRecId = scalar("SELECT rec_id FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " LIMIT 1;", &bFound);
        if(!bFound) {
            fail("there is no receive of " + strOld + " on this server.");
            continue;
        }
        if(scalar("SELECT COUNT(*) FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " AND complete = 0;") != "0"
           || scalar("SELECT COUNT(*) FROM process WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " AND complete = 0;") != "0") {
            fail("the study is still being received or processed; try again when it is done.");
            continue;
        }
        const fs::path oldDir = scalar("SELECT ilocation FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql
                                       + " AND ilocation IS NOT NULL AND ilocation <> '' LIMIT 1;");
        std::error_code ec;
        if(oldDir.empty() || !fs::is_directory(oldDir, ec)) {
            fail("the study's files are no longer on this server.");
            continue;
        }
        const std::string strProcDir = scalar("SELECT proc_dir FROM conf_rec WHERE conf_rec_id = " + fSqlStr(mconnect, strRecId, 20) + " LIMIT 1;");
        if(strProcDir.empty()) {
            fail("receiver " + strRecId + " has no proc_dir.");
            continue;
        }

        //A new PRIMAL ID that isn't in use (fNewPUID is to the millisecond).
        std::string strNew;
        for(int intTry = 0; intTry < 50; intTry++) {
            strNew = fNewPUID(strRecId);
            if(scalar("SELECT COUNT(*) FROM receive WHERE puid = " + fSqlStr(mconnect, strNew, 32) + ";") == "0"
               && !fs::exists(fs::path(strProcDir) / strNew, ec)) {
                break;
            }
            strNew.clear();
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        if(strNew.empty()) {
            fail("no free PRIMAL ID could be made.");
            continue;
        }
        const std::string strNewSql = fSqlStr(mconnect, strNew, 32);
        const fs::path newDir = fs::path(strProcDir) / strNew;
        const std::string strNewDirSql = fSqlStr(mconnect, newDir.string(), 256);

        //Copy the files: into a folder of another name first, so nothing sees a half-copied study.
        const fs::path tmpDir = fs::path(strProcDir) / (strNew + ".copying");
        int intFiles = 0;
        try {
            fs::create_directory(tmpDir);
            for(const auto& entry : fs::directory_iterator(oldDir)) {
                if(entry.is_regular_file() && !entry.is_symlink()) {
                    fs::copy_file(entry.path(), tmpDir / entry.path().filename());
                    intFiles++;
                }
            }
            fs::rename(tmpDir, newDir);
        } catch(const std::exception& e) {
            fs::remove_all(tmpDir, ec);
            fail("copying " + oldDir.string() + " to " + newDir.string() + " failed: " + e.what());
            continue;
        }

        //The rows, all or none.
        const std::vector<std::string> vecSql = {
            "START TRANSACTION;",
            "INSERT INTO receive (puid, group_puid, reprocess_of, fullpath, servername, SIUID, upid, studyID, rec_id, tstartrec, tendrec,"
                " rec_images, rerror, senderAET, callingAET, complete, status)"
                " SELECT " + strNewSql + ", " + strNewSql + ", puid, " + strNewDirSql + ", servername, SIUID, upid, studyID, rec_id, NOW(), NOW(),"
                " (SELECT COUNT(*) FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql + "), 0, 'REPROCESS', callingAET, 1, 'r'"
                " FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " LIMIT 1;",
            "INSERT INTO series (SIUID, SERIUID, puid, SeriesDesc, SeriesNumImg, Modality)"
                " SELECT SIUID, SERIUID, " + strNewSql + ", SeriesDesc, SeriesNumImg, Modality FROM series WHERE puid = " + strOldSql + ";",
            "INSERT INTO image (SOPIUID, SERIUID, puid, servername, ifilename, idate, iarchive, ilocation, fkey, fiv, TransferSyntaxUID)"
                " SELECT SOPIUID, SERIUID, " + strNewSql + ", servername, ifilename, NOW(), iarchive, " + strNewDirSql + ", fkey, fiv, TransferSyntaxUID"
                " FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql + ";",
            "INSERT IGNORE INTO study_puid (studyID, puid) SELECT studyID, " + strNewSql + " FROM study_puid WHERE puid = " + strOldSql + ";",
            "INSERT INTO process SET puid = " + strNewSql + ", servername = " + strServerSql + ", tstartproc = NOW(), complete = 0;",
            "UPDATE reprocess SET status = 2, tdone = NOW(), new_puid = " + strNewSql + ", message = NULL WHERE id = " + strID + ";",
            "COMMIT;" };
        std::string strSqlError;
        for(const std::string& strSql : vecSql) {
            if(mysql_query(mconnect, strSql.c_str()) != 0) {
                strSqlError = std::string(mysql_error(mconnect)) + " (" + strSql.substr(0, 60) + "...)";
                mysql_query(mconnect, "ROLLBACK;");
                break;
            }
        }
        if(!strSqlError.empty()) {
            fs::remove_all(newDir, ec);
            fail("recording the copy failed: " + strSqlError);
            continue;
        }
        fWriteLog(strOld + " RECV  Reprocess request " + strID + ": copied " + std::to_string(intFiles) + " file(s) from " + oldDir.string()
                  + " to " + newDir.string() + "; " + strNew + " goes to processing.", "/var/log/primal/primal.log");
        fWriteLog(strNew + " RECV  Reprocess of " + strOld + ".", "/var/log/primal/primal.log");
    }
}

//---------------------------------------------------------------------------------------------------
//Editing DICOM tags (tagedit.php adds a tag_edit row with status 0, and a tag_edit_change row for each
//tag).  An edit never changes the study it was asked on, unless that study is itself an unsent edited
//copy.  prim_server on the server that holds the study:
//  1. Picks the copy to change: the study itself if it is an unsent edited copy (receive.edit_of set and
//     no send rows), else the newest unsent edited copy of it, else a new one.  A new copy is the study's
//     files copied to <out_dir>/<new ID>, with its receive, series, image and study_puid rows (sender
//     EDIT, edit_of the study's ID).  It gets no process row: an edited copy isn't processed, and is sent
//     only to the destinations picked on its study page.
//  2. Checks every change again (fTagEditTag, fTagEditValue): the page's checks aren't trusted.
//  3. Changes every file each change applies to (scope: study, series or image) in memory and saves it
//     to a temporary file; only when all are saved are they swapped in, so a failure changes nothing (and
//     a copy made for this request is removed again).
//  4. Makes the copy's patient, study and series rows match its files.  The copy has its own study row
//     (study.edit_puid), so the study it was copied from keeps showing its own values.
//Action 2 deletes an unsent edited copy: its files and rows (the tag_edit rows are kept as its history).
//A request ends as status 2 (draft_puid is the copy) or 3 (message says why).  Called on every pass of
//the end receive thread.
//---------------------------------------------------------------------------------------------------

//The VRs an edit may set: text, and the binary numbers (given as text, as dcmdump shows them).  UIDs,
//sequences, attribute tags and the other binary VRs (OB, OW, UN and so on) can't be edited.
static bool fEditableVR(VRCode vr) {
    switch(vr) {
        case VR_AE: case VR_AS: case VR_CS: case VR_DA: case VR_DS: case VR_DT: case VR_IS: case VR_LO:
        case VR_LT: case VR_PN: case VR_SH: case VR_ST: case VR_TM: case VR_UC: case VR_UR: case VR_UT:
        case VR_US: case VR_SS: case VR_UL: case VR_SL: case VR_FL: case VR_FD:
            return true;
        default:
            return false;
    }
}

//A tag an edit may change, "gggg,eeee": a standard (even group) element of the data set, not a group
//length, not the file meta header (group 0002) and not Specific Character Set, whose VR in the DICOM
//dictionary is one fEditableVR allows.  Gives its key and VR, or returns false with the reason.
static bool fTagEditTag(const std::string& strTag, TagKey& key, VRCode& vr, std::string& strWhy) {
    if(!fParseTagKey(strTag, key)) {
        strWhy = strTag + " isn't a tag (gggg,eeee)";
        return false;
    }
    if(key.intGroup % 2 == 1) {
        strWhy = strTag + " is a private tag, which can't be edited";
        return false;
    }
    if(key.intGroup <= 0x0002 || key.intElement == 0x0000 || key == TAG_SpecificCharacterSet) {
        strWhy = strTag + " can't be edited";
        return false;
    }
    //Tags whose VR is US or SS, depending on the image's Pixel Representation (PS3.6), aren't edited.
    static const std::set<TagKey> setEither = {
        {0x0018, 0x9810}, {0x0022, 0x1452}, {0x0028, 0x0071}, {0x0028, 0x0104}, {0x0028, 0x0105}, {0x0028, 0x0106}, {0x0028, 0x0107}, {0x0028, 0x0108},
        {0x0028, 0x0109}, {0x0028, 0x0110}, {0x0028, 0x0111}, {0x0028, 0x0120}, {0x0028, 0x0121}, {0x0028, 0x1100}, {0x0028, 0x1101}, {0x0028, 0x1102},
        {0x0028, 0x1103}, {0x0028, 0x1111}, {0x0028, 0x1112}, {0x0028, 0x1113}, {0x0028, 0x1200}, {0x0028, 0x3002}, {0x0028, 0x3006}, {0x0040, 0x9211},
        {0x0040, 0x9216}, {0x0060, 0x3004}, {0x0060, 0x3006} };
    if(setEither.count(key)) {
        strWhy = strTag + " (VR US or SS) can't be edited";
        return false;
    }
    try {
        vr = fLookupVR(key);
    } catch(const std::exception& e) {
        strWhy = strTag + " can't be looked up: " + e.what();
        return false;
    }
    if(!fEditableVR(vr)) {
        strWhy = strTag + " (VR " + fVRName(vr) + ") can't be edited";
        return false;
    }
    return true;
}

//Whether a value suits a VR (DICOM PS3.5 6.2), the same checks tagedit.php makes.  An empty value is
//allowed (it clears the element).  Values of a VR that allows several are separated by \.
static bool fTagEditValue(VRCode vr, const std::string& strValue, std::string& strWhy) {
    const std::string strVR = fVRName(vr);
    auto chars = [](const std::string& s) {
        std::size_t n = 0;
        for(unsigned char c : s) {
            if((c & 0xC0) != 0x80) {
                n++;
            }
        }
        return n;
    };
    auto digits = [](const std::string& s, std::size_t from, std::size_t len) {
        if(from + len > s.size()) {
            return false;
        }
        for(std::size_t i = from; i < from + len; i++) {
            if(!std::isdigit(static_cast<unsigned char>(s[i]))) {
                return false;
            }
        }
        return true;
    };
    auto num = [](const std::string& s, std::size_t from, std::size_t len) {
        return std::stoi(s.substr(from, len));
    };
    auto validDate = [&](int y, int m, int d) {
        static const int arrDays[] = { 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
        if(m < 1 || m > 12 || d < 1) {
            return false;
        }
        int intMax = arrDays[m - 1];
        if(m == 2 && ((y % 4 == 0 && y % 100 != 0) || y % 400 == 0)) {
            intMax = 29;
        }
        return d <= intMax;
    };
    //Time: HH[MM[SS[.F{1,6}]]] from position p to the end (or to intEnd).
    auto validTime = [&](const std::string& s, std::size_t p, std::size_t intEnd) {
        std::size_t intLen = intEnd - p;
        if(intLen < 2 || !digits(s, p, 2) || num(s, p, 2) > 23) {
            return false;
        }
        if(intLen == 2) {
            return true;
        }
        if(intLen < 4 || !digits(s, p + 2, 2) || num(s, p + 2, 2) > 59) {
            return false;
        }
        if(intLen == 4) {
            return true;
        }
        if(intLen < 6 || !digits(s, p + 4, 2) || num(s, p + 4, 2) > 60) {
            return false;
        }
        if(intLen == 6) {
            return true;
        }
        return s[p + 6] == '.' && intLen >= 8 && intLen <= 13 && digits(s, p + 7, intLen - 7);
    };
    auto trimmed = [](std::string s) {
        trim(s);
        return s;
    };
    //An integer in [lngMin, lngMax], spaces around it allowed.
    auto integer = [&](const std::string& s, long long lngMin, long long lngMax) {
        std::string t = trimmed(s);
        std::size_t p = (!t.empty() && (t[0] == '+' || t[0] == '-')) ? 1 : 0;
        if(t.size() == p || t.size() - p > 18 || !digits(t, p, t.size() - p)) {
            return false;
        }
        long long lng = std::stoll(t);
        return lng >= lngMin && lng <= lngMax;
    };
    auto decimal = [&](const std::string& s) {
        std::string t = trimmed(s);
        if(t.empty() || t.find_first_not_of("0123456789+-.eE") != std::string::npos) {
            return false;
        }
        char* pEnd = nullptr;
        double dbl = std::strtod(t.c_str(), &pEnd);
        return pEnd != nullptr && *pEnd == '\0' && std::isfinite(dbl);
    };

    const bool bText = (vr == VR_LT || vr == VR_ST || vr == VR_UT);   //Line breaks allowed; one value.
    const bool bSingle = bText || vr == VR_UR;
    //Characters other than plain ASCII: only in the VRs that may use the Specific Character Set.
    const bool bNonAscii = (vr == VR_LO || vr == VR_SH || vr == VR_PN || vr == VR_UC || bText);
    for(unsigned char c : strValue) {
        if(c >= 0x80 && !bNonAscii) {
            strWhy = "a " + strVR + " value may only have plain ASCII characters";
            return false;
        }
        if((c < 0x20 || c == 0x7F) && !(bText && (c == '\r' || c == '\n' || c == '\t' || c == '\f'))) {
            strWhy = "the value has a control character";
            return false;
        }
    }
    std::vector<std::string> vecValues;
    if(bSingle) {
        vecValues.push_back(strValue);
    } else {
        std::size_t intStart = 0, intPos;
        while((intPos = strValue.find('\\', intStart)) != std::string::npos) {
            vecValues.push_back(strValue.substr(intStart, intPos - intStart));
            intStart = intPos + 1;
        }
        vecValues.push_back(strValue.substr(intStart));
    }
    const bool bBinary = (vr == VR_US || vr == VR_SS || vr == VR_UL || vr == VR_SL || vr == VR_FL || vr == VR_FD);
    for(const std::string& v : vecValues) {
        if(trimmed(v).empty()) {
            //Empty (or only spaces) is allowed, but one of several binary numbers must be a number.
            if(bBinary && vecValues.size() > 1) {
                strWhy = "each of several " + strVR + " values must be a number";
                return false;
            }
            continue;
        }
        std::string t = trimmed(v);
        bool bOK = true;
        std::string strRule;
        switch(vr) {
            case VR_AE: bOK = chars(v) <= 16; strRule = "at most 16 characters"; break;
            case VR_AS:
                bOK = t.size() == 4 && digits(t, 0, 3) && std::string("DWMY").find(t[3]) != std::string::npos;
                strRule = "nnnD, nnnW, nnnM or nnnY (an age)";
                break;
            case VR_CS:
                bOK = chars(v) <= 16 && v.find_first_not_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 _") == std::string::npos;
                strRule = "at most 16 characters: capital letters, digits, space and _";
                break;
            case VR_DA:
                bOK = t.size() == 8 && digits(t, 0, 8) && validDate(num(t, 0, 4), num(t, 4, 2), num(t, 6, 2));
                strRule = "a date, YYYYMMDD";
                break;
            case VR_DT: {
                std::size_t intEnd = t.size();
                std::size_t intZone = t.find_first_of("+-");
                if(intZone != std::string::npos) {
                    bOK = intZone >= 4 && t.size() - intZone == 5 && digits(t, intZone + 1, 4);
                    intEnd = intZone;
                }
                bOK = bOK && intEnd >= 4 && digits(t, 0, 4);
                if(bOK && intEnd > 4) {
                    bOK = intEnd >= 6 && digits(t, 4, 2) && num(t, 4, 2) >= 1 && num(t, 4, 2) <= 12;
                }
                if(bOK && intEnd > 6) {
                    bOK = intEnd >= 8 && digits(t, 6, 2) && validDate(num(t, 0, 4), num(t, 4, 2), num(t, 6, 2));
                }
                if(bOK && intEnd > 8) {
                    bOK = validTime(t, 8, intEnd);
                }
                strRule = "a date and time, YYYYMMDDHHMMSS.FFFFFF&ZZXX (the later parts optional)";
                break;
            }
            case VR_DS: bOK = chars(v) <= 16 && decimal(v); strRule = "a decimal number of at most 16 characters"; break;
            case VR_IS: bOK = chars(v) <= 12 && integer(v, -2147483648LL, 2147483647LL); strRule = "a whole number of at most 12 characters"; break;
            case VR_LO: bOK = chars(v) <= 64; strRule = "at most 64 characters"; break;
            case VR_SH: bOK = chars(v) <= 16; strRule = "at most 16 characters"; break;
            case VR_ST: bOK = chars(v) <= 1024; strRule = "at most 1024 characters"; break;
            case VR_LT: bOK = chars(v) <= 10240; strRule = "at most 10240 characters"; break;
            case VR_UT: case VR_UC: bOK = chars(v) <= 1000000; strRule = "at most 1000000 characters"; break;
            case VR_UR:
                bOK = v.size() <= 1000000 && v.find_first_of(" \\") == std::string::npos;
                strRule = "a URI, without spaces";
                break;
            case VR_PN: {
                int intGroups = 0;
                std::size_t intStart = 0;
                while(bOK) {
                    std::size_t intPos = v.find('=', intStart);
                    std::string strGroup = v.substr(intStart, intPos == std::string::npos ? std::string::npos : intPos - intStart);
                    intGroups++;
                    bOK = chars(strGroup) <= 64 && std::count(strGroup.begin(), strGroup.end(), '^') <= 4 && intGroups <= 3;
                    if(intPos == std::string::npos) {
                        break;
                    }
                    intStart = intPos + 1;
                }
                strRule = "a name: at most 5 parts separated by ^ (Family^Given^Middle^Prefix^Suffix), up to 64 characters";
                break;
            }
            case VR_TM: bOK = validTime(t, 0, t.size()); strRule = "a time, HHMMSS.FFFFFF (the later parts optional)"; break;
            case VR_US: bOK = integer(v, 0, 65535); strRule = "a whole number from 0 to 65535"; break;
            case VR_SS: bOK = integer(v, -32768, 32767); strRule = "a whole number from -32768 to 32767"; break;
            case VR_UL: bOK = integer(v, 0, 4294967295LL); strRule = "a whole number from 0 to 4294967295"; break;
            case VR_SL: bOK = integer(v, -2147483648LL, 2147483647LL); strRule = "a whole number from -2147483648 to 2147483647"; break;
            case VR_FL: case VR_FD: bOK = decimal(v); strRule = "a number"; break;
            default: bOK = false; strRule = "an editable VR"; break;
        }
        if(!bOK) {
            strWhy = "'" + v + "' isn't valid for VR " + strVR + ": it must be " + strRule;
            return false;
        }
    }
    return true;
}

//One value from a query, or "" (bFound says whether there was a row).
static std::string fScalar(MYSQL* mconnect, const std::string& strSql, bool* bFound) {
    std::string strValue;
    if(bFound) {
        *bFound = false;
    }
    if(mysql_query(mconnect, strSql.c_str()) == 0) {
        if(MYSQL_RES* res = mysql_store_result(mconnect)) {
            if(MYSQL_ROW row = mysql_fetch_row(res)) {
                strValue = fRowStr(row, 0);
                if(bFound) {
                    *bFound = true;
                }
            }
            mysql_free_result(res);
        }
    }
    return strValue;
}

//Whether a study on this server is an unsent edited or anonymized copy: it has edit_of or anon_of and no send rows.
static bool fIsEditDraft(MYSQL* mconnect, const std::string& strPUID) {
    const std::string strPUIDSql = fSqlStr(mconnect, strPUID, 32);
    return fScalar(mconnect, "SELECT COUNT(*) FROM receive WHERE puid = " + strPUIDSql + " AND servername = " + fSqlStr(mconnect, fServerName(), 64)
                   + " AND ((edit_of IS NOT NULL AND edit_of <> '') OR (anon_of IS NOT NULL AND anon_of <> ''));") != "0"
           && fScalar(mconnect, "SELECT COUNT(*) FROM send WHERE puid = " + strPUIDSql + ";") == "0";
}

//Remove an edited copy: its folder and its image, series, study_puid, own study and receive rows.
static bool fRemoveEditCopy(MYSQL* mconnect, const std::string& strPUID, std::string& strWhy) {
    const std::string strPUIDSql = fSqlStr(mconnect, strPUID, 32);
    const std::string strServerSql = fSqlStr(mconnect, fServerName(), 64);
    const fs::path dir = fScalar(mconnect, "SELECT fullpath FROM receive WHERE puid = " + strPUIDSql + " AND servername = " + strServerSql + " LIMIT 1;");
    const std::string strUPID = fScalar(mconnect, "SELECT IFNULL(upid, 0) FROM receive WHERE puid = " + strPUIDSql + " AND servername = " + strServerSql + " LIMIT 1;");
    const std::vector<std::string> vecSql = {
        "START TRANSACTION;",
        "DELETE FROM image WHERE puid = " + strPUIDSql + " AND servername = " + strServerSql + ";",
        "DELETE FROM series WHERE puid = " + strPUIDSql + ";",
        //Study rows only this copy links to (an anonymized copy's own; an edited copy's has edit_puid).
        "DELETE s FROM study s JOIN study_puid sp ON sp.studyID = s.ID WHERE sp.puid = " + strPUIDSql
            + " AND NOT EXISTS (SELECT 1 FROM study_puid o WHERE o.studyID = s.ID AND o.puid <> " + strPUIDSql + ");",
        "DELETE FROM study_puid WHERE puid = " + strPUIDSql + ";",
        "DELETE FROM study WHERE edit_puid = " + strPUIDSql + ";",
        "DELETE FROM receive WHERE puid = " + strPUIDSql + " AND servername = " + strServerSql + ";",
        //Its patient row, if nothing else uses it (an anonymized copy's made-up patient).
        "DELETE FROM patient WHERE id = " + (strUPID.empty() ? std::string("0") : strUPID)
            + " AND NOT EXISTS (SELECT 1 FROM receive WHERE upid = patient.id) AND NOT EXISTS (SELECT 1 FROM study WHERE upid = patient.id);",
        "COMMIT;" };
    for(const std::string& strSql : vecSql) {
        if(mysql_query(mconnect, strSql.c_str()) != 0) {
            strWhy = std::string(mysql_error(mconnect));
            mysql_query(mconnect, "ROLLBACK;");
            return false;
        }
    }
    std::error_code ec;
    if(!dir.empty() && dir.filename() == strPUID) {
        fs::remove_all(dir, ec);
    }
    return true;
}

//Copy a study to a new edited copy in its receiver's out_dir (see above).  Returns the new PRIMAL ID,
//or "" with the reason.
static std::string fMakeEditCopy(MYSQL* mconnect, const std::string& strOld, std::string& strWhy) {
    const std::string strServerSql = fSqlStr(mconnect, fServerName(), 64);
    const std::string strOldSql = fSqlStr(mconnect, strOld, 32);
    bool bFound = false;
    const std::string strRecId = fScalar(mconnect, "SELECT rec_id FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " LIMIT 1;", &bFound);
    if(!bFound) {
        strWhy = "there is no receive of " + strOld + " on this server.";
        return "";
    }
    const fs::path oldDir = fScalar(mconnect, "SELECT ilocation FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql
                                    + " AND ilocation IS NOT NULL AND ilocation <> '' LIMIT 1;");
    std::error_code ec;
    if(oldDir.empty() || !fs::is_directory(oldDir, ec)) {
        strWhy = "the study's files are no longer on this server.";
        return "";
    }
    RecDirs dirs;
    if(!fGetRecDirs(mconnect, strRecId, strOld, "EDIT ", dirs) || dirs.strOutDir.empty()) {
        strWhy = "receiver " + strRecId + " has no out_dir.";
        return "";
    }
    std::string strNew;
    for(int intTry = 0; intTry < 50; intTry++) {
        strNew = fNewPUID(strRecId);
        if(fScalar(mconnect, "SELECT COUNT(*) FROM receive WHERE puid = " + fSqlStr(mconnect, strNew, 32) + ";") == "0"
           && !fs::exists(fs::path(dirs.strOutDir) / strNew, ec)) {
            break;
        }
        strNew.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    if(strNew.empty()) {
        strWhy = "no free PRIMAL ID could be made.";
        return "";
    }
    const std::string strNewSql = fSqlStr(mconnect, strNew, 32);
    const fs::path newDir = fs::path(dirs.strOutDir) / strNew;
    const std::string strNewDirSql = fSqlStr(mconnect, newDir.string(), 256);
    //Into a folder of another name first, so nothing sees a half-copied study.
    const fs::path tmpDir = fs::path(dirs.strOutDir) / (strNew + ".copying");
    try {
        fs::create_directory(tmpDir);
        for(const auto& entry : fs::directory_iterator(oldDir)) {
            if(entry.is_regular_file() && !entry.is_symlink()) {
                fs::copy_file(entry.path(), tmpDir / entry.path().filename());
            }
        }
        fs::rename(tmpDir, newDir);
    } catch(const std::exception& e) {
        fs::remove_all(tmpDir, ec);
        strWhy = "copying " + oldDir.string() + " to " + newDir.string() + " failed: " + e.what();
        return "";
    }
    const std::vector<std::string> vecSql = {
        "START TRANSACTION;",
        "INSERT INTO receive (puid, group_puid, edit_of, fullpath, servername, SIUID, upid, studyID, rec_id, tstartrec, tendrec,"
            " rec_images, rerror, senderAET, callingAET, complete, status)"
            " SELECT " + strNewSql + ", " + strNewSql + ", puid, " + strNewDirSql + ", servername, SIUID, upid, studyID, rec_id, NOW(), NOW(),"
            " (SELECT COUNT(*) FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql + "), 0, 'EDIT', callingAET, 1, 'p'"
            " FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " LIMIT 1;",
        "INSERT INTO series (SIUID, SERIUID, puid, SeriesDesc, SeriesNumImg, Modality)"
            " SELECT SIUID, SERIUID, " + strNewSql + ", SeriesDesc, SeriesNumImg, Modality FROM series WHERE puid = " + strOldSql + ";",
        "INSERT INTO image (SOPIUID, SERIUID, puid, servername, ifilename, idate, iarchive, ilocation, fkey, fiv, TransferSyntaxUID)"
            " SELECT SOPIUID, SERIUID, " + strNewSql + ", servername, ifilename, NOW(), iarchive, " + strNewDirSql + ", fkey, fiv, TransferSyntaxUID"
            " FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql + ";",
        "INSERT IGNORE INTO study_puid (studyID, puid) SELECT studyID, " + strNewSql + " FROM study_puid WHERE puid = " + strOldSql + ";",
        "COMMIT;" };
    for(const std::string& strSql : vecSql) {
        if(mysql_query(mconnect, strSql.c_str()) != 0) {
            strWhy = "recording the copy failed: " + std::string(mysql_error(mconnect)) + " (" + strSql.substr(0, 60) + "...)";
            mysql_query(mconnect, "ROLLBACK;");
            fs::remove_all(newDir, ec);
            return "";
        }
    }
    fWriteLog(strOld + " EDIT  Copied to " + strNew + " (" + newDir.string() + ") for editing.", "/var/log/primal/primal.log");
    fWriteLog(strNew + " EDIT  Edited copy of " + strOld + ".", "/var/log/primal/primal.log");
    return strNew;
}

//Make an edited copy's patient, study and series rows match its files, after an edit.  The copy gets its
//own study row (edit_puid = its ID); the package.conf values (client, case ID) are kept from the study
//row it was linked to.
static bool fRecordEditCopy(MYSQL* mconnect, const std::string& strPUID, std::string& strWhy) {
    const std::string strPUIDSql = fSqlStr(mconnect, strPUID, 32);
    const std::string strServer = fServerName();
    const std::string strServerSql = fSqlStr(mconnect, strServer, 64);
    std::vector<std::vector<std::string>> vecFiles;
    if(!fQueryRows(mconnect, "SELECT SERIUID, MIN(CONCAT(ilocation, '/', ifilename)) FROM image WHERE puid = " + strPUIDSql + " AND servername = "
                   + strServerSql + " GROUP BY SERIUID;", vecFiles) || vecFiles.empty()) {
        strWhy = "the copy has no images.";
        return false;
    }
    DcmInfo d;
    std::map<std::string, DcmInfo> mapSeries;
    std::vector<fs::path> vecPaths;
    for(const auto& vecRow : vecFiles) {
        vecPaths.push_back(vecRow[1]);
    }
    const std::vector<DcmInfoResult> vecInfos = fReadDcmInfos(vecPaths);
    for(std::size_t i = 0; i < vecFiles.size(); i++) {
        if(!vecInfos[i].bOK) {
            strWhy = vecFiles[i][1] + ": " + vecInfos[i].strError;
            return false;
        }
        mapSeries[vecFiles[i][0]] = vecInfos[i].info;
        d = vecInfos[i].info;
    }
    std::string strOrg = d.strAccn.size() > 3 ? d.strAccn.substr(d.strAccn.size() - 3) : d.strAccn;
    if(strOrg.empty()) {
        //No accession number (an anonymized copy): keep the organization of the study row it is linked to.
        strOrg = fScalar(mconnect, "SELECT s.org FROM study_puid sp JOIN study s ON s.ID = sp.studyID WHERE sp.puid = " + strPUIDSql + " ORDER BY s.ID DESC LIMIT 1;");
    }
    std::string strFamily = d.strPName, strGiven;
    std::size_t posCaret = d.strPName.find('^');
    if(posCaret != std::string::npos) {
        strFamily = d.strPName.substr(0, posCaret);
        strGiven = d.strPName.substr(posCaret + 1);
        strGiven = strGiven.substr(0, strGiven.find('^'));
    }
    const std::string strPNameKey = strFamily + "^" + strGiven;
    auto isDate = [](const std::string& s) {
        return s.size() == 8 && std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isdigit(c); });
    };
    const std::string strDOB = isDate(d.strDOB) ? d.strDOB.substr(0, 4) + "-" + d.strDOB.substr(4, 2) + "-" + d.strDOB.substr(6, 2) : "1900-01-01";
    std::string strStudyDate = "NULL";
    if(isDate(d.strStudyDate)) {
        std::string strTime = "00:00:00";
        if(d.strStudyTime.size() >= 6 && std::all_of(d.strStudyTime.begin(), d.strStudyTime.begin() + 6, [](unsigned char c) { return std::isdigit(c); })) {
            strTime = d.strStudyTime.substr(0, 2) + ":" + d.strStudyTime.substr(2, 2) + ":" + d.strStudyTime.substr(4, 2);
        }
        strStudyDate = "'" + d.strStudyDate.substr(0, 4) + "-" + d.strStudyDate.substr(4, 2) + "-" + d.strStudyDate.substr(6, 2) + " " + strTime + "'";
    }
    const std::string strImages = fScalar(mconnect, "SELECT COUNT(*) FROM image WHERE puid = " + strPUIDSql + " AND servername = " + strServerSql + ";");
    //The package.conf values of the study row the copy is linked to now.
    std::vector<std::vector<std::string>> vecClient;
    fQueryRows(mconnect, "SELECT s.sClientName, s.sClientID, s.sCaseID, s.sRequestedProcedureID FROM study_puid sp JOIN study s ON s.ID = sp.studyID"
               " WHERE sp.puid = " + strPUIDSql + " ORDER BY s.ID DESC LIMIT 1;", vecClient);
    std::string strClient = ", sClientName=NULL, sClientID=NULL, sRequestedProcedureID=NULL";
    if(!vecClient.empty() && vecClient[0].size() == 4) {
        strClient = ", sClientName=" + fSqlStr(mconnect, vecClient[0][0], 256) + ", sClientID=" + fSqlStr(mconnect, vecClient[0][1], 64)
                    + ", sCaseID=" + fSqlStr(mconnect, vecClient[0][2], 64) + ", sRequestedProcedureID=" + fSqlStr(mconnect, vecClient[0][3], 66);
    }

    auto fail = [&](const std::string& strSql) {
        strWhy = "recording the copy's new values failed: " + std::string(mysql_error(mconnect)) + " (" + strSql.substr(0, 60) + "...)";
        mysql_query(mconnect, "ROLLBACK;");
        return false;
    };
    auto run = [&](const std::string& strSql) {
        return mysql_query(mconnect, strSql.c_str()) == 0;
    };
    if(!run("START TRANSACTION;")) {
        return fail("START TRANSACTION");
    }
    //Patient: the row with exactly these values, or a new one.
    std::string strSql = "INSERT INTO patient SET pname=" + fSqlStr(mconnect, strPNameKey, 194) + ", org=" + fSqlStr(mconnect, strOrg, 5)
                         + ", pid=" + fSqlStr(mconnect, d.strMRN, 64) + ", dob='" + strDOB + "' ON DUPLICATE KEY UPDATE id=LAST_INSERT_ID(id);";
    if(!run(strSql)) {
        return fail(strSql);
    }
    const std::string strUPID = std::to_string(mysql_insert_id(mconnect));
    strSql = "INSERT INTO study SET SIUID=" + fSqlStr(mconnect, d.strSIUID, 68) + ", upid=" + strUPID + ", ServerName=" + strServerSql
             + ", StudyDesc=" + fSqlStr(mconnect, d.strStudyDesc, 256) + ", StudyNumImg=" + (strImages.empty() ? "0" : strImages)
             + ", AccessionNum=" + fSqlStr(mconnect, d.strAccn, 32) + ", StudyDate=" + strStudyDate + ", StudyModType=" + fSqlStr(mconnect, d.strModality, 16)
             + ", org=" + fSqlStr(mconnect, strOrg, 16) + strClient + ", edit_puid=" + strPUIDSql
             + " ON DUPLICATE KEY UPDATE ID=LAST_INSERT_ID(ID), upid=VALUES(upid), StudyDesc=VALUES(StudyDesc), StudyNumImg=VALUES(StudyNumImg),"
               " AccessionNum=VALUES(AccessionNum), StudyDate=VALUES(StudyDate), StudyModType=VALUES(StudyModType);";
    if(!run(strSql)) {
        return fail(strSql);
    }
    const std::string strStudyID = std::to_string(mysql_insert_id(mconnect));
    const std::vector<std::string> vecSql = {
        "DELETE FROM study_puid WHERE puid = " + strPUIDSql + ";",
        "INSERT INTO study_puid SET studyID = " + strStudyID + ", puid = " + strPUIDSql + ";",
        //An accession number with another organization makes a new study row: remove the copy's old one.
        "DELETE FROM study WHERE edit_puid = " + strPUIDSql + " AND ID <> " + strStudyID + ";",
        "UPDATE receive SET upid = " + strUPID + ", studyID = " + strStudyID + " WHERE puid = " + strPUIDSql + " AND servername = " + strServerSql + ";" };
    for(const std::string& strOne : vecSql) {
        if(!run(strOne)) {
            return fail(strOne);
        }
    }
    for(const auto& series : mapSeries) {
        strSql = "UPDATE series SET SeriesDesc = " + fSqlStr(mconnect, series.second.strSeriesDesc, 256) + ", Modality = " + fSqlStr(mconnect, series.second.strModality, 16)
                 + " WHERE puid = " + strPUIDSql + " AND SERIUID = " + fSqlStr(mconnect, series.first, 68) + ";";
        if(!run(strSql)) {
            return fail(strSql);
        }
    }
    if(!run("COMMIT;")) {
        return fail("COMMIT");
    }
    return true;
}

//---------------------------------------------------------------------------------------------------
//Anonymizing.  An anonymized copy is a new study under a new PRIMAL ID (receive.anon_of = the original,
//sender ANON) in the receiver's out_dir; the original is kept as it is.  Its files follow the DICOM PS3.15
//Annex E basic profile:
//  - every person name (PN), IDs, addresses, the accession number, institution, physicians and operators,
//    device serial numbers, comments and other identifying text are removed or emptied (fAnonTagAction);
//  - Patient's Name and ID become random values (ANON^xxxxxxxx, ANONxxxxxxxxxxxx), new for every copy;
//  - every instance UID becomes a new random 2.25 UID, the same old UID giving the same new one throughout
//    the copy, so references within the study still work; no mapping is kept;
//  - dates and times are emptied; or kept; or the dates moved back by a random number of days, one number
//    for the whole copy (times are then kept);
//  - private elements, overlays and curves are removed (private elements can be kept);
//  - sequences, structured report content included, are treated the same way, all the way down;
//  - Patient Identity Removed (0012,0062) is YES, and the method is recorded (0012,0063), (0012,0064),
//    (0028,0303).
//The pixel data isn't changed.  Images that may have patient details burned into the pixels (US, SC and
//other screen captures, encapsulated documents, or Burned In Annotation YES) are flagged: the rule action
//then holds the copy (nothing is sent), and the button's result warns.
//The files carry nothing that leads back to the original.  PRIMAL's own database records which study
//each copy came from (receive.anon_of) and who made it (tag_edit action 3: a login, or "rule:" and the
//rule's name).
//---------------------------------------------------------------------------------------------------
struct AnonOptions {
    int intDates = 0;           //0 empty them, 1 keep them, 2 move the dates back by a random number of days.
    bool bKeepPrivate = false;  //Keep private elements.
    bool bKeepPatient = false;  //Keep the patient's sex, age, size and weight.
    bool bCleanDesc = false;    //Keep the study, series, protocol and procedure descriptions, with names and IDs taken out.
};

//The options, from a rule's Action Value or the button: words separated by spaces, commas or semicolons,
//any case: dates=blank|keep|shift, private=remove|keep, patient=remove|keep, descriptions=remove|clean.
//Empty gives the defaults (blank, remove, remove, remove).  False with the reason for anything else.
static bool fParseAnonOptions(const std::string& strText, AnonOptions& opt, std::string& strWhy) {
    opt = AnonOptions();
    std::string strAll = strText;
    std::replace_if(strAll.begin(), strAll.end(), [](char c) { return c == ',' || c == ';' || c == '\t'; }, ' ');
    std::istringstream is(strAll);
    std::string strWord;
    while(is >> strWord) {
        std::transform(strWord.begin(), strWord.end(), strWord.begin(), [](unsigned char c) { return std::tolower(c); });
        const std::size_t intEq = strWord.find('=');
        const std::string strKey = strWord.substr(0, intEq);
        const std::string strValue = (intEq == std::string::npos) ? std::string() : strWord.substr(intEq + 1);
        auto keepRemove = [&](bool& b) {
            if(strValue == "keep" || strValue == "remove") {
                b = (strValue == "keep");
                return true;
            }
            return false;
        };
        bool bOK = false;
        if(strKey == "dates") {
            bOK = (strValue == "blank" || strValue == "keep" || strValue == "shift");
            opt.intDates = (strValue == "keep") ? 1 : (strValue == "shift") ? 2 : 0;
        } else if(strKey == "private") {
            bOK = keepRemove(opt.bKeepPrivate);
        } else if(strKey == "patient") {
            bOK = keepRemove(opt.bKeepPatient);
        } else if(strKey == "descriptions") {
            bOK = (strValue == "clean" || strValue == "remove");
            opt.bCleanDesc = (strValue == "clean");
        }
        if(!bOK) {
            strWhy = "'" + strWord + "' isn't an anonymize option.  Use dates=blank|keep|shift, private=remove|keep, patient=remove|keep, descriptions=remove|clean.";
            return false;
        }
    }
    return true;
}

//The options as one line, for tag_edit.options and the log.
static std::string fAnonOptionsText(const AnonOptions& opt) {
    return std::string("dates=") + (opt.intDates == 1 ? "keep" : opt.intDates == 2 ? "shift" : "blank") + " private=" + (opt.bKeepPrivate ? "keep" : "remove")
           + " patient=" + (opt.bKeepPatient ? "keep" : "remove") + " descriptions=" + (opt.bCleanDesc ? "clean" : "remove");
}

//n random capital letters and digits (no 0, 1, I or O).
static std::string fAnonRandomText(int intChars) {
    static const char* pChars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    std::string str;
    for(int i = 0; i < intChars; i++) {
        str += pChars[fRand() % 32];
    }
    return str;
}

//Days since 1970-01-01 and back (H. Hinnant's civil calendar algorithms).
static long fAnonDays(int y, unsigned m, unsigned d) {
    y -= (m <= 2);
    const long lngEra = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - lngEra * 400);
    const unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return lngEra * 146097 + static_cast<long>(doe) - 719468;
}
static void fAnonCivil(long z, int& y, unsigned& m, unsigned& d) {
    z += 719468;
    const long lngEra = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = static_cast<unsigned>(z - lngEra * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    d = doy - (153 * mp + 2) / 5 + 1;
    m = mp < 10 ? mp + 3 : mp - 9;
    y = static_cast<int>(yoe) + static_cast<int>(lngEra * 400) + (m <= 2);
}

//A DA value, or the date part of a DT value, moved back lngDays days; the rest (a DT's time) is kept.
//"" if it isn't a whole date, so nothing of it is left.
static std::string fAnonShiftDate(const std::string& strDate, long lngDays) {
    if(strDate.size() < 8 || !std::all_of(strDate.begin(), strDate.begin() + 8, [](unsigned char c) { return std::isdigit(c); })) {
        return "";
    }
    int y = std::stoi(strDate.substr(0, 4));
    unsigned m = static_cast<unsigned>(std::stoi(strDate.substr(4, 2))), d = static_cast<unsigned>(std::stoi(strDate.substr(6, 2)));
    if(m < 1 || m > 12 || d < 1 || d > 31) {
        return "";
    }
    fAnonCivil(fAnonDays(y, m, d) - lngDays, y, m, d);
    if(y < 1 || y > 9999) {
        return "";
    }
    char szDate[16];
    std::snprintf(szDate, sizeof(szDate), "%04d%02u%02u", y, m, d);
    return std::string(szDate) + strDate.substr(8);
}

//One copy's anonymizing: its options and random values, and the UIDs given so far.
struct AnonState {
    AnonOptions opt;
    std::string strName, strID;
    long lngShift = 0;
    std::map<std::string, std::string> mapUIDs;
    std::set<std::string> setWords;     //descriptions=clean: the names and IDs to take out (upper case; fAnonCollect).
    int intCleaned = 0;                 //Description values they were taken out of.
};

//descriptions=clean: words that are never taken out of a description, even if they are part of a name
//(a patient called Head or Left), because they are what descriptions are made of.
static bool fAnonCommonWord(const std::string& strWord) {
    static const std::set<std::string> setCommon = {
        "CT", "MR", "MRI", "US", "XR", "CR", "DX", "NM", "PT", "PET", "MG", "RF", "XA", "OT", "SC", "SR", "ES", "IO", "PX", "OP", "OCT", "DR",
        "HEAD", "NECK", "BRAIN", "FACE", "SKULL", "ORBIT", "ORBITS", "SINUS", "SINUSES", "CHEST", "LUNG", "LUNGS", "HEART", "CARDIAC", "BREAST",
        "ABDOMEN", "PELVIS", "SPINE", "BACK", "HIP", "HIPS", "KNEE", "KNEES", "ANKLE", "FOOT", "FEET", "HAND", "HANDS", "WRIST", "ARM", "LEG",
        "SHOULDER", "ELBOW", "BONE", "BONES", "BODY", "LIVER", "KIDNEY", "RENAL", "BLADDER", "NECK", "TEMPORAL", "CERVICAL", "LUMBAR", "THORACIC",
        "LEFT", "RIGHT", "BILATERAL", "BOTH", "LONG", "SHORT", "AXIAL", "CORONAL", "SAGITTAL", "THIN", "THICK", "SOFT", "TISSUE", "LUNG",
        "WITH", "WITHOUT", "AND", "OR", "FOR", "OF", "THE", "TO", "IN", "ON", "AT", "BY", "NO", "CONTRAST", "IV", "ORAL", "ROUTINE", "STAT",
        "VIEW", "VIEWS", "SERIES", "STUDY", "SCOUT", "LOCALIZER", "TOPOGRAM", "REPORT", "DOSE", "SCREENING", "DIAGNOSTIC", "MAMMO", "ANGIO",
        "MD", "DO", "MS", "MRS", "MISS", "JR", "SR", "II", "III", "IV", "PHD", "RN", "RT" };
    return setCommon.count(strWord) > 0;
}

static std::string fAnonEachValue(const std::string& strValue, const std::function<std::string(const std::string&)>& fn);   //Below.

//descriptions=clean: gather, from one file (before it is anonymized), what is to be taken out of its study's
//descriptions: each part of every person name (the patient's, other patient names, physicians, operators,
//observers, anywhere in the file), the patient ID and other IDs, the accession number, and the birth date
//(as YYYYMMDD, YYYY-MM-DD, MM/DD/YYYY and MM-DD-YYYY).  One-letter parts (initials) and fAnonCommonWord
//words are left out.
static void fAnonCollect(const std::vector<DcmElem>& vecData, std::set<std::string>& setWords) {
    auto add = [&](std::string strWord) {
        trim(strWord);
        std::transform(strWord.begin(), strWord.end(), strWord.begin(), [](unsigned char c) { return std::toupper(c); });
        if(strWord.size() >= 2 && !fAnonCommonWord(strWord)) {
            setWords.insert(strWord);
        }
    };
    for(const DcmElem& elem : vecData) {
        const TagKey& key = elem.key;
        if(elem.vr == VR_SQ) {
            for(const auto& vecItem : elem.vecItems) {
                fAnonCollect(vecItem, setWords);
            }
            continue;
        }
        const bool bName = (elem.vr == VR_PN);
        const bool bID = (key == TAG_PatientID || key == TagKey(0x0010, 0x1000) || key == TAG_AccessionNumber || key == TagKey(0x0040, 0x1001)
                          || key == TagKey(0x0020, 0x0010) || key == TagKey(0x0040, 0x2016) || key == TagKey(0x0040, 0x2017));
        const bool bBirth = (key == TAG_PatientBirthDate);
        if((!bName && !bID && !bBirth) || elem.strValue.empty()) {
            continue;
        }
        const std::string& strValue = elem.strValue;
        if(bName) {
            //Each part: split at the PN separators and spaces.
            std::string strPart;
            for(char c : strValue + "^") {
                if(c == '^' || c == '=' || c == '\\' || c == ' ' || c == ',' || c == '.') {
                    add(strPart);
                    strPart.clear();
                } else {
                    strPart += c;
                }
            }
        } else if(bID) {
            fAnonEachValue(strValue, [&](const std::string& strOne) { add(strOne); return strOne; });
        } else if(strValue.size() >= 8) {
            const std::string y = strValue.substr(0, 4), m = strValue.substr(4, 2), d = strValue.substr(6, 2);
            add(strValue.substr(0, 8));
            add(y + "-" + m + "-" + d);
            add(m + "/" + d + "/" + y);
            add(m + "-" + d + "-" + y);
        }
    }
}

//descriptions=clean: a description with every setWords word taken out (whole words only, any case), and
//what is left tidied: spaces run together, and separators left on their own (a ^ or comma between two
//names) dropped.
static std::string fAnonCleanText(const std::string& strText, const std::set<std::string>& setWords) {
    std::string strUpper = strText;
    std::transform(strUpper.begin(), strUpper.end(), strUpper.begin(), [](unsigned char c) { return std::toupper(c); });
    std::vector<bool> vecDrop(strText.size(), false);
    auto isWordChar = [](unsigned char c) { return std::isalnum(c) || c >= 0x80; };
    for(const std::string& strWord : setWords) {
        std::size_t intPos = 0;
        while((intPos = strUpper.find(strWord, intPos)) != std::string::npos) {
            const std::size_t intEnd = intPos + strWord.size();
            if((intPos == 0 || !isWordChar(strUpper[intPos - 1])) && (intEnd == strUpper.size() || !isWordChar(strUpper[intEnd]))) {
                std::fill(vecDrop.begin() + intPos, vecDrop.begin() + intEnd, true);
            }
            intPos++;
        }
    }
    std::string strKept;
    for(std::size_t i = 0; i < strText.size(); i++) {
        strKept += vecDrop[i] ? ' ' : strText[i];
    }
    //Rejoin the space-separated pieces, leaving out pieces that are only separators.
    std::istringstream is(strKept);
    std::string strPiece, strOut;
    while(is >> strPiece) {
        if(strPiece.find_first_not_of("^,;:/\\-_.()") == std::string::npos) {
            continue;
        }
        strOut += (strOut.empty() ? "" : " ") + strPiece;
    }
    //And separators left at either end ("CT HEAD," from "CT HEAD, DOE").
    const std::string strSeps = "^,;:/\\-_.( ";
    strOut.erase(0, std::min(strOut.size(), strOut.find_first_not_of(strSeps)));
    while(!strOut.empty() && strSeps.find(strOut.back()) != std::string::npos) {
        strOut.pop_back();
    }
    return strOut;
}

//What the basic profile does to an element by its tag: 'X' remove it, 'Z' empty it, 'C' clean it
//(descriptions=clean), 0 none of those (it is then treated by its VR in fAnonItem).
static char fAnonTagAction(const TagKey& key, const AnonOptions& opt) {
    typedef std::pair<uint16_t, uint16_t> Tag;
    static const std::set<Tag> setRemove = {
        //General study, equipment, physicians, operators, institution.
        {0x0008, 0x0080}, {0x0008, 0x0081}, {0x0008, 0x0082}, {0x0008, 0x0092}, {0x0008, 0x0094}, {0x0008, 0x0096}, {0x0008, 0x009D},
        {0x0008, 0x0201}, {0x0008, 0x1010}, {0x0008, 0x1030}, {0x0008, 0x103E}, {0x0008, 0x1040}, {0x0008, 0x1048}, {0x0008, 0x1049},
        {0x0008, 0x1050}, {0x0008, 0x1052}, {0x0008, 0x1060}, {0x0008, 0x1062}, {0x0008, 0x1070}, {0x0008, 0x1072}, {0x0008, 0x1080},
        {0x0008, 0x1084}, {0x0008, 0x1110}, {0x0008, 0x1111}, {0x0008, 0x1120}, {0x0008, 0x2111}, {0x0008, 0x4000},
        //Patient.
        {0x0010, 0x0021}, {0x0010, 0x0024}, {0x0010, 0x0032}, {0x0010, 0x0050}, {0x0010, 0x0101}, {0x0010, 0x0102}, {0x0010, 0x1000},
        {0x0010, 0x1001}, {0x0010, 0x1002}, {0x0010, 0x1005}, {0x0010, 0x1010}, {0x0010, 0x1020}, {0x0010, 0x1030}, {0x0010, 0x1040},
        {0x0010, 0x1050}, {0x0010, 0x1060}, {0x0010, 0x1080}, {0x0010, 0x1081}, {0x0010, 0x1090}, {0x0010, 0x1100}, {0x0010, 0x2000},
        {0x0010, 0x2110}, {0x0010, 0x2150}, {0x0010, 0x2152}, {0x0010, 0x2154}, {0x0010, 0x2155}, {0x0010, 0x2160}, {0x0010, 0x2180},
        {0x0010, 0x21A0}, {0x0010, 0x21B0}, {0x0010, 0x21C0}, {0x0010, 0x21D0}, {0x0010, 0x21F0}, {0x0010, 0x2203}, {0x0010, 0x2297},
        {0x0010, 0x2299}, {0x0010, 0x4000},
        //Acquisition: device IDs, protocol, comments.
        {0x0018, 0x1000}, {0x0018, 0x1004}, {0x0018, 0x1005}, {0x0018, 0x1007}, {0x0018, 0x1008}, {0x0018, 0x100A}, {0x0018, 0x1030},
        {0x0018, 0x1400}, {0x0018, 0x4000}, {0x0018, 0x700A}, {0x0018, 0x9424}, {0x0018, 0xA003},
        {0x0020, 0x3401}, {0x0020, 0x3404}, {0x0020, 0x3406}, {0x0020, 0x4000}, {0x0020, 0x9158},
        //Order and visit.
        {0x0032, 0x0012}, {0x0032, 0x1020}, {0x0032, 0x1021}, {0x0032, 0x1030}, {0x0032, 0x1032}, {0x0032, 0x1033}, {0x0032, 0x1060},
        {0x0032, 0x1070}, {0x0032, 0x4000},
        {0x0038, 0x0010}, {0x0038, 0x0011}, {0x0038, 0x0014}, {0x0038, 0x0060}, {0x0038, 0x0061}, {0x0038, 0x0062}, {0x0038, 0x0300},
        {0x0038, 0x0400}, {0x0038, 0x0500}, {0x0038, 0x1234}, {0x0038, 0x4000},
        //Procedure steps, requests, observers.
        {0x0040, 0x0001}, {0x0040, 0x0006}, {0x0040, 0x0007}, {0x0040, 0x000B}, {0x0040, 0x0010}, {0x0040, 0x0011}, {0x0040, 0x0241},
        {0x0040, 0x0242}, {0x0040, 0x0243}, {0x0040, 0x0253}, {0x0040, 0x0254}, {0x0040, 0x0275}, {0x0040, 0x0280}, {0x0040, 0x0555},
        {0x0040, 0x1001}, {0x0040, 0x1004}, {0x0040, 0x1005}, {0x0040, 0x1010}, {0x0040, 0x1011}, {0x0040, 0x1101}, {0x0040, 0x1102},
        {0x0040, 0x1103}, {0x0040, 0x1104}, {0x0040, 0x1400}, {0x0040, 0x2001}, {0x0040, 0x2008}, {0x0040, 0x2009}, {0x0040, 0x2010},
        {0x0040, 0x2016}, {0x0040, 0x2017}, {0x0040, 0x2400}, {0x0040, 0x3001}, {0x0040, 0xA027}, {0x0040, 0xA073}, {0x0040, 0xA078},
        {0x0040, 0xA07A}, {0x0040, 0xA07C}, {0x0040, 0xA088},
        {0x0070, 0x0086}, {0x0088, 0x0130}, {0x0088, 0x0200}, {0x0088, 0x0904}, {0x0088, 0x0906}, {0x0088, 0x0910}, {0x0088, 0x0912},
        {0x0400, 0x0561}, {0x4000, 0x0010}, {0x4000, 0x4000},
        {0x4008, 0x0042}, {0x4008, 0x0102}, {0x4008, 0x010A}, {0x4008, 0x010B}, {0x4008, 0x010C}, {0x4008, 0x0111}, {0x4008, 0x0114},
        {0x4008, 0x0115}, {0x4008, 0x0118}, {0x4008, 0x0119}, {0x4008, 0x011A}, {0x4008, 0x0202}, {0x4008, 0x0300},
        {0xFFFA, 0xFFFA} };
    static const std::set<Tag> setEmpty = {
        {0x0008, 0x0050}, {0x0008, 0x0090}, {0x0010, 0x0030}, {0x0010, 0x0040}, {0x0020, 0x0010}, {0x0040, 0xA160} };
    static const std::set<Tag> setPatient = { {0x0010, 0x0040}, {0x0010, 0x1010}, {0x0010, 0x1020}, {0x0010, 0x1030} };
    static const std::set<Tag> setDesc = {
        {0x0008, 0x1030}, {0x0008, 0x103E}, {0x0018, 0x1030}, {0x0032, 0x1060}, {0x0040, 0x0007}, {0x0040, 0x0254} };
    const Tag tag(key.intGroup, key.intElement);
    if(opt.bKeepPatient && setPatient.count(tag)) {
        return 0;
    }
    if(opt.bCleanDesc && setDesc.count(tag)) {
        return 'C';     //Kept, with names and IDs taken out (fAnonCleanText).
    }
    if(setRemove.count(tag)) {
        return 'X';
    }
    return setEmpty.count(tag) ? 'Z' : 0;
}

//UIDs that name a kind of thing (SOP classes, transfer syntaxes, coding schemes), not an instance: kept.
static bool fAnonKeepUID(const TagKey& key) {
    static const std::set<std::pair<uint16_t, uint16_t>> setKeep = {
        {0x0002, 0x0002}, {0x0002, 0x0010}, {0x0002, 0x0012}, {0x0004, 0x1510}, {0x0004, 0x1512}, {0x0008, 0x0016}, {0x0008, 0x001A},
        {0x0008, 0x001B}, {0x0008, 0x0062}, {0x0008, 0x010C}, {0x0008, 0x1150}, {0x0400, 0x0010}, {0x0400, 0x0015} };
    return setKeep.count({key.intGroup, key.intElement}) > 0;
}

//A value's parts (split at \), each changed by fn, joined again.
static std::string fAnonEachValue(const std::string& strValue, const std::function<std::string(const std::string&)>& fn) {
    std::string strOut;
    std::size_t intStart = 0;
    while(true) {
        const std::size_t intPos = strValue.find('\\', intStart);
        std::string strOne = strValue.substr(intStart, intPos == std::string::npos ? std::string::npos : intPos - intStart);
        while(!strOne.empty() && (strOne.back() == ' ' || strOne.back() == '\0')) {
            strOne.pop_back();
        }
        strOut += (intStart == 0 ? "" : "\\") + fn(strOne);
        if(intPos == std::string::npos) {
            break;
        }
        intStart = intPos + 1;
    }
    return strOut;
}

//A UID's replacement in the copy: the same new one for the same old one.  A DICOM-defined UID (a class, a
//well-known frame of reference) is kept.
static std::string fAnonUID(AnonState& st, const std::string& strUID) {
    if(strUID.empty() || strUID.rfind("1.2.840.10008.", 0) == 0) {
        return strUID;
    }
    auto it = st.mapUIDs.find(strUID);
    if(it == st.mapUIDs.end()) {
        it = st.mapUIDs.emplace(strUID, fNewUID()).first;
    }
    return it->second;
}

//Anonymize one data set or sequence item (at strPath), and every item of its sequences: adds what dcmodify is to
//do to change, with dictionary lines for the private sequences it has to reach into.
static void fAnonItem(const std::vector<DcmElem>& vecData, const std::string& strPath, AnonState& st, DcmChange& change) {
    for(const DcmElem& elem : vecData) {
        const TagKey& key = elem.key;
        const std::string strElem = strPath + key.toString();
        auto set = [&](const std::string& strValue) { change.vecOps.emplace_back("-m", strElem + "=" + strValue); };
        char chAction = 0;
        if(key.isPrivate()) {
            chAction = st.opt.bKeepPrivate ? 0 : 'X';           //Private.
        } else if((key.intGroup & 0xFF00) == 0x5000 || (key.intGroup & 0xFF00) == 0x6000) {
            chAction = 'X';                                     //Curves and overlays.
        } else {
            chAction = fAnonTagAction(key, st.opt);
        }
        if(chAction == 'X') {
            change.vecOps.emplace_back("-e", strElem);
        } else if(chAction == 'Z') {
            set("");
        } else if(chAction == 'C') {
            const std::string strNew = fAnonEachValue(elem.strValue, [&](const std::string& strOne) { return fAnonCleanText(strOne, st.setWords); });
            if(!elem.strValue.empty() && strNew != elem.strValue) {
                set(strNew);
                st.intCleaned++;
            }
        } else if(key == TAG_PatientName) {
            set(st.strName);
        } else if(key == TAG_PatientID) {
            set(st.strID);
        } else if(elem.vr == VR_SQ) {
            const std::size_t intBefore = change.vecOps.size();
            for(std::size_t i = 0; i < elem.vecItems.size(); i++) {
                fAnonItem(elem.vecItems[i], strElem + "[" + std::to_string(i) + "].", st, change);
            }
            if(key.isPrivate() && change.vecOps.size() > intBefore) {
                fAddDictLines(vecData, key, VR_SQ, change.setDict);
            }
        } else if(elem.vr == VR_PN) {
            set("");
        } else if(elem.vr == VR_UI) {
            if(!fAnonKeepUID(key) && !elem.strValue.empty()) {
                set(fAnonEachValue(elem.strValue, [&](const std::string& strUID) { return fAnonUID(st, strUID); }));
            }
        } else if(elem.vr == VR_DA || elem.vr == VR_DT || elem.vr == VR_TM) {
            if(st.opt.intDates == 0) {
                set("");
            } else if(st.opt.intDates == 2 && elem.vr != VR_TM && !elem.strValue.empty()) {
                set(fAnonEachValue(elem.strValue, [&](const std::string& strDate) { return fAnonShiftDate(strDate, st.lngShift); }));
            }
        }
    }
}

//Say in the data set that, and how, it was anonymized.
static void fAnonMark(const std::vector<DcmElem>& vecData, const AnonOptions& opt, DcmChange& change) {
    auto put = [&](const std::string& strPath, const std::string& strValue) { change.vecOps.emplace_back("-i", strPath + "=" + strValue); };
    put(TAG_PatientIdentityRemoved.toString(), "YES");
    std::string strMethod = "PRIMAL " + strVersionNum + " basic profile";
    strMethod += std::string("\\dates ") + (opt.intDates == 1 ? "kept" : opt.intDates == 2 ? "shifted" : "removed");
    strMethod += std::string("\\private ") + (opt.bKeepPrivate ? "kept" : "removed");
    if(opt.bKeepPatient) {
        strMethod += "\\patient characteristics kept";
    }
    if(opt.bCleanDesc) {
        strMethod += "\\descriptions cleaned";
    }
    put(TAG_DeidentificationMethod.toString(), strMethod);
    const std::string strCodes = TAG_DeidentificationMethodCodeSequence.toString();
    if(fFindElem(vecData, TAG_DeidentificationMethodCodeSequence)) {
        change.vecOps.emplace_back("-e", strCodes);
    }
    std::vector<std::pair<const char*, const char*>> vecCodes = { {"113100", "Basic Application Confidentiality Profile"} };
    if(opt.intDates == 1) {
        vecCodes.push_back({"113106", "Retain Longitudinal Temporal Information Full Dates Option"});
    } else if(opt.intDates == 2) {
        vecCodes.push_back({"113107", "Retain Longitudinal Temporal Information Modified Dates Option"});
    }
    if(opt.bKeepPatient) {
        vecCodes.push_back({"113108", "Retain Patient Characteristics Option"});
    }
    if(opt.bCleanDesc) {
        vecCodes.push_back({"113105", "Clean Descriptors Option"});
    }
    for(std::size_t i = 0; i < vecCodes.size(); i++) {
        const std::string strItem = strCodes + "[" + std::to_string(i) + "].";
        put(strItem + TAG_CodeValue.toString(), vecCodes[i].first);
        put(strItem + TAG_CodingSchemeDesignator.toString(), "DCM");
        put(strItem + TAG_CodeMeaning.toString(), vecCodes[i].second);
    }
    put(TAG_LongitudinalTemporalInformationModified.toString(), opt.intDates == 1 ? "UNMODIFIED" : opt.intDates == 2 ? "MODIFIED" : "REMOVED");
}

//Why an image may have patient details burned into its pixels, or "".
static std::string fAnonBurnedIn(const std::vector<DcmElem>& vecData) {
    std::string strModality, strClass, strBurned, strConversion, strType;
    fGetDcmValue(vecData, TAG_Modality, strModality);
    fGetDcmValue(vecData, TAG_SOPClassUID, strClass);
    fGetDcmValue(vecData, TAG_BurnedInAnnotation, strBurned);
    fGetDcmValue(vecData, TAG_ConversionType, strConversion);
    fGetDcmValue(vecData, TAG_ImageType, strType);
    trim(strModality);
    trim(strClass);
    trim(strBurned);
    trim(strConversion);
    if(strBurned == "YES") {
        return "Burned In Annotation is YES";
    }
    if(strModality == "US") {
        return "ultrasound";
    }
    if(strModality == "SC" || strClass == "1.2.840.10008.5.1.4.1.1.7" || strClass.rfind("1.2.840.10008.5.1.4.1.1.7.", 0) == 0 || !strConversion.empty()) {
        return "secondary capture";
    }
    if(strType.find("SCREEN") != std::string::npos) {
        return "screen capture";
    }
    if(strModality == "DOC" || strClass.rfind("1.2.840.10008.5.1.4.1.1.104.", 0) == 0) {
        return "encapsulated document";
    }
    return "";
}

//Make an anonymized copy of a study from the .dcm files in srcDir (the study's folder, or a destination's
//copy of it) under a new PRIMAL ID in the receiver's out_dir, and record it.  Returns the new ID, or ""
//with the reason.  intImages: how many images it has; strFlag: why some may have details burned into
//their pixels ("" if none).
static std::string fMakeAnonCopy(MYSQL* mconnect, const std::string& strOld, const fs::path& srcDir, const AnonOptions& opt, int& intImages,
                                 std::string& strFlag, std::string& strWhy) {
    intImages = 0;
    strFlag.clear();
    const std::string strServerSql = fSqlStr(mconnect, fServerName(), 64);
    const std::string strOldSql = fSqlStr(mconnect, strOld, 32);
    bool bFound = false;
    const std::string strRecId = fScalar(mconnect, "SELECT rec_id FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " LIMIT 1;", &bFound);
    if(!bFound) {
        strWhy = "there is no receive of " + strOld + " on this server.";
        return "";
    }
    if(fScalar(mconnect, "SELECT COUNT(*) FROM image WHERE puid = " + strOldSql + " AND servername = " + strServerSql
               + " AND fkey IS NOT NULL AND fkey <> '' AND fkey <> '0';") != "0") {
        strWhy = "the study's images are stored encrypted, so they can't be anonymized.";
        return "";
    }
    std::error_code ec;
    std::vector<fs::path> vecFiles;
    if(!srcDir.empty() && fs::is_directory(srcDir, ec)) {
        vecFiles = fListDcmFiles(srcDir);
    }
    if(vecFiles.empty()) {
        strWhy = "there are no DICOM files in " + (srcDir.empty() ? std::string("the study's folder") : srcDir.string()) + ".";
        return "";
    }
    RecDirs dirs;
    if(!fGetRecDirs(mconnect, strRecId, strOld, "ANON ", dirs) || dirs.strOutDir.empty()) {
        strWhy = "receiver " + strRecId + " has no out_dir.";
        return "";
    }
    std::string strNew;
    for(int intTry = 0; intTry < 50; intTry++) {
        strNew = fNewPUID(strRecId);
        if(fScalar(mconnect, "SELECT COUNT(*) FROM receive WHERE puid = " + fSqlStr(mconnect, strNew, 32) + ";") == "0"
           && !fs::exists(fs::path(dirs.strOutDir) / strNew, ec) && !fs::exists(fs::path(dirs.strOutDir) / (strNew + ".copying"), ec)) {
            break;
        }
        strNew.clear();
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    if(strNew.empty()) {
        strWhy = "no free PRIMAL ID could be made.";
        return "";
    }
    const fs::path newDir = fs::path(dirs.strOutDir) / strNew;
    const fs::path tmpDir = fs::path(dirs.strOutDir) / (strNew + ".copying");

    AnonState st;
    st.opt = opt;
    st.strName = "ANON^" + fAnonRandomText(8);
    st.strID = "ANON" + fAnonRandomText(12);
    st.lngShift = 30 + static_cast<long>(fRand() % 3621);     //30 days to about 10 years.
    struct NewImage {
        std::string strFile, strSOP, strSeries, strStudy, strXfer, strModality, strSeriesDesc;
    };
    std::vector<NewImage> vecNew;
    std::map<std::string, int> mapFlags;
    try {
        std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecFiles);
        for(std::size_t i = 0; i < vecFiles.size(); i++) {
            if(!vecDocs[i].bOK) {
                throw std::runtime_error(vecFiles[i].filename().string() + ": " + vecDocs[i].strError);
            }
            //descriptions=clean: the names and IDs of the whole study, gathered first, so a description is
            //cleaned of a name that appears only in another file.
            if(opt.bCleanDesc) {
                fAnonCollect(vecDocs[i].vecData, st.setWords);
            }
        }
        const TempFolder temp;
        fs::create_directory(tmpDir);
        std::vector<fs::path> vecNewPaths;
        for(std::size_t i = 0; i < vecFiles.size(); i++) {
            const std::string strName = vecFiles[i].filename().string();
            const DcmDoc& doc = vecDocs[i];
            const std::string strBurned = fAnonBurnedIn(doc.vecData);
            if(!strBurned.empty()) {
                mapFlags[strBurned]++;
            }
            NewImage img;
            fGetDcmValue(doc.vecData, TAG_SOPInstanceUID, img.strSOP);
            fGetDcmValue(doc.vecData, TAG_StudyInstanceUID, img.strStudy);
            if(img.strSOP.empty() || img.strStudy.empty()) {
                throw std::runtime_error(strName + " has no SOP Instance UID or Study Instance UID.");
            }
            DcmChange change;
            change.vecOptions = { "-le", "-nrc" };
            fAnonItem(doc.vecData, "", st, change);
            fAnonMark(doc.vecData, opt, change);
            img.strXfer = doc.strXfer;
            img.strSOP = fAnonUID(st, img.strSOP);
            //The file name: storescp's modality prefix with the new SOP Instance UID (the old one was in it).
            std::string strPrefix = strName.substr(0, strName.find('.'));
            if(strPrefix.empty() || strPrefix.size() > 8 || !std::all_of(strPrefix.begin(), strPrefix.end(), [](unsigned char c) { return std::isalpha(c); })) {
                strPrefix = "IM";
            }
            img.strFile = strPrefix + "." + img.strSOP + ".dcm";
            //dcmconv writes the file with a new meta header, so nothing about who sent it; dcmodify does the rest.
            const std::string strNewFile = (tmpDir / img.strFile).string();
            std::string strOutput;
            if(fRunCommand({ fDcmtk("dcmconv"), "-e", vecFiles[i].string(), strNewFile }, strOutput) != 0) {
                throw std::runtime_error(strName + ": dcmconv failed: " + fDcmtkError(strOutput));
            }
            if(!fDcmModify({ strNewFile }, change.vecOptions, change.vecOps, change.setDict, temp, strOutput, strWhy)) {
                throw std::runtime_error(strName + ": " + strWhy);
            }
            vecNewPaths.push_back(strNewFile);
            vecNew.push_back(img);
        }
        //What the copy's rows say, from its files.
        vecDocs = fReadDcmFiles(vecNewPaths, { TAG_SOPInstanceUID, TAG_SeriesInstanceUID, TAG_StudyInstanceUID, TAG_Modality, TAG_SeriesDescription });
        for(std::size_t i = 0; i < vecNew.size(); i++) {
            std::string strSOP;
            fGetDcmValue(vecDocs[i].vecData, TAG_SOPInstanceUID, strSOP);
            if(!vecDocs[i].bOK || strSOP != vecNew[i].strSOP) {
                throw std::runtime_error(vecFiles[i].filename().string() + ": the anonymized file can't be read back.");
            }
            fGetDcmValue(vecDocs[i].vecData, TAG_SeriesInstanceUID, vecNew[i].strSeries);
            fGetDcmValue(vecDocs[i].vecData, TAG_StudyInstanceUID, vecNew[i].strStudy);
            fGetDcmValue(vecDocs[i].vecData, TAG_Modality, vecNew[i].strModality);
            fGetDcmValue(vecDocs[i].vecData, TAG_SeriesDescription, vecNew[i].strSeriesDesc);
        }
        fs::rename(tmpDir, newDir);
    } catch(const std::exception& e) {
        fs::remove_all(tmpDir, ec);
        strWhy = e.what();
        return "";
    }

    //Record it: the receive (anon_of), its series and images, linked for now to the original's study row
    //(for its package.conf values and organization); fRecordEditCopy then gives it its own rows.
    const std::string strNewSql = fSqlStr(mconnect, strNew, 32);
    const std::string strNewDirSql = fSqlStr(mconnect, newDir.string(), 256);
    std::vector<std::string> vecSql = {
        "START TRANSACTION;",
        "INSERT INTO receive (puid, group_puid, anon_of, fullpath, servername, SIUID, rec_id, tstartrec, tendrec, rec_images, rerror, senderAET, callingAET, complete, status)"
            " SELECT " + strNewSql + ", " + strNewSql + ", puid, " + strNewDirSql + ", servername, " + fSqlStr(mconnect, vecNew[0].strStudy, 68)
            + ", rec_id, NOW(), NOW(), " + std::to_string(vecNew.size()) + ", 0, 'ANON', callingAET, 1, 'p'"
            " FROM receive WHERE puid = " + strOldSql + " AND servername = " + strServerSql + " LIMIT 1;",
        "INSERT IGNORE INTO study_puid (studyID, puid) SELECT studyID, " + strNewSql + " FROM study_puid WHERE puid = " + strOldSql + " ORDER BY studyID DESC LIMIT 1;" };
    std::map<std::string, std::pair<const NewImage*, int>> mapSeries;
    for(const NewImage& img : vecNew) {
        auto& series = mapSeries[img.strSeries];
        if(!series.first) {
            series.first = &img;
        }
        series.second++;
        vecSql.push_back("INSERT INTO image SET SOPIUID = " + fSqlStr(mconnect, img.strSOP, 68) + ", SERIUID = " + fSqlStr(mconnect, img.strSeries, 68)
                         + ", puid = " + strNewSql + ", servername = " + strServerSql + ", ifilename = " + fSqlStr(mconnect, img.strFile, 128)
                         + ", idate = NOW(), ilocation = " + strNewDirSql + ", TransferSyntaxUID = " + fSqlStr(mconnect, img.strXfer, 64)
                         + " ON DUPLICATE KEY UPDATE ifilename = VALUES(ifilename);");
    }
    for(const auto& series : mapSeries) {
        const NewImage& img = *series.second.first;
        vecSql.push_back("INSERT INTO series SET SIUID = " + fSqlStr(mconnect, img.strStudy, 68) + ", SERIUID = " + fSqlStr(mconnect, img.strSeries, 68)
                         + ", puid = " + strNewSql + ", SeriesDesc = " + fSqlStr(mconnect, img.strSeriesDesc, 256) + ", SeriesNumImg = "
                         + std::to_string(series.second.second) + ", Modality = " + fSqlStr(mconnect, img.strModality, 16) + ";");
    }
    vecSql.push_back("COMMIT;");
    for(const std::string& strSql : vecSql) {
        if(mysql_query(mconnect, strSql.c_str()) != 0) {
            strWhy = "recording the copy failed: " + std::string(mysql_error(mconnect)) + " (" + strSql.substr(0, 60) + "...)";
            mysql_query(mconnect, "ROLLBACK;");
            fs::remove_all(newDir, ec);
            return "";
        }
    }
    std::string strRecordWhy;
    if(!fRecordEditCopy(mconnect, strNew, strRecordWhy)) {
        fWriteLog(strNew + " ANON  The study list may not show the copy right: " + strRecordWhy, "/var/log/primal/primal.log");
    }
    intImages = static_cast<int>(vecNew.size());
    int intFlagged = 0;
    std::string strWhyFlagged;
    for(const auto& flag : mapFlags) {
        intFlagged += flag.second;
        strWhyFlagged += (strWhyFlagged.empty() ? "" : ", ") + flag.first;
    }
    if(intFlagged > 0) {
        strFlag = std::to_string(intFlagged) + " of " + std::to_string(intImages) + " image(s) may have patient details burned into the pixels ("
                  + strWhyFlagged + ")";
    }
    fWriteLog(strOld + " ANON  Anonymized copy " + strNew + " made (" + fAnonOptionsText(opt) + "): " + std::to_string(intImages) + " image(s)."
              + (opt.bCleanDesc ? "  Names or IDs taken out of " + std::to_string(st.intCleaned) + " description value(s)." : std::string())
              + (strFlag.empty() ? "" : "  " + strFlag + "."), "/var/log/primal/primal.log");
    fWriteLog(strNew + " ANON  Anonymized copy of " + strOld + ".", "/var/log/primal/primal.log");
    return strNew;
}

//Record a rule's anonymized copy (or its failure) as a done tag_edit request, so the study's page shows it.
static void fAnonRecordRule(MYSQL* mconnect, const std::string& strOld, const std::string& strNew, const AnonOptions& opt, const std::string& strRule,
                            bool bOK, const std::string& strMessage) {
    const std::string strSql = "INSERT INTO tag_edit SET puid = " + fSqlStr(mconnect, strOld, 32) + ", servername = " + fSqlStr(mconnect, fServerName(), 64)
        + ", action = 3, options = " + fSqlStr(mconnect, fAnonOptionsText(opt), 64) + ", trequest = NOW(), requested_by = "
        + fSqlStr(mconnect, fTrunc("rule:" + strRule, 128), 512) + ", tdone = NOW(), status = " + (bOK ? "2" : "3") + ", draft_puid = "
        + (strNew.empty() ? std::string("NULL") : fSqlStr(mconnect, strNew, 32)) + ", message = " + fSqlStr(mconnect, fTrunc(strMessage, 256), 1024) + ";";
    if(mysql_query(mconnect, strSql.c_str()) != 0) {
        fWriteLog(strOld + " ANON  Cannot record the anonymizing: " + std::string(mysql_error(mconnect)), "/var/log/primal/primal.log");
    }
}

static void fTagEditRequests(MYSQL* mconnect) {
    const std::string strServer = fServerName();
    const std::string strServerSql = fSqlStr(mconnect, strServer, 64);
    std::vector<std::vector<std::string>> vecRequests;
    if(mysql_query(mconnect, ("SELECT id, puid, action, IFNULL(options, '') FROM tag_edit WHERE status = 0 AND servername = " + strServerSql + " ORDER BY id;").c_str()) != 0) {
        //Before primal_db upgrade has added the table: say so once.
        fLogOnce("tag_edit:sql", "EDIT  Tag edit requests can't be read: " + std::string(mysql_error(mconnect)));
        return;
    }
    if(MYSQL_RES* result = mysql_store_result(mconnect)) {
        while(MYSQL_ROW row = mysql_fetch_row(result)) {
            vecRequests.push_back({ fRowStr(row, 0), fRowStr(row, 1), fRowStr(row, 2), fRowStr(row, 3) });
        }
        mysql_free_result(result);
    }
    for(const auto& request : vecRequests) {
        const std::string& strID = request[0];
        const std::string& strSrc = request[1];
        const std::string strSrcSql = fSqlStr(mconnect, strSrc, 32);
        //Edits and anonymizing make a copy of the study: left waiting while that disk has no room (deleting goes ahead).
        if(request[2] != "2") {
            std::string strWhy;
            if(!fRecHasRoom(mconnect, fRecIdFromPUID(strSrc), false, "tag edit or anonymize of " + strSrc, strWhy)) {
                fDiskWaitLog("tagedit:" + strID, strSrc + " EDIT  Request " + strID + " waits: " + strWhy + ".");
                continue;
            }
            fDiskWaitOver("tagedit:" + strID);
        }
        //Claim it, so it is done once.
        if(mysql_query(mconnect, ("UPDATE tag_edit SET status = 1 WHERE id = " + strID + " AND status = 0;").c_str()) != 0
           || mysql_affected_rows(mconnect) != 1) {
            continue;
        }
        auto fail = [&](const std::string& strWhy) {
            fWriteLog(strSrc + " EDIT  Tag edit request " + strID + " failed: " + strWhy, "/var/log/primal/primal.log");
            mysql_query(mconnect, ("UPDATE tag_edit SET status = 3, tdone = NOW(), message = " + fSqlStr(mconnect, strWhy, 256)
                                   + " WHERE id = " + strID + ";").c_str());
        };
        auto done = [&](const std::string& strDraft, const std::string& strMessage) {
            mysql_query(mconnect, ("UPDATE tag_edit SET status = 2, tdone = NOW(), draft_puid = " + fSqlStr(mconnect, strDraft, 32) + ", message = "
                                   + fSqlStr(mconnect, strMessage, 256) + " WHERE id = " + strID + ";").c_str());
        };

        //Delete an unsent edited copy.
        if(request[2] == "2") {
            std::string strWhy;
            if(!fIsEditDraft(mconnect, strSrc)) {
                fail("only an edited or anonymized copy that hasn't been sent can be deleted.");
            } else if(fScalar(mconnect, "SELECT COUNT(*) FROM tag_edit WHERE status < 2 AND id <> " + strID + " AND (puid = " + strSrcSql
                              + " OR draft_puid = " + strSrcSql + ");") != "0") {
                fail("another request for this copy is waiting.");
            } else if(!fRemoveEditCopy(mconnect, strSrc, strWhy)) {
                fail("removing the copy failed: " + strWhy);
            } else {
                fWriteLog(strSrc + " EDIT  Edited copy deleted (request " + strID + ").", "/var/log/primal/primal.log");
                done(strSrc, "Deleted.");
            }
            continue;
        }

        //Anonymize (the button): an anonymized copy, not sent.
        if(request[2] == "3") {
            AnonOptions opt;
            std::string strWhy, strFlag;
            int intImages = 0;
            if(!fParseAnonOptions(request[3], opt, strWhy)) {
                fail(strWhy);
                continue;
            }
            if(fScalar(mconnect, "SELECT COUNT(*) FROM receive WHERE puid = " + strSrcSql + " AND servername = " + strServerSql + " AND complete = 0;") != "0"
               || fScalar(mconnect, "SELECT COUNT(*) FROM process WHERE puid = " + strSrcSql + " AND servername = " + strServerSql + " AND complete = 0;") != "0") {
                fail("the study is still being received or processed; try again when it is done.");
                continue;
            }
            const fs::path srcDir = fScalar(mconnect, "SELECT ilocation FROM image WHERE puid = " + strSrcSql + " AND servername = " + strServerSql
                                            + " AND ilocation IS NOT NULL AND ilocation <> '' LIMIT 1;");
            const std::string strNew = fMakeAnonCopy(mconnect, strSrc, srcDir, opt, intImages, strFlag, strWhy);
            if(strNew.empty()) {
                fail(strWhy);
                continue;
            }
            mysql_query(mconnect, ("UPDATE tag_edit SET options = " + fSqlStr(mconnect, fAnonOptionsText(opt), 64) + " WHERE id = " + strID + ";").c_str());
            fWriteLog(strNew + " ANON  Request " + strID + " by " + fScalar(mconnect, "SELECT requested_by FROM tag_edit WHERE id = " + strID + ";") + ".",
                      "/var/log/primal/primal.log");
            done(strNew, std::to_string(intImages) + " image(s) anonymized; the copy hasn't been sent."
                         + (strFlag.empty() ? std::string() : "  WARNING: " + strFlag + "; look at them before sending."));
            continue;
        }

        //The changes, checked again.
        std::vector<std::vector<std::string>> vecChanges;
        if(!fQueryRows(mconnect, "SELECT id, tag, scope, seriuid, sopiuid, new_value FROM tag_edit_change WHERE edit_id = " + strID + " ORDER BY id;", vecChanges)
           || vecChanges.empty()) {
            fail("the request has no changes.");
            continue;
        }
        struct Change {
            std::string strRowID, strTag, strSeries, strSOP, strValue, strOld;
            int intScope = 1;
            TagKey key;
            VRCode vr = VR_UNKNOWN;
            int intImages = 0;
            bool bNonAscii = false;
        };
        std::vector<Change> vecChange;
        std::string strWhy;
        for(const auto& vecRow : vecChanges) {
            Change c;
            c.strRowID = vecRow[0];
            c.strTag = vecRow[1];
            c.intScope = std::atoi(vecRow[2].c_str());
            c.strSeries = vecRow[3];
            c.strSOP = vecRow[4];
            c.strValue = vecRow[5];
            if(!fTagEditTag(c.strTag, c.key, c.vr, strWhy) || !fTagEditValue(c.vr, c.strValue, strWhy)) {
                strWhy = c.strTag + ": " + strWhy;
                break;
            }
            if(c.intScope < 1 || c.intScope > 3 || (c.intScope == 2 && c.strSeries.empty()) || (c.intScope == 3 && c.strSOP.empty())) {
                strWhy = c.strTag + ": the change has no valid scope.";
                break;
            }
            c.bNonAscii = std::any_of(c.strValue.begin(), c.strValue.end(), [](unsigned char ch) { return ch >= 0x80; });
            vecChange.push_back(c);
        }
        if(!strWhy.empty()) {
            fail(strWhy);
            continue;
        }

        //Not while the study is still being received or processed.
        if(fScalar(mconnect, "SELECT COUNT(*) FROM receive WHERE puid = " + strSrcSql + " AND servername = " + strServerSql + " AND complete = 0;") != "0"
           || fScalar(mconnect, "SELECT COUNT(*) FROM process WHERE puid = " + strSrcSql + " AND servername = " + strServerSql + " AND complete = 0;") != "0") {
            fail("the study is still being received or processed; try again when it is done.");
            continue;
        }
        //The copy to change.
        std::string strTarget;
        bool bNewCopy = false;
        if(fIsEditDraft(mconnect, strSrc)) {
            strTarget = strSrc;
        } else {
            strTarget = fScalar(mconnect, "SELECT r.puid FROM receive r WHERE r.edit_of = " + strSrcSql + " AND r.servername = " + strServerSql
                                + " AND NOT EXISTS (SELECT 1 FROM send s WHERE s.puid = r.puid) ORDER BY r.id DESC LIMIT 1;");
            if(strTarget.empty()) {
                strTarget = fMakeEditCopy(mconnect, strSrc, strWhy);
                if(strTarget.empty()) {
                    fail(strWhy);
                    continue;
                }
                bNewCopy = true;
            }
        }
        const std::string strTargetSql = fSqlStr(mconnect, strTarget, 32);
        auto failCopy = [&](const std::string& strReason) {
            std::string strIgnore;
            if(bNewCopy) {
                fRemoveEditCopy(mconnect, strTarget, strIgnore);
            }
            fail(strReason);
        };
        if(fScalar(mconnect, "SELECT COUNT(*) FROM image WHERE puid = " + strTargetSql + " AND servername = " + strServerSql
                   + " AND fkey IS NOT NULL AND fkey <> '' AND fkey <> '0';") != "0") {
            failCopy("the study's images are stored encrypted, so they can't be edited.");
            continue;
        }
        std::vector<std::vector<std::string>> vecImages;
        if(!fQueryRows(mconnect, "SELECT CONCAT(ilocation, '/', ifilename), SERIUID, SOPIUID FROM image WHERE puid = " + strTargetSql + " AND servername = "
                       + strServerSql + " ORDER BY ifilename;", vecImages) || vecImages.empty()) {
            failCopy("the copy has no images.");
            continue;
        }

        //Change a copy of each file, beside it; swap them all in only when every one is made.
        std::vector<DcmChange> vecSaved;
        std::error_code ec;
        try {
            const TempFolder temp;
            std::vector<fs::path> vecPaths;
            std::vector<std::vector<Change*>> vecPathChanges;
            for(const auto& vecImage : vecImages) {
                std::vector<Change*> vecHere;
                for(Change& c : vecChange) {
                    if(c.intScope == 1 || (c.intScope == 2 && c.strSeries == vecImage[1]) || (c.intScope == 3 && c.strSOP == vecImage[2])) {
                        vecHere.push_back(&c);
                    }
                }
                if(!vecHere.empty()) {
                    vecPaths.push_back(vecImage[0]);
                    vecPathChanges.push_back(vecHere);
                }
            }
            std::vector<TagKey> vecTags = { TAG_SpecificCharacterSet };
            for(const Change& c : vecChange) {
                vecTags.push_back(c.key);
            }
            const std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecPaths, vecTags);
            for(std::size_t i = 0; i < vecPaths.size() && strWhy.empty(); i++) {
                const std::string strName = vecPaths[i].filename().string();
                if(!vecDocs[i].bOK) {
                    strWhy = strName + ": " + vecDocs[i].strError;
                    break;
                }
                std::string strCharset;
                fGetDcmValue(vecDocs[i].vecData, TAG_SpecificCharacterSet, strCharset);
                DcmChange change;
                change.filePath = vecPaths[i];
                change.vecOptions = { "-le", "-nrc" };
                for(Change* c : vecPathChanges[i]) {
                    if(c->bNonAscii && strCharset.find("ISO_IR 192") == std::string::npos) {
                        strWhy = c->strTag + ": the value has characters other than plain ASCII, but " + strName
                                 + " isn't in UTF-8 (its Specific Character Set is '" + strCharset + "').";
                        break;
                    }
                    if(c->intImages == 0) {
                        //The value before, from the first image changed, as UTF-8.
                        const DcmDoc docOld = fReadDcmFiles({ vecPaths[i] }, { c->key }, true)[0];
                        if(docOld.bOK) {
                            if(!fGetDcmValue(docOld.vecData, c->key, c->strOld)) {
                                c->strOld = "(not there)";
                            }
                            c->strOld = fValidUtf8(c->strOld);
                        }
                    }
                    const DcmElem* pElem = fFindElem(vecDocs[i].vecData, c->key);
                    if(pElem && pElem->vr != c->vr) {
                        change.vecOps.emplace_back("-e", c->key.toString());    //Stored with another VR: put back with its own.
                    }
                    change.vecOps.emplace_back("-i", c->key.toString() + "=" + c->strValue);
                    c->intImages++;
                }
                vecSaved.push_back(std::move(change));
            }
            if(strWhy.empty()) {
                fChangeCopies(vecSaved, temp);
                for(const DcmChange& change : vecSaved) {
                    if(!change.strError.empty()) {
                        strWhy = change.filePath.filename().string() + ": " + change.strError;
                        break;
                    }
                }
            }
        } catch(const std::exception& e) {
            strWhy = e.what();
        }
        if(strWhy.empty() && vecSaved.empty()) {
            strWhy = "no image of the copy matches the changes' series or image.";
        }
        if(!strWhy.empty()) {
            for(const DcmChange& change : vecSaved) {
                if(!change.tmpPath.empty()) {
                    fs::remove(change.tmpPath, ec);
                }
            }
            failCopy(strWhy);
            continue;
        }
        int intSwapped = 0;
        for(DcmChange& change : vecSaved) {
            if(!fSwapIn(change)) {
                strWhy = change.filePath.filename().string() + ": " + change.strError;
                break;
            }
            intSwapped++;
        }
        if(!strWhy.empty()) {
            //Some files are changed and some not: keep the copy (never the original) and say so.
            for(const DcmChange& change : vecSaved) {
                fs::remove(change.tmpPath, ec);
            }
            fail(strWhy + "  " + std::to_string(intSwapped) + " of " + std::to_string(vecSaved.size()) + " image(s) of " + strTarget
                 + " were changed; delete that copy and edit again.");
            continue;
        }

        //Record what was changed, and make the copy's rows match its files.
        std::string strList;
        for(const Change& c : vecChange) {
            mysql_query(mconnect, ("UPDATE tag_edit_change SET old_value = " + fSqlStr(mconnect, c.strOld, 1000000) + ", images = " + std::to_string(c.intImages)
                                   + " WHERE id = " + c.strRowID + ";").c_str());
            strList += (strList.empty() ? "" : ", ") + c.strTag + " '" + fTrunc(c.strOld, 64) + "' -> '" + fTrunc(c.strValue, 64) + "' ("
                       + std::to_string(c.intImages) + " image(s))";
        }
        std::string strMessage = std::to_string(vecSaved.size()) + " image(s) changed.";
        if(!fRecordEditCopy(mconnect, strTarget, strWhy)) {
            strMessage += "  The study list may still show the old values: " + strWhy;
            fWriteLog(strTarget + " EDIT  " + strWhy, "/var/log/primal/primal.log");
        }
        fWriteLog(strTarget + " EDIT  Request " + strID + " by " + fScalar(mconnect, "SELECT requested_by FROM tag_edit WHERE id = " + strID + ";")
                  + (strTarget == strSrc ? "" : " (on " + strSrc + ")") + ": " + strList + ".", "/var/log/primal/primal.log");
        done(strTarget, strMessage);
    }
}

//---------------------------------------------------------------------------------------------------
//HL7 receivers (rec_type 3).  An HL7 engine (Mirth Connect or any other) inserts each whole message, as
//received, into mirth_primal.hl7_msg on this machine's own database server (connectHL7DB), even when the
//primal database is a central one.  (The key image workflow's mirth_primal.rec is separate and unchanged.)  On every pass of the end
//receive thread, fHL7Intake:
//  1. Claims each new message (status 0 -> 1) for one of this server's active HL7 receivers: the one in
//     its rec_id, or, if rec_id is empty, this server's lowest-numbered HL7 receiver.  A message whose
//     rec_id is another server's receiver is left for that server.  A claim older than 10 minutes (the
//     server stopped part way) is released and done again.
//  2. Gives it a PRIMAL ID (<receiver>_<date>_<time>, as for studies), parses it, and runs the
//     receiver's HL7 rules (and the !Global! ones) on it, in rule order.  A rule's Tag is a field
//     reference (Hl7Ref): it matches if any value there meets its condition, with the same operators as
//     tag rules.  Stop ends the rules for the message; the other actions only log the match for now.
//  3. Records it in primal.hl7msg (shown on the HL7 Messages page) and marks the inbox row 2 (done) or 3
//     (failed, error says why: the message couldn't be parsed or a rule failed).
//Done messages are deleted from both tables after config hl7_keep_days days (90; 0 keeps them).
//---------------------------------------------------------------------------------------------------

//A parsed HL7 message (ER7, the usual | form).  Segments end in CR (LF and CRLF are accepted too); the
//separators come from MSH-1 and MSH-2.  Each segment is its fields, [0] being its name; MSH gets MSH-1 put
//in, so MSH-n is [n] as for every other segment.
struct Hl7Message {
    char cField = '|', cComp = '^', cRep = '~', cEsc = '\\', cSub = '&';
    std::vector<std::vector<std::string>> vecSegs;
    std::string strText;    //The segments, one per line (LF), for MSG.
};

static std::vector<std::string> fSplitChar(const std::string& str, char c) {
    std::vector<std::string> vecParts;
    std::size_t intStart = 0;
    while(true) {
        const std::size_t intPos = str.find(c, intStart);
        vecParts.push_back(str.substr(intStart, intPos == std::string::npos ? std::string::npos : intPos - intStart));
        if(intPos == std::string::npos) {
            return vecParts;
        }
        intStart = intPos + 1;
    }
}

//Parse a message.  False (strError says why) if it doesn't start with an MSH segment.
static bool fParseHl7(const std::string& strRaw, Hl7Message& msg, std::string& strError) {
    msg = Hl7Message();
    std::string strLine;
    std::vector<std::string> vecLines;
    for(char c : strRaw) {
        if(c == '\r' || c == '\n') {
            if(!strLine.empty()) {
                vecLines.push_back(strLine);
            }
            strLine.clear();
        } else if(c != '\x0b' && c != '\x1c') {   //MLLP framing, if the engine kept it.
            strLine += c;
        }
    }
    if(!strLine.empty()) {
        vecLines.push_back(strLine);
    }
    while(!vecLines.empty() && vecLines[0].find_first_not_of(" \t") != 0) {
        trim(vecLines[0]);
        if(vecLines[0].empty()) {
            vecLines.erase(vecLines.begin());
        } else {
            break;
        }
    }
    if(vecLines.empty() || vecLines[0].size() < 8 || vecLines[0].compare(0, 3, "MSH") != 0) {
        strError = "it doesn't start with an MSH segment";
        return false;
    }
    msg.cField = vecLines[0][3];
    const std::string strEnc = vecLines[0].substr(4, vecLines[0].find(msg.cField, 4) - 4);
    if(strEnc.size() < 3) {
        strError = "MSH-2 (the encoding characters) is '" + strEnc + "'";
        return false;
    }
    msg.cComp = strEnc[0];
    msg.cRep = strEnc[1];
    msg.cEsc = strEnc[2];
    if(strEnc.size() > 3) {
        msg.cSub = strEnc[3];
    }
    for(const std::string& strSeg : vecLines) {
        std::vector<std::string> vecFields = fSplitChar(strSeg, msg.cField);
        if(vecFields[0] == "MSH") {
            vecFields.insert(vecFields.begin() + 1, std::string(1, msg.cField));
        }
        msg.vecSegs.push_back(std::move(vecFields));
        msg.strText += strSeg + "\n";
    }
    return true;
}

//A component or subcomponent with its escape sequences decoded: \F\ \S\ \T\ \R\ \E\ to the separators,
//\Xhh..\ to those bytes.  Others (\H\, \N\, \.br\...) are left as they are.
static std::string fHl7Unescape(const std::string& str, const Hl7Message& msg) {
    std::string strOut;
    for(std::size_t i = 0; i < str.size(); i++) {
        if(str[i] != msg.cEsc) {
            strOut += str[i];
            continue;
        }
        const std::size_t intEnd = str.find(msg.cEsc, i + 1);
        if(intEnd == std::string::npos) {
            strOut += str.substr(i);
            break;
        }
        const std::string strCode = str.substr(i + 1, intEnd - i - 1);
        if(strCode == "F") {
            strOut += msg.cField;
        } else if(strCode == "S") {
            strOut += msg.cComp;
        } else if(strCode == "T") {
            strOut += msg.cSub;
        } else if(strCode == "R") {
            strOut += msg.cRep;
        } else if(strCode == "E") {
            strOut += msg.cEsc;
        } else if(strCode.size() > 1 && strCode[0] == 'X' && strCode.size() % 2 == 1
                  && std::all_of(strCode.begin() + 1, strCode.end(), [](unsigned char c) { return std::isxdigit(c); })) {
            for(std::size_t k = 1; k < strCode.size(); k += 2) {
                strOut += static_cast<char>(std::stoi(strCode.substr(k, 2), nullptr, 16));
            }
        } else {
            strOut += str.substr(i, intEnd - i + 1);
        }
        i = intEnd;
    }
    return strOut;
}

//Every value at a field reference: one per matching segment and field repetition.  A whole segment or a
//whole field repetition is given as written; a component or subcomponent is decoded.  Empty if the message
//has no such segment or field.
static std::vector<std::string> fHl7Values(const Hl7Message& msg, const Hl7Ref& ref) {
    std::vector<std::string> vecValues;
    if(ref.bWholeMsg) {
        vecValues.push_back(msg.strText);
        return vecValues;
    }
    for(const auto& vecFields : msg.vecSegs) {
        if(vecFields[0] != ref.strSeg) {
            continue;
        }
        if(ref.intField == 0) {
            std::string strSeg = vecFields[0];
            for(std::size_t i = 1; i < vecFields.size(); i++) {
                if(!(vecFields[0] == "MSH" && i == 1)) {
                    strSeg += msg.cField + vecFields[i];
                }
            }
            vecValues.push_back(strSeg);
            continue;
        }
        if(static_cast<std::size_t>(ref.intField) >= vecFields.size()) {
            continue;
        }
        const std::string& strField = vecFields[ref.intField];
        if(vecFields[0] == "MSH" && ref.intField <= 2) {
            vecValues.push_back(strField);   //The separators themselves.
            continue;
        }
        for(const std::string& strRep : fSplitChar(strField, msg.cRep)) {
            if(ref.intComp == 0) {
                vecValues.push_back(strRep);
                continue;
            }
            const std::vector<std::string> vecComps = fSplitChar(strRep, msg.cComp);
            std::string strComp = (static_cast<std::size_t>(ref.intComp) <= vecComps.size()) ? vecComps[ref.intComp - 1] : "";
            if(ref.intSub > 0) {
                const std::vector<std::string> vecSubs = fSplitChar(strComp, msg.cSub);
                strComp = (static_cast<std::size_t>(ref.intSub) <= vecSubs.size()) ? vecSubs[ref.intSub - 1] : "";
            }
            vecValues.push_back(fHl7Unescape(strComp, msg));
        }
    }
    return vecValues;
}

//The first value at a field reference ("" if none), for the message list.
static std::string fHl7First(const Hl7Message& msg, const std::string& strRef) {
    Hl7Ref ref;
    if(!fParseHl7Ref(strRef, ref)) {
        return "";
    }
    const std::vector<std::string> vecValues = fHl7Values(msg, ref);
    return vecValues.empty() ? "" : vecValues[0];
}

//Run an HL7 receiver's rules on one message.  False if a rule failed (logged).
static bool fApplyHl7Rules(MYSQL* mconnect, const std::string& strPUID, const std::string& strRecId, const Hl7Message& msg) {
    static const std::map<std::string, std::string> mapActions = {
        {"1", "Pass"}, {"2", "Drop"}, {"4", "Error"}, {"5", "Send"}, {"6", "Jump"}, {"7", "Modify"}, {"8", "SR->SC"}, {"9", "Anonymize"}};
    bool bAllOK = true;
    for(const ProcRule& rule : fLoadRules(mconnect, strRecId, strPUID)) {
        if(rule.strType != "hl7" || !rule.bUsable) {
            continue;   //DICOM rules (tag, VR, script) don't apply to messages.
        }
        const std::string strPrefix = strPUID + " HL7  " + rule.strName + " ";
        const std::vector<std::string> vecValues = fHl7Values(msg, rule.hl7Ref);
        if(vecValues.empty()) {
            fWriteLog(strPrefix + "the message has no " + rule.strTag + ".  Skipping.", "/var/log/primal/primal.log");
            continue;
        }
        bool bMatch = false;
        std::string strMatched;
        try {
            for(const std::string& strValue : vecValues) {
                if(fRuleCondMatch(rule.strOp, rule.pRegexCond.get(), rule.strCond, strValue)) {
                    bMatch = true;
                    strMatched = strValue;
                    break;
                }
            }
        } catch(const PrimRegexError& e) {
            fWriteLog(strPrefix + "condition regex '" + rule.strCond + "' failed while matching: " + e.what() + ".", "/var/log/primal/primal.log");
            bAllOK = false;
            continue;
        }
        const std::string strShown = rule.hl7Ref.bWholeMsg ? std::string("the message") : "'" + strMatched.substr(0, 200) + "'";
        if(!bMatch) {
            fWriteLog(strPrefix + rule.strTag + " does not match the condition.  Skipping.", "/var/log/primal/primal.log");
            continue;
        }
        if(rule.strAction == "3") {
            fWriteLog(strPrefix + rule.strTag + " " + strShown + " matches.  Stop: no more rules for this message.", "/var/log/primal/primal.log");
            break;
        }
        auto it = mapActions.find(rule.strAction);
        fWriteLog(strPrefix + rule.strTag + " " + strShown + " matches.  " + (it == mapActions.end() ? "Action " + rule.strAction : it->second)
                  + " does nothing for HL7 messages yet.", "/var/log/primal/primal.log");
    }
    return bAllOK;
}

//See the comment above Hl7Message.
static void fHL7Intake(MYSQL* mconnect) {
    static MYSQL* pMirth = nullptr;
    static std::string strLastPUID;
    static auto tLastCleanup = std::chrono::steady_clock::time_point();
    const std::string strServer = fServerName();

    std::vector<std::string> vecRecIds;
    for(const RecvConf& rec : fLoadThisServerReceivers(mconnect)) {
        if(rec.strType == "3") {
            vecRecIds.push_back(rec.strId);
        }
    }
    if(vecRecIds.empty()) {
        if(pMirth) {
            mysql_close(pMirth);
            pMirth = nullptr;
        }
        return;
    }
    std::sort(vecRecIds.begin(), vecRecIds.end(), [](const std::string& a, const std::string& b) { return std::stoll(a) < std::stoll(b); });

    //The inbox's database.
    if(pMirth && mysql_ping(pMirth) != 0) {
        mysql_close(pMirth);
        pMirth = nullptr;
    }
    if(!pMirth) {
        static auto tLastTry = std::chrono::steady_clock::time_point();
        if(std::chrono::steady_clock::now() - tLastTry < std::chrono::minutes(1)) {
            return;   //Tried less than a minute ago.
        }
        tLastTry = std::chrono::steady_clock::now();
        pMirth = connectHL7DB("RECV");
        if(!pMirth) {
            return;   //Logged by connectHL7DB.
        }
        fWriteLog("RECV  Reading HL7 messages from mirth_primal.hl7_msg for receiver(s) " + [&]() { std::string s; for(const auto& r : vecRecIds) s += (s.empty() ? "" : ", ") + r; return s; }() + ".",
                  "/var/log/primal/primal.log");
    }
    const std::string strServerSql = fSqlStr(pMirth, strServer, 64);
    std::string strRecList;
    for(const std::string& strRec : vecRecIds) {
        strRecList += (strRecList.empty() ? "" : ",") + strRec;
    }

    //Claims left by a stop part way.
    mysql_query(pMirth, ("UPDATE hl7_msg SET status = 0, servername = NULL, tclaimed = NULL WHERE status = 1 AND servername = " + strServerSql
                         + " AND tclaimed < NOW() - INTERVAL 10 MINUTE;").c_str());

    std::vector<std::vector<std::string>> vecNew;
    if(!fQueryRows(pMirth, "SELECT id, IFNULL(rec_id, ''), IFNULL(tarrive, '') FROM hl7_msg WHERE status = 0 AND (rec_id IS NULL OR rec_id IN (" + strRecList
                   + ")) ORDER BY id LIMIT 200;", vecNew)) {
        return;
    }
    for(const auto& row : vecNew) {
        const std::string& strInboxId = row[0];
        const std::string strRecId = row[1].empty() ? vecRecIds[0] : row[1];
        if(mysql_query(pMirth, ("UPDATE hl7_msg SET status = 1, servername = " + strServerSql + ", tclaimed = NOW() WHERE id = " + strInboxId + " AND status = 0;").c_str()) != 0
           || mysql_affected_rows(pMirth) != 1) {
            continue;
        }
        std::vector<std::vector<std::string>> vecMsg;
        if(!fQueryRows(pMirth, "SELECT message FROM hl7_msg WHERE id = " + strInboxId + ";", vecMsg) || vecMsg.empty()) {
            continue;   //Released again after 10 minutes.
        }
        const std::string& strRaw = vecMsg[0][0];

        std::string strPUID = fNewPUID(strRecId);
        while(strPUID == strLastPUID) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            strPUID = fNewPUID(strRecId);
        }
        strLastPUID = strPUID;

        Hl7Message msg;
        std::string strError;
        bool bOK = fParseHl7(strRaw, msg, strError);
        if(!bOK) {
            strError = "The message can't be read: " + strError + ".";
            fWriteLog(strPUID + " HL7  Message " + strInboxId + " for receiver " + strRecId + ": " + strError, "/var/log/primal/primal.log");
        } else {
            fWriteLog(strPUID + " HL7  Message " + strInboxId + " for receiver " + strRecId + ": " + fHl7First(msg, "MSH-9") + ", control ID "
                      + fHl7First(msg, "MSH-10") + ".", "/var/log/primal/primal.log");
            if(!fApplyHl7Rules(mconnect, strPUID, strRecId, msg)) {
                bOK = false;
                strError = "A rule failed; see primal.log.";
            }
        }
        std::string strPName = fHl7First(msg, "PID-5");
        std::string strProc = fHl7First(msg, "OBR-4.2");
        if(strProc.empty()) {
            strProc = fHl7First(msg, "OBR-4.1");
        }
        const std::string strInsert = "INSERT INTO hl7msg SET puid = " + fSqlStr(mconnect, strPUID, 32) + ", servername = " + fSqlStr(mconnect, strServer, 64)
            + ", rec_id = " + strRecId + ", inbox_id = " + strInboxId + ", tarrive = " + (row[2].empty() ? std::string("NULL") : fSqlStr(mconnect, row[2], 32))
            + ", tprocessed = NOW(), msg_type = " + fSqlStr(mconnect, fTrunc(fHl7First(msg, "MSH-9"), 40), 160)
            + ", control_id = " + fSqlStr(mconnect, fTrunc(fHl7First(msg, "MSH-10"), 64), 256)
            + ", order_control = " + fSqlStr(mconnect, fTrunc(fHl7First(msg, "ORC-1"), 8), 32)
            + ", pid = " + fSqlStr(mconnect, fTrunc(fHl7First(msg, "PID-3.1"), 64), 256)
            + ", pname = " + fSqlStr(mconnect, fTrunc(strPName, 194), 776)
            + ", procedure_text = " + fSqlStr(mconnect, fTrunc(strProc, 256), 1024)
            + ", perror = " + std::string(bOK ? "0" : "1") + ", error = " + fSqlStr(mconnect, fTrunc(strError, 256), 1024)
            + ", message = " + fSqlStr(mconnect, strRaw, strRaw.size() + 1) + ";";
        if(mysql_query(mconnect, strInsert.c_str()) != 0) {
            const std::string strSqlError = mysql_error(mconnect);
            fWriteLog(strPUID + " HL7  Message " + strInboxId + " can't be recorded: " + strSqlError, "/var/log/primal/primal.log");
            mysql_query(pMirth, ("UPDATE hl7_msg SET status = 3, tdone = NOW(), puid = " + fSqlStr(pMirth, strPUID, 32) + ", error = "
                                 + fSqlStr(pMirth, fTrunc("Not recorded: " + strSqlError, 256), 1024) + " WHERE id = " + strInboxId + ";").c_str());
            continue;
        }
        mysql_query(pMirth, ("UPDATE hl7_msg SET status = " + std::string(bOK ? "2" : "3") + ", tdone = NOW(), puid = " + fSqlStr(pMirth, strPUID, 32)
                             + ", error = " + (bOK ? std::string("NULL") : fSqlStr(pMirth, fTrunc(strError, 256), 1024)) + " WHERE id = " + strInboxId + ";").c_str());
    }

    //Once an hour: delete this server's messages older than hl7_keep_days.
    const auto tNow = std::chrono::steady_clock::now();
    if(tNow - tLastCleanup >= std::chrono::hours(1)) {
        tLastCleanup = tNow;
        int intDays = 90;
        std::vector<std::vector<std::string>> vecKeep;
        if(fQueryRows(mconnect, "SELECT conf_value FROM config WHERE conf_name = 'hl7_keep_days' LIMIT 1;", vecKeep) && !vecKeep.empty()
           && !vecKeep[0][0].empty() && vecKeep[0][0].size() <= 5 && std::all_of(vecKeep[0][0].begin(), vecKeep[0][0].end(), ::isdigit)) {
            intDays = std::stoi(vecKeep[0][0]);
        }
        if(intDays > 0) {
            const std::string strDays = std::to_string(intDays);
            mysql_query(pMirth, ("DELETE FROM hl7_msg WHERE status IN (2, 3) AND servername = " + strServerSql + " AND tdone < NOW() - INTERVAL " + strDays + " DAY;").c_str());
            const my_ulonglong intInbox = mysql_affected_rows(pMirth);
            mysql_query(mconnect, ("DELETE FROM hl7msg WHERE servername = " + fSqlStr(mconnect, strServer, 64) + " AND tprocessed < NOW() - INTERVAL " + strDays + " DAY;").c_str());
            const my_ulonglong intKept = mysql_affected_rows(mconnect);
            if((intInbox != (my_ulonglong) -1 && intInbox > 0) || (intKept != (my_ulonglong) -1 && intKept > 0)) {
                fWriteLog("RECV  Deleted HL7 messages older than " + strDays + " days.", "/var/log/primal/primal.log");
            }
        }
    }
}

//Process one study.
//  1. Find the receiver from the PUID and the study in <proc_dir>/<PUID>.
//  2. Run every rule with proc_dest = 0 (all destinations) on <proc_dir>/<PUID>, in rule order.
//  3. For each destination that has its own rules (proc_dest = its conf_send_id): if one of them
//     would change a file, copy <PUID> to <PUID>.<dest> and run that destination's rules on the
//     copy.  Destination rules therefore always see the study after every all-destination change.
//  4. Look at the Anonymize rules (action 9): each one that matches is put in vecAnon, in rule order.
//vecDests is filled with the receiver's active destinations, for the send rows, and dirs with its
//directories, so fProcess can move the study to out_dir.  Returns false if the study couldn't be
//processed or any rule failed (it is then marked perror, left in proc_dir and not sent).
struct AnonMatch {
    int intDest = 0;            //0: every destination.
    std::string strRule;
    AnonOptions opt;
};
bool fProcessStudy(MYSQL* mconnect, const std::string& strPUID, std::vector<SendDest>& vecDests, RecDirs& dirs, std::vector<AnonMatch>& vecAnon) {
    std::string strLogMessage;
    vecDests.clear();
    vecAnon.clear();

    std::string strRecID = fRecIdFromPUID(strPUID);
    if(strRecID.empty()) {
        strLogMessage = strPUID + " PROC PUID does not start with a receiver number.  Cannot process.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return false;
    }
    if(!fGetRecDirs(mconnect, strRecID, strPUID, "PROC", dirs)) {
        fWriteLog(strPUID + " PROC Cannot process.", "/var/log/primal/primal.log");
        return false;
    }
    const std::string& strProcDir = dirs.strProcDir;
    if(strProcDir.empty()) {
        strLogMessage = strPUID + " PROC Receiver " + strRecID + " has no proc_dir configured.  Cannot process.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return false;
    }

    //Every study is stored in its own subdirectory named by the PUID.
    fs::path studyPath = fs::path(strProcDir) / strPUID;
    if(!fs::is_directory(studyPath)) {
        strLogMessage = strPUID + " PROC Study directory " + studyPath.string() + (fs::exists(studyPath) ? " is not a directory." : " does not exist.") + "  Cannot process.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return false;
    }

    std::vector<SendDest> vecAllDests;
    if(!fLoadDestinations(mconnect, strRecID, strPUID, vecAllDests)) {
        return false;
    }
    for(const SendDest& dest : vecAllDests) {
        if(dest.bActive) {
            vecDests.push_back(dest);
        }
    }

    //Rules from an inactive receiver aren't run; the study still moves on to sending, as before.
    std::vector<ProcRule> vecRules;
    if(dirs.strActive == "1") {
        vecRules = fLoadRules(mconnect, strRecID, strPUID);
    } else {
        strLogMessage = strPUID + " PROC Receiver " + strRecID + " is not active.  No rules applied.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    }
    if(vecRules.empty()) {
        strLogMessage = strPUID + " PROC No rules to apply.";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        return true;
    }

    //Split the rules (already in run order) into all-destination rules and per-destination rules.
    bool bAllOK = true;
    std::vector<const ProcRule*> vecShared;
    std::map<int, std::vector<const ProcRule*>> mapDestRules;
    std::vector<std::pair<const ProcRule*, AnonOptions>> vecAnonRules;
    for(const ProcRule& rule : vecRules) {
        //Anonymize rules don't run with the others: they are looked at once all the rules have run (step 4).
        const bool bAnon = (rule.strAction == "9" && rule.strType != "hl7");
        AnonOptions opt;
        if(bAnon) {
            std::string strWhy;
            if(rule.strType != "tag") {
                fWriteLog(strPUID + " PROC " + rule.strName + " is a " + rule.strType + " rule; Anonymize works only with tag rules.  Fix the rule.", "/var/log/primal/primal.log");
                bAllOK = false;
                continue;
            }
            if(!fParseAnonOptions(rule.strActionValue, opt, strWhy)) {
                fWriteLog(strPUID + " PROC " + rule.strName + " has the Action Value '" + rule.strActionValue + "': " + strWhy, "/var/log/primal/primal.log");
                bAllOK = false;
                continue;
            }
        }
        if(rule.intDest == 0) {
            if(bAnon) {
                vecAnonRules.emplace_back(&rule, opt);
            } else {
                vecShared.push_back(&rule);
            }
            continue;
        }
        auto itDest = std::find_if(vecAllDests.begin(), vecAllDests.end(), [&](const SendDest& d) { return d.intId == rule.intDest; });
        if(itDest == vecAllDests.end()) {
            if(rule.bGlobal) {
                //A !Global! rule for a destination of some other receiver: it doesn't apply here.
                strLogMessage = strPUID + " PROC " + rule.strName + " is for destination " + std::to_string(rule.intDest) + ", which is not one of receiver " + strRecID + "'s destinations.  Skipping rule.";
            } else {
                strLogMessage = strPUID + " PROC " + rule.strName + " is for destination " + std::to_string(rule.intDest) + ", which is not one of receiver " + strRecID + "'s destinations.  Fix the rule's Destination.";
                bAllOK = false;
            }
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        } else if(!itDest->bActive) {
            strLogMessage = strPUID + " PROC " + rule.strName + " is for destination " + std::to_string(rule.intDest) + " (" + itDest->strName + "), which is not active.  Skipping rule.";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        } else if(bAnon) {
            vecAnonRules.emplace_back(&rule, opt);
        } else {
            mapDestRules[rule.intDest].push_back(&rule);
        }
    }
    if(!bAllOK) {
        fWriteLog(strPUID + " PROC One or more rules are misconfigured; study not processed.", "/var/log/primal/primal.log");
        return false;
    }

    //Step 2: all-destination rules on the study itself.  marks: each file's Stop and Drop (FileMarks).  The
    //dropped files are only taken out at the end, after the destination copies are made, so a destination's
    //own rules still see them (and can pass them).
    FileMarks marks;
    if(!vecShared.empty()) {
        if(!fApplyRules(mconnect, strPUID, studyPath, vecShared, 0, marks)) {
            fWriteLog(strPUID + " PROC One or more rules failed; see the messages above.", "/var/log/primal/primal.log");
            return false;
        }
    }

    //Step 3: a copy per destination, only where that destination's rules change something.
    for(const auto& destRules : mapDestRules) {
        const int intDest = destRules.first;
        const std::string strDestLabel = "destination " + std::to_string(intDest);
        int intWould = fRulesWouldModify(strPUID, studyPath, destRules.second, marks);
        if(intWould < 0) {
            bAllOK = false;
            continue;
        }
        if(intWould == 0) {
            fWriteLog(strPUID + " PROC No rule for " + strDestLabel + " changes any file; it is sent the shared study.", "/var/log/primal/primal.log");
            continue;
        }
        fs::path copyPath = fs::path(strProcDir) / (strPUID + "." + std::to_string(intDest));
        if(fs::exists(copyPath)) {
            fs::remove_all(copyPath);   //Left over from an earlier run of this study.
        }
        fs::copy(studyPath, copyPath, fs::copy_options::recursive);
        fWriteLog(strPUID + " PROC Copied " + studyPath.string() + " to " + copyPath.string() + " for " + strDestLabel + ".", "/var/log/primal/primal.log");
        FileMarks destMarks = marks;    //Each copy starts from the shared study's Stops and Drops.
        if(!fApplyRules(mconnect, strPUID, copyPath, destRules.second, intDest, destMarks)) {
            bAllOK = false;
        }
        if(!fDropMarkedFiles(strPUID, copyPath, destMarks)) {
            bAllOK = false;
        }
    }
    if(!fDropMarkedFiles(strPUID, studyPath, marks)) {
        bAllOK = false;
    }

    //Step 4: Anonymize rules, on the study as the destination gets it (its own copy, if it has one), after
    //every other rule.  A rule matches if any file that is sent matches its tag condition (as for any tag
    //rule, a file without the tag doesn't match).  fProcess makes the anonymized copies.
    for(const auto& anonRule : vecAnonRules) {
        if(!bAllOK) {
            break;
        }
        const ProcRule& rule = *anonRule.first;
        fs::path dirPath = studyPath;
        if(rule.intDest != 0 && fs::is_directory(fs::path(strProcDir) / (strPUID + "." + std::to_string(rule.intDest)))) {
            dirPath = fs::path(strProcDir) / (strPUID + "." + std::to_string(rule.intDest));
        }
        std::string strMatched;
        bool bMatch = false;
        const std::vector<fs::path> vecFiles = fListDcmFiles(dirPath);
        const std::vector<DcmDoc> vecDocs = fReadDcmFiles(vecFiles, { rule.tagKey });
        for(std::size_t i = 0; i < vecFiles.size(); i++) {
            const fs::path& filePath = vecFiles[i];
            std::string strValue;
            if(!vecDocs[i].bOK) {
                fWriteLog(strPUID + " PROC " + rule.strName + " file " + filePath.filename().string() + " " + vecDocs[i].strError, "/var/log/primal/primal.log");
                bAllOK = false;
                break;
            }
            if(!fGetDcmValue(vecDocs[i].vecData, rule.tagKey, strValue)) {
                continue;
            }
            try {
                if(fRuleCondMatch(rule.strOp, rule.pRegexCond.get(), rule.strCond, strValue)) {
                    bMatch = true;
                    strMatched = filePath.filename().string();
                    break;
                }
            } catch(const PrimRegexError& e) {
                fWriteLog(strPUID + " PROC " + rule.strName + " condition regex '" + rule.strCond + "' failed while matching: " + e.what() + ".", "/var/log/primal/primal.log");
                bAllOK = false;
                break;
            }
        }
        const std::string strFor = rule.intDest == 0 ? std::string("every destination") : "destination " + std::to_string(rule.intDest);
        if(bMatch) {
            fWriteLog(strPUID + " PROC " + rule.strName + " matches " + strMatched + ": " + strFor + " gets an anonymized copy instead of the study.", "/var/log/primal/primal.log");
            vecAnon.push_back({ rule.intDest, rule.strName, anonRule.second });
        } else if(bAllOK) {
            fWriteLog(strPUID + " PROC " + rule.strName + " (Anonymize, " + strFor + ") matches no file.", "/var/log/primal/primal.log");
        }
    }
    if(!bAllOK) {
        fWriteLog(strPUID + " PROC One or more rules failed; see the messages above.", "/var/log/primal/primal.log");
    }
    return bAllOK;
}

//Defined with fSend below.
static void fMoveStudyToSent(MYSQL* mconnect, const std::string& strPUID, const std::string& strServerName);

//After processing, with the study in out_dir: marks it processed and queues its sends.
static void fAfterProcessing(MYSQL* mconnect, const std::string& strPUID, const std::string& strPservername, const std::vector<SendDest>& vecDests, const RecDirs& dirs,
                             const std::vector<AnonMatch>& vecAnon) {
    std::string strLogMessage;
    strLogMessage = strPUID + " PROC Processing done, ending processing.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    fProcQuery(mconnect, "UPDATE process SET complete=1, tendproc=NOW() WHERE PUID=\"" + strPUID + "\" AND servername=\"" + strPservername + "\" limit 1;");
    //One send row per active destination of the receiver.  fSend sends each from
    //<out_dir>/<PUID>.<dest> if processing made a copy for it, else <out_dir>/<PUID>.
    //A script rule may queue the sends itself (for example, one that makes key images,
    //held for HL7); then the receiver's destinations aren't queued, so the files that came
    //in (e.g. the presentation state) aren't sent as well.
    long lngScriptSends = 0;
    {
        std::vector<std::vector<std::string>> vecCount;
        if(fQueryRows(mconnect, "SELECT COUNT(*) FROM send WHERE puid=\"" + fSqlEscape(mconnect, strPUID) + "\" AND servername=\"" + fSqlEscape(mconnect, strPservername) + "\";", vecCount)
           && !vecCount.empty() && !vecCount[0].empty()) {
            lngScriptSends = std::atol(vecCount[0][0].c_str());
        }
    }
    if(lngScriptSends > 0) {
        fWriteLog(strPUID + " PROC " + std::to_string(lngScriptSends) + " send(s) already queued by a script rule; not queueing the receiver's destinations.", "/var/log/primal/primal.log");
    } else if(vecDests.empty()) {
        //Nothing will ever send it, so don't leave it in out_dir: move it on to sent_dir now.
        fWriteLog(strPUID + " SEND  WARNING: receiver " + fRecIdFromPUID(strPUID) + " has no active send destinations configured; moving the study to sent_dir unsent.", "/var/log/primal/primal.log");
        fMoveStudyToSent(mconnect, strPUID, strPservername);
    }

    //Anonymize rules: each destination they cover (the first matching rule for it) gets an
    //anonymized copy of what it would have been sent, and the original isn't sent there.  One
    //copy per folder and rule.  A copy with images that may have details burned into the
    //pixels is held (sent nowhere) for someone to look at.  If a copy can't be made, those
    //destinations get nothing and the study is marked in error.
    std::map<int, const AnonMatch*> mapAnonFor;
    if(lngScriptSends > 0 && !vecAnon.empty()) {
        fWriteLog(strPUID + " PROC ERROR: an Anonymize rule matched, but a script rule already queued its own sends, which can't be replaced by an anonymized copy.  Nothing anonymized; study marked in error.",
                  "/var/log/primal/primal.log");
        fProcQuery(mconnect, "UPDATE process SET perror=1 WHERE PUID=\"" + strPUID + "\" AND servername=\"" + strPservername + "\" limit 1;");
    } else {
        for(const AnonMatch& match : vecAnon) {
            for(const SendDest& dest : vecDests) {
                if((match.intDest == 0 || match.intDest == dest.intId) && !mapAnonFor.count(dest.intId)) {
                    mapAnonFor[dest.intId] = &match;
                }
            }
        }
    }
    std::map<std::pair<std::string, const AnonMatch*>, std::vector<const SendDest*>> mapAnonGroups;
    for(const SendDest& dest : vecDests) {
        auto it = mapAnonFor.find(dest.intId);
        if(it == mapAnonFor.end()) {
            continue;
        }
        fs::path srcPath = fs::path(dirs.strOutDir) / (strPUID + "." + std::to_string(dest.intId));
        if(!fs::is_directory(srcPath)) {
            srcPath = fs::path(dirs.strOutDir) / strPUID;
        }
        if(fs::is_directory(srcPath) && fListDcmFiles(srcPath).empty()) {
            fWriteLog(strPUID + " PROC WARNING: Drop rules took out every file for destination " + std::to_string(dest.intId) + " (" + dest.strName + "); nothing to anonymize or send.", "/var/log/primal/primal.log");
            continue;
        }
        mapAnonGroups[{ srcPath.string(), it->second }].push_back(&dest);
    }
    for(const auto& group : mapAnonGroups) {
        const AnonMatch& match = *group.first.second;
        std::string strDestNames;
        for(const SendDest* pDest : group.second) {
            strDestNames += (strDestNames.empty() ? "" : ", ") + std::to_string(pDest->intId) + " (" + pDest->strName + ")";
        }
        std::string strFlag, strWhy;
        int intImages = 0;
        const std::string strNew = fMakeAnonCopy(mconnect, strPUID, group.first.first, match.opt, intImages, strFlag, strWhy);
        if(strNew.empty()) {
            fWriteLog(strPUID + " PROC ERROR: " + match.strRule + " could not make the anonymized copy: " + strWhy + "  Nothing sent to destination(s) "
                      + strDestNames + "; study marked in error.", "/var/log/primal/primal.log");
            fProcQuery(mconnect, "UPDATE process SET perror=1 WHERE PUID=\"" + strPUID + "\" AND servername=\"" + strPservername + "\" limit 1;");
            fAnonRecordRule(mconnect, strPUID, "", match.opt, match.strRule, false, "Not anonymized: " + strWhy + "  Nothing was sent to " + strDestNames + ".");
            continue;
        }
        if(!strFlag.empty()) {
            fWriteLog(strNew + " PROC HELD: " + strFlag + ".  Not sent to destination(s) " + strDestNames + "; look at the images and send it from its page.",
                      "/var/log/primal/primal.log");
            fAnonRecordRule(mconnect, strPUID, strNew, match.opt, match.strRule, true, "Held, not sent: " + strFlag + ".  Look at the images and send it by hand (meant for "
                            + strDestNames + ").");
            continue;
        }
        const fs::path newPath = fs::path(dirs.strOutDir) / strNew;
        for(const SendDest* pDest : group.second) {
            fProcQuery(mconnect, "INSERT INTO send SET puid=\"" + strNew + "\", servername=\"" + strPservername + "\", tdestnum=" + std::to_string(pDest->intId)
                                 + ", tdest=\"" + fSqlEscape(mconnect, fTrunc(pDest->strName, 64)) + "\", slocation=\"" + fSqlEscape(mconnect, newPath.string())
                                 + "\", tstartsend=NOW(), complete=0;");
            fWriteLog(strNew + " PROC Queued for sending to destination " + std::to_string(pDest->intId) + " (" + pDest->strName + ") from " + newPath.string()
                      + " (anonymized copy of " + strPUID + ").", "/var/log/primal/primal.log");
        }
        fAnonRecordRule(mconnect, strPUID, strNew, match.opt, match.strRule, true, std::to_string(intImages) + " image(s) anonymized; sent to " + strDestNames + ".");
    }

    long lngQueued = 0;
    for(const SendDest& dest : (lngScriptSends > 0 ? std::vector<SendDest>() : vecDests)) {
        if(mapAnonFor.count(dest.intId)) {
            continue;   //It gets the anonymized copy (or nothing, above).
        }
        //slocation: the folder this destination gets, i.e. its own copy if processing made one.
        fs::path sendPath = fs::path(dirs.strOutDir) / (strPUID + "." + std::to_string(dest.intId));
        if(!fs::is_directory(sendPath)) {
            sendPath = fs::path(dirs.strOutDir) / strPUID;
        }
        //Drop rules may have taken every file out of what this destination gets.
        if(fs::is_directory(sendPath) && fListDcmFiles(sendPath).empty()) {
            fWriteLog(strPUID + " PROC WARNING: Drop rules took out every file for destination " + std::to_string(dest.intId) + " (" + dest.strName + "); nothing queued for it.", "/var/log/primal/primal.log");
            continue;
        }
        fProcQuery(mconnect, "INSERT INTO send SET puid=\"" + strPUID + "\", servername=\"" + strPservername + "\", tdestnum=" + std::to_string(dest.intId)
                             + ", tdest=\"" + fSqlEscape(mconnect, fTrunc(dest.strName, 64)) + "\", slocation=\"" + fSqlEscape(mconnect, sendPath.string())
                             + "\", tstartsend=NOW(), complete=0;");
        fWriteLog(strPUID + " PROC Queued for sending to destination " + std::to_string(dest.intId) + " (" + dest.strName + ") from " + sendPath.string() + ".", "/var/log/primal/primal.log");
        lngQueued++;
    }
    if(lngScriptSends == 0 && !vecDests.empty() && lngQueued == 0 && mapAnonFor.size() == vecDests.size()) {
        fWriteLog(strPUID + " PROC Every destination gets an anonymized copy; the original is kept and not sent.  Moving it to sent_dir.", "/var/log/primal/primal.log");
        fMoveStudyToSent(mconnect, strPUID, strPservername);
    } else if(lngScriptSends == 0 && !vecDests.empty() && lngQueued == 0) {
        fWriteLog(strPUID + " SEND  WARNING: every file was dropped by rules; nothing to send.  Moving the study to sent_dir.", "/var/log/primal/primal.log");
        fMoveStudyToSent(mconnect, strPUID, strPservername);
    }
}

//What processing decided for the study's sends, kept in process.dests before the study is moved to out_dir, so that a
//move that fails can be tried again later without processing it again (its tags may already be changed).
//One line each: D<tab>destination<tab>name, and A<tab>destination (0: all)<tab>options<tab>rule for an Anonymize rule.
static std::string fSendPlan(const std::vector<SendDest>& vecDests, const std::vector<AnonMatch>& vecAnon) {
    auto clean = [](std::string strText) {
        std::replace_if(strText.begin(), strText.end(), [](char c) { return c == '\t' || c == '\n' || c == '\r'; }, ' ');
        return strText;
    };
    std::string strPlan = "V1\n";
    for(const SendDest& dest : vecDests) {
        strPlan += "D\t" + std::to_string(dest.intId) + "\t" + clean(dest.strName) + "\n";
    }
    for(const AnonMatch& match : vecAnon) {
        strPlan += "A\t" + std::to_string(match.intDest) + "\t" + clean(fAnonOptionsText(match.opt)) + "\t" + clean(match.strRule) + "\n";
    }
    return strPlan;
}
static bool fReadSendPlan(const std::string& strPlan, std::vector<SendDest>& vecDests, std::vector<AnonMatch>& vecAnon) {
    std::istringstream is(strPlan);
    std::string strLine, strWhy;
    if(!std::getline(is, strLine) || strLine != "V1") {
        return false;
    }
    while(std::getline(is, strLine)) {
        std::vector<std::string> vecParts;
        std::istringstream isLine(strLine);
        std::string strPart;
        while(std::getline(isLine, strPart, '\t')) {
            vecParts.push_back(strPart);
        }
        try {
            if(vecParts.size() >= 2 && vecParts[0] == "D") {
                SendDest dest;
                dest.intId = std::stoi(vecParts[1]);
                dest.strName = vecParts.size() > 2 ? vecParts[2] : "";
                vecDests.push_back(dest);
            } else if(vecParts.size() == 4 && vecParts[0] == "A") {
                AnonMatch match;
                match.intDest = std::stoi(vecParts[1]);
                if(!fParseAnonOptions(vecParts[2], match.opt, strWhy)) {
                    return false;
                }
                match.strRule = vecParts[3];
                vecAnon.push_back(match);
            } else {
                return false;
            }
        } catch(const std::exception&) {
            return false;
        }
    }
    return true;
}

//Try again on the study page (receive.move_retry): moves a study that finished a step but couldn't be moved to the
//next folder, and carries on from there.  Only when asked: nothing retries these by itself, since the cause is
//usually the disk.  A move that fails again leaves the study where it is, with the reason in move_error.
static void fMoveRequests(MYSQL* mconnect) {
    const std::string strServer = fServerName();
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT r.puid, r.status, (SELECT i.ilocation FROM image i WHERE i.puid = r.puid AND i.servername = r.servername LIMIT 1), c.rec_dir,"
                             " p.complete, p.dests FROM receive r LEFT JOIN conf_rec c ON c.conf_rec_id = r.rec_id"
                             " LEFT JOIN process p ON p.puid = r.puid AND p.servername = r.servername WHERE r.move_retry = 1 AND r.servername = '"
                             + fSqlEscape(mconnect, strServer) + "';", vecRows)) {
        return;
    }
    for(const auto& row : vecRows) {
        const std::string& strPUID = row[0];
        const std::string strWhere = " WHERE puid = '" + fSqlEscape(mconnect, strPUID) + "' AND servername = '" + fSqlEscape(mconnect, strServer) + "'";
        fProcQuery(mconnect, "UPDATE receive SET move_retry = 0" + strWhere + ";");
        const std::string strRecID = fRecIdFromPUID(strPUID);
        const std::string strIn = row[2].empty() ? "" : fNormDir(fs::path(fNormDir(row[2])).parent_path().string());
        RecDirs dirs;
        std::string strWhy;
        fWriteLog(strPUID + " MOVE Asked to move it on from " + strIn + ".", "/var/log/primal/primal.log");
        if(strIn.empty() || strRecID.empty() || !fGetRecDirs(mconnect, strRecID, strPUID, "MOVE", dirs)) {
            fSetMoveError(mconnect, strPUID, "its receiver or its folder isn't known");
            continue;
        }
        if(!fRecHasRoom(mconnect, strRecID, false, "moving " + strPUID, strWhy)) {
            fSetMoveError(mconnect, strPUID, strWhy);
            continue;
        }
        if(row[1] == "r" && !row[3].empty() && strIn == fNormDir(row[3]) && row[4].empty()) {
            //Received: to processing.
            if(dirs.strProcDir.empty()) {
                fSetMoveError(mconnect, strPUID, "its receiver has no processing folder");
            } else if(fMoveStudyDirs(mconnect, strPUID, strServer, strIn, dirs.strProcDir, "MOVE")) {
                fProcQuery(mconnect, "UPDATE receive SET rerror = 0" + strWhere + ";");
                fProcQuery(mconnect, "INSERT INTO process SET puid = '" + fSqlEscape(mconnect, strPUID) + "', servername = '" + fSqlEscape(mconnect, strServer)
                                     + "', tstartproc = NOW(), complete = 0;");
            }
        } else if((row[1] == "p" || row[1] == "s") && row[4] == "1" && strIn == fNormDir(dirs.strProcDir)) {
            //Processed: to outbound, then its sends are queued as processing left them.
            std::vector<SendDest> vecDests;
            std::vector<AnonMatch> vecAnon;
            if(!fReadSendPlan(row[5], vecDests, vecAnon)) {
                fSetMoveError(mconnect, strPUID, "where processing meant to send it wasn't recorded; reprocess it instead");
            } else if(dirs.strOutDir.empty()) {
                fSetMoveError(mconnect, strPUID, "its receiver has no outbound folder");
            } else if(fMoveStudyDirs(mconnect, strPUID, strServer, strIn, dirs.strOutDir, "MOVE")) {
                fProcQuery(mconnect, "UPDATE process SET perror = 0" + strWhere + ";");
                try {
                    fAfterProcessing(mconnect, strPUID, strServer, vecDests, dirs, vecAnon);
                } catch(const std::exception& e) {
                    fWriteLog(strPUID + " MOVE Error queueing its sends: " + e.what(), "/var/log/primal/primal.log");
                    fProcQuery(mconnect, "UPDATE process SET perror = 1" + strWhere + ";");
                }
            }
        } else if((row[1] == "p" || row[1] == "s") && strIn == fNormDir(dirs.strOutDir)) {
            //Its sends have ended: to sent, or to error if all of them failed.
            fMoveStudyToSent(mconnect, strPUID, strServer);
        } else {
            fWriteLog(strPUID + " MOVE Nothing to do: it isn't waiting to be moved.", "/var/log/primal/primal.log");
        }
    }
}

void fProcess() {
    std::string strQuery, strLogMessage, strPUID, strPservername, strThisServerName;

    MYSQL *mconnect;
    MYSQL_ROW row;
    MYSQL_RES *result;

    mconnect = connectMainDB("", "PROC");
    if (!mconnect) {
        return;
    }

    strThisServerName = fServerName();

    strLogMessage="Starting the processing thread.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    while(1) {
        if(fDiskStopped(nullptr, "processing")) {   //A disk at the stop level (fDiskWatch).
            if(do_shutdown) {
                mysql_close(mconnect);
                mysql_thread_end();
                return;
            }
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        //Only this server's studies: their files are in this server's proc_dir.
        strQuery = "SELECT puid, servername FROM process WHERE complete = 0 AND servername = '" + strThisServerName + "';";
        mysql_query(mconnect, strQuery.c_str());
        if(*mysql_error(mconnect)) {
            strLogMessage="PROC SQL Error: ";
            strLogMessage+=mysql_error(mconnect);
            strLogMessage+="\nQuery: " + strQuery + "\n";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        }
        result = mysql_store_result(mconnect);
        if(result) {
            //Copy the rows out first: fProcessStudy runs its own queries on this connection.
            std::vector<std::pair<std::string, std::string>> vecStudies;
            while((row = mysql_fetch_row(result))) {
                vecStudies.emplace_back(fRowStr(row, 0), fRowStr(row, 1));
            }
            mysql_free_result(result);
            result = NULL;

            for(const auto& study : vecStudies) {
                strPUID = study.first;
                strPservername = study.second;
                //Processing copies the study for its destinations, into its processing and outbound folders:
                //it waits in the queue while either disk, or the database's, has no room.
                {
                    std::string strWhy;
                    if(!fRecHasRoom(mconnect, fRecIdFromPUID(strPUID), false, "processing " + strPUID, strWhy)) {
                        fDiskWaitLog("proc:" + strPUID, strPUID + " PROC Waiting to process: " + strWhy + ".");
                        continue;
                    }
                    fDiskWaitOver("proc:" + strPUID);
                }
                strLogMessage = strPUID + " PROC Processing PUID: " + strPUID;
                fWriteLog(strLogMessage, "/var/log/primal/primal.log");

                bool bOK = false;
                std::vector<SendDest> vecDests;
                std::vector<AnonMatch> vecAnon;
                RecDirs dirs;
                try {
                    bOK = fProcessStudy(mconnect, strPUID, vecDests, dirs, vecAnon);
                    //Processed: move the study and any per-destination copies to out_dir, where
                    //fSend picks them up.  If that fails the study stays in proc_dir, unsent.
                    if(bOK) {
                        fProcQuery(mconnect, "UPDATE process SET dests = " + fSqlStr(mconnect, fSendPlan(vecDests, vecAnon), 60000) + " WHERE puid = '" + fSqlEscape(mconnect, strPUID)
                                             + "' AND servername = '" + fSqlEscape(mconnect, strPservername) + "';");
                        fSetStatus(mconnect, strPUID, 'p');
                        if(dirs.strOutDir.empty()) {
                            fSetMoveError(mconnect, strPUID, "its receiver has no outbound folder");
                            fWriteLog(strPUID + " PROC Receiver has no out_dir configured.  Cannot hand the study to sending.", "/var/log/primal/primal.log");
                            bOK = false;
                        } else {
                            bOK = fMoveStudyDirs(mconnect, strPUID, strPservername, dirs.strProcDir, dirs.strOutDir, "PROC");
                        }
                    }
                } catch(const std::exception& e) {
                    //e.g. a filesystem error while scanning, copying or moving the study directory.
                    strLogMessage = strPUID + " PROC Error while processing: " + e.what();
                    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    bOK = false;
                }
                if(bOK) {
                    fAfterProcessing(mconnect, strPUID, strPservername, vecDests, dirs, vecAnon);
                } else {
                    //Mark it finished with an error so it isn't retried every second, and don't send it.
                    strLogMessage = strPUID + " PROC Processing failed; study not sent.";
                    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    fProcQuery(mconnect, "UPDATE process SET complete=1, perror=1, tendproc=NOW() WHERE PUID=\"" + strPUID + "\" AND servername=\"" + strPservername + "\" limit 1;");
                }
            }
        }
        if(do_shutdown) {
            mysql_close(mconnect);
            mysql_thread_end();
            return;
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }
}

//The folder fSend sends from for one destination: <out_dir>/<PUID>.<dest> if processing made a
//copy for that destination, otherwise <out_dir>/<PUID>.  Returns "" (and logs why) if neither exists.
//----- The master key: where it is.
//It is either in this server's own database (config row MK), or on a key server it was moved to from the
//Encryption Key page (setup_key.php).  For a key server, config holds key_host, key_port, key_user,
//key_pass, key_table and key_ca, and the key server holds the key in primal_keys.<key_table> (name 'MK',
//key_value), readable only by key_user from this server, over TLS.
static bool fIsLocalDbHost(const std::string& strHost) {
    return strHost.empty() || strHost == "localhost" || strHost == "127.0.0.1" || strHost == "::1";
}
static MasterKeyDbConfig fLocalKeyConfig() {
    MasterKeyDbConfig cfg;
    cfg.host       = mainDB.DBHOST;
    cfg.port       = mainDB.intDBPORT;
    cfg.user       = mainDB.DBUSER;
    cfg.password   = mainDB.DBPASS;
    cfg.schema     = mainDB.DBNAME;
    cfg.requireTls = !fIsLocalDbHost(mainDB.DBHOST);
    return cfg;
}
static std::map<std::string, std::string> fKeyConfRows(MYSQL* mconnect) {
    std::map<std::string, std::string> mapConf;
    std::vector<std::vector<std::string>> vecRows;
    if(fQueryRows(mconnect, "SELECT conf_name, conf_value FROM config WHERE conf_name LIKE 'key\\_%';", vecRows)) {
        for(const auto& row : vecRows) {
            if(row.size() == 2) {
                mapConf[row[0]] = row[1];
            }
        }
    }
    return mapConf;
}
static MasterKeyDbConfig fKeyServerConfig(const std::string& strHost, const std::string& strPort, const std::string& strUser,
                                          const std::string& strPass, const std::string& strTable, const std::string& strCa) {
    MasterKeyDbConfig cfg;
    cfg.host        = strHost;
    cfg.port        = strPort.empty() ? 3306 : (unsigned)std::atoi(strPort.c_str());
    cfg.user        = strUser;
    cfg.password    = strPass;
    cfg.schema      = "primal_keys";
    cfg.table       = strTable;
    cfg.nameColumn  = "name";
    cfg.valueColumn = "key_value";
    cfg.keyName     = "MK";
    cfg.requireTls  = !fIsLocalDbHost(strHost);
    cfg.sslCa       = strCa;
    return cfg;
}
//Where to read the master key now.  bRemote says whether that is a key server.
static MasterKeyDbConfig fMasterKeyConfig(MYSQL* mconnect, bool* bRemote = nullptr) {
    std::map<std::string, std::string> mapConf = fKeyConfRows(mconnect);
    const bool bKeyServer = !mapConf["key_host"].empty();
    if(bRemote) {
        *bRemote = bKeyServer;
    }
    if(!bKeyServer) {
        return fLocalKeyConfig();
    }
    return fKeyServerConfig(mapConf["key_host"], mapConf["key_port"], mapConf["key_user"], mapConf["key_pass"],
                            mapConf["key_table"], mapConf["key_ca"]);
}

static std::string fHex(const std::vector<unsigned char>& vecBytes) {
    static const char* hex = "0123456789abcdef";
    std::string strOut;
    for(unsigned char c : vecBytes) {
        strOut += hex[c >> 4];
        strOut += hex[c & 15];
    }
    return strOut;
}

//----- Restoring a study from an archive copy.
//A study sent to an Archive destination (send_type 4) has a copy in that destination's send_arc_dir:
//<PUID> (the study as processed) or <PUID>.<dest> (the copy made for that destination), encrypted unless
//the destination's "Encrypt on store?" is No.  Once retention has removed the study from the receiver's
//sent_dir, a send, a view or an edit of it can bring it back: the archive copy is decrypted (or, if it
//isn't encrypted, copied) into sent_dir/<PUID>, where retention removes it again after the receiver's
//usual keep time.  The archive copy itself is never changed.
static std::mutex g_mtxRestore;   //One restore at a time (the send thread and the request queue both restore).

//The archive folders that hold files of the study, best first: <PUID> before <PUID>.<dest>.
static std::vector<fs::path> fArchiveCopies(MYSQL* mconnect, const std::string& strPUID) {
    std::vector<fs::path> vecPlain, vecCopies;
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT conf_send_id, send_arc_dir FROM conf_send WHERE send_type = '4' ORDER BY conf_send_id;", vecRows)) {
        return vecPlain;
    }
    auto hasFiles = [](const fs::path& dir) {
        std::error_code ec;
        if(!fs::is_directory(dir, ec)) {
            return false;
        }
        for(fs::directory_iterator it(dir, ec), end; !ec && it != end; it.increment(ec)) {
            if(it->is_regular_file(ec) && it->path().extension() != ".dropped") {
                return true;
            }
        }
        return false;
    };
    for(const auto& row : vecRows) {
        if(row.size() < 2 || row[1].empty()) {
            continue;
        }
        const fs::path arcDir(row[1]);
        if(hasFiles(arcDir / strPUID)) {
            vecPlain.push_back(arcDir / strPUID);
        }
        if(hasFiles(arcDir / (strPUID + "." + row[0]))) {
            vecCopies.push_back(arcDir / (strPUID + "." + row[0]));
        }
    }
    vecPlain.insert(vecPlain.end(), vecCopies.begin(), vecCopies.end());
    return vecPlain;
}

//Bring the study back from its archive copy into sent_dir/<PUID>.  strDir is that folder; strWhy says why
//it couldn't.  A study whose folder is already there (with files) is left as it is.
//pbDiskWait, when given, is set when it couldn't because the sent folder's disk has no room (fDiskRoom): the
//caller waits rather than counting it a failure.
static bool fRestoreStudy(MYSQL* mconnect, const std::string& strPUID, const std::string& strPrefix, std::string& strDir, std::string& strWhy,
                          bool* pbDiskWait = nullptr) {
    if(pbDiskWait) {
        *pbDiskWait = false;
    }
    std::lock_guard<std::mutex> lock(g_mtxRestore);
    strDir.clear();
    strWhy.clear();
    const std::string strRecID = fRecIdFromPUID(strPUID);
    RecDirs dirs;
    if(strRecID.empty() || !fGetRecDirs(mconnect, strRecID, strPUID, strPrefix, dirs) || dirs.strSentDir.empty()) {
        strWhy = "its receiver has no sent folder to restore it into";
        return false;
    }
    const std::string strServer = fSqlEscape(mconnect, fServerName());
    const std::string strPUIDSql = fSqlEscape(mconnect, strPUID);
    const fs::path target = fs::path(dirs.strSentDir) / strPUID;
    auto setLocation = [&]() {
        strDir = target.string();
        fProcQuery(mconnect, "UPDATE image SET ilocation = '" + fSqlEscape(mconnect, strDir) + "' WHERE puid = '" + strPUIDSql
                             + "' AND servername = '" + strServer + "';");
        fSetStatus(mconnect, strPUID, fScalar(mconnect, "SELECT COUNT(*) FROM send WHERE puid = '" + strPUIDSql + "' AND complete = 1;") == "0" ? 'p' : 's', true);
    };
    std::error_code ec;
    if(fs::is_directory(target, ec) && !fs::is_empty(target, ec)) {
        setLocation();
        return true;
    }
    const std::vector<fs::path> vecCopies = fArchiveCopies(mconnect, strPUID);
    if(vecCopies.empty()) {
        strWhy = "there is no archive copy of it";
        return false;
    }
    if(!fDiskRoom(dirs.strSentDir, "", &strWhy, "restore of " + strPUID)) {
        if(pbDiskWait) {
            *pbDiskWait = true;
        }
        return false;
    }
    const fs::path source = vecCopies[0];
    const fs::path tmpDir = fs::path(dirs.strSentDir) / ("." + strPUID + ".restoring");
    fs::remove_all(tmpDir, ec);
    fs::create_directory(tmpDir, ec);
    if(ec) {
        strWhy = "could not make " + tmpDir.string() + ": " + ec.message();
        return false;
    }
    long lngFiles = 0;
    try {
        //Encrypted files (by their header) are decrypted, the key read once when the first one comes;
        //other files (an unencrypted archive) are copied.
        std::unique_ptr<MasterKeySession> pSession;
        for(fs::directory_iterator it(source, ec), end; !ec && it != end; it.increment(ec)) {
            const fs::path filePath = it->path();
            if(!it->is_regular_file() || filePath.extension() == ".dropped") {
                continue;
            }
            if(isFileCryptoContainer(filePath.string())) {
                if(!pSession) {
                    pSession = std::make_unique<MasterKeySession>(fMasterKeyConfig(mconnect));
                }
                const fs::path outPath = tmpDir / (filePath.extension() == ".enc" ? filePath.stem() : filePath.filename());
                pSession->decryptFile(filePath.string(), outPath.string());
            } else {
                fs::copy_file(filePath, tmpDir / filePath.filename(), fs::copy_options::overwrite_existing);
            }
            lngFiles++;
        }
    } catch(const std::exception& e) {
        fs::remove_all(tmpDir, ec);
        strWhy = "could not restore " + source.string() + ": " + e.what();
        return false;
    }
    if(lngFiles == 0) {
        fs::remove_all(tmpDir, ec);
        strWhy = "the archive copy " + source.string() + " has no files";
        return false;
    }
    fs::remove(target, ec);   //An empty folder left behind, if any.
    fs::rename(tmpDir, target, ec);
    if(ec) {
        fs::remove_all(tmpDir, ec);
        strWhy = "could not move the restored files into " + target.string() + ": " + ec.message();
        return false;
    }
    setLocation();
    fWriteLog(strPUID + " " + strPrefix + " Restored " + std::to_string(lngFiles) + " file(s) from the archive copy "
              + source.string() + " into " + target.string() + ".", "/var/log/primal/primal.log");
    return true;
}

//Restore requests from the web pages (archive_restore): someone chose to decrypt an archived study to view
//or edit it.  status 0 waiting, 1 working, 2 done, 3 failed.
static void fRestoreRequests(MYSQL* mconnect) {
    const std::string strServer = fSqlEscape(mconnect, fServerName());
    if(mysql_query(mconnect, ("SELECT id, puid FROM archive_restore WHERE status = 0 AND servername = '" + strServer + "' ORDER BY id;").c_str()) != 0) {
        fLogOnce("restore:sql", "RECV  Restore requests can't be read: " + std::string(mysql_error(mconnect)));
        return;
    }
    std::vector<std::pair<std::string, std::string>> vecRequests;
    if(MYSQL_RES* result = mysql_store_result(mconnect)) {
        while(MYSQL_ROW row = mysql_fetch_row(result)) {
            vecRequests.emplace_back(fRowStr(row, 0), fRowStr(row, 1));
        }
        mysql_free_result(result);
    }
    for(const auto& request : vecRequests) {
        if(mysql_query(mconnect, ("UPDATE archive_restore SET status = 1 WHERE id = " + request.first + " AND status = 0;").c_str()) != 0
           || mysql_affected_rows(mconnect) != 1) {
            continue;
        }
        std::string strDir, strWhy;
        const bool bOK = fRestoreStudy(mconnect, request.second, "RECV ", strDir, strWhy);
        if(!bOK) {
            fWriteLog(request.second + " RECV  Restore request " + request.first + " failed: " + strWhy + ".", "/var/log/primal/primal.log");
        }
        fProcQuery(mconnect, "UPDATE archive_restore SET status = " + std::string(bOK ? "2" : "3") + ", tdone = NOW(), message = "
                             + fSqlStr(mconnect, bOK ? "Restored into " + strDir : strWhy, 255) + " WHERE id = " + request.first + ";");
    }
}

//----- Moving the master key (key_request rows, from setup_key.php).
//action 'away': copy this server's key to a key server and read it from there from now on.  The admin
//login (typed on the page, wiped from the row as soon as the request is taken) makes the database
//primal_keys there, a table for this server's key, and a login that can only read that table, only from
//this server, only over TLS.  Only after the key reads back the same through that login does this server
//switch to it and remove its own copy.
//action 'back': bring the key back into this server's database, switch to it, and (with the admin login)
//remove the table and login on the key server.
//action 'check': read the key from wherever it is now, to show it can be.
static std::string fKeyIdent(const std::string& strIn, size_t intMax) {
    std::string strOut;
    for(unsigned char c : strIn) {
        strOut += std::isalnum(c) ? (char)std::tolower(c) : '_';
    }
    return strOut.substr(0, intMax);
}
static MYSQL* fKeyAdminConnect(const std::string& strHost, unsigned intPort, const std::string& strUser, const std::string& strPass,
                               const std::string& strCa, std::string& strWhy) {
    MYSQL* conn = mysql_init(nullptr);
    if(!conn) {
        strWhy = "out of memory";
        return nullptr;
    }
    unsigned int intTimeout = 10;
    mysql_options(conn, MYSQL_OPT_CONNECT_TIMEOUT, &intTimeout);
    const bool bTls = !fIsLocalDbHost(strHost);
    if(!strCa.empty()) {
        //Check the key server's certificate (and its name or address) against the CA file.
        mysql_options(conn, MYSQL_OPT_SSL_CA, strCa.c_str());
#if defined(MARIADB_BASE_VERSION) || defined(MARIADB_PACKAGE_VERSION)
        char chVerify = 1;
        mysql_options(conn, MYSQL_OPT_SSL_VERIFY_SERVER_CERT, &chVerify);
#endif
    }
    if(bTls) {
#if defined(MARIADB_BASE_VERSION) || defined(MARIADB_PACKAGE_VERSION)
        char chEnforce = 1;
        mysql_options(conn, MYSQL_OPT_SSL_ENFORCE, &chEnforce);
#else
        unsigned int intMode = SSL_MODE_REQUIRED;
        mysql_options(conn, MYSQL_OPT_SSL_MODE, &intMode);
#endif
    }
    if(!mysql_real_connect(conn, strHost.c_str(), strUser.c_str(), strPass.c_str(), nullptr, intPort, nullptr, 0)) {
        strWhy = "could not log in to " + strHost + " as " + strUser + ": " + mysql_error(conn);
        mysql_close(conn);
        return nullptr;
    }
    if(bTls) {
        const char* pCipher = mysql_get_ssl_cipher(conn);
        if(pCipher == nullptr || *pCipher == '\0') {
            strWhy = strHost + " did not encrypt the connection (TLS); the key is never sent in the clear";
            mysql_close(conn);
            return nullptr;
        }
    }
    return conn;
}
static bool fKeyAdminQuery(MYSQL* conn, const std::string& strQuery, std::string& strWhy) {
    if(mysql_query(conn, strQuery.c_str()) != 0) {
        strWhy = std::string(mysql_error(conn));
        return false;
    }
    if(MYSQL_RES* res = mysql_store_result(conn)) {
        mysql_free_result(res);
    }
    return true;
}
//The client host this server shows up as on the key server (for the read-only login's host part).
static std::string fKeyClientHost(MYSQL* conn) {
    std::string strHost;
    if(mysql_query(conn, "SELECT SUBSTRING_INDEX(USER(), '@', -1);") == 0) {
        if(MYSQL_RES* res = mysql_store_result(conn)) {
            if(MYSQL_ROW row = mysql_fetch_row(res)) {
                strHost = fRowStr(row, 0);
            }
            mysql_free_result(res);
        }
    }
    return strHost;
}
static std::string fKeyEsc(MYSQL* conn, const std::string& strIn) {
    std::string strOut(strIn.size() * 2 + 1, '\0');
    strOut.resize(mysql_real_escape_string(conn, strOut.data(), strIn.c_str(), strIn.size()));
    return strOut;
}

static bool fKeyMoveAway(MYSQL* mconnect, const std::string& strHost, const std::string& strPort, const std::string& strAdmin,
                         std::string& strAdminPass, const std::string& strCa, std::string& strMessage) {
    bool bRemote = false;
    MasterKeyDbConfig cfgNow = fMasterKeyConfig(mconnect, &bRemote);
    if(bRemote) {
        strMessage = "The key is already on " + cfgNow.host + ".  Move it back to this server first.";
        return false;
    }
    std::vector<unsigned char> vecKey;
    try {
        vecKey = loadMasterKey(cfgNow);
    } catch(const std::exception& e) {
        strMessage = std::string("This server's key can't be read: ") + e.what();
        return false;
    }
    const std::string strKeyHex = fHex(vecKey);
    const unsigned intPort = strPort.empty() ? 3306 : (unsigned)std::atoi(strPort.c_str());
    std::string strWhy;
    MYSQL* conn = fKeyAdminConnect(strHost, intPort, strAdmin, strAdminPass, strCa, strWhy);
    std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
    if(!conn) {
        strMessage = strWhy;
        return false;
    }
    const std::string strTable = "mk_" + fKeyIdent(fServerName(), 61);
    const std::string strUser = "pk_" + fKeyIdent(fServerName(), 29);
    const std::string strClient = fKeyClientHost(conn);
    std::string strPass;
    {
        std::vector<unsigned char> vecRand(16);
        std::random_device rd;
        for(auto& c : vecRand) {
            c = (unsigned char)(rd() & 0xff);
        }
        strPass = fHex(vecRand);
    }
    const std::string strAccount = "'" + fKeyEsc(conn, strUser) + "'@'" + fKeyEsc(conn, strClient) + "'";
    const std::string strTls = fIsLocalDbHost(strHost) ? "" : " REQUIRE SSL";
    bool bOK = !strClient.empty()
        && fKeyAdminQuery(conn, "CREATE DATABASE IF NOT EXISTS primal_keys;", strWhy)
        && fKeyAdminQuery(conn, "CREATE TABLE IF NOT EXISTS primal_keys.`" + strTable + "` (name varchar(16) NOT NULL PRIMARY KEY,"
                                " key_value varchar(128) NOT NULL, tstored datetime NOT NULL);", strWhy);
    if(bOK) {
        //A different key already there for this server's name is never overwritten.
        if(mysql_query(conn, ("SELECT key_value FROM primal_keys.`" + strTable + "` WHERE name = 'MK';").c_str()) == 0) {
            if(MYSQL_RES* res = mysql_store_result(conn)) {
                if(MYSQL_ROW row = mysql_fetch_row(res)) {
                    std::string strThere = fRowStr(row, 0);
                    try {
                        if(decodeMasterKey(strThere) != vecKey) {
                            bOK = false;
                            strWhy = "primal_keys." + strTable + " on " + strHost + " already holds a different key for this server's name";
                        }
                    } catch(const std::exception&) {
                        bOK = false;
                        strWhy = "primal_keys." + strTable + " on " + strHost + " holds something that isn't a key";
                    }
                }
                mysql_free_result(res);
            }
        }
    } else if(strClient.empty() && strWhy.empty()) {
        strWhy = "could not tell which address this server connects from";
    }
    bOK = bOK
        && fKeyAdminQuery(conn, "INSERT IGNORE INTO primal_keys.`" + strTable + "` (name, key_value, tstored) VALUES ('MK', '" + strKeyHex + "', NOW());", strWhy)
        && fKeyAdminQuery(conn, "CREATE USER IF NOT EXISTS " + strAccount + " IDENTIFIED BY '" + strPass + "'" + strTls + ";", strWhy)
        && fKeyAdminQuery(conn, "ALTER USER " + strAccount + " IDENTIFIED BY '" + strPass + "'" + strTls + ";", strWhy)
        && fKeyAdminQuery(conn, "GRANT SELECT ON primal_keys.`" + strTable + "` TO " + strAccount + ";", strWhy);
    mysql_close(conn);
    if(!bOK) {
        strMessage = "Could not store the key on " + strHost + ": " + strWhy + ".  The key stays on this server.";
        return false;
    }
    //Read it back through the new login before switching.
    MasterKeyDbConfig cfgThere = fKeyServerConfig(strHost, std::to_string(intPort), strUser, strPass, strTable, strCa);
    try {
        if(loadMasterKey(cfgThere) != vecKey) {
            strMessage = "The key read back from " + strHost + " is not the same.  The key stays on this server.";
            return false;
        }
    } catch(const std::exception& e) {
        strMessage = "The key was stored on " + strHost + ", but this server can't read it back as " + strUser + ": " + e.what()
                     + "  The key stays on this server.";
        return false;
    }
    const std::map<std::string, std::string> mapConf = { { "key_host", strHost }, { "key_port", std::to_string(intPort) },
        { "key_user", strUser }, { "key_pass", strPass }, { "key_table", strTable }, { "key_ca", strCa } };
    for(const auto& conf : mapConf) {
        fProcQuery(mconnect, "INSERT INTO config (conf_name, conf_value) VALUES ('" + conf.first + "', " + fSqlStr(mconnect, conf.second, 64)
                             + ") ON DUPLICATE KEY UPDATE conf_value = VALUES(conf_value);");
    }
    //Switched: check it reads through the saved settings, then remove this server's copy.
    try {
        if(loadMasterKey(fMasterKeyConfig(mconnect)) != vecKey) {
            throw std::runtime_error("not the same key");
        }
    } catch(const std::exception& e) {
        fProcQuery(mconnect, "DELETE FROM config WHERE conf_name LIKE 'key\\_%';");
        strMessage = std::string("The saved key server settings didn't work (") + e.what() + ").  The key stays on this server.";
        return false;
    }
    fProcQuery(mconnect, "DELETE FROM config WHERE conf_name = 'MK';");
    strMessage = "The key is now on " + strHost + " (primal_keys." + strTable + ", read as " + strUser + " from " + strClient
                 + ").  This server's copy is removed.";
    return true;
}

static bool fKeyMoveBack(MYSQL* mconnect, const std::string& strAdmin, std::string& strAdminPass, std::string& strMessage) {
    bool bRemote = false;
    MasterKeyDbConfig cfgNow = fMasterKeyConfig(mconnect, &bRemote);
    if(!bRemote) {
        std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
        strMessage = "The key is already on this server.";
        return false;
    }
    std::vector<unsigned char> vecKey;
    try {
        vecKey = loadMasterKey(cfgNow);
    } catch(const std::exception& e) {
        std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
        strMessage = "The key can't be read from " + cfgNow.host + ": " + e.what();
        return false;
    }
    std::vector<std::vector<std::string>> vecRows;
    fQueryRows(mconnect, "SELECT conf_value FROM config WHERE conf_name = 'MK';", vecRows);
    if(!vecRows.empty()) {
        bool bSame = false;
        try {
            bSame = (decodeMasterKey(vecRows[0][0]) == vecKey);
        } catch(const std::exception&) {
        }
        if(!bSame) {
            std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
            strMessage = "This server's database already has a different key (config row MK).  Nothing was changed.";
            return false;
        }
    } else {
        fProcQuery(mconnect, "INSERT INTO config (conf_name, conf_value) VALUES ('MK', '" + fHex(vecKey) + "');");
    }
    try {
        if(loadMasterKey(fLocalKeyConfig()) != vecKey) {
            throw std::runtime_error("not the same key");
        }
    } catch(const std::exception& e) {
        std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
        strMessage = std::string("The key couldn't be read back from this server's database (") + e.what() + ").  It is still read from "
                     + cfgNow.host + ".";
        return false;
    }
    fProcQuery(mconnect, "DELETE FROM config WHERE conf_name LIKE 'key\\_%';");
    strMessage = "The key is back on this server, and is read from here now.";
    //Remove the copy on the key server, with the admin login.
    if(strAdmin.empty()) {
        strMessage += "  No admin login was given, so the copy on " + cfgNow.host + " (primal_keys." + cfgNow.table + ", login " + cfgNow.user
                      + ") is still there: remove it by hand.";
        return true;
    }
    std::string strWhy;
    MYSQL* conn = fKeyAdminConnect(cfgNow.host, cfgNow.port, strAdmin, strAdminPass, cfgNow.sslCa, strWhy);
    std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
    if(conn) {
        const std::string strClient = fKeyClientHost(conn);
        if(fKeyAdminQuery(conn, "DROP TABLE IF EXISTS primal_keys.`" + fKeyIdent(cfgNow.table, 64) + "`;", strWhy)
           && fKeyAdminQuery(conn, "DROP USER IF EXISTS '" + fKeyEsc(conn, cfgNow.user) + "'@'" + fKeyEsc(conn, strClient) + "';", strWhy)) {
            strMessage += "  The copy on " + cfgNow.host + " and its login are removed.";
        } else {
            strMessage += "  The copy on " + cfgNow.host + " could not be removed (" + strWhy + "): remove primal_keys." + cfgNow.table
                          + " and the login " + cfgNow.user + " there by hand.";
        }
        mysql_close(conn);
    } else {
        strMessage += "  The copy on " + cfgNow.host + " could not be removed (" + strWhy + "): remove primal_keys." + cfgNow.table
                      + " and the login " + cfgNow.user + " there by hand.";
    }
    return true;
}

static void fKeyRequests(MYSQL* mconnect) {
    const std::string strServer = fSqlEscape(mconnect, fServerName());
    if(mysql_query(mconnect, ("SELECT id FROM key_request WHERE status = 0 AND servername = '" + strServer + "' ORDER BY id;").c_str()) != 0) {
        fLogOnce("keyreq:sql", "RECV  Key requests can't be read: " + std::string(mysql_error(mconnect)));
        return;
    }
    std::vector<std::string> vecIDs;
    if(MYSQL_RES* result = mysql_store_result(mconnect)) {
        while(MYSQL_ROW row = mysql_fetch_row(result)) {
            vecIDs.push_back(fRowStr(row, 0));
        }
        mysql_free_result(result);
    }
    for(const std::string& strID : vecIDs) {
        std::vector<std::vector<std::string>> vecRows;
        if(!fQueryRows(mconnect, "SELECT action, khost, kport, admin_user, admin_pass, kca FROM key_request WHERE id = " + strID + " AND status = 0;", vecRows)
           || vecRows.empty() || vecRows[0].size() < 6) {
            continue;
        }
        //Take it, and wipe the admin password from the row straight away.
        if(mysql_query(mconnect, ("UPDATE key_request SET status = 1, admin_pass = '' WHERE id = " + strID + " AND status = 0;").c_str()) != 0
           || mysql_affected_rows(mconnect) != 1) {
            continue;
        }
        std::vector<std::string>& req = vecRows[0];
        std::string& strAdminPass = req[4];
        std::string strMessage;
        bool bOK = false;
        if(req[0] == "away") {
            bOK = fKeyMoveAway(mconnect, req[1], req[2], req[3], strAdminPass, req[5], strMessage);
        } else if(req[0] == "back") {
            bOK = fKeyMoveBack(mconnect, req[3], strAdminPass, strMessage);
        } else if(req[0] == "check") {
            bool bRemote = false;
            MasterKeyDbConfig cfg = fMasterKeyConfig(mconnect, &bRemote);
            try {
                loadMasterKey(cfg);
                bOK = true;
                strMessage = "The key was read from " + (bRemote ? cfg.host + " (primal_keys." + cfg.table + ")" : std::string("this server's database")) + ".";
            } catch(const std::exception& e) {
                strMessage = std::string("The key can't be read: ") + e.what();
            }
        } else {
            strMessage = "Unknown action '" + req[0] + "'.";
        }
        std::fill(strAdminPass.begin(), strAdminPass.end(), '\0');
        fWriteLog("KEY  Request " + strID + " (" + req[0] + ")" + (bOK ? " done: " : " failed: ") + strMessage, "/var/log/primal/primal.log");
        fProcQuery(mconnect, "UPDATE key_request SET status = " + std::string(bOK ? "2" : "3") + ", tdone = NOW(), message = "
                             + fSqlStr(mconnect, strMessage, 512) + " WHERE id = " + strID + ";");
    }
}

//----- Email (database step 16; 4.15.00).
//PRIMAL's notices go to the primal account's email address (user.email).  They are added to mail_queue (by
//prim_server, and by the web pages for access requests), and the mail thread (fMail) hands each to the mail
//server through its sendmail command, which Postfix provides; PRIMAL doesn't install or set up the mail
//server.  Nothing here puts patient information in an email: studies are named by PUID only.
//  - access_request: sent at once (request_access.php queues it).
//  - disk: PRIMAL stopped for a full disk, or carries on (fDiskWatch); sent at once.
//  - send_failed: a send gave up after its last retry, for destinations with email_on_fail (fSendFailed).
//    At most one email every PRIM_MAIL_DIGEST_MINUTES, listing every one since the last.
//  - key: the key server can't be reached, or can again (fKeyCheck); sent at once.
//  - restart: prim_server started again after stopping unexpectedly (main); sent at once.
static const char* PRIM_SENDMAIL = "/usr/sbin/sendmail";
static const int PRIM_MAIL_DIGEST_MINUTES = 30;
static const char* PRIM_RUNNING_MARK = "/var/opt/primal/prim_server.running";
static std::mutex g_mtxMail;                 //Guards g_strMailTo.
static std::string g_strMailTo;              //The primal account's email address, as the mail thread last read it.
static std::string g_strUncleanStop;         //Set by main when the last run didn't stop cleanly.

//An address that is safe to put in a To: header: one address, no spaces, commas or line breaks.
static bool fMailAddressOk(const std::string& strAddr) {
    if(strAddr.empty() || strAddr.size() > 254 || strAddr.find('@') == std::string::npos || strAddr.front() == '-') {
        return false;
    }
    for(unsigned char c : strAddr) {
        if(c <= ' ' || c == ',' || c == ';' || c == '<' || c == '>' || c == '"' || c == 0x7f) {
            return false;
        }
    }
    return true;
}

//Hands one email to the mail server.  False (strWhy says why) if it couldn't.
static bool fSendMail(const std::string& strTo, const std::string& strSubject, const std::string& strBody, std::string& strWhy) {
    if(access(PRIM_SENDMAIL, X_OK) != 0) {
        strWhy = std::string("no mail server: ") + PRIM_SENDMAIL + " isn't installed (install and set up Postfix)";
        return false;
    }
    if(!fMailAddressOk(strTo)) {
        strWhy = "the primal account's email address isn't a usable address";
        return false;
    }
    std::string strSubj = strSubject;
    for(char& c : strSubj) {
        if(c == '\r' || c == '\n' || c == '\t') {
            c = ' ';
        }
    }
    std::string strMessage = "To: " + strTo + "\nSubject: " + strSubj.substr(0, 200)
                           + "\nMIME-Version: 1.0\nContent-Type: text/plain; charset=UTF-8\nContent-Transfer-Encoding: 8bit\n"
                           + "Auto-Submitted: auto-generated\n\n" + strBody;
    if(strMessage.empty() || strMessage.back() != '\n') {
        strMessage += "\n";
    }
    //A sendmail that stops reading early would end prim_server with SIGPIPE: blocked in this thread while
    //writing (the write fails with EPIPE instead), and any SIGPIPE left pending is taken off again after.
    sigset_t setPipe, setOld;
    sigemptyset(&setPipe);
    sigaddset(&setPipe, SIGPIPE);
    pthread_sigmask(SIG_BLOCK, &setPipe, &setOld);
    //-t: the recipient is the To: header; -oi: a line with a single dot doesn't end the message.
    FILE* pipe = popen((std::string(PRIM_SENDMAIL) + " -t -oi").c_str(), "w");
    bool bOK = false;
    if(!pipe) {
        strWhy = std::string("couldn't start ") + PRIM_SENDMAIL + ": " + strerror(errno);
    } else {
        const bool bWritten = (fwrite(strMessage.data(), 1, strMessage.size(), pipe) == strMessage.size());
        const int intStatus = pclose(pipe);
        if(!bWritten) {
            strWhy = std::string(PRIM_SENDMAIL) + " didn't take the whole message";
        } else if(intStatus == -1 || !WIFEXITED(intStatus) || WEXITSTATUS(intStatus) != 0) {
            strWhy = std::string(PRIM_SENDMAIL) + " failed (exit " + (WIFEXITED(intStatus) ? std::to_string(WEXITSTATUS(intStatus)) : "abnormal")
                   + "); see the mail server's log";
        } else {
            bOK = true;
        }
    }
    struct timespec tsZero = {0, 0};
    while(sigtimedwait(&setPipe, nullptr, &tsZero) > 0) {
        //A SIGPIPE from the write: taken off.
    }
    pthread_sigmask(SIG_SETMASK, &setOld, nullptr);
    return bOK;
}

//Adds an email for the primal account to mail_queue (sent by the mail thread).  If it can't be queued (the
//database's own disk full, say), it is sent straight away instead, to the address last read.
static void fQueueMail(MYSQL* mconnect, const std::string& strKind, const std::string& strSubject, const std::string& strBody) {
    if(!mconnect) {
        fWriteLog("MAIL  ERROR: couldn't queue \"" + strSubject + "\": no database connection.", "/var/log/primal/primal.log");
        return;
    }
    const std::string strQuery = "INSERT INTO mail_queue (kind, subject, body, servername, tqueued) VALUES (" + fSqlStr(mconnect, strKind, 32) + ", "
                               + fSqlStr(mconnect, strSubject, 200) + ", " + fSqlStr(mconnect, strBody, 60000) + ", "
                               + fSqlStr(mconnect, fServerName(), 64) + ", NOW());";
    if(mysql_query(mconnect, strQuery.c_str()) == 0) {
        return;
    }
    const std::string strSqlError = mysql_error(mconnect);
    std::string strTo;
    {
        std::lock_guard<std::mutex> lock(g_mtxMail);
        strTo = g_strMailTo;
    }
    std::string strWhy;
    if(strTo.empty()) {
        fWriteLog("MAIL  ERROR: couldn't queue \"" + strSubject + "\" (" + strSqlError + "), and no address to send it to.", "/var/log/primal/primal.log");
    } else if(fSendMail(strTo, strSubject, strBody, strWhy)) {
        fWriteLog("MAIL  Sent \"" + strSubject + "\" to " + strTo + " straight away: it couldn't be queued (" + strSqlError + ").", "/var/log/primal/primal.log");
    } else {
        fWriteLog("MAIL  ERROR: couldn't queue or send \"" + strSubject + "\": " + strSqlError + "; " + strWhy + ".", "/var/log/primal/primal.log");
    }
}

//Says something about the mail once, until it changes (the same message isn't logged every pass).
static void fMailState(const std::string& strState) {
    static std::string strLast;
    if(strState != strLast) {
        if(!strState.empty()) {
            fWriteLog("MAIL  " + strState, "/var/log/primal/primal.log");
        } else if(!strLast.empty()) {
            fWriteLog("MAIL  Email can be sent again.", "/var/log/primal/primal.log");
        }
        strLast = strState;
    }
}

//Claims a queued email for this server (so two servers sharing the database don't both send it).
static bool fMailClaim(MYSQL* mconnect, const std::string& strID) {
    const std::string strQuery = "UPDATE mail_queue SET status = 1, tsent = NOW(), sent_by = " + fSqlStr(mconnect, fServerName(), 64)
                               + " WHERE id = " + strID + " AND status = 0;";
    return mysql_query(mconnect, strQuery.c_str()) == 0 && mysql_affected_rows(mconnect) == 1;
}
static void fMailFailed(MYSQL* mconnect, const std::string& strID, const std::string& strWhy) {
    fProcQuery(mconnect, "UPDATE mail_queue SET status = 2, message = " + fSqlStr(mconnect, strWhy, 256) + " WHERE id = " + strID + ";");
}

//One pass: sends what is waiting in mail_queue.
static void fMailPass(MYSQL* mconnect) {
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT email FROM user WHERE loginid = 'primal';", vecRows)) {
        fMailState("mail_queue or user.email isn't there yet (run primal_db upgrade); nothing is emailed.");
        return;
    }
    //What waited more than a day (no address or no mail server yet) isn't sent: a pile of old notices all at
    //once would only hide the new ones.  Access requests still wait on Setup User.
    fProcQuery(mconnect, "UPDATE mail_queue SET status = 2, message = 'Not sent: waited more than a day.' WHERE status = 0 AND tqueued < NOW() - INTERVAL 1 DAY;");
    std::string strTo = (!vecRows.empty() && !vecRows[0].empty()) ? vecRows[0][0] : "";
    trim(strTo);
    {
        std::lock_guard<std::mutex> lock(g_mtxMail);
        g_strMailTo = strTo;
    }
    if(strTo.empty()) {
        fMailState("The primal account has no email address, so nothing is emailed.  Log in as primal to set one.");
        return;
    }
    if(access(PRIM_SENDMAIL, X_OK) != 0) {
        fMailState(std::string("This server has no mail server (") + PRIM_SENDMAIL + "), so nothing is emailed.  Install and set up Postfix;"
                   " what is waiting is sent then.");
        return;
    }
    fMailState("");

    std::vector<std::vector<std::string>> vecMail;
    if(!fQueryRows(mconnect, "SELECT id, kind, subject, body, tqueued FROM mail_queue WHERE status = 0 ORDER BY id LIMIT 500;", vecMail)) {
        return;
    }
    std::vector<std::vector<std::string>> vecFailed;
    for(const auto& row : vecMail) {
        if(row.size() < 5) {
            continue;
        }
        if(row[1] == "send_failed") {
            vecFailed.push_back(row);
            continue;
        }
        if(!fMailClaim(mconnect, row[0])) {
            continue;
        }
        std::string strWhy;
        if(fSendMail(strTo, row[2], row[3], strWhy)) {
            fWriteLog("MAIL  Sent \"" + row[2] + "\" to " + strTo + ".", "/var/log/primal/primal.log");
        } else {
            fWriteLog("MAIL  ERROR: \"" + row[2] + "\" not sent: " + strWhy + ".", "/var/log/primal/primal.log");
            fMailFailed(mconnect, row[0], strWhy);
        }
    }

    //Failed sends: one email for all of them, at most every PRIM_MAIL_DIGEST_MINUTES.
    static time_t tLastDigest = 0;
    const time_t tNow = time(nullptr);
    if(!vecFailed.empty() && tNow - tLastDigest >= PRIM_MAIL_DIGEST_MINUTES * 60) {
        std::vector<std::vector<std::string>> vecMine;
        for(const auto& row : vecFailed) {
            if(fMailClaim(mconnect, row[0])) {
                vecMine.push_back(row);
            }
        }
        if(!vecMine.empty()) {
            tLastDigest = tNow;
            std::string strBody = std::to_string(vecMine.size()) + (vecMine.size() == 1 ? " send has" : " sends have")
                                + " given up after the last retry:\n\n";
            for(size_t i = 0; i < vecMine.size() && i < 100; i++) {
                strBody += vecMine[i][4] + "  " + vecMine[i][3] + "\n";
            }
            if(vecMine.size() > 100) {
                strBody += "... and " + std::to_string(vecMine.size() - 100) + " more.\n";
            }
            strBody += "\nResend them from each study's page once the problem is fixed.  This email is sent at most every "
                     + std::to_string(PRIM_MAIL_DIGEST_MINUTES) + " minutes.  To stop these emails for a destination (a test one),"
                     " untick \"Email when a send gives up\" on it in Setup.\n";
            const std::string strSubject = "PRIMAL: " + std::to_string(vecMine.size()) + (vecMine.size() == 1 ? " send" : " sends") + " failed";
            std::string strWhy;
            if(fSendMail(strTo, strSubject, strBody, strWhy)) {
                fWriteLog("MAIL  Sent \"" + strSubject + "\" to " + strTo + ".", "/var/log/primal/primal.log");
            } else {
                fWriteLog("MAIL  ERROR: \"" + strSubject + "\" not sent: " + strWhy + ".", "/var/log/primal/primal.log");
                for(const auto& row : vecMine) {
                    fMailFailed(mconnect, row[0], strWhy);
                }
            }
        }
    }

    //Sent and failed emails are kept for 30 days (for looking back), then removed.
    static time_t tLastClean = 0;
    if(tNow - tLastClean >= 3600) {
        tLastClean = tNow;
        fProcQuery(mconnect, "DELETE FROM mail_queue WHERE status <> 0 AND tqueued < NOW() - INTERVAL 30 DAY;");
    }
}

//Every 10 minutes, when the master key is on a key server: whether it can be read.  Emails when it stops
//being readable and when it can be read again.
static void fKeyCheck(MYSQL* mconnect) {
    static time_t tLast = 0;
    static bool bWasDown = false;
    const time_t tNow = time(nullptr);
    if(tNow - tLast < 600) {
        return;
    }
    tLast = tNow;
    bool bRemote = false;
    std::string strWhy;
    bool bDown = false;
    try {
        MasterKeyDbConfig cfg = fMasterKeyConfig(mconnect, &bRemote);
        if(!bRemote) {
            bWasDown = false;
            return;
        }
        std::vector<unsigned char> vecKey = loadMasterKey(cfg);
        std::fill(vecKey.begin(), vecKey.end(), 0);
    } catch(const std::exception& e) {
        bDown = true;
        strWhy = e.what();
    }
    if(!bRemote) {
        return;
    }
    if(bDown && !bWasDown) {
        fWriteLog("KEY  ERROR: the key server can't be reached: " + strWhy, "/var/log/primal/primal.log");
        fQueueMail(mconnect, "key", "PRIMAL on " + fServerName() + ": the key server can't be reached",
                   "PRIMAL on " + fServerName() + " can't read the encryption key from its key server:\n\n  " + strWhy
                   + "\n\nUntil it can, encrypted studies can't be sent, archived or restored.  Another email follows when it can again.\n");
    } else if(!bDown && bWasDown) {
        fWriteLog("KEY  The key server can be reached again.", "/var/log/primal/primal.log");
        fQueueMail(mconnect, "key", "PRIMAL on " + fServerName() + ": the key server can be reached again",
                   "PRIMAL on " + fServerName() + " can read the encryption key from its key server again.\n");
    }
    bWasDown = bDown;
}

//The mail thread: the key server check and the mail queue, every 15 seconds.
void fMail() {
    fWriteLog("Starting the mail thread.", "/var/log/primal/primal.log");
    MYSQL* mconnect = nullptr;
    bool bRestartQueued = false;
    while(!do_shutdown) {
        if(mconnect && mysql_ping(mconnect) != 0) {
            mysql_close(mconnect);
            mconnect = nullptr;
        }
        if(!mconnect) {
            mconnect = connectMainDB("", "MAIL");
        }
        if(mconnect) {
            if(!bRestartQueued && !g_strUncleanStop.empty()) {
                bRestartQueued = true;
                fQueueMail(mconnect, "restart", "PRIMAL on " + fServerName() + ": prim_server restarted after stopping unexpectedly",
                           "prim_server on " + fServerName() + " started again after stopping without shutting down (it was last started "
                           + g_strUncleanStop + ").  It may have crashed, or the server lost power.\n\n"
                           "PRIMAL's log, /var/log/primal/primal.log, shows what it was doing before it stopped.\n");
            }
            fKeyCheck(mconnect);
            fMailPass(mconnect);
        }
        for(int i = 0; i < 15 && !do_shutdown; i++) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    }
    if(mconnect) {
        mysql_close(mconnect);
    }
    mysql_thread_end();
}

static std::string fSendDir(MYSQL* mconnect, const std::string& strPUID, const std::string& strDestNum) {
    RecDirs dirs;
    std::string strRecID = fRecIdFromPUID(strPUID);
    if(strRecID.empty()) {
        fWriteLog(strPUID + " SEND  PUID does not start with a receiver number.  Not sending.", "/var/log/primal/primal.log");
        return std::string();
    }
    if(!fGetRecDirs(mconnect, strRecID, strPUID, "SEND ", dirs) || dirs.strOutDir.empty()) {
        fWriteLog(strPUID + " SEND  No out_dir for receiver " + strRecID + ".  Not sending.", "/var/log/primal/primal.log");
        return std::string();
    }
    //out_dir first; then error_dir, where a study every send of which failed is moved (fMoveStudyToSent).
    fs::path studyPath = fs::path(dirs.strOutDir) / strPUID;
    for(const std::string& strDir : { dirs.strOutDir, dirs.strErrorDir }) {
        if(strDir.empty()) {
            continue;
        }
        std::error_code ec;
        const fs::path copyPath = fs::path(strDir) / (strPUID + "." + strDestNum);
        if(fs::is_directory(copyPath, ec)) {
            return copyPath.string();
        }
        if(fs::is_directory(fs::path(strDir) / strPUID, ec)) {
            return (fs::path(strDir) / strPUID).string();
        }
    }
    fWriteLog(strPUID + " SEND  Study directory " + studyPath.string() + " does not exist.  Not sending.", "/var/log/primal/primal.log");
    return std::string();
}

//A folder path made comparable: normalized, no trailing slash.
static std::string fNormDir(const std::string& strDir) {
    std::string strNorm = fs::path(strDir).lexically_normal().string();
    while(strNorm.size() > 1 && strNorm.back() == '/') {
        strNorm.pop_back();
    }
    return strNorm;
}

//After a send finishes, whether it worked or gave up after its last retry.  While the study still has a send
//waiting (0, retries included), held for HL7 (5) or a queued manual resend (6), it stays where it is.  Once
//none is left, <PUID> and any <PUID>.<dest> copies move (with image.ilocation and send.slocation following):
//  - to the receiver's sent_dir if any destination got it, or it had no sends at all (retention then
//    removes it there; a failed destination can still be resent from the study page, which finds it there);
//  - to the receiver's error_dir if every send to it failed, to be looked at and resent from the web page.
//The study is taken from out_dir, or from error_dir once a resend of a study that was moved there works.
static void fMoveStudyToSent(MYSQL* mconnect, const std::string& strPUID, const std::string& strServerName) {
    const std::string strWhere = "puid = '" + fSqlEscape(mconnect, strPUID) + "' AND servername = '" + fSqlEscape(mconnect, strServerName) + "'";
    std::vector<std::vector<std::string>> vecCount;
    if(!fQueryRows(mconnect, "SELECT COALESCE(SUM(complete = 0 OR complete > 4), 0), COALESCE(SUM(complete = 1), 0), COALESCE(SUM(complete = 2), 0)"
                             " FROM send WHERE " + strWhere + ";", vecCount)
       || vecCount.empty() || vecCount[0].size() < 3) {
        return;
    }
    const long lngPending = std::atol(vecCount[0][0].c_str());
    const long lngSent = std::atol(vecCount[0][1].c_str());
    const long lngFailed = std::atol(vecCount[0][2].c_str());
    if(lngPending > 0) {
        fWriteLog(strPUID + " SEND  " + std::to_string(lngPending) + " send(s) still pending; leaving the study in place.", "/var/log/primal/primal.log");
        return;
    }

    RecDirs dirs;
    std::string strRecID = fRecIdFromPUID(strPUID);
    if(strRecID.empty() || !fGetRecDirs(mconnect, strRecID, strPUID, "SEND ", dirs)) {
        return;
    }
    const bool bToError = (lngSent == 0 && lngFailed > 0);
    const std::string strToDir = bToError ? dirs.strErrorDir : dirs.strSentDir;
    if(strToDir.empty()) {
        fWriteLog(strPUID + " SEND  Receiver " + strRecID + " has no " + (bToError ? "error_dir" : "sent_dir") + " to move the study to; leaving it in place.",
                  "/var/log/primal/primal.log");
        return;
    }
    //Where it is now: out_dir, or error_dir if an earlier give-up moved it there.
    std::string strFromDir;
    std::error_code ec;
    if(!dirs.strOutDir.empty() && fs::is_directory(fs::path(dirs.strOutDir) / strPUID, ec)) {
        strFromDir = dirs.strOutDir;
    } else if(!dirs.strErrorDir.empty() && fs::is_directory(fs::path(dirs.strErrorDir) / strPUID, ec)) {
        strFromDir = dirs.strErrorDir;
    }
    if(strFromDir.empty()) {
        fWriteLog(strPUID + " SEND  Nothing to move: no " + strPUID + " folder in " + (dirs.strOutDir.empty() ? "out_dir" : dirs.strOutDir)
                  + (dirs.strErrorDir.empty() ? "" : " or " + dirs.strErrorDir) + ".", "/var/log/primal/primal.log");
        return;
    }
    if(fNormDir(strFromDir) == fNormDir(strToDir)) {
        return;   //Failed again from error_dir: it stays there.
    }
    if(bToError) {
        fWriteLog(strPUID + " SEND  Every send of it failed (" + std::to_string(lngFailed) + "); moving it to " + strToDir
                  + ".  Resend it from the study page once the problem is fixed.", "/var/log/primal/primal.log");
    } else if(lngFailed > 0) {
        fWriteLog(strPUID + " SEND  Sent to " + std::to_string(lngSent) + " destination(s), " + std::to_string(lngFailed)
                  + " failed; moving it to sent_dir.  The failed ones can be resent from the study page.", "/var/log/primal/primal.log");
    }
    fMoveStudyDirs(mconnect, strPUID, strServerName, strFromDir, strToDir, "SEND ");
}

//A result row as column name -> value (NULL as "").  A column the table doesn't have reads as "" through
//operator[], so code using this works with older and newer layouts of the same table.
static std::map<std::string, std::string> fRowMap(MYSQL_RES* res, MYSQL_ROW row) {
    std::map<std::string, std::string> mapRow;
    const unsigned int intFields = mysql_num_fields(res);
    MYSQL_FIELD* fields = mysql_fetch_fields(res);
    for(unsigned int i = 0; i < intFields; i++) {
        mapRow[fields[i].name] = fRowStr(row, i);
    }
    return mapRow;
}

//Minutes to wait before trying a failed send again.  The destination's send_retry (conf_send) is how
//many attempts are made in all; PRIM_SEND_RETRIES when it isn't set.
#ifndef PRIM_SEND_RETRY_MINUTES
#define PRIM_SEND_RETRY_MINUTES 5
#endif
#ifndef PRIM_SEND_RETRIES
#define PRIM_SEND_RETRIES 3
#endif
//The part of a send query that leaves out failed sends until their retry time.
static const std::string strSendRetryWait = " AND (serror = 0 OR tendsend IS NULL OR tendsend < NOW() - INTERVAL "
                                            + std::to_string(PRIM_SEND_RETRY_MINUTES) + " MINUTE)";

//Send the .dcm files in strLocation (not its subfolders) with dcmsend, run without a shell.  Returns
//true only if every file was accepted.  dcmsend exits 0 even when the peer accepts none of them (for
//example when it refuses their transfer syntax), so its Status Summary is checked as well as its exit
//status.  strWhy says what went wrong.  dcmsend's output is added to prim_server_out.log.
static bool fDcmSend(const std::string& strAET, const std::string& strAEC, const std::string& strHIP,
                     const std::string& strPort, const std::string& strLocation, std::string& strWhy) {
    strWhy.clear();
    std::string strOutput;
    const int intRet = fRunCommand({fDcmtk("dcmsend"), "-ll", "debug", "-aet", strAET, "-aec", strAEC,
                                    strHIP, strPort, "+sd", strLocation, "+sp", "*.dcm"}, strOutput);
    {
        std::ofstream ofLog("/var/log/primal/prim_server_out.log", std::ios::app);
        ofLog << strOutput;
        if(!strOutput.empty() && strOutput.back() != '\n') {
            ofLog << '\n';
        }
    }
    //The summary's counts: "- sent to the peer : N", "* with status ERROR : N", "- NOT sent to the peer : N"...
    long lngSent = 0, lngBad = 0;
    std::istringstream issOut(strOutput);
    std::string strLine;
    while(std::getline(issOut, strLine)) {
        const size_t posColon = strLine.rfind(':');
        if(posColon == std::string::npos) {
            continue;
        }
        const long lngCount = std::atol(strLine.c_str() + posColon + 1);
        if(strLine.find("NOT sent to the peer") != std::string::npos
           || strLine.find("with status ERROR") != std::string::npos
           || strLine.find("with other status") != std::string::npos) {
            lngBad += lngCount;
        } else if(strLine.find("- sent to the peer") != std::string::npos) {
            lngSent += lngCount;
        }
    }
    if(intRet != 0) {
        strWhy = "dcmsend failed (exit status " + std::to_string(intRet) + ")";
    } else if(lngBad > 0) {
        strWhy = std::to_string(lngBad) + " file(s) were not accepted by the destination";
    } else if(lngSent == 0) {
        strWhy = "dcmsend sent nothing";
    }
    //The last error line dcmsend wrote, for primal.log.
    if(!strWhy.empty()) {
        std::istringstream issErr(strOutput);
        std::string strErr;
        while(std::getline(issErr, strLine)) {
            if(strLine.compare(0, 3, "E: ") == 0 || strLine.compare(0, 3, "F: ") == 0) {
                strErr = strLine.substr(3);
            }
        }
        if(!strErr.empty()) {
            strWhy += ": " + strErr;
        }
    }
    return strWhy.empty();
}

//A send that didn't go: count the attempt (send.sretry) and mark the error (send.serror).  The row stays
//pending and is tried again after PRIM_SEND_RETRY_MINUTES, until the destination's send_retry attempts
//have been made; then it is marked failed (complete = 2) and waits for a resend from the web page.
static void fSendFailed(MYSQL* mconnect, const std::string& strID, const std::string& strPUID, const std::string& strAccn,
                        const std::string& strSendName, const std::string& strSendRetry, const std::string& strWhy) {
    int intMax = std::atoi(strSendRetry.c_str());
    if(intMax < 1) {
        intMax = PRIM_SEND_RETRIES;
    }
    int intTries = 1;
    std::vector<std::vector<std::string>> vecRows;
    if(fQueryRows(mconnect, "SELECT sretry FROM send WHERE id = '" + fSqlEscape(mconnect, strID) + "';", vecRows)
       && !vecRows.empty() && !vecRows[0].empty()) {
        intTries = std::atoi(vecRows[0][0].c_str()) + 1;
    }
    const bool bGiveUp = (intTries >= intMax);
    const std::string strQuery = "UPDATE send SET serror = 1, sretry = " + std::to_string(intTries) + ", tendsend = NOW()"
                                 + std::string(bGiveUp ? ", complete = 2" : "") + " WHERE id = '" + fSqlEscape(mconnect, strID) + "';";
    if(mysql_query(mconnect, strQuery.c_str()) != 0) {
        fWriteLog(strPUID + " SEND  SQL Error: " + std::string(mysql_error(mconnect)) + " strQuery = " + strQuery + ".", "/var/log/primal/primal.log");
    }
    std::string strLogMessage = strPUID + " SEND  ERROR: sending " + strAccn + " to " + strSendName + " failed (attempt "
                                + std::to_string(intTries) + " of " + std::to_string(intMax) + "): " + strWhy + ".";
    if(bGiveUp) {
        strLogMessage += "  Giving up; resend it from the web page once the problem is fixed.";
    } else {
        strLogMessage += "  Trying again in " + std::to_string(PRIM_SEND_RETRY_MINUTES) + " minutes.";
    }
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    if(bGiveUp) {
        //An email for primal, unless the destination has "Email when a send gives up" unticked (email_on_fail).
        //The study is named by its PUID only: no patient information in email.
        std::vector<std::vector<std::string>> vecDest;
        if(fQueryRows(mconnect, "SELECT c.email_on_fail FROM send s JOIN conf_send c ON c.conf_send_id = s.tdestnum WHERE s.id = '"
                                + fSqlEscape(mconnect, strID) + "';", vecDest)
           && !vecDest.empty() && !vecDest[0].empty() && vecDest[0][0] == "1") {
            fQueueMail(mconnect, "send_failed", "PRIMAL: a send failed", strPUID + " to " + strSendName + " on " + fServerName()
                       + ", after " + std::to_string(intTries) + (intTries == 1 ? " attempt: " : " attempts: ") + fTrunc(strWhy, 300));
        }
    }
    if(bGiveUp) {
        //That may have been its last send: on to sent_dir if another destination got it, else to error_dir.
        std::vector<std::vector<std::string>> vecServer;
        if(fQueryRows(mconnect, "SELECT servername FROM send WHERE id = '" + fSqlEscape(mconnect, strID) + "';", vecServer)
           && !vecServer.empty() && !vecServer[0].empty()) {
            fMoveStudyToSent(mconnect, strPUID, vecServer[0][0]);
        }
    }
}

//Connect to the HL7 database (mirth_primal), if this server has one.  Returns nullptr when it doesn't
//exist (or this DB user can't see it) or can't be reached.  bFirst logs the outcome at startup;
//later checks only log when it becomes available.
static MYSQL* fConnectMirth(MYSQL* mconnect, bool bFirst) {
    bool bExists = false;
    if(mysql_query(mconnect, "SELECT 1 FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = 'mirth_primal';") == 0) {
        if(MYSQL_RES* res = mysql_store_result(mconnect)) {
            bExists = (mysql_num_rows(res) > 0);
            mysql_free_result(res);
        }
    }
    if(!bExists) {
        if(bFirst) {
            fWriteLog("SEND  No HL7 database (mirth_primal); HL7 matching is off.  Sends that wait for HL7 go out after 5 days or when resent.", "/var/log/primal/primal.log");
        }
        return nullptr;
    }
    MYSQL* mconnect2 = connectMainDB("mirth_primal", "SEND");
    if(mconnect2) {
        fWriteLog("SEND  Connected to the HL7 database (mirth_primal); HL7 matching is on.", "/var/log/primal/primal.log");
    }
    return mconnect2;
}

//A send's study: study_puid links the PUID to the study row's ID (study.ID, the auto-numbered key, not
//the Study Instance UID), and that row has the accession number and organization.  An ID belongs to
//exactly one organization's row.  The values are cleared first, so a send whose study can't be found
//never reuses the previous send's.  Returns false if the study isn't found.
static bool fSendStudyInfo(MYSQL* mconnect, const std::string& strPUID, std::string& strStudyID,
                           std::string& strAccn, std::string& strOrg) {
    strStudyID.clear();
    strAccn.clear();
    strOrg.clear();
    const std::string strQuery = "SELECT s.ID, s.AccessionNum, s.org FROM study_puid sp JOIN study s ON s.ID = sp.studyID"
                                 " WHERE sp.puid = '" + fSqlEscape(mconnect, strPUID) + "' ORDER BY s.ID DESC LIMIT 1;";
    if(mysql_query(mconnect, strQuery.c_str()) != 0) {
        fWriteLog("SEND  SQL Error: " + std::string(mysql_error(mconnect)) + " strQuery = " + strQuery + ".", "/var/log/primal/primal.log");
        return false;
    }
    MYSQL_RES* res = mysql_store_result(mconnect);
    MYSQL_ROW row = res ? mysql_fetch_row(res) : NULL;
    if(row) {
        strStudyID = fRowStr(row, 0);
        strAccn = fRowStr(row, 1);
        strOrg = fRowStr(row, 2);
    }
    if(res) {
        mysql_free_result(res);
    }
    return !strStudyID.empty();
}

//A destination, as a send needs it (conf_send).
struct SendTarget {
    std::string strType;      //send_type: 1 DICOM, 2 SCP, 3 FTP (neither done yet), 4 Archive.
    std::string strAET, strAEC, strHIP, strPort;
    std::string strArcDir;    //send_arc_dir, for an Archive.
    std::string strEncrypt;   //send_encrypt ("Encrypt on store?"): 2 No; 1 Yes, and 0 (never set) counts as Yes.
};
static SendTarget fSendTarget(std::map<std::string, std::string>& mapSend) {
    SendTarget dest;
    dest.strType = mapSend["send_type"];
    dest.strAET = mapSend["send_aet"];
    dest.strAEC = mapSend["send_aec"];
    dest.strHIP = mapSend["send_hip"];
    dest.strPort = mapSend["send_port"];
    dest.strArcDir = mapSend["send_arc_dir"];
    dest.strEncrypt = mapSend["send_encrypt"];
    return dest;
}

//Send the study in strLocation to a destination, by its type.  Both send paths (the regular one and the
//HL7/manual resend one) use this, so a destination behaves the same whichever queued the send.
//  - DICOM (1): any file_crypto-encrypted files in the study (by their header) are decrypted for the send,
//    and the plaintext is removed afterwards; plaintext files are sent as they are.
//  - Archive (4): a copy goes to <send_arc_dir>/<the study folder's name>, encrypted (<file>.enc) unless
//    the destination's "Encrypt on store?" is No, when the files are copied as they are.  Files a Drop
//    rule took out (.dropped) aren't archived.  The study itself is left as it is for the move to sent_dir.
//Everything fails closed: nothing plaintext is archived when encrypting was asked for, and nothing is
//sent when an encrypted file can't be decrypted.  Returns "" when it worked, otherwise why not.
//bWait is set (with the reason returned) when it didn't because a disk it would write to is at the stop level
//(fDiskRoom): the caller leaves the send to wait, without using up a retry.
static std::string fSendStudy(MYSQL* mconnect, const std::string& strPUID, const std::string& strAccn, const std::string& strLocation,
                              const SendTarget& dest, bool& bWait) {
    std::string strFailWhy;
    bWait = false;
    {
        //What it writes: an archive copy (and .enc files next to the study), or decrypted files next to the study.
        std::string strWhy;
        const bool bRoom = fDiskRoom(strLocation, "", &strWhy, "sending " + strPUID)
                           && (dest.strType != "4" || dest.strArcDir.empty() || fDiskRoom(dest.strArcDir, "", &strWhy, "archiving " + strPUID));
        if(!bRoom) {
            bWait = true;
            return strWhy;
        }
    }
    if(dest.strType == "1") {
        std::vector<fs::path> vecEnc;
        for(const auto& entry : fs::directory_iterator(strLocation)) {
            if(entry.is_regular_file() && isFileCryptoContainer(entry.path().string())) {
                vecEnc.push_back(entry.path());
            }
        }
        std::vector<fs::path> vecTempDec;
        bool bSendOk = true;
        if(!vecEnc.empty()) {
            try {
                MasterKeySession mkSession(fMasterKeyConfig(mconnect));
                for(const auto& enc : vecEnc) {
                    vecTempDec.push_back(fs::path(mkSession.decryptFile(enc.string())));   //Strips .enc.
                    fWriteLog(strPUID + " SEND  Decrypted " + enc.filename().string() + " for sending.", "/var/log/primal/primal.log");
                }
            } catch(const std::exception& e) {
                bSendOk = false;
                fWriteLog(strPUID + " SEND  ERROR: decrypt-before-send failed: " + std::string(e.what()), "/var/log/primal/primal.log");
            }
        }
        if(bSendOk) {
            const std::string strLogMessage = strPUID + " SEND  Sending " + strAccn + " to " + dest.strHIP + " at location " + strLocation + ".";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
            fWriteLog(strLogMessage, "/var/log/primal/prim_server_out.log");
            fDcmSend(dest.strAET, dest.strAEC, dest.strHIP, dest.strPort, strLocation, strFailWhy);
        } else {
            fWriteLog(strPUID + " SEND  ERROR: send aborted; could not decrypt all files (fail closed).", "/var/log/primal/primal.log");
            strFailWhy = "could not decrypt all files";
        }
        for(const auto& p : vecTempDec) {
            std::error_code ec;
            fs::remove(p, ec);
        }
    } else if(dest.strType == "2") {
        //Not sent, so not marked sent: it stays failed until the type is changed.
        fWriteLog(strPUID + " SEND  Send type 2 (SCP) is not implemented yet.", "/var/log/primal/primal.log");
        strFailWhy = "send type 2 (SCP) is not implemented";
    } else if(dest.strType == "3") {
        fWriteLog(strPUID + " SEND  Send type 3 (FTP) is not implemented yet.", "/var/log/primal/primal.log");
        strFailWhy = "send type 3 (FTP) is not implemented";
    } else if(dest.strType != "4") {
        strFailWhy = "unknown send type '" + dest.strType + "' (1 is DICOM, 4 is archive)";
    } else if(dest.strArcDir.empty()) {
        strFailWhy = "the Archive destination has no archive folder (send_arc_dir)";
    } else if(dest.strEncrypt == "2") {
        //Archive, not encrypted: the files as they are.
        const fs::path archivePath = fs::path(dest.strArcDir) / fs::path(strLocation).filename();
        fWriteLog(strPUID + " SEND  Archiving " + strAccn + " (not encrypted: the destination's Encrypt on store is No) to " + archivePath.string() + ".",
                  "/var/log/primal/primal.log");
        try {
            fs::create_directory(archivePath);   //Only this: a missing archive folder isn't made.
            long lngFiles = 0;
            for(const auto& entry : fs::directory_iterator(strLocation)) {
                if(!entry.is_regular_file() || entry.path().extension() == ".dropped") {
                    continue;
                }
                fs::copy_file(entry.path(), archivePath / entry.path().filename(), fs::copy_options::overwrite_existing);
                lngFiles++;
            }
            fWriteLog(strPUID + " SEND  Archived " + std::to_string(lngFiles) + " file(s) to " + archivePath.string() + ".", "/var/log/primal/primal.log");
        } catch(const std::exception& e) {
            strFailWhy = "archive copy failed: " + std::string(e.what());
            fWriteLog(strPUID + " SEND  ERROR: " + strFailWhy, "/var/log/primal/primal.log");
        }
    } else {
        //Archive, encrypted: each file to <file>.enc next to it, then those copied to the archive and removed.
        fWriteLog(strPUID + " SEND  Archiving " + strAccn + " (encrypting with file_crypto) to " + dest.strArcDir + ".", "/var/log/primal/primal.log");
        std::vector<fs::path> vecEnc;
        try {
            MasterKeySession mkSession(fMasterKeyConfig(mconnect));   //Fails closed on any problem with the key.
            bool bAllEnc = true;
            for(const auto& entry : fs::directory_iterator(strLocation)) {
                if(!entry.is_regular_file() || entry.path().extension() == ".enc" || entry.path().extension() == ".dropped") {
                    continue;
                }
                try {
                    vecEnc.push_back(fs::path(mkSession.encryptFile(entry.path().string())));
                } catch(const std::exception& e) {
                    bAllEnc = false;
                    fWriteLog(strPUID + " SEND  ERROR: file_crypto encryption failed for " + entry.path().filename().string() + ": " + e.what(),
                              "/var/log/primal/primal.log");
                    break;
                }
            }
            if(bAllEnc) {
                const fs::path archivePath = fs::path(dest.strArcDir) / fs::path(strLocation).filename();
                fs::create_directory(archivePath);   //Only this: a missing archive folder isn't made.
                for(const auto& encFile : vecEnc) {
                    fs::copy_file(encFile, archivePath / encFile.filename(), fs::copy_options::overwrite_existing);
                }
                fWriteLog(strPUID + " SEND  Archived " + std::to_string(vecEnc.size()) + " encrypted file(s) to " + archivePath.string() + ".",
                          "/var/log/primal/primal.log");
            } else {
                fWriteLog(strPUID + " SEND  ERROR: archive aborted; nothing copied (fail closed).", "/var/log/primal/primal.log");
                strFailWhy = "archive aborted; not every file could be encrypted";
            }
        } catch(const std::exception& e) {
            //The key can't be read (TLS, the key server, no key), or the copy failed.  Fail closed.
            fWriteLog(strPUID + " SEND  ERROR: archive encryption aborted: " + std::string(e.what()), "/var/log/primal/primal.log");
            strFailWhy = "archive encryption aborted: " + std::string(e.what());
        }
        for(const auto& encFile : vecEnc) {
            std::error_code ec;
            fs::remove(encFile, ec);
        }
    }
    return strFailWhy;
}

void fSend() {
    std::string strRecNum, strAET, strFileExt, strHostName, strDateTime, strFullPath, strCmd, strSendType, strPrimalID, strReturn, strDate;
    std::string strLogMessage, strCMD, strID, strPUID, strServerName, strDestNum, strDest, strOrg, strStartSend, strEndSend, strImages, strError, strRetry, strComplete, strSendEncrypt, strSendCompress, strSendTimeout;
    std::string strQuery, strQuery2, strQuery3, strQuery4, strLocation, strSendPort, strSendHIP, strSendAEC, strSendAET, strStatus, strFKey, strFIV;
    std::string strSendOrder, strSendPass, strSendRetry, strSendCompression, strSendTimeOut, strSendOrg, strSendName, strRecId, strSendArcDir;
    SendTarget sendTarget;   //The destination of the send being done (fSendStudy).
    std::string strSendActive, strSendUser, strMPID, strAccn, strQuery5, strMPAccn, strNewAccn, strTime, strStudyID, strFileName, strFileName2;

    int intNumRows, intStartSec, intNowSec, intDateCheck, intLC, intSend=0;

    MYSQL *mconnect;
    MYSQL *mconnect2;
    ReadDBConfFile();

    /*
    strLogMessage="mainDB.DBTYPE = " + mainDB.DBTYPE;
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    strLogMessage="mainDB.DBNAME = " + mainDB.DBNAME;
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    strLogMessage="mainDB.DBUSER = " + mainDB.DBUSER;
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    strLogMessage="mainDB.DBHOST = " + mainDB.DBHOST;
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    strLogMessage="mainDB.intDBPORT = " + std::to_string(mainDB.intDBPORT);
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    */

    MYSQL_ROW row;
    MYSQL_ROW row2;
    MYSQL_ROW row3;
    MYSQL_ROW row5;

    MYSQL_RES *result;
    MYSQL_RES *result2;
    MYSQL_RES *result3;
    MYSQL_RES *result5;

    strLogMessage="Starting the send thread.";
    fWriteLog(strLogMessage, "/var/log/primal/primal.log");

    //The main database: without it nothing can be sent, so keep trying (every 10 seconds) until it's
    //reachable or prim_server is stopping.  connectMainDB logs each failure.
    while(!(mconnect = connectMainDB("", "SEND"))) {
        for(int intWait = 0; intWait < 10 && !do_shutdown; intWait++) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
        if(do_shutdown) {
            mysql_thread_end();
            return;
        }
    }
    //The HL7 database (mirth_primal) is optional.  Without it the HL7 branch still sends manual resends
    //(complete=6) and studies waiting more than 5 days, but can't match HL7 messages.  Checked again
    //every 100 passes, so it is picked up if Mirth is installed later.
    mconnect2 = fConnectMirth(mconnect, true);

    strRecNum = "1";

    intLC=1;
    while (1) {
        if(fDiskStopped(nullptr, "sending")) {   //A disk at the stop level (fDiskWatch): sends wait, retries untouched.
            if(do_shutdown) {
                mysql_thread_end();
                return;
            }
            std::this_thread::sleep_for(std::chrono::seconds(3));
            continue;
        }
        //HL7 branch
        //Only this server's send rows: the study's files are on the server that received it.
        strQuery = "SELECT send.id, send.puid, send.servername, send.tdestnum, send.tdest, send.tstartsend, send.complete, send.slocation FROM send WHERE send.complete > 4 AND send.servername = '" + fSqlEscape(mconnect, fServerName()) + "'" + strSendRetryWait + ";";
        mysql_query(mconnect, strQuery.c_str());
        if(*mysql_error(mconnect)) {
            strLogMessage="SEND  SQL Error: ";
            strLogMessage+=mysql_error(mconnect);
            strLogMessage+="strQuery = " + strQuery + ".";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        }
        result = mysql_store_result(mconnect);
        if(result) {
            intNumRows = mysql_num_rows(result);
            if(intNumRows > 0) {
                while ((row = mysql_fetch_row(result))) {
                    strID = row[0];
                    strPUID = row[1];
                    strServerName = row[2];
                    strDestNum = row[3];
                    strDest = row[4];
                    strStartSend = row[5];
                    strComplete = row[6];
                    const std::string strSLocation = fRowStr(row, 7);
                    fSendStudyInfo(mconnect, strPUID, strStudyID, strAccn, strOrg);
                    if(strAccn.size() > 3) {
                        strNewAccn = strAccn.substr(0, strAccn.size()-3);
                    }
                    strCMD = "date +\%s -d \"" + strStartSend + "\"";
                    strDate = exec(strCMD.c_str());
                    //Without the newline date prints (the old test was the wrong way round, and stoi("") throws).
                    strDate.erase(std::remove_if(strDate.begin(), strDate.end(), ::isspace), strDate.end());
                    intDateCheck = !strDate.empty() && std::all_of(strDate.begin(), strDate.end(), ::isdigit);
                    if (intDateCheck == 1) {
                        intStartSec = stoi(strDate.c_str());
                    } else {
                        strLogMessage = strPUID + " SEND  WARN: Unable to determine start time.  Skipping...";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        continue;
                    }
                    //intStartSec = stoi(exec(strCMD.c_str()));
                    strCMD = "date +\%s";
                    intNowSec = stoi(exec(strCMD.c_str()));
                    strTime = fSecToTime(intNowSec - intStartSec);
                    if(intLC == 100) {
                        //Limit log message to every 5 minutes or whatever 100 loops adds up to.
                        strLogMessage = strPUID + " SEND  Found " + strAccn + " truncated to " + strNewAccn + ", has been waiting to send for " + strTime + ".";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    }
                    //Each send row is decided on its own.
                    intSend = 0;
                    strMPID.clear();
                    //Look for its HL7 message, when the HL7 database is available.
                    result5 = NULL;
                    if(mconnect2) {
                        strQuery5="SELECT * FROM rec WHERE accn = '" + fSqlEscape(mconnect2, strNewAccn) + "' AND send_status=0 ORDER BY rec_date DESC;";
                        mysql_query(mconnect2, strQuery5.c_str());
                        if(*mysql_error(mconnect2)) {
                            strLogMessage="SEND  SQL Error: ";
                            strLogMessage+=mysql_error(mconnect2);
                            strLogMessage+="strQuery5 = " + strQuery5 + ".";
                            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        }
                        result5 = mysql_store_result(mconnect2);
                    }
                    {
                        intNumRows = result5 ? mysql_num_rows(result5) : 0;
                        if(intNumRows > 0) {
                            while ((row5 = mysql_fetch_row(result5))) {
                                //We have an unsent match in primal and mirth_primal.  Let's send it.
                                strMPID = row5[0];
                                strMPAccn = row5[2];
                                strLogMessage = strPUID + " SEND  Found " + strMPAccn + " HL7 message.  Sending...";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                intSend=1;
                            }
                        } else {
                            //Need to see if it's older than 3 days.
                            //strCMD = "date +\%s -d \"" + strStartSend + "\"";
                            //intStartSec = stoi(exec(strCMD.c_str()));
                            //strCMD = "date +\%s";
                            //intNowSec = stoi(exec(strCMD.c_str()));
                            if ((intNowSec - intStartSec) > 432000) {
                                strLogMessage = strPUID + " SEND  " + strAccn + " has been waiting to send for more than 5 days.  Let's send";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                intSend = 2;
                            }
                            if (strComplete == "6") {
                                strLogMessage = strPUID + " SEND  " + strAccn + " has been manually queued to send.  Let's send";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                intSend = 3;
                            }
                        }
                        if(result5) {
                            mysql_free_result(result5);
                            result5 = NULL;
                        }
                        if(intSend > 0) {
                            strQuery2="SELECT * FROM conf_send WHERE conf_send_id = " + strDestNum + " limit 1;";
                            mysql_query(mconnect, strQuery2.c_str());
                            if(*mysql_error(mconnect)) {
                                strLogMessage="SEND  SQL Error: ";
                                strLogMessage+=mysql_error(mconnect);
                                strLogMessage+="strQuery2 = " + strQuery2 + ".";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                            }
                            result2 = mysql_store_result(mconnect);
                            if(result2) {
                                intNumRows = mysql_num_rows(result2);
                                if(intNumRows > 0) {
                                    while ((row2 = mysql_fetch_row(result2))) {
                                        //By column name: conf_send's column order differs between databases.
                                        std::map<std::string, std::string> mapSend = fRowMap(result2, row2);
                                        strRecId = mapSend["conf_rec_id"];
                                        strSendName = mapSend["send_name"];
                                        strSendOrg = mapSend["send_org"];
                                        strSendAET = mapSend["send_aet"];
                                        strSendAEC = mapSend["send_aec"];
                                        strSendHIP = mapSend["send_hip"];
                                        strSendType = mapSend["send_type"];
                                        strSendPort = mapSend["send_port"];
                                        strSendTimeOut = mapSend["send_time_out"];
                                        strSendCompression = mapSend["send_comp_level"];
                                        strSendRetry = mapSend["send_retry"];
                                        strSendUser = mapSend["send_username"];
                                        strSendPass = mapSend["send_password"];
                                        strSendOrder = mapSend["send_order"];
                                        strSendActive = mapSend["active"];
                                        sendTarget = fSendTarget(mapSend);
                                    }
                                    mysql_free_result(result2);
                                } else {
                                    //Its destination was deleted (Setup): it can never go, so it fails now instead of being looked at every pass.
                                    mysql_free_result(result2);
                                    fSendFailed(mconnect, strID, strPUID, strAccn, strDest, "1", "its destination (number " + strDestNum + ", " + strDest + ") no longer exists");
                                    continue;
                                }
                            } else {
                                strLogMessage = strPUID + " SEND  " + strAccn + " No results found for destination query.  Not sending.";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                continue;                               
                            }
                            if(strSendActive == "0") {
                                //Waits until the destination is made active again; logged once while it waits.
                                fDiskWaitLog("inactive:" + strID, strPUID + " SEND  " + strAccn + " " + strSendName + " is not active.  The send waits until it is made active again.");
                                continue;
                            }
                            fDiskWaitOver("inactive:" + strID);
                            //Logged once it is going: one held for the HL7 final or waiting for an inactive destination is looked at every pass.
                            fWriteLog(strPUID + " SEND  Processing send for " + strAccn + " to " + strSendName + " (AET " + strSendAET + ").", "/var/log/primal/primal.log");
                            if(strRecId.empty()) {
                                fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, "1", "the destination " + strSendName + " has no receiver");
                                continue;
                            }
                            strQuery3 = "SELECT DISTINCT ilocation FROM image WHERE puid = '" + strPUID + "';";
                            mysql_query(mconnect, strQuery3.c_str());
                            if(*mysql_error(mconnect)) {
                                strLogMessage="SEND  SQL Error: ";
                                strLogMessage+=mysql_error(mconnect);
                                strLogMessage+="strQuery3 = " + strQuery3 + ".";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                            }
                            result3 = mysql_store_result(mconnect);
                            if(result3) {
                                intNumRows = mysql_num_rows(result3);
                                //The image rows only give the last place to look for the study; one without any
                                //(or whose rows were removed) is still sent from its folder when that is found.
                                {
                                    strLocation.clear();
                                    while ((row3 = mysql_fetch_row(result3))) {
                                        strLocation = fRowStr(row3, 0);   //NULL once retention has removed the study.
                                    }
                                    mysql_free_result(result3);
                                    //This destination's own folder (its copy, if processing made one) when the send row has it;
                                    //resends and older rows without one use the destination's copy in out_dir
                                    //(<PUID>.<dest>, where a script rule puts
                                    //what it makes) or <PUID>, as the regular branch does, and otherwise the
                                    //study's image location.
                                    if(!strSLocation.empty() && fs::is_directory(strSLocation)) {
                                        strLocation = strSLocation;
                                    } else {
                                        const std::string strDir = fSendDir(mconnect, strPUID, strDestNum);
                                        if(!strDir.empty()) {
                                            strLocation = strDir;
                                        }
                                    }
                                    //Gone from this server (retention removed it) but archived: bring it back from
                                    //the encrypted archive copy and send that.
                                    if(strLocation.empty() || !fs::is_directory(strLocation)) {
                                        std::string strRestored, strRestoreWhy;
                                        bool bDiskWait = false;
                                        if(fRestoreStudy(mconnect, strPUID, "SEND ", strRestored, strRestoreWhy, &bDiskWait)) {
                                            strLocation = strRestored;
                                            fWriteLog(strPUID + " SEND  Sending the copy restored from the archive, " + strLocation + ".", "/var/log/primal/primal.log");
                                        } else {
                                            if(bDiskWait) {
                                                //No room to restore it: waits, without using up a retry.
                                                fDiskWaitLog("send:" + strID, strPUID + " SEND  " + strAccn + " to " + strSendName + " waits: " + strRestoreWhy + ".");
                                                continue;
                                            }
                                            fWriteLog(strPUID + " SEND  " + strAccn + " The study's files aren't on this server, and it wasn't restored from the archive: "
                                                      + strRestoreWhy + ".", "/var/log/primal/primal.log");
                                            fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, strSendRetry, "study files not found: " + strRestoreWhy);
                                            continue;
                                        }
                                    }
                                    if(strcmp(strOrg.c_str(), strSendOrg.c_str()) != 0) {
                                        //Never sent there: failed (not left queued for good), so the study moves on.
                                        strLogMessage = strPUID + " SEND  " + strAccn + " is not for this organization.  Not sending.";
                                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                        fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, strSendRetry,
                                                    "the study's organization (" + strOrg + ") is not the destination's (" + strSendOrg + ")");
                                        continue;
                                    } else {
                                        //Sent by the destination's type, as the regular path does (fSendStudy).
                                        bool bWait = false;
                                        const std::string strWhy = fSendStudy(mconnect, strPUID, strAccn, strLocation, sendTarget, bWait);
                                        if(bWait) {
                                            fDiskWaitLog("send:" + strID, strPUID + " SEND  " + strAccn + " to " + strSendName + " waits: " + strWhy + ".");
                                            continue;
                                        }
                                        fDiskWaitOver("send:" + strID);
                                        if(!strWhy.empty()) {
                                            //Not sent: the HL7 message stays unsent and the study stays where it is,
                                            //so the next attempt finds both again.
                                            fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, strSendRetry, strWhy);
                                            continue;
                                        }
                                        strLogMessage = strPUID + " SEND  Finished sending " + strAccn + " to " + strSendHIP + ".";
                                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                        fSetStatus(mconnect, strPUID, 's');
                                        strQuery4 = "UPDATE send SET complete = 1, serror = 0, tendsend = NOW() WHERE id = '" + strID + "';";
                                        mysql_query(mconnect, strQuery4.c_str());
                                        if(*mysql_error(mconnect)) {
                                            strLogMessage="SEND  SQL Error: ";
                                            strLogMessage+=mysql_error(mconnect);
                                            strLogMessage+="strQuery3 = " + strQuery4 + ".";
                                            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                        }
                                        strQuery4 = "DELETE FROM send WHERE puid = \"" + strPUID + "\" AND tdest = \"0\" limit 1;";
                                        mysql_query(mconnect, strQuery4.c_str());
                                        if(*mysql_error(mconnect)) {
                                            strLogMessage="SEND  SQL Error: ";
                                            strLogMessage+=mysql_error(mconnect);
                                            strLogMessage+="strQuery3 = " + strQuery4 + ".";
                                            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                        }
                                        //fWriteLog(strQuery4, "/var/log/primal/primal.log");
                                        //Mark the HL7 message sent, when this send came from one.
                                        if(mconnect2 && intSend == 1 && !strMPID.empty()) {
                                            strQuery4 = "UPDATE rec SET send_status = 1 WHERE id = '" + fSqlEscape(mconnect2, strMPID) + "';";
                                            mysql_query(mconnect2, strQuery4.c_str());
                                            if(*mysql_error(mconnect2)) {
                                                strLogMessage="SEND  SQL Error: ";
                                                strLogMessage+=mysql_error(mconnect2);
                                                strLogMessage+="strQuery4 = " + strQuery4 + ".";
                                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                            }
                                        }
                                        //Move the study to the receiver's sent_dir once nothing else is waiting to
                                        //send it (the same step the regular branch uses; it also updates the
                                        //image and send locations).
                                        fMoveStudyToSent(mconnect, strPUID, fServerName());
                                    }
                                }
                            } else {
                                //The image query failed (logged above): a failed attempt, retried like any other.
                                strLogMessage = strPUID + " SEND  " + strAccn + " No results found for image query.  Not sending.";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                                fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, strSendRetry, "the study's images could not be looked up");
                                continue;
                            }
                        }
                    }

                    if(intSend > 0) {
                        fWriteLog(strPUID + " SEND  Send processing complete.", "/var/log/primal/primal.log");
                    }
                }
            }
            mysql_free_result(result);
            result = NULL;
        }
        //Regular branch
        //Only this server's send rows: the study's files are on the server that received it.
        strQuery = "SELECT id, puid, servername, tdestnum, tdest, tstartsend, complete, slocation FROM send WHERE complete = 0 AND servername = '" + fSqlEscape(mconnect, fServerName()) + "'" + strSendRetryWait + ";";
        mysql_query(mconnect, strQuery.c_str());
        if(*mysql_error(mconnect)) {
            strLogMessage="SEND  SQL Error: ";
            strLogMessage+=mysql_error(mconnect);
            strLogMessage+="strQuery = " + strQuery + ".";
            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
        }
        result = mysql_store_result(mconnect);
        if(result) {
            intNumRows = mysql_num_rows(result);
            if(intNumRows > 0) {
                while ((row = mysql_fetch_row(result))) {
                    strID = row[0];
                    strPUID = row[1];
                    strServerName = row[2];
                    strDestNum = row[3];
                    strDest = row[4];
                    strStartSend = row[5];
                    strComplete = row[6];
                    fSendStudyInfo(mconnect, strPUID, strStudyID, strAccn, strOrg);

                    if(strAccn.size() > 3) {
                        strNewAccn = strAccn.substr(0, strAccn.size()-3);
                    }
                    strCMD = "date +\%s -d \"" + strStartSend + "\"";
                    strQuery2="SELECT * FROM conf_send WHERE conf_send_id = " + strDestNum + " limit 1;";
                    mysql_query(mconnect, strQuery2.c_str());
                    if(*mysql_error(mconnect)) {
                        strLogMessage="SEND  SQL Error: ";
                        strLogMessage+=mysql_error(mconnect);
                        strLogMessage+="strQuery2 = " + strQuery2 + ".";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                    }
                    result2 = mysql_store_result(mconnect);
                    if(result2) {
                        intNumRows = mysql_num_rows(result2);
                        if(intNumRows > 0) {
                            while ((row2 = mysql_fetch_row(result2))) {
                                //By column name: conf_send's column order differs between databases
                                //(older ones have no send_arc_dir).
                                std::map<std::string, std::string> mapSend = fRowMap(result2, row2);
                                strRecId = mapSend["conf_rec_id"];
                                strSendName = mapSend["send_name"];
                                strSendOrg = mapSend["send_org"];
                                strSendAET = mapSend["send_aet"];
                                strSendAEC = mapSend["send_aec"];
                                strSendHIP = mapSend["send_hip"];
                                strSendType = mapSend["send_type"];
                                strSendArcDir = mapSend["send_arc_dir"];
                                strSendPort = mapSend["send_port"];
                                strSendTimeOut = mapSend["send_time_out"];
                                strSendCompression = mapSend["send_comp_level"];
                                strSendRetry = mapSend["send_retry"];
                                strSendUser = mapSend["send_username"];
                                strSendPass = mapSend["send_password"];
                                strSendOrder = mapSend["send_order"];
                                strSendEncrypt = mapSend["send_encrypt"];
                                sendTarget = fSendTarget(mapSend);
                                strSendActive = mapSend["active"];
                            }
                            mysql_free_result(result2);
                        } else {
                            //Its destination was deleted (Setup): it can never go, so it fails now instead of being looked at every pass.
                            mysql_free_result(result2);
                            fSendFailed(mconnect, strID, strPUID, strAccn, strDest, "1", "its destination (number " + strDestNum + ", " + strDest + ") no longer exists");
                            continue;
                        }
                    } else {
                        strLogMessage = strPUID + " SEND  " + strAccn + " No results found for destination query.  Not sending.";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        continue;                               
                    }
                    if(strSendActive == "0") {
                        //Waits until the destination is made active again; logged once while it waits.
                        fDiskWaitLog("inactive:" + strID, strPUID + " SEND  " + strAccn + " " + strSendName + " is not active.  The send waits until it is made active again.");
                        continue;
                    }
                    fDiskWaitOver("inactive:" + strID);
                    //Logged once it is going: one waiting for an inactive destination is looked at every pass.
                    fWriteLog(strPUID + " SEND  Processing send for " + strAccn + " to " + strSendName + " (AET " + strSendAET + ").", "/var/log/primal/primal.log");
                    if(strRecId.empty()) {
                        fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, "1", "the destination " + strSendName + " has no receiver");
                        continue;
                    }
                    //Send from the folder recorded for this destination (send.slocation).  Rows without
                    //one (queued before slocation existed, or by resend.php) use the study's folder in
                    //out_dir: the copy processing made for this destination (<PUID>.<dest>) if there
                    //is one, otherwise <PUID>.
                    {
                        const std::string strSLocation = fRowStr(row, 7);
                        if(!strSLocation.empty() && fs::is_directory(strSLocation)) {
                            strLocation = strSLocation;
                        } else {
                            if(!strSLocation.empty()) {
                                fWriteLog(strPUID + " SEND  slocation " + strSLocation + " does not exist; looking for the study in out_dir.", "/var/log/primal/primal.log");
                            }
                            strLocation = fSendDir(mconnect, strPUID, strDestNum);
                        }
                        //Gone from this server (retention removed it) but archived: bring it back from the
                        //encrypted archive copy and send that.
                        if(strLocation.empty()) {
                            std::string strRestored, strRestoreWhy;
                            bool bDiskWait = false;
                            if(fRestoreStudy(mconnect, strPUID, "SEND ", strRestored, strRestoreWhy, &bDiskWait)) {
                                strLocation = strRestored;
                                fWriteLog(strPUID + " SEND  Sending the copy restored from the archive, " + strLocation + ".", "/var/log/primal/primal.log");
                            } else {
                                if(bDiskWait) {
                                    //No room to restore it: waits, without using up a retry.
                                    fDiskWaitLog("send:" + strID, strPUID + " SEND  " + strAccn + " to " + strSendName + " waits: " + strRestoreWhy + ".");
                                    continue;
                                }
                                fWriteLog(strPUID + " SEND  Not restored from the archive: " + strRestoreWhy + ".", "/var/log/primal/primal.log");
                            }
                        }
                    }
                    if(!strLocation.empty()) {
                        {
                            //Why the send failed; empty when it worked.
                            bool bWait = false;
                            std::string strFailWhy = fSendStudy(mconnect, strPUID, strAccn, strLocation, sendTarget, bWait);
                            if(bWait) {
                                fDiskWaitLog("send:" + strID, strPUID + " SEND  " + strAccn + " to " + strSendName + " waits: " + strFailWhy + ".");
                                continue;
                            }
                            fDiskWaitOver("send:" + strID);
                            if(!strFailWhy.empty()) {
                                //Not sent: tried again later, and the study stays where it is until the last retry fails
                                //(fSendFailed then moves it on: to sent_dir if another destination got it, else error_dir).
                                fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, strSendRetry, strFailWhy);
                                continue;
                            }
                            strLogMessage = strPUID + " SEND  Finished sending " + strAccn + " to " + strSendHIP + ".";
                            fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                            fSetStatus(mconnect, strPUID, 's');
                            strQuery4 = "UPDATE send SET complete = 1, serror = 0, tendsend = NOW() WHERE id = '" + strID + "';";
                            mysql_query(mconnect, strQuery4.c_str());
                            if(*mysql_error(mconnect)) {
                                strLogMessage="SEND  SQL Error: ";
                                strLogMessage+=mysql_error(mconnect);
                                strLogMessage+="strQuery3 = " + strQuery4 + ".";
                                fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                            }
                            //Move the study (and any per-destination copies) to sent_dir, but only
                            //once every destination's send for it has finished.
                            fMoveStudyToSent(mconnect, strPUID, strServerName);
                        }
                    } else {
                        strLogMessage = strPUID + " SEND  " + strAccn + " Study folder not found (see above).  Not sending.";
                        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                        fSendFailed(mconnect, strID, strPUID, strAccn, strSendName, strSendRetry, "study folder not found");
                        continue;
                    }
                    strLogMessage = strPUID + " SEND  Send processing complete.";
                    fWriteLog(strLogMessage, "/var/log/primal/primal.log");
                }
            }
        }
        mysql_free_result(result);
        if(do_shutdown) {
            //main() ends the MySQL library once every thread has stopped.
            mysql_close(mconnect2);
            mysql_close(mconnect);
            mysql_thread_end();
            return;
        }
        intSend=0;
        if(intLC == 100 && !mconnect2) {
            //Every 100 passes (about 5 minutes): has the HL7 database appeared?
            mconnect2 = fConnectMirth(mconnect, false);
        }
        std::this_thread::sleep_for (std::chrono::seconds(3));
        if(intLC > 99) {
            intLC=1;
        } else {
            intLC++;
        }
    }

    mysql_thread_end();
    return;
}

//Retention: how often the retention thread looks at this server's sent folders, in seconds.
#ifndef PRIM_AGE_INTERVAL
#define PRIM_AGE_INTERVAL 300
#endif

//A folder name a study of receiver strRecID has in sent_dir: its PUID (<rec>_<YYYYMMDD>_<9 digits>) or a
//destination's copy of it (<PUID>.<dest>).  Anything else in the folder is never touched.
static bool fIsStudyFolder(const std::string& strName, const std::string& strRecID, std::string& strPUID) {
    const std::string strPrefix = strRecID + "_";
    if(strName.compare(0, strPrefix.size(), strPrefix) != 0) {
        return false;
    }
    size_t pos = strPrefix.size();
    auto digits = [&](size_t n) {
        for(size_t i = 0; i < n; i++, pos++) {
            if(pos >= strName.size() || !isdigit(static_cast<unsigned char>(strName[pos]))) {
                return false;
            }
        }
        return true;
    };
    if(!digits(8) || pos >= strName.size() || strName[pos++] != '_' || !digits(9)) {
        return false;
    }
    strPUID = strName.substr(0, pos);
    if(pos == strName.size()) {
        return true;
    }
    if(strName[pos++] != '.' || pos == strName.size()) {
        return false;
    }
    while(pos < strName.size()) {
        if(!isdigit(static_cast<unsigned char>(strName[pos++]))) {
            return false;
        }
    }
    return true;
}

//A folder path without trailing slashes or "." and ".." parts, for comparing receiver folders.
//What the retention routine needs of a receiver.
struct AgeRec {
    std::string strName, strKeep, strSent;
    std::set<std::string> setOther;     //Its receive, processing, outbound, hold and error folders.
};

//One retention pass over the studies whose files are on this server: those receive.status doesn't say are gone.
//Where each one's files are is its image rows' location, so nothing is looked for on the disk itself.
//  - A study whose folder isn't there any more is marked missing (m).
//  - A sent study is removed once its folder has been there as long as its receiver's ret_period, in minutes (-1
//    keeps it for good, 0 removes it at the next pass).  Its age is the time since the folder was moved there (its
//    status-change time).  A deleted receiver's studies go by the !Global! receiver's ret_period.
//  - Early pruning: while its disk is disk_prune_pct full or more, the oldest of the rest go too.
//Never removed: a study with a send waiting, one never sent (unless it is in a sent folder: it had no sends), one in
//its receiver's other folders, and anything in an Archive destination's folder.  The database rows stay, the
//location too: status x (or a: there is an archive copy) says the files are gone.
static void fAgePass(MYSQL* mconnect) {
    const std::string strServer = fSqlEscape(mconnect, fServerName());
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT conf_rec_id, conf_name, ret_period, sent_dir, rec_dir, proc_dir, out_dir, hold_dir, error_dir FROM conf_rec;", vecRows)) {
        return;
    }
    std::map<std::string, AgeRec> mapRecs;
    std::set<std::string> setSent, setOther, setArc;
    std::string strGlobalKeep;
    bool bGlobal = false;
    for(const auto& row : vecRows) {
        AgeRec rec;
        rec.strName = row[1];
        rec.strKeep = row[2];
        rec.strSent = fNormDir(row[3]);
        for(size_t i = 4; i <= 8; i++) {
            if(!row[i].empty()) {
                rec.setOther.insert(fNormDir(row[i]));
            }
        }
        if(row[1] == "!Global!") {
            strGlobalKeep = row[2];
            bGlobal = true;
        } else {
            setOther.insert(rec.setOther.begin(), rec.setOther.end());
        }
        setSent.insert(rec.strSent);
        mapRecs[row[0]] = rec;
    }
    //Every Archive destination's folder, of any receiver.
    if(!fQueryRows(mconnect, "SELECT DISTINCT send_arc_dir FROM conf_send WHERE send_type = '4';", vecRows)) {
        return;   //Can't tell where the archives are: remove nothing this pass.
    }
    for(const auto& row : vecRows) {
        if(!row[0].empty()) {
            setArc.insert(fNormDir(row[0]));
        }
    }
    const std::string strFrom = "SELECT r.puid, (SELECT i.ilocation FROM image i WHERE i.puid = r.puid AND i.servername = r.servername LIMIT 1), r.status"
                                " FROM receive r WHERE r.servername = '" + strServer + "' AND r.status IN ('r', 'p', 's') AND r.complete = 1"
                                " AND NOT EXISTS (SELECT 1 FROM process p WHERE p.puid = r.puid AND p.servername = r.servername AND p.complete = 0)";
    if(!fQueryRows(mconnect, strFrom + ";", vecRows)) {
        return;
    }

    struct AgeStudy {
        time_t tMoved;
        std::string strPUID, strDir, strKeeper;
        fs::path path;
        long lngKeep;
        bool bSentDir;
    };
    std::vector<AgeStudy> vecStudies;
    std::vector<std::pair<std::string, std::string>> vecGone;   //PRIMAL ID, location.
    for(const auto& row : vecRows) {
        if(do_shutdown) {
            return;
        }
        AgeStudy st;
        st.strPUID = row[0];
        const std::string strRecID = fRecIdFromPUID(st.strPUID);
        st.path = fNormDir(row[1]);
        st.strDir = st.path.parent_path().string();
        std::string strPUID;
        //Only a study's own folder, <folder>/<PRIMAL ID>.
        if(row[1].empty() || row[1][0] != '/' || st.strDir.empty() || st.strDir == "/" || strRecID.empty()
           || !fIsStudyFolder(st.path.filename().string(), strRecID, strPUID) || strPUID != st.strPUID || st.path.filename().string() != strPUID
           || setArc.count(st.strDir)) {
            continue;
        }
        struct stat stInfo;
        if(lstat(st.path.c_str(), &stInfo) != 0) {
            if(errno == ENOENT) {
                vecGone.emplace_back(st.strPUID, row[1]);
            }
            continue;
        }
        if(!S_ISDIR(stInfo.st_mode)) {
            continue;   //A link is never followed.
        }
        st.tMoved = stInfo.st_ctime;
        const auto itRec = mapRecs.find(strRecID);
        const bool bDeleted = (itRec == mapRecs.end());
        std::string strKeep;
        if(bDeleted) {
            if(!bGlobal) {
                fLogOnce("age:noglobal", "AGE  There is no !Global! receiver, so there is no keep time for deleted receivers' studies.  Not removing any.");
                continue;
            }
            strKeep = strGlobalKeep;
            st.strKeeper = "deleted receiver; !Global! keeps studies ";
            st.bSentDir = setSent.count(st.strDir) && !setOther.count(st.strDir);
        } else {
            const AgeRec& rec = itRec->second;
            strKeep = rec.strKeep;
            st.strKeeper = "receiver " + rec.strName + " keeps sent studies ";
            if(rec.setOther.count(st.strDir)) {
                if(st.strDir == rec.strSent) {
                    fLogOnce("age:shared:" + strRecID + ":" + st.strDir, "AGE  Receiver " + rec.strName + " (" + strRecID + "): sent_dir " + st.strDir
                             + " is also one of its receive, processing, outbound, hold or error folders.  Not removing anything for it.");
                }
                continue;
            }
            st.bSentDir = (st.strDir == rec.strSent);
        }
        try {
            size_t pos = 0;
            st.lngKeep = std::stol(strKeep, &pos);
            if(pos != strKeep.size()) {
                throw std::invalid_argument("trailing");
            }
        } catch(const std::exception&) {
            fLogOnce("age:keep:" + (bDeleted ? "!Global!" : strRecID) + ":" + strKeep, "AGE  Receiver " + (bDeleted ? "!Global!" : strRecID) + ": ret_period '" + strKeep
                     + "' is not a whole number of minutes.  Not removing anything for it.");
            continue;
        }
        if(st.lngKeep < 0) {
            continue;   //Keep forever.
        }
        st.strKeeper += std::to_string(st.lngKeep) + " minutes";
        vecStudies.push_back(st);
    }
    std::sort(vecStudies.begin(), vecStudies.end(), [](const AgeStudy& a, const AgeStudy& b) { return a.tMoved < b.tMoved; });   //Oldest first.

    //Per-destination copies (<PRIMAL ID>.<dest>), by folder, listed when first needed.
    std::map<std::string, std::multimap<std::string, fs::path>> mapCopies;
    long lngRemoved = 0;
    //Remove one study's files; false if it was left or couldn't be removed.
    auto removeStudy = [&](const AgeStudy& st, const std::string& strReason) {
        const std::string strWhere = " WHERE puid = '" + fSqlEscape(mconnect, st.strPUID) + "' AND servername = '" + strServer + "'";
        std::vector<std::vector<std::string>> vecCount;
        if(!fQueryRows(mconnect, "SELECT COALESCE(SUM(complete = 0 OR complete > 4), 0), COALESCE(SUM(complete = 1), 0), COUNT(*) FROM send" + strWhere + ";", vecCount)
           || vecCount.empty() || vecCount[0][0] != "0") {
            return false;   //A send waiting (a resend queued from the web page, say).
        }
        if(!st.bSentDir && vecCount[0][1] == "0") {
            return false;   //Never sent.
        }
        std::error_code ec;
        if(!mapCopies.count(st.strDir)) {
            auto& copies = mapCopies[st.strDir];
            for(fs::directory_iterator it(st.strDir, fs::directory_options::skip_permission_denied, ec), end; !ec && it != end; it.increment(ec)) {
                const std::string strEntry = it->path().filename().string();
                std::string strPUID;
                struct stat stInfo;
                if(fIsStudyFolder(strEntry, fRecIdFromPUID(strEntry), strPUID) && strEntry != strPUID && lstat(it->path().c_str(), &stInfo) == 0 && S_ISDIR(stInfo.st_mode)) {
                    copies.emplace(strPUID, it->path());
                }
            }
        }
        std::vector<fs::path> vecPaths;
        const auto range = mapCopies[st.strDir].equal_range(st.strPUID);
        for(auto it = range.first; it != range.second; ++it) {
            vecPaths.push_back(it->second);
        }
        vecPaths.push_back(st.path);
        for(const fs::path& path : vecPaths) {
            fs::remove_all(path, ec);
            if(ec) {
                fWriteLog(st.strPUID + " AGE  Could not remove " + path.string() + ": " + ec.message() + ".", "/var/log/primal/primal.log");
                return false;
            }
            fProcQuery(mconnect, "UPDATE send SET slocation = NULL" + strWhere + " AND REGEXP_REPLACE(slocation, '/+', '/') = '" + fSqlEscape(mconnect, path.string()) + "';");
            fWriteLog(st.strPUID + " AGE  Removed " + path.string() + " (" + strReason + ").", "/var/log/primal/primal.log");
        }
        const std::string strArchived = fScalar(mconnect, "SELECT COUNT(*) FROM send s JOIN conf_send c ON c.conf_send_id = s.tdestnum WHERE s.puid = '"
                                                + fSqlEscape(mconnect, st.strPUID) + "' AND s.complete = 1 AND c.send_type = '4';");
        fSetStatus(mconnect, st.strPUID, (strArchived.empty() || strArchived == "0") ? 'x' : 'a');
        lngRemoved++;
        return true;
    };

    const time_t tNow = time(nullptr);
    std::vector<const AgeStudy*> vecLeft;
    for(const AgeStudy& st : vecStudies) {
        if(do_shutdown) {
            return;
        }
        if((tNow - st.tMoved) / 60 < st.lngKeep || !removeStudy(st, st.strKeeper)) {
            vecLeft.push_back(&st);
        }
    }
    const int intPrune = g_intDiskPrunePct;
    std::set<std::string> setPruning;
    for(const AgeStudy* pStudy : vecLeft) {
        if(do_shutdown || intPrune <= 0) {
            break;
        }
        const DiskInfo info = fDiskInfo(pStudy->strDir);
        if(!info.bOK || info.intPct < intPrune) {
            continue;
        }
        if(setPruning.insert(info.strMount).second) {
            fWriteLog("AGE  " + info.strMount + " is " + std::to_string(info.intPct) + "% full, at or above disk_prune_pct (" + std::to_string(intPrune)
                      + "%): removing the oldest sent studies early.", "/var/log/primal/primal.log");
        }
        removeStudy(*pStudy, "early: " + info.strMount + " was " + std::to_string(info.intPct) + "% full, prune level " + std::to_string(intPrune) + "%");
    }
    if(lngRemoved > 0) {
        fWriteLog("AGE  Removed the files of " + std::to_string(lngRemoved) + " study(ies).", "/var/log/primal/primal.log");
    }

    //Those not in their folder: looked at again after a moment, in case one was just being moved.
    if(!vecGone.empty()) {
        std::this_thread::sleep_for(std::chrono::seconds(3));
    }
    for(const auto& gone : vecGone) {
        std::vector<std::vector<std::string>> vecNow;
        struct stat stInfo;
        if(do_shutdown) {
            return;
        }
        if(!fQueryRows(mconnect, strFrom + " AND r.puid = '" + fSqlEscape(mconnect, gone.first) + "';", vecNow) || vecNow.empty() || vecNow[0][1] != gone.second
           || lstat(gone.second.c_str(), &stInfo) == 0 || errno != ENOENT
           || fScalar(mconnect, "SELECT COUNT(*) FROM send WHERE puid = '" + fSqlEscape(mconnect, gone.first) + "' AND servername = '" + strServer
                                + "' AND (complete = 0 OR complete > 4);") != "0") {
            continue;
        }
        fSetStatus(mconnect, gone.first, 'm');
        fWriteLog(gone.first + " AGE  Its files should be in " + gone.second + ", but aren't: marked missing.", "/var/log/primal/primal.log");
    }
}

//The web pages' audit trail (audit_log): once an hour, removes entries older than config audit_keep_years (1 to 99,
//default 10; 0 keeps them forever).  In batches, so a page adding an entry never waits long.
static void fAuditPrune(MYSQL* mconnect) {
    static time_t tLast = 0;
    const time_t tNow = time(nullptr);
    if(tLast != 0 && tNow - tLast < 3600) {
        return;
    }
    tLast = tNow;
    std::vector<std::vector<std::string>> vecRows;
    if(!fQueryRows(mconnect, "SELECT conf_value FROM config WHERE conf_name = 'audit_keep_years';", vecRows)) {
        return;
    }
    int intYears = 10;
    if(!vecRows.empty() && !vecRows[0].empty()) {
        std::string strValue = vecRows[0][0];
        trim(strValue);
        if(!strValue.empty() && strValue.size() <= 2 && std::all_of(strValue.begin(), strValue.end(), [](unsigned char c) { return std::isdigit(c); })) {
            intYears = std::stoi(strValue);
        } else {
            fLogOnce("audit:keep:" + strValue, "AUDIT  audit_keep_years '" + strValue + "' is not a number from 0 to 99; using 10.");
        }
    }
    if(intYears == 0) {
        return;
    }
    const std::string strQuery = "DELETE FROM audit_log WHERE tevent < NOW() - INTERVAL " + std::to_string(intYears) + " YEAR ORDER BY tevent LIMIT 5000;";
    long lngGone = 0;
    while(!do_shutdown) {
        if(mysql_query(mconnect, strQuery.c_str()) != 0) {
            const std::string strWhy = mysql_error(mconnect);
            fLogOnce("audit:prune:" + strWhy, "AUDIT  ERROR: old audit log entries could not be removed: " + strWhy);
            break;
        }
        const long lngRows = (long)mysql_affected_rows(mconnect);
        lngGone += std::max(0L, lngRows);
        if(lngRows < 5000) {
            break;
        }
    }
    if(lngGone > 0) {
        fWriteLog("AUDIT  Removed " + std::to_string(lngGone) + " audit log entries older than " + std::to_string(intYears) + " years.", "/var/log/primal/primal.log");
    }
}

//The retention thread: a pass every PRIM_AGE_INTERVAL seconds, starting a minute after prim_server starts.
void fAge() {
    fWriteLog("Starting the retention thread.", "/var/log/primal/primal.log");
    MYSQL* mconnect = nullptr;
    auto wait = [](int intSeconds) {
        for(int i = 0; i < intSeconds && !do_shutdown; i++) {
            std::this_thread::sleep_for(std::chrono::seconds(1));
        }
    };
    wait(std::min(60, PRIM_AGE_INTERVAL));
    while(!do_shutdown) {
        if(mconnect && mysql_ping(mconnect) != 0) {
            mysql_close(mconnect);
            mconnect = nullptr;
        }
        if(!mconnect) {
            mconnect = connectMainDB("", "AGE");
        }
        if(mconnect && !fDiskStopped(nullptr, "retention")) {   //Not while a disk is at the stop level (fDiskWatch).
            fAgePass(mconnect);
        }
        if(mconnect) {
            fAuditPrune(mconnect);
        }
        wait(PRIM_AGE_INTERVAL);
    }
    if(mconnect) {
        mysql_close(mconnect);
    }
    mysql_thread_end();
}

void signal_handler(int signal) {
    std::cout << "Rereading configuration files." << std::endl;
    //Need to reload configuration files
    mainDB.DBHOST.clear();
    mainDB.DBUSER.clear();
    mainDB.DBPASS.clear();
    mainDB.DBNAME.clear();
    mainDB.intDBPORT=0;
    ReadDBConfFile();
 
    std::cout << signal << std::endl;
    return;
}

void signal_handler2([[maybe_unused]] int signal) {
    do_shutdown = 1;
    shutdown_requested = true;
    const char str[] = "received signal\n";
    //Only async-signal-safe calls here: write() rather than iostreams.  If stderr can't be written there
    //is nothing a signal handler can do about it, so the result is checked only to say it was looked at.
    if(write(STDERR_FILENO, str, sizeof(str) - 1) < 0) {
        //Nothing to do.
    }
}

//prim_server -decrypt <file | folder> [out file | out folder]: decrypt an archived file, or every encrypted
//file in a folder (not its subfolders), by hand.  For root.  prim_server may be running or stopped.  The key
//is read from wherever PRIMAL keeps it (fMasterKeyConfig).  The encrypted files are not changed.  Without an
//out file or folder, each decrypted file goes next to the encrypted one, without .enc.  Returns the exit code.
static int fDecryptCommand(const std::string& strPath, const std::string& strOut) {
    auto fail = [](const std::string& strMessage) {
        std::cerr << "ERROR: " << strMessage << std::endl;
        return 1;
    };
    if(geteuid() != 0) {
        return fail("run this as root.");
    }
    std::error_code ec;
    if(!fs::exists(strPath, ec)) {
        return fail(strPath + " doesn't exist.");
    }
    MYSQL* mconnect = connectMainDB("", "DECRYPT");
    if(!mconnect) {
        return fail("cannot connect to the database.");
    }
    bool bRemote = false;
    const MasterKeyDbConfig cfg = fMasterKeyConfig(mconnect, &bRemote);
    mysql_close(mconnect);
    try {
        MasterKeySession session(cfg);
        std::cout << "Key read from " << (bRemote ? "the key server " + cfg.host : std::string("PRIMAL's database")) << "." << std::endl;
        if(!fs::is_directory(strPath)) {
            const std::string strResult = session.decryptFile(strPath, strOut);
            std::cout << "Decrypted -> " << strResult << std::endl;
            return 0;
        }
        std::vector<fs::path> vecFiles;
        for(const auto& entry : fs::directory_iterator(strPath)) {
            if(entry.is_regular_file() && isFileCryptoContainer(entry.path().string())) {
                vecFiles.push_back(entry.path());
            }
        }
        if(vecFiles.empty()) {
            return fail("there are no encrypted files in " + strPath + ".");
        }
        std::sort(vecFiles.begin(), vecFiles.end());
        if(!strOut.empty()) {
            fs::create_directories(strOut);
        }
        for(const fs::path& file : vecFiles) {
            const fs::path target = strOut.empty() ? fs::path() : fs::path(strOut) / (file.extension() == ".enc" ? file.stem() : file.filename());
            const std::string strResult = session.decryptFile(file.string(), target.string());
            std::cout << "Decrypted -> " << strResult << std::endl;
        }
        std::cout << vecFiles.size() << " file(s) decrypted." << std::endl;
    } catch(const std::exception& e) {
        return fail(e.what());
    }
    return 0;
}

//---------------------------------------------------------------------------------------------------
//Upgrades with something to do.  PRIM_ROOT/share/versions.conf (packaged) lists the versions that can't just be
//started: "<version> <what>".  prim_server doesn't run after an upgrade past one of them until the upgrade is
//finished: the web pages' Finish button (upgrade.php), or primal_setup, puts the version in server_version.
//Any other upgrade is started as it is.
//---------------------------------------------------------------------------------------------------
#ifndef PRIM_VERSION_FILE
#define PRIM_VERSION_FILE "/etc/primal/primal.version"
#endif
#ifndef PRIM_VERSIONS_LIST
#define PRIM_VERSIONS_LIST PRIM_ROOT "/share/versions.conf"
#endif
//A version as numbers: "6.02.00" is {6, 2, 0}.  {0, 0, 0} for anything else.
static std::array<int, 3> fVersionParts(const std::string& strVersion) {
    std::array<int, 3> arrParts = { 0, 0, 0 };
    if(sscanf(strVersion.c_str(), "%d.%d.%d", &arrParts[0], &arrParts[1], &arrParts[2]) != 3) {
        return { 0, 0, 0 };
    }
    return arrParts;
}
//Returns 0 when prim_server may run, otherwise the exit status (78: the service isn't started again by itself).
static int fUpgradeHold() {
    std::string strInstalled, strLine;
    std::ifstream inVersion(PRIM_VERSION_FILE);
    std::getline(inVersion, strInstalled);
    trim(strInstalled);
    std::ifstream inList(PRIM_VERSIONS_LIST);
    if(strInstalled.empty() || !inList) {
        fWriteLog(std::string("ERROR: Can't read ") + (strInstalled.empty() ? PRIM_VERSION_FILE : PRIM_VERSIONS_LIST) + ".  Install the primal-server package again.",
                  "/var/log/primal/primal.log");
        return 78;
    }
    MYSQL* mconnect = connectMainDB("", "SRV");
    if(!mconnect) {
        return 1;
    }
    //No table or no row: nothing was ever finished on this server.  Any other error: try again.
    std::string strDone;
    const std::string strQuery = "SELECT version_done FROM server_version WHERE servername = '" + fSqlEscape(mconnect, fServerName()) + "';";
    if(mysql_query(mconnect, strQuery.c_str()) == 0) {
        if(MYSQL_RES* result = mysql_store_result(mconnect)) {
            if(MYSQL_ROW row = mysql_fetch_row(result)) {
                strDone = fRowStr(row, 0);
            }
            mysql_free_result(result);
        }
    } else if(mysql_errno(mconnect) != 1146) {
        fWriteLog("SRV  SQL Error: " + std::string(mysql_error(mconnect)), "/var/log/primal/primal.log");
        mysql_close(mconnect);
        return 1;
    }
    mysql_close(mconnect);
    while(std::getline(inList, strLine)) {
        trim(strLine);
        if(strLine.empty() || strLine[0] == '#') {
            continue;
        }
        const std::string strVersion = strLine.substr(0, strLine.find_first_of(" \t"));
        if(fVersionParts(strVersion) > fVersionParts(strDone) && fVersionParts(strVersion) <= fVersionParts(strInstalled)) {
            fWriteLog("PRIMAL " + strInstalled + " is installed, but its upgrade isn't finished, so prim_server doesn't run yet.  Log in to the web pages as primal"
                      " and follow the steps.", "/var/log/primal/primal.log");
            std::cerr << "PRIMAL's upgrade isn't finished.  Log in to the web pages as primal and follow the steps." << std::endl;
            return 78;
        }
    }
    return 0;
}

int main(int argc, char* argv[]) {
    std::string strLogMessage;

    {
        struct sigaction action;
        action.sa_handler = signal_handler2;
        sigemptyset(&action.sa_mask);
        action.sa_flags = 0;
        //SIGINT is Ctrl-C; SIGTERM is what "systemctl stop" (and the web page's Stop/Restart) sends.
        //Both let the threads finish their current step and stop the storescp listeners.
        sigaction(SIGINT, &action, NULL);
        sigaction(SIGTERM, &action, NULL);
    }

    if(argc > 1 && std::string(argv[1]) == "-testrule") {
        return fRuleTestValues();
    } else if(argc > 1 && std::string(argv[1]) == "-rename") {
        if(argc != 4) {
            std::cerr << "USAGE: " << argv[0] << " -rename <current server name> <new server name>" << std::endl
                      << "       Run on the server being renamed, with prim_server stopped." << std::endl;
            return 1;
        }
        mysql_library_init(0, NULL, NULL);
        int intExit = fRenameServer(argv[2], argv[3]);
        mysql_library_end();
        return intExit;
    } else if(argc > 1 && std::string(argv[1]) == "-decrypt") {
        if(argc != 3 && argc != 4) {
            std::cerr << "USAGE: " << argv[0] << " -decrypt <file | folder> [out file | out folder]" << std::endl;
            return 1;
        }
        mysql_library_init(0, NULL, NULL);
        int intExit = fDecryptCommand(argv[2], argc == 4 ? argv[3] : "");
        mysql_library_end();
        return intExit;
    } else {
        strLogMessage = "Starting prim_server version " + strVersionNum + ".";
        fWriteLog(strLogMessage, "/var/log/primal/primal.log");
    }

    mysql_library_init(0, NULL, NULL);

    //Every receive, process and send row is tagged with this server's name; refuse to run without a
    //usable one, or if it clashes with another server's registration.
    if(!fCheckServerName()) {
        return 1;
    }
    if(const int intExit = fUpgradeHold()) {
        return intExit;
    }
    if(!fRegisterServer()) {
        return 1;
    }
    if(const int intExit = fCheckFolders()) {
        return intExit;
    }
    //Everything about DICOM files is done by DCMTK's programs.
    {
        std::string strWhy;
        if(!fFindDcmtk(strWhy)) {
            fWriteLog("ERROR: DCMTK's programs weren't found: " + strWhy + ".  Install DCMTK (the primal-dcmtk package).", "/var/log/primal/primal.log");
            return 78;   //The service doesn't start prim_server again after this one.
        }
        fWriteLog("Using DCMTK " + (g_strDcmtkVersion.empty() ? std::string("(unknown version)") : g_strDcmtkVersion) + " in " + g_strDcmtkBin + ".", "/var/log/primal/primal.log");
        if(g_strDcmtkDict.empty()) {
            fWriteLog("WARNING: DCMTK's data dictionary files weren't found: VR rules and private package.conf tags will fail.", "/var/log/primal/primal.log");
        }
        if(g_strStorescpCfg.empty()) {
            fWriteLog("WARNING: DCMTK's storescp.cfg wasn't found: receivers accept every transfer syntax storescp knows.", "/var/log/primal/primal.log");
        }
    }

    //Whether the last run stopped cleanly: the mark is there while prim_server runs and removed when it stops
    //cleanly.  Found at the start, it stopped without shutting down (a crash, a power loss): the mail thread
    //emails about it.
    {
        struct stat stMark;
        if(stat(PRIM_RUNNING_MARK, &stMark) == 0) {
            char szWhen[64] = "";
            struct tm tmWhen;
            localtime_r(&stMark.st_mtime, &tmWhen);
            strftime(szWhen, sizeof(szWhen), "%Y-%m-%d %H:%M:%S", &tmWhen);
            g_strUncleanStop = szWhen;
            fWriteLog(std::string("prim_server didn't stop cleanly last time (started ") + szWhen + ").", "/var/log/primal/primal.log");
        }
        std::ofstream ofMark(PRIM_RUNNING_MARK, std::ios::trunc);
        ofMark << getpid() << std::endl;
    }
    fStartReceivers();
    //DCMTK will get the DICOM, just need to start working on it when it's done.
    std::thread receive(fEndReceive);
    std::thread process(fProcess);
    std::thread send(fSend);
    std::thread age(fAge);
    std::thread mail(fMail);

    while( !do_shutdown ) {
        std::this_thread::sleep_for(std::chrono::seconds(3));
    }

    fWriteLog("Shutdown requested; finishing the current work and stopping the receivers.", "/var/log/primal/primal.log");
    fRecShutdown();
    receive.join();
    process.join();
    send.join();
    age.join();
    mail.join();
    std::remove(PRIM_RUNNING_MARK);
    fWriteLog("prim_server stopped.", "/var/log/primal/primal.log");

    mysql_library_end();
    return 0;
}
