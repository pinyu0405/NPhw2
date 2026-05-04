#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <errno.h>
#include <signal.h>
#include <fcntl.h>
#include <ctype.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <string>
#include <vector>
#include <map>
#include <sstream>
#include <algorithm>
using namespace std;

static const int MAX_USERS    = 30;
static const int MAX_PIPES    = 600;
static const int MSG_SIZE     = 1200;          // per message
static const int MSG_QUEUE    = 64;            // ring slots per user
static const int LINE_BUFSZ   = 16384;
static const char* WELCOME =
    "****************************************\n"
    "** Welcome to the information server. **\n"
    "****************************************\n";

enum class OutType { STDOUT, PIPE, NUMBER_PIPE, NUMBER_PIPE_ERR, FILE_OUT };

struct Command {
    vector<string> argv;
    OutType outType = OutType::STDOUT;
    int  pipeNum = 0;
    string filename;
    int  userPipeIn  = 0;     // <n
    int  userPipeOut = 0;     // >n
};

struct UserSlot {
    int  id;          // 0 = empty
    pid_t pid;
    int  sock_fd;     // the user's own client socket fd (for who's <fd>)
    char name[24];
    char ipport[40];
    int  active;
    int  msg_head;    // pop pos
    int  msg_tail;    // push pos
    char msgs[MSG_QUEUE][MSG_SIZE];
};

struct UPipeRec {
    int  from;
    int  to;
    int  active;
};

struct SharedState {
    UserSlot   slots[MAX_USERS + 1];   // index 1..30
    UPipeRec   pipes[MAX_PIPES];
};

// SysV semaphore ops -----------------------------------------------------
static int g_semid = -1;
static void sem_lock()   { sembuf op{0, -1, SEM_UNDO}; semop(g_semid, &op, 1); }
static void sem_unlock() { sembuf op{0, +1, SEM_UNDO}; semop(g_semid, &op, 1); }

// shared memory ----------------------------------------------------------
static int           g_shmid = -1;
static SharedState*  g_shm   = nullptr;

// per-process state ------------------------------------------------------
static int    g_my_id = 0;       // this process's user id (in child)
static int    g_my_fd = -1;      // client socket
static map<string,string>  g_env;
static map<int, pair<int,int>> g_fdTable;   // pending number-pipe r/w
static volatile sig_atomic_t g_pending_msg = 0;

static void send_all(int fd, const string& s) {
    if (fd < 0) return;
    const char* p = s.data(); size_t left = s.size();
    while (left > 0) {
        ssize_t n = write(fd, p, left);
        if (n <= 0) { if (errno == EINTR) continue; return; }
        p += n; left -= n;
    }
}

static bool digits_only(const string& s, size_t from = 0) {
    if (from >= s.size()) return false;
    for (size_t i = from; i < s.size(); ++i)
        if (!isdigit((unsigned char)s[i])) return false;
    return true;
}

// shared-memory api
// push msg into target's message queue. Caller must hold sem.
static void shm_push_msg(int target_id, const string& m) {
    UserSlot& u = g_shm->slots[target_id];
    if (!u.active) return;
    int next = (u.msg_tail + 1) % MSG_QUEUE;
    if (next == u.msg_head) {
        // queue full: drop oldest
        u.msg_head = (u.msg_head + 1) % MSG_QUEUE;
    }
    size_t cp = std::min((size_t)MSG_SIZE - 1, m.size());
    memcpy(u.msgs[u.msg_tail], m.data(), cp);
    u.msgs[u.msg_tail][cp] = '\0';
    u.msg_tail = next;
}

// drain my queue and write to my client socket. Called by SIGUSR1 handler
// (after we set g_pending_msg) or directly from the main loop.
static void drain_my_messages() {
    sem_lock();
    UserSlot& u = g_shm->slots[g_my_id];
    while (u.msg_head != u.msg_tail) {
        const char* p = u.msgs[u.msg_head];
        send_all(g_my_fd, string(p));
        u.msg_head = (u.msg_head + 1) % MSG_QUEUE;
    }
    sem_unlock();
}

// kill+SIGUSR1 a target (with caller already having pushed messages).
static void shm_notify(int target_id) {
    pid_t p;
    sem_lock();
    p = g_shm->slots[target_id].pid;
    sem_unlock();
    if (p > 0) kill(p, SIGUSR1);
}

// broadcast to everyone (including self). For self, drain inline so the
// message is emitted synchronously before the caller continues (avoids
// races where prompt is sent before the SIGUSR1-driven drain runs).
static void shm_broadcast(const string& m) {
    vector<int> ids;
    bool self_in = false;
    sem_lock();
    for (int i = 1; i <= MAX_USERS; ++i)
        if (g_shm->slots[i].active) {
            shm_push_msg(i, m);
            if (i == g_my_id) self_in = true;
            else ids.push_back(i);
        }
    sem_unlock();
    if (self_in) drain_my_messages();
    for (int i : ids) shm_notify(i);
}

static void shm_send_to(int target_id, const string& m) {
    sem_lock();
    if (g_shm->slots[target_id].active)
        shm_push_msg(target_id, m);
    sem_unlock();
    if (target_id == g_my_id) drain_my_messages();
    else                      shm_notify(target_id);
}

// snapshot of all active users
struct UserInfo { int id; pid_t pid; int sock_fd; string name; string ipport; };
static vector<UserInfo> shm_list_users() {
    vector<UserInfo> v;
    sem_lock();
    for (int i = 1; i <= MAX_USERS; ++i) {
        if (g_shm->slots[i].active) {
            UserInfo u;
            u.id = i; u.pid = g_shm->slots[i].pid;
            u.sock_fd = g_shm->slots[i].sock_fd;
            u.name = g_shm->slots[i].name;
            u.ipport = g_shm->slots[i].ipport;
            v.push_back(u);
        }
    }
    sem_unlock();
    return v;
}

static int shm_find_by_name(const string& n) {
    int found = -1;
    sem_lock();
    for (int i = 1; i <= MAX_USERS; ++i)
        if (g_shm->slots[i].active && n == g_shm->slots[i].name) {
            found = i; break;
        }
    sem_unlock();
    return found;
}

// returns: id assigned (1..30) or -1 if full
static int shm_alloc_user(pid_t pid, int sock_fd, const string& ipport) {
    int id = -1;
    sem_lock();
    for (int i = 1; i <= MAX_USERS; ++i) {
        if (!g_shm->slots[i].active && g_shm->slots[i].id == 0) {
            UserSlot& u = g_shm->slots[i];
            u.id = i; u.pid = pid; u.sock_fd = sock_fd; u.active = 1;
            strncpy(u.name, "(no name)", sizeof(u.name)-1);
            u.name[sizeof(u.name)-1] = '\0';
            strncpy(u.ipport, ipport.c_str(), sizeof(u.ipport)-1);
            u.ipport[sizeof(u.ipport)-1] = '\0';
            u.msg_head = u.msg_tail = 0;
            id = i; break;
        }
    }
    sem_unlock();
    return id;
}

static void shm_free_user(int id) {
    sem_lock();
    UserSlot& u = g_shm->slots[id];
    u.id = 0; u.active = 0; u.pid = 0;
    u.name[0] = '\0'; u.ipport[0] = '\0';
    u.msg_head = u.msg_tail = 0;
    // also remove any user-pipe records involving this id
    for (int i = 0; i < MAX_PIPES; ++i) {
        if (g_shm->pipes[i].active &&
            (g_shm->pipes[i].from == id || g_shm->pipes[i].to == id)) {
            // unlink fifo file too
            char path[64];
            snprintf(path, sizeof(path), "user_pipe/%d_%d",
                     g_shm->pipes[i].from, g_shm->pipes[i].to);
            unlink(path);
            g_shm->pipes[i].active = 0;
        }
    }
    sem_unlock();
}

static bool shm_user_pipe_exists(int from, int to) {
    bool e = false;
    sem_lock();
    for (int i = 0; i < MAX_PIPES; ++i) {
        if (g_shm->pipes[i].active &&
            g_shm->pipes[i].from == from && g_shm->pipes[i].to == to) {
            e = true; break;
        }
    }
    sem_unlock();
    return e;
}

static bool shm_add_user_pipe(int from, int to) {
    bool ok = false;
    sem_lock();
    for (int i = 0; i < MAX_PIPES; ++i) {
        if (!g_shm->pipes[i].active) {
            g_shm->pipes[i].active = 1;
            g_shm->pipes[i].from = from;
            g_shm->pipes[i].to = to;
            ok = true; break;
        }
    }
    sem_unlock();
    return ok;
}

static void shm_del_user_pipe(int from, int to) {
    sem_lock();
    for (int i = 0; i < MAX_PIPES; ++i) {
        if (g_shm->pipes[i].active &&
            g_shm->pipes[i].from == from && g_shm->pipes[i].to == to) {
            g_shm->pipes[i].active = 0;
            break;
        }
    }
    sem_unlock();
}

static bool shm_user_active(int id) {
    if (id < 1 || id > MAX_USERS) return false;
    sem_lock();
    bool a = g_shm->slots[id].active;
    sem_unlock();
    return a;
}

static string shm_get_name(int id) {
    string s;
    sem_lock();
    if (g_shm->slots[id].active) s = g_shm->slots[id].name;
    sem_unlock();
    return s;
}

//signal handlers
static void on_sigusr1(int) {
    g_pending_msg = 1;
}
static void on_sigchld(int) {
    while (waitpid(-1, NULL, WNOHANG) > 0) {}
}

// the listener uses this to clean up shm/sem on exit
static void listener_cleanup(int) {
    if (g_shm)   shmdt(g_shm);
    if (g_shmid >= 0) shmctl(g_shmid, IPC_RMID, NULL);
    if (g_semid >= 0) semctl(g_semid, 0, IPC_RMID);
    // remove any leftover FIFOs
    system("rm -rf user_pipe");
    _exit(0);
}

//parser
static vector<Command> parse_line(const string& line) {
    vector<Command> cmds;
    Command cur;
    std::stringstream ss(line);
    string tok;
    while (ss >> tok) {
        if (tok == "|") {
            cur.outType = OutType::PIPE;
            cmds.push_back(cur); cur = Command();
        } else if (tok.size() > 1 && tok[0] == '|' && digits_only(tok, 1)) {
            cur.outType = OutType::NUMBER_PIPE;
            cur.pipeNum = std::stoi(tok.substr(1));
            cmds.push_back(cur); cur = Command();
        } else if (tok.size() > 1 && tok[0] == '!' && digits_only(tok, 1)) {
            cur.outType = OutType::NUMBER_PIPE_ERR;
            cur.pipeNum = std::stoi(tok.substr(1));
            cmds.push_back(cur); cur = Command();
        } else if (tok == ">") {
            cur.outType = OutType::FILE_OUT;
            ss >> cur.filename;
        } else if (tok.size() > 1 && tok[0] == '>' && digits_only(tok, 1)) {
            cur.userPipeOut = std::stoi(tok.substr(1));
        } else if (tok.size() > 1 && tok[0] == '<' && digits_only(tok, 1)) {
            cur.userPipeIn = std::stoi(tok.substr(1));
        } else {
            cur.argv.push_back(tok);
        }
    }
    if (!cur.argv.empty() || cur.outType == OutType::FILE_OUT)
        cmds.push_back(cur);
    return cmds;
}

static string rebuild_cmdline(const vector<Command>& cmds) {
    string out;
    auto add = [&](const string& s){ if (!out.empty()) out += ' '; out += s; };
    for (auto& c : cmds) {
        for (auto& a : c.argv) add(a);
        if (c.userPipeIn  > 0) add("<" + std::to_string(c.userPipeIn));
        if (c.userPipeOut > 0) add(">" + std::to_string(c.userPipeOut));
        switch (c.outType) {
            case OutType::PIPE:             add("|"); break;
            case OutType::NUMBER_PIPE:      add("|" + std::to_string(c.pipeNum)); break;
            case OutType::NUMBER_PIPE_ERR:  add("!" + std::to_string(c.pipeNum)); break;
            case OutType::FILE_OUT:         add("> " + c.filename); break;
            case OutType::STDOUT: break;
        }
    }
    return out;
}

static string body_after_keyword(const string& line, const string& kw,
                                 bool skip_one_more)
{
    size_t pos = 0;
    while (pos < line.size() && isspace((unsigned char)line[pos])) ++pos;
    pos += kw.size();
    while (pos < line.size() && isspace((unsigned char)line[pos])) ++pos;
    if (skip_one_more) {
        while (pos < line.size() && !isspace((unsigned char)line[pos])) ++pos;
        while (pos < line.size() && isspace((unsigned char)line[pos])) ++pos;
    }
    return line.substr(pos);
}

// exec
static void child_exec_and_die(vector<string>& argv) {
    // env already inherited from per-process g_env via setenv calls done
    // earlier in this process — children inherit them.
    vector<char*> args;
    for (auto& s : argv) args.push_back(const_cast<char*>(s.c_str()));
    args.push_back(nullptr);
    execvp(args[0], args.data());
    fprintf(stderr, "Unknown command: [%s].\n", argv[0].c_str());
    _exit(1);
}

// shift number-pipe table once per logical line.
static void shift_fdtable() {
    map<int, pair<int,int>> nt;
    for (auto& kv : g_fdTable) {
        if (kv.first - 1 >= 0) nt[kv.first - 1] = kv.second;
        else { close(kv.second.first); close(kv.second.second); }
    }
    g_fdTable = nt;
}

//FIFO path
static string fifo_path(int from, int to) {
    char b[64]; snprintf(b, sizeof(b), "user_pipe/%d_%d", from, to);
    return b;
}

// Create the FIFO file (idempotent).
static void ensure_fifo(int from, int to) {
    string p = fifo_path(from, to);
    mkdir("user_pipe", 0755);
    if (mkfifo(p.c_str(), 0666) < 0 && errno != EEXIST) perror("mkfifo");
}

// built-ins
static void do_who() {
    auto users = shm_list_users();
    std::sort(users.begin(), users.end(),
              [](const UserInfo& a, const UserInfo& b){ return a.id < b.id; });
    string out = "<ID>\t<fd>\t<nickname>\t<IP:port>\t<indicate me>\n";
    for (auto& u : users) {
        out += std::to_string(u.id) + "\t" +
               std::to_string(u.sock_fd) + "\t" +
               u.name + "\t" + u.ipport;
        if (u.id == g_my_id) out += "\t<-me";
        out += "\n";
    }
    send_all(g_my_fd, out);
}

static void do_name(const string& nn) {
    if (shm_find_by_name(nn) != -1) {
        send_all(g_my_fd, "*** User '" + nn + "' already exists. ***\n");
        return;
    }
    sem_lock();
    strncpy(g_shm->slots[g_my_id].name, nn.c_str(),
            sizeof(g_shm->slots[g_my_id].name)-1);
    g_shm->slots[g_my_id].name[sizeof(g_shm->slots[g_my_id].name)-1] = '\0';
    string ip = g_shm->slots[g_my_id].ipport;
    sem_unlock();
    shm_broadcast("*** User from " + ip + " is named '" + nn + "'. ***\n");
}

static void do_tell(int tid, const string& msg) {
    if (!shm_user_active(tid)) {
        send_all(g_my_fd, "*** Error: user #" + std::to_string(tid) +
                          " does not exist yet. ***\n");
        return;
    }
    string my_name = shm_get_name(g_my_id);
    shm_send_to(tid, "*** " + my_name + " told you ***: " + msg + "\n");
}

static void do_yell(const string& msg) {
    string my_name = shm_get_name(g_my_id);
    shm_broadcast("*** " + my_name + " yelled ***: " + msg + "\n");
}

// pipeline runner
struct ForkResult { pid_t pid = 0; int nextInputFd = 0; };

// In multi_proc, each client is its own process — the client socket is
// already dup2'd to fd 0/1/2 when this process started running shell. So
// for STDOUT we don't need to dup2 again.
static ForkResult run_command(Command& cmd, int inputFd, bool feed_devnull,
                              const string& upInFifo, const string& upOutFifo)
{
    ForkResult r;
    int outFds[2] = {-1, -1};

    if (cmd.outType == OutType::PIPE) {
        if (pipe(outFds) < 0) { perror("pipe"); return r; }
    } else if (cmd.outType == OutType::NUMBER_PIPE ||
               cmd.outType == OutType::NUMBER_PIPE_ERR) {
        int t = cmd.pipeNum;
        if (g_fdTable.count(t)) {
            outFds[1] = g_fdTable[t].second;
            outFds[0] = -1;
        } else {
            if (pipe(outFds) < 0) { perror("pipe"); return r; }
            g_fdTable[t] = {outFds[0], outFds[1]};
        }
    }

    pid_t pid = fork();
    if (pid < 0) { perror("fork"); return r; }

    if (pid == 0) {
        // ---- child ----
        // stdin
        if (cmd.userPipeIn > 0 && !upInFifo.empty()) {
            // open FIFO for reading -- this blocks until writer arrives.
            // (writer is the sender's earlier-spawned grandchild.)
            int rfd = open(upInFifo.c_str(), O_RDONLY);
            if (rfd >= 0) { dup2(rfd, 0); close(rfd); }
        } else if (inputFd != 0) {
            dup2(inputFd, 0);
        } else if (feed_devnull) {
            int dn = open("/dev/null", O_RDONLY);
            if (dn >= 0) { dup2(dn, 0); close(dn); }
        }

        // stdout
        if (cmd.userPipeOut > 0 && !upOutFifo.empty()) {
            int wfd = open(upOutFifo.c_str(), O_WRONLY);
            if (wfd >= 0) { dup2(wfd, 1); close(wfd); }
        } else if (cmd.outType == OutType::PIPE ||
                   cmd.outType == OutType::NUMBER_PIPE) {
            dup2(outFds[1], 1);
        } else if (cmd.outType == OutType::NUMBER_PIPE_ERR) {
            dup2(outFds[1], 1);
            dup2(outFds[1], 2);
        } else if (cmd.outType == OutType::FILE_OUT) {
            int fd = open(cmd.filename.c_str(),
                          O_WRONLY | O_CREAT | O_TRUNC, 0644);
            if (fd >= 0) { dup2(fd, 1); close(fd); }
        }
        // STDOUT: leave fd 1 alone — it already points at client socket.

        // close inherited fds
        if (inputFd != 0) close(inputFd);
        if (outFds[0] >= 0) close(outFds[0]);
        if (outFds[1] >= 0) close(outFds[1]);
        for (auto& kv : g_fdTable) {
            if (kv.second.first  >= 0) close(kv.second.first);
            if (kv.second.second >= 0) close(kv.second.second);
        }

        child_exec_and_die(cmd.argv);
        _exit(1);
    }

    // ---- parent ----
    if (inputFd != 0) close(inputFd);
    if (cmd.outType == OutType::PIPE) {
        close(outFds[1]);
        r.nextInputFd = outFds[0];
    }
    r.pid = pid;
    return r;
}

// line execution
static bool execute_line(const string& line) {
    vector<Command> cmds = parse_line(line);
    if (cmds.empty()) return false;

    shift_fdtable();

    // ---- built-ins ----
    if (cmds.size() == 1 && cmds[0].outType == OutType::STDOUT &&
        cmds[0].userPipeIn == 0 && cmds[0].userPipeOut == 0 &&
        !cmds[0].argv.empty())
    {
        auto& a = cmds[0].argv;
        const string& a0 = a[0];
        if (a0 == "exit") return true;
        if (a0 == "setenv") {
            if (a.size() >= 3) {
                g_env[a[1]] = a[2];
                setenv(a[1].c_str(), a[2].c_str(), 1);
            }
            return false;
        }
        if (a0 == "printenv") {
            if (a.size() >= 2) {
                const char* v = getenv(a[1].c_str());
                if (v) send_all(g_my_fd, string(v) + "\n");
            }
            return false;
        }
        if (a0 == "unsetenv") {
            if (a.size() >= 2) {
                g_env.erase(a[1]);
                unsetenv(a[1].c_str());
            }
            return false;
        }
        if (a0 == "who") { do_who(); return false; }
        if (a0 == "name") { if (a.size() >= 2) do_name(a[1]); return false; }
        if (a0 == "tell") {
            if (a.size() >= 2) {
                int tid = atoi(a[1].c_str());
                string msg = body_after_keyword(line, "tell", true);
                do_tell(tid, msg);
            }
            return false;
        }
        if (a0 == "yell") {
            string msg = body_after_keyword(line, "yell", false);
            do_yell(msg);
            return false;
        }
    }

    // ---- external pipeline ----
    int upIn = 0, upOut = 0;
    for (auto& c : cmds) {
        if (c.userPipeIn  > 0) upIn  = c.userPipeIn;
        if (c.userPipeOut > 0) upOut = c.userPipeOut;
    }

    bool inErr = false, outErr = false;
    string fullCmd = rebuild_cmdline(cmds);
    string upInFifo, upOutFifo;

    // <n
    if (upIn > 0) {
        if (!shm_user_active(upIn)) {
            send_all(g_my_fd, "*** Error: user #" + std::to_string(upIn) +
                              " does not exist yet. ***\n");
            inErr = true;
        } else if (!shm_user_pipe_exists(upIn, g_my_id)) {
            send_all(g_my_fd, "*** Error: the pipe #" + std::to_string(upIn) +
                              "->#" + std::to_string(g_my_id) +
                              " does not exist yet. ***\n");
            inErr = true;
        } else {
            upInFifo = fifo_path(upIn, g_my_id);
            string sender_name = shm_get_name(upIn);
            string my_name = shm_get_name(g_my_id);
            shm_broadcast("*** " + my_name + " (#" + std::to_string(g_my_id) +
                          ") just received from " + sender_name +
                          " (#" + std::to_string(upIn) + ") by '" + fullCmd +
                          "' ***\n");
        }
    }
    // >n
    if (upOut > 0) {
        if (!shm_user_active(upOut)) {
            send_all(g_my_fd, "*** Error: user #" + std::to_string(upOut) +
                              " does not exist yet. ***\n");
            outErr = true;
        } else if (shm_user_pipe_exists(g_my_id, upOut)) {
            send_all(g_my_fd, "*** Error: the pipe #" + std::to_string(g_my_id) +
                              "->#" + std::to_string(upOut) +
                              " already exists. ***\n");
            outErr = true;
        } else {
            ensure_fifo(g_my_id, upOut);
            shm_add_user_pipe(g_my_id, upOut);
            upOutFifo = fifo_path(g_my_id, upOut);
            string recv_name = shm_get_name(upOut);
            string my_name = shm_get_name(g_my_id);
            shm_broadcast("*** " + my_name + " (#" + std::to_string(g_my_id) +
                          ") just piped '" + fullCmd + "' to " +
                          recv_name + " (#" + std::to_string(upOut) +
                          ") ***\n");
        }
    }

    if (inErr) for (auto& c : cmds) c.userPipeIn = 0;
    if (outErr) for (auto& c : cmds) c.userPipeOut = 0;

    int inputFd = 0;
    int multicmds = 0;
    vector<pid_t> pidsTerminal;

    for (size_t i = 0; i < cmds.size(); ++i) {
        Command& cmd = cmds[i];
        OutType ot = cmd.outType;

        if (ot == OutType::NUMBER_PIPE || ot == OutType::NUMBER_PIPE_ERR ||
            ot == OutType::FILE_OUT    || ot == OutType::STDOUT) {
            multicmds++;
            if (multicmds > 1) shift_fdtable();
        }

        if (g_fdTable.count(0)) {
            inputFd = g_fdTable[0].first;
            close(g_fdTable[0].second);
            g_fdTable.erase(0);
        }

        // out-error sink for terminal-stdout
        if (outErr && ot == OutType::STDOUT && cmd.userPipeOut == 0 &&
            i + 1 == cmds.size())
        {
            cmd.outType = OutType::FILE_OUT;
            cmd.filename = "/dev/null";
            ot = cmd.outType;
        }

        bool fdn = (inErr && i == 0);

        // pick correct fifo paths for this cmd
        string thisInFifo  = (cmd.userPipeIn  > 0) ? upInFifo  : "";
        string thisOutFifo = (cmd.userPipeOut > 0) ? upOutFifo : "";

        ForkResult fr = run_command(cmd, inputFd, fdn, thisInFifo, thisOutFifo);
        inputFd = fr.nextInputFd;

        bool isTerminal =
            (ot == OutType::FILE_OUT) ||
            (ot == OutType::STDOUT && cmd.userPipeOut == 0 &&
             i + 1 == cmds.size());
        if (isTerminal && fr.pid > 0) pidsTerminal.push_back(fr.pid);
    }

    OutType lastType = cmds.back().outType;
    int     lastUPOut = cmds.back().userPipeOut;

    if ((lastType == OutType::STDOUT && lastUPOut == 0) ||
        lastType == OutType::FILE_OUT) {
        // wait for terminal children. SIGUSR1 might interrupt; loop until
        // they really exit.
        for (pid_t p : pidsTerminal) {
            int st;
            while (waitpid(p, &st, 0) < 0) {
                if (errno == EINTR) continue;
                break;
            }
        }
    }

    // user pipe cleanup AFTER we waited (so child has finished I/O)
    if (upIn > 0 && !inErr) {
        // Receiver: I just consumed the pipe. Remove FIFO + SHM record.
        shm_del_user_pipe(upIn, g_my_id);
        unlink(upInFifo.c_str());
    }
    // sender side cleanup happens on the receiver side. We don't unlink
    // from the sender — receiver does it (per design).

    return false;
}

// shell loop (per client process)
static void run_shell(int client_fd, const string& ipport) {
    g_my_fd = client_fd;
    // dup socket to stdin/stdout/stderr so children inherit it and so our
    // own printf et al go to the client.
    dup2(client_fd, 0);
    dup2(client_fd, 1);
    dup2(client_fd, 2);

    // default env
    setenv("PATH", "bin:.", 1);
    g_env["PATH"] = "bin:.";

    // signal handlers
    struct sigaction sa{};
    sa.sa_handler = on_sigusr1;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;          // no SA_RESTART: read() should return EINTR
    sigaction(SIGUSR1, &sa, NULL);

    sa.sa_handler = on_sigchld;
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);

    signal(SIGPIPE, SIG_IGN);

    // allocate slot in SHM
    int id = shm_alloc_user(getpid(), client_fd, ipport);
    if (id < 0) {
        const char* msg = "Server full.\n";
        write(client_fd, msg, strlen(msg));
        close(client_fd);
        _exit(0);
    }
    g_my_id = id;

    send_all(client_fd, WELCOME);
    shm_broadcast("*** User '(no name)' entered from " + ipport + ". ***\n");
    send_all(client_fd, "% ");

    string buf;
    char tmp[LINE_BUFSZ];
    while (1) {
        // drain pending messages between reads
        if (g_pending_msg) {
            g_pending_msg = 0;
            drain_my_messages();
        }

        ssize_t n = read(client_fd, tmp, sizeof(tmp));
        if (n < 0) {
            if (errno == EINTR) {
                // signal woke us; loop to drain & retry read
                if (g_pending_msg) { g_pending_msg = 0; drain_my_messages(); }
                continue;
            }
            break;
        }
        if (n == 0) break;
        buf.append(tmp, tmp + n);

        size_t pos;
        while ((pos = buf.find('\n')) != string::npos) {
            string line = buf.substr(0, pos);
            buf.erase(0, pos + 1);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            bool wantExit = execute_line(line);
            // drain any queued msgs that arrived during execution
            if (g_pending_msg) { g_pending_msg = 0; drain_my_messages(); }
            if (wantExit) goto leave;
            send_all(client_fd, "% ");
        }
    }
leave:
    // Get name BEFORE freeing slot, so we can broadcast properly.
    string my_name = shm_get_name(g_my_id);
    shm_free_user(g_my_id);
    shm_broadcast("*** User '" + my_name + "' left. ***\n");
    close(client_fd);
    _exit(0);
}

// listener
static int create_server(int port) {
    int s = socket(AF_INET, SOCK_STREAM, 0);
    if (s < 0) { perror("socket"); exit(1); }
    int yes = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));
    sockaddr_in a{}; a.sin_family = AF_INET;
    a.sin_addr.s_addr = INADDR_ANY;
    a.sin_port = htons(port);
    if (::bind(s, (sockaddr*)&a, sizeof(a)) < 0) { perror("bind"); exit(1); }
    if (listen(s, 16) < 0) { perror("listen"); exit(1); }
    return s;
}

int main(int argc, char* argv[]) {
    if (argc < 2) { fprintf(stderr, "usage: %s port\n", argv[0]); return 1; }
    int port = atoi(argv[1]);

    // listener reaps fork'd children automatically
    signal(SIGCHLD, SIG_IGN);
    signal(SIGPIPE, SIG_IGN);

    // ---- create shm + sem ----
    g_shmid = shmget(IPC_PRIVATE, sizeof(SharedState), IPC_CREAT | 0666);
    if (g_shmid < 0) { perror("shmget"); return 1; }
    g_shm = (SharedState*)shmat(g_shmid, NULL, 0);
    if (g_shm == (void*)-1) { perror("shmat"); return 1; }
    memset(g_shm, 0, sizeof(SharedState));

    g_semid = semget(IPC_PRIVATE, 1, IPC_CREAT | 0666);
    if (g_semid < 0) { perror("semget"); return 1; }
    union { int val; struct semid_ds* buf; unsigned short* array; } su;
    su.val = 1;
    if (semctl(g_semid, 0, SETVAL, su) < 0) { perror("semctl"); return 1; }

    // cleanup on signals
    struct sigaction sa{};
    sa.sa_handler = listener_cleanup;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    // mkdir user_pipe (idempotent)
    mkdir("user_pipe", 0755);

    int listenfd = create_server(port);

    while (1) {
        sockaddr_in cli{}; socklen_t len = sizeof(cli);
        int fd = accept(listenfd, (sockaddr*)&cli, &len);
        if (fd < 0) { if (errno == EINTR) continue; perror("accept"); break; }

        char ipbuf[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &cli.sin_addr, ipbuf, sizeof(ipbuf));
        string ipport = string(ipbuf) + ":" + std::to_string(ntohs(cli.sin_port));

        pid_t pid = fork();
        if (pid == 0) {
            close(listenfd);
            run_shell(fd, ipport);  // never returns
            _exit(0);
        } else {
            close(fd);
        }
    }

    listener_cleanup(0);
    return 0;
}
