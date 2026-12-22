#![allow(clippy::unwrap_used)]
//! emacs.c command-line parity: the same argument vectors are given to the
//! GNU oracle (`../emacs/src/emacs`) and to Emaxx, and their stdout,
//! stderr and exit status must agree.  The switches consumed in C
//! (emacs.c:main, sort_args, argmatch, init_cmdargs) and the ones left to
//! the unchanged startup.el are both covered: the probe file prints what
//! `command-line-args' and `command-line-args-left' startup.el received.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn oracle() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../emacs/src/emacs")
}

mod common;

/// The fingerprint-and-dump build runs even when a previous test left a
/// valid image beside an unprocessed Cargo executable: the fingerprint
/// controls below need the binary fingerprinted, not only imaged.
fn emaxx() -> &'static Path {
    common::emaxx(true)
}

/// A TCP port of this run's own for the server a case starts (the gnutls
/// cases' gnutls-serv), CASE apart for each such case: on a fixed one two
/// runs at once, from two worktrees, refuse each other's connections.
/// From the process id, in 20000-29999, below Linux's ephemeral ports
/// (32768-60999), which a connection's own end therefore never takes.
fn own_port(case: u32) -> u32 {
    20_000 + std::process::id() % 5_000 * 2 + case
}

struct Corpus {
    directory: PathBuf,
}

impl Corpus {
    fn new() -> Self {
        let directory = std::env::temp_dir().join(format!(
            "emaxx-cli-parity-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("probe.el"),
            "(princ (format \"args=%S left=%S ni=%S\\n\" command-line-args command-line-args-left noninteractive))\n",
        )
        .unwrap();
        std::fs::write(
            directory.join("script.el"),
            "(princ (format \"script-args=%S\\n\" command-line-args))\n",
        )
        .unwrap();
        Self { directory }
    }

    fn probe(&self) -> String {
        self.directory.join("probe.el").display().to_string()
    }

    fn script(&self) -> String {
        self.directory.join("script.el").display().to_string()
    }

    /// A file NAME in the corpus directory holding CONTENTS, by its path.
    fn write(&self, name: &str, contents: &str) -> String {
        let path = self.directory.join(name);
        std::fs::write(&path, contents).unwrap();
        path.display().to_string()
    }

    /// Run BINARY with ARGS from the corpus directory; the binary's own
    /// path (argv[0], echoed by messages and `command-line-args') and
    /// the corpus directory are replaced by placeholders, and bytecode
    /// object hashes in backtraces by one token.
    fn run(&self, binary: &Path, args: &[&str]) -> (String, String, Option<i32>) {
        let Output {
            status,
            stdout,
            stderr,
        } = Command::new(binary)
            .args(args)
            .current_dir(&self.directory)
            .env("HOME", &self.directory)
            .env("LC_ALL", "C")
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        let normalize = |bytes: &[u8]| {
            let text = String::from_utf8_lossy(bytes)
                .replace(&binary.display().to_string(), "EMACS")
                .replace(&self.directory.display().to_string(), "CORPUS");
            replace_pty_numbers(&replace_addresses(&text))
        };
        (normalize(&stdout), normalize(&stderr), status.code())
    }
}

impl Corpus {
    /// Run BINARY with `-nw -Q -l PROBE' on the slave of a fresh 80x24
    /// pseudo-terminal (its controlling terminal, TERM=xterm), typing the
    /// INPUT steps (PtySession::steps) once the session has settled, then
    /// waiting for it to exit; the contents of OUT, which the probe
    /// writes, or None.
    #[cfg(unix)]
    fn run_tty(
        &self,
        binary: &Path,
        probe: &str,
        out: &str,
        locale: &str,
        input: &[(f64, &[u8])],
    ) -> Option<String> {
        let out = self.directory.join(out);
        let _ = std::fs::remove_file(&out);
        self.share_eln_cache();
        let mut command = Command::new(binary);
        command
            .args(["-nw", "-Q", "-l", probe])
            .current_dir(&self.directory)
            .env("HOME", &self.directory)
            .env("LC_ALL", locale)
            .env("TERM", "xterm");
        let mut session = PtySession::spawn(command, 24, 80, false);
        session.steps(input);
        session.finish();
        std::fs::read_to_string(&out).ok()
    }
}

impl Corpus {
    /// Run BINARY with ARGS on the slave of a fresh ROWS x COLS
    /// pseudo-terminal (its controlling terminal) with TERM set to TERM
    /// or unset, typing nothing; what the session wrote to the terminal
    /// (CR LF read as LF) and its exit status.
    #[cfg(unix)]
    fn run_pty(
        &self,
        binary: &Path,
        args: &[&str],
        term: Option<&str>,
        rows: u16,
        cols: u16,
    ) -> (String, Option<i32>) {
        self.run_pty_typing(binary, args, term, rows, cols, &[])
    }

    /// run_pty, typing INPUT's steps (PtySession::steps) once the session
    /// has settled.
    #[cfg(unix)]
    fn run_pty_typing(
        &self,
        binary: &Path,
        args: &[&str],
        term: Option<&str>,
        rows: u16,
        cols: u16,
        input: &[(f64, &[u8])],
    ) -> (String, Option<i32>) {
        self.share_eln_cache();
        let mut command = Command::new(binary);
        command
            .args(args)
            .current_dir(&self.directory)
            .env("HOME", &self.directory)
            .env("LC_ALL", "C");
        match term {
            Some(term) => command.env("TERM", term),
            None => command.env_remove("TERM"),
        };
        let mut session = PtySession::spawn(command, rows, cols, true);
        session.steps(input);
        let (output, status) = session.finish();
        (
            String::from_utf8_lossy(&output).replace("\r\n", "\n"),
            status,
        )
    }
}

impl Corpus {
    /// Give the corpus directory, a terminal session's HOME, the eln-cache
    /// that the sessions of every run share (gnu-eln-cache in Cargo's
    /// directory for the tests' files).
    ///
    /// An interactive GNU queues each byte-compiled file it loads without
    /// native code for compilation in the background (comp.c's
    /// maybe_defer_native_compilation; a batch session does not).  On a
    /// terminal called xterm that is term/xterm.elc, and then comp-run's
    /// and compile.el's libraries, some ten files: in a HOME of its own
    /// every session compiles them again, six processor seconds of `emacs
    /// --batch' children that outlive a session which exits first, and
    /// until the last of their sentinels has run GNU does not answer the
    /// keyboard as it does at rest -- a prefix key typed five seconds into
    /// the compilations was not echoed.  With the cache shared a session
    /// finds the native code the sessions before it left, as a user's
    /// does on any day but the first, and compiles only what its probe
    /// loads beyond that.
    #[cfg(unix)]
    fn share_eln_cache(&self) {
        let shared = Path::new(env!("CARGO_TARGET_TMPDIR")).join("gnu-eln-cache");
        let home = self.directory.join(".emacs.d");
        std::fs::create_dir_all(&shared).unwrap();
        std::fs::create_dir_all(&home).unwrap();
        let link = home.join("eln-cache");
        if std::fs::symlink_metadata(&link).is_err() {
            std::os::unix::fs::symlink(&shared, &link).unwrap();
        }
    }
}

impl Drop for Corpus {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The oracle's preloaded Lisp is native code, which calls a C primitive
/// directly, without a backtrace frame; Emaxx runs the byte code of the
/// same files, whose every call is a frame.  The frames of C primitives
/// (`signal' under `error', `read-from-string' under `command-line-1',
/// `string-match' under `command-line-normalize-file-name') are dropped
/// from both outputs before they are compared: that difference is the
/// evaluator's, not the command line's.  Which frame names are
/// primitives, the oracle itself says.
/// A pseudo-terminal of ROWS by COLS whose descriptors are close-on-exec
/// from the moment they open (openpty's are not), so a child another test
/// spawns meanwhile inherits neither: the atimer test reads which file a
/// fresh editor's descriptor 3 names.
fn open_pty(rows: u16, cols: u16) -> (std::os::fd::OwnedFd, std::os::fd::OwnedFd) {
    use std::os::fd::FromRawFd;
    // SAFETY: posix_openpt, grantpt, unlockpt and ptsname take the
    // descriptor it returns; ptsname's static buffer is copied at once.
    let master = unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) };
    assert!(master >= 0, "posix_openpt");
    // SAFETY: MASTER is open and ours.
    let master = unsafe { std::os::fd::OwnedFd::from_raw_fd(master) };
    use std::os::fd::AsRawFd;
    // SAFETY: MASTER is a pty master.
    assert_eq!(unsafe { libc::grantpt(master.as_raw_fd()) }, 0, "grantpt");
    // SAFETY: as above.
    assert_eq!(unsafe { libc::unlockpt(master.as_raw_fd()) }, 0, "unlockpt");
    let mut name = [0 as libc::c_char; 128];
    // SAFETY: NAME is writable for its length.
    let named = unsafe { libc::ptsname_r(master.as_raw_fd(), name.as_mut_ptr(), name.len()) };
    assert_eq!(named, 0, "ptsname_r");
    // SAFETY: ptsname_r left NAME a terminated string.
    let slave = unsafe {
        libc::open(
            name.as_ptr(),
            libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC,
        )
    };
    assert!(slave >= 0, "open the pty slave");
    // SAFETY: SLAVE is open and ours.
    let slave = unsafe { std::os::fd::OwnedFd::from_raw_fd(slave) };
    let size = libc::winsize {
        ws_row: rows,
        ws_col: cols,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    // SAFETY: SIZE is a valid winsize.
    assert_eq!(
        unsafe { libc::ioctl(slave.as_raw_fd(), libc::TIOCSWINSZ, &size) },
        0,
        "TIOCSWINSZ"
    );
    (master, slave)
}

/// A step's pause for a session that is not waiting for input: SECONDS
/// of wall-clock time after the session read the step before, whatever it
/// is doing -- a C-g for a command that loops, a key for one that
/// computes (PtySession::steps).
#[cfg(unix)]
fn busy(seconds: f64) -> f64 {
    -seconds
}

/// A program on the slave of a pseudo-terminal, typed at from the master.
///
/// The steps typed are timed by the session, not by the clock on the
/// wall: a pause counts only the time the session is idle -- every thread
/// of its program and of the processes descended from it asleep, and
/// nothing typed left unread -- and a step is typed only at an idle
/// session.  A session slow to start (its files not yet in the page
/// cache), or kept from the processor by the tests beside it or by a
/// loaded machine, is so typed at as it is on an idle machine: each key
/// reaches it when it has finished with the keys before and waited as
/// long as the step says, where a schedule kept by the wall clock gives a
/// late session its keys all at once.
///
/// The processes a session started count because GNU compiles in the
/// background what the shared eln-cache does not hold yet
/// (Corpus::share_eln_cache): a step is typed when those jobs are over
/// and their sentinels have run.
#[cfg(unix)]
struct PtySession {
    child: std::process::Child,
    status: Option<std::process::ExitStatus>,
    master: std::os::fd::OwnedFd,
    /// The slave, kept open here to ask what the session has not read of
    /// what was typed.
    slave: std::os::fd::OwnedFd,
    /// What the session wrote to the terminal, when kept.
    output: Option<Vec<u8>>,
}

#[cfg(unix)]
impl PtySession {
    /// How long a session is left idle before its first step, past
    /// the step's own pause: xterm.el's terminal-init-xterm asks the
    /// terminal what it is and waits `xterm-query-timeout', two seconds,
    /// for an answer this one never gives -- asleep, so idle -- and a key
    /// typed meanwhile is read as the answer's start and put back.
    const SETTLE: f64 = 2.5;
    /// The same where the session's threads cannot be seen (no /proc, as
    /// on macOS), every process counts as asleep and the clock stops only
    /// for unread bytes: as long as these tests came to wait by the wall
    /// clock for GNU's compilations.
    const BLIND_SETTLE: f64 = 25.0;
    /// How long past a pause a session may stay busy before the test
    /// fails: a step meant for a busy session says so (`busy').
    const BUSY_LIMIT: std::time::Duration = std::time::Duration::from_secs(120);
    /// How long a session has to exit once its steps are typed.
    const EXIT_LIMIT: std::time::Duration = std::time::Duration::from_secs(60);

    /// COMMAND started on the slave of a fresh ROWS x COLS
    /// pseudo-terminal, its controlling terminal; KEEP its output.
    fn spawn(mut command: Command, rows: u16, cols: u16, keep: bool) -> Self {
        use std::os::fd::AsRawFd;
        use std::os::unix::process::CommandExt;
        let (master, slave) = open_pty(rows, cols);
        let slave_fd = slave.as_raw_fd();
        command
            .stdin(std::process::Stdio::from(slave.try_clone().unwrap()))
            .stdout(std::process::Stdio::from(slave.try_clone().unwrap()))
            .stderr(std::process::Stdio::from(slave.try_clone().unwrap()));
        // SAFETY: setsid and the TIOCSCTTY ioctl are async-signal-safe.
        unsafe {
            command.pre_exec(move || {
                libc::setsid();
                libc::ioctl(slave_fd, libc::TIOCSCTTY as _, 0);
                Ok(())
            });
        }
        let child = command.spawn().unwrap();
        Self {
            child,
            status: None,
            master,
            slave,
            output: keep.then(Vec::new),
        }
    }

    /// Wait up to MILLISECONDS for the session to write to the terminal
    /// and read what it wrote, so that it never blocks on a full one.
    fn pump(&mut self, milliseconds: u8) {
        use std::os::fd::AsRawFd;
        let master = self.master.as_raw_fd();
        let mut fds = libc::pollfd {
            fd: master,
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: FDS is one valid pollfd.
        if unsafe { libc::poll(&mut fds, 1, milliseconds.into()) } <= 0 {
            return;
        }
        let mut buffer = [0u8; 65536];
        // SAFETY: BUFFER is writable for its length.
        let n = unsafe { libc::read(master, buffer.as_mut_ptr().cast(), buffer.len()) };
        match usize::try_from(n) {
            Ok(n) if n > 0 => {
                if let Some(output) = &mut self.output {
                    output.extend_from_slice(&buffer[..n]);
                }
            }
            // Readable with nothing to read: do not spin.
            _ => std::thread::sleep(std::time::Duration::from_millis(milliseconds.into())),
        }
    }

    /// Whether the session's program has exited.
    fn exited(&mut self) -> bool {
        if self.status.is_none() {
            self.status = self.child.try_wait().unwrap();
        }
        self.status.is_some()
    }

    /// Whether every thread of the session's program and of the processes
    /// descended from it is asleep (in a wait it can be woken from, or
    /// stopped); None when no such thread is left.
    fn asleep(&self) -> Option<bool> {
        let root = self.child.id();
        let mut asleep = None;
        if !walk_tasks(root, &mut asleep) {
            // A kernel that does not list a task's children: every
            // process's parent.
            asleep = None;
            let mut parents = std::collections::HashMap::new();
            for entry in std::fs::read_dir("/proc").into_iter().flatten().flatten() {
                if let Some(pid) = entry.file_name().to_str().and_then(|n| n.parse().ok())
                    && let Some(parent) = parent_of(pid)
                {
                    parents.insert(pid, parent);
                }
            }
            for &pid in parents.keys() {
                let mut ancestor = pid;
                while ancestor != root && ancestor > 1 {
                    ancestor = parents.get(&ancestor).copied().unwrap_or(0);
                }
                if ancestor == root {
                    note_tasks(pid, &mut asleep);
                }
            }
        }
        asleep
    }

    /// How many typed bytes the session has not read.  What is written to
    /// the master reaches the slave's line discipline from a kernel work
    /// queue, some time after write returns; poll on the slave waits for
    /// that work (n_tty_poll's tty_buffer_flush_work), so by the time it
    /// answers every byte typed is either counted here or was read -- or
    /// was the interrupt character, whose signal has then been sent, and
    /// the session's waits woken.
    fn unread(&self) -> usize {
        use std::os::fd::AsRawFd;
        let slave = self.slave.as_raw_fd();
        let mut fds = libc::pollfd {
            fd: slave,
            events: libc::POLLIN,
            revents: 0,
        };
        let mut count: libc::c_int = 0;
        // SAFETY: FDS is one valid pollfd, COUNT a valid int for
        // FIONREAD's answer.
        unsafe {
            libc::poll(&mut fds, 1, 0);
            libc::ioctl(slave, libc::FIONREAD, &mut count);
        }
        usize::try_from(count).unwrap_or(0)
    }

    /// Whether the session is idle: nothing typed is unread and its
    /// processes all sleep (or are gone).
    fn idle(&self) -> bool {
        self.unread() == 0 && self.asleep().unwrap_or(true)
    }

    /// The processor time the terminal's foreground process group's
    /// leader has used, in clock ticks, if that can be told.
    fn ticks_used(&self) -> Option<u64> {
        use std::os::fd::AsRawFd;
        // SAFETY: MASTER is an open terminal.
        let group = unsafe { libc::tcgetpgrp(self.master.as_raw_fd()) };
        let stat = std::fs::read_to_string(format!("/proc/{group}/stat")).ok()?;
        let mut fields = stat[stat.rfind(')')? + 1..].split_whitespace();
        let user = fields.nth(11)?.parse::<u64>().ok()?;
        let system = fields.next()?.parse::<u64>().ok()?;
        Some(user + system)
    }

    /// Let the session be idle for SECONDS: the time it is busy, or has
    /// typed bytes left to read, does not count.
    fn pause(&mut self, seconds: f64) {
        let need = std::time::Duration::from_secs_f64(seconds);
        let start = std::time::Instant::now();
        let mut idle = std::time::Duration::ZERO;
        let (mut last, mut was) = (start, self.idle());
        while !((was && idle >= need) || self.exited()) {
            self.pump(5);
            let now = std::time::Instant::now();
            let is = self.idle();
            if is && was {
                idle += now - last;
            }
            (last, was) = (now, is);
            assert!(
                now - start < need + Self::BUSY_LIMIT,
                "the session was not idle {seconds} s within {:?}: \
                 a step typed at a session that works is `busy'",
                need + Self::BUSY_LIMIT
            );
        }
    }

    /// Let SECONDS of wall-clock time pass from when the session has read
    /// the step before, and until it has run two clock ticks since or
    /// sleeps: the command that step began is under way.
    fn pause_busy(&mut self, seconds: f64) {
        let before = self.ticks_used();
        let limit = std::time::Instant::now() + Self::BUSY_LIMIT;
        while self.unread() > 0 && !self.exited() && std::time::Instant::now() < limit {
            self.pump(2);
        }
        let end = std::time::Instant::now() + std::time::Duration::from_secs_f64(seconds);
        loop {
            let now = std::time::Instant::now();
            if self.exited() || now >= limit {
                return;
            }
            let under_way = match (before, self.ticks_used()) {
                (Some(before), Some(used)) => used >= before + 2,
                _ => true,
            };
            if now >= end && (under_way || self.idle()) {
                return;
            }
            self.pump(5);
        }
    }

    /// Type BYTES.
    fn type_bytes(&mut self, bytes: &[u8]) {
        use std::os::fd::AsRawFd;
        let mut rest = bytes;
        while !rest.is_empty() {
            // SAFETY: REST is readable for its length.
            let n =
                unsafe { libc::write(self.master.as_raw_fd(), rest.as_ptr().cast(), rest.len()) };
            let Ok(n) = usize::try_from(n) else {
                return;
            };
            rest = &rest[n..];
            if !rest.is_empty() {
                self.pump(1);
            }
        }
    }

    /// Type INPUT's steps, each a pause and then bytes, the first after
    /// SETTLE (or BLIND_SETTLE) seconds more.  A pause is that many seconds of the session
    /// being idle (`pause'); a `busy' one, that many seconds of the wall
    /// clock after the session read the step before (`pause_busy'), for
    /// bytes meant to arrive while a command runs.
    fn steps(&mut self, input: &[(f64, &[u8])]) {
        if input.is_empty() {
            return;
        }
        self.pause(if Path::new("/proc/self/task").is_dir() {
            Self::SETTLE
        } else {
            Self::BLIND_SETTLE
        });
        for &(pause, bytes) in input {
            if pause.is_sign_negative() {
                self.pause_busy(-pause);
            } else {
                self.pause(pause);
            }
            if self.exited() {
                return;
            }
            self.type_bytes(bytes);
        }
    }

    /// Wait for the session's program to exit, killing it after
    /// EXIT_LIMIT; what it wrote to the terminal, if kept, and its exit
    /// status (None when killed, by a signal of its own or this one).
    fn finish(mut self) -> (Vec<u8>, Option<i32>) {
        let deadline = std::time::Instant::now() + Self::EXIT_LIMIT;
        while !self.exited() {
            if std::time::Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                break;
            }
            self.pump(20);
        }
        // What it wrote before it went.
        loop {
            let before = self.output.as_ref().map_or(0, Vec::len);
            self.pump(20);
            if self.output.as_ref().map_or(0, Vec::len) == before {
                break;
            }
        }
        let code = self.status.and_then(|status| status.code());
        (self.output.take().unwrap_or_default(), code)
    }
}

/// Note in ASLEEP whether the threads of process PID all sleep -- a
/// zombie has none left to run -- and return its task directories.
#[cfg(unix)]
fn note_tasks(pid: u32, asleep: &mut Option<bool>) -> Vec<std::path::PathBuf> {
    let mut tasks = Vec::new();
    for task in std::fs::read_dir(format!("/proc/{pid}/task"))
        .into_iter()
        .flatten()
        .flatten()
    {
        let path = task.path();
        // The state follows the command's name.
        if let Ok(stat) = std::fs::read_to_string(path.join("stat"))
            && let Some(close) = stat.rfind(')')
            && let Some(state) = stat[close + 1..].trim_start().chars().next()
            && !matches!(state, 'Z' | 'X' | 'x')
        {
            let sleeping = matches!(state, 'S' | 'I' | 'T' | 't');
            *asleep = Some(asleep.unwrap_or(true) && sleeping);
        }
        tasks.push(path);
    }
    tasks
}

/// note_tasks for PID and its descendants; false if the kernel does not
/// say which they are.
#[cfg(unix)]
fn walk_tasks(pid: u32, asleep: &mut Option<bool>) -> bool {
    for task in note_tasks(pid, asleep) {
        match std::fs::read_to_string(task.join("children")) {
            Ok(children) => {
                for child in children.split_whitespace() {
                    if let Ok(child) = child.parse()
                        && !walk_tasks(child, asleep)
                    {
                        return false;
                    }
                }
            }
            // The task gone meanwhile, or a kernel without the file.
            Err(_) if task.exists() => return false,
            Err(_) => {}
        }
    }
    true
}

/// Process PID's parent.
#[cfg(unix)]
fn parent_of(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // After the command's name: state, parent.
    stat[stat.rfind(')')? + 1..]
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn without_primitive_frames(texts: &mut [String]) {
    let names = texts
        .iter()
        .flat_map(|text| text.lines())
        .filter_map(frame_function)
        .collect::<std::collections::BTreeSet<_>>();
    if names.is_empty() {
        return;
    }
    let query = format!(
        "(dolist (name '({})) (when (and (fboundp name) (subr-primitive-p (indirect-function name))) (princ name) (terpri)))",
        names.iter().cloned().collect::<Vec<_>>().join(" ")
    );
    let answer = Command::new(oracle())
        .args(["-Q", "--batch", "--eval", &query])
        .output()
        .unwrap();
    assert!(
        answer.status.success(),
        "{}",
        String::from_utf8_lossy(&answer.stderr)
    );
    let primitives = String::from_utf8_lossy(&answer.stdout)
        .lines()
        .map(str::to_owned)
        .collect::<std::collections::BTreeSet<_>>();
    for text in texts.iter_mut() {
        *text = text
            .lines()
            .filter(|line| !frame_function(line).is_some_and(|name| primitives.contains(&name)))
            .map(|line| format!("{line}\n"))
            .collect();
    }
}

/// The function of a backtrace frame line ("  name(args)"), when the
/// name is a plain symbol.
fn frame_function(line: &str) -> Option<String> {
    let rest = line.strip_prefix("  ")?;
    let name = &rest[..rest.find('(')?];
    (!name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '*' | '+' | '/' | ':')))
    .then(|| name.to_string())
}

/// `#<bytecode 0x...>' in GNU's backtrace is cl-print's `%#x' of the
/// object's `sxhash', which mixes in object addresses; `format' prints a
/// negative one as `-0x...', so either sign becomes the one token.
fn replace_addresses(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(index) = rest.find("0x") {
        let before = &rest[..index];
        out.push_str(before.strip_suffix('-').unwrap_or(before));
        out.push_str("0xADDR");
        let after = &rest[index + 2..];
        let digits = after
            .find(|c: char| !c.is_ascii_hexdigit())
            .unwrap_or(after.len());
        rest = &after[digits..];
    }
    out.push_str(rest);
    out
}

/// A pseudo-terminal's number (`/dev/pts/N') is whichever the system had
/// free; a message naming one names it as `/dev/pts/N'.
fn replace_pty_numbers(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(index) = rest.find("/dev/pts/") {
        out.push_str(&rest[..index + "/dev/pts/".len()]);
        let after = &rest[index + "/dev/pts/".len()..];
        let digits = after
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(after.len());
        if digits > 0 {
            out.push('N');
        }
        rest = &after[digits..];
    }
    out.push_str(rest);
    out
}

type Run = (String, String, Option<i32>);

/// Both editors' runs, with the frames of C primitives dropped.
fn both(corpus: &Corpus, args: &[&str]) -> (Run, Run) {
    let (expected_out, expected_err, expected_status) = corpus.run(&oracle(), args);
    let (actual_out, actual_err, actual_status) = corpus.run(emaxx(), args);
    let mut texts = [expected_out, expected_err, actual_out, actual_err];
    without_primitive_frames(&mut texts);
    let [expected_out, expected_err, actual_out, actual_err] = texts;
    (
        (actual_out, actual_err, actual_status),
        (expected_out, expected_err, expected_status),
    )
}

fn assert_same(corpus: &Corpus, args: &[&str]) {
    let (actual, expected) = both(corpus, args);
    assert_eq!(
        actual, expected,
        "Emaxx (left) and GNU (right) differ for arguments {args:?}"
    );
}

#[test]
fn c_owned_switches_and_startup_arguments_agree_with_gnu() {
    let corpus = Corpus::new();
    let probe = corpus.probe();
    let script = corpus.script();
    let cases: Vec<Vec<&str>> = vec![
        // Switches emacs.c consumes, in every spelling and abbreviation.
        vec!["--script", &script],
        vec!["-x", &script],
        vec!["-x"],
        vec!["-batch", "-nl", "--eval", "(princ \"hi\")"],
        vec![
            "--batch",
            "-chdir",
            "/nonexistent",
            "--eval",
            "(princ \"hi\")",
        ],
        vec![
            "--batch",
            "--chdir=/tmp",
            "--eval",
            "(princ default-directory)",
        ],
        vec!["--batch", "-t", "/dev/null", "--eval", "(princ \"hi\")"],
        vec!["--batch", "-t", "/nonexistent", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--module-assertions", "--eval", "(princ \"hi\")"],
        // `--display=NAME' is not here: the oracle is an X build, whose
        // emacs.c rewrites it to `-d NAME' inside `#ifdef HAVE_X_WINDOWS';
        // Emaxx, like a `--without-x' build, leaves it to startup.el.
        vec!["--batch", "-d", "foo", "--eval", "(princ \"hi\")"],
        vec!["-nw", "--batch", "--eval", "(princ \"hi\")"],
        vec!["--no-windows", "--batch", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--no-site-lisp", "--eval", "(princ \"hi\")"],
        vec![
            "--batch",
            "-nsl",
            "-nw",
            "-no-build-details",
            "-Q",
            "-Q",
            "-l",
            &probe,
        ],
        vec![
            "--batch",
            "--fg-daemon=x",
            "--eval",
            "(princ (list (daemonp) \"hi\"))",
        ],
        vec!["--batch", "--temacs=foo", "--eval", "(princ \"hi\")"],
        vec![
            "--batch",
            "--dump-file",
            "/nonexistent",
            "--eval",
            "(princ \"hi\")",
        ],
        vec!["--batch", "--seccomp", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--eval"],
        vec![
            "--batch",
            "--no-comp-spawn",
            "-Q",
            "--eval",
            "(princ noninteractive)",
        ],
        vec![
            "--batch",
            "-no-comp-spawn",
            "-Q",
            "--eval",
            "(princ comp-no-spawn)",
        ],
        // Abbreviations: unambiguous ones are the option, ambiguous ones
        // are sort_args's stderr note and startup.el's error.
        vec!["--batch", "--no-i", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--no", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--quick=1", "--eval", "(princ \"hi\")"],
        // Unknown options are startup.el's errors, with its backtrace.
        vec!["--batch", "--bogus", "--eval", "(princ \"hi\")"],
        vec!["--batch", "-b", "--eval", "(princ \"hi\")"],
        vec!["--batch", "-bogus", "--eval", "(princ \"hi\")"],
        vec!["--batch", "-no-loadup", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--scriptload", &script],
        // Priority sorting, repeated options, "--", option values.
        vec!["--eval", "(princ \"hi\")", "--batch"],
        vec!["--batch", "--eval", "(princ \"hi\")", "--", "--batch"],
        vec!["-batch", "-l", &probe, "--", "-Q", "foo"],
        vec!["-batch", "-q", "-l", &probe, "foo", "bar"],
        vec!["-batch", "-L", "/tmp", "-L", ":/usr", "-l", &probe],
        vec!["-batch", "-l", &probe, "-kill"],
        vec![
            "-batch",
            "-no-site-file",
            "-no-init-file",
            "-nbc",
            "-l",
            &probe,
        ],
        vec!["-batch", "--init-directory=/tmp", "-l", &probe],
        vec!["-batch", "-u", "nobody", "-l", &probe],
        vec!["-batch", "-f", "emacs-version"],
        vec!["-batch", "--funcall=emacs-version"],
        vec!["-batch", "-execute", "(princ \"exec\")"],
        vec!["-batch", "--eval="],
        vec![
            "--batch",
            "--debug-init",
            "--iconic",
            "--eval",
            "(princ \"hi\")",
        ],
        vec![
            "--batch",
            "-Q",
            "--eval",
            "(princ (list site-run-file init-file-user inhibit-x-resources))",
        ],
        vec![
            "--batch",
            "--eval",
            "(princ (list (daemonp) (boundp 'comp-no-spawn) system-name))",
        ],
        vec![
            "--batch",
            "--no-build-details",
            "--eval",
            "(princ (list system-name (system-name)))",
        ],
    ];
    for case in &cases {
        assert_same(&corpus, case);
    }
}

#[test]
fn help_text_is_emacs_c_usage_message() {
    let corpus = Corpus::new();
    assert_same(&corpus, &["--help"]);
    assert_same(&corpus, &["-help"]);
    assert_same(&corpus, &["--batch", "--he"]);
    // `--version' wins over `--help' and prints each binary's own
    // "Development version" line (its revision and build date, which
    // agree only when both were built the same day): compare without it,
    // as `version_report_is_emacs_c_main_s' does.
    let args = ["--help", "--version"];
    let ((actual_out, actual_err, actual_status), (expected_out, expected_err, expected_status)) =
        both(&corpus, &args);
    assert_eq!((actual_err, actual_status), (expected_err, expected_status));
    let strip = |text: &str| {
        text.lines()
            .filter(|line| !line.starts_with("Development version "))
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(
        strip(&actual_out),
        strip(&expected_out),
        "arguments {args:?}"
    );
}

#[test]
fn version_report_is_emacs_c_main_s() {
    let corpus = Corpus::new();
    for args in [
        vec!["--version"],
        vec!["-version", "--batch", "--eval", "(princ \"hi\")"],
        vec!["--batch", "--vers"],
        vec!["--batch", "--fingerprint", "--version"],
    ] {
        let (expected_out, expected_err, expected_status) = corpus.run(&oracle(), &args);
        let (actual_out, actual_err, actual_status) = corpus.run(emaxx(), &args);
        assert_eq!((actual_err, actual_status), (expected_err, expected_status));
        // The "Development version" line names each binary's own
        // repository revision and build date; its shape must agree.
        let strip = |text: &str| {
            text.lines()
                .filter(|line| !line.starts_with("Development version "))
                .collect::<Vec<_>>()
                .join("\n")
        };
        assert_eq!(
            strip(&actual_out),
            strip(&expected_out),
            "arguments {args:?}"
        );
        let development = |text: &str| {
            text.lines()
                .find(|line| line.starts_with("Development version "))
                .map(|line| {
                    line.ends_with('.')
                        && line.contains(" on ")
                        && line.contains(" branch; build date ")
                })
        };
        assert_eq!(development(&actual_out), development(&expected_out));
    }
}

#[test]
#[cfg(unix)]
fn dumped_fingerprint_survives_copying_and_resigning_the_executable() {
    let corpus = Corpus::new();
    // Dumped native units are relative to each executable directory.
    // Mirror their relative layout under the corpus without changing either
    // editor's original executable, dump, or native libraries.
    let native_roots = [
        oracle().parent().unwrap().join("../native-lisp"),
        emaxx::compat::configured_gnu_source_root().join("native-lisp"),
    ]
    .map(|path| path.canonicalize().unwrap())
    .into_iter()
    .collect::<std::collections::BTreeSet<_>>();
    for native in native_roots {
        let native_link = corpus.directory.join(native.strip_prefix("/").unwrap());
        std::fs::create_dir_all(native_link.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(&native, &native_link).unwrap();
    }
    for (name, binary) in [("gnu", oracle()), ("emaxx", emaxx().to_path_buf())] {
        let expected = corpus.run(&binary, &["--fingerprint"]);
        assert_eq!(expected.2, Some(0), "{name}: {expected:?}");
        let original = binary.canonicalize().unwrap();
        let copied = corpus
            .directory
            .join(original.strip_prefix("/").unwrap())
            .with_file_name(format!("{name}-copied"));
        std::fs::create_dir_all(copied.parent().unwrap()).unwrap();
        std::fs::copy(&binary, &copied).unwrap();
        // Change the file's digest while preserving its executable format.
        // GNU's embedded build fingerprint must still identify its dump.
        #[cfg(not(target_os = "macos"))]
        {
            use std::io::Write;
            std::fs::OpenOptions::new()
                .append(true)
                .open(&copied)
                .unwrap()
                .write_all(b"build fingerprint regression\n")
                .unwrap();
        }
        #[cfg(target_os = "macos")]
        {
            let signed = Command::new("codesign")
                .args(["--force", "--sign", "-"])
                .args(["--identifier", &format!("fingerprint-regression-{name}")])
                .arg(&copied)
                .output()
                .unwrap();
            assert!(signed.status.success(), "codesign: {signed:?}");
        }
        assert!(std::fs::read(&copied).unwrap() != std::fs::read(&binary).unwrap());
        let image = binary.with_extension("pdmp");
        assert!(image.is_file(), "missing image {}", image.display());
        let actual = corpus.run(
            &copied,
            &["--dump-file", image.to_str().unwrap(), "--fingerprint"],
        );
        assert_eq!(actual, expected, "{name} must retain its build fingerprint");
    }
}

#[test]
fn fingerprint_is_the_executable_s_own() {
    let corpus = Corpus::new();
    let (out, err, status) = corpus.run(emaxx(), &["--fingerprint"]);
    let (expected_out, expected_err, expected_status) = corpus.run(&oracle(), &["--fingerprint"]);
    assert_eq!((err, status), (expected_err, expected_status));
    let hex = |text: &str| {
        text.len() == expected_out.len()
            && text.ends_with('\n')
            && text.trim_end().chars().all(|c| c.is_ascii_hexdigit())
    };
    assert!(hex(&out), "{out:?}");
    assert!(hex(&expected_out), "{expected_out:?}");
}

#[test]
fn script_with_equals_rewrites_the_argument_before_it_like_emacs_c() {
    // emacs.c's FIXME: `--script=FILE' replaces the argument before the
    // option with `-scriptload' -- here argv[0] itself -- and un-skips two
    // positions, so startup.el sees the option unchanged and rejects it.
    // The oracle's invocation name is then `-scriptload', which its
    // installation-layout warnings (no Emaxx counterpart) mention on
    // stderr before that error, so only the error and the status agree.
    let corpus = Corpus::new();
    let script = format!("--script={}", corpus.script());
    let ((actual_out, actual_err, actual_status), (expected_out, expected_err, expected_status)) =
        both(&corpus, &[&script]);
    assert_eq!((actual_out, actual_status), (expected_out, expected_status));
    let error_line = |text: &str| {
        text.lines()
            .find(|line| line.starts_with("Unknown option"))
            .map(str::to_owned)
    };
    assert_eq!(error_line(&actual_err), error_line(&expected_err));
    assert_eq!(
        error_line(&actual_err).as_deref(),
        Some("Unknown option `--script=CORPUS/script.el'")
    );
}

#[test]
fn open_file_limit_is_init_process_emacs_s() {
    // process.c:init_process_emacs lowers the soft RLIMIT_NOFILE to
    // FD_SETSIZE for Emacs itself; a child made through posix_spawn
    // (call-process, a pipe process) keeps that limit, and one made
    // through a pty's vfork gets the limit Emacs started with back
    // (callproc.c:child_setup's restore_nofile_limit).
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(let ((own (with-temp-buffer
             (insert-file-contents "/proc/self/limits")
             (re-search-forward "^Max open files +\\([0-9]+\\|unlimited\\)")
             (match-string 1)))
      (child (lambda (type)
               (let* ((buf (generate-new-buffer "out"))
                      (p (make-process :name "l" :buffer buf :sentinel #'ignore
                                       :command '("sh" "-c" "ulimit -Sn")
                                       :connection-type type)))
                 (while (process-live-p p) (accept-process-output p 0.05))
                 (accept-process-output nil 0.05)
                 (with-current-buffer buf (string-trim (buffer-string)))))))
  (princ (format "%s %s %s %s\n" own
                 (with-temp-buffer (call-process "sh" nil t nil "-c" "ulimit -Sn")
                                   (string-trim (buffer-string)))
                 (funcall child 'pipe) (funcall child 'pty))))"#,
        ],
    );
}

#[test]
fn profiler_is_profiler_c_s() {
    // profiler.c: the start and stop protocol and its errors, a CPU log of
    // a busy loop (each key a vector of `profiler-max-stack-depth'
    // functions, innermost first, padded with nil), a full log's eviction
    // into `Discarded Samples', the memory profiler's call stacks and its
    // `Automatic GC' entry, and `function-equal'.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (defun pp-work (n) (let ((i 0)) (while (< i n) (setq i (1+ i)))))
  (defun pp-keys (log)
    (let (keys) (maphash (lambda (k v) (push (cons (append k nil) v) keys)) log) keys))
  (let (out)
    (dolist (interval '(0 -5 1.5 nil))
      (push (condition-case e (profiler-cpu-start interval) (error e)) out))
    (push (condition-case e (profiler-cpu-start (expt 2 70)) (error e)) out)
    (push (profiler-cpu-running-p) out)
    (push (profiler-cpu-start 1000000) out)
    (push (condition-case e (profiler-cpu-start 1000000) (error e)) out)
    (push (profiler-cpu-running-p) out)
    (pp-work 3000000)
    (let ((keys (pp-keys (profiler-cpu-log))))
      (push (profiler-cpu-running-p) out)
      (push (seq-uniq (mapcar (lambda (k) (length (car k))) keys)) out)
      (push (seq-every-p (lambda (k) (and (natnump (cdr k)) (> (cdr k) 0))) keys) out)
      (push (and (seq-find (lambda (k) (equal (seq-take (car k) 4) '(< while let pp-work))) keys) t)
            out)
      (push (seq-every-p (lambda (k) (let ((tail (memq nil (car k))))
                                       (seq-every-p #'null tail)))
                         keys)
            out))
    (push (profiler-cpu-stop) out)
    (push (profiler-cpu-stop) out)
    (push (profiler-cpu-running-p) out)
    (push (hash-table-p (profiler-cpu-log)) out)
    (let ((profiler-log-size 3) (profiler-max-stack-depth 2))
      (profiler-cpu-start 100000)
      (dotimes (_ 5)
        (pp-work 200000)
        (let ((i 0)) (while (< i 200000) (setq i (+ i 1))))
        (let ((i 0)) (while (< i 200000) (setq i (- i -1))))
        (let ((i 0)) (while (< i 200000) (setq i (1+ i)) (car nil))))
      (let ((keys (pp-keys (profiler-cpu-log))))
        (profiler-cpu-stop)
        (push (seq-uniq (mapcar (lambda (k) (length (car k))) keys)) out)
        (push (and (assoc '(Discarded\ Samples nil) keys) t) out)
        (push (<= (length (seq-remove (lambda (k) (memq (caar k) '(Discarded\ Samples Automatic\ GC))) keys)) 3) out)))
    (push (condition-case e (progn (profiler-memory-start) (profiler-memory-start)) (error e)) out)
    (push (profiler-memory-running-p) out)
    (let ((l nil)) (dotimes (_ 300000) (push (make-string 10 ?a) l)) (setq l nil))
    (garbage-collect)
    (let ((keys (pp-keys (profiler-memory-log))))
      (push (profiler-memory-running-p) out)
      (push (and (seq-find (lambda (k) (eq (caar k) 'make-string)) keys) t) out)
      (push (and (assoc '(Automatic\ GC nil) keys) t) out)
      (push (and (seq-find (lambda (k) (eq (caar k) 'garbage-collect)) keys) t) out))
    (push (list (profiler-memory-stop) (profiler-memory-stop) (profiler-memory-running-p)) out)
    (push (list (function-equal 'car 'car)
                (function-equal (lambda () 1) (lambda () 1))
                (let ((f (lambda (x) (lambda () x)))) (function-equal (funcall f 1) (funcall f 2))))
          out)
    (princ (format "%S\n" (nreverse out)))))"#,
        ],
    );
}

#[test]
fn the_cpu_profilers_call_tree_names_each_frame_kind_as_gnus_does() {
    // profiler.c's SIGPROF handler records the backtrace it interrupts
    // (handle_profiler_signal, add_sample, record_backtrace, with
    // eval.c:get_backtrace's functions, innermost first): a native
    // function's busy loop, called from byte code called from an
    // interpreted function, is filed under the native function, the byte
    // code and the interpreted function's own frames (eval_sub's records
    // of `+', `setq', `progn', `while' and `let'), at a 1 ms interval.
    let corpus = Corpus::new();
    let program = corpus.write(
        "profiler-call-tree.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-native (n) (let ((i 0) (s 0)) (while (< i n) (setq s (+ s (* i i)) i (1+ i))) s))
(native-compile 'zz-native)
(defun zz-bc (n) (let ((s 0) (k 0)) (while (< k 20) (setq s (+ s (zz-native n)) k (1+ k))) s))
(byte-compile 'zz-bc)
(defun zz-interp (n) (let ((s 0) (k 0)) (while (< k 10) (setq s (+ s (zz-bc n)) k (1+ k))) s))
(defun zz-upto (key)
  (let (out (i 0) (done nil))
    (while (and (not done) (< i (length key)))
      (push (aref key i) out)
      (when (eq (aref key i) 'zz-interp) (setq done t))
      (setq i (1+ i)))
    (and done (nreverse out))))
(garbage-collect)
(profiler-cpu-start 1000000)
(zz-interp 300000)
(let ((log (profiler-cpu-log)) traces)
  (profiler-cpu-stop)
  (maphash (lambda (key _) (let ((tr (zz-upto key)))
                             (when (and tr (eq (car tr) 'zz-native)) (cl-pushnew tr traces :test #'equal))))
           log)
  (prin1 (sort traces (lambda (a b) (string< (format "%S" a) (format "%S" b))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_cpu_profile_of_a_recursion_past_the_backtraces_growth_files_its_frames() {
    // Byte-code recursion to 500 and on to 16000 levels under the CPU
    // profiler at a 0.1 ms interval: the backtrace grows (eval.c's
    // grow_specpdl_allocation) while samples are taken, and every sample
    // whose innermost function is the recursion's is filed under its
    // frames down to the driver, sixteen of them (profiler-max-stack-depth)
    // where the recursion is deep enough.
    let corpus = Corpus::new();
    let program = corpus.write(
        "profiler-growth.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-spin (n) (let ((i 0)) (while (< i n) (setq i (1+ i))) i))
(defun zz-rec (n w) (zz-spin w) (if (> n 0) (1+ (zz-rec (1- n) w)) (zz-spin (* 50 w))))
(defun zz-grow (depth w) (zz-rec depth w))
(byte-compile 'zz-spin) (byte-compile 'zz-rec) (byte-compile 'zz-grow)
(setq max-lisp-eval-depth 40000)
(profiler-cpu-start 100000)
(dolist (depth '(500 1000 2000 4000 8000 16000)) (zz-grow depth 400))
(let ((log (profiler-cpu-log)) (deep nil) (ok t) (n 0))
  (profiler-cpu-stop)
  (maphash (lambda (key _)
             (when (memq (aref key 0) '(zz-spin zz-rec))
               (setq n (1+ n))
               (let ((i (if (eq (aref key 0) 'zz-spin) 1 0)))
                 (while (and (< i (length key)) (eq (aref key i) 'zz-rec)) (setq i (1+ i)))
                 (cond ((= i (length key)) (setq deep t))
                       ((not (eq (aref key i) 'zz-grow)) (setq ok (list 'bad key)))))))
           log)
  (prin1 (list (> n 0) deep ok)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn the_memory_profiler_files_each_allocation_under_its_backtrace() {
    // profiler.c:malloc_probe records the backtrace at the allocation: a
    // native function's strings under the native function (native code
    // calls make-string with no record of its own), byte code's vectors
    // under the record Bcall writes for make-vector, an interpreted
    // function's bool-vectors under eval_sub's records; no collection on
    // the way.
    let corpus = Corpus::new();
    let program = corpus.write(
        "profiler-memory-pattern.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-m-native (n) (let (r (i 0)) (while (< i n) (setq r (make-string 3000 ?a) i (1+ i))) r))
(native-compile 'zz-m-native)
(defun zz-m-bc (n) (let (r (i 0)) (while (< i n) (setq r (make-vector 500 nil) i (1+ i))) (zz-m-native n) r))
(byte-compile 'zz-m-bc)
(defun zz-m-interp (n) (zz-m-bc n) (let (r (i 0)) (while (< i n) (setq r (make-bool-vector 30000 nil) i (1+ i))) r))
(defun zz-upto (key)
  (let (out (i 0) (done nil))
    (while (and (not done) (< i (length key)))
      (push (aref key i) out)
      (when (eq (aref key i) 'zz-m-interp) (setq done t))
      (setq i (1+ i)))
    (and done (nreverse out))))
(garbage-collect)
(let ((gc-cons-threshold most-positive-fixnum))
  (profiler-memory-start)
  (zz-m-interp 20)
  (profiler-memory-stop))
(let (traces)
  (maphash (lambda (key _) (let ((tr (zz-upto key)))
                             (when (and tr (memq (car tr) '(make-string make-vector make-bool-vector zz-m-native)))
                               (cl-pushnew tr traces :test #'equal))))
           (profiler-memory-log))
  (prin1 (sort traces (lambda (a b) (string< (format "%S" a) (format "%S" b))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_cpu_sample_taken_during_a_collection_counts_under_automatic_gc() {
    // profiler.c:add_sample: a sample whose backtrace's top is
    // garbage_collect's `Automatic GC' record goes to the log's GC count
    // (exported as [Automatic\ GC nil]), never under a trace; forty
    // collections of a heap with 400000 live conses at a 0.2 ms interval.
    let corpus = Corpus::new();
    let program = corpus.write(
        "profiler-collection.el",
        r##";;; -*- lexical-binding: t -*-
(defvar zz-keep (let (l) (dotimes (i 400000) (push (cons i (make-string 8 ?a)) l)) l))
(defun zz-collect (n) (dotimes (_ n) (garbage-collect)))
(byte-compile 'zz-collect)
(profiler-cpu-start 200000)
(zz-collect 40)
(let ((log (profiler-cpu-log)) (gc 0) (inside nil))
  (profiler-cpu-stop)
  (maphash (lambda (key count)
             (if (equal key [Automatic\ GC nil]) (setq gc count)
               (when (memq 'Automatic\ GC (append key nil)) (setq inside key))))
           log)
  (prin1 (list (> gc 0) inside)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn the_cpu_profiler_files_a_lisp_threads_samples_under_its_own_backtrace() {
    // A Lisp thread runs while the CPU profiler runs.  The main thread's
    // samples are filed under its frames, and none under the other's
    // (profiler.c reads current_thread's backtrace).  GNU's timer counts
    // the CPU time of the OS thread that started it
    // (CLOCK_THREAD_CPUTIME_ID), and GNU runs each Lisp thread on an OS
    // thread of its own, so GNU 30.2 takes no sample while the made thread
    // runs: its last line is nil.  Emaxx runs every Lisp thread on the one
    // OS thread, whose clock goes on: its samples of the made thread are
    // filed under that thread's backtrace alone, the thread's function at
    // its bottom.  The made thread stops the profiler as its last act:
    // thread.c's run_thread sets current_thread to NULL before the main
    // thread takes the global lock back, and a SIGPROF in that gap
    // crashes GNU 30.2 in backtrace_top (eval.c:174), in 3 of 686 runs
    // here; profiler-cpu-stop sets SIGPROF to SIG_IGN, which closes the
    // gap.
    let corpus = Corpus::new();
    let program = corpus.write(
        "profiler-lisp-thread.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-t-leaf (i) (* i 2))
(defun zz-t-work (n) (let ((i 0)) (while (< i n) (zz-t-leaf i) (setq i (1+ i)))))
(defun zz-t-main (n) (zz-t-work n))
(defun zz-t-body () (zz-t-work 2000000) (profiler-cpu-stop) 'done)
(byte-compile 'zz-t-leaf) (byte-compile 'zz-t-work) (byte-compile 'zz-t-main) (byte-compile 'zz-t-body)
(profiler-cpu-start 500000)
(let* ((th (make-thread #'zz-t-body "zz")))
  (zz-t-main 2000000)
  (prin1 (thread-join th)))
(terpri)
(let ((log (profiler-cpu-log)) (main nil) (mixed nil) (thread nil))
  (profiler-cpu-stop)
  (maphash (lambda (key _)
             (let ((k (append key nil)))
               (when (and (memq 'zz-t-work k) (memq 'zz-t-main k)) (setq main t))
               (when (and (memq 'zz-t-work k) (memq 'zz-t-body k)
                          (null (nth (1+ (seq-position k 'zz-t-body)) k)))
                 (setq thread t))
               (when (and (memq 'zz-t-body k) (memq 'zz-t-main k)) (setq mixed k))))
           log)
  (prin1 (list main mixed))
  (terpri)
  (prin1 thread))
(terpri)
"##,
    );
    let (actual, expected) = both(&corpus, &["--batch", "-Q", "-l", &program]);
    let (actual_lines, expected_lines) = (
        actual.0.lines().collect::<Vec<_>>(),
        expected.0.lines().collect::<Vec<_>>(),
    );
    assert_eq!(
        (&actual_lines[..2], &actual.1, actual.2),
        (&expected_lines[..2], &expected.1, expected.2),
        "Emaxx (left) and GNU (right) differ"
    );
    assert_eq!(expected_lines[2], "nil", "GNU samples no other Lisp thread");
    assert_eq!(actual_lines[2], "t", "the made thread's own samples");
}

#[test]
fn the_cpu_profiler_names_an_unevaluated_frame_by_the_head_it_was_called_with() {
    // eval.c:eval_sub records original_fun, the form's car as it was at
    // the call (record_in_backtrace (original_fun, &original_args,
    // UNEVALLED)), and profiler.c's record reads that frame's function
    // (get_backtrace): a `progn' form that replaces its own car, then
    // loops under the CPU profiler at 1 ms, is filed under `progn' alone.
    let corpus = Corpus::new();
    let program = corpus.write(
        "profiler-unevaluated-head.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-busy () (let ((s 0)) (dotimes (i 4000000) (setq s (+ s i))) s))
(defvar zz-form (list 'progn '(setcar zz-form 'zz-renamed) '(zz-busy)))
(profiler-cpu-start 1000000)
(eval zz-form)
(let ((log (profiler-cpu-log)) (names nil))
  (profiler-cpu-stop)
  (maphash (lambda (key _)
             (when (vectorp key)
               (mapc (lambda (f) (when (and (memq f '(progn zz-renamed)) (not (memq f names))) (push f names)))
                     key)))
           log)
  (prin1 (list (sort names #'string<) (car zz-form))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn backtrace_frame_reads_an_unevaluated_frame_as_its_form_was_at_the_call() {
    // eval.c:eval_sub's frame keeps original_fun and &original_args, the
    // form's car and cdr as they were at the call, and
    // backtrace_frame_apply reads them (`*backtrace_args (pdl)' for
    // UNEVALLED): `mapbacktrace' and `backtrace-frame' of a special form's
    // and a function call's frame, while the arguments evaluate, after
    // they replaced the form's car and cdr, answer the head and the
    // arguments of the call.
    let corpus = Corpus::new();
    let program = corpus.write(
        "backtrace-unevaluated-frame.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-f (&rest args) args)
(defun zz-report (names)
  (let (seen)
    (mapbacktrace (lambda (evald fn args flags)
                    (when (memq fn names) (push (list evald fn args flags) seen)))
                  'zz-report)
    (list (nreverse seen) (backtrace-frame 1 'zz-report))))
(defvar zz-sform (list 'progn
                       '(setcar zz-sform 'zz-renamed)
                       '(setcdr zz-sform (list 'zz-replaced))
                       '(zz-report '(progn zz-renamed))))
(prin1 (eval zz-sform))
(terpri)
(defvar zz-cform (list 'zz-f
                       '(setcar zz-cform 'zz-g)
                       '(setcdr zz-cform (list 9))
                       '(zz-report '(zz-f zz-g))))
(prin1 (eval zz-cform t))
(terpri)
(prin1 (list zz-sform zz-cform))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn the_debugger_reads_an_unevaluated_frame_as_its_form_was_at_the_call() {
    // eval.c:signal_or_quit enters the debugger (maybe_call_debugger,
    // call_debugger) under the frames of the error: a function call's and
    // a special form's frames, whose arguments replaced the form's car and
    // cdr before one signaled, are read by the debugger (`mapbacktrace'
    // and backtrace--frames-from-thread) with the head and the arguments
    // of the call, as eval_sub's frame keeps them.
    let corpus = Corpus::new();
    let program = corpus.write(
        "debugger-unevaluated-frame.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-f (&rest args) args)
(defvar zz-recorded nil)
(defun zz-debugger (&rest debugger-args)
  (let (frames)
    (mapbacktrace (lambda (evald fn args flags)
                    (when (memq fn '(zz-f zz-g progn zz-renamed))
                      (push (list evald fn args flags) frames)))
                  'zz-debugger)
    (push (list (car debugger-args) (nreverse frames)
                (seq-filter (lambda (frame) (memq (cadr frame) '(zz-f zz-g progn zz-renamed)))
                            (backtrace--frames-from-thread (current-thread))))
          zz-recorded))
  nil)
(defvar zz-eform (list 'zz-f
                       '(setcar zz-eform 'zz-g)
                       '(setcdr zz-eform (list 9))
                       '(error "zz boom")))
(defvar zz-sform (list 'progn
                       '(setcar zz-sform 'zz-renamed)
                       '(setcdr zz-sform nil)
                       '(car 'zz-not-a-list)))
(let ((debugger #'zz-debugger) (debug-on-error t))
  (prin1 (condition-case err (eval zz-eform t) ((debug error) (list 'caught err))))
  (terpri)
  (setq internal-when-entered-debugger -1)
  (prin1 (condition-case err (eval zz-sform t) ((debug error) (list 'caught err)))))
(terpri)
(prin1 (reverse zz-recorded))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_macros_and_a_special_forms_frames_keep_the_head_and_the_arguments_of_the_call() {
    // eval.c:eval_sub's frame of a macro call stays UNEVALLED while the
    // macro expands (apply1 (Fcdr (fun), original_args)) and while the
    // expansion is evaluated (eval_sub (exp)), and a special form's while
    // its body runs, each keeping original_fun and original_args: a
    // macro, an `if' and a `let' that replace their own form's car and cdr
    // are read by `mapbacktrace' with the head and the arguments of the
    // call, as GNU 30.2 reads them.
    let corpus = Corpus::new();
    let program = corpus.write(
        "macro-special-form-frames.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-report (names)
  (let (seen)
    (mapbacktrace (lambda (evald fn args flags)
                    (when (memq fn names) (push (list evald fn args flags) seen)))
                  'zz-report)
    (nreverse seen)))
(defvar zz-mform nil)
(defvar zz-during nil)
(defmacro zz-mac (&rest body)
  (setcar zz-mform 'zz-mac-renamed)
  (setcdr zz-mform (list 'zz-gone))
  (setq zz-during (zz-report '(zz-mac zz-mac-renamed)))
  `(progn ,@body (zz-report '(zz-mac zz-mac-renamed progn))))
(setq zz-mform (list 'zz-mac '(+ 1 2)))
(prin1 (list (eval zz-mform t) zz-during zz-mform))
(terpri)
(defvar zz-iform (list 'if
                       '(progn (setcar zz-iform 'zz-if-renamed)
                               (setcdr zz-iform (list nil 'zz-else))
                               (setq zz-during (zz-report '(if zz-if-renamed progn))))
                       ''then
                       ''else))
(prin1 (list (eval zz-iform t) zz-during zz-iform))
(terpri)
(defvar zz-lform (list 'let '((zz-x 1))
                       '(setcar zz-lform 'zz-let-renamed)
                       '(setcdr zz-lform nil)
                       '(zz-report '(let zz-let-renamed))))
(prin1 (list (eval zz-lform t) zz-lform))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn frame_or_buffer_changed_p_records_the_state_its_watchers_left() {
    // dispnew.c:Fframe_or_buffer_changed_p makes a new state vector and
    // Fset's VARIABLE to it, which runs its watchers, and only then walks
    // the frames and buffers to record them: a watcher that gives a
    // buffer a new `buffer-read-only' and marks it modified, then
    // collects, is recorded, and the next call finds nothing changed.
    // GNU prints (t ((new "nnn") t) nil); the build before recorded the
    // state it had gathered before the watcher, the old read-only value
    // freed by the collection and its cell reused, and found the buffer
    // changed again: (t ((lambda lambda lambda lambda lambda) nil) t).
    let corpus = Corpus::new();
    let program = corpus.write(
        "fbc-watcher.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e3-state nil)
(defvar e3-buffer (get-buffer-create "e3-watched"))
(with-current-buffer e3-buffer
  (setq buffer-read-only (list 'old (make-string 3 ?o))))
(add-variable-watcher
 'e3-state
 (lambda (_s _n op _w)
   (when (eq op 'set)
     (with-current-buffer e3-buffer
       (setq buffer-read-only (list 'new (make-string 3 ?n)))
       (set-buffer-modified-p t))
     (garbage-collect)
     (dotimes (_ 20000) (list 'churn (make-string 3 ?c)))
     (garbage-collect))))
(prin1 (list (frame-or-buffer-changed-p 'e3-state)
             (let ((tail (memq e3-buffer (append e3-state nil))))
               (list (nth 1 tail) (nth 2 tail)))
             (frame-or-buffer-changed-p 'e3-state)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn frame_or_buffer_changed_p_answers_t_when_its_watchers_outgrow_the_vector() {
    // dispnew.c:Fframe_or_buffer_changed_p sizes the new vector for the
    // frames and buffers it counted, with 20 to spare, and records them
    // after Fset's watchers have run.  A watcher that makes fifteen
    // buffers leaves it 25 words short: GNU's ASET checks the index only
    // by eassert, so its loops write past the vector's end and the call
    // answers t, and GNU 30.2 then dies of the corruption.  The call's
    // answer and the vector's length are compared, the first line both
    // print; the build before this fix signalled args-out-of-range.
    let corpus = Corpus::new();
    let program = corpus.write(
        "fbc-outgrown.el",
        r##";;; -*- lexical-binding: t -*-
(defvar e3-state nil)
(add-variable-watcher
 'e3-state
 (lambda (_s _n op _w)
   (when (eq op 'set)
     (dotimes (i 15) (get-buffer-create (format "e3b%d" i))))))
(prin1 (list (condition-case e (frame-or-buffer-changed-p 'e3-state) (error e))
             (length e3-state)))
(terpri)
"##,
    );
    let (actual, expected) = both(&corpus, &["--batch", "-Q", "-l", &program]);
    assert_eq!(
        actual.0.lines().next(),
        expected.0.lines().next(),
        "Emaxx (left) and GNU (right) differ"
    );
    assert_eq!(actual.2, Some(0), "Emaxx writes nothing past the vector");
}

#[test]
fn read_key_sequence_keeps_its_keys_across_its_unbinding() {
    // keyboard.c:read_key_sequence_vs makes its array of the keys
    // (make_event_array or Fvector of keybuf, a C array on its stack)
    // before unbind_to undoes input-method-use-echo-area, whose watcher
    // runs Lisp.  The watcher here drops every other reference to the
    // twelve events, collects and conses: GNU's array keeps them, so the
    // weak table still counts twelve and both reads return the events.
    // The build before this fix freed them: its vector held reused
    // cells, and call-interactively's `K' failed in key-description.
    let corpus = Corpus::new();
    let program = corpus.write(
        "rks-unbind.el",
        r##";;; -*- lexical-binding: t -*-
(defvar a25-wt (make-hash-table :test 'eq :weakness 'key))
(defvar a25-seen nil)
(defvar a25-busy nil)
(let ((map (make-sparse-keymap)))
  (dotimes (_ 11)
    (let ((outer (make-sparse-keymap)))
      (define-key outer [a25-p] map)
      (setq map outer)))
  (define-key global-map [a25-p] map))
(add-variable-watcher
 'input-method-use-echo-area
 (lambda (_sym _new op _where)
   (when (and (eq op 'unlet) (not a25-busy))
     (let ((a25-busy t))
       (setq unread-command-events (list 'a25-other))
       (read-key-sequence-vector nil))
     (setq last-input-event nil last-nonmenu-event nil)
     (clear-this-command-keys)
     (garbage-collect)
     (push (list 'count-after-gc (hash-table-count a25-wt)) a25-seen)
     (let (junk) (dotimes (_ 5000) (push (list 'junk (make-string 7 ?z)) junk))))))
(defun a25-mk ()
  (setq a25-seen nil)
  (let (events)
    (dotimes (i 12)
      (let ((e (list 'a25-p (format "payload-%d" i))))
        (puthash e t a25-wt)
        (push e events)))
    (setq unread-command-events (nreverse (cons (list 'a25-end (format "end")) events)))
    nil))
(a25-mk)
(let ((v (read-key-sequence-vector nil)))
  (prin1 (list a25-seen (length v) v)) (terpri))
(a25-mk)
(let ((v (call-interactively (lambda (k) (interactive "K") k))))
  (prin1 (list a25-seen (length v) v)) (terpri))
"##,
    );
    let (actual, expected) = both(&corpus, &["--batch", "-Q", "-l", &program]);
    assert_eq!(actual.0, expected.0, "Emaxx (left) and GNU (right) differ");
    assert_eq!(actual.2, expected.2, "the exit statuses differ");
}

#[test]
fn make_process_encodes_the_arguments_its_command_list_still_has() {
    // process.c:Fmake_process walks COMMAND's cdr with CONSP and XCDR,
    // encoding each multibyte argument (code_convert_string_norecord runs
    // the coding's pre-write-conversion) and consing what it encoded onto
    // TEM, a list on its stack; new_argv is made from TEM after the walk.
    // A pre-write-conversion that cuts the list after the argument being
    // encoded leaves the child that argument alone.  The build before this
    // fix copied the list into a heap vector first: the child got all
    // forty arguments, and when the process's own copy was cut too and
    // the conversion collected, strings the vector held were freed and
    // the child was given reused cells.
    let corpus = Corpus::new();
    let program = corpus.write(
        "mkproc-walk.el",
        r##";;; -*- lexical-binding: t -*-
(defvar r-cmd nil)
(defvar r-cut-copy nil)
(defvar r-log nil)
(defun r-pre-write (_from _to)
  (when r-cmd
    (when r-cut-copy
      (setcdr (cddr (process-command (get-process "r"))) nil))
    (setcdr (cddr r-cmd) nil)
    (setq r-cmd nil)
    (garbage-collect)
    (let (junk) (dotimes (_ 20000) (push (list 'junk (make-string 7 ?z)) junk))))
  nil)
(define-coding-system 'r-pw "test" :coding-type 'utf-8 :mnemonic ?R
  :pre-write-conversion 'r-pre-write)
(dolist (cut '(nil t))
  (setq r-cut-copy cut)
  (setq r-cmd (append (list "printf" "[%s]" (concat "\u00e9" "1"))
                      (let (l) (dotimes (i 40) (push (format "arg%d" i) l)) (nreverse l))))
  (let* ((out "")
         (p (make-process :name "r" :command r-cmd :coding 'r-pw
                          :connection-type 'pipe
                          :filter (lambda (_p s) (setq out (concat out s))))))
    (while (process-live-p p) (accept-process-output p 0.1))
    (accept-process-output p 0.1)
    (prin1 (list cut (length (process-command p)) out)) (terpri)))
"##,
    );
    let (actual, expected) = both(&corpus, &["--batch", "-Q", "-l", &program]);
    assert_eq!(actual.0, expected.0, "Emaxx (left) and GNU (right) differ");
    assert_eq!(actual.2, expected.2, "the exit statuses differ");
}

#[test]
fn call_interactively_reads_key_sequences_as_callint_does() {
    // callint.c's `k' and `K' take the last element of the array read
    // with Faref (args[i], length - 1), which signals args-out-of-range
    // for the empty sequence read at a keyboard macro's end; `K' calls
    // Fkey_description before unbind_to undoes cursor-in-echo-area, `k'
    // after.  The build before this fix answered the empty sequence and
    // described both after the unbinding.
    let corpus = Corpus::new();
    let program = corpus.write(
        "callint-k.el",
        r##";;; -*- lexical-binding: t -*-
(defun r-cmd () (interactive)
  (condition-case err
      (prin1 (list 'got (call-interactively (lambda (k) (interactive "k") k))))
    (error (prin1 (list 'err err))))
  (terpri))
(global-set-key "a" 'r-cmd)
(execute-kbd-macro "a")
(defun r-cmd2 () (interactive)
  (condition-case err
      (prin1 (list 'got (call-interactively (lambda (k) (interactive "K") k))))
    (error (prin1 (list 'err err))))
  (terpri))
(global-set-key "b" 'r-cmd2)
(execute-kbd-macro "b")
(defvar r-log nil)
(add-variable-watcher 'cursor-in-echo-area
  (lambda (_s new op _w) (push (list 'watch op new) r-log)))
(dolist (code '("k" "K"))
  (setq r-log nil unread-command-events (list 1.5))
  (let ((signal-hook-function
         (lambda (sym _data) (push (list 'signal sym cursor-in-echo-area) r-log))))
    (condition-case err
        (push (list 'got (call-interactively (eval `(lambda (k) (interactive ,code) k) t))) r-log)
      (error (push (list 'err (car err)) r-log))))
  (prin1 (list code (reverse r-log))) (terpri))
"##,
    );
    let (actual, expected) = both(&corpus, &["--batch", "-Q", "-l", &program]);
    assert_eq!(actual.0, expected.0, "Emaxx (left) and GNU (right) differ");
    assert_eq!(actual.2, expected.2, "the exit statuses differ");
}

#[test]
fn file_primitives_keep_their_expanded_names_across_handlers() {
    // fileio.c's Fcopy_file, Frename_file, Fadd_name_to_file,
    // Ffile_newer_than_file_p and write_region keep the names they expand
    // in C locals (FILE, NEWNAME, ABSNAME1, VISIT_FILE) while the next
    // name's Fexpand_file_name or Fdirectory_file_name runs a handler,
    // and while their own operation's handler runs: each handler here
    // collects, and the operation's handler gets the expanded names, and
    // a handled visit records VISIT_FILE.  GNU prints
    // ((copy-file "/e3:a-x" "/e3:b-x" nil nil nil nil)
    //  (rename-file "/e3:c-x" "/e3:d-x" nil)
    //  (add-name-to-file "/e3:e-x" "/e3:f-x" nil)
    //  (file-newer-than-file-p "/e3:g-x" "/e3:h-x")
    //  (write-region nil nil "/e3:w-x" nil "/e3:v" "/e3:v-x" nil) "/e3:v-x");
    // the build before held the expanded names in a heap vector across
    // the next name's handler, and the collection freed them for that
    // handler's string: (file-newer-than-file-p "/e3:h-x" "/e3:h-x") and
    // (write-region nil nil "/e3:v-x" ...).
    let corpus = Corpus::new();
    let program = corpus.write(
        "expanded-names.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defun e3-churn ()
  (garbage-collect) (dotimes (_ 20000) (make-string 5 ?z)) (garbage-collect))
(defvar e3-ops nil)
(defun e3-handler (op &rest args)
  (pcase op
    ('expand-file-name (e3-churn) (concat (car args) "-x"))
    ('directory-file-name (e3-churn) (concat (car args) ""))
    (_ (e3-churn) (push (cons op args) e3-ops) (list op))))
(push '("\\`/e3:" . e3-handler) file-name-handler-alist)
(copy-file "/e3:a" "/e3:b")
(rename-file "/e3:c" "/e3:d")
(add-name-to-file "/e3:e" "/e3:f")
(file-newer-than-file-p "/e3:g" "/e3:h")
(with-temp-buffer
  (insert "text")
  (write-region nil nil "/e3:w" nil "/e3:v")
  (push buffer-file-name e3-ops))
(prin1 (reverse e3-ops))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn insert_file_contents_replace_keeps_the_decoded_charset_runs() {
    // fileio.c's Finsert_file_contents with REPLACE decodes a file that
    // needs decoding into its conversion buffer, whose intervals hold the
    // `charset' runs decode_coding_gap's produce_charset put there, and
    // insert_from_buffer copies them after the deletion's and the
    // insertion's before-change hooks have run.  A hook that collects
    // leaves them as they were: GNU prints
    // (83 (nil (charset chinese-gb2312) (charset greek-iso8859-7))); the
    // build before held the copied runs' plists where no collection saw
    // them, and put on the text the freed cells, read as garbage.
    let corpus = Corpus::new();
    let program = corpus.write(
        "replace-charsets.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e3-file (expand-file-name "replace-jp.txt"))
(defvar e3-new (apply #'concat (make-list 40 "a\u65e5b\u0391c\u672c")))
(let ((coding-system-for-write 'iso-2022-7bit))
  (write-region (concat "<<" e3-new ">>\n") nil e3-file))
(with-temp-buffer
  (insert "<<XYZW>>\n")
  (add-hook 'before-change-functions
            (lambda (&rest _)
              (garbage-collect)
              (dotimes (_ 20000) (list 'churn 'x))
              (garbage-collect))
            nil t)
  (let ((coding-system-for-read 'iso-2022-7bit))
    (insert-file-contents e3-file nil nil nil t))
  (let (runs (pos 1))
    (while pos
      (push (cons pos (text-properties-at pos)) runs)
      (setq pos (next-property-change pos)))
    (prin1 (list (length runs) (seq-uniq (mapcar #'cdr runs)))))
  (terpri))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn skip_debugger_keeps_the_conditions_across_the_message() {
    // eval.c:signal_or_quit holds CONDITIONS, Fget (real_error_symbol,
    // Qerror_conditions), a C local, and skip_debugger walks that list for
    // each element of `debug-ignored-errors' that is no string, after the
    // first string's Ferror_message_string has run
    // `substitute-command-keys': Lisp there that gives the signal new
    // conditions, collects and makes uninterned symbols enough to reuse
    // the old ones' places, and puts them in `debug-ignored-errors', has
    // none of them match.  GNU prints (e3-sig done t 3001), the debugger
    // entered; the build before printed the same, its copy of the
    // condition names (past eight, on the heap) not reused.
    let corpus = Corpus::new();
    let program = corpus.write(
        "skip-debugger.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e3-conditions
  (cons 'e3-sig
        (cons 'error (mapcar (lambda (i) (make-symbol (format "c%d" i)))
                             (number-sequence 1 12)))))
(put 'e3-sig 'error-conditions e3-conditions)
(put 'e3-sig 'error-message "E3 signal")
(defvar e3-phase nil)
(defvar e3-made nil)
(defvar e3-debugged nil)
(advice-add 'substitute-command-keys :before
            (lambda (&rest _)
              (when (eq e3-phase 'run)
                (setq e3-phase 'done)
                (put 'e3-sig 'error-conditions (list 'e3-sig 'error))
                (setq e3-conditions nil)
                (garbage-collect)
                (setq e3-made (mapcar (lambda (i) (make-symbol (format "n%d" i)))
                                      (number-sequence 1 3000)))
                (setcdr debug-ignored-errors e3-made))))
(prin1 (let ((debugger (lambda (&rest _) (setq e3-debugged t) nil))
             (debug-on-error t)
             (debug-ignored-errors (list "no match here")))
         (setq e3-phase 'run)
         (list (condition-case err (signal 'e3-sig '(1))
                 ((debug e3-sig) (car err)))
               e3-phase e3-debugged (length debug-ignored-errors))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[cfg(unix)]
#[test]
fn window_change_functions_are_walked_in_place() {
    // window.c:run_window_change_functions_1 walks the hook's list in
    // place, reading each cell's cdr before it calls the cell's function:
    // a function that cuts the list after the next one has the next run
    // and the cut ones not, though they are left for the collector.
    // GNU writes (a b); the build before called the functions of a copy
    // of the list, the cut-out closure freed by the function's
    // collection, and died (Fatal error 11: Segmentation fault).
    let corpus = Corpus::new();
    let probe = corpus.write(
        "wcf.el",
        r#";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e3-log nil)
(defun e3-fn (name splice)
  (lambda (_frame)
    (push name e3-log)
    (when splice
      (setcdr (cdr (default-value 'window-buffer-change-functions)) nil)
      (garbage-collect)
      (dotimes (_ 20000) (let ((n (random))) (lambda () n)))
      (garbage-collect))))
(redisplay t)
(setq-default window-buffer-change-functions
              (list (e3-fn 'a t) (e3-fn 'b nil) (e3-fn (intern (concat "c" "")) nil)))
(switch-to-buffer (get-buffer-create "e3-other"))
(redisplay t)
(with-temp-file (expand-file-name "wcf.out" command-line-default-directory)
  (insert (format "%S\n" (reverse e3-log))))
(kill-emacs 0)"#,
    );
    let expected = corpus.run_tty(&oracle(), &probe, "wcf.out", "C", &[]);
    let actual = corpus.run_tty(emaxx(), &probe, "wcf.out", "C", &[]);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn tty_menu_shown_from_a_window_change_function_reads_its_item() {
    // redisplay_internal runs the window change functions at its end, and
    // one of them may show a tty menu: tty_menu_activate draws over the
    // frame redisplay just updated and reads the menu's keys, C-n twice
    // and RET choosing the third item.  GNU writes gamma; the build before
    // held the terminal's display state across the redisplay's Lisp and
    // panicked ("RefCell already borrowed") when the menu took it.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "twm.el",
        r#";;; -*- lexical-binding: t -*-
(defvar e3-result 'none)
(defvar e3-once nil)
(global-set-key [f6] (lambda () (interactive)
  (with-temp-file (expand-file-name "twm.out" command-line-default-directory)
    (insert (format "%S\n" e3-result)))
  (kill-emacs 0)))
(add-hook 'window-buffer-change-functions
          (lambda (_frame)
            (unless e3-once
              (setq e3-once t)
              (setq e3-result
                    (x-popup-menu (list '(2 2) (selected-window))
                                  '("Title" ("Pane" ("Alpha" . alpha) ("Beta" . beta)
                                             ("Gamma" . gamma))))))))
(switch-to-buffer (get-buffer-create "e3"))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x0e"),
        (0.5, b"\x0e"),
        (0.5, b"\r"),
        (1.0, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "twm.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "twm.out", "C", &input);
    assert_eq!(expected.as_deref(), Some("gamma\n"), "GNU's session");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn timer_reads_while_a_tty_keys_bytes_are_decoded() {
    // read_decoded_event_from_main_queue waits for the rest of a key the
    // keyboard coding system encodes in several bytes, and timers run in
    // that wait: one that reads an event reads through the terminal's
    // read_socket_hook, which stays in its place, and times out; the
    // second byte then completes the first key.  GNU writes ((timer nil)
    // (key 233)); the build before took the terminal's read hook out of a
    // borrowed slot for the outer read and aborted ("RefCell already
    // borrowed") at the timer's.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "kbd.el",
        r#";;; -*- lexical-binding: t -*-
(defvar e3-log nil)
(global-set-key (vector #xe9) (lambda () (interactive) (push (list 'key last-command-event) e3-log)))
(global-set-key "\C-ct" (lambda () (interactive)
  (run-at-time 0.5 nil (lambda ()
    (garbage-collect)
    (push (list 'timer (read-event nil nil 0.3)) e3-log)))))
(global-set-key [f6] (lambda () (interactive)
  (with-temp-file (expand-file-name "kbd.out" command-line-default-directory)
    (insert (format "%S\n" (reverse e3-log))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x03t"),
        (0.3, b"\xc3"),
        (1.5, b"\xa9"),
        (0.5, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "kbd.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "kbd.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn tty_menu_shown_inside_a_tty_menu_reads_its_item() {
    // tty_menu_activate reads the menu's keys with read_menu_command, and
    // timers run in that read: one that shows a menu has term.c's
    // menu_show_hook, always in its place, activate a second menu over
    // the first, which reads its own keys (C-n RET) before the first
    // reads its (C-n C-n RET).  GNU writes ((inner beta) (outer gamma));
    // the build before took the activation out of its slot for the outer
    // menu, so the inner one signalled "Can't activate menu" and its keys
    // went to the outer menu: ((outer beta)).
    let corpus = Corpus::new();
    let probe = corpus.write(
        "nest.el",
        r#";;; -*- lexical-binding: t -*-
(defvar e3-log nil)
(defun e3-menu (title)
  (x-popup-menu (list '(2 2) (selected-window))
                (list title (list "Pane" '("Alpha" . alpha) '("Beta" . beta) '("Gamma" . gamma)))))
(global-set-key "\C-ct" (lambda () (interactive)
  (run-at-time 1.0 nil (lambda () (push (list 'inner (e3-menu "Inner")) e3-log)))
  (push (list 'outer (e3-menu "Outer")) e3-log)))
(global-set-key [f6] (lambda () (interactive)
  (with-temp-file (expand-file-name "nest.out" command-line-default-directory)
    (insert (format "%S\n" (reverse e3-log))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x03t"),
        (2.0, b"\x0e"),
        (0.5, b"\r"),
        (0.5, b"\x0e"),
        (0.5, b"\x0e"),
        (0.5, b"\r"),
        (1.0, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "nest.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "nest.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn replace_match_grafts_newtexts_intervals_after_the_hooks() {
    // insdel.c:replace_range runs prepare_to_modify_buffer, and only then
    // reads string_intervals (NEW) and grafts them: a before-change
    // function that gives NEWTEXT other properties has those inserted.
    // GNU prints (face (new 1)); the build before copied NEWTEXT's
    // intervals before the hooks and inserted (face (old "12345")), a
    // plist the string no longer held, across the hook's collections.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(with-temp-buffer
  (insert "abcdefgh")
  (let ((new (propertize "12345" 'face (list 'old (copy-sequence "12345")))))
    (add-hook 'before-change-functions
              (lambda (&rest _)
                (set-text-properties 0 5 (list 'face (list 'new 1)) new)
                (garbage-collect)
                (dotimes (_ 20000) (list 'junk (make-string 3 ?q)))
                (garbage-collect))
              nil t)
    (goto-char 1)
    (re-search-forward "bcd")
    (replace-match new t t)
    (princ (format "%S %S\n" (buffer-string) (text-properties-at 2)))))"#,
        ],
    );
}

#[test]
fn upcase_of_a_unibyte_string_keeps_the_copied_plists() {
    // casefiddle.c:do_casify_unibyte_string cases OBJ's Fcopy_sequence,
    // its intervals copied with the string, and a character an ASCII one
    // cases to a wide one (a Turkish i) is cased by the `uppercase'
    // table, which uniprop_table loads when its entry names a file: the
    // load's Lisp collects after it drops the original's properties, and
    // the copy keeps its own.  GNU prints the 24 faces; the build before
    // held the copied intervals outside any root and printed freed plists
    // reused by the load's forms.
    let corpus = Corpus::new();
    std::fs::create_dir_all(corpus.directory.join("international")).unwrap();
    corpus.write(
        "international/e3up.el",
        r#"(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(set-text-properties 0 (length e3-s) nil e3-s)
(garbage-collect)
(dotimes (_ 20000) (list 'junk (make-string 3 ?q)))
(garbage-collect)
(setq e3-loads (1+ e3-loads))
(setcdr (assq 'uppercase char-code-property-alist) e3-orig)"#,
    );
    let probe = corpus.write(
        "up.el",
        r#"(defvar e3-loads 0)
(defvar e3-s nil)
(defvar e3-orig (unicode-property-table-internal 'uppercase))
(push command-line-default-directory load-path)
(setcdr (assq 'uppercase char-code-property-alist) "e3up.el")
(let ((tbl (copy-case-table (standard-case-table)))
      (s (string-to-unibyte (concat "x" "iyabcdefghijklmnopqrstuvw"))))
  (dotimes (i 24)
    (put-text-property i (1+ i) 'face (list 'p i (make-string 3 (+ ?a i))) s))
  (setq e3-s s)
  (set-case-syntax-pair ?İ ?i tbl)
  (let ((r (with-case-table tbl (upcase s))))
    (princ (format "%S %S %S %S\n" r (multibyte-string-p r) s e3-loads))))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[cfg(unix)]
#[test]
fn mode_line_string_reads_the_invisibility_spec_at_its_check() {
    // display_mode_element displays each element as it comes, and the
    // iterator's handle_invisible_prop tests a string's `invisible'
    // property against `buffer-invisibility-spec' as it stands when it
    // reaches the string: an :eval before the string that sets the spec
    // hides it, though an :eval after it clears the spec again.  GNU
    // draws E3LEFT::E3RIGHT; the build before read the spec once before
    // the mode line's Lisp and drew E3LEFT:HIDDEN:E3RIGHT.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "ml.el",
        r#"(setq-default mode-line-format
              (list "E3LEFT:"
                    '(:eval (progn (setq buffer-invisibility-spec (list 'e3h)) ""))
                    (propertize "HIDDEN" 'invisible 'e3h)
                    '(:eval (progn (setq buffer-invisibility-spec nil) ""))
                    ":E3RIGHT"))
(setq buffer-invisibility-spec nil)
(run-at-time 2 nil #'kill-emacs 0)"#,
    );
    let glass = |binary: &Path| {
        let (screen, status) = corpus.run_pty_typing(
            binary,
            &["-nw", "-Q", "-l", &probe],
            Some("xterm"),
            24,
            80,
            &[],
        );
        (
            screen.contains("E3LEFT::E3RIGHT"),
            screen.contains("HIDDEN"),
            status,
        )
    };
    let expected = glass(&oracle());
    assert_eq!(expected, (true, false, Some(0)), "GNU's session");
    assert_eq!(
        glass(emaxx()),
        expected,
        "Emaxx (left) and GNU (right) differ"
    );
}

#[cfg(unix)]
#[test]
fn message_from_the_echo_areas_own_lisp_is_shown_at_once() {
    // message3_nolog calls echo_area_display at once, and the echo area's
    // display realizes the message's faces, whose Lisp may show a message
    // of its own: that message3 replaces the echo area's text and displays
    // it through the same echo_area_display, and the outer display goes
    // on over the text as it now stands.  GNU draws INNERMSG and never
    // OUTERMSG; the build before took the echo area's display out of its
    // slot for the outer call, so the inner message waited for a
    // redisplay that never came (the command kills Emacs) and the outer
    // one drew OUTERMSG.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "inner.el",
        r##"(defvar e3-armed nil)
(advice-add 'tty-color-desc :before
            (lambda (&rest _)
              (when e3-armed
                (setq e3-armed nil)
                (message "INNERMSG"))))
(global-set-key "\C-ct" (lambda () (interactive)
  (setq e3-armed t)
  (message "%s" (propertize "OUTERMSG" 'face '(:foreground "#123456")))
  (kill-emacs 0)))"##,
    );
    let glass = |binary: &Path| {
        let (screen, status) = corpus.run_pty_typing(
            binary,
            &["-nw", "-Q", "-l", &probe],
            Some("xterm"),
            24,
            80,
            &[(0.5, b"\x03t")],
        );
        (
            screen.contains("INNERMSG"),
            screen.contains("OUTERMSG"),
            status,
        )
    };
    let expected = glass(&oracle());
    assert_eq!(expected, (true, false, Some(0)), "GNU's session");
    assert_eq!(
        glass(emaxx()),
        expected,
        "Emaxx (left) and GNU (right) differ"
    );
}

#[test]
fn tty_redisplay_keeps_its_face_spans_while_faces_realize() {
    // xdisp.c realizes a face when its iterator reaches it, and the
    // realization's Lisp (tty-color-desc) may delete the overlays the
    // faces came from and collect.  GNU asks for the first overlay's
    // colour and finds no other overlay after; Emaxx realizes the faces it
    // gathered for the window (a difference of order the round records),
    // kept where the collector reads them, so every colour it asks for is
    // one the program set or a basic face's.  GNU writes (t t); this guards
    // the kept spans (the build before freed them, and in this form still
    // asked only for colours the program set).
    let corpus = Corpus::new();
    let probe = corpus.write(
        "spans2.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e3-colors nil)
(defvar e3-asked nil)
(defvar e3-phase nil)
(advice-add 'tty-color-desc :before
            (lambda (color &rest _)
              (when e3-phase
                (push color e3-asked)
                (when (and (eq e3-phase 'arm) (member color e3-colors))
                  (setq e3-phase 'done)
                  (with-current-buffer "e3" (delete-all-overlays))
                  (garbage-collect)
                  (dotimes (_ 20000) (list :foreground (make-string 3 ?q)))
                  (garbage-collect)))))
(switch-to-buffer (get-buffer-create "e3"))
(dotimes (i 20) (insert (format "line %02d\n" i)))
(dotimes (i 20)
  (let ((o (make-overlay (+ 1 (* i 8)) (+ 5 (* i 8))))
        (color (format "#%02x%02x%02x" (* i 8) 40 200)))
    (push color e3-colors)
    (overlay-put o 'face (list :foreground (copy-sequence color)))))
(goto-char (point-min))
(setq e3-phase 'arm)
(redisplay t)
(setq e3-phase nil)
(with-temp-file (expand-file-name "spans2.out" command-line-default-directory)
  (insert (format "%S\n" (list (<= (length e3-asked) 30)
                               (seq-every-p (lambda (c)
                                              (or (member c e3-colors)
                                                  (member c '("unspecified-bg" "unspecified-fg" "brown"))))
                                            e3-asked)))))
(kill-emacs 0)"##,
    );
    let expected = corpus.run_tty(&oracle(), &probe, "spans2.out", "C", &[]);
    let actual = corpus.run_tty(emaxx(), &probe, "spans2.out", "C", &[]);
    assert_eq!(expected.as_deref(), Some("(t t)\n"), "GNU's session");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn huge_years_keep_glibcs_daylight_saving_rules() {
    // glibc's tzset.c:compute_change counts the days to a year's January
    // 1st in int; from year 5,881,581 the count wraps, and the daylight
    // saving time changes it gives, wherever they land, are what
    // `decode-time' and `format-time-string' report, for a TZ rule as for
    // a TZif file's footer.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(dolist (zone '("EST5EDT,M3.2.0,M11.1.0" "America/New_York" "Australia/Sydney"
                         "NZST-12NZDT,M9.5.0,M4.1.0/3" "EST5EDT,J60/2,J300/2"))
  (dolist (time '(1690000000 157722601487760 157722622223760 185650509191760
                  1125899906842624 -1125899906842624 36028797018963968))
    (princ (format "%S %S %S %S\n" zone time (decode-time time zone)
                   (format-time-string "%Y-%m-%d %T %Z %z" time zone)))))"#,
        ],
    );
}

#[test]
#[cfg(target_os = "linux")]
fn atimer_is_atimer_c_s() {
    // atimer.c and keyboard.c: `funcall-with-delayed-message' starts a
    // relative atimer whose expiry only marks a pending signal; the next
    // maybe_quit, in a busy loop or in `sleep-for''s wait, shows the
    // message (on standard error and in *Messages* in batch).  A call
    // finishing first cancels it; a zero or negative timeout expires at
    // once.  init_atimer leaves its timerfd at descriptor 3.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (dolist (params '((5 0.05) (0.05 1.5) (0 0.3) (-1 0.3)))
    (let ((timeout (nth 0 params)) (work-time (nth 1 params)))
      (with-current-buffer "*Messages*"
        (let ((inhibit-read-only t)) (erase-buffer))
        (let ((stop (+ (float-time) work-time)))
          (funcall-with-delayed-message timeout "timed out"
            (lambda () (while (< (float-time) stop)) (message "finished"))))
        (princ (format "%S %S\n" params (string-trim (buffer-string)))))))
  (princ (format "%S\n" (condition-case e (funcall-with-delayed-message "x" "m" #'ignore) (error e))))
  (princ (format "%S\n" (condition-case e (funcall-with-delayed-message 1 'm #'ignore) (error e))))
  (princ (format "%S\n" (condition-case e (funcall-with-delayed-message 1 "m" 'no-such-fn) (error e))))
  (princ (format "%S\n" (funcall-with-delayed-message 5 "m" (lambda () 42))))
  (funcall-with-delayed-message 0.05 "during sleep" (lambda () (sleep-for 1.5)))
  (princ (format "%S\n" (file-symlink-p "/proc/self/fd/3"))))"#,
        ],
    );
}

#[test]
#[cfg(target_os = "linux")]
fn byte_code_calls_check_for_pending_signals() {
    // bytecode.c's Bcall runs maybe_quit before every call, however the
    // callee is entered: a delayed message's atimer that expires during a
    // byte-code recursion with no loop in it shows at the next call, of a
    // lexical-binding function entered in place or of a dynamic-binding
    // one through funcall_lambda.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (defun pend-lex (n) (if (< n 2) n (+ (pend-lex (- n 1)) (pend-lex (- n 2)))))
  (eval '(defun pend-dyn (n) (if (< n 2) n (+ (pend-dyn (- n 1)) (pend-dyn (- n 2))))) nil)
  (require 'bytecomp)
  (setq byte-compile-warnings nil)
  (byte-compile 'pend-lex)
  (byte-compile 'pend-dyn)
  (dolist (f '(pend-lex pend-dyn))
    (with-current-buffer "*Messages*"
      (let ((inhibit-read-only t)) (erase-buffer))
      (princ (format "%S %S" f (funcall-with-delayed-message 0.01 (format "%s ran long" f)
                                   (lambda () (funcall f 30)))))
      (princ (format " %S\n" (string-trim (buffer-string)))))))"#,
        ],
    );
}

#[test]
fn dynamic_binding_byte_code_binds_as_funcall_lambda() {
    // eval.c:funcall_lambda's binding of a dynamic-binding function's
    // formals, for byte code called from byte code: each specbound for the
    // call and its callees, &optional ones to nil, the first after &rest to
    // the list of the rest, unbound on return, signal and throw; the
    // arity and arglist errors, a constant's `setting-constant', a C
    // variable's and a watched variable's bindings, a binding made local
    // inside, the backtrace's locals, the depth limit, and the live arglist.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (require 'bytecomp)
  (setq byte-compile-warnings nil)
  (eval '(progn
    (defvar dz-a 'outer-a) (defvar dz-b 'outer-b) (defvar dz-w 1) (defvar dz-log nil)
    (defun dz-peek () (list dz-a dz-b))
    (defun dz-basic (dz-a dz-b) (list dz-a dz-b (dz-peek)))
    (defun dz-opt (dz-a &optional dz-b c) (list dz-a dz-b c (dz-peek)))
    (defun dz-rest (dz-a &rest dz-b) (list dz-a dz-b (dz-peek)))
    (defun dz-optrest (dz-a &optional dz-b &rest c) (list dz-a dz-b c))
    (defun dz-setq (dz-a) (setq dz-a (* dz-a 10)) (list dz-a (dz-peek)))
    (defun dz-err (dz-a) (if (> dz-a 0) (dz-err (1- dz-a)) (signal 'error (list "bottom" (dz-peek)))))
    (defun dz-throw (dz-a) (if (> dz-a 0) (dz-throw (1- dz-a)) (throw 'dz-tag (dz-peek))))
    (defun dz-local (dz-a) (make-local-variable 'dz-a) (setq dz-a 99) (list dz-a))
    (defun dz-cfs (case-fold-search) (list case-fold-search (string-match "A" "a")))
    (defun dz-locals (dz-a dz-b)
      (let ((n 0) found)
        (while (and (< n 40) (not found))
          (when (eq (cadr (backtrace-frame n)) 'dz-locals) (setq found (backtrace--locals n)))
          (setq n (1+ n)))
        (assq 'dz-a found)))
    (defun dz-deep (n) (if (= n 0) 0 (1+ (dz-deep (1- n)))))
    (defun dz-many (a b c d e f g h i j) (list a b c d e f g h i j))
    (defun dz-watch (dz-w) (list dz-w))
    (defun dz-mut (p q) (list p q))
    (defun dz-caller (x) (list (dz-basic x 'y) (dz-opt x) (dz-rest x 1 2) (dz-optrest x 1 2 3)
                               (dz-setq 5) (condition-case e (dz-err 3) (error e)) (catch 'dz-tag (dz-throw 3))
                               (dz-local 1) (dz-cfs nil) (dz-cfs t) (dz-locals 1 2) (dz-deep 100)
                               (dz-many 1 2 3 4 5 6 7 8 9 10) (dz-watch 5) (dz-mut 1 2) (dz-peek))))
    nil)
  (dolist (f '(dz-peek dz-basic dz-opt dz-rest dz-optrest dz-setq dz-err dz-throw dz-local dz-cfs
               dz-locals dz-deep dz-many dz-watch dz-mut dz-caller))
    (byte-compile f))
  (add-variable-watcher 'dz-w (lambda (s n o w) (push (list s n o w) dz-log)))
  (dolist (form '((dz-caller 'x) (list dz-a dz-b case-fold-search (local-variable-p 'dz-a))
                  (dz-basic 1) (dz-basic 1 2 3) (dz-opt 1 2 3 4) (dz-many 1 2)
                  (let ((max-lisp-eval-depth 100)) (dz-deep 500))
                  (progn (setcar (aref (symbol-function 'dz-mut) 0) 'pp) (dz-mut 1 2))
                  (list (boundp 'pp) (boundp 'p))
                  (progn (defalias 'dz-bad (make-byte-code '(a &rest) "\300\207" [nil] 2)) (dz-bad 1))
                  (progn (defalias 'dz-bad2 (make-byte-code '(a . b) "\300\207" [nil] 2)) (dz-bad2 1))
                  (progn (defalias 'dz-bad3 (make-byte-code '(a 5) "\300\207" [nil] 2)) (dz-bad3 1 2))
                  (progn (defalias 'dz-kw (make-byte-code '(:k) "\300\207" [nil] 2)) (dz-kw 1))
                  (progn (defalias 'dz-nil (make-byte-code '(nil) "\300\207" [nil] 2)) (dz-nil 1))
                  (funcall (byte-compile (lambda (x) (dz-basic x 3))) 4)
                  (reverse dz-log)))
    (princ (format "%S\n" (condition-case e (eval form t) (error (list 'error e)))))))"#,
        ],
    );
}

#[test]
fn byte_code_called_from_c_enters_the_debugger_as_ffuncall_does() {
    // eval.c:Ffuncall of a byte-code function from C (mapcar1, Fmaphash,
    // mapc): a frame marked by backtrace-debug enters the debugger as it
    // returns, the debugger's value replacing the call's; debug-on-next-call
    // set in one call enters at the next; a throw and a signal leave mapc
    // and mapcar with their frames gone.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dbg.el",
        r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defvar d17-seen nil)
(setq debugger (lambda (&rest args) (push args d17-seen) (if (eq (car args) 'exit) (list 'replaced (cadr args)) nil)))
(defun d17-mark (x) (backtrace-debug 1 t #'backtrace-debug) (* x 10))
(byte-compile 'd17-mark)
(defun d17-next (x) (when (= x 2) (setq debug-on-next-call t)) x)
(byte-compile 'd17-next)
(defun d17-depth () (let ((n 0)) (mapbacktrace (lambda (&rest _) (setq n (1+ n)))) n))
(princ (format "1 %S\n" (list (mapcar #'d17-mark '(1 2)) (reverse d17-seen))))
(setq d17-seen nil)
(princ (format "2 %S\n" (list (mapcar #'d17-next '(1 2 3)) (reverse d17-seen))))
(setq d17-seen nil)
(princ (format "3 %S\n" (list (let ((r nil)) (maphash (lambda (k v) (push (d17-mark (+ k v)) r)) #s(hash-table data (1 2 3 4))) r) (reverse d17-seen))))
(setq d17-seen nil)
(princ (format "4 %S\n" (list (mapc #'d17-mark '(5)) (funcall #'d17-mark 6) (apply #'d17-mark '(7)) (reverse d17-seen))))
(setq d17-seen nil)
(princ (format "5 %S\n" (catch 'd17 (mapc (byte-compile (lambda (x) (when (= x 2) (throw 'd17 (list 'thrown x (length (backtrace-frames))))))) '(1 2 3)))))
(princ (format "6 %S\n" (condition-case e (mapc (byte-compile (lambda (x) (when (= x 2) (car x)))) '(1 2 3)) (error e))))
(princ (format "7 %S\n" (condition-case e (mapcar (byte-compile (lambda (x) (/ 1 x))) '(1 0)) (error e))))
(princ (format "8 %S\n" (list (d17-depth) d17-seen)))
"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[test]
fn byte_code_called_from_c_keeps_its_arguments_reentrant_and_redefinable() {
    // Ffuncall of a byte-code function from C: an argument that only the
    // call's argument vector holds (funcall's, apply's: a fresh key of a
    // weak table, which the callee drops from its own slot) survives a
    // collection in the callee; a mapcar callback re-enters mapcar; one
    // that fsets its own name is read again from the function cell at the
    // next element; two Lisp threads yield from callbacks of their own
    // mapc, each thread's callbacks running in and out in its order.  (Which
    // thread runs after a yield is the OS scheduler's choice in GNU, whose
    // thread-yield releases the global lock for sched_yield; the probe
    // does not compare the interleaving.)
    let corpus = Corpus::new();
    let probe = corpus.write(
        "gc.el",
        r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defvar d17-w (make-hash-table :test 'eq :weakness 'key))
(defun d17-mk (i) (let ((k (list i))) (puthash k t d17-w) k))
(byte-compile 'd17-mk)
(defun d17-held (i) (let (found) (maphash (lambda (k _v) (when (equal k (list i)) (setq found t))) d17-w) found))
(byte-compile 'd17-held)
(defun d17-gc (x i) (setq x nil) (garbage-collect) (list x (d17-held i)))
(byte-compile 'd17-gc)
(princ (format "1 %S\n" (list (funcall #'d17-gc (d17-mk 0) 0) (apply #'d17-gc (d17-mk 1) '(1)) (apply #'d17-gc (list (d17-mk 2) 2)))))
(garbage-collect)
(princ (format "2 %S\n" (hash-table-count d17-w)))
(defun d17-re (x) (if (> x 0) (apply #'+ (mapcar #'d17-re (make-list 2 (1- x)))) 1))
(byte-compile 'd17-re)
(princ (format "3 %S\n" (mapcar #'d17-re '(0 3 6))))
(defun d17-redef (x) (fset 'd17-redef (byte-compile '(lambda (y) (* 100 y)))) x)
(byte-compile 'd17-redef)
(princ (format "4 %S\n" (mapcar 'd17-redef '(1 2 3))))
(defvar d17-th-log nil)
(defun d17-th (x) (push (list 'in x) d17-th-log) (thread-yield) (push (list 'out x) d17-th-log) x)
(byte-compile 'd17-th)
(let ((th (make-thread (lambda () (mapc #'d17-th '(a b))))))
  (mapc #'d17-th '(1 2))
  (thread-join th))
(princ (format "5 %S\n" (let ((log (reverse d17-th-log))) (list (seq-filter (lambda (e) (numberp (cadr e))) log) (seq-filter (lambda (e) (symbolp (cadr e))) log)))))
(princ (format "6 %S\n" (let ((n 0)) (mapbacktrace (lambda (&rest _) (setq n (1+ n)))) n)))
"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[test]
fn byte_code_called_from_c_sees_its_interpreted_callers_environment() {
    // What byte code that C calls (mapcar, funcall, apply, a direct call
    // from interpreted code) under an interpreted lexical caller sees of
    // that caller's environment, through the subrs that read the
    // interpreter's environment: eval with a nil and a t lexical
    // environment, a dynamic-binding interpreted lambda, backtrace--locals
    // and backtrace-eval of the frames out to the caller's, macroexpand
    // and eval of a macro reading lexical-binding, an interpreted closure
    // the caller made; and lexical byte code calling dynamic-binding byte
    // code, which funcall_lambda gives the nil environment.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "env.el",
        r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defmacro d17-try (form) `(condition-case e ,form (error (list 'err (car e)))))
(defun d17-caller (fn arg)
  (let ((d17x 'lexical))
    (list (mapcar fn (list arg)) (funcall fn arg) (apply fn (list arg)) (d17-try (eval `(,fn ',arg) t)))))
(defalias 'd17-ev (byte-compile '(lambda (_) (list (d17-try (eval 'd17x nil)) (d17-try (eval 'd17x t))))))
(defvar d17-dyn (let ((lexical-binding nil)) (eval '(lambda () (d17-try d17x)) nil)))
(defalias 'd17-dy (byte-compile '(lambda (_) (funcall d17-dyn))))
(defalias 'd17-bl (byte-compile '(lambda (_) (mapcar (lambda (k) (d17-try (assq 'd17x (backtrace--locals k #'d17-bl)))) '(0 1 2 3 4)))))
(defalias 'd17-be (byte-compile '(lambda (_) (mapcar (lambda (k) (d17-try (backtrace-eval 'd17x k #'d17-be))) '(0 1 2 3 4)))))
(defalias 'd17-b1 (byte-compile '(lambda (_) (d17-try (backtrace-eval 'd17x 1 #'backtrace-eval)))))
(defmacro d17-m () (list 'quote lexical-binding))
(defalias 'd17-mx (byte-compile '(lambda (_) (list (macroexpand '(d17-m)) (eval '(d17-m) nil) (eval '(d17-m) t)))))
(defalias 'd17-cl (byte-compile '(lambda (f) (funcall f))))
(dolist (fn '(d17-ev d17-dy d17-bl d17-be d17-b1 d17-mx))
  (princ (format "%s %S\n" fn (d17-caller fn 1))))
(princ (format "d17-cl %S\n" (let ((d17x 'outer)) (d17-caller #'d17-cl (lambda () d17x)))))
(princ (format "direct %S\n" (let ((d17x 'lexical)) (list (d17-ev 1) (d17-dy 1) (d17-b1 1) (d17-mx 1) (d17-cl (lambda () d17x))))))
(defvar d17-s 'top)
(let ((lexical-binding nil))
  (eval '(defun d17-dn (d17-s n) (if (> n 0) (d17-dn (list d17-s) (1- n)) (list d17-s (d17-try (symbol-value 'd17z))))) nil))
(byte-compile 'd17-dn)
(defalias 'd17-lx (byte-compile '(lambda (x) (d17-dn x 3))))
(princ (format "dyn %S\n" (let ((d17z 'lexical)) (list (mapcar #'d17-lx '(a)) (funcall #'d17-lx 'b) (d17-lx 'c) d17-s))))
(princ (format "end %S\n" (list (boundp 'd17x) (special-variable-p 'd17x) (let ((n 0)) (mapbacktrace (lambda (&rest _) (setq n (1+ n)))) n))))
"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[test]
fn byte_code_called_from_c_defines_and_evaluates_in_its_callers_environment() {
    // eval.c:funcall_lambda hands a lexical-binding byte-code function's
    // arguments to exec_byte_code with no specbind of
    // internal-interpreter-environment, so the subrs the function calls
    // run in its interpreted caller's environment, which no binding has
    // saved: defvar-1, defconst-1 and
    // internal--define-uninitialized-variable of a name the caller binds
    // lexically find no saved environment binding it (lexbound_p) and
    // define it, whether mapcar, funcall, apply or the interpreter calls
    // the function; backtrace-eval at the frame of its own call evaluates
    // in that environment; the obsolete Bcatch's eval_sub of its body
    // reads it, and a (defvar X) there declares X in it for the rest of
    // the caller's `let', as the obsolete Bcondition_case's body, the
    // obsolete Bsave_window_excursion's forms and the form list an
    // obsolete Bunwind_protect runs at its Bunbind read it.  Through a
    // dynamic-binding interpreted lambda, which specbinds the environment
    // to nil, the caller's binding is saved and the definition refused.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "defs.el",
        r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defmacro d17-try (form) `(condition-case e ,form (error (list 'err e))))
(defalias 'd17-dv (byte-compile '(lambda (s) (d17-try (progn (defvar-1 s 5 nil) (list 'ok (special-variable-p s)))))))
(defalias 'd17-dc (byte-compile '(lambda (s) (d17-try (progn (defconst-1 s 6 nil) (list 'ok (special-variable-p s)))))))
(defalias 'd17-ud (byte-compile '(lambda (s) (d17-try (progn (internal--define-uninitialized-variable s) (list 'ok (special-variable-p s)))))))
(defun d17-defs (fn)
  (let ((d17a 1) (d17b 2) (d17c 3) (d17d 4))
    (list (mapcar fn '(d17a)) (funcall fn 'd17b) (apply fn '(d17c)) (funcall fn 'd17d) d17a d17b d17c d17d)))
(princ (format "1 %S\n" (list (d17-defs #'d17-dv) (mapcar #'special-variable-p '(d17a d17b d17c d17d)))))
(defun d17-defs2 (fn)
  (let ((d17e 1) (d17f 2))
    (list (mapcar fn '(d17e)) (d17-dc 'd17f) d17e d17f)))
(princ (format "2 %S\n" (list (d17-defs2 #'d17-ud) (mapcar #'special-variable-p '(d17e d17f)))))
(defvar d17-dynf (let ((lexical-binding nil)) (eval '(lambda (s) (d17-dv s)) nil)))
(princ (format "3 %S\n" (let ((d17g 1)) (list (funcall d17-dynf 'd17g) (special-variable-p 'd17g)))))
(defalias 'd17-bs (byte-compile '(lambda (_) (d17-try (backtrace-eval 'd17x 0 #'backtrace-eval)))))
(defalias 'd17-oc (make-byte-code 257 (unibyte-string #o300 #o301 #o215 #o207) [d17tag d17x] 3))
(defun d17-caller (fn)
  (let ((d17x 'lexical))
    (list (d17-try (mapcar fn '(1))) (d17-try (funcall fn 1)) (d17-try (apply fn '(1))))))
(princ (format "4 %S\n" (list (d17-caller #'d17-bs) (d17-caller #'d17-oc) (let ((d17x 'lexical)) (list (d17-bs 1) (d17-try (d17-oc 1)))))))
(defalias 'd17-od (make-byte-code 257 (unibyte-string #o300 #o301 #o215 #o207) [d17tag (defvar d17z)] 3))
(princ (format "5 %S\n" (let ((d17z 1)) (list (funcall #'d17-od 1) (let ((d17z 2)) (d17-try (symbol-value 'd17z))) (special-variable-p 'd17z)))))
(defvar d17-out nil)
(defalias 'd17-occ (make-byte-code 257 (unibyte-string #o300 #o301 #o302 #o217 #o207) [nil d17x nil] 4))
(defalias 'd17-osw (make-byte-code 257 (unibyte-string #o300 #o213 #o207) [(d17x)] 3))
(defalias 'd17-ouw (make-byte-code 257 (unibyte-string #o300 #o216 #o301 #o051 #o207) [((setq d17-out d17x)) done] 3))
(princ (format "6 %S\n" (let ((d17x 'lexical)) (list (d17-try (mapcar #'d17-occ '(1))) (d17-try (funcall #'d17-osw 1)) (d17-try (d17-ouw 1)) d17-out))))
"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[test]
fn dynamic_binding_byte_code_binds_its_formals_then_the_environment() {
    // eval.c:funcall_lambda binds a dynamic-binding function's formals and
    // only then specbinds internal-interpreter-environment to its nil
    // lexenv, when the caller's is another; unbind_to undoes the two in
    // turn.  A watcher of a formal, at its let and at its unlet, so runs
    // under the interpreted caller's environment, unsaved: defvar-1 of a
    // name the caller binds lexically defines it, whether mapcar, funcall,
    // the interpreter or lexical byte code calls the function.  Lexical
    // byte code under a lexical caller calling dynamic-binding byte code:
    // inside the callee the caller's environment is saved (defvar-1
    // refused); after a return, a signal or a throw out of the callee it
    // is in effect again (defvar-1 defines).
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dynenv.el",
        r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defmacro d17-try (form) `(condition-case e ,form (error (car e))))
;; A watcher of a dynamic-binding function's formal runs defvar-1 at the
;; formal's let and unlet, of names the interpreted caller binds lexically.
(defvar d17-wlog nil)
(defvar d17-names nil)
(defvar d17wf nil)
(add-variable-watcher 'd17wf (byte-compile '(lambda (_s _n op _w)
  (when (memq op '(let unlet))
    (push (list op (d17-try (progn (defvar-1 (pop d17-names) 5 nil) 'ok))) d17-wlog)))))
(defalias 'd17-dynf (let ((lexical-binding nil)) (byte-compile '(lambda (d17wf) d17wf))))
(defalias 'd17-lexf (byte-compile '(lambda (x) (d17-dynf x))))
(defmacro d17-watched (names form)
  `(progn (setq d17-wlog nil d17-names ,names) (list ,form (reverse d17-wlog))))
(princ (format "1 %S\n" (let ((d17w1 1) (d17w2 2)) (d17-watched '(d17w1 d17w2) (mapcar #'d17-dynf '(1))))))
(princ (format "2 %S\n" (let ((d17w3 1) (d17w4 2)) (d17-watched '(d17w3 d17w4) (funcall #'d17-dynf 2)))))
(princ (format "3 %S\n" (let ((d17w5 1) (d17w6 2)) (d17-watched '(d17w5 d17w6) (d17-dynf 3)))))
(princ (format "4 %S\n" (let ((d17w7 1) (d17w8 2)) (d17-watched '(d17w7 d17w8) (d17-lexf 4)))))
;; Lexical byte code under a lexical caller calling dynamic-binding byte
;; code: inside the callee the environment is nil and the caller's saved
;; (defvar-1 refused); once it returns, or a signal or throw leaves it,
;; the caller's is in effect again (defvar-1 defines).
(defalias 'd17-dd (let ((lexical-binding nil)) (byte-compile '(lambda (s) (d17-try (progn (defvar-1 s 5 nil) 'ok))))))
(defalias 'd17-ds (let ((lexical-binding nil)) (byte-compile '(lambda (s) (if (eq s 'throw) (throw 'd17-tag s) (signal 'error (list s)))))))
(defalias 'd17-lx (byte-compile '(lambda (a b c d)
  (list (d17-dd a)
        (d17-try (progn (defvar-1 b 5 nil) 'ok))
        (condition-case nil (d17-ds 'sig) (error 'caught))
        (d17-try (progn (defvar-1 c 5 nil) 'ok))
        (catch 'd17-tag (d17-ds 'throw))
        (d17-try (progn (defvar-1 d 5 nil) 'ok))))))
(princ (format "5 %S\n" (let ((d17a 1) (d17b 2) (d17c 3) (d17d 4)) (list (d17-lx 'd17a 'd17b 'd17c 'd17d) d17a d17b d17c d17d))))
(princ (format "6 %S\n" (list (mapcar #'special-variable-p '(d17w1 d17w2 d17w3 d17w4 d17w5 d17w6 d17w7 d17w8 d17a d17b d17c d17d)) (let ((n 0)) (mapbacktrace (lambda (&rest _) (setq n (1+ n)))) n))))
"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[test]
fn a_dynamic_byte_code_callees_bindings_are_undone_before_its_exit_debugger() {
    // eval.c:funcall_lambda's unbind_to of a dynamic-binding function's
    // formals and of its binding of internal-interpreter-environment
    // returns before Ffuncall's (or Bcall's) `if (backtrace_debug_on_exit
    // (count)) val = call_debugger (list2 (Qexit, val))': a callee marked
    // by backtrace-debug enters the debugger with its formal unbound and
    // the caller's lexical environment unsaved (defvar-1 of a name the
    // interpreted caller binds lexically defines it), the debugger's value
    // replacing the call's, whether lexical byte code, mapcar or dynamic
    // byte code calls it; a signal from the unbinding (a watcher at the
    // formal's unlet) comes out of the call with the debugger unentered.
    let corpus = Corpus::new();
    for (name, program) in [
        (
            "exit-lex.el",
            r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defmacro d17-try (form) `(condition-case e ,form (error (car e))))
(defvar d17f 'global)
(defvar d17-log nil)
(defvar d17-names nil)
(defun d17-dbg (&rest args)
  (push (list (car args) d17f (d17-try (progn (defvar-1 (pop d17-names) 5 nil) 'ok))) d17-log)
  (if (eq (car args) 'exit) (list 'replaced (cadr args)) nil))
(byte-compile 'd17-dbg)
(defalias 'd17-dmark (let ((lexical-binding nil)) (byte-compile '(lambda (d17f) (backtrace-debug 1 t #'backtrace-debug) (list 'ret d17f)))))
(defalias 'd17-lmark (byte-compile '(lambda (x) (list (d17-dmark x) d17f))))
(princ (format "1 %S %S\n" (let ((debugger #'d17-dbg) (d17q1 1)) (setq d17-names '(d17q1) d17-log nil) (d17-lmark 'v)) d17-log))
(princ (format "2 %S %S\n" (let ((debugger #'d17-dbg) (d17q2 1)) (setq d17-names '(d17q2) d17-log nil) (mapcar #'d17-dmark '(w))) d17-log))
(princ (format "3 %S %S\n" (let ((debugger #'d17-dbg) (d17q3 1)) (setq d17-names '(d17q3) d17-log nil) (mapcar #'d17-lmark '(u))) d17-log))
;; A watcher of the marked callee's formal signals at its unlet: the
;; signal comes out of the call and the exit debugger is not entered.
(defvar d17wf nil)
(defvar d17-wmode nil)
(add-variable-watcher 'd17wf (lambda (_s _n op _w) (when (and (eq op 'unlet) d17-wmode) (error "unlet boom"))))
(defalias 'd17-dwmark (let ((lexical-binding nil)) (byte-compile '(lambda (d17wf) (backtrace-debug 1 t #'backtrace-debug) d17wf))))
(defalias 'd17-lwmark (byte-compile '(lambda (x) (condition-case e (d17-dwmark x) (error (list 'caught (cadr e)))))))
(princ (format "4 %S %S\n" (let ((debugger #'d17-dbg) (d17q4 1)) (setq d17-names '(d17q4) d17-log nil d17-wmode t) (prog1 (d17-lwmark 'z) (setq d17-wmode nil))) d17-log))
(princ (format "5 %S %S\n" (mapcar #'special-variable-p '(d17q1 d17q2 d17q3 d17q4)) (let ((n 0)) (mapbacktrace (lambda (&rest _) (setq n (1+ n)))) n)))
"#,
        ),
        (
            "exit-dyn.el",
            r#";;; -*- lexical-binding: nil -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defvar d17f 'global)
(defvar d17-log nil)
(defalias 'd17-dmark (byte-compile '(lambda (d17f) (backtrace-debug 1 t #'backtrace-debug) (list 'ret d17f))))
(defalias 'd17-dcall (byte-compile '(lambda (x) (list (d17-dmark x) d17f))))
(setq debugger (byte-compile '(lambda (&rest args) (push (list (car args) d17f) d17-log) (if (eq (car args) 'exit) (list 'replaced (cadr args)) nil))))
(princ (format "1 %S %S\n" (d17-dcall 'v) d17-log))
(setq d17-log nil)
(princ (format "2 %S %S\n" (mapcar #'d17-dmark '(w)) d17-log))
(setq d17-log nil)
(princ (format "3 %S %S\n" (let ((d17f 'outer)) (d17-dcall 'x)) d17-log))
"#,
        ),
    ] {
        let probe = corpus.write(name, program);
        assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
    }
}

#[test]
fn the_memory_profiler_files_a_byte_code_callback_under_mapc() {
    // profiler.c's malloc_probe from a byte-code callback that mapc calls:
    // the sample's backtrace holds the callback with mapc as its caller.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "prof.el",
        r#";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(defun d17-alloc (_) (make-string 4096 ?x))
(byte-compile 'd17-alloc)
(profiler-memory-start)
(mapc #'d17-alloc (make-list 200 0))
(let ((log (profiler-memory-log)) (found nil))
  (profiler-memory-stop)
  (maphash (lambda (k _v) (let ((l (append k nil))) (when (and (memq 'd17-alloc l) (eq (cadr (memq 'd17-alloc l)) 'mapc)) (setq found t)))) log)
  (princ (format "%S\n" found)))
"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

/// BINARY's run of ARGS from the corpus directory with
/// EMAXX_TRACE_LOAD_ERRORS set, which Emaxx latches at startup for its
/// trace of byte-code errors and GNU does not read: stdout, stderr and
/// the exit status, the corpus directory replaced as `Corpus::run' does.
fn run_tracing(corpus: &Corpus, binary: &Path, args: &[&str]) -> Run {
    let Output {
        status,
        stdout,
        stderr,
    } = Command::new(binary)
        .args(args)
        .current_dir(&corpus.directory)
        .env("HOME", &corpus.directory)
        .env("LC_ALL", "C")
        .env("EMAXX_TRACE_LOAD_ERRORS", "1")
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let normalize = |bytes: &[u8]| {
        String::from_utf8_lossy(bytes).replace(&corpus.directory.display().to_string(), "CORPUS")
    };
    (normalize(&stdout), normalize(&stderr), status.code())
}

#[test]
fn byte_code_activations_entered_from_c_end_as_exec_byte_code_ends_them() {
    // bytecode.c:exec_byte_code called from C (funcall_lambda, for mapcar,
    // mapc, funcall and apply) enters its frame, pushes the arguments and
    // returns at that frame's Breturn; a signal or a throw leaves it by
    // the handler's longjmp, which restores the frame, the specpdl and
    // the handlers of the catcher.  The same from Rust: a callee that
    // pushes and pops a condition-case or a catch and returns; a signal
    // from a nested call under a dynamic let and an unwind-protect, whose
    // unwind forms run and bindings are undone in GNU's order; a throw
    // through two activations; activations nested through mapc, mapcar
    // and apply; a callee whose code string a function it calls stores
    // into; the byte-code stack's overflow where C enters a frame, and
    // the calls after it, for a frame the verified loop enters and for
    // one too deep for verification; a dynamic-binding callee; a loop
    // long enough for the quit check; a collection; and frames marked
    // for the debugger at their exit.  The backtrace is as deep after
    // each as before.  The run with Emaxx's trace of byte-code errors latched,
    // where every Bcall takes its full arm, gives the same answers and
    // writes nothing for an error a handler takes.
    let corpus = Corpus::new();
    let program = corpus.write(
        "activations.el",
        r##";;; -*- lexical-binding: t -*-
;; Byte-code activations entered from C.
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defvar zz-n 0)
(defvar zz-log nil)
(defvar zz-dyn 'global)
(defmacro zz-probe (&rest body)
  `(progn (setq zz-n (1+ zz-n))
          (princ (format "%d: %S\n" zz-n
                         (condition-case e (progn ,@body) (t (list 'signal e)))))))
(define-error 'zz-error "zz error")
(defun zz-depth () (let ((n 0)) (mapbacktrace (lambda (&rest _) (setq n (1+ n)))) n))
;; A callee that pushes and pops a handler and returns.
(defun zz-cc (x) (condition-case nil (car x) (error 'caught)))
(defun zz-catch (x) (catch 'zz-tag (if (consp x) (throw 'zz-tag (car x)) x)))
(defun zz-cc-nested (x) (condition-case nil (zz-cc-inner x) (zz-error 'outer-caught)))
(defun zz-cc-inner (x) (condition-case nil (signal 'zz-error (list x)) (wrong-type-argument 'inner-caught)))
;; A signal from a nested call under a dynamic let and an unwind-protect.
(defun zz-inner (x) (push (list 'inner zz-dyn) zz-log) (signal 'zz-error (list x zz-dyn)))
(defun zz-mid (x)
  (let ((zz-dyn 'mid))
    (unwind-protect (zz-inner x)
      (push (list 'mid-unwind zz-dyn) zz-log))))
(defun zz-mid-2 (x)
  (unwind-protect (let ((zz-dyn 'mid-2)) (zz-inner x))
    (push (list 'mid-2-unwind zz-dyn) zz-log)))
(defun zz-outer (f x)
  (let ((zz-dyn 'outer))
    (unwind-protect (car (mapcar f (list x)))
      (push (list 'outer-unwind zz-dyn) zz-log))))
(defun zz-outer-caught (f x)
  (let ((zz-dyn 'outer))
    (list (condition-case e (car (mapcar f (list x))) (zz-error (list 'caught e zz-dyn)))
          zz-dyn)))
;; A throw through two activations.
(defun zz-thrower (x) (throw 'zz-tag (list 'thrown x zz-dyn)))
(defun zz-through (x)
  (let ((zz-dyn 'through))
    (unwind-protect (mapc #'zz-thrower (list x))
      (push (list 'through-unwind zz-dyn) zz-log))))
(defun zz-catcher (x) (list (catch 'zz-tag (mapc #'zz-through (list x)) 'not-thrown) zz-dyn))
;; Nested activations.
(defvar zz-acc 0)
(defun zz-leaf (x) (setq zz-acc (+ zz-acc x)))
(defun zz-nest (l) (mapc #'zz-leaf l) (length l))
(defun zz-nest-3 (ll) (apply #'+ (mapcar #'zz-nest ll)))
(defun zz-leaf-err (x) (if (= x 2) (car x) x))
(defun zz-nest-cc (l) (condition-case e (mapcar #'zz-leaf-err l) (wrong-type-argument (list 'nest-caught (cdr e)))))
(dolist (f '(zz-depth zz-cc zz-catch zz-cc-nested zz-cc-inner zz-inner zz-mid zz-mid-2 zz-outer
             zz-outer-caught zz-thrower zz-through zz-catcher zz-leaf zz-nest zz-nest-3
             zz-leaf-err zz-nest-cc))
  (byte-compile f))
(defmacro zz-same-depth (&rest body)
  `(let* ((before (zz-depth)) (value (progn ,@body)) (after (zz-depth)))
     (list value (= before after))))
;; 1-4: handlers pushed and popped in the callee.
(zz-probe (zz-same-depth (mapcar #'zz-cc '((1) nil 2 (3)))))
(zz-probe (zz-same-depth (mapcar #'zz-catch '((1) 2 (3)))))
(zz-probe (list (funcall #'zz-cc 5) (apply #'zz-cc '((6))) (zz-cc '(7))))
(zz-probe (zz-same-depth (list (mapcar #'zz-cc-nested '(1 2)) (condition-case e (throw 'zz-tag 1) (no-catch e)))))
;; 5-9: a signal from a nested call, its unwind forms and bindings.
(zz-probe (setq zz-log nil)
          (list (condition-case e (zz-same-depth (mapcar #'zz-mid '(1))) (zz-error (list 'caught e zz-dyn)))
                zz-dyn (reverse zz-log)))
(zz-probe (setq zz-log nil)
          (list (condition-case e (mapcar #'zz-mid-2 '(2)) (zz-error (list 'caught e zz-dyn)))
                zz-dyn (reverse zz-log)))
(zz-probe (setq zz-log nil)
          (list (condition-case e (zz-outer #'zz-mid 3) (zz-error (list 'caught e zz-dyn)))
                zz-dyn (reverse zz-log)))
(zz-probe (setq zz-log nil)
          (zz-same-depth (list (mapcar (lambda (x) (zz-outer-caught #'zz-mid-2 x)) '(4 5)) zz-dyn (reverse zz-log))))
(zz-probe (setq zz-log nil)
          (list (condition-case e
                    (handler-bind ((zz-error (lambda (err) (push (list 'handler err zz-dyn) zz-log))))
                      (zz-outer #'zz-mid 6))
                  (zz-error (list 'caught e zz-dyn)))
                zz-dyn (reverse zz-log)))
;; 10-12: a throw through two activations.
(zz-probe (setq zz-log nil)
          (zz-same-depth (list (catch 'zz-tag (mapc #'zz-through '(7))) zz-dyn (reverse zz-log))))
(zz-probe (setq zz-log nil)
          (zz-same-depth (list (mapcar #'zz-catcher '(8 9)) zz-dyn (reverse zz-log))))
(zz-probe (setq zz-log nil)
          (list (condition-case e (mapc #'zz-through '(10)) (no-catch (list 'no-catch e zz-dyn))) (reverse zz-log)))
;; 13-15: nested activations.
(zz-probe (setq zz-acc 0) (zz-same-depth (list (mapcar #'zz-nest '((1 2) (3) ())) zz-acc)))
(zz-probe (setq zz-acc 0) (list (zz-nest-3 '((1 2) (3 4 5))) (funcall #'zz-nest-3 '((6))) zz-acc))
(zz-probe (zz-same-depth (mapcar #'zz-nest-cc '((1 3) (1 2 3) (4)))))
;; 16-19: a callee whose code string is stored into by a function it calls.
(defvar zz-code (unibyte-string #o300 #o040 #o210 #o301 #o207))
(defalias 'zz-patched (make-byte-code 257 zz-code [zz-patch old new] 3))
(defvar zz-patch-byte #o302)
(defun zz-patch () (aset zz-code 3 zz-patch-byte) nil)
(defun zz-patch-bc () (aset zz-code 3 zz-patch-byte) nil)
(byte-compile 'zz-patch-bc)
(zz-probe (list (mapcar #'zz-patched '(1 2)) (append zz-code nil)))
(zz-probe (setq zz-patch-byte #o301) (list (funcall #'zz-patched 1) (mapcar #'zz-patched '(1)) (append zz-code nil)))
(defalias 'zz-patched-bc (make-byte-code 257 zz-code [zz-patch-bc old new] 3))
(zz-probe (setq zz-patch-byte #o302) (list (mapcar #'zz-patched-bc '(1 2)) (zz-patched-bc 3) (append zz-code nil)))
(zz-probe (setq zz-patch-byte #o301) (list (mapcar #'zz-patched-bc '(1 2)) (append zz-code nil)))
;; 20-27: the byte-code stack's overflow where C enters a frame, for
;; frames of 60000 words and of 100000.
(defvar zz-levels 0)
(defun zz-deep (n) (setq zz-levels (1+ zz-levels)) (if (= n 0) 'bottom (car (mapcar #'zz-deep (list (1- n))))))
(byte-compile 'zz-deep)
(defvar zz-deep-code (symbol-function 'zz-deep))
(dolist (depth '(60000 100000))
  (defalias 'zz-deep
    (make-byte-code (aref zz-deep-code 0) (aref zz-deep-code 1) (aref zz-deep-code 2) depth))
  (zz-probe (setq zz-levels 0) (list (zz-deep 3) zz-levels))
  (zz-probe (setq zz-levels 0) (zz-same-depth (list (condition-case e (zz-deep 20) (error (list 'caught e))) zz-levels)))
  (zz-probe (setq zz-levels 0) (list (condition-case e (mapcar #'zz-deep '(20)) (error (list 'caught e))) zz-levels))
  (zz-probe (setq zz-levels 0) (list (zz-deep 3) (mapcar #'zz-deep '(1 2)) zz-levels)))
;; 28-29: a dynamic-binding callee, its formals bound around the frame.
(defvar zz-dyn-reader (byte-compile (eval '(lambda (zz-dyn) (list zz-dyn (symbol-value 'zz-dyn))) nil)))
(zz-probe (list (byte-code-function-p zz-dyn-reader) (aref zz-dyn-reader 0)))
(zz-probe (zz-same-depth (list (mapcar zz-dyn-reader '(1 2)) (funcall zz-dyn-reader 3) zz-dyn)))
;; 30-32: a loop long enough for the quit check, a collection, and a frame
;; marked for the debugger at its exit, inside an activation C entered.
(defun zz-loop (n) (let ((i 0) (s 0)) (while (< i n) (setq s (+ s i) i (1+ i))) s))
(defun zz-gc (x) (garbage-collect) (list x (make-string 3 ?a)))
(defun zz-marked (x) (backtrace-debug 1 t) (list 'marked x))
(defun zz-calls-marked (x) (list 'outer (zz-marked x)))
(dolist (f '(zz-loop zz-gc zz-marked zz-calls-marked)) (byte-compile f))
(zz-probe (zz-same-depth (mapcar #'zz-loop '(1000 10 0 3000))))
(zz-probe (zz-same-depth (mapcar #'zz-gc '(1 2))))
(zz-probe (let ((debugger (lambda (&rest args)
                            (push args zz-log)
                            (if (eq (car args) 'exit) (list 'replaced (cadr args)) nil)))
                (zz-log nil))
            (list (mapcar #'zz-calls-marked '(1 2)) (mapcar #'zz-marked '(3)) (reverse zz-log))))
"##,
    );
    let args = ["--batch", "-Q", "-l", &program];
    let (actual, expected) = both(&corpus, &args);
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
    assert_eq!(
        run_tracing(&corpus, emaxx(), &args),
        expected,
        "Emaxx tracing byte-code errors (left) and GNU (right) differ"
    );
}

#[test]
fn the_trace_of_byte_code_errors_is_written_for_an_error_no_handler_takes() {
    // Emaxx's own diagnostic, latched from EMAXX_TRACE_LOAD_ERRORS at
    // startup: a byte-code operation's error that no condition-case or
    // handler-bind is about to take is written to stderr with the
    // operation and its offset, once for each activation it leaves.  A
    // thread's function runs under no handler: the `car' in the callee
    // mapcar entered and the call of mapcar in the thread's function are
    // traced, an error a condition-case takes is not, and Lisp sees what
    // GNU's sees either way.
    let corpus = Corpus::new();
    let program = corpus.write(
        "trace.el",
        r##";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defun zz-err (x) (car x))
(defun zz-in-thread () (mapcar #'zz-err '(1)))
(defun zz-caught-in-thread () (condition-case e (mapcar #'zz-err '(2)) (error (list 'caught e))))
(dolist (f '(zz-err zz-in-thread zz-caught-in-thread)) (byte-compile f))
(princ (format "1 %S\n" (condition-case e (mapcar #'zz-err '(0)) (error e))))
(princ (format "2 %S\n" (list (condition-case e (thread-join (make-thread #'zz-in-thread)) (error (list 'joined e)))
                              (thread-last-error t))))
(princ (format "3 %S\n" (list (thread-join (make-thread #'zz-caught-in-thread)) (thread-last-error t))))
(princ (format "4 %S\n" (mapcar #'zz-err '((3)))))
"##,
    );
    let args = ["--batch", "-Q", "-l", &program];
    let (actual, expected) = both(&corpus, &args);
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
    assert_eq!(expected.1, "", "GNU writes nothing to stderr");
    let (out, err, status) = run_tracing(&corpus, emaxx(), &args);
    assert_eq!((&out, status), (&expected.0, expected.2));
    assert_eq!(
        err,
        "bytecode operation Car failed at byte offset 0: \
         SignalValue((wrong-type-argument listp 1))\n\
         bytecode operation Call(2) failed at byte offset 3: \
         SignalValue((wrong-type-argument listp 1))\n"
    );
}

#[test]
fn a_function_c_calls_with_no_name_is_recorded_and_entered_as_ffuncall_does() {
    // eval.c:Ffuncall from C with no call name (fns.c:mapcar1's call1, a
    // hook's function from run_hook_with_args, `funcall' itself) records
    // FN as given with the arguments (record_in_backtrace), takes a
    // symbol's function cell (funcall_general), and funcall_lambda and
    // exec_byte_code bind or push the arguments with an optional's nil;
    // the call's exit pops the record and the depth.  Byte code of one to
    // three arguments, by its symbol and as the closure itself, an
    // interpreted closure of the same arguments, and the subr
    // backtrace-frame--internal, called with too few, enough and too
    // many arguments by `funcall', run-hook-with-args-until-success and
    // mapcar: each answers its record as `backtrace-frame' reads it, the
    // formals or GNU's wrong-number-of-arguments; three thousand calls by
    // mapcar leave the depth as they found it.  The calls are made from
    // the main thread, where a native call is active, and again in a Lisp
    // thread's body, where none is: Emaxx's call from Rust takes its plain
    // way in both.
    let corpus = Corpus::new();
    let program = corpus.write(
        "unnamed-calls.el",
        r##";;; -*- lexical-binding: t -*-
(progn
  (defvar zz-f nil)
  (defalias 'zz-bt
    #'(lambda (nframes base)
        (backtrace-frame--internal
         #'(lambda (evald func args _) (cons evald (cons func args))) nframes base)))
  (defalias 'zz-frame (make-byte-code 0 (unibyte-string #o300 #o301 #o302 #o42 #o207) [zz-bt 1 zz-frame] 3))
  (defalias 'zz-frame2 (make-byte-code 0 (unibyte-string #o300 #o301 #o302 #o42 #o207) [zz-bt 2 zz-frame2] 3))
  (defalias 'zz-args (make-byte-code 769 (unibyte-string 2 2 2 #o300 #o40 #o106 #o207) [zz-frame] 7)))
(defun zz-calls ()
  (dolist (callee '('zz-args (symbol-function 'zz-args) (eval '#'(lambda (a &optional b c) (list a b c (zz-frame2))) t) 'backtrace-frame--internal (symbol-function 'backtrace-frame--internal)))
    (setq zz-f (eval callee))
    (dolist (args (if (subrp (indirect-function zz-f)) (list (list 'list 0 'backtrace-frame--internal)) '(() (1) (1 2) (1 2 3) (1 2 3 4))))
      (let ((d (condition-case e (apply #'funcall zz-f args) (error e)))
            (r (condition-case e (apply #'run-hook-with-args-until-success 'zz-f args) (error e)))
            (m (if (= (length args) 1) (condition-case e (mapcar zz-f args) (error e)) 'skip)))
        (prin1 (list callee args d r m))
        (terpri))))
  (prin1 (list 'many (condition-case e (length (mapcar 'zz-args (make-list 3000 1))) (error e))
               (condition-case e (length (mapcar (symbol-function 'zz-args) (make-list 3000 1))) (error e))))
  (terpri))
;; From the main thread, then in a Lisp thread's body, where no native
;; call is active.
(zz-calls)
(thread-join (make-thread #'zz-calls))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_subrs_record_marked_by_backtrace_debug_enters_the_debugger_once_at_bcalls_exit() {
    // bytecode.c's Bcall of a subr: record_in_backtrace, funcall_subr,
    // then `lisp_eval_depth--', `if (backtrace_debug_on_exit (specpdl_ptr
    // - 1)) val = call_debugger (list2 (Qexit, val))' with the record
    // still in place, and `specpdl_ptr--'.  zz-t1 is GNU 30.2's byte code
    // of (defun zz-t1 (f args) (list (apply f args) 'after)), zz-mark of
    // (defun zz-mark (&rest _) (backtrace-debug 0 t 'apply) 'marked),
    // which marks the record of the `apply' byte code called: the
    // debugger is entered once for each marked call, with (exit marked),
    // sees the record marked (`mapbacktrace' from it), and its value is
    // the call's; with max-lisp-eval-depth at 100 the debugger's room
    // (call_debugger's max_ensure_room, 100 above the depth already
    // lowered) decides the value it reads.  Two thousand calls, every
    // other one marked, leave the depth as they found it.
    let corpus = Corpus::new();
    let program = corpus.write(
        "subr-exit-debugger.el",
        r##";;; -*- lexical-binding: t -*-
(defvar zz-log nil)
(defvar zz-count 0)
(defalias 'zz-mark (make-byte-code 128 (unibyte-string 192 193 194 195 35 196 135) [backtrace-debug 0 t apply marked] 6))
(defalias 'zz-t1 (make-byte-code 514 (unibyte-string 192 2 2 34 193 68 135) [apply after] 5))
(setq debugger
      #'(lambda (&rest args)
          (setq zz-count (1+ zz-count))
          (when zz-log
            (let ((frames nil))
              (mapbacktrace #'(lambda (evald fn fargs flags) (when (< (length frames) 2) (push (list evald fn fargs flags) frames))) 'apply)
              (setcdr zz-log (cons (list args (nreverse frames) max-lisp-eval-depth) (cdr zz-log)))))
          'debugged))
(setq zz-log (list 'log))
(prin1 (list (zz-t1 #'zz-mark '(1 2)) (zz-t1 #'zz-mark nil) (zz-t1 #'ignore '(3)) zz-count (reverse (cdr zz-log))))
(terpri)
(setq zz-log (list 'log))
(prin1 (list (let ((max-lisp-eval-depth 100)) (zz-t1 #'zz-mark '(3))) (mapcar #'caddr (cdr zz-log))))
(terpri)
(setq zz-log nil zz-count 0)
(prin1 (condition-case e
           (let ((i 0)) (while (< i 2000) (zz-t1 (if (= (% i 2) 0) #'zz-mark #'ignore) (list i)) (setq i (1+ i))) (list i zz-count))
         (error e)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_subr_byte_code_calls_stores_into_the_callers_code_and_the_frame_runs_the_stored_bytes() {
    // exec_byte_code reads its code through bytestr_data, which an aset
    // of the code string changes in place: after Bcall's funcall_subr the
    // frame runs on (NEXT) from the stored bytes.  zz-t2's code (constant
    // funcall; constant zz-poke; call 1; constant old; list2; return) is
    // the string zz-poke stores into through `funcall', a subr the byte
    // code calls: the stored byte makes its fourth op `constant new'.
    // zz-t2b, GNU 30.2's byte code of (defun zz-t2b () (list (zz-t2)
    // 'done)), calls it from byte code in turn.
    let corpus = Corpus::new();
    let program = corpus.write(
        "subr-code-store.el",
        r##";;; -*- lexical-binding: t -*-
(defvar zz-n 0)
(defvar zz-code (unibyte-string 192 193 33 194 68 135))
(defalias 'zz-poke #'(lambda () (setq zz-n (1+ zz-n)) (aset zz-code 3 195) zz-n))
(defalias 'zz-t2 (make-byte-code 0 zz-code [funcall zz-poke old new] 2))
(prin1 (list (zz-t2) (zz-t2) (progn (aset zz-code 3 194) (zz-t2)) (append zz-code nil)))
(terpri)
(defalias 'zz-t2b (make-byte-code 0 (unibyte-string 192 32 193 68 135) [zz-t2 done] 2))
(prin1 (list (progn (aset zz-code 3 194) (zz-t2b)) (zz-t2b) zz-n))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_subr_byte_code_calls_signals_throws_and_reads_the_backtrace_as_gnus_does() {
    // GNU 30.2's byte code of (defun zz-t3 (x) (condition-case e (list
    // 'ok (signal 'zz-error (list x))) (zz-error (list 'caught e
    // (zz-up))))), (defun zz-t4 (x) (list 'not-reached (throw 'zz-tag
    // (list 'thrown x (zz-up))))) and (defun zz-t5 (x args) (list
    // (backtrace-frame--internal #'list 0 'backtrace-frame--internal)
    // (apply #'zz-bt args) x)): Bcall of `signal', caught by the frame's
    // own handler with the subr's record gone (unbind_to and the
    // handler's restored specpdl_ptr); of `throw' to a catch above the
    // frame; and of subrs that read the backtrace, which holds the subr's
    // record with its evaluated arguments as record_in_backtrace wrote
    // it.  Two thousand signals and throws leave the depth as they found
    // it, and a throw's leaves its caller's frame the innermost.  A
    // `handler-bind' handler (eval.c's signal_or_quit runs it from
    // `signal' itself) sees the record of the `signal' that byte code
    // called, with the frames below it.  Each part's error is its own.
    let corpus = Corpus::new();
    let program = corpus.write(
        "subr-nonlocal-exits.el",
        r##";;; -*- lexical-binding: t -*-
(define-error 'zz-error "zz")
(defalias 'zz-up #'(lambda () (backtrace-frame 1 #'zz-up)))
(defalias 'zz-t3 (make-byte-code 257 (unibyte-string 192 49 13 0 193 194 195 3 67 34 68 48 135 196 1 197 32 69 135) [(zz-error) ok signal zz-error caught zz-up] 5))
(defalias 'zz-t4 (make-byte-code 257 (unibyte-string 192 193 194 195 4 196 32 69 34 68 135) [not-reached throw zz-tag thrown zz-up] 7))
(defalias 'zz-t5 (make-byte-code 514 (unibyte-string 192 193 194 192 35 195 196 3 34 3 69 135) [backtrace-frame--internal list 0 apply zz-bt] 6))
(defun zz-bt (&rest _)
  (let ((lines (split-string (with-output-to-string (backtrace)) "\n")) kept)
    (while (and lines (not (string-prefix-p "  zz-t5(" (car kept))))
      (push (pop lines) kept))
    (list (nreverse kept) (backtrace-frame 1 'zz-bt) (backtrace-frame 2 'zz-bt))))
(byte-compile 'zz-bt)
(defvar zz-seen nil)
(defun zz-t3h (x)
  (condition-case e
      (handler-bind ((zz-error (lambda (_) (setq zz-seen (list (backtrace-frame 0 'signal) (backtrace-frame 0 'zz-t3h))))))
        (list 'ok (signal 'zz-error (list x))))
    (zz-error (list 'caught e zz-seen (zz-up)))))
(byte-compile 'zz-t3h)
(defun zz-after-throw (x) (list (catch 'zz-tag (zz-t4 x)) (zz-up)))
(prin1 (condition-case e (list (zz-t3 1) (zz-t3h 2) (let ((i 0)) (while (< i 2000) (zz-t3 i) (setq i (1+ i))) i)) (error (list 'error e))))
(terpri)
(prin1 (condition-case e (list (zz-after-throw 1) (let ((i 0)) (while (< i 2000) (catch 'zz-tag (zz-t4 i)) (setq i (1+ i))) i)) (error (list 'error e))))
(terpri)
(prin1 (condition-case e (zz-t5 1 '(a b)) (error (list 'error e))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_subr_byte_code_calls_files_the_memory_profilers_samples_under_its_record() {
    // profiler.c's malloc_probe records the backtrace at the allocation:
    // make-string's large string (alloc.c's allocate_string_data, its own
    // lisp_malloc) is filed under the record Bcall wrote for make-string,
    // above the caller's, which Emaxx files when the call takes its record
    // off (twenty strings, after a collection: none starts on the way).
    // zz-t6 is GNU 30.2's byte code of (defun zz-t6
    // (n) (let ((i 0) r) (while (< i n) (setq r (make-string 3000 ?a))
    // (setq i (1+ i))) (length r))).
    let corpus = Corpus::new();
    let program = corpus.write(
        "subr-memory-profile.el",
        r##";;; -*- lexical-binding: t -*-
(defalias 'zz-t6 (make-byte-code 257 (unibyte-string 192 193 1 3 87 131 21 0 194 195 196 34 178 1 1 84 178 2 130 2 0 71 135) [0 nil make-string 3000 97] 6))
(garbage-collect)
(profiler-memory-start)
(zz-t6 20)
(profiler-memory-stop)
(let ((under-subr nil))
  (maphash (lambda (key _)
             (when (and (eq (aref key 0) 'make-string) (eq (aref key 1) 'zz-t6))
               (setq under-subr t)))
           (profiler-memory-log))
  (prin1 under-subr))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_native_catch_left_by_its_inline_pop_is_no_catch_of_a_later_throw() {
    // comp.c's pop_handler is `current_thread->m_handlerlist =
    // current_thread->m_handlerlist->next', inline: a native function that
    // leaves its catch or condition-case and then calls code that throws to
    // the catch's tag or signals its condition finds handlerlist without it,
    // as Fthrow and signal_or_quit walk it; with no other catch the throw
    // signals no-catch.  Each catch of zz-n3 is left in turn, one inside
    // another, before its throw; five hundred calls leave the list as they
    // found it.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-inline-pops.el",
        r##";;; -*- lexical-binding: t -*-
(define-error 'zz-err "zz")
(defun zz-throw (tag v) (throw tag v))
(defun zz-sig (v) (signal 'zz-err (list v)))
;; A catch left by its inline pop, then a throw to its tag from below.
(defun zz-n1 (x f)
  (let ((a (catch 'zz-t (if (eq x 'early) (throw 'zz-t 'caught-early) 'normal))))
    (list a (funcall f 'zz-t x))))
(native-compile 'zz-n1)
;; A condition-case left by its inline pop, then a signal from below.
(defun zz-n2 (x f)
  (let ((a (condition-case nil (if (eq x 'early) (signal 'zz-err nil) 'normal) (zz-err 'caught-early))))
    (list a (funcall f x))))
(native-compile 'zz-n2)
;; Several catches left in turn, one inside another, then a throw.
(defun zz-n3 (f)
  (let ((r nil))
    (dotimes (i 3)
      (push (catch 'zz-t (catch 'zz-u (if (= i 1) (throw 'zz-u i) i))) r))
    (push (funcall f 'zz-t 'after) r)
    r))
(native-compile 'zz-n3)
(prin1 (list (catch 'zz-t (zz-n1 'late #'zz-throw))
             (catch 'zz-t (zz-n1 'early #'zz-throw))
             (condition-case e (zz-n1 'late #'zz-throw) (no-catch (list 'no-catch e)))
             (condition-case e (zz-n2 'late #'zz-sig) (zz-err (list 'outer e)))
             (condition-case e (zz-n2 'early #'zz-sig) (zz-err (list 'outer e)))
             (catch 'zz-t (zz-n3 #'zz-throw))
             (condition-case e (zz-n3 #'zz-throw) (no-catch (list 'no-catch e)))
             (let ((i 0) (n 0)) (while (< i 500) (when (eq (catch 'zz-t (zz-n1 'late #'zz-throw)) 'late) (setq n (1+ n))) (setq i (1+ i))) n)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn each_level_of_interleaved_native_byte_code_and_interpreted_frames_takes_its_throw() {
    // eval.c:Fthrow walks handlerlist from the innermost entry for the catch
    // of its tag, whatever pushed it (internal_catch, Bpushcatch, comp.c's
    // push_handler), and unwind_to_catch unbinds and pops every entry above
    // it; signal_or_quit finds the innermost condition-case whose clause
    // names the signal's condition.  Native, byte-code, interpreted and
    // native frames, each with its own catch and condition-case, under an
    // interpreted catch: a throw from the innermost reaches each level, and
    // each condition reaches its own handler; then a native catch whose call
    // has returned is no catch of a throw that follows from byte code.
    let corpus = Corpus::new();
    let program = corpus.write(
        "nested-catch-levels.el",
        r##";;; -*- lexical-binding: t -*-
;; Native, byte code and interpreted frames interleaved, each with a
;; catch of its own, and a throw from the innermost to each level.
(defvar zz-log nil)
(defun zz-d (to) (catch 'zz-d (push 'd zz-log) (throw to (list 'thrown-to to)) 'd-normal))
(native-compile 'zz-d)
(defun zz-c (to) (list 'c (catch 'zz-c (zz-d to))))
(defun zz-b (to) (list 'b (catch 'zz-b (zz-c to))))
(byte-compile 'zz-b)
(defun zz-a (to) (list 'a (catch 'zz-a (zz-b to))))
(native-compile 'zz-a)
(defun zz-outer (to) (list 'outer (catch 'zz-o (zz-a to))))
(prin1 (mapcar #'zz-outer '(zz-d zz-c zz-b zz-a zz-o)))
(terpri)
;; The same with signals and condition-cases.
(define-error 'zz-e1 "e1")
(define-error 'zz-e2 "e2")
(define-error 'zz-e3 "e3")
(define-error 'zz-e4 "e4")
(defun zz-sd (c) (condition-case e (signal c (list 'from-d)) (zz-e1 (list 'd e))))
(native-compile 'zz-sd)
(defun zz-sc (c) (condition-case e (zz-sd c) (zz-e2 (list 'c e))))
(defun zz-sb (c) (condition-case e (zz-sc c) (zz-e3 (list 'b e))))
(byte-compile 'zz-sb)
(defun zz-sa (c) (condition-case e (zz-sb c) (zz-e4 (list 'a e))))
(native-compile 'zz-sa)
(prin1 (mapcar (lambda (c) (condition-case e (zz-sa c) (error (list 'top e)))) '(zz-e1 zz-e2 zz-e3 zz-e4 error)))
(terpri)
;; A catch inside a native function's catch, the inner one's tag thrown
;; from byte code after the inner native call returned.
(defun zz-inner (tag) (catch tag 'inner-done))
(native-compile 'zz-inner)
(defun zz-after (tag) (list (zz-inner tag) (catch 'zz-x (throw tag 'second))))
(byte-compile 'zz-after)
(prin1 (list (catch 'zz-y (zz-after 'zz-y)) (condition-case e (zz-after 'zz-z) (no-catch e))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn handler_bind_meets_native_handlers_where_handlerlist_has_them() {
    // signal_or_quit walks handlerlist once from the innermost entry: a
    // CONDITION_CASE whose clause matches stops it, a CATCHER is passed over,
    // and a HANDLER_BIND whose conditions match calls its handler with a
    // SKIP_CONDITIONS entry over the entries from the signal to the
    // handler's form, so a signal from the handler passes over a native
    // condition-case between them.  Handlers bound around native functions
    // with a catch or a condition-case, inside native code around byte code,
    // throwing to a native catch, signalling into a native condition-case of
    // their own, and nested.
    let corpus = Corpus::new();
    let program = corpus.write(
        "handler-bind-native.el",
        r##";;; -*- lexical-binding: t -*-
(define-error 'zz-err "zz")
(define-error 'zz-err2 "zz2")
(defvar zz-log nil)
(defun zz-native-case (f) (condition-case e (funcall f) (zz-err (list 'native-caught e))))
(native-compile 'zz-native-case)
(defun zz-native-case2 (f) (condition-case e (funcall f) (zz-err2 (list 'native-caught2 e))))
(native-compile 'zz-native-case2)
(defun zz-native-catch (f) (catch 'zz-x (funcall f)))
(native-compile 'zz-native-catch)
(defun zz-bc-case (f) (condition-case e (funcall f) (zz-err (list 'bc-caught e))))
(byte-compile 'zz-bc-case)
(defun zz-native-hb (f) (handler-bind ((zz-err (lambda (e) (push (list 'native-hb e) zz-log)))) (funcall f)))
(native-compile 'zz-native-hb)
(defun zz-sig () (signal 'zz-err '(1)))
(defmacro zz-run (&rest body)
  `(progn (setq zz-log nil)
          (let ((r (condition-case e (progn ,@body) (error (list 'top e)))))
            (prin1 (list r (reverse zz-log))) (terpri))))
;; A native condition-case inside handler-bind: the handler is not run.
(zz-run (handler-bind ((zz-err (lambda (e) (push (list 'hb e) zz-log)))) (zz-native-case #'zz-sig)))
;; A native catch is no condition-case: the handler runs, the signal goes on.
(zz-run (handler-bind ((zz-err (lambda (e) (push (list 'hb e) zz-log)))) (zz-native-catch #'zz-sig)))
;; A native condition-case for another error: the handler runs.
(zz-run (handler-bind ((zz-err (lambda (e) (push (list 'hb e) zz-log)))) (zz-native-case2 #'zz-sig)))
;; The handler signals: the native condition-case between the form and
;; the first signal is skipped, the outer one catches.
(zz-run (condition-case e
            (handler-bind ((zz-err (lambda (_) (signal 'zz-err2 '(from-handler)))))
              (zz-native-case2 #'zz-sig))
          (zz-err2 (list 'outer e))))
;; The same with the handler-bind in native code around byte code.
(zz-run (zz-native-hb (lambda () (zz-bc-case #'zz-sig))))
(zz-run (zz-native-hb (lambda () (zz-native-catch #'zz-sig))))
(zz-run (zz-native-case (lambda () (zz-native-hb #'zz-sig))))
;; A handler throwing to a native catch between it and the signal.
(zz-run (zz-native-catch (lambda () (handler-bind ((zz-err (lambda (_) (throw 'zz-x 'thrown-by-handler)))) (zz-native-case2 #'zz-sig)))))
;; A handler that signals inside a native condition-case of its own.
(zz-run (handler-bind ((zz-err (lambda (e) (push (zz-native-case2 (lambda () (signal 'zz-err2 (list 'in-handler e)))) zz-log))))
          (zz-native-catch #'zz-sig)))
;; Nested: two handler-binds, the inner handler's signal searched past
;; the native records it skips.
(zz-run (handler-bind ((zz-err2 (lambda (e) (push (list 'outer-hb e) zz-log))))
          (zz-native-case2
           (lambda ()
             (handler-bind ((zz-err (lambda (_) (push 'inner-hb zz-log) (signal 'zz-err2 '(again)))))
               (zz-native-catch (lambda () (zz-native-case2 #'zz-sig))))))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn the_innermost_catch_of_a_tag_takes_the_throw_whatever_frame_pushed_it() {
    // Fthrow takes the first CATCHER of its tag on handlerlist: a catch of a
    // tag that an outer frame also catches takes the throw, whether native
    // code, byte code or the interpreter pushed either, and a native catch
    // of the tag whose call returned leaves the outer one to take it.  Under
    // a native ignore-errors (a condition-case of `error') a throw passes to
    // its catch.
    let corpus = Corpus::new();
    let program = corpus.write(
        "innermost-catch.el",
        r##";;; -*- lexical-binding: t -*-
;; A catch of a tag a later frame also catches: the innermost takes the
;; throw, whatever kind of frame each is.
(defun zz-thr (v) (throw 'zz-t v))
(defun zz-nat (f v) (list 'native (catch 'zz-t (funcall f v))))
(native-compile 'zz-nat)
(defun zz-bc (f v) (list 'bc (catch 'zz-t (funcall f v))))
(byte-compile 'zz-bc)
(defun zz-int (f v) (list 'interp (catch 'zz-t (funcall f v))))
(prin1 (list
        (zz-nat (lambda (v) (zz-int #'zz-thr v)) 1)
        (zz-int (lambda (v) (zz-nat #'zz-thr v)) 2)
        (zz-nat (lambda (v) (zz-bc #'zz-thr v)) 3)
        (zz-bc (lambda (v) (zz-nat #'zz-thr v)) 4)
        (zz-nat (lambda (v) (zz-nat #'zz-thr v)) 5)
        (zz-nat (lambda (v) (zz-nat (lambda (w) (zz-bc #'zz-thr w)) v)) 6)
        (zz-int (lambda (v) (zz-nat (lambda (w) (list 'after-inner (zz-nat #'identity w) (zz-thr w))) v)) 7)))
(terpri)
;; The same tag, a native catch-all of the C core: `throw' inside a
;; native catch under ignore-errors.
(defun zz-nat-ie (v) (ignore-errors (catch 'zz-t (zz-thr v))))
(native-compile 'zz-nat-ie)
(prin1 (list (zz-nat-ie 8) (catch 'zz-t (list (zz-nat-ie 9) (zz-thr 10)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn native_handlers_keep_their_tags_across_collections() {
    // thread.c:mark_one_thread marks each handler's tag_or_ch and val, from
    // m_handlerlist down: a native catch of a tag made fresh, whose body
    // collects and allocates before it throws, still takes the throw, a
    // native condition-case still takes its signal through a collection, and
    // a catch left by its inline pop before a collection is no catch of a
    // throw after it.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-handlers-gc.el",
        r##";;; -*- lexical-binding: t -*-
;; Collections while native handlers are live, then their use: the
;; tags are made fresh, and the bodies collect and allocate before the
;; throws and signals reach them.
(define-error 'zz-err "zz")
(defun zz-churn () (dotimes (_ 20) (make-list 2000 (make-string 10 ?x))) (garbage-collect))
(defun zz-gc-catch (tag f) (catch tag (funcall f) 'normal))
(native-compile 'zz-gc-catch)
(defun zz-gc-case (f) (condition-case e (funcall f) (zz-err (list 'caught (cadr e)))))
(native-compile 'zz-gc-case)
(defun zz-gc-left (tag f)
  ;; A catch left by its inline pop before the collection.
  (list (catch tag 'left) (funcall f)))
(native-compile 'zz-gc-left)
(defvar zz-k 0)
(defun zz-mk () (list (make-string 3 ?t) (setq zz-k (1+ zz-k))))
(prin1 (let ((out nil))
         (dotimes (i 5)
           (let* ((tag (zz-mk))
                  (r (zz-gc-catch tag (lambda () (zz-churn) (throw tag (list 'thrown i (length (car tag))))))))
             (push r out)))
         (push (zz-gc-case (lambda () (zz-churn) (signal 'zz-err (list (make-string 4 ?s))))) out)
         (push (zz-gc-catch 'zz-t (lambda () (zz-gc-case (lambda () (zz-churn) (throw 'zz-t 'through-case))))) out)
         (push (condition-case e (zz-gc-left (zz-mk) (lambda () (zz-churn) 'after-gc)) (error (list 'error e))) out)
         (push (let ((tag (zz-mk))) (condition-case e (zz-gc-left tag (lambda () (zz-churn) (throw tag 'late))) (no-catch (list 'no-catch (cadr e) (eq (cadr e) tag))))) out)
         (nreverse out)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn each_lisp_thread_throws_only_to_its_own_native_catches() {
    // Each Lisp thread has its own handlerlist (thread.h's m_handlerlist,
    // current_thread's): a thread's throw finds none of another thread's
    // catches, native ones included, and signals no-catch; the main thread's
    // throw finds none of a thread's while that thread waits in its native
    // catch; two threads holding native handlers across yields each throw
    // and signal to their own.
    let corpus = Corpus::new();
    let program = corpus.write(
        "thread-native-catches.el",
        r##";;; -*- lexical-binding: t -*-
;; A thread that throws while another holds native handlers: each Lisp
;; thread searches its own handlers.
(defvar zz-log nil)
(defun zz-th-native (f) (catch 'zz-th (list 'main (funcall f))))
(native-compile 'zz-th-native)
(defun zz-th-case (f) (condition-case e (funcall f) (error (list 'case e))))
(native-compile 'zz-th-case)
(defun zz-in-thread ()
  (condition-case e (throw 'zz-th 'from-thread) (no-catch (list 'no-catch (cdr e)))))
;; The main thread's native catch is live while the thread throws.
(prin1 (zz-th-native (lambda () (let ((th (make-thread #'zz-in-thread))) (thread-join th)))))
(terpri)
;; The thread holds a native catch and yields; the main thread throws.
(defvar zz-go nil)
(let ((th (make-thread (lambda () (zz-th-native (lambda () (while (not zz-go) (thread-yield)) (throw 'zz-th 'thread-caught)))))))
  (thread-yield)
  (prin1 (list (condition-case e (throw 'zz-th 'from-main) (no-catch (list 'main-no-catch (cdr e))))
               (progn (setq zz-go t) (thread-join th)))))
(terpri)
;; Both hold native handlers across yields; each signals to its own.
(defvar zz-turns 0)
(defun zz-worker (name)
  (zz-th-case (lambda ()
                (zz-th-native (lambda ()
                                (dotimes (_ 5) (setq zz-turns (1+ zz-turns)) (thread-yield))
                                (if (eq name 'a) (throw 'zz-th (list 'thrown name)) (signal 'error (list name))))))))
(let ((ta (make-thread (lambda () (zz-worker 'a))))
      (tb (make-thread (lambda () (zz-worker 'b)))))
  (prin1 (list (thread-join ta) (thread-join tb) (zz-worker 'main))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn native_ignore_errors_and_condition_case_success_act_as_gnus() {
    // Native code's condition-case is comp.c's push_handler of each clause's
    // conditions, its `:success' clause the code after the pop: ignore-errors
    // catches every error and no throw, a `:success' clause runs with the
    // body's value bound once the handler is popped, so a signal from it is
    // none of its own form's to catch, and three hundred calls leave
    // handlerlist as they found it.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-success.el",
        r##";;; -*- lexical-binding: t -*-
;; ignore-errors and condition-case with :success in native code.
(define-error 'zz-err "zz")
(defun zz-ie (f) (ignore-errors (funcall f)))
(native-compile 'zz-ie)
(defun zz-cs (f) (condition-case e (funcall f) (zz-err (list 'caught e)) (:success (list 'ok e))))
(native-compile 'zz-cs)
(defun zz-cs2 (f) (condition-case nil (funcall f) ((zz-err arith-error) 'either) (:success 'fine)))
(native-compile 'zz-cs2)
(defun zz-cs3 (f) (condition-case e (funcall f) (zz-err (list 'caught e)) (:success (signal 'zz-err (list 'in-success e)))))
(native-compile 'zz-cs3)
(prin1 (list (zz-ie (lambda () 1)) (zz-ie (lambda () (signal 'zz-err nil))) (zz-ie (lambda () (/ 1 0)))
             (condition-case e (zz-ie (lambda () (throw 'zz-t 1))) (no-catch (list 'no-catch e)))
             (catch 'zz-t (zz-ie (lambda () (throw 'zz-t 'thrown))))
             (zz-cs (lambda () 'v)) (zz-cs (lambda () (signal 'zz-err '(x))))
             (condition-case e (zz-cs (lambda () (error "other"))) (error (list 'outer e)))
             (zz-cs2 (lambda () 1)) (zz-cs2 (lambda () (/ 1 0))) (zz-cs2 (lambda () (signal 'zz-err nil)))
             ;; :success's body signalling: no handler of its own form takes it.
             (condition-case e (zz-cs (lambda () (signal 'zz-err '(in-body)))) (zz-err (list 'outer e)))
             (condition-case e (zz-cs3 (lambda () 'v)) (zz-err (list 'outer e)))
             (let ((n 0)) (dotimes (i 300) (when (zz-ie (lambda () (if (= (% i 3) 0) (signal 'zz-err nil) i))) (setq n (1+ n)))) n)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_native_catchs_tag_held_by_its_record_alone_outlives_a_collection() {
    // thread.c:mark_one_thread marks each handler's tag_or_ch: a native catch
    // of a list made for it alone keeps it through the collections under it,
    // so none of the lists made since, thrown to one after another, is that
    // tag, and each throw signals no-catch; a native condition-case's
    // conditions the same.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-catch-own-tag.el",
        r##";;; -*- lexical-binding: t -*-
;; A native catch's tag made for it alone, a collection under it, then
;; throws to conses made since: none is the catch's tag, which the
;; collection kept (thread.c:mark_one_thread marks tag_or_ch), so each
;; signals no-catch.
(defvar zz-hits 0)
(defvar zz-tries 0)
(defun zz-throw-fresh ()
  (garbage-collect)
  (dotimes (_ 3000)
    (let ((tag (list (setq zz-tries (1+ zz-tries)))))
      (condition-case nil (throw tag 'hit) (no-catch nil))))
  'done)
(defun zz-gc-own-tag (n) (catch (list n) (zz-throw-fresh)))
(native-compile 'zz-gc-own-tag)
(defun zz-gc-own-case (n) (condition-case nil (zz-throw-fresh) ((zz-a zz-b) (list 'caught n))))
(native-compile 'zz-gc-own-case)
(prin1 (list (let ((r nil)) (dotimes (i 20) (push (zz-gc-own-tag i) r)) r)
             (zz-gc-own-case 1) zz-tries))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_native_functions_nested_handlers_each_take_their_own_exit() {
    // eval.c:unwind_to_catch pops every handler above its target, unbinding
    // to each one's pdlcount, and stores the value in the target, which native
    // code's fetch_handler pops and reads after the jump: one native
    // function's catches and condition-cases, nested, each the target of a
    // throw or a signal from a function it calls, the inner ones passed over;
    // five hundred exits leave the list as they found it.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-nested-handlers.el",
        r##";;; -*- lexical-binding: t -*-
;; One native function's catches and condition-case nested, each the
;; target of a throw or signal from below: unwind_to_catch pops every
;; handler above its target, and the target's own value is the one
;; native code reads after the jump.
(define-error 'zz-c "zz-c")
(define-error 'zz-d "zz-d")
(defun zz-nest (f)
  (list 'outer
        (catch 'zz-a
          (list 'mid
                (condition-case e
                    (catch 'zz-b
                      (list 'inner (condition-case nil (funcall f) (zz-c 'case-c))))
                  (zz-d (list 'case-d (cdr e))))))))
(native-compile 'zz-nest)
(prin1 (list (zz-nest (lambda () (throw 'zz-a 1)))
             (zz-nest (lambda () (throw 'zz-b 2)))
             (zz-nest (lambda () (signal 'zz-c nil)))
             (zz-nest (lambda () (signal 'zz-d '(3))))
             (zz-nest (lambda () 'plain))
             (condition-case e (zz-nest (lambda () (throw 'zz-e 4))) (no-catch (list 'no-catch e)))
             (condition-case e (progn (zz-nest (lambda () (throw 'zz-a 5))) (throw 'zz-a 6))
               (no-catch (list 'after e)))
             (let ((n 0))
               (dotimes (i 500)
                 (when (equal (zz-nest (lambda () (if (= (% i 2) 0) (throw 'zz-a i) (signal 'zz-d (list i)))))
                              (if (= (% i 2) 0) (list 'outer i) (list 'outer (list 'mid (list 'case-d (list i))))))
                   (setq n (1+ n))))
               n)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_dynamic_binding_functions_formals_are_bound_before_its_frame_is_entered() {
    // eval.c:funcall_lambda specbinds a dynamic-binding function's formals
    // and then calls `exec_byte_code (fun, 0, 0, NULL)', which enters the
    // frame: when the byte-code stack has no room for it, the formal is
    // bound already, and the signal's unwinding undoes the binding.  A
    // watcher of the formal hears the `let' and the `unlet' of the call
    // that overflows, as it hears those of the calls that fit, whether
    // the frame is one the verified loop enters or one too deep for
    // verification.
    let corpus = Corpus::new();
    let program = corpus.write(
        "dynamic-overflow.el",
        r##";;; -*- lexical-binding: t -*-
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defvar zz-wlog nil)
(defvar zz-dyn 'global)
(defvar zz-levels 0)
(defvar zz-dyn-deep nil)
(add-variable-watcher 'zz-dyn (lambda (_sym new op _where) (push (list op new) zz-wlog)))
(defvar zz-dyn-code
  (byte-compile (eval '(lambda (zz-dyn)
                         (setq zz-levels (1+ zz-levels))
                         (if (= zz-dyn 0) 'bottom (car (mapcar zz-dyn-deep (list (1- zz-dyn))))))
                      nil)))
;; Frames of 60000 words, and of 100000.
(dolist (depth '(60000 100000))
  (setq zz-dyn-deep
        (make-byte-code (aref zz-dyn-code 0) (aref zz-dyn-code 1) (aref zz-dyn-code 2) depth))
  (setq zz-wlog nil zz-levels 0)
  (princ (format "%d 1 %S\n" depth (list (funcall zz-dyn-deep 2) zz-levels (reverse zz-wlog) zz-dyn)))
  (setq zz-wlog nil zz-levels 0)
  (princ (format "%d 2 %S\n" depth
                 (list (condition-case e (funcall zz-dyn-deep 20) (error e))
                       zz-levels (reverse zz-wlog) zz-dyn)))
  (setq zz-wlog nil zz-levels 0)
  (princ (format "%d 3 %S\n" depth (list (mapcar zz-dyn-deep '(1)) zz-levels (reverse zz-wlog) zz-dyn))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_frame_that_does_not_fit_signals_under_its_functions_bindings_and_leaves_none() {
    // eval.c:funcall_lambda specbinds a dynamic-binding function's formals
    // and then calls `exec_byte_code (fun, 0, 0, NULL)': when the
    // byte-code stack has no room for the frame, `error' is called with
    // the formals bound, so a `handler-bind' handler, the signal hook and
    // the debugger see the arguments, and the unwinding to the catcher
    // undoes the bindings, so the catcher sees the values from before
    // the call.  The catcher here is directly above the call, with no
    // byte-code activation between them to undo what the callee left: an
    // interpreted `condition-case' around a call by `funcall', by the
    // evaluator, by `mapcar' and by `apply', an `unwind-protect', and C's
    // own catcher of the mode line's `:eval'.  The formal is a plain
    // special variable, one of `&optional' and `&rest' formals with
    // watchers, and a buffer-local one; the frame is one the verified
    // loop enters (60000 words) and one too deep for verification
    // (100000).  funcall_lambda's arity signals come from inside the
    // bindings made before them in the same way.
    let corpus = Corpus::new();
    let program = corpus.write(
        "frame-overflow.el",
        r##";;; -*- lexical-binding: t -*-
;; Dynamic-binding byte-code functions whose frames do not fit, called by
;; interpreted code above eight 60000-word frames.
(require 'bytecomp)
(setq byte-compile-warnings nil)
(defvar zz-log nil)
(defvar zz-dyn 'global)
(defvar zz-a 'ga)
(defvar zz-b 'gb)
(defvar zz-r 'gr)
(defvar-local zz-bl 'default)
(dolist (v '(zz-a zz-b zz-r zz-bl))
  (add-variable-watcher v (lambda (sym new op _where) (push (list op sym new) zz-log))))
(defun zz-big (form depth)
  (let ((c (byte-compile (eval form nil))))
    (make-byte-code (aref c 0) (aref c 1) (aref c 2) depth)))
(defun zz-fill (n thunk)
  (if (> n 0)
      (funcall (make-byte-code 514 (unibyte-string #o300 #o002 #o002 #o042 #o207)
                               (vector #'zz-fill) 60000)
               (1- n) thunk)
    (funcall thunk)))
(defmacro zz-at-full (&rest body) `(zz-fill 8 (lambda () ,@body)))
(defmacro zz-caught (&rest body)
  `(condition-case e (progn ,@body) (error (list 'caught (car e) zz-dyn zz-a zz-b zz-r))))
(defmacro zz-row (n &rest body)
  `(progn (setq zz-log nil)
          (let ((value (progn ,@body)))
            (princ (format "%d %d %S %S\n" depth ,n value (reverse zz-log))))))
(dolist (depth '(60000 100000))
  (let ((zz-deep (zz-big '(lambda (zz-dyn) zz-dyn) depth))
        (zz-three (zz-big '(lambda (zz-a &optional zz-b &rest zz-r) (list zz-a zz-b zz-r)) depth))
        (zz-two (zz-big '(lambda (zz-a zz-b) (list zz-a zz-b)) depth))
        (zz-local (zz-big '(lambda (zz-bl) zz-bl) depth)))
    (defalias 'zz-deep-named zz-deep)
    ;; 1: the catcher directly above the call, under a let of the formal.
    (zz-row 1 (let ((zz-dyn 'outer))
                (list (zz-at-full
                       (let ((lx 'lexical))
                         (list (zz-caught (funcall zz-deep 'inner)) zz-dyn
                               (zz-caught (zz-deep-named 'inner)) zz-dyn
                               lx (special-variable-p 'zz-dyn))))
                      zz-dyn)))
    ;; 2: called by mapcar and apply, under an unwind-protect, and under
    ;; C's own catcher (the mode line's :eval).
    (zz-row 2 (let ((zz-dyn 'outer))
                (zz-at-full
                 (list (zz-caught (mapcar zz-deep '(inner))) zz-dyn
                       (zz-caught (apply zz-deep '(inner))) zz-dyn
                       (zz-caught (unwind-protect (funcall zz-deep 'inner)
                                    (push (list 'unwind zz-dyn) zz-log)))
                       (format-mode-line '(:eval (funcall zz-deep 'inner))) zz-dyn))))
    ;; 3: what runs at the signal sees the formal bound: a handler-bind
    ;; handler, the signal hook, the debugger.
    (zz-row 3 (let ((zz-dyn 'outer))
                (zz-at-full
                 (list (zz-caught
                        (handler-bind ((error (lambda (err) (push (list 'handler (car err) zz-dyn) zz-log))))
                          (funcall zz-deep 'inner)))
                       (zz-caught
                        (let ((signal-hook-function
                               (lambda (sym _data) (push (list 'hook sym zz-dyn) zz-log))))
                          (funcall zz-deep 'inner)))
                       (zz-caught
                        (setq internal-when-entered-debugger -1)
                        (let ((debug-on-error t) (debug-on-signal t)
                              (debugger (lambda (&rest args) (push (list 'debugger (car args) zz-dyn) zz-log))))
                          (funcall zz-deep 'inner)))
                       zz-dyn))))
    ;; 4: &optional and &rest formals: the calls that fit, then the arity
    ;; signal before any frame and the overflow after the bindings.
    (zz-row 4 (list (funcall zz-three 1 2 3 4) (funcall zz-three 1)))
    (zz-row 5 (zz-at-full (list (zz-caught (funcall zz-three))
                                (zz-caught (funcall zz-three 1 2 3))
                                (zz-caught (funcall zz-three 1))
                                zz-a zz-b zz-r)))
    ;; 6: a buffer-local formal.
    (zz-row 6 (with-temp-buffer
                (setq zz-bl 'local)
                (list (zz-at-full (list (condition-case e (funcall zz-local 'arg) (error (list (car e) zz-bl)))
                                        zz-bl))
                      zz-bl (default-value 'zz-bl))))
    ;; 7: an arity signal sees the formals bound before it.
    (zz-row 7 (let ((handler (lambda (err) (push (list 'handler (car err) zz-a zz-b) zz-log))))
                (list (zz-caught (handler-bind ((error handler)) (funcall zz-two 1)))
                      (zz-caught (handler-bind ((error handler)) (funcall zz-two 1 2 3)))
                      (zz-caught (funcall zz-two 1)) zz-a zz-b)))
    ;; 8: the calls after all of it.
    (zz-row 8 (list (funcall zz-deep 'fits) (zz-deep-named 'fits) (funcall zz-three 5 6 7)
                    (funcall zz-two 8 9) zz-dyn zz-a zz-b zz-r))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn byte_code_returning_to_c_with_a_binding_left_is_undone_where_gnu_is_undefined() {
    // Hand-made byte code that returns to C with a Bvarbind it never
    // unbinds.  bytecode.c's Breturn does not look at the specpdl, so
    // Ffuncall's `specpdl_ptr--' takes the binding's record off in place
    // of the call's own, undone by nobody, and every record below is one
    // off: GNU 30.2 dies of a signal before it prints anything (the
    // behaviour is undefined there).  Emaxx's activation undoes what it
    // left above its entry: the variable has its value again when the
    // call returns, called by funcall, by mapcar or by the evaluator.
    // Both are recorded here; Emaxx's answer is its own.
    let corpus = Corpus::new();
    let program = corpus.write(
        "binding-left.el",
        r##";;; -*- lexical-binding: t -*-
(defvar zz-v 'global)
(defalias 'zz-ub1 (make-byte-code 257 (unibyte-string #o301 #o030 #o207) [zz-v bound] 2))
(princ (format "1 %S\n" (list (funcall #'zz-ub1 8) zz-v (default-value 'zz-v))))
(princ (format "2 %S\n" (list (mapcar #'zz-ub1 '(7)) zz-v)))
(princ (format "3 %S\n" (list (let ((zz-v 'let)) (list (zz-ub1 9) zz-v)) zz-v)))
"##,
    );
    let args = ["--batch", "-Q", "-l", &program];
    let (out, err, status) = corpus.run(emaxx(), &args);
    assert_eq!(
        (out.as_str(), err.as_str(), status),
        (
            "1 (8 global global)\n2 ((7) global)\n3 ((9 let) global)\n",
            "",
            Some(0)
        )
    );
    let (gnu_out, _, gnu_status) = corpus.run(&oracle(), &args);
    assert_eq!(
        (gnu_out.as_str(), gnu_status),
        ("", None),
        "GNU 30.2 dies of a signal with nothing printed"
    );
}

#[test]
fn set_buffer_multibyte_is_fset_buffer_multibyte() {
    // buffer.c:Fset_buffer_multibyte: the undo list is t before the
    // narrowed buffer's error, which leaves it so; each eight-bit
    // character converted is a one-byte insertion (insert_1_both) or
    // deletion (del_range_2) that advances the modification ticks; an
    // unmodified buffer is restored to unmodified; a list kept for undo
    // gets one `apply' entry for the conversion.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(dolist (text (list "abc" "aé" (string-to-unibyte "a\377b") (string-to-multibyte "a\377\200b")))
  (dolist (flag '(nil t to))
    (dolist (undo '(t nil))
      (dolist (modified '(nil t))
        (with-temp-buffer
          (when undo (buffer-enable-undo))
          (unless (multibyte-string-p text) (set-buffer-multibyte nil))
          (insert text)
          (unless modified (set-buffer-modified-p nil))
          (let ((tick (buffer-modified-tick)) (chars (buffer-chars-modified-tick)) (marker (copy-marker 3)))
            (goto-char 2)
            (let ((value (condition-case e (set-buffer-multibyte flag) (error e))))
              (princ (format "%S %S %S %S: %S %S %S %S %S %S %S %S %S\n" text flag undo modified value
                             enable-multibyte-characters (buffer-string) (point) (buffer-modified-p)
                             (- (buffer-modified-tick) tick) (- (buffer-chars-modified-tick) chars)
                             buffer-undo-list (marker-position marker)))
              (narrow-to-region 1 2)
              (princ (format "  %S %S\n" (condition-case e (set-buffer-multibyte (not enable-multibyte-characters)) (error e))
                             buffer-undo-list)))))))))"#,
        ],
    );
}

#[test]
fn text_property_analysis_precedes_the_buffer_hooks() {
    // textprop.c: add_text_properties_1, Fremove_text_properties and
    // Fremove_list_of_text_properties split the interval at START (the
    // list form also the first interval with a property at END), and
    // validate_interval_range makes the root interval, before
    // modify_text_properties runs the hooks, so a hook's error leaves
    // them; a malformed plist signals before the hooks run.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (with-temp-buffer
    (insert "abcdefghij")
    (put-text-property 2 6 'p 1)
    (let ((ticks (buffer-modified-tick)) (calls 0))
      (add-hook 'before-change-functions (lambda (&rest _) (setq calls (1+ calls))) nil t)
      (print (condition-case e (remove-text-properties 1 8 '(q . b)) (error e)))
      (print (condition-case e (remove-text-properties 1 8 '(p . b)) (error e)))
      (print (condition-case e (add-text-properties 1 8 '(p 1 . b)) (error e)))
      (print (list calls (- (buffer-modified-tick) ticks) (object-intervals (current-buffer))))))
  (dolist (op (list (lambda () (put-text-property 3 5 'p 1))
                    (lambda () (add-face-text-property 3 5 'bold))
                    (lambda () (set-text-properties 3 4 '(q 1)))
                    (lambda () (set-text-properties 3 4 nil))))
    (with-temp-buffer
      (insert "abcdefghij")
      (add-hook 'before-change-functions (lambda (&rest _) (error "no")) nil t)
      (print (list (condition-case e (funcall op) (error e)) (object-intervals (current-buffer))))))
  (with-temp-buffer
    (insert "abcdefghij")
    (put-text-property 1 11 'p 1)
    (dolist (op (list (lambda () (remove-list-of-text-properties 3 5 '(p)))
                      (lambda () (remove-text-properties 6 8 '(p nil)))
                      (lambda () (add-text-properties 9 10 '(p 1 q 2)))
                      (lambda () (put-text-property 7 9 'p 1))))
      (add-hook 'before-change-functions (lambda (&rest _) (error "no")) nil t)
      (print (list (condition-case e (funcall op) (error e)) (object-intervals (current-buffer))))))
  (with-temp-buffer
    (insert "abcdefghij")
    (add-text-properties 5 7 '(display 1 read-only "s"))
    (print (list (condition-case e (add-text-properties 6 8 '(face bold)) (error e))
                 (buffer-string)))))"#,
        ],
    );
}

#[test]
fn combined_after_change_calls_as_insdel() {
    // insdel.c: a deferred change's unchanged end counts a deletion's
    // text as unchanged, so the combined change can end before it starts
    // and its counts go negative, as signal_after_change passes them;
    // Fcombine_after_change_execute leaves `combine-after-change-calls'
    // as it is, deferring the change again under a non-nil flag; another
    // buffer's change joins the pending list after it is executed.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defvar cacc-log nil)
(let ((a (generate-new-buffer "a")) (b (generate-new-buffer "b")))
  (dolist (buf (list a b))
    (with-current-buffer buf
      (insert "hello world")
      (add-hook 'after-change-functions
                (lambda (beg end len) (push (list (buffer-name) beg end len) cacc-log)) nil t)))
  (with-current-buffer a
    (goto-char 4)
    (combine-after-change-calls (insert "c") (delete-region 3 6))
    (goto-char 2)
    (combine-after-change-calls (insert "xyz") (delete-region 1 9))
    (combine-after-change-calls (delete-region 1 2) (delete-region 1 2))
    (combine-after-change-calls (insert "abc") (goto-char 1) (insert "q")))
  (let ((combine-after-change-calls t))
    (with-current-buffer a (goto-char 1) (insert "1"))
    (push 'switch cacc-log)
    (with-current-buffer b (goto-char 3) (insert "2") (delete-region 1 2))
    (push 'execute cacc-log)
    (combine-after-change-execute)
    (push 'executed cacc-log))
  (combine-after-change-execute)
  (print (nreverse cacc-log))
  (print (list (with-current-buffer a (buffer-string)) (with-current-buffer b (buffer-string))))))"#,
        ],
    );
}

#[test]
fn arithmetic_is_data_c_arith_driver() {
    // data.c:arith_driver folds the integers before the first float
    // exactly (in intmax_t, then a bignum) and converts that once, so
    // (* -1 0 3.0) is 0.0 and a bignum's sum survives; `/' is all floats
    // when a later divisor is one; floatop_arith_driver's NaN is the later
    // operand's for `+' and `*' and the accumulator's for `-' and `/'.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(let ((p 0.0e+NaN) (n (/ 0.0 0.0)))
  (dolist (f '(+ - * / min max))
    (print (list f (funcall f p n) (funcall f n p) (funcall f p p 1.0 n) (funcall f n 2 p) (funcall f 1 n))))
  (print (list (+ (1- most-negative-fixnum) most-positive-fixnum 0.5)
               (+ (1- most-negative-fixnum) most-positive-fixnum 5e-324)
               (+ most-positive-fixnum 1 0.5) (* (expt 2 70) 2 0.5) (- (expt 2 70) 1 0.5)
               (* -1 0 3.0) (* -1 0.0 3) (- 0 0 0.0) (* 0 -1.0) (* -1.0 0)
               (/ 6 4 2.0) (/ 6 4.0 2) (/ 7 2 0.5) (/ (expt 2 70) 3 2.0) (/ 7 (expt 2 70))
               (- 5 (expt 2 70) 1.0) (+ 1 (expt 2 62) 0.5) (* 3 (expt 2 61) 1.5)
               (condition-case e (/ 5 0 1.0) (error e)) (condition-case e (/ 5 0.0 1) (error e))
               (condition-case e (+ 1.0 'x 2) (error e)) (condition-case e (* (expt 2 70) 'y) (error e))
               (/ 5) (/ 5.0) (/ (expt 2 70)) (- (expt 2 70)) (- 0.0) (* 2) (+ 2.5))))"#,
        ],
    );
}

#[test]
fn ash_is_data_c_fash() {
    // data.c:Fash: a bignum COUNT keeps 0 and sends the rest to -1, 0 or
    // `overflow-error' by its sign; a fixnum one shifts right in a machine
    // integer and left through emacs_mpz_mul_2exp, whose limb limit
    // refuses a count past it even for 0.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (dolist (v (list 0 1 -1 7 -7 most-positive-fixnum most-negative-fixnum (1+ most-positive-fixnum) (- (expt 2 70))))
    (print (mapcar (lambda (s) (condition-case e (ash v s) (error e)))
                   (list 0 1 -1 2 61 62 63 64 65 -61 -62 -63 -64 -65 200 -200 most-negative-fixnum
                         (1+ most-positive-fixnum) (1- most-negative-fixnum)))))
  (print (mapcar (lambda (s) (condition-case e (ash 0 s) (error e)))
                 (list 137438953407 137438953408 most-positive-fixnum (- 137438953408))))
  (print (mapcar (lambda (s) (condition-case e (ash 1 s) (error e)))
                 (list 137438953408 most-positive-fixnum)))
  (print (list (condition-case e (ash 1.0 1) (error e)) (condition-case e (ash 1 1.0) (error e))
               (condition-case e (ash (point-marker) 1) (error e)))))"#,
        ],
    );
}

#[test]
fn aref_of_a_char_table_is_char_table_ref() {
    // data.c:Faref's CHECK_CHARACTER and CHAR_TABLE_REF, interpreted, from
    // byte code and through get-char-code-property's native code: a
    // table's own ranges, its parent's values, a Unicode property table's
    // compressed entries, and indices that are no character.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(let* ((parent (make-char-table 'ct-test 'from-parent))
       (table (make-char-table 'ct-test))
       (uni (unicode-property-table-internal 'general-category))
       (compiled (byte-compile (lambda (tb c) (condition-case e (aref tb c) (error e)))))
       (chars (list ?a #x7f #x80 #x3042 #x10000 #x10ffff #x3fff80 #x3fffff -1 #x400000)))
  (set-char-table-parent table parent)
  (set-char-table-range table '(#x3000 . #x30ff) 'kana)
  (aset table ?b 'bee)
  (set-char-table-range parent '(#x10000 . #x10fff) nil)
  (print (mapcar (lambda (c) (condition-case e (aref table c) (error e))) chars))
  (print (mapcar (lambda (c) (funcall compiled table c)) chars))
  (print (mapcar (lambda (c) (funcall compiled uni c)) chars))
  (print (mapcar (lambda (c) (condition-case e (get-char-code-property c 'general-category) (error e)))
                 (list ?a #x3042 #x1f600 #xe000 #x10ffff)))
  (print (mapcar (lambda (c) (condition-case e (get-char-code-property c 'name) (error e)))
                 (list ?a #x3042 #x1f600 #xac00 #x4e00)))
  (print (list (funcall compiled (make-char-table 'x 0) ?z) (funcall compiled (make-char-table 'x) #x2000)
               (condition-case e (aref table 'x) (error e)) (condition-case e (aref table 1.0) (error e)))))"#,
        ],
    );
}

#[test]
fn bindings_and_unwind_records_share_one_specpdl() {
    // eval.c's one specpdl: a throw or a signal undoes the bindings and
    // the unwind records above its catch innermost first, so an
    // unwind-protect's handler runs after the inner bindings are gone and
    // before the outer ones, and a watcher hears each `unlet' in that
    // order; Bunbind over a saved current buffer, a buffer-local binding
    // undone from another buffer, save-excursion and save-restriction in
    // recursion, interpreted and byte-compiled.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (defvar sp-1 'g1) (defvar sp-2 'g2) (defvar sp-3 'g3) (defvar sp-4 'g4)
  (defvar sp-log nil)
  (add-variable-watcher 'sp-3 (lambda (sym new op where)
                                (push (list 'watch sym new op (and where (buffer-name where))) sp-log)))
  (defun sp-f1 (b2)
    (catch 'k
      (let ((sp-1 'l1))
        (unwind-protect
            (let ((sp-2 'l2) (sp-3 'l3))
              (save-current-buffer
                (set-buffer b2)
                (push (list 'inner sp-1 sp-2 sp-3 (buffer-name)) sp-log)
                (throw 'k (list sp-1 sp-2 sp-3))))
          (push (list 'cleanup sp-1 sp-2 sp-3 (buffer-name)) sp-log)))))
  (defun sp-f2 (b2)
    (let ((sp-1 1) (sp-2 2))
      (save-current-buffer
        (set-buffer b2)
        (let ((sp-4 4))
          (list sp-1 sp-2 sp-4 (buffer-name))))))
  (defun sp-f3 (b2)
    (with-temp-buffer
      (rename-buffer "sp-home" t)
      (setq-local sp-4 'local)
      (list (let ((sp-4 'bound)) (set-buffer b2) (list sp-4 (buffer-name)))
            sp-4 (buffer-name) (with-current-buffer "sp-home" sp-4))))
  (defun sp-f4 ()
    (condition-case err
        (let ((sp-1 'e1))
          (unwind-protect (let ((sp-2 'e2) (sp-3 'e3)) (signal 'error (list sp-1 sp-2 sp-3)))
            (push (list 'f4-cleanup sp-1 sp-2 sp-3) sp-log)))
      (error (list 'caught err sp-1 sp-2 sp-3))))
  (defun sp-f5 (n)
    (if (= n 0) (list sp-1 sp-2)
      (let ((sp-1 n))
        (save-excursion
          (let ((sp-2 (* 2 n)))
            (save-restriction
              (sp-f5 (1- n))))))))
  (let ((b2 (get-buffer-create "b2")) results)
    (dolist (compiled '(nil t))
      (when compiled (dolist (f '(sp-f1 sp-f2 sp-f3 sp-f4 sp-f5)) (byte-compile f)))
      (setq sp-log nil)
      (push (list compiled (sp-f1 b2) (sp-f2 b2) (sp-f3 b2) (sp-f4) (sp-f5 3) (nreverse sp-log)
                  sp-1 sp-2 sp-3 sp-4 (buffer-name))
            results))
    (dolist (r (nreverse results)) (print r))))"#,
        ],
    );
}

#[test]
fn generated_dynamic_bindings_match_across_buffers() {
    // Forty programs generated from one `random' seed: `let', `setq',
    // `set-default', `make-local-variable', `kill-local-variable' and
    // `setq-local' of two global variables and a buffer-local one in two
    // buffers, under buffer switches, unwind-protect, catch and throw and
    // condition-case, each run interpreted and byte-compiled, its states
    // and GNU's warnings printed.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (defvar fz-a 'ga) (defvar fz-b 'gb) (defvar-local fz-c 'gc) (defvar fz-out nil)
  (defun fz-log (x) (push x fz-out))
  (defun fz-pick (l) (nth (random (length l)) l))
  (defun fz-state ()
    '(fz-log (list (buffer-name) fz-a fz-b fz-c (default-value 'fz-a)
                   (default-value 'fz-c) (local-variable-p 'fz-a) (local-variable-p 'fz-c))))
  (defun fz-stmt (d)
    (let ((k (random (if (< d 4) 14 7))) (v (fz-pick '(fz-a fz-b fz-c)))
          (x (fz-pick '('x 'y 'z 1 2 3))) (b (fz-pick '("fz1" "fz2"))))
      (if (< k 7)
          (nth k `((setq ,v ,x) (set-default ',v ,x) (make-local-variable ',v)
                   (kill-local-variable ',v) (set-buffer ,b) ,(fz-state) (setq-local ,v ,x)))
        (let ((body (let (l) (dotimes (_ (1+ (random 3))) (push (fz-stmt (1+ d)) l)) l)))
          (nth (- k 7)
               `((let ((,v ,x)) ,@body)
                 (let ((,v ,x) (,(fz-pick '(fz-a fz-b fz-c)) ,x)) ,@body)
                 (with-current-buffer ,b ,@body)
                 (unwind-protect (progn ,@body) ,(fz-state))
                 (catch 'fz-tag ,@body (throw 'fz-tag nil))
                 (condition-case nil (progn ,@body (error "fz")) (error ,(fz-state)))
                 (save-current-buffer ,@body)))))))
  (get-buffer-create "fz1") (get-buffer-create "fz2")
  (defun fz-run (f)
    (dolist (b '("fz1" "fz2")) (with-current-buffer b (kill-all-local-variables)))
    (set-buffer "fz1")
    (setq-default fz-a 'ga fz-b 'gb fz-c 'gc)
    (setq fz-out nil)
    (condition-case e (funcall f) (error (fz-log (list 'err e))))
    (set-buffer "fz1")
    (nreverse fz-out))
  (random "emaxx-specpdl")
  (let ((programs (let (l) (dotimes (_ 40)
                             (push `(lambda () ,@(let (s) (dotimes (_ (+ 3 (random 4))) (push (fz-stmt 0) s)) s)
                                       ,(fz-state))
                                   l))
                    (nreverse l))))
    (dolist (p programs)
      (let ((f (eval p t)))
        (print (list (fz-run f) (fz-run (byte-compile f))))))))"#,
        ],
    );
}

#[test]
fn matcher_backtracks_and_folds_as_regex_emacs() {
    // re_match_2_internal's failure stack (failure points, saved
    // registers, `\{n,m\}' counters) and a case-folded EXACTN over ASCII
    // and other text, in multibyte and unibyte buffers and strings.
    // No pattern ends in a loop: a POSIX one has no final `succeed', and
    // GNU's forall_firstchar reads the stale byte past it there.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(dolist (case-fold-search '(nil t))
  (dolist (s '("abAB!=->foo" "FOOfooFoO" "éÉéa xXy" "ıİiI kK" "ßSSss" "ABABAB" "->->!=" "x.y.z"))
    (dolist (re '("\\(?:!=\\|##\\|->\\|[-+*/]\\)" "\\(ab\\|AB\\)\\{1,3\\}" "\\(fo\\|FO\\)+o" "\\(É\\|é\\)\\{0,2\\}a"
                  "\\(K\\|\\w\\|SS\\)?\\(K\\)\\{0,2\\}ı*[ k]" "\\(x\\|X\\)\\(\\.\\|y\\)*?z" "ß\\|SS\\|ss" "\\(a\\|b\\)*\\1"))
      (print (list case-fold-search s re (string-match re s) (match-data t)
                   (with-temp-buffer
                     (insert s)
                     (let (r) (dotimes (i (1+ (buffer-size))) (goto-char (1+ i)) (push (and (looking-at re) (match-data t)) r)) r))
                   (with-temp-buffer
                     (set-buffer-multibyte nil)
                     (insert (encode-coding-string s 'utf-8))
                     (let (r) (dotimes (i (1+ (buffer-size))) (goto-char (1+ i)) (push (and (looking-at re) (match-data t)) r)) r))
                   (posix-string-match re s) (match-data t))))))"#,
        ],
    );
}

#[test]
fn unescaped_character_literals_are_recorded_as_read_char_literal() {
    // read_char_literal conses each unescaped `(', `)', `[', `]', `"' or
    // `;' onto `lread--unescaped-character-literals' as it reads it, after
    // CHECK_LIST and unless Fmemq finds it, by a C assignment: in reading
    // order, before a later character fails the read, onto the list it
    // found, seen by a function stream mid-read, in the current buffer's
    // binding; and `load' warns of a file's as it unwinds, even when the
    // file's read fails.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
  (let ((lread--unescaped-character-literals nil) (out nil))
    (push (condition-case e (read-from-string "`?]_") (error e)) out)
    (push lread--unescaped-character-literals out)
    (push (condition-case e (read-from-string "(?; ?[x") (error e)) out)
    (push lread--unescaped-character-literals out)
    (with-temp-buffer
      (insert "(?( . ?\")")
      (goto-char 1)
      (push (condition-case e (read (current-buffer)) (error e)) out)
      (push lread--unescaped-character-literals out)
      (insert " ?)")
      (goto-char (point-max))
      (insert " ?]a")
      (let ((m (copy-marker 10)))
        (push (condition-case e (read m) (error e)) out)
        (push (marker-position m) out)))
    (push lread--unescaped-character-literals out)
    (let ((chars (string-to-list "?;z")))
      (push (condition-case e
                (read (lambda (&optional ch) (if ch (push ch chars) (pop chars))))
              (error e))
            out))
    (push lread--unescaped-character-literals out)
    (print (nreverse out)))
  (let* ((tail (list 40)) (lread--unescaped-character-literals tail) (seen nil)
         (chars (string-to-list "(?) ?( ?[ ?\\( ?))")))
    (print (list (read-from-string "?) ?(") lread--unescaped-character-literals
                 (eq (cdr lread--unescaped-character-literals) tail)))
    (setq lread--unescaped-character-literals nil)
    (print (list (read (lambda (&optional ch)
                         (if ch (push ch chars)
                           (push lread--unescaped-character-literals seen)
                           (pop chars))))
                 (nreverse seen))))
  (dolist (v '(5 "x" (1 . 2) (41 . 2) (1 2 . 3)))
    (let ((lread--unescaped-character-literals v))
      (print (list v (condition-case e (read-from-string "(?) . ") (error e))
                   lread--unescaped-character-literals))))
  (let ((lread--unescaped-character-literals nil))
    (read-from-string "?;")
    (with-temp-buffer
      (setq-local lread--unescaped-character-literals (list 1))
      (read-from-string "?[")
      (print (list lread--unescaped-character-literals
                   (default-value 'lread--unescaped-character-literals))))
    (print lread--unescaped-character-literals))
  (with-temp-file "lit-a.el" (insert "(setq lit-a '(?( ?] ?\\[))\n"))
  (with-temp-file "lit-b.el" (insert "(setq lit-b '(?; ?\" . \n"))
  (print (list (load (expand-file-name "lit-a.el") nil t t) (symbol-value 'lit-a)))
  (print (condition-case e (load (expand-file-name "lit-b.el") nil t t) (error e)))
  (print lread--unescaped-character-literals))"#,
        ],
    );
}

#[test]
fn variable_watchers_hear_stores_as_data_c_tells_them() {
    // set_internal, set_default_internal, specbind and do_one_unbind as
    // they notify the watchers of a plain variable, one local when set,
    // one made local in a buffer, an alias, C variables (a Lisp object,
    // an integer, a boolean), buffer slots, a C variable made local when
    // set (`case-fold-search'), and a keyboard's slot:
    // the operation, the value as given before it is checked or
    // converted, the buffer notify_variable_watchers finds when the
    // caller names none, the second notifications set_default_internal
    // and a buffer slot's set make, a let whose store signals, and
    // make-local-variable and make-variable-buffer-local refusing a
    // keyboard's slot; once interpreted and once byte-compiled.
    let corpus = Corpus::new();
    let program = r#"(progn
  (defvar w-plain 'p0)
  (defvar-local w-local 'l0)
  (defvar w-ml 'm0)
  (defvar w-base 'b0)
  (defvaralias 'w-alias 'w-base)
  (defun w-subst (tree)
    (cond ((eq tree 'V) w-var) ((consp tree) (cons (w-subst (car tree)) (w-subst (cdr tree)))) (t tree)))
  (defvar w-var nil)
  (with-current-buffer (get-buffer-create "wk") (make-local-variable 'w-ml))
  (let ((log nil)
        (ops '((setq V 1)
               (set-default 'V 2)
               (let ((V 3)) (setq V 4))
               (let ((V 5)) (set-default 'V 6))
               (with-temp-buffer (rename-buffer "wt1") (let ((V 7)) (setq V 8)))
               (let ((V 9)) (with-temp-buffer (rename-buffer "wt2") (setq-local V 10)))
               (with-temp-buffer (rename-buffer "wt3") (setq-local V 11)
                                 (let ((V 12)) (setq V 13))
                                 (let ((V 14)) (kill-local-variable 'V))
                                 (setq V 15))
               (with-temp-buffer (rename-buffer "wt4")
                                 (let ((V 16)) (make-local-variable 'V) (setq V 17)))
               (with-current-buffer "wk" (setq V 18) (let ((V 19)) (setq V 20)))
               (let ((V 21)) (with-current-buffer "wk" (setq V 22)))
               (list (local-variable-if-set-p 'V) (local-variable-if-set-p 'V (get-buffer "wk")))
               (make-variable-buffer-local 'V)
               (let ((V 'sym)) 23)
               (set 'V 'sym)
               (setq V nil))))
    (dolist (v '(w-plain w-local w-ml w-alias lread--unescaped-character-literals
                 gc-cons-threshold cursor-in-echo-area fill-column case-fold-search
                 left-margin last-command))
      (let* ((target (indirect-variable v))
             (watcher (lambda (sym nv op where)
                        (push (list sym op nv (and (bufferp where)
                                                   (or (buffer-name where) 'dead)))
                              log))))
        (add-variable-watcher target watcher)
        (setq log nil)
        (let ((saved (default-value v)))
          (dolist (op ops)
            (setq w-var v)
            (condition-case e (push (list 'value (eval (w-subst op) t)) log)
              (error (push (list 'error e) log)))
            (push '| log))
          (remove-variable-watcher target watcher)
          (with-current-buffer "wk" (kill-local-variable v))
          (set-default v saved))
        (print (cons v (nreverse log)))))))"#;
    for program in [
        program.to_owned(),
        program.replace(
            "(eval (w-subst op) t)",
            "(funcall (byte-compile (list 'lambda nil (w-subst op))))",
        ),
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", &program]);
    }
}

#[test]
fn defvar_and_buffer_local_value_are_eval_c_and_data_c_s() {
    // eval.c:defvar asks Fdefault_boundp first, then
    // Finternal__define_uninitialized_variable refuses a symbol an
    // environment an inner binding saved binds lexically (lexbound_p),
    // and the value goes to the default when it is void or to the value
    // the outermost let of the symbol as given saved when that is void;
    // `defvar-1', byte code's, is the same.  buffer_local_value of a
    // buffer without a binding is the default, void when that is.  A
    // hundred programs generated in Lisp from one `random' seed mix
    // let, setq, set-default, makunbound, make-local-variable,
    // kill-local-variable, kill-all-local-variables, defvar,
    // set-default-toplevel-value and an alias over two buffers with
    // nonlocal exits, interpreted and byte-compiled, printing values,
    // defaults, top-level values, localness and buffer-local-variables.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(print (condition-case e (let ((zq1 1)) (defvar zq1 2) zq1) (error e)))
(print (condition-case e (let ((zq2 1)) (let ((y 2)) (defvar zq2 3)) zq2) (error e)))
(print (condition-case e (let ((zq3 1)) (let ((y 2)) (internal--define-uninitialized-variable 'zq3)) zq3) (error e)))
(defvar zq4) (makunbound 'zq4)
(print (list (let ((zq4 5)) (defvar-1 'zq4 7 "doc") zq4) (symbol-value 'zq4) (get 'zq4 'variable-documentation)))
(with-temp-buffer (setq-local zq5 1) (defvar-1 'zq5 9 nil) (print (list zq5 (default-value 'zq5) (special-variable-p 'zq5))))
(defvar zq6 'a0) (makunbound 'zq6)
(print (list (let ((zq6 5)) (defvar zq6 8) zq6) (symbol-value 'zq6)))
(defvar zq7 'a) (defvaralias 'zq7-al 'zq7) (makunbound 'zq7)
(print (list (let ((zq7 1)) (defvar zq7-al 2) zq7) (boundp 'zq7) (get 'zq7-al 'variable-documentation)))
(defvar zq8 'a0) (get-buffer-create "zq-2")
(with-temp-buffer (makunbound 'zq8) (make-local-variable 'zq8) (setq zq8 'y)
  (print (list (condition-case e (buffer-local-value 'zq8 (get-buffer "zq-2")) (error e))
               (condition-case e (default-value 'zq8) (error e)))))
(let ((zq9 1)) (makunbound 'zq9) (defvar zq9 3) (print (list zq9 (default-boundp 'zq9))))
(random "var-fuzz")
(defvar vz-a 'a0) (defvar vz-b 'b0) (defvar-local vz-c 'c0) (defvar vz-p 'p0)
(put 'vz-p 'permanent-local t)
(defvaralias 'vz-al 'vz-a)
(get-buffer-create "vz1") (get-buffer-create "vz2")
(defun vz-state ()
  (list (buffer-name)
        (mapcar (lambda (v) (if (boundp v) (symbol-value v) 'UNBOUND)) '(vz-a vz-b vz-c vz-p vz-al))
        (mapcar (lambda (v) (condition-case nil (default-value v) (void-variable 'VOID))) '(vz-a vz-c vz-p))
        (mapcar (lambda (v) (condition-case nil (default-toplevel-value v) (void-variable 'VOID))) '(vz-a vz-c))
        (mapcar (lambda (v) (local-variable-p v)) '(vz-a vz-b vz-c vz-p vz-al))
        (seq-filter (lambda (c) (memq (car-safe c) '(vz-a vz-b vz-c vz-p))) (buffer-local-variables))
        (condition-case e (buffer-local-value 'vz-a (get-buffer "vz2")) (error (car e)))))
(defun vz-stmt (r d)
  (let* ((k (random (if (< d 3) 22 14)))
         (v (nth (random 5) '(vz-a vz-b vz-c vz-p vz-al)))
         (x (nth (random 5) '('x 'y 1 2 nil))))
    (cond
     ((= k 0) `(setq ,v ,x))
     ((= k 1) `(set-default ',v ,x))
     ((= k 2) `(make-local-variable ',v))
     ((= k 3) `(kill-local-variable ',v))
     ((= k 4) `(makunbound ',v))
     ((= k 5) `(set-buffer ,(nth (random 2) '("vz1" "vz2"))))
     ((= k 6) `(vz-log (vz-state)))
     ((= k 7) `(kill-all-local-variables))
     ((= k 8) `(set-default-toplevel-value ',v ,x))
     ((= k 9) `(setq-local ,v ,x))
     ((= k 10) `(vz-log (list 'special (special-variable-p ',v) (boundp ',v) (default-boundp ',v))))
     ((= k 11) `(vz-log (list 'locus (variable-binding-locus ',v))))
     ((= k 12) `(defvar ,v ,x))
     ((= k 13) `(vz-log (list 'ifset (local-variable-if-set-p ',v))))
     (t (let ((body (let (l) (dotimes (_ (1+ (random 3))) (push (vz-stmt r (1+ d)) l)) l)))
          (nth (- k 14)
               `((let ((,v ,x)) ,@body)
                 (let ((,v ,x) (vz-b 'lb)) ,@body)
                 (with-current-buffer ,(nth (random 2) '("vz1" "vz2")) ,@body)
                 (unwind-protect (progn ,@body) (vz-log (vz-state)))
                 (catch 'vz (progn ,@body (throw 'vz nil)))
                 (condition-case e (progn ,@body (error "vz")) (error (vz-log (list 'caught (cadr e)))))
                 (save-current-buffer ,@body)
                 (let* ((,v ,x)) (setq ,v 'inner) ,@body))))))))
(defvar vz-out nil)
(defun vz-log (x) (push x vz-out))
(defun vz-reset ()
  (dolist (b '("vz1" "vz2")) (with-current-buffer b (kill-all-local-variables) (kill-local-variable 'vz-p)))
  (set-buffer "vz1")
  (setq-default vz-a 'a0 vz-b 'b0 vz-c 'c0 vz-p 'p0)
  (setq vz-out nil))
(dotimes (i 100)
  (let ((form `(progn ,@(let (l) (dotimes (_ (+ 3 (random 6))) (push (vz-stmt nil 0) l)) l) (vz-log (vz-state)))))
    (dolist (compiled '(nil t))
      (vz-reset)
      (condition-case e
          (if compiled (funcall (byte-compile `(lambda () ,form))) (eval form t))
        (error (vz-log (list 'err (car e)))))
      (prin1 (list i compiled (nreverse vz-out))) (terpri)
      (set-buffer "vz1"))))
)"#,
        ],
    );
}

#[test]
fn defalias_leaves_the_cycle_check_to_fset() {
    // data.c:defalias hands an advised symbol's new definition to its
    // `defalias-fset-function' (nadvice's), which wraps it before Ffset
    // checks for a cycle: a definition naming the symbol itself is no
    // cycle there.  A hundred and fifty programs generated in Lisp from
    // one `random' seed defalias, fset, advise, unadvise and fmakunbound
    // four symbols and print each one's fboundp, arity, commandp,
    // interactive form, documentation, alias chain, advice and the
    // results of calling it.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn

(random "fn-fuzz")
(defun fz-try (f &rest args) (condition-case e (apply f args) (error (list 'err (car e)))))
(defvar fz-log nil)
(defun fz-describe (s)
  (list s (fboundp s)
        (fz-try (lambda () (func-arity s)))
        (fz-try (lambda () (commandp s)))
        (fz-try (lambda () (car-safe (interactive-form s))))
        (fz-try (lambda () (let ((d (documentation s t))) (and d (car (split-string d "\n"))))))
        (fz-try (lambda () (function-alias-p s)))
        (fz-try (lambda () (subrp (indirect-function s))))
        (fz-try (lambda () (advice-member-p 'fz-adv s)))
        (fz-try (lambda () (funcall s 1 2)))
        (fz-try (lambda () (apply s '(3))))
        (fz-try (lambda () (car-safe (symbol-function s))))))
(let ((names '(fz-f1 fz-f2 fz-f3 fz-f4))
      (targets (list (lambda (a &optional b) "Doc A." (list 'l a b))
                     (lambda (&rest r) (interactive "p") (cons 'rest r))
                     #'+ #'car 'fz-f1 'fz-f2 'list
                     (byte-compile (lambda (x y) "Compiled doc." (list 'bc x y)))
                     (lambda (x) (interactive (list 1)) (list 'int x)))))
  (dotimes (i 150)
    (setq fz-log nil)
    (dolist (n names) (fmakunbound n) (put n 'function-documentation nil))
    (dotimes (_ (+ 2 (random 8)))
      (let ((n (nth (random 4) names)) (k (random 9)))
        (condition-case e
            (cond ((< k 3) (defalias n (nth (random (length targets)) targets) (and (zerop (random 3)) "Alias doc.")))
                  ((= k 3) (fset n (nth (random (length targets)) targets)))
                  ((= k 4) (advice-add n (nth (random 4) '(:around :before :after :filter-return))
                                       (lambda (&rest r) (push (list 'adv n (length r)) fz-log) (if (functionp (car r)) (apply (car r) (cdr r)) (car r)))
                                       '((name . fz-adv))))
                  ((= k 5) (advice-remove n 'fz-adv))
                  ((= k 6) (fmakunbound n))
                  ((= k 7) (put n 'function-documentation "Prop doc."))
                  (t (defalias n (symbol-function (nth (random 4) names)))))
          (error (push (list 'op-err (car e)) fz-log)))))
    (prin1 (list i (mapcar #'fz-describe names) (nreverse fz-log)))
    (terpri)))
)"#,
        ],
    );
}

/// One batch run of BINARY on PROGRAM in a fresh directory holding
/// `f.txt', with no core files and with each of IGNORED inherited ignored:
/// its standard output, the first line of its standard error, its exit
/// status or the signal that ended it, and the directory's files after.
#[cfg(target_os = "linux")]
fn signal_run(
    binary: &Path,
    program: &str,
    ignored: &[i32],
) -> (String, String, String, Vec<String>) {
    use std::os::unix::process::{CommandExt, ExitStatusExt};
    let corpus = Corpus::new();
    std::fs::write(corpus.directory.join("f.txt"), "text\n").unwrap();
    let ignored = ignored.to_vec();
    let mut command = Command::new(binary);
    command
        .args(["--batch", "-Q", "--eval", program])
        .current_dir(&corpus.directory)
        .env("HOME", &corpus.directory)
        .env("LC_ALL", "C")
        .stdin(std::process::Stdio::null());
    // SAFETY: setrlimit and signal are async-signal-safe.
    unsafe {
        command.pre_exec(move || {
            let none = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            libc::setrlimit(libc::RLIMIT_CORE, &none);
            for signal in &ignored {
                libc::signal(*signal, libc::SIG_IGN);
            }
            Ok(())
        });
    }
    let output = command.output().unwrap();
    let ended = match (output.status.code(), output.status.signal()) {
        (Some(code), _) => format!("exit {code}"),
        (None, Some(signal)) => format!("signal {signal}"),
        _ => "unknown".to_string(),
    };
    let first_error_line = String::from_utf8_lossy(&output.stderr)
        .lines()
        .next()
        .unwrap_or("")
        .to_string();
    let mut files = std::fs::read_dir(&corpus.directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect::<Vec<_>>();
    files.sort();
    (
        String::from_utf8_lossy(&output.stdout).into_owned(),
        first_error_line,
        ended,
        files,
    )
}

#[cfg(target_os = "linux")]
#[test]
fn signals_are_init_signals_s() {
    // sysdep.c:init_signals ignores SIGPROF and atimer.c catches SIGALRM,
    // so neither ends Emacs; SIGTERM is caught even when inherited
    // ignored; SIGQUIT and SIGXFSZ (process_fatal_action) and the faults
    // (thread_fatal_action) run terminate_due_to_signal: shut_down_emacs
    // auto-saves and unlocks, and emacs_backtrace writes "Backtrace:"
    // before the signal ends the process (no "Fatal error" line without a
    // controlling terminal).  The backtraces' frames are each binary's own.
    let edit = "(progn (find-file \"f.txt\") (auto-save-mode 1) (insert \"more\") (princ \"edited\\n\") (setq kill-emacs-hook (list (lambda () (princ \"hook\\n\")))))";
    let mut cases: Vec<(String, Vec<i32>)> = vec![
        (
            "(progn (signal-process (emacs-pid) 'SIGPROF) (signal-process (emacs-pid) 'SIGALRM) (sleep-for 0.1) (princ \"survived\\n\"))".to_string(),
            vec![],
        ),
        (
            "(progn (signal-process (emacs-pid) 'SIGTERM) (sleep-for 1) (princ \"survived\\n\"))".to_string(),
            vec![libc::SIGTERM],
        ),
        // kill-emacs's shut_down_emacs auto-saves and unlocks too.
        (format!("(progn {edit} (princ \"done\\n\"))"), vec![]),
    ];
    for signal in ["SIGTERM", "SIGQUIT", "SIGXFSZ", "SIGSEGV", "SIGABRT"] {
        cases.push((
            format!("(progn {edit} (signal-process (emacs-pid) '{signal}) (sleep-for 1) (princ \"survived\\n\"))"),
            vec![],
        ));
    }
    for (program, ignored) in cases {
        assert_eq!(
            signal_run(emaxx(), &program, &ignored),
            signal_run(&oracle(), &program, &ignored),
            "Emaxx (left) and GNU (right) differ for {program}"
        );
    }
}

#[test]
fn let_binds_what_specbind_accepts_and_properties_follow_symbols() {
    // eval.c's let and let* leave the constants to specbind's set_internal:
    // a keyword bound to itself is no change, and a symbol that only looks
    // like a keyword, an uninterned or private obarray one, is an ordinary
    // variable.  A text property's `category' symbol gives its properties
    // as Fget of the object, and `buffer-local-variables' lists an
    // uninterned variable as itself.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defun t3-try (f) (condition-case e (funcall f) (error (list 'err e))))
(defvar t3-dyn 5)
(dolist (lexical '(nil t))
  (dolist (form (list '(let ((:k :k)) (list :k))
                      '(let* ((:k :k) (:j :j)) (list :k :j))
                      '(let ((:k 2)) 1)
                      '(let* ((:k nil)) 1)
                      '(let ((nil nil)) 1)
                      '(let* ((t t)) 1)
                      '(let ((t3-dyn 1) (:k :k)) t3-dyn)
                      '(let ((t3-dyn 1) (:k 3)) t3-dyn)
                      (let ((x (make-symbol ":zz"))) (list 'let (list (list x 1)) x))
                      (let ((x (make-symbol ":zz"))) (list 'let* (list (list x 1)) (list 'list x)))
                      (let ((x (intern ":zz" (obarray-make)))) (list 'let (list (list x 1)) x))
                      (let ((x (make-symbol "nil"))) (list 'let (list (list x 2)) x))
                      (let ((x (make-symbol "t"))) (list 'let* (list (list x 3)) x))))
    (prin1 (list lexical (t3-try (lambda () (eval form lexical)))))
    (terpri)))
(prin1 (list 'after t3-dyn (t3-try (lambda () (symbol-value :k)))))
(terpri)
;; A category symbol's plist by the symbol object, uninterned or interned.
(dolist (cat (list (make-symbol "t3-cat") 't3-cat (intern "t3-cat" (obarray-make)) nil))
  (when cat (put cat 'face 'bold) (put cat 'help-echo "help"))
  (with-temp-buffer
    (insert (propertize "abc" 'category cat 'mouse-face 'highlight))
    (prin1 (list (get-text-property 1 'face) (get-char-property 2 'help-echo)
                 (get-text-property 1 'mouse-face) (text-property-not-all 1 4 'face 'bold)
                 (next-single-char-property-change 1 'face)))
    (terpri)))
;; buffer-local-variables lists an uninterned variable as itself.
(with-temp-buffer
  (let ((v (make-symbol "t3-local")) (w (make-symbol "t3-void")))
    (set (make-local-variable v) 7)
    (make-local-variable w)
    (let ((locals (buffer-local-variables)))
      (prin1 (list (eq (car (assq v locals)) v) (cdr (assq v locals))
                   (and (memq w locals) t) (local-variable-p v) (buffer-local-value v (current-buffer)))))
    (terpri)))
)"#,
        ],
    );
}

#[test]
fn overlay_categories_and_symbol_properties_are_read_by_object() {
    // buffer.c:Foverlay_get and lookup_char_property read an overlay's
    // `category' symbol with Fget of the object, whether it is uninterned,
    // interned or a private obarray's; `featurep''s subfeatures and
    // `find-operation-coding-system''s target index are the symbol's own
    // properties.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
;; An overlay's `category' symbol gives its properties as Fget of the
;; object: uninterned, interned, a private obarray's, nil.
(dolist (cat (list (make-symbol "t4-cat") 't4-cat (intern "t4-cat" (obarray-make)) nil))
  (when cat (put cat 'face 'italic) (put cat 'priority 5))
  (with-temp-buffer
    (insert "abcdef")
    (let ((o (make-overlay 2 5)))
      (overlay-put o 'category cat)
      (overlay-put o 'mouse-face 'highlight)
      (prin1 (list (overlay-get o 'face) (overlay-get o 'priority) (overlay-get o 'category)
                   (get-char-property 3 'face) (get-pos-property 3 'face)
                   (next-single-char-property-change 1 'face) (previous-single-char-property-change 6 'face)
                   (get-char-property-and-overlay 3 'face)))
      (terpri))))
;; A symbol's properties read by the object where the C code holds one.
(let ((sub (make-symbol "t4-sub")))
  (put 't4-feature 'subfeatures (list sub 'b))
  (provide 't4-feature)
  (prin1 (list (featurep 't4-feature 'b) (featurep 't4-feature sub) (featurep 't4-feature 'c)
               (find-operation-coding-system 'insert-file-contents "x.el")))
  (terpri))
)"#,
        ],
    );
}

#[test]
fn defconst_stores_with_set_default_and_uninterned_symbols_are_kept_as_objects() {
    // eval.c:Fdefconst_1 declares the symbol as given and stores with
    // Fset_default, so into a `let''s binding of the variable; and an
    // uninterned symbol keeps its identity through `kill-local-variable',
    // `kill-all-local-variables', `defalias' with advice and an
    // `interactive-form' alias chain, each reading the object rather than
    // its name.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defvar t5-log nil)
(defun t5-watch (sym val op where) (push (list (symbol-name sym) val op (and where t)) t5-log))
;; kill-local-variable and kill-all-local-variables of an uninterned
;; variable tell its own watchers and return it.
(let ((v (make-symbol "t5-local")))
  (add-variable-watcher v #'t5-watch)
  (with-temp-buffer
    (set (make-local-variable v) 1)
    (prin1 (list (eq (kill-local-variable v) v) (local-variable-p v)))
    (set (make-local-variable v) 2)
    (kill-all-local-variables)
    (prin1 (list (local-variable-p v) (nreverse t5-log))))
  (terpri))
;; defalias of an uninterned symbol: its history, docstring and advice.
(let ((f (make-symbol "t5-fn")))
  (defalias f (lambda (x) (* x 2)) "Doubles.")
  (advice-add f :around (lambda (orig x) (1+ (funcall orig x))))
  (defalias f (lambda (x) (* x 3)))
  (prin1 (list (funcall f 2) (documentation f) (and (advice-member-p (lambda (orig x) (1+ (funcall orig x))) f) t)
               (eq (car-safe (get f 'function-history)) nil)))
  (terpri))
;; interactive-form along an alias chain of uninterned symbols.
(let ((a (make-symbol "t5-a")) (b (make-symbol "t5-b")))
  (defalias b (lambda () (interactive "p") 1))
  (defalias a b)
  (put b 'interactive-form '(interactive "P"))
  (prin1 (list (interactive-form a) (commandp a)))
  (terpri))
;; defconst stores with set-default, and declares the symbol as given.
(defvar t5-c 0)
(prin1 (list (let ((t5-c 1)) (defconst t5-c 2) t5-c) t5-c))
(terpri)
(defvaralias 't5-al 't5-base)
(defconst t5-al 7 "Alias doc.")
(prin1 (list t5-base (get 't5-al 'variable-documentation) (get 't5-base 'variable-documentation)
             (get 't5-al 'risky-local-variable) (get 't5-base 'risky-local-variable)))
(terpri)
(prin1 (list (defconst-1 't5-c1 3 "C1 doc.") t5-c1 (get 't5-c1 'variable-documentation) (special-variable-p 't5-c1)))
(terpri)
)"#,
        ],
    );
}

#[test]
fn void_errors_carry_their_symbol_through_a_collection() {
    // eval.c's `(void-variable SYMBOL)' and `(void-function SYMBOL)' hold
    // the symbol object: an uninterned one is `eq' to itself in the
    // handler, interpreted or byte-compiled, and the error alone keeps it
    // through a collection while `unwind-protect' unwinds.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
;; A void uninterned function's or variable's error names the symbol itself.
(let ((f (make-symbol "t6-nf")))
  (prin1 (list (condition-case e (funcall f) (void-function (eq (cadr e) f)))
               (condition-case e (symbol-value f) (void-variable (eq (cadr e) f)))
               (condition-case e (eval f t) (void-variable (eq (cadr e) f)))
               (condition-case e (eval (list f) t) (void-function (eq (cadr e) f)))
               (condition-case e (funcall (byte-compile (list 'lambda () (list f)))) (void-function (eq (cadr e) f)))))
  (terpri))
;; The error alone holds the symbol across a collection during unwinding.
(let ((r (condition-case e
             (unwind-protect (funcall (make-symbol "t6-gone"))
               (garbage-collect) (make-list 10000 nil) (garbage-collect))
           (void-function e))))
  (prin1 (list (car r) (symbolp (cadr r)) (symbol-name (cadr r)) (intern-soft (symbol-name (cadr r)))
               (error-message-string r)))
  (terpri))
(prin1 (list (condition-case e (funcall nil) (error e)) (condition-case e (t6-undefined-fn 1) (error e))
             (condition-case e t6-unbound-var (error e)) (error-message-string '(void-function \(setf\ x\)))))
(terpri)
)"#,
        ],
    );
}

#[test]
fn hooks_run_as_eval_c_walks_them() {
    // eval.c:run_hook_with_args reads the hook symbol's value as C reads
    // a variable: a lambda value is the one function, a `t' (in a local
    // or a global value) runs the default's functions in its place, a void
    // default signals, the conses are walked as they stand while the
    // functions run, and every argument of `run-hooks' must be a symbol.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defvar zlog nil)
(defun zl (&rest a) (push (cons 'zl a) zlog) nil)
(defun zm (&rest a) (push (cons 'zm a) zlog) nil)
(defun zt (&rest a) (push (cons 'zt a) zlog) t)
(defmacro zrun (&rest body) `(progn (setq zlog nil) (let ((r (condition-case e (progn ,@body) (error (list 'err e))))) (list r (reverse zlog)))))
(defvar zh1 nil) (defvar zh2 nil) (defvar zh3 nil)
;; A lambda value is the one function.
(setq zh1 '(lambda (&rest a) (push (cons 'lam a) zlog)))
(prin1 (zrun (run-hook-with-args 'zh1 1 2))) (terpri)
;; A t in the global value runs the default in its place.
(setq zh2 '(zl t zm))
(prin1 (zrun (run-hooks 'zh2))) (terpri)
;; A non-symbol argument.
(prin1 (zrun (run-hooks 'zh2 1))) (terpri)
(prin1 (zrun (run-hook-with-args 2))) (terpri)
;; A local list with t, a default that is a lambda.
(with-temp-buffer
  (setq-default zh3 '(lambda () (push 'deflam zlog)))
  (setq-local zh3 '(zl t zm))
  (prin1 (zrun (run-hooks 'zh3))) (terpri)
  (setq-default zh3 'zm)
  (prin1 (zrun (run-hooks 'zh3))) (terpri)
  (setq-default zh3 nil)
  (prin1 (zrun (run-hook-with-args-until-success 'zh3))) (terpri))
;; A local t with a void default.
(let ((s (make-symbol "zgen")))
  (with-temp-buffer
    (set (make-local-variable s) (list 'zl t))
    (prin1 (zrun (run-hooks s))) (terpri)
    (prin1 (zrun (run-hook-with-args s 7))) (terpri))
  (set s (list 'zm 'zl))
  (prin1 (zrun (run-hook-with-args s 8))) (terpri)
  (prin1 (zrun (run-hook-with-args-until-failure s 8))) (terpri)
  (prin1 (zrun (run-hook-wrapped s (lambda (f &rest a) (push (cons 'wrap f) zlog) nil) 9))) (terpri))
;; Destructive change of the list while it runs.
(defvar zh4 nil)
(defun zcut () (push 'cut zlog) (setcdr zh4 (list 'zm)))
(setq zh4 (list 'zcut 'zl 'zl))
(prin1 (zrun (run-hooks 'zh4))) (terpri)
;; A hook that removes itself.
(defvar zh5 nil)
(defun zself () (push 'self zlog) (remove-hook 'zh5 'zself))
(setq zh5 (list 'zself 'zl))
(prin1 (zrun (run-hooks 'zh5) (run-hooks 'zh5))) (terpri)
;; until-success / until-failure with t
(setq zh2 '(zl zt zm))
(prin1 (zrun (run-hook-with-args-until-success 'zh2 3))) (terpri)
(prin1 (zrun (run-hook-with-args-until-failure 'zh2 3))) (terpri)
;; Lexical binding of the hook name is not read.
(prin1 (zrun (funcall (eval '(lambda () (let ((zh-lex '(zl))) (run-hooks 'zh-lex))) t)))) (terpri)
;; dotted list, non-list value
(setq zh1 (cons 'zl 'zm))
(prin1 (zrun (run-hooks 'zh1))) (terpri)
(setq zh1 "str")
(prin1 (zrun (run-hooks 'zh1))) (terpri)
(setq zh1 '(t))
(prin1 (zrun (run-hooks 'zh1))) (terpri)
;; void hook
(prin1 (zrun (run-hooks 'zh-void-never))) (terpri)
(prin1 (zrun (run-mode-hooks 'zh2))) (terpri)
)"#,
        ],
    );
}

#[test]
fn safe_run_hooks_binds_inhibit_quit_and_drops_a_failing_function() {
    // keyboard.c:safe_run_hooks runs `kill-emacs-hook' in batch with
    // `inhibit-quit' bound to t; a function's error is reported and the
    // function deleted from the hook, the others still running.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defun zk1 () (princ (format "k1 %S\n" inhibit-quit)))
(defun zk2 () (error "boom %d" 2))
(defun zk3 () (princ (format "k3 %S\n" kill-emacs-hook)))
(setq kill-emacs-hook (list 'zk1 'zk2 'zk3))
(let ((s (make-symbol "zg")))
  (set s (list 'zk1 'zk2 'zk3))
  (setq post-gc-hook nil))
(kill-emacs 0))"#,
        ],
    );
}

#[test]
fn an_invalid_function_error_names_the_function_called() {
    // eval.c:funcall_general signals `invalid-function' with ORIGINAL_FUN:
    // the symbol called (an alias included) when its definition is a
    // macro, a cons that is no lambda or any other non-function, and the
    // definition itself only when that was what was called.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defalias 'zz-when 'when)
(defalias 'zz-junk '(foo . bar))
(defalias 'zz-junk2 "str")
(defalias 'zz-junk3 '((x) 1))
(defalias 'zz-sf 'if)
(dolist (form '((funcall 'when 1) (funcall 'zz-when 1) (funcall (symbol-function 'when) 1) (apply 'lambda '(5)) (funcall 'zz-junk) (funcall 'zz-junk2) (funcall 'zz-junk3)
                (funcall 'zz-sf 1) (funcall 'if 1) (mapcar 'when '(1)) (zz-junk) (zz-junk3) (funcall (byte-compile '(lambda () (zz-junk3)))) (funcall (byte-compile '(lambda () (funcall 'when 1))))
                (run-hooks 'zz-junk) (funcall '(macro . car) 1) (funcall '(closure) 1)))
  (prin1 (list form (condition-case e (eval form t) (error (if (memq (car e) '(invalid-function void-function)) (list (car e) (if (symbolp (cadr e)) (cadr e) (type-of (cadr e)))) e))))) (terpri)))"#,
        ],
    );
}

#[test]
fn generated_hook_programs_run_as_gnu_runs_them() {
    // 150 generated programs that add, remove and set hook functions
    // locally and globally (`t' markers, lambdas, a function that edits
    // the list it is run from, one that removes itself, one that signals),
    // run them by every runner and print each run's answer and calls.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(random "hook-fuzz")
(defvar hk-log nil)
(defun hk-try (f &rest args) (condition-case e (apply f args) (error (list 'err (car e) (cdr e)))))
(dolist (n '(hk-a hk-b hk-c hk-d))
  (defalias n (let ((n n)) (lambda (&rest args) (push (cons n args) hk-log) (eq n 'hk-c)))))
(defalias 'hk-x (lambda (&rest _) (push 'x hk-log) (error "hk-x failed")))
(defalias 'hk-cut (lambda (&rest _) (push 'cut hk-log) (when (consp hk-h) (setcdr hk-h nil)) nil))
(defalias 'hk-self (lambda (&rest _) (push 'self hk-log) (remove-hook 'hk-h 'hk-self) (remove-hook 'hk-h 'hk-self t) nil))
(defvar hk-h nil)
(defun hk-fn () (nth (random 8) '(hk-a hk-b hk-c hk-d hk-x hk-cut hk-self (lambda (&rest a) (push (cons 'lam a) hk-log) nil))))
(defun hk-run ()
  (setq hk-log nil)
  (let ((r (pcase (random 7)
             (0 (hk-try #'run-hooks 'hk-h))
             (1 (hk-try #'run-hook-with-args 'hk-h 1 2))
             (2 (hk-try #'run-hook-with-args-until-success 'hk-h 3))
             (3 (hk-try #'run-hook-with-args-until-failure 'hk-h 4))
             (4 (hk-try #'run-hook-wrapped 'hk-h (lambda (f &rest a) (push (list 'w f a) hk-log) (eq f 'hk-b)) 5))
             (5 (hk-try #'run-hooks 'hk-h 'hk-h))
             (_ (hk-try #'run-mode-hooks 'hk-h)))))
    (list r (reverse hk-log))))
(dotimes (i 150)
  (makunbound 'hk-h) (defvar hk-h nil) (setq-default hk-h nil)
  (with-temp-buffer
    (let ((log nil))
      (dotimes (_ (+ 1 (random 6)))
        (push (pcase (random 9)
                (0 (hk-try #'add-hook 'hk-h (hk-fn)))
                (1 (hk-try #'add-hook 'hk-h (hk-fn) (nth (random 4) '(nil t 90 -90)) t))
                (2 (hk-try #'remove-hook 'hk-h (hk-fn) (zerop (random 2))))
                (3 (hk-try #'set 'hk-h (nth (random 5) (list nil (hk-fn) (list (hk-fn) t (hk-fn)) (cons (hk-fn) (hk-fn)) '(t)))))
                (4 (hk-try #'set-default 'hk-h (nth (random 5) (list nil (hk-fn) (list (hk-fn) t) '(lambda () (push 'deflam hk-log)) '(t hk-a)))))
                (5 (hk-try #'kill-local-variable 'hk-h))
                (6 (hk-try #'make-local-variable 'hk-h))
                (7 (hk-run))
                (_ (hk-try #'makunbound 'hk-h)))
              log))
      (prin1 (list i (nreverse log) (hk-run) (hk-try #'symbol-value 'hk-h) (hk-try #'default-value 'hk-h) (local-variable-p 'hk-h)))
      (terpri))))
)"#,
        ],
    );
}

#[test]
fn a_name_interned_again_after_obarray_clear_is_a_new_symbol() {
    // lread.c:intern_driver makes a new symbol on every obarray miss: after
    // `obarray-clear' (here through `clear-abbrev-table', on every table
    // the image holds) the name is interned as a new object, not the one
    // the obarray held before.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
;; A symbol interned after `clear-abbrev-table' (obarray-clear) is a new
;; object, in the tables the image holds as in new ones.
(let ((same nil))
  (dolist (name abbrev-table-name-list)
    (let* ((tab (symbol-value name)) (old (obarray-get tab "")))
      (clear-abbrev-table tab)
      (when (eq old (obarray-get tab "")) (push name same))))
  (prin1 (list 'same-after-clear same)) (terpri))
(let* ((tab (obarray-make)) (a (intern "x" tab)))
  (put a 'p 1)
  (obarray-clear tab)
  (let ((b (intern "x" tab)))
    (prin1 (list (eq a b) (get b 'p) (eq (intern-soft "x" tab) b) (intern-soft "x"))) (terpri))))"#,
        ],
    );
}

#[test]
fn uninterned_symbols_keep_their_roles_by_object() {
    // A symbol `make-symbol' made, as a function (its arity), a macro
    // (`macroexpand' with and without an environment entry for it), a
    // property owner, a hash-table test, a char-table purpose, a coding
    // system and a command with `interactive-args': each role is read
    // from the symbol itself, not from a name, which names none.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(let ((s (make-symbol "zf")) (m (make-symbol "zm")) (p (make-symbol "zp")))
  (fset s 'car)
  (defalias m (cons 'macro (lambda (x) (list 'quote x))))
  (put p 'event-kind 'mouse-click)
  (prin1 (list (condition-case e (func-arity s) (error e))
               (condition-case e (macroexpand (list m 1)) (error e))
               (condition-case e (macroexpand-1 (list m 2) (list (cons m (lambda (x) (list 'quote (list x x)))))) (error e))
               (get p 'event-kind)
               (progn (define-hash-table-test (make-symbol "zt") 'eq 'sxhash-eq) 'ok)
               (let ((h (make-symbol "zh"))) (define-hash-table-test h 'equal 'sxhash-equal) (hash-table-count (make-hash-table :test h)))
               (let ((ct (make-symbol "zct"))) (put ct 'char-table-extra-slots 2) (char-table-extra-slot (make-char-table ct) 1))))
  (terpri))
(let ((cs (make-symbol "zcs")))
  (prin1 (list (coding-system-p cs) (condition-case e (check-coding-system cs) (error (car e))))) (terpri))
(let ((f (make-symbol "zcmd")))
  (fset f (lambda (x) (interactive "p") (* x 2)))
  (put f 'interactive-args '((x 21)))
  (prin1 (list (commandp f) (call-interactively f))) (terpri)))"#,
        ],
    );
}

#[test]
fn primitives_check_and_name_their_arguments_as_gnu_does() {
    // A feature, an algorithm and a backtrace base named by an uninterned
    // symbol, and the argument checks of primitives given a symbol where
    // GNU expects a number, an obarray, an array or a proper list: what
    // GNU reads (SYMBOL_NAME, EQ, CHECK_FIXNUM, check_obarray first) and
    // what it signals, in its order.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(let ((f (make-symbol "cl-lib"))) (prin1 (condition-case e (require f) (error (list (car e) (and (string-match-p "failed to provide feature .cl-lib.\\'" (cadr e)) t)))))) (terpri)
(let ((f (make-symbol "zfeat"))) (provide f) (prin1 (list (featurep f) (featurep 'zfeat) (eq (car features) f)))) (terpri)
(prin1 (list (condition-case e (secure-hash (make-symbol "md5") "a") (error e)) (condition-case e (secure-hash 'sha3-256 "a") (error e)) (secure-hash 'sha224 "a"))) (terpri)
(prin1 (list (markerp (copy-marker)) (marker-position (copy-marker)) (marker-insertion-type (copy-marker nil t)))) (terpri)
(prin1 (list (condition-case e (bidi-resolved-levels 'x) (error e)) (condition-case e (bidi-resolved-levels 1.0) (error e)))) (terpri)
(prin1 (list (condition-case e (lookup-image-map '((x)) 'a 1) (error e)) (lookup-image-map nil 'a 'b))) (terpri)
(prin1 (list (condition-case e (intern-soft 5 'not-an-obarray) (error e)) (condition-case e (intern-soft 5) (error e)))) (terpri)
(prin1 (list (with-temp-buffer (insert "abc") (put-text-property 1 2 'display '((height 2) (raise 1))) (list (get-display-property 1 'raise) (get-display-property 1 'height) (get-display-property 1 'x)))
             (get-display-property 0 'raise (propertize "a" 'display [(raise 3)]))
             (get-display-property 0 'raise nil '(raise 4))
             (get-display-property 0 'raise nil '((raise 5) . 7))
             (condition-case e (get-display-property 'a 'raise) (error e))
             (condition-case e (get-display-property 1 'raise 'not-a-buffer) (error e))
             (condition-case e (get-display-property 1 'raise nil 5) (error e)))) (terpri)
(prin1 (condition-case e (make-terminal-frame '(a . b)) (error e))) (terpri)
(prin1 (list (mapbacktrace (make-symbol "zcb") (cons (make-symbol "x") "y")) (backtrace-frame--internal (make-symbol "zcb") 0 (make-symbol "none")))) (terpri)
(prin1 (list (condition-case e (pos-visible-in-window-p 'x) (error e)) (pos-visible-in-window-p) (pos-visible-in-window-p t))) (terpri)
(prin1 (with-temp-buffer (condition-case e (serial-process-configure) (error e)))) (terpri)
(prin1 (let ((current-load-list nil)) (provide 'zfeat2) (provide 'zfeat2) current-load-list)) (terpri)
(let ((last-kbd-macro '(1 2))) (prin1 (condition-case e (start-kbd-macro t) (error e)))) (terpri))"#,
        ],
    );
}

#[test]
fn coding_systems_are_found_by_their_symbols() {
    // Vcoding_system_hash_table is an `eq' table: an uninterned alias is
    // a coding system, the interned symbol of its name is none, and the
    // alias's subsidiaries are interned from its name.  Then the argument
    // checks of primitives a fuzz of uninterned arguments found apart.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(let ((u (make-symbol "zutf")))
  (define-coding-system-alias u 'utf-8)
  (prin1 (list (coding-system-p u) (coding-system-p 'zutf) (encode-coding-string "é" u) (decode-coding-string "\303\251" u)
               (check-coding-system u) (coding-system-base u) (coding-system-eol-type u) (coding-system-type u)
               (coding-system-get u :mime-charset) (memq u (coding-system-aliases 'utf-8)) (car (coding-system-aliases u))
               (coding-system-p 'zutf-unix) (coding-system-base 'zutf-unix) (and (memq u coding-system-list) t) (assoc "zutf" coding-system-alist)
               (coding-system-change-eol-conversion u 'dos) (with-temp-buffer (set-buffer-file-coding-system u) buffer-file-coding-system)))
  (terpri))
(let ((u (make-symbol "zlat")))
  (define-coding-system-alias u 'latin-1-unix)
  (prin1 (list (encode-coding-string "é" u) (coding-system-eol-type u) (coding-system-get u :charset-list))) (terpri))
(let ((u (make-symbol "utf-8")))
  (prin1 (list (coding-system-p u) (condition-case e (check-coding-system u) (error e)) (condition-case e (encode-coding-string "a" u) (error e)))) (terpri))
(prin1 (list (condition-case e (describe-vector 'x) (error e))
             (condition-case e (local-variable-p [x] 'not-a-buffer) (error e))
             (condition-case e (menu-bar-menu-at-x-y 0 0 'not-a-frame) (error e))
             (condition-case e (set-input-meta-mode t 'not-a-terminal) (error e))
             (condition-case e (set-output-flow-control t 'not-a-terminal) (error e))
             (condition-case e (tab-bar-height 'x) (error e))
             (condition-case e (tool-bar-height 5) (error e))
             (condition-case e (lcms-cie-de2000 'a '(1 2 3)) (error e))
             (condition-case e (lcms-cie-de2000 '(1 2 3) 'b) (error e))
             (condition-case e (lcms-cam02-ucs '(1 2 3) 'b) (error e))
             (condition-case e (lcms-xyz->jch '(1 . 2)) (error e))
             (condition-case e (lcms-temp->white-point 'x) (error e))
             (condition-case e (lcms-temp->white-point 100) (error e))
             (let ((f (make-symbol "zauto")))
               (autoload f "zz-nonexistent-file")
               (list (autoloadp (symbol-function f)) (condition-case e (funcall f) (error (car e)))))))
(terpri))"#,
        ],
    );
}

#[test]
fn symbols_are_read_by_name_or_identity_as_gnu_reads_them() {
    // keyboard.c's parse_solitary_modifier and parse_modifiers read a
    // symbol's SYMBOL_NAME, so an uninterned `control' is a modifier;
    // Fget_buffer_create's CHECK_STRING names what make-process and
    // call-process were given; the variables read through cached
    // symbols are the ones GNU reads.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(dolist (f (list
  (lambda () (event-convert-list (list (make-symbol "control") 'a)))
  (lambda () (event-convert-list (list (make-symbol "meta") (make-symbol "shift") ?x)))
  (lambda () (event-convert-list (list 'control (make-symbol "a"))))
  (lambda () (internal-event-symbol-parse-modifiers (make-symbol "s-H-x")))
  (lambda () (event-modifiers (make-symbol "C-M-down-mouse-1")))
  (lambda () (event-basic-type (make-symbol "C-f1")))
  (lambda () (let ((where-is-preferred-modifier (make-symbol "meta"))) (where-is-internal 'forward-char nil t)))
  (lambda () (make-process :name "x" :command '("true") :buffer 'foo))
  (lambda () (make-process :name "x" :command '("true") :stderr 'foo))
  (lambda () (make-process :name "x" :command '("true") :stderr 5))
  (lambda () (make-pipe-process :name "p" :buffer 5))
  (lambda () (call-process "true" nil 'foo))
  (lambda () (with-temp-buffer (setq-local display-line-numbers t) (list display-line-numbers (buffer-local-value 'display-line-numbers (current-buffer)))))
  (lambda () (let ((undo-limit 10) (undo-strong-limit 20)) (with-temp-buffer (buffer-enable-undo) (insert "abc") (undo-boundary) (length buffer-undo-list))))
  (lambda () (format-mode-line "%Z" nil nil (current-buffer)))
  (lambda () (let ((eol-mnemonic-unix "U")) (format-mode-line "%Z")))
  (lambda () (coding-system-eol-type 'utf-8-dos))
  (lambda () (coding-system-eol-type 'latin-1-mac))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"#,
        ],
    );
}

#[test]
fn charsets_are_found_by_their_symbols() {
    // charset.c's Vcharset_hash_table is an `eq' table: an uninterned
    // alias or charset is one, `charset-list' gains the symbol itself, the
    // interned symbol of its name is none, and the conversions over the
    // ordered and ISO-2022 lists find each charset by its symbol.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(dolist (f (list
  (lambda () (let ((u (make-symbol "zz"))) (define-charset-alias u 'ascii) (list (charsetp u) (charsetp 'zz) (eq (car (memq u charset-list)) u) (charset-plist u) (encode-char ?a u) (decode-char u 98) (charset-id-internal u))))
  (lambda () (let ((u (make-symbol "ascii"))) (list (charsetp u) (condition-case e (charset-plist u) (error e)) (condition-case e (encode-char ?a u) (error e)))))
  (lambda () (let ((u (make-symbol "zcs"))) (define-charset-internal u [1] [0 127 0 0 0 0 0 0] nil nil nil nil nil nil nil nil nil nil nil nil nil) (list (charsetp u) (charsetp 'zcs) (eq (car charset-list) u) (decode-char u 65) (encode-char ?A u) (and (memq u (charset-priority-list)) t))))
  (lambda () (let ((u (make-symbol "zcs2"))) (define-charset-internal u [1] [0 127 0 0 0 0 0 0] nil nil nil nil nil nil nil nil nil nil nil nil nil) (set-charset-priority u) (list (eq (car (charset-priority-list)) u) (eq (car (charset-priority-list t)) u) (eq (char-charset ?a) 'ascii) (sort-charsets (list 'ascii u)))))
  (lambda () (let ((u (make-symbol "zcs3"))) (define-charset-internal u [1] [32 127 0 0 0 0 0 0] nil nil nil nil nil nil nil nil nil nil nil nil nil) (list (condition-case e (unify-charset u) (error e)) (condition-case e (declare-equiv-charset 1 94 ?~ u) (error e)) (eq (iso-charset 1 94 ?~) u))))
  (lambda () (charset-priority-list t))
  (lambda () (let ((u (make-symbol "latin-iso8859-1"))) (condition-case e (encode-char ?é u) (error e))))
  (lambda () (sort-charsets (list 'ascii (make-symbol "x"))))
  (lambda () (find-charset-string "aé"))
  (lambda () (with-temp-buffer (insert "aé") (find-charset-region 1 3)))
  (lambda () (char-charset ?é))
  (lambda () (char-charset ?é (list 'latin-iso8859-1 'unicode)))
  (lambda () (condition-case e (char-charset ?é (list (make-symbol "latin-iso8859-1"))) (error e)))
  (lambda () (encode-coding-string "é" 'iso-latin-1))
  (lambda () (decode-coding-string "\351" 'iso-latin-1))
  (lambda () (encode-coding-string "日本" 'iso-2022-jp))
  (lambda () (decode-coding-string "\e$BF|K\\\e(B" 'iso-2022-jp))
  (lambda () (encode-coding-string "日本" 'euc-jp))
  (lambda () (encode-coding-string "日本" 'shift_jis))
  (lambda () (encode-coding-string "中文" 'big5))
  (lambda () (encode-coding-string "é" 'emacs-mule))
  (lambda () (get-text-property 0 'charset (decode-coding-string "\e$BF|\e(B" 'iso-2022-jp)))
  (lambda () (split-char ?é))
  (lambda () (make-char 'latin-iso8859-1 105))
  (lambda () (charset-plist 'latin-iso8859-1))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"#,
        ],
    );
}

#[test]
fn string_arguments_reach_primitives_as_their_bytes() {
    // A sweep of every subr with multibyte, unibyte, eight-bit, NUL,
    // propertized and wide strings: an error formatted from SDATA (NAME)
    // takes the bytes up to the first NUL and make_string's choice of
    // multibyte (nsberror, the process and fontset lookups); a face name
    // is Fintern'd, raw bytes included; base64 decoding reads the string's
    // own bytes, a non-ASCII character's being no base64 data.  A buffer's
    // name is the Lisp string BVAR (b, name): the object `buffer-name'
    // returns and `rename-buffer' installs as given, found by
    // `string-equal' and printed and reported from its own bytes.  Color
    // names are C strings; a nil locale coding system encodes a time
    // format as `no-conversion'; columns and `format' step over and
    // register compositions as scan_for_column and lisp_string_width do.
    // A process's name is p->name, found by `equal' and made unique by
    // concat2; a minibuffer is one Vminibuffer_list holds.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r##"(progn
(dolist (f (list
  (lambda () (let ((eight (string ?a (unibyte-char-to-multibyte 200) ?b)) (nul (string ?a 0 ?b)) (uni (string-to-unibyte (copy-sequence "a\377b"))))
               (mapcar (lambda (s) (list (condition-case e (buffer-hash s) (error (list (cadr e) (multibyte-string-p (cadr e)) (string-bytes (cadr e)))))
                                         (condition-case e (process-type s) (error (list (cadr e) (multibyte-string-p (cadr e)))))
                                         (condition-case e (fontset-font s 65) (error (list (cadr e) (multibyte-string-p (cadr e)))))))
                       (list eight nul uni (string 233) (make-string 2 #x4e2d)))))
  (lambda () (let ((eight (string ?a (unibyte-char-to-multibyte 200) ?b)))
               (list (condition-case e (face-font eight) (error (list (car e) (cadr e) (append (symbol-name (nth 2 e)) nil) (eq (nth 2 e) (intern eight)))))
                     (condition-case e (internal-lisp-face-empty-p eight) (error (append (symbol-name (nth 2 e)) nil))))))
  (lambda () (list (condition-case e (base64-decode-string (make-string 3 #x4e2d)) (error e)) (condition-case e (base64-decode-string (string #x1f600 ?x)) (error e))
                   (condition-case e (base64-decode-string (make-string 3 #x4e2d) nil t) (error e)) (condition-case e (base64-decode-string (concat "YQ" (string #x4e2d) "==") nil t) (error e))
                   (condition-case e (base64-decode-string (string ?Y (unibyte-char-to-multibyte 200) ?Q ?= ?=) nil t) (error e))
                   (with-temp-buffer (insert "YQ" (string #x4e2d) "==") (list (condition-case e (base64-decode-region (point-min) (point-max)) (error e)) (condition-case e (base64-decode-region (point-min) (point-max) nil t) (error e)) (buffer-string)))
                   (with-temp-buffer (insert "/w==") (base64-decode-region (point-min) (point-max)) (list (buffer-string) (multibyte-string-p (buffer-string)) (append (buffer-string) nil)))))
  (lambda () (let* ((u (string-to-unibyte (copy-sequence "x\377"))) (b (get-buffer-create u)) (s (copy-sequence "probe")))
               (list (eq (buffer-name) (buffer-name)) (multibyte-string-p (buffer-name b)) (eq (buffer-name b) u)
                     (get-buffer (string ?x (unibyte-char-to-multibyte 255))) (eq (get-buffer u) b)
                     (progn (with-current-buffer b (rename-buffer s)) (eq (buffer-name b) s))
                     (progn (aset s 0 ?P) (list (buffer-name b) (buffer-last-name b)))
                     (progn (with-current-buffer b (rename-buffer (propertize "propped" 'face 'bold))) (buffer-name b))
                     (buffer-name (get-buffer-create (propertize "newp" 'face 'italic)))
                     (with-current-buffer b (rename-buffer "*scratch*" t))
                     (generate-new-buffer-name (propertize "*scratch*" 'face 'bold))
                     (generate-new-buffer-name "*scratch*" "*scratch*<2>") (generate-new-buffer-name "*scratch*" 'foo)
                     (condition-case e (generate-new-buffer-name "*scratch*" 5) (error e))
                     (multibyte-string-p (generate-new-buffer-name (string-to-unibyte "*scratch*")))
                     (with-current-buffer b (eq (rename-buffer (buffer-name)) (buffer-name)))
                     (let ((k (get-buffer-create "killme"))) (kill-buffer k) (list (buffer-name k) (buffer-last-name k)))
                     (prin1-to-string (get-buffer-create (string ?y (unibyte-char-to-multibyte 200))))
                     (sort (list (get-buffer-create "zz") (get-buffer-create "aa")) #'value<))))
  (lambda () (let ((nul (string ?a 0 ?b)) (eight (string ?a (unibyte-char-to-multibyte 200) ?b)))
               (get-buffer-create nul) (get-buffer-create eight)
               (mapcar (lambda (name)
                         (mapcar (lambda (f) (condition-case e (funcall f) (error (list (cadr e) (multibyte-string-p (cadr e))))))
                                 (list (lambda () (make-indirect-buffer "*scratch*" name)) (lambda () (make-indirect-buffer name "fresh-ind"))
                                       (lambda () (process-type (get-buffer name))) (lambda () (with-temp-buffer (rename-buffer name)))
                                       (lambda () (buffer-enable-undo (concat name "-gone"))))))
                       (list nul eight))))
  (lambda () (list (color-gray-p (string 0 ?x)) (color-supported-p (string ?r ?e ?d 0 ?z)) (color-distance (string ?r ?e ?d 0 ?z) "black")
                   (color-gray-p "unspecified-fg") (condition-case e (color-gray-p "red" 'foo) (error e)) (condition-case e (color-supported-p 'red) (error e))
                   (let ((locale-coding-system nil)) (format-time-string (string ?a (unibyte-char-to-multibyte 200) ?b ?% ?Y ?\N{U+e9}) 0 t))))
  (lambda () (list (with-temp-buffer (insert "ab") (insert "xyz") (compose-region 3 6 ?λ) (end-of-line) (current-column))
                   (with-temp-buffer (insert "abcdef") (compose-region 2 5 "Q") (list (progn (end-of-line) (current-column)) (progn (move-to-column 2) (point)) (progn (move-to-column 3) (point)) (progn (move-to-column 1) (point))))
                   (with-temp-buffer (insert "a\tb") (compose-region 1 3 "Z") (end-of-line) (current-column))
                   (with-temp-buffer (insert "abc") (put-text-property 1 3 'invisible t) (compose-region 2 4 "R") (end-of-line) (current-column))
                   (let ((s (copy-sequence "abc"))) (compose-string-internal s 0 3 "X") (format "%s" s) (prog1 (object-intervals s) (format "x%s" s)))
                   (let ((s (copy-sequence "abc"))) (compose-string-internal s 0 3 "X") (format "x%s" s) (object-intervals s))
                   (let ((s (copy-sequence "abc"))) (compose-string-internal s 0 3 "X") (face-attributes-as-vector s) (object-intervals s))))
  (lambda () (let* ((n (copy-sequence "pp")) (pr (make-pipe-process :name n :noquery t)) (u (make-pipe-process :name (string-to-unibyte "u\377") :noquery t))
                    (q (make-pipe-process :name (propertize "propn" 'face 'bold) :noquery t)) (z (make-pipe-process :name (string ?z 0 ?y) :noquery t)))
               (list (eq (process-name pr) n) (process-name (make-pipe-process :name n :noquery t)) (process-name (make-pipe-process :name n :noquery t))
                     (eq (get-process n) pr) (eq (get-process (string-to-multibyte "pp")) pr)
                     (multibyte-string-p (process-name u)) (get-process (string ?u (unibyte-char-to-multibyte 255))) (eq (get-process (string-to-unibyte "u\377")) u)
                     (process-name q) (process-name (make-pipe-process :name (propertize "propn" 'face 'bold) :noquery t))
                     (process-name z) (prin1-to-string z)
                     (value< (make-pipe-process :name "bbb" :noquery t) (make-pipe-process :name "aaa" :noquery t))
                     (condition-case e (get-process 5) (error e)) (process-status "nonexistent") (process-status (copy-sequence "pp"))
                     (mapcar #'process-name (seq-filter (lambda (x) (string-prefix-p "pp" (process-name x))) (process-list))))))
  (lambda () (list (minibufferp (get-buffer " *Minibuf-0*")) (minibufferp " *Minibuf-0*") (minibufferp (get-buffer " *Minibuf-0*") t)
                   (minibufferp (get-buffer-create " *Minibuf-9*")) (minibufferp (get-buffer-create " *Minibuf-1*")) (minibufferp "nonexistent")
                   (condition-case e (minibufferp 5) (error e)) (innermost-minibuffer-p (get-buffer " *Minibuf-0*")) (innermost-minibuffer-p)
                   (minibuffer-innermost-command-loop-p (get-buffer " *Minibuf-0*"))
                   (let ((b (get-buffer " *Minibuf-0*"))) (with-current-buffer b (rename-buffer "renamed-mini")) (list (minibufferp b) (minibufferp "renamed-mini") (buffer-name b)))
                   (window-buffer (minibuffer-window))))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"##,
        ],
    );
}

#[test]
fn numeric_edge_arguments_answer_as_gnu_does() {
    // A sweep of every subr with -0.0, NaNs, infinities, the fixnum
    // bounds, bignums and the character bound: a position is fix_position's
    // (CHECK_FIXNUM_COERCE_MARKER), so any bignum is the fixnum bound in its
    // direction; a line count is bol's and eol's, a bignum as many lines as
    // a buffer can hold; `obarray-make''s range error carries SIZE itself;
    // an hscroll is clipped to the fixnum range; `move-point-visually'
    // reads its direction as a C int.  A sweep with lists, vectors,
    // records, closures and symbols: the alternative font alists are
    // CHECK_LIST'd copies whose elements Fintern or Fdowncase takes, and a
    // face attribute is the interned keyword itself.  A sweep with live
    // objects: Fapply stores a one-element spread list's element into the
    // vector its frame records and pads a subr's call with nils to its
    // MAXARGS, and `line-number-at-pos' takes another buffer's marker
    // without the fixnum check.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r##"(progn
(dolist (f (list
  (lambda () (with-temp-buffer (insert "abcdef\nghi")
               (let ((big (expt 2 70)) (nbig (- (expt 2 70))))
                 (mapcar (lambda (g) (condition-case e (funcall g) (error e)))
                         (list (lambda () (make-overlay big big)) (lambda () (overlays-at big)) (lambda () (overlays-in big big)) (lambda () (next-overlay-change big)) (lambda () (previous-overlay-change nbig))
                               (lambda () (overlay-recenter big)) (lambda () (narrow-to-region big nbig)) (lambda () (prog1 (list (point-min) (point-max)) (widen)))
                               (lambda () (get-byte big)) (lambda () (position-bytes big)) (lambda () (compare-buffer-substrings nil big nil nil 1 2))
                               (lambda () (pos-bol big)) (lambda () (pos-eol nbig)) (lambda () (line-beginning-position big)) (lambda () (line-end-position nbig))
                               (lambda () (pos-visible-in-window-p big)) (lambda () (posn-at-point big)) (lambda () (check-coding-systems-region big nil nil))
                               (lambda () (goto-char big)) (lambda () (char-after big)) (lambda () (put-text-property 1 big 'face 'bold)))))))
  (lambda () (list (condition-case e (obarray-make most-positive-fixnum) (error e))
                   (let ((w (selected-window))) (set-window-hscroll w 0)
                     (list (scroll-left most-positive-fixnum) (scroll-left 5) (window-hscroll w) (scroll-right most-positive-fixnum) (scroll-right 3) (scroll-left most-negative-fixnum)))
                   (mapcar (lambda (d) (with-temp-buffer (condition-case e (move-point-visually d) (error e))))
                           (list 1 -1 0 most-positive-fixnum (ash most-positive-fixnum -1) (ash 1 32) (1+ (ash 1 31)) most-negative-fixnum))))
  (lambda () (list (condition-case e (internal-set-alternative-font-registry-alist '((((1))))) (error e))
                   (internal-set-alternative-font-registry-alist (list (list "ABC" ?Q (string #x130 ?X))))
                   (let ((r (internal-set-alternative-font-family-alist (list (list (string-to-unibyte "a\377") "Mono"))))) (list r (eq (car (car r)) (intern (string-to-unibyte "a\377")))))
                   (condition-case e (internal-set-alternative-font-family-alist '((1))) (error e))
                   (condition-case e (internal-set-alternative-font-family-alist '(1)) (error e))
                   (condition-case e (internal-set-alternative-font-registry-alist '(("a" . "b"))) (error e))
                   (let ((s (make-symbol ":foreground"))) (condition-case e (internal-set-lisp-face-attribute 'default s "red" t) (error (list (cadr e) (eq (nth 2 e) s)))))
                   (condition-case e (internal-set-lisp-face-attribute 'default :nonesuch 1 t) (error e))))
  (lambda () (let ((frames (lambda (name) (seq-take (seq-drop (seq-drop-while (lambda (f) (not (eq (cadr f) name))) (backtrace-frames)) 1) 1)))
                   (seen nil))
               (fset 'ap-frames (lambda (&rest _) (funcall frames 'ap-frames)))
               (fset 'ap-grab (lambda (x) (setq seen (seq-take (seq-drop-while (lambda (f) (not (eq (cadr f) 'mapconcat))) (backtrace-frames)) 1)) x))
               (list (apply #'ap-frames '(x)) (apply #'ap-frames 1 '(x)) (apply #'ap-frames '(x y)) (apply #'ap-frames '()) (apply 'ap-frames 1 2 '(3))
                     (progn (apply #'mapconcat (list #'ap-grab '("a"))) seen) (progn (apply #'mapconcat #'ap-grab '(("a") "-")) seen)
                     (progn (apply 'mapconcat 'ap-grab (list '("a" "b"))) seen))))
  (lambda () (with-temp-buffer (insert "a\nb\nc")
               (let ((m (copy-marker 5)))
                 (with-temp-buffer (list (line-number-at-pos m) (condition-case e (line-number-at-pos m t) (error e)) (condition-case e (line-number-at-pos 5) (error e)))))))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"##,
        ],
    );
}

#[test]
fn identity_and_symbol_value_answer_as_gnu_does() {
    // lisp.h:EQ is BASE_EQ of the words, a symbol with position reckoned
    // its bare symbol only while `symbols-with-pos-enabled' is set;
    // fns.c:Feql adds same_float for floats and the value for bignums.
    // Bsymbol_value is Fsymbol_value of TOP whatever its variable's kind;
    // `type-of' and `cl-type-of' answer the interned symbols; Fget_buffer
    // compares a name's characters and bytes.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r##"(progn
(defvar idt-plain 1) (defvar-local idt-local 2)
(dolist (f (list
  (lambda () (let ((sv (byte-compile (lambda (s) (symbol-value s)))))
     (with-temp-buffer (setq idt-local 5)
       (mapcar (lambda (s) (condition-case e (funcall sv s) (error e)))
               (list 'idt-plain 'idt-local 'fill-column 'case-fold-search nil t (make-symbol "void") 'idt-unbound 3 "x")))))
  (lambda () (let ((sv (byte-compile (lambda (s) (symbol-value s)))) (p (position-symbol 'idt-plain 5)))
     (list (condition-case e (funcall sv p) (error (car e)))
           (let ((symbols-with-pos-enabled t)) (condition-case e (funcall sv p) (error (car e)))))))
  (lambda () (let ((p (position-symbol 'foo 3)) (q (position-symbol 'foo 9)) (b1 (expt 2 70)) (b2 (expt 2 70))
                   (n1 (/ 0.0 0.0)) (w (selected-window)) (eqf (byte-compile (lambda (a b) (eq a b)))))
     (list (eq p 'foo) (eql p 'foo) (eq p q) (funcall eqf p 'foo)
           (let ((symbols-with-pos-enabled t))
             (list (eq p 'foo) (eq 'foo q) (eq p q) (eql p q) (funcall eqf p 'foo) (funcall eqf q p)
                   (consp (memq p '(foo))) (consp (assq q '((foo . 1)))) (consp (rassq p '((1 . foo))))))
           (eq b1 b2) (eql b1 b2) (eql 1.0 1.0) (eql 0.0 -0.0) (eql n1 n1) (eql n1 (/ 0.0 0.0)) (eql n1 (- n1)) (eql 1 1.0)
           (eq (current-buffer) (current-buffer)) (memql 2.5 (list 1 2.5)) (consp (assq w (list (cons w 1))))
           (funcall eqf w (selected-window)) (funcall eqf b1 b2) (consp (memq w (window-list))))))
  (lambda () (mapcar (lambda (o) (list (eq (type-of o) (intern (symbol-name (type-of o)))) (type-of o) (cl-type-of o)))
     (list nil t 1 (expt 2 70) 1.5 "s" 'a (position-symbol 'a 1) [1] '(1) (symbol-function 'car) (lambda ()) (byte-compile (lambda ()))
           (current-buffer) (point-marker) (make-overlay 1 1) (make-char-table 'x) (make-hash-table) (selected-frame) (selected-window)
           (current-window-configuration) (make-bool-vector 2 t) (obarray-make) (record 'foo 1))))
  (lambda () (let ((b (get-buffer-create "idt-é")))
     (prog1 (list (eq (get-buffer (copy-sequence "idt-é")) b) (get-buffer (string-to-unibyte "idt-\303\251")) (get-buffer "idt-e")
                  (eq (get-buffer b) b) (string-equal "idt-é" (buffer-name b)) (string-equal (string-to-unibyte "idt-\303\251") (buffer-name b)))
       (kill-buffer b))))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"##,
        ],
    );
}

#[test]
fn window_configurations_save_and_restore_gnu_s_fields() {
    // window.c:save_window_save saves the frame's window tree (the
    // minibuffer window the root's next) with the fields of struct
    // saved_window alone, the persistent parameters among them; and
    // Fset_window_configuration revives the saved windows from
    // delete_all_child_windows and writes those fields back, leaving a
    // window's previous and next buffers, cursor type, other parameters
    // and a window split after the save (deleted, its parameters kept)
    // as they are.
    let corpus = Corpus::new();
    for script in [
        r##"(defvar wc-r nil)
(defun wc-push (&rest xs) (setq wc-r (append wc-r xs)))
(let ((w (selected-window)) (m (get-buffer-create "*wc-other*")) (c nil))
  (set-window-prev-buffers w nil)
  (set-window-next-buffers w nil)
  (set-window-parameter w 'wc-p 1)
  (set-window-parameter w 'wc-q 1)
  (set-window-dedicated-p w nil)
  (setq c (current-window-configuration))
  (set-window-prev-buffers w (list (list m 1 1)))
  (set-window-next-buffers w (list m))
  (set-window-parameter w 'wc-p 2)
  (set-window-parameter w 'wc-new 3)
  (set-window-display-table w (make-display-table))
  (set-window-dedicated-p w t)
  (set-window-hscroll w 4)
  (set-window-cursor-type w 'hbar)
  (set-window-configuration c)
  (wc-push (length (window-prev-buffers w)) (length (window-next-buffers w))
           (window-parameter w 'wc-p) (window-parameter w 'wc-q) (window-parameter w 'wc-new)
           (char-table-p (window-display-table w)) (window-dedicated-p w)
           (window-hscroll w) (window-cursor-type w))
  (let ((w2 (split-window)))
    (set-window-parameter w2 'kept 7)
    (set-window-configuration c)
    (wc-push (window-live-p w2) (window-valid-p w2) (window-parameter w2 'kept)
             (window-buffer w2) (length (window-list))))
  (let ((w3 (split-window)))
    (set-window-parameter w3 'kept 8)
    (delete-window w3)
    (setq c (current-window-configuration))
    (set-window-configuration c)
    (wc-push (window-live-p w3) (window-valid-p w3) (window-parameter w3 'kept) (length (window-list)))))
(prin1 wc-r) (terpri)
"##,
        r##"(defvar wc-r nil)
(defun wc-push (&rest xs) (setq wc-r (append wc-r (list xs))))
(defun wc-tree () (let ((tr (window-tree))) (car tr)))
(defun wc-shape (w)
  (if (windowp w) (list (buffer-name (window-buffer w)) (window-total-height w) (window-total-width w))
    (cons (if (car w) 'h 'v) (mapcar #'wc-shape (cddr w)))))
(let* ((a (get-buffer-create "wa")) (b (get-buffer-create "wb")) (c (get-buffer-create "wc"))
       (w0 (selected-window)) conf conf2)
  (switch-to-buffer a) (insert "aaaa\nbbbb\ncccc\n") (goto-char 3)
  (let ((w1 (split-window w0 nil 'right)))
    (set-window-buffer w1 b)
    (let ((w2 (split-window w1 nil 'below)))
      (set-window-buffer w2 c)
      (set-window-parameter w2 'clone-of 'x)
      (set-window-parameter w2 'other 'y)
      (set-window-dedicated-p w2 t)
      (setq conf (current-window-configuration))
      (wc-push 'saved (wc-shape (wc-tree)) (window-configuration-equal-p conf (current-window-configuration)))
      (delete-other-windows w0)
      (wc-push 'after-delete (wc-shape (wc-tree)) (window-live-p w1) (window-live-p w2) (window-configuration-equal-p conf (current-window-configuration)))
      (set-window-configuration conf)
      (wc-push 'restored (wc-shape (wc-tree)) (window-live-p w1) (window-live-p w2)
               (window-parameter w2 'clone-of) (window-parameter w2 'other) (window-dedicated-p w2)
               (eq (selected-window) w0) (point) (window-point w0)
               (window-configuration-equal-p conf (current-window-configuration))
               (eq (window-configuration-frame conf) (selected-frame)))
      ;; kill a shown buffer, then restore
      (setq conf2 (current-window-configuration))
      (kill-buffer b)
      (wc-push 'killed (wc-shape (wc-tree)))
      (set-window-configuration conf2)
      (wc-push 'restored-killed (wc-shape (wc-tree)) (window-live-p w1) (window-live-p w2))
      ;; save-window-excursion keeps point of the current buffer
      (goto-char 5)
      (save-window-excursion (delete-other-windows) (goto-char 9) (switch-to-buffer c))
      (wc-push 'swe (wc-shape (wc-tree)) (buffer-name) (point))
      ;; restoring twice, and a configuration across a resplit
      (let ((conf3 (current-window-configuration)))
        (split-window (selected-window) nil 'below)
        (set-window-configuration conf3)
        (set-window-configuration conf3)
        (wc-push 'twice (wc-shape (wc-tree)) (length (window-list)))))))
(dolist (x wc-r) (prin1 x) (terpri))
"##,
    ] {
        assert_same(
            &corpus,
            &["--batch", "-Q", "--eval", &format!("(progn {script})")],
        );
    }
}

#[test]
fn window_points_starts_and_selections_answer_as_window_c_does() {
    // window.c: set-window-start and set-window-point of nil (or of a
    // marker pointing nowhere) leave a non-selected window's marker
    // pointing nowhere, which window-start answers as nil and
    // window_point as the charpos it kept, and which unshow_buffer
    // refuses ("Marker does not point anywhere") when the window is
    // deleted or shows another buffer, as set_point_from_marker does
    // when it is selected.  The selected window's point is its buffer's,
    // moved in that buffer when another is current (POS coerced by
    // fix_position).  unshow_buffer leaves the buffer's point alone while
    // the window the buffer was last selected in still shows it, and the
    // buffer-local window-configuration-change-hook runs with its window
    // selected as Fselect_window does.  select-window and
    // resize-mini-window-internal take no nil, an inactive minibuffer
    // window is followed by the first window and preceded by the last,
    // and it has no mode line.
    let corpus = Corpus::new();
    for script in [
        r##"(defvar ws-r nil)
(defun ws-push (&rest xs) (setq ws-r (append ws-r (list xs))))
(defmacro ws-try (form) `(condition-case e ,form (error (list 'ERR (car e) (if (windowp (cadr e)) 'W (cadr e))))))
(let* ((sel (selected-window)) (mini (minibuffer-window)) (b (get-buffer-create "ws-b")))
  (switch-to-buffer (get-buffer-create "ws-a"))
  (insert "line one\nline two\nline three\n") (goto-char 5)
  (with-current-buffer b (insert "other\ntext\n"))
  (let* ((right (split-window sel nil 'right)) (below (split-window right nil 'below)))
    (set-window-buffer below b)
    (ws-push 'start (ws-try (set-window-start right nil)) (window-start right)
             (ws-try (set-window-start right 4)) (window-start right))
    (ws-push 'point (ws-try (set-window-point below nil)) (window-point below)
             (ws-try (set-window-point below 3)) (window-point below)
             (ws-try (set-window-point right 7)) (window-point right) (point)
             (ws-try (set-window-point sel 2)) (point) (window-point sel))
    (ws-push 'select (ws-try (select-window nil)) (ws-try (resize-mini-window-internal nil))
             (eq (selected-window) sel))
    (ws-push 'cycle (eq (next-window mini) (car (window-list nil 'nomini)))
             (eq (previous-window mini) (car (last (window-list nil 'nomini))))
             (eq (next-window mini nil) (next-window mini 'nomini)))
    (ws-push 'sizes (window-body-height mini) (window-text-height mini) (window-total-height mini)
             (window-margins sel)
             (window-text-width right) (window-total-width right))
    (set-window-margins right 2 1)
    (ws-push 'margins (- (window-total-width right) (window-text-width right)) (window-body-width right))
    (ws-push 'detached (ws-try (set-window-point below nil)) (ws-try (delete-other-windows sel))
             (length (window-list)))))
(dolist (x ws-r) (prin1 x) (terpri))
"##,
        r##"(defvar ws-r nil)
(defun ws-push (&rest xs) (setq ws-r (append ws-r (list xs))))
(defmacro ws-try (form) `(condition-case e ,form (error (list 'ERR (car e) (if (windowp (cadr e)) 'W (cadr e))))))
(let* ((x (get-buffer-create "ws-x")) (y (get-buffer-create "ws-y")) (a (selected-window)) b c)
  (with-current-buffer x (insert "0123456789abcdefghij\n"))
  (with-current-buffer y (insert "yyyyyyyyyy\n"))
  (switch-to-buffer x) (goto-char 5)
  (setq b (split-window a nil 'below))
  (setq c (split-window b nil 'below))
  (set-window-buffer c y)
  (select-window b) (goto-char 9)
  (select-window a) (goto-char 3)
  (select-window c)
  (ws-push 'points (window-point a) (window-point b) (with-current-buffer x (point)))
  (set-window-point b 15)
  (delete-window b)
  (ws-push 'after-delete-b (with-current-buffer x (point)) (length (window-list)))
  (setq b (split-window a nil 'below))
  (set-window-buffer b x)
  (set-window-point b 12)
  (select-window b) (select-window c)
  (set-window-point b 17)
  (delete-window b)
  (ws-push 'after-delete-b2 (with-current-buffer x (point)))
  ;; hooks see the window's point
  (with-current-buffer x
    (setq-local window-configuration-change-hook
                (list (lambda () (ws-push 'hook (eq (selected-window) a) (point) (window-point a) (buffer-name))) t)))
  (set-window-point a 7)
  (run-window-configuration-change-hook)
  (ws-push 'after-hook (eq (selected-window) c) (buffer-name) (with-current-buffer x (point)) (window-point a))
  (with-current-buffer x (kill-local-variable 'window-configuration-change-hook))
  ;; set-window-point of the selected window from another buffer
  (select-window a)
  (with-current-buffer y (ws-push 'swp (set-window-point nil 4) (buffer-name) (point)))
  (ws-push 'swp-after (point) (window-point a))
  (with-current-buffer y (ws-push 'swp-err (ws-try (set-window-point nil (make-marker))) (ws-try (set-window-point nil 1.5)) (ws-try (set-window-point nil (1+ most-positive-fixnum)))))
  ;; a start pointing nowhere
  (setq b (split-window a nil 'below))
  (set-window-start b nil)
  (ws-push 'start-nowhere (window-start b) (ws-try (delete-window b)) (window-live-p b) (length (window-list)))
  (ws-push 'start-nowhere-2 (ws-try (set-window-buffer b y)) (window-buffer b)))
(dolist (x ws-r) (prin1 x) (terpri))
"##,
    ] {
        assert_same(
            &corpus,
            &["--batch", "-Q", "--eval", &format!("(progn {script})")],
        );
    }
}

#[test]
fn a_deleted_selected_window_decodes_as_window_c_does() {
    // A point marker set to point nowhere makes delete-other-windows fail
    // in unshow_buffer, which can leave the selected window deleted.
    // decode_live_window, decode_valid_window and decode_any_window then
    // answer it for nil unchecked: its fields read as they are, and
    // Fset_window_buffer signals "Window is deleted"; window_loop's walk
    // from it (get-buffer-window, other-buffer) is window_list_1's
    // decode_live_window, which signals window-live-p.  The second
    // script detaches the kept window's start, which
    // Fdelete_other_windows_internal's marker_position refuses before it
    // changes anything.
    let corpus = Corpus::new();
    for script in [
        r##"(defvar ws-r nil)
(defun ws-push (&rest xs) (prin1 xs) (terpri))
(defun ws-st (tag)
  (ws-push tag (window-live-p (selected-window)) (window-valid-p (selected-window))
           (and (window-buffer (selected-window)) (buffer-name (window-buffer (selected-window))))
           (condition-case e (length (window-list)) (error (list (quote ERR) (car e)))) (condition-case e (mapcar (lambda (w) (buffer-name (window-buffer w))) (window-list)) (error (list (quote ERR) (car e))))
           (condition-case e (eq (frame-first-window) (car (window-list))) (error (list (quote ERR) (car e)))) (buffer-name)))
(defmacro ws-try (tag form) `(ws-push ,tag (condition-case e (progn ,form 'ok) (error (list 'ERR (car e) (if (windowp (cadr e)) 'W (cadr e)))))))
(defvar ws-objs nil)
(defun ws-setup (n)
  (ws-try (list n 'sel) (select-window (frame-first-window)))
  (ws-try (list n 'dow) (delete-other-windows))
  (ws-st (list n 'after-dow))
  (ws-try (list n 'stb) (switch-to-buffer (get-buffer-create "wsA")))
  (erase-buffer) (insert "line one\nline two\nline three\n") (goto-char 5)
  (ws-try (list n 'split)
          (let* ((sel (selected-window))
                 (right (split-window sel nil 'right))
                 (below (split-window right nil 'below))
                 (dead (split-window below nil 'below)))
            (set-window-buffer below (get-buffer-create "wsB"))
            (delete-window dead)
            (setq ws-objs (list (cons 'selected sel) (cons 'right right) (cons 'below below) (cons 'dead dead)))))
  (ws-st (list n 'after-setup)))
(defun ws-w (w) (list (window-live-p w) (window-valid-p w) (and (window-buffer w) (buffer-name (window-buffer w))) (and (window-parent w) t)))
(ws-setup 0)
(ws-push 'swp (condition-case e (set-window-point (cdr (assq 'below ws-objs)) nil) (error e)))
(ws-setup 1)
(ws-setup 2)
(ignore-errors (select-window (frame-first-window)))
(ignore-errors (delete-other-windows))
(defmacro ws-t (form) `(condition-case e ,form (error (list 'ERR (car e) (if (windowp (cadr e)) 'W (cadr e))))))
(ws-push 'dead-selected (window-live-p (selected-window)) (window-valid-p (selected-window))
         (ws-t (window-minibuffer-p)) (ws-t (window-dedicated-p)) (ws-t (window-buffer))
         (ws-t (window-prev-buffers)) (ws-t (window-next-buffers)) (ws-t (window-parameters))
         (ws-t (set-window-buffer nil (get-buffer-create "wsA"))) (ws-t (window-parameter nil 'x))
         (ws-t (window-hscroll)) (ws-t (window-margins)) (ws-t (window-fringes))
         (ws-t (window-parent)) (ws-t (window-normal-size)) (ws-t (window-combination-limit nil))
         (ws-t (window-new-total)) (ws-t (window-old-point)) (framep (window-frame)))
(let ((w (frame-root-window)))
  (ws-push 'root (window-live-p w) (window-valid-p w) (ws-t (frame-first-window))))
(ws-push 'gbw (ws-t (get-buffer-window "wsA")) (ws-t (other-buffer)) (ws-t (get-buffer-window-list "wsA")))
(kill-emacs 0)
"##,
        r##"(defvar ws-objs nil)
(defun ws-push (&rest xs) (prin1 xs) (terpri))
(defmacro ws-try (tag form) `(ws-push ,tag (condition-case e (progn ,form 'ok) (error (list 'ERR (car e) (if (windowp (cadr e)) (format "%s" (cadr e)) (cadr e)))))))
(defun ws-id (w) (and w (string-to-number (replace-regexp-in-string "#<window \\([0-9]+\\).*" "\\1" (format "%s" w)))))
(defun ws-tree (w) (when w (list (ws-id w) (window-valid-p w) (window-live-p w)
   'parent (condition-case nil (ws-id (window-parent w)) (error 'E)) 'prev (condition-case nil (ws-id (window-prev-sibling w)) (error 'E)) 'next (condition-case nil (ws-id (window-next-sibling w)) (error 'E))
   'kids (condition-case nil (let ((c (window-child w)) r) (while c (push (ws-id c) r) (setq c (window-next-sibling c))) (nreverse r)) (error 'E)))))
(defun ws-setup (n)
  (ws-try (list n 'sel) (select-window (frame-first-window)))
  (ws-try (list n 'dow) (delete-other-windows))
  (ws-push (list n 'state) (ws-id (selected-window)) (ws-id (frame-root-window)) (ws-tree (frame-root-window)) (ws-tree (selected-window)))
  (switch-to-buffer (get-buffer-create "wsA"))
  (erase-buffer) (insert "line one\nline two\nline three\n") (goto-char 5)
  (ws-try (list n 'split)
   (let* ((sel (selected-window))
         (right (split-window sel nil 'right))
         (below (split-window right nil 'below))
         (dead (split-window below nil 'below)))
    (set-window-buffer below (get-buffer-create "wsB"))
    (delete-window dead)
    (setq ws-objs (list (cons 'selected sel) (cons 'right right) (cons 'below below) (cons 'dead dead))))))
(dolist (k '(selected right below))
  (ws-setup k)
  (ws-push 'sws k (condition-case e (set-window-start (cdr (assq k ws-objs)) nil) (error e))))
(ws-setup 'last)
(kill-emacs 0)
"##,
    ] {
        assert_same(
            &corpus,
            &["--batch", "-Q", "--eval", &format!("(progn {script})")],
        );
    }
}

#[test]
fn labeled_restrictions_and_stream_modes_answer_as_editfns_c_does() {
    // editfns.c keeps a buffer's labeled restrictions innermost first,
    // the outermost recording the bounds current when the first was
    // entered: narrow-to-region checks its bounds against the whole
    // buffer and keeps them within the innermost labeled restriction's,
    // widen goes back to that restriction's bounds (dropping the
    // outermost one when it is reached), a nil label counts as none, and
    // internal--labeled-narrow-to-region narrows as narrow-to-region does
    // before recording its bounds.  fileio.c's set-binary-mode checks a
    // symbol and the three streams by EQ and answers t on a Posix
    // system; set-default-file-modes takes a fixnum.
    let corpus = Corpus::new();
    for script in [
        r##"(defun lr-b () (list (point-min) (point-max) (point)))
(defmacro lr-try (form) `(condition-case e ,form (error (list 'ERR e))))
(with-temp-buffer
  (insert "0123456789abcdefghijklmnopqrstuvwxyz\n")
  (let (r)
    (narrow-to-region 6 30)
    (push (list 'a (lr-b)) r)
    (with-restriction 10 20 :label 'foo
      (push (list 'b (lr-b)) r)
      (widen) (push (list 'c (lr-b)) r)
      (narrow-to-region 1 38) (push (list 'd (lr-b)) r)
      (narrow-to-region 12 15) (push (list 'e (lr-b)) r)
      (save-restriction (widen) (push (list 'f (lr-b)) r))
      (push (list 'g (lr-b)) r)
      (without-restriction :label 'foo (push (list 'h (lr-b)) r))
      (push (list 'i (lr-b)) r)
      (without-restriction :label 'bar (push (list 'j (lr-b)) r))
      (with-restriction 14 18 :label 'baz
        (push (list 'k (lr-b)) r)
        (widen) (push (list 'l (lr-b)) r)
        (without-restriction :label 'baz (push (list 'm (lr-b)) r))
        (push (list 'n (lr-b)) r))
      (push (list 'o (lr-b)) r)
      (goto-char 11) (insert "XX") (push (list 'p (lr-b)) r)
      (widen) (push (list 'q (lr-b)) r))
    (push (list 'r (lr-b)) r)
    (widen) (push (list 's (lr-b)) r)
    (internal--labeled-narrow-to-region 3 9 nil)
    (push (list 't (lr-b)) r)
    (widen) (push (list 'u (lr-b)) r)
    (internal--labeled-widen nil) (push (list 'v (lr-b)) r)
    (widen) (push (list 'w (lr-b)) r)
    (push (list 'x (lr-try (narrow-to-region 0 5)) (lr-try (narrow-to-region 5 (1+ most-positive-fixnum))) (lr-try (narrow-to-region (make-marker) 3)) (lr-b)) r)
    (dolist (x (nreverse r)) (prin1 x) (terpri))))
"##,
        r##"(prin1 (list (set-binary-mode 'stdout nil) (set-binary-mode 'stderr t) (set-binary-mode 'stdin nil)
             (condition-case e (set-binary-mode 1 nil) (error e))
             (condition-case e (set-binary-mode 'stdfoo nil) (error e))
             (condition-case e (set-binary-mode (make-symbol "stdout") nil) (error e))
             (condition-case e (set-default-file-modes nil) (error e))
             (condition-case e (set-default-file-modes 1.5) (error e))
             (condition-case e (set-default-file-modes (1+ most-positive-fixnum)) (error e))
             (let ((m (default-file-modes))) (prog1 (list (set-default-file-modes #o750) (default-file-modes)) (set-default-file-modes m)))))
(terpri)
"##,
    ] {
        assert_same(
            &corpus,
            &["--batch", "-Q", "--eval", &format!("(progn {script})")],
        );
    }
}

#[test]
fn describe_insertions_are_insert_string_s() {
    // syntax.c's internal-describe-syntax-value and keymap.c's
    // describe-vector and describe-map insert with insert_string and its
    // relatives, a piece at a time: a read-only buffer signals before
    // anything is inserted, each piece runs the change hooks, and
    // describe_vector_princ indents with Findent_to (16, 1), as
    // indent-tabs-mode and tab-width have it.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            &format!(
                "(progn {})",
                r##"(defun dv-run (ro thunk)
  (with-temp-buffer
    (insert "x")
    (setq buffer-read-only ro)
    (let ((after nil) (before nil))
      (add-hook 'after-change-functions (lambda (b e l) (push (list b e l) after)) nil t)
      (add-hook 'before-change-functions (lambda (b e) (push (list b e) before)) nil t)
      (let ((r (condition-case e (funcall thunk) (error (list 'ERR (car e))))))
        (list r (buffer-string) (length after) (length before) (car after) (car (last before)))))))
(dolist (ro '(nil t))
  (prin1 (list ro
               (dv-run ro (lambda () (internal-describe-syntax-value '(1))))
               (dv-run ro (lambda () (internal-describe-syntax-value nil))) (dv-run ro (lambda () (internal-describe-syntax-value (cons (logior 4 (ash 1 20) (ash 1 16)) ?\)))))
               (dv-run ro (lambda () (let ((standard-output (current-buffer))) (describe-vector [a nil c] 'princ))))
               (dv-run ro (lambda () (let ((indent-tabs-mode nil) (standard-output (current-buffer))) (describe-vector [aa bb] 'princ))))
               (dv-run ro (lambda () (let ((tab-width 4) (standard-output (current-buffer))) (describe-vector [aa bb] 'princ))))
               (dv-run ro (lambda () (let ((m (make-sparse-keymap))) (define-key m "a" 'forward-char) (define-key m [?b] 'backward-char) (describe-map-tree m) nil)))))
  (terpri))
"##
            ),
        ],
    );
}

#[test]
fn symbols_with_position_decode_as_lisp_h_symbolp_xsymbol_and_eq() {
    // lisp.h: while `symbols-with-pos-enabled' is set, CHECK_SYMBOL takes
    // a symbol with position and XSYMBOL reaches its bare symbol, EQ
    // compares the bare symbols, and NILP stays BASE_EQ.  Ffset's cycle
    // check, indirect_function, the fringe, CCL, char-table, coding
    // system, face and key decoders, json's `true' and where_is_internal
    // all read them so; with the flag off each refuses them.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            &format!(
                "(progn {})",
                r##"(defmacro ps-try (form) `(condition-case e ,form (error (list 'ERR e))))
(let ((print-symbols-bare t))
  (dolist (on '(nil t))
    (let* ((symbols-with-pos-enabled on)
           (p (lambda (s) (position-symbol s 5))))
      (prin1 (list on
        (ps-try (fset (funcall p 'ps-a) (funcall p 'ps-a)))
        (ps-try (progn (fset 'ps-b 'car) (fset 'ps-c (funcall p 'ps-b)) (fset 'ps-b (funcall p 'ps-c))))
        (ps-try (defalias (funcall p 'ps-d) (funcall p 'ps-d)))
        (ps-try (fmakunbound (funcall p t)))
        (ps-try (list (indirect-function (funcall p t)) (indirect-function t) (indirect-function (funcall p 'ps-c))))
        (ps-try (let ((ct (make-char-table (funcall p 'ps-purpose)))) (list (char-table-subtype ct) (eq (char-table-subtype ct) 'ps-purpose))))
        (ps-try (list (define-fringe-bitmap (funcall p 'ps-bitmap) [1 2]) (integerp (get 'ps-bitmap 'fringe)) (eq (car fringe-bitmaps) 'ps-bitmap)
                      (set-fringe-bitmap-face (funcall p 'ps-bitmap) 'error) (destroy-fringe-bitmap (funcall p 'ps-bitmap)) (get 'ps-bitmap 'fringe)))
        (ps-try (progn (defvar ps-special 1) (internal-make-var-non-special (funcall p 'ps-special)) (special-variable-p 'ps-special)))
        (ps-try (internal-event-symbol-parse-modifiers (funcall p 'C-M-ps-key)))
        (ps-try (list (register-ccl-program (funcall p 'ps-ccl) nil) (register-ccl-program 'ps-ccl nil) (get 'ps-ccl 'ccl-program-idx)))
        (ps-try (list (register-code-conversion-map (funcall p 'ps-map) [1]) (register-code-conversion-map 'ps-map [2]) (get 'ps-map 'code-conversion-map)))
        (ps-try (list (single-key-description (funcall p 'C-home)) (single-key-description (funcall p 'home) t)))
        (ps-try (list (string-collate-lessp (funcall p 'a) (funcall p 'b)) (string-collate-equalp (funcall p 'a) "a")))
        (ps-try (internal-default-signal-process (emacs-pid) (funcall p 'ps-nosig)))
        (ps-try (set-binary-mode (funcall p 'ps-stream) nil))
        (ps-try (list (json-serialize (vector (funcall p t))) (json-serialize (list (funcall p :k) 1))))
        (ps-try (check-coding-system (funcall p 'utf-8)))
        (ps-try (check-coding-system (funcall p nil)))
        (ps-try (coding-system-base (funcall p 'utf-8-unix)))
        (ps-try (internal-lisp-face-attribute-values (funcall p :underline)))
        (ps-try (list (coding-system-eol-type (funcall p 'utf-8-unix)) (consp (where-is-internal (funcall p nil)))))))
      (terpri))))
"##
            ),
        ],
    );
}

#[test]
fn file_names_reach_errors_and_buffers_as_the_lisp_strings_gnu_keeps() {
    // fileio.c's report_file_error is given the Lisp file names (expanded,
    // or as given for access-file and load), so a name's text properties
    // and raw bytes reach the error data, and its errno text is the
    // string code_convert_string_norecord makes; BVAR (b, filename) and
    // file_truename hold the string `buffer-file-name' was set to; and a
    // C string from SSDATA (a hostname, a module file, access-file's
    // message) carries the string's own bytes.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            &format!(
                "(progn {})",
                r##"(let* ((dir (file-name-as-directory (make-temp-file "fe" t)))
       (default-directory dir)
       (show (lambda (x) (if (stringp x)
                             (let ((s (if (string-prefix-p dir x) (substring x (length dir)) x)))
                               (list s (multibyte-string-p s) (text-properties-at 0 s)))
                           x)))
       (err (lambda (thunk) (condition-case e (progn (funcall thunk) 'ok)
                              (error (cons (car e) (mapcar show (cdr e)))))))
       (p (propertize "nd/foo" 'face 'bold))
       (r (string-to-multibyte "nd/\377a")))
  (unwind-protect
      (dolist (f (list p r))
        (prin1 (list (funcall err (lambda () (with-temp-buffer (insert-file-contents f))))
                     (funcall err (lambda () (with-temp-buffer (insert "x") (write-region nil nil f nil 0))))
                     (funcall err (lambda () (copy-file f "dst")))
                     (funcall err (lambda () (rename-file f "dst")))
                     (funcall err (lambda () (add-name-to-file f "dst")))
                     (funcall err (lambda () (make-symbolic-link "x" f)))
                     (funcall err (lambda () (delete-directory f)))
                     (funcall err (lambda () (make-directory f)))
                     (funcall err (lambda () (set-file-modes f #o644)))
                     (funcall err (lambda () (set-file-times f)))
                     (funcall err (lambda () (access-file f (string-to-multibyte "m\377"))))
                     (funcall err (lambda () (load f nil t)))))
        (terpri))
    (delete-directory dir t)))
(with-temp-buffer
  (setq buffer-file-name (propertize "/tmp/x" 'a 1))
  (setq buffer-file-truename (propertize "/tmp/y" 'b 2))
  (prin1 (list (eq buffer-file-name buffer-file-name) buffer-file-name (buffer-file-name)
               (eq buffer-file-truename buffer-file-truename) buffer-file-truename
               (condition-case e (setq buffer-file-name 5) (error e))
               (let ((r (string-to-multibyte "/tmp/\377a"))) (setq buffer-file-name r)
                    (list (eq (buffer-file-name) r) (append buffer-file-name nil)))))
  (terpri))
(let ((r (string-to-multibyte "\377a")))
  (prin1 (list (condition-case e (network-lookup-address-info r) (error (list (multibyte-string-p (cadr e)) (append (cadr e) nil))))
               (condition-case e (network-lookup-address-info r 'bogus) (error e))
               (condition-case e (module-load (string-to-multibyte "/nonexistent/\377a"))
                 (error (list (car e) (multibyte-string-p (nth 2 e)) (append (substring (nth 2 e) 0 16) nil))))))
  (terpri))
"##
            ),
        ],
    );
}

#[test]
fn file_error_data_is_get_file_errno_data_s() {
    // fileio.c:get_file_errno_data: the condition, the message, the errno
    // text through code_convert_string_norecord (a multibyte copy of an
    // ASCII text under an ASCII-compatible `locale-coding-system', nil's
    // `no-conversion' included), then the Lisp names -- call-process's
    // output and stderr files, make-temp-file's prefix, write-region's and
    // load's files among them.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            &format!(
                "(progn {})",
                r##"(let ((show (lambda (e) (list (car e) (cadr e) (multibyte-string-p (nth 2 e)) (nthcdr 3 e)))))
  (prin1 (list (with-temp-buffer (insert "x") (condition-case e (write-region nil nil "/nonexistent-dir/f" nil 0) (error (funcall show e))))
               (condition-case e (call-process "true" nil '(:file "/nonexistent-dir/out")) (error (funcall show e)))
               (condition-case e (call-process "true" nil (list t "/nonexistent-dir/err")) (error (funcall show e)))
               (condition-case e (make-temp-file "/nonexistent-dir/pfx") (error (funcall show e)))
               (condition-case e (make-temp-file "/nonexistent-dir/pfx" t) (error (funcall show e)))
               (condition-case e (load "/nonexistent-dir/l" nil t) (error (funcall show e)))))
  (terpri))
"##
            ),
        ],
    );
}

#[test]
fn file_errors_name_the_lisp_objects_gnu_names() {
    // The errno text is code_convert_string_norecord's under each
    // `locale-coding-system': a bad one signals, `utf-16le' decodes the
    // ASCII bytes.  call-process names DECODE_FILE (ENCODE_FILE) of each
    // file without its "/:" (the expanded string itself for an ASCII name,
    // properties and all; a decoded copy of a unibyte one), the program
    // search names the program given, get_current_directory names
    // `default-directory' after file_accessible_directory_p, and
    // redirect-debugging-output, serial_open, make-temp-file-internal's
    // GT_NOCREATE lstat, create_temp_file's pattern and a network
    // connection report what GNU's report_file_errno does.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            &format!(
                "(progn {})",
                r##"(defmacro show (form) `(condition-case err (prin1 (list ',form '=> ,form)) (error (prin1 (list ',form 'ERR err (mapcar (lambda (x) (if (stringp x) (list (multibyte-string-p x) (text-properties-at 0 x)) x)) (cdr err)))))))
(dolist (lcs (list nil 'bogus-cs "str" 'utf-16le 'utf-8 'latin-1))
  (let ((locale-coding-system lcs))
    (show (rename-file "/nonexistent-dir/a" "/nonexistent-dir/b")) (terpri)))
(let ((p (propertize "/nonexistent-dir/out" 'face 'bold)))
  (show (call-process "true" nil (list :file p))) (terpri)
  (show (call-process "true" nil (list t p))) (terpri)
  (show (call-process "true" nil (list :file (concat "/:" p)))) (terpri)
  (show (call-process "true" nil (list :file (string-to-unibyte "/nonexistent-dir/\351")))) (terpri)
  (show (call-process "true" nil (list t (string-to-unibyte "/nonexistent-dir/\351")))) (terpri)
  (show (call-process "true" nil (list :file "/nonexistent-dir/\u00e9"))) (terpri)
  (show (redirect-debugging-output p)) (terpri)
  (show (call-process (propertize "no-such-program-xyz" 'face 'bold))) (terpri)
  (show (make-process :name "x" :command (list (propertize "no-such-program-xyz" 'face 'bold)))) (terpri)
  (show (make-serial-process :port p :speed nil)) (terpri))
(let ((default-directory nil)) (show (call-process "true"))) (terpri)
(let ((default-directory "/etc/passwd/")) (show (call-process "true"))) (terpri)
(let ((default-directory (propertize "/nonexistent-dir/" 'face 'bold))) (show (call-process "true"))) (terpri)
(show (make-temp-file-internal "/etc/passwd/pfx" 0 "" nil)) (terpri)
(show (make-temp-file-internal "/etc/passwd/pfx" nil "" nil)) (terpri)
(show (make-network-process :name "c" :host "127.0.0.1" :service 1)) (terpri)
(show (with-temp-buffer (insert "abc") (call-process-region (point-min) (point-max) "cat" nil t))) (terpri)
(let ((temporary-file-directory "/nonexistent-dir/")) (show (with-temp-buffer (insert "abc") (call-process-region (point-min) (point-max) "cat" nil t)))) (terpri)
(defvar zz-log nil)
(defun zz-handler (op &rest args)
  (push op zz-log)
  (let ((inhibit-file-name-handlers (cons 'zz-handler inhibit-file-name-handlers))
        (inhibit-file-name-operation op))
    (if (eq op 'write-region) nil (apply op args))))
(let ((file-name-handler-alist (list (cons "\\.zzh\\'" 'zz-handler))))
  (let ((f (make-temp-file-internal "/tmp/zzp" nil ".zzh" "hello")))
    (prin1 (list (reverse zz-log) (file-attribute-size (file-attributes f))))
    (delete-file f)))
(terpri)
(show (make-serial-process :port "/nonexistent-dir/port" :speed "x")) (terpri)
(show (make-serial-process :port "/nonexistent-dir/port" :speed nil :name 5)) (terpri)
"##
            ),
        ],
    );
}

#[test]
fn the_audit_of_rounds_323_to_328_is_answered_as_gnu_answers() {
    // The probes of the independent review of rounds 323 to 328, each in
    // its own session: describe-vector as keymap.c's describe_vector (its
    // elements read afresh, a change hook that drops one and collects
    // included; a range as three insertions; get_keyelt; a char-table's
    // runs, 8-bit split, default and no parent), coding systems and labels
    // and properties given as symbols with position, unshow_buffer's start
    // recorded before its point is read, set_marker_restricted on window
    // markers, the configuration-change hook over a window deleted under
    // it, get-file-buffer's Fstring_equal, scan_for_column's window
    // lookup, a syntax description's matching character, and the
    // hostname failure message cut at its NUL.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defvar v nil)
(setq v (vector (list 'a) (list (make-string 3 ?b) 'bb) (list (make-string 3 ?c) 'cc)))
(with-temp-buffer
  (add-hook 'after-change-functions (lambda (&rest _) (aset v 2 (list 'hooked)) (garbage-collect)) nil t)
  (describe-vector v)
  (message "%S" (buffer-string))))"##,
        r##"(progn
(defmacro try (f) `(condition-case e ,f (error (list 'ERR e))))
(defvar log nil)
(with-temp-buffer
  (add-hook 'after-change-functions (lambda (b e l) (push (buffer-substring-no-properties b e) log)) nil t)
  (describe-vector [a a a nil b])
  (message "range hooks: %S" (reverse log))
  (message "text: %S" (buffer-string)))
(with-temp-buffer
  (describe-vector [("label" . forward-char) nil (menu-item "x" backward-char)])
  (message "keyelt: %S" (buffer-string)))
(with-temp-buffer
  (let ((ct (make-char-table nil)))
    (set-char-table-range ct '(?a . ?b) (list 1))
    (set-char-table-range ct ?c (list 1))
    (describe-vector ct)
    (message "ct equal: %S" (buffer-string))))
(with-temp-buffer
  (let ((ct (make-char-table nil)))
    (set-char-table-range ct '(#x3FFF70 . #x3FFF90) 'z)
    (describe-vector ct)
    (message "ct 8bit: %S" (buffer-string))))
(with-temp-buffer
  (let ((ct (make-char-table nil 'dflt)))
    (set-char-table-range ct '(?a . ?b) 'q)
    (describe-vector ct)
    (message "ct default: %S" (substring (buffer-string) 0 (min 200 (length (buffer-string)))))))
(with-temp-buffer
  (let* ((p (make-char-table nil)) (ct (make-char-table nil)))
    (set-char-table-range p '(?a . ?c) 'par)
    (set-char-table-parent ct p)
    (set-char-table-range ct ?b 'own)
    (describe-vector ct)
    (message "ct parent: %S" (buffer-string)))))"##,
        r##"(progn
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (message "a %S" (condition-case e (encode-coding-string "a" (p 'utf-8)) (error (list (car e) (cdr e) (type-of (cadr e)) (bare-symbol (cadr e)) (eq (cadr e) 'utf-8))))))
(message "b %S" (condition-case e (let ((symbols-with-pos-enabled t)) (encode-coding-string "a" (p 'utf-8))) (error (list (car e) (cdr e) (type-of (cadr e))))))
(message "c %S" (condition-case e (encode-coding-string "a" (p 'utf-8)) (error e)))
(message "d %S" (condition-case e (let ((symbols-with-pos-enabled t)) (decode-coding-string "a" (p 'utf-8))) (error e)))
(message "e %S" (condition-case e (let ((symbols-with-pos-enabled t)) (check-coding-system (p 'utf-8))) (error e)))
(message "f %S" (condition-case e (let ((symbols-with-pos-enabled t)) (with-temp-buffer (insert "a") (encode-coding-region 1 2 (p 'utf-8)))) (error e)))
(message "g %S" (condition-case e (let ((symbols-with-pos-enabled t)) (let ((coding-system-for-read (p 'utf-8))) (with-temp-buffer (insert-file-contents "/etc/passwd") (buffer-size)))) (error e))))"##,
        r##"(progn
(defun show (tag form) (message "%s: %S" tag (condition-case e (funcall form) (error (list 'ERR e)))))
(let* ((b (get-buffer-create "B"))
       (w1 (selected-window))
       w2)
  (with-current-buffer b (insert (make-string 200 ?x)))
  (setq w2 (split-window w1))
  (set-window-buffer w2 b)
  (set-window-start w2 50)
  (set-window-point w2 nil)
  (show "wp" (lambda () (window-point w2)))
  (show "ws" (lambda () (window-start w2)))
  (show "del" (lambda () (delete-window w2)))
  (show "live" (lambda () (list (window-live-p w2) (window-buffer w2) (length (window-list)))))
  (show "set-wb" (lambda () (set-window-buffer w1 b)))
  (show "ws1" (lambda () (window-start w1)))))"##,
        r##"(progn
(defmacro try (f) `(condition-case e ,f (error (list 'ERR e))))
(let* ((b (get-buffer-create "B")) (c (get-buffer-create "C"))
       (w1 (selected-window)) (w2 (split-window w1)))
  (with-current-buffer b (insert (make-string 100 ?x)))
  (with-current-buffer c (insert (make-string 300 ?y)))
  (set-window-buffer w2 b)
  (with-current-buffer b (narrow-to-region 10 50))
  (let ((m (with-current-buffer b (copy-marker 80)))
        (mc (with-current-buffer c (copy-marker 250))))
    (message "1 %S" (try (list (set-window-start w2 m) (window-start w2))))
    (message "2 %S" (try (list (set-window-start w2 mc) (window-start w2))))
    (message "3 %S" (try (list (set-window-point w2 m) (window-point w2))))
    (message "4 %S" (try (list (set-window-point w2 mc) (window-point w2))))
    (message "5 %S" (try (list (set-window-start w2 200) (window-start w2))))
    (message "6 %S" (try (list (set-window-start w2 1.5) (window-start w2))))
    (message "7 %S" (try (list (set-window-start w2 (1+ most-positive-fixnum)) (window-start w2))))
    (message "8 %S" (try (list (set-window-point w2 (1+ most-positive-fixnum)) (window-point w2))))
    (message "9 %S" (try (list (set-window-point w2 -5) (window-point w2))))
    (with-current-buffer b (widen))
    (message "10 %S" (try (list (set-window-start w2 m) (window-start w2) (set-window-start w2 3) (window-start w2))))
    (with-current-buffer b (narrow-to-region 10 50))
    (message "11 %S" (try (list (set-window-start w2 m) (window-start w2))))
    (message "12 %S" (try (list (set-window-point w2 m) (window-point w2))))
    ;; selected window, other buffer current
    (select-window w2)
    (message "13 %S" (try (with-current-buffer c (list (set-window-point nil m) (point) (window-point w2)))))
    (message "14 %S" (try (with-current-buffer c (list (set-window-point nil mc) (window-point w2)))))
    (message "15 %S" (try (with-current-buffer b (list (set-window-point nil mc) (window-point w2)))))
    )))"##,
        r##"(progn
(defvar log nil)
(let* ((a (get-buffer-create "A")) (b (get-buffer-create "B")) (c (get-buffer-create "C"))
       (w1 (selected-window)) (w2 (split-window w1)) (w3 (split-window w2)))
  (set-window-buffer w1 a) (set-window-buffer w2 b) (set-window-buffer w3 c)
  (with-current-buffer a (setq-local window-configuration-change-hook
     (list (lambda () (push (list 'a (buffer-name) (eq (selected-window) w1)) log) (delete-window w3) (garbage-collect)))))
  (with-current-buffer b (setq-local window-configuration-change-hook
     (list (lambda () (push (list 'b (buffer-name)) log)))))
  (with-current-buffer c (setq-local window-configuration-change-hook
     (list (lambda () (push (list 'c (buffer-name) (window-live-p (selected-window))) log)))))
  (setq-default window-configuration-change-hook (list (lambda () (push (list 'g (buffer-name)) log))))
  (message "r %S" (condition-case e (run-window-configuration-change-hook) (error e)))
  (message "%S" (reverse log))))"##,
        r##"(progn
(defmacro try (f) `(condition-case e ,f (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (message "8 %S" (try (with-temp-buffer (insert (propertize "x" 'face 'bold)) (list (get-text-property 1 (p 'face)) (get-char-property 1 (p 'face)) (text-property-any 1 2 (p 'face) 'bold) (next-single-property-change 1 (p 'face)) (next-single-char-property-change 1 (p 'face))))))
  (message "19 %S" (try (with-temp-buffer (insert "abc") (narrow-to-region 2 3) (internal--labeled-narrow-to-region 2 3 'L) (internal--labeled-widen (p 'L)) (widen) (list (point-min) (point-max)))))
  (message "22 %S" (try (with-temp-buffer (insert "x") (overlay-get (let ((o (make-overlay 1 1))) (overlay-put o 'q 9) o) (p 'q)))))
  (message "24 %S" (try (frame-parameter nil (p 'name))))
  (message "24b %S" (try (frame-parameter nil (p 'nonexistent-param))))
  (message "31 %S" (try (network-lookup-address-info "127.0.0.1" (p 'ipv4) (p 'numeric))))
  (message "32 %S" (try (network-lookup-address-info "127.0.0.1" nil (p 'numeric))))
  (message "33 %S" (try (length (network-interface-list nil (p 'ipv4)))))
  (message "34 %S" (try (let ((proc (make-network-process (p :name) "e" (p :server) t :family (p 'ipv4) :service 0 :host "127.0.0.1" :noquery t))) (prog1 (list (process-name proc) (process-contact proc :family)) (delete-process proc))))))
(message "35 %S" (try (let ((proc (make-network-process :name "a" :name "b" :server t :service 0 :host "127.0.0.1" :noquery t))) (prog1 (process-name proc) (delete-process proc)))))
(message "36 %S" (try (with-temp-buffer (setq buffer-file-name "/tmp/xyz-q") (list (eq (get-file-buffer "/tmp/xyz-q") (current-buffer)) (get-file-buffer 5)))))
(message "37 %S" (try (get-truename-buffer 5))))"##,
        r##"(progn
(defmacro try (f) `(condition-case e ,f (error (list 'ERR e))))
(let ((b (get-buffer-create "rb")))
  (with-current-buffer b (setq buffer-file-name (string-to-unibyte "/tmp/x\377")))
  (message "1 %S" (try (list (get-file-buffer (string-to-unibyte "/tmp/x\377")) (get-file-buffer (string-to-multibyte "/tmp/x\377")) (get-file-buffer "/tmp/xÿ"))))
  (with-current-buffer b (setq buffer-file-name "/tmp/xÿ"))
  (message "2 %S" (try (list (get-file-buffer (string-to-unibyte "/tmp/x\377")) (get-file-buffer (string-to-multibyte "/tmp/x\377")) (get-file-buffer "/tmp/xÿ"))))))"##,
        r##"(progn
(defun ws-push (&rest xs) (prin1 xs) (terpri))
(defmacro ws-try (tag form) `(ws-push ,tag (condition-case e (progn ,form 'ok) (error (list 'ERR (car e) (if (windowp (cadr e)) 'W (cadr e)))))))
(defvar ws-objs nil)
(defun ws-setup (n)
  (ws-try (list n 'sel) (select-window (frame-first-window)))
  (ws-try (list n 'dow) (delete-other-windows))
  (ws-try (list n 'stb) (switch-to-buffer (get-buffer-create "wsA")))
  (erase-buffer) (insert "line one\nline two\nline three\n") (goto-char 5)
  (ws-try (list n 'split)
          (let* ((sel (selected-window))
                 (right (split-window sel nil 'right))
                 (below (split-window right nil 'below))
                 (dead (split-window below nil 'below)))
            (set-window-buffer below (get-buffer-create "wsB"))
            (delete-window dead)
            (setq ws-objs (list (cons 'selected sel) (cons 'right right) (cons 'below below) (cons 'dead dead))))))
(ws-setup 0)
(ws-push 'swp (condition-case e (set-window-point (cdr (assq 'below ws-objs)) nil) (error e)))
(ws-setup 1)
(ws-setup 2)
(ignore-errors (select-window (frame-first-window)))
(ignore-errors (delete-other-windows))
(ws-push 'dead-selected (window-live-p (selected-window)) (buffer-name))
(ws-try 'cc (current-column))
(ws-try 'cc2 (progn (insert "\t\tx") (current-column)))
(ws-try 'mtc (move-to-column 3))
(ws-try 'gbw (get-buffer-window))
(kill-emacs 0))"##,
        r##"(progn
(dolist (m (list #xD800 #x3FFF80 #x110000))
  (with-temp-buffer (internal-describe-syntax-value (cons 4 m)) (message "%x %S" m (buffer-string))))
(with-temp-buffer (internal-describe-syntax-value (cons 4 ?\))) (set-buffer-multibyte nil) (message "%S" (buffer-string))))"##,
        r##"(progn
(network-lookup-address-info "a\0b" nil (quote numeric)))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn symbols_with_position_compare_as_eq_where_gnu_compares() {
    // lisp.h's EQ while `symbols-with-pos-enabled' is set, a symbol with
    // position standing for its symbol, in the comparisons C makes: text
    // property writes and removals, stickiness lists, face merging and
    // interval merging, overlay plists and `evaporate', frame and window
    // parameter alists, keymaps, features, catch tags, faces, font keys,
    // invisibility specs and lexical environments; setq's XSYMBOL, its
    // value evaluated before CHECK_SYMBOL; and code_convert_string's fast
    // path storing the coding system as given in `last-coding-system-used'.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert "abcdef")
    (put-text-property 2 4 'face 'bold)
    (message "1 %S" (try (put-text-property 3 5 (p 'face) 'italic) (buffer-string)))
    (message "2 %S" (try (add-face-text-property 1 3 'underline nil) (get-text-property 2 'face)))
    (message "3 %S" (try (add-face-text-property 1 3 (p 'x) t) (get-text-property 2 'face)))
    (message "4 %S" (try (text-property-not-all 1 7 (p 'face) nil)))
    (message "5 %S" (try (next-single-property-change 1 (p 'face))))
    (message "6 %S" (try (put-text-property 1 2 'rear-nonsticky (list (p 'k))) (put-text-property 1 2 'k 1) (goto-char 2) (insert-and-inherit "Z") (get-text-property 2 'k)))
    (message "7 %S" (try (put-text-property 3 4 'front-sticky (list (p 'm))) (put-text-property 3 4 'm 2) (goto-char 3) (insert-and-inherit "Y") (get-text-property 3 'm)))
    (message "8 %S" (try (remove-list-of-text-properties 1 (point-max) (list (p 'k) (p 'm))) (text-properties-at 2)))
    (message "9 %S" (try (let ((s (concat (propertize "a" (p 'q) 1) (propertize "b" 'q 1)))) (list (next-single-property-change 0 'q s) (equal-including-properties s (propertize "ab" 'q 1))))))
    (message "10 %S" (try (let ((s (propertize "xy" 'face 'bold))) (add-face-text-property 0 2 'italic t s) (get-text-property 0 'face s))))
    (message "11 %S" (try (let ((o (make-overlay 1 1))) (overlay-put o (p 'evaporate) t) (overlay-buffer o))))
    (message "12 %S" (try (let ((o (make-overlay 1 3))) (overlay-put o 'z 1) (overlay-put o (p 'z) 2) (overlay-properties o))))
    (message "13 %S" (try (modify-frame-parameters nil (list (cons (p 'zz1) 7))) (frame-parameter nil 'zz1)))
    (message "14 %S" (try (set-frame-parameter nil (p 'zz2) 8) (set-frame-parameter nil 'zz2 9) (let ((n 0)) (dolist (c (frame-parameters) n) (when (eq (car-safe c) 'zz2) (setq n (1+ n)))))))
    (message "15 %S" (try (set-window-parameter nil (p 'wq) 3) (list (window-parameter nil 'wq) (window-parameter nil (p 'wq)))))
    (message "16 %S" (try (let ((s (propertize "ab" 'composition nil))) (put-text-property 0 1 (p 'composition) '(1 . 2) s) (text-properties-at 0 s))))
    (message "17 %S" (try (let ((s "a")) (list (encode-coding-string s (p 'utf-8)) last-coding-system-used (decode-coding-string s (p 'latin-1)) last-coding-system-used))))
    (message "18 %S" (try (encode-coding-string "a\n" (p 'utf-8-dos)) last-coding-system-used))
    (message "19 %S" (try (with-temp-buffer (encode-coding-string "a" (p 'utf-8) nil (current-buffer)) last-coding-system-used)))
    (message "20 %S" (try (let ((cs (make-symbol "myalias"))) (define-coding-system-alias cs 'utf-8) (encode-coding-string "a" cs) (eq last-coding-system-used cs))))
    )))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(put 'mycat 'zap 'from-cat)
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert (propertize "abc" 'category 'mycat 'face 'bold) "def")
    (let ((o (make-overlay 2 5)))
      (overlay-put o 'ov 'ovval) (overlay-put o 'category 'mycat)
      (message "1 %S" (try (get-text-property 1 (p 'zap))))
      (message "2 %S" (try (let ((char-property-alias-alist '((alias face)))) (get-text-property 1 (p 'alias)))))
      (message "3 %S" (try (let ((default-text-properties '(dtp 7))) (get-text-property 5 (p 'dtp)))))
      (message "4 %S" (try (get-char-property 3 (p 'ov))))
      (message "5 %S" (try (overlay-get o (p 'zap))))
      (message "6 %S" (try (get-char-property-and-overlay 3 (p 'ov))))
      (message "7 %S" (try (text-property-any 1 7 (p 'face) 'bold)))
      (message "8 %S" (try (text-property-not-all 1 7 (p 'face) 'bold)))
      (message "9 %S" (try (next-single-property-change 1 (p 'face))))
      (message "10 %S" (try (previous-single-property-change 7 (p 'face))))
      (message "11 %S" (try (next-single-char-property-change 1 (p 'ov))))
      (message "12 %S" (try (previous-single-char-property-change 7 (p 'ov))))
      (message "13 %S" (try (get-pos-property 3 (p 'ov))))
      (message "14 %S" (try (get-pos-property 2 (p 'face))))
      (message "15 %S" (try (let ((s (concat (propertize "x" 'face 'b) "y"))) (put-text-property 0 1 (p 'face) 'i s) (text-properties-at 0 s))))
      (message "16 %S" (try (let ((s (concat (propertize "x" 'face 'b) "y"))) (remove-text-properties 0 1 (list (p 'face) nil) s) (text-properties-at 0 s))))
      (message "17 %S" (try (let ((s (concat (propertize "x" 'face 'b) "y"))) (remove-list-of-text-properties 0 1 (list (p 'face)) s) (text-properties-at 0 s))))
      (message "18 %S" (try (let ((s (concat (propertize "x" 'face 'b) "y"))) (add-text-properties 0 1 (list (p 'face) 'q) s) (text-properties-at 0 s))))
      (message "19 %S" (try (let ((s (propertize "x" 'face 'b))) (get-text-property 0 (p 'face) s))))
      (message "20 %S" (try (let ((s (propertize "xy" 'face 'b))) (next-single-property-change 0 (p 'face) s))))
      (message "21 %S" (try (let ((s (propertize "x" 'face 'b))) (text-property-any 0 1 (p 'face) 'b s))))
      (message "22 %S" (try (overlay-properties o)))
      (message "23 %S" (try (overlays-in 1 7)))
      (message "24 %S" (try (let ((inhibit-read-only (list (p 'ro)))) (put-text-property 4 5 'read-only 'ro) (goto-char 5) (insert "Z") (buffer-string))))
      (message "25 %S" (try (let ((inhibit-read-only (list 'ro))) (put-text-property 4 5 'read-only (p 'ro)) (goto-char 5) (delete-char 1) (buffer-string))))
      (message "26 %S" (try (get-char-property 3 (p 'zap))))
      (message "27 %S" (try (plist-get (text-properties-at 1) (p 'face))))
      (message "28 %S" (try (next-char-property-change 1)))
      ))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert "abcdef")
    (let ((o (make-overlay 2 5)))
      (overlay-put o 'ov 'ovval)
      (message "1 %S" (try (overlay-put o (p 'ov) 'new) (overlay-properties o)))
      (message "2 %S" (try (modify-frame-parameters nil (list (cons (p 'zzparm) 1))) (frame-parameter nil 'zzparm)))
      (message "3 %S" (try (frame-parameter nil (p 'zzparm))))
      (message "4 %S" (try (frame-parameter nil (p 'height))))
      (message "5 %S" (try (frame-parameter nil (p 'buffer-list))))
      (message "6 %S" (try (frame-parameter nil (p 'minibuffer))))
      (message "7 %S" (try (frame-parameter nil 3)))
      (message "8 %S" (try (frame-parameter nil nil)))
      (message "9 %S" (try (frame-parameter nil (p 'menu-bar-lines))))
      (message "10 %S" (try (frame-parameter nil (p 'foreground-color))))
      (message "11 %S" (try (frame-parameter nil (p 'background-mode))))
      (message "12 %S" (try (frame-parameter nil (p 'font))))
      (message "13 %S" (try (frame-parameter nil (p 'cursor-color))))
      (message "14 %S" (try (frame-parameter nil (p 'window-system))))
      (message "15 %S" (try (frame-parameter nil (p 'title))))
      (message "16 %S" (try (frame-parameter nil (p 'tty-type))))
      (message "17 %S" (try (frame-parameter nil (p 'display-type))))
      )))
(message "n1 %S" (try (frame-parameter nil (p 'name))))
(message "n2 %S" (try (frame-parameter nil (p 'height)))))"##,
        r##"(progn
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert "abc")
    (let ((o (make-overlay 2 2)))
      (overlay-put o (p 'evaporate) t)
      (message "1 %S %S" (overlay-buffer o) (overlay-properties o)))
    (let ((o (make-overlay 1 2)))
      (overlay-put o 'k 1)
      (overlay-put o (p 'k) 2)
      (message "2 %S %S" (overlay-get o 'k) (overlay-properties o))))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (modify-frame-parameters nil (list (cons (p 'zzparm) 1)))
  (message "1 %S" (try (frame-parameter nil 'zzparm)))
  (message "2 %S" (try (frame-parameter nil (p 'zzparm))))
  (message "3 %S" (try (cdr (assq 'zzparm (frame-parameters)))))
  (message "4 %S" (try (seq-find (lambda (c) (eq (car c) 'zzparm)) (frame-parameters))))
  (modify-frame-parameters nil (list (cons 'yyparm 2)))
  (message "5 %S" (try (frame-parameter nil (p 'yyparm))))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (set-window-parameter nil (p 'wq) 1)
  (message "1 %S" (try (list (window-parameter nil 'wq) (window-parameter nil (p 'wq)))))
  (set-window-parameter nil 'wq 2)
  (message "2 %S" (try (window-parameters)))
  (set-frame-parameter nil (p 'fz) 1)
  (set-frame-parameter nil 'fz 2)
  (message "3 %S" (try (seq-filter (lambda (c) (eq (car c) 'fz)) (frame-parameters))))
  (message "4 %S" (try (let ((s (propertize "ab" 'face 'bold))) (set-text-properties 0 1 (list (p 'face) 'x) s) (list (get-text-property 0 'face s) (next-single-property-change 0 'face s)))))
  (message "5 %S" (try (let ((s (concat (propertize "a" (p 'face) 'x) (propertize "b" 'face 'x)))) (list (next-single-property-change 0 'face s) (next-property-change 0 s) s))))
  ))"##,
        r##"(progn
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (encode-coding-string "a" (p 'latin-1))
  (message "1 %S" last-coding-system-used)
  (decode-coding-string "a" (p 'utf-8))
  (message "2 %S" last-coding-system-used)
  (decode-coding-string "\351" (p 'latin-1))
  (message "3 %S" last-coding-system-used))
(let ((cs (make-symbol "utf-8")))
  (define-coding-system-alias cs 'utf-8)
  (decode-coding-string "a" cs)
  (message "4 %S %S" last-coding-system-used (eq last-coding-system-used cs))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(provide 'zzfeat)
(let ((symbols-with-pos-enabled t))
  (message "1 %S" (try (keymapp (list (p 'keymap)))))
  (message "2 %S" (try (let ((m (list (p 'keymap)))) (define-key m "a" 'forward-char) (lookup-key m "a"))))
  (message "3 %S" (try (memql (p 'x) '(a x b))))
  (message "4 %S" (try (featurep (p 'zzfeat))))
  (message "5 %S" (try (char-table-subtype (make-char-table (p 'syntax-table)))))
  (message "6 %S" (try (let ((ct (make-char-table (p 'syntax-table)))) (syntax-table-p ct))))
  (message "7 %S" (try (catch 'tg (throw (p 'tg) 5))))
  (message "8 %S" (try (catch (p 'tg) (throw 'tg 6))))
  (message "9 %S" (try (eql (p 'a) 'a)))
  (message "10 %S" (try (font-get (font-spec :family "x" (p :weight) 'bold) :weight)))
  (message "11 %S" (try (let ((f (font-spec :family "x"))) (font-put f (p :size) 12) (font-get f :size))))
  (message "12 %S" (try (with-temp-buffer (insert "abc") (put-text-property 1 2 'invisible 'zz) (setq buffer-invisibility-spec (list (p 'zz))) (invisible-p 1))))
  (message "13 %S" (try (let ((lx 1)) (ignore lx) (eval `(let ((,(p 'lv) 2)) lv) t))))
  (message "14 %S" (try (eval `(let ((lv 3)) ,(p 'lv)) t)))
  (message "15 %S" (try (face-attribute (p 'default) :inverse-video)))
  (message "16 %S" (try (assq (p 'a) '((a . 1)))))
  (message "17 %S" (try (plist-get (list (p 'k) 1) 'k)))
  (message "18 %S" (try (with-temp-buffer (insert "a\tb") (setq-local tab-width (p 8)))))
  (message "19 %S" (try (with-temp-buffer (insert "xyz") (put-text-property 1 3 (p 'field) 'f) (field-beginning 2))))
  (message "20 %S" (try (let ((m (make-sparse-keymap))) (define-key m [remap kill-line] 'ignore) (key-binding [remap kill-line] nil nil) (lookup-key m (vector (p 'remap) 'kill-line)))))
  )
(with-temp-buffer
  (switch-to-buffer (current-buffer))
  (dotimes (i 60) (insert (format "line\t%d\n" i)))
  (goto-char (point-min)) (forward-line 10) (forward-char 6)
  (let ((scroll-preserve-screen-position t)) (message "21 %S" (try (scroll-up 3) (list (line-number-at-pos) (current-column)))))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(defvar zzv 0)
(message "1 %S" (try (eval '(setq 3 (progn (message "evaluated 1") 1)) t)))
(message "2 %S" (try (eval '(setq zzv 5 "str" (progn (message "evaluated 2") 1)) t) zzv))
(message "3 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(setq ,(p 'zzv) 7) t) zzv)))
(message "4 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((lx 1)) (setq ,(p 'lx) 9) lx) t))))
(message "5 %S" (try (eval `(setq ,(p 'zzv) 8) t) zzv))
(message "6 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(setq ,(p nil) 1) t))))
(message "7 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(setq ,(p t) 1) t)))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn the_review_of_round_331_is_answered_as_gnu_answers() {
    // The probes of round 331's review, each in its own session: keymaps
    // reached through a symbol with position, setq and set of keywords
    // with EQ values and the object `setting-constant' names, face and
    // font keys, category values and symbol plists by EQ, defvar's
    // declaration as given, overlays evaporating after a deletion through
    // their category, lexical scopes, and the flag across buffer-local
    // values, makunbound, unwinding and threads.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(defvar zmap (make-sparse-keymap))
(fset 'zmap zmap)
(define-key zmap "a" 'forward-char)
(defun zfn () (interactive) 1)
(let ((symbols-with-pos-enabled t))
  (message "1 %S" (try (keymapp (p 'zmap))))
  (message "2 %S" (try (indirect-function (p 'zfn))))
  (message "3 %S" (try (lookup-key (p 'zmap) "a")))
  (message "4 %S" (try (let ((m (make-sparse-keymap))) (define-key m "b" (p 'zmap)) (lookup-key m "ba"))))
  (message "5 %S" (try (let ((m (make-sparse-keymap))) (set-keymap-parent m (p 'zmap)) (lookup-key m "a"))))
  (message "6 %S" (try (with-temp-buffer (use-local-map (p 'zmap)) (key-binding "a"))))
  (message "7 %S" (try (commandp (p 'zfn))))
  (message "8 %S" (try (functionp (p 'zfn))))
  (message "9 %S" (try (fboundp (p 'zfn))))
  (message "10 %S" (try (funcall (p 'zfn))))
  (message "11 %S" (try (apply (p 'zfn) nil)))
  (message "12 %S" (try (mapcar (p 'car) '((1) (2)))))
  (message "13 %S" (try (where-is-internal (p 'forward-char) zmap)))
  (message "14 %S" (try (keymap-parent (let ((m (make-sparse-keymap))) (set-keymap-parent m zmap) m))))
  (message "15 %S" (try (map-keymap (lambda (k v) (message "  mk %S %S" k v)) (p 'zmap))))
  (message "16 %S" (try (copy-keymap (p 'zmap))))
  (message "17 %S" (try (funcall (p 'zundefined))))
  (message "18 %S" (try (symbol-function (p 'zfn))))
  ))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (message "1 %S" (try (set :kw (p :kw))))
  (message "2 %S" (try (set (p :kw) (p :kw))))
  (message "3 %S" (try (set (p :kw) 5)))
  (message "4 %S" (try (eval `(setq ,(p :kw) ,(p :kw)) t)))
  (message "5 %S" (try (eval `(setq ,(p :kw) (quote ,(p :kw))) t)))
  (message "6 %S" (try (set-default (p :kw) 5)))
  (message "7 %S" (try (set-default :kw (p :kw))))
  (message "8 %S" (try (eval `(setq ,(p 'nil) 1) t)))
  (message "9 %S" (try (eval `(let ((,(p 'nil) 1)) 1) t)))
  (message "10 %S" (try (eval `(defvar ,(p 'zzdv) 1) t)))
  (message "11 %S" (try (makunbound (p :kw))))
  ))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(let ((symbols-with-pos-enabled t))
  (message "1 %S" (try (face-attribute-relative-p (p :height) 1.5)))
  (message "2 %S" (try (merge-face-attribute (p :height) 1.5 100)))
  (message "3 %S" (try (face-attribute-relative-p :weight (p 'unspecified))))
  (message "4 %S" (try (merge-face-attribute :weight (p 'unspecified) 'bold)))
  (message "5 %S" (try (let ((tool-bar-style (p 'text))) (tool-bar-get-system-style))))
  (message "6 %S" (try (progn (set-face-attribute 'default nil (p :height) 120) (face-attribute 'default :height))))
  (message "7 %S" (try (face-attribute 'default (p :foreground))))
  (message "8 %S" (try (internal-lisp-face-p (p 'default))))
  (message "9 %S" (try (facep (p 'bold))))
  (message "10 %S" (try (face-font (p 'default))))
  (message "11 %S" (try (with-temp-buffer (insert "ab") (put-text-property 1 2 'face (list (p :weight) 'bold)) (get-text-property 1 'face))))
  (message "12 %S" (try (format "%S" (font-spec (p :weight) 'bold))))
  (message "13 %S" (try (font-get (font-spec :weight 'bold) (p :weight))))
  (message "14 %S" (try (font-spec (p :size) 10 :size 12)))
  ))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(put 'zcat 'zprop 42)
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert "abcd")
    (put-text-property 1 3 'category (p 'zcat))
    (message "1 %S" (try (get-text-property 1 'zprop)))
    (put-text-property 1 3 (p 'category) 'zcat)
    (message "2 %S" (try (get-text-property 1 'zprop)))
    (let ((o (make-overlay 1 3)))
      (overlay-put o 'category (p 'zcat))
      (message "3 %S" (try (overlay-get o 'zprop))))
    (let ((o (make-overlay 1 3)))
      (overlay-put o (p 'category) 'zcat)
      (message "4 %S" (try (overlay-get o 'zprop))))
    (message "5 %S" (try (get (p 'zcat) 'zprop)))
    (message "6 %S" (try (progn (put (p 'zcat) (p 'zp2) 1) (list (get 'zcat 'zp2) (symbol-plist 'zcat)))))
    (message "7 %S" (try (plist-put (list 'a 1) (p 'a) 2)))
    (message "8 %S" (try (plist-member (list 'a 1) (p 'a))))
    (message "9 %S" (try (let ((h (make-hash-table :test 'eq))) (puthash 'k 1 h) (gethash (p 'k) h))))
    (message "10 %S" (try (rassq (p 'v) '((1 . v)))))
    (message "11 %S" (try (delq (p 'a) (list 'a 'b 'a))))
    (message "12 %S" (try (remq (p 'a) (list 'a 'b 'a))))
    (message "13 %S" (try (alist-get (p 'a) '((a . 1)))))
    )))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(put 'zcat 'zprop 42)
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert "abcd")
    (put-text-property 1 3 (p 'category) 'zcat)
    (message "1 %S" (try (list (text-properties-at 1) (get-text-property 1 'zprop) (get-char-property 1 'zprop) (get-text-property 1 'category)))))
  (with-temp-buffer
    (insert "abcd")
    (put-text-property 1 3 'category 'zcat)
    (message "2 %S" (try (list (text-properties-at 1) (get-text-property 1 'zprop)))))
  (message "3 %S" (try (get-text-property 0 'zprop (propertize "ab" (p 'category) 'zcat))))
  (message "4 %S" (try (get-text-property 0 'zprop (propertize "ab" 'category 'zcat)))))
(with-temp-buffer
    (insert "abcd")
    (put-text-property 1 3 'category 'zcat)
    (message "5 %S" (try (list (text-properties-at 1) (get-text-property 1 'zprop))))))"##,
        r##"(progn
(defun p (s) (position-symbol s 3))
(put 'zcat 'zprop 42)
(let ((symbols-with-pos-enabled t))
  (with-temp-buffer
    (insert "abcd")
    (put-text-property 1 3 'category (p 'zcat))
    (message "1 %S" (list (text-properties-at 1) (get-text-property 1 'zprop)))
    (put-text-property 1 3 (p 'category) 'zcat)
    (message "2 %S" (list (text-properties-at 1) (get-text-property 1 'zprop)))
    (put-text-property 1 3 'category 'zcat)
    (message "3 %S" (list (text-properties-at 1) (get-text-property 1 'zprop))))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(message "1 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((zx 1)) (defvar ,(p 'zx)) (let ((symbols-with-pos-enabled nil)) (let ((zx 2)) (list zx (boundp 'zx))))) t))))
(message "2 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((zy 1)) (defvar ,(p 'zy)) (let ((zy 2)) (list zy (boundp 'zy)))) t))))
(message "3 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((zw 1)) (defvar ,(p 'zw)) (lambda () zw)) t))))
(message "4 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((,(p 'zv) 1)) (lambda () zv)) t))))
(message "5 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(function (lambda (,(p 'a1)) a1)) t))))
(message "6 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((,(p 'zu) 1)) (let ((symbols-with-pos-enabled nil)) zu)) t)))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(with-temp-buffer
  (insert "abcdef")
  (put 'zcat 'evaporate t)
  (let ((o (make-overlay 2 4)))
    (overlay-put o 'category 'zcat)
    (delete-region 2 4)
    (message "1 cat %S" (overlay-buffer o))))
(let ((symbols-with-pos-enabled t))
 (with-temp-buffer
  (insert "abcdef")
  (let ((o (make-overlay 2 4)))
    (overlay-put o (p 'evaporate) t)
    (delete-region 2 4)
    (message "2 swp %S" (overlay-buffer o)))
  (let ((o (make-overlay 2 4)))
    (overlay-put o (p 'evaporate) t)
    (move-overlay o 3 3)
    (message "3 swp-move %S" (overlay-buffer o)))
  (let ((o (make-overlay 1 3)))
    (overlay-put o (p 'face) 'bold)
    (message "4 %S" (list (overlay-get o 'face) (get-char-property 1 'face) (get-pos-property 1 'face))))
  (let ((o (make-overlay 1 3)))
    (overlay-put o (p 'priority) 5)
    (overlay-put o 'pz 1)
    (message "5 %S" (try (mapcar (lambda (x) (overlay-get x 'priority)) (overlays-at 1 t)))))
  (put-text-property 1 3 (p 'invisible) t)
  (message "6 %S" (list (invisible-p 1) (get-text-property 1 'invisible) (text-properties-at 1)))
  (put-text-property 1 3 'invisible nil)
  (message "7 %S" (text-properties-at 1))
  (add-text-properties 1 3 (list 'kk 1))
  (add-text-properties 1 3 (list (p 'kk) 2))
  (message "8 %S" (text-properties-at 1))
  (set-text-properties 1 3 (list (p 'q1) 1 'q1 2))
  (message "9 %S" (list (get-text-property 1 'q1) (text-properties-at 1)))
  (remove-text-properties 1 3 (list (p 'q1) nil))
  (message "10 %S" (text-properties-at 1))
  )))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defun p (s) (position-symbol s 3))
(defvar zf1 (let ((symbols-with-pos-enabled t)) (eval `(let ((,(p 'lv) 2)) (lambda () lv)) t)))
(message "1 %S" zf1)
(message "2 %S" (try (funcall zf1)))
(message "3 %S" (let ((symbols-with-pos-enabled t)) (try (funcall zf1))))
(defvar zf2 (eval `(let ((lv 5)) (lambda () ,(p 'lv))) t))
(message "4 %S" (try (funcall zf2)))
(message "5 %S" (let ((symbols-with-pos-enabled t)) (try (funcall zf2))))
(defvar zf3 (let ((symbols-with-pos-enabled t)) (eval `(let ((,(p 'lv) 2)) (lambda () (setq lv 9) lv)) t)))
(message "6 %S" (try (funcall zf3)))
(message "7 %S" zf3)
(message "8 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((,(p 'lv) 2) (lv 3)) lv) t))))
(message "9 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let* ((lv 2) (,(p 'lv) 4)) lv) t))))
(message "10 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(funcall (lambda (,(p 'av)) av) 7) t))))
(message "11 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(funcall (lambda (av) ,(p 'av)) 7) t))))
(message "12 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(let ((x 1)) (defvar ,(p 'x)) (let ((x 2)) (list x (symbol-value 'x)))) t))))
(message "13 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(condition-case ,(p 'err) (error "boo") (error err)) t))))
(message "14 %S" (let ((symbols-with-pos-enabled t)) (try (eval `(condition-case ,(p 'err) (error "boo") (error (lambda () err))) t)))))"##,
        r##"(progn
(defmacro try (&rest f) `(condition-case e (progn ,@f) (error (list 'ERR e))))
(defvar zs (position-symbol 'foo 3))
(message "0 %S" (list (eq zs 'foo) (local-variable-if-set-p 'symbols-with-pos-enabled) (special-variable-p 'symbols-with-pos-enabled)))
(with-temp-buffer
  (setq-local symbols-with-pos-enabled t)
  (message "1 %S" (list (eq zs 'foo) (memq zs '(foo)) (assq zs '((foo . 1))) (get-text-property 0 'foo (propertize "a" zs 1))))
  (let ((b (current-buffer)))
    (with-temp-buffer
      (message "2 %S" (list symbols-with-pos-enabled (eq zs 'foo) (get-text-property 0 'foo (propertize "a" zs 1)))))
    (message "3 %S" (list symbols-with-pos-enabled (eq zs 'foo)))))
(message "4 %S" (list symbols-with-pos-enabled (eq zs 'foo)))
(setq symbols-with-pos-enabled t)
(makunbound 'symbols-with-pos-enabled)
(message "5 %S" (list (boundp 'symbols-with-pos-enabled) (eq zs 'foo) (memq zs '(foo)) (get-text-property 0 'foo (propertize "a" zs 1))
   (with-temp-buffer (insert "ab") (put-text-property 1 2 zs 1) (get-text-property 1 'foo))))
(setq symbols-with-pos-enabled nil)
(message "6 %S" (list (eq zs 'foo)))
(let ((symbols-with-pos-enabled t))
  (message "7 %S" (list (eq zs 'foo) (catch 'a (let ((symbols-with-pos-enabled nil)) (throw 'a (eq zs 'foo)))) (eq zs 'foo)))
  (message "8 %S" (try (let ((symbols-with-pos-enabled nil)) (error "x")) ))
  (message "9 %S" (eq zs 'foo)))
(message "10 %S" (eq zs 'foo)))"##,
        r##"(progn
(defvar zs (position-symbol 'foo 3))
(defvar zr nil)
(let ((symbols-with-pos-enabled t))
  (let ((th (make-thread (lambda () (setq zr (list symbols-with-pos-enabled (eq zs 'foo) (get-text-property 0 'foo (propertize "a" zs 1))))))))
    (thread-join th)
    (message "1 %S %S" zr (list symbols-with-pos-enabled (eq zs 'foo)))))
(let ((th (make-thread (lambda () (let ((symbols-with-pos-enabled t)) (thread-yield) (setq zr (list (eq zs 'foo) (memq zs '(foo)))))))))
  (thread-yield)
  (message "2 %S" (list symbols-with-pos-enabled (eq zs 'foo) (memq zs '(foo)) (get-text-property 0 'foo (propertize "a" zs 1))))
  (thread-join th)
  (message "3 %S" zr)))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn argument_types_are_checked_and_answered_as_gnu_does() {
    // A sweep of every subr with ordinary values of each type in each
    // argument found these: abs, max, min and the one-argument logical
    // operations return their argument itself (data.c and floatfns.c),
    // compose-string-internal takes nil ends (validate_subarray),
    // list_length names a dotted list's tail, signal_error splices a
    // proper-list datum (font-shape-gstring, md5, secure-hash,
    // internal-set-font-selection-order), goto-char refuses a bignum,
    // indirect-function reads t's function cell, posn-at-x-y is
    // CHECK_FIXNAT's, and window margins and new pixel sizes are
    // check_integer_range's.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r##"(progn
(dolist (f (list
  (lambda () (let ((x 1.5) (b (1+ most-positive-fixnum)) (n -2.5)) (list (eq (abs x) x) (eq (abs b) b) (eq (max b) b) (eq (min b) b) (eq (logand b) b) (eq (logior b) b) (eq (logxor b) b) (eq (abs n) n) (eq (max x) x) (eq (+ b) b) (eq (* b) b) (eq (- b) b))))
  (lambda () (let ((s (copy-sequence "abc"))) (list (compose-string-internal s nil nil) (get-text-property 0 'composition s) (condition-case e (compose-string-internal s 1 0) (error e)))))
  (lambda () (list (condition-case e (composition-sort-rules '(1 . 2)) (error e)) (condition-case e (composition-sort-rules '(1 2)) (error e)) (composition-sort-rules '(x)) (condition-case e (composition-sort-rules 5) (error e))))
  (lambda () (list (condition-case e (font-shape-gstring '(1 2) nil) (error e)) (condition-case e (md5 '(1 2)) (error e)) (condition-case e (secure-hash 'md5 '(1 2)) (error e)) (condition-case e (md5 '(1 . 2)) (error e))))
  (lambda () (with-temp-buffer (insert "abc") (list (condition-case e (goto-char (1+ most-positive-fixnum)) (error e)) (condition-case e (goto-char 1.5) (error e)) (point))))
  (lambda () (list (indirect-function t) (indirect-function nil) (indirect-function 'car) (indirect-function 5) (indirect-function "x")))
  (lambda () (list (condition-case e (internal-set-font-selection-order '(1 . 2)) (error e)) (condition-case e (internal-set-font-selection-order '(1 2)) (error e)) (condition-case e (internal-set-font-selection-order 5) (error e))))
  (lambda () (list (condition-case e (posn-at-x-y 0 nil) (error e)) (condition-case e (posn-at-x-y -1 nil) (error e)) (condition-case e (posn-at-x-y -2 0) (error e)) (condition-case e (posn-at-x-y nil 0) (error e))))
  (lambda () (list (condition-case e (set-window-margins nil (1+ most-positive-fixnum)) (error e)) (condition-case e (set-window-margins nil 0 (1+ most-positive-fixnum)) (error e)) (condition-case e (set-window-margins nil -1) (error e)) (condition-case e (set-window-margins nil 1.5) (error e))))
  (lambda () (list (condition-case e (set-window-new-pixel nil -1) (error e)) (condition-case e (set-window-new-pixel nil (1+ most-positive-fixnum)) (error e)) (condition-case e (set-window-new-pixel nil 1.5) (error e)) (condition-case e (set-window-new-pixel nil -5 t) (error e))))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"##,
        ],
    );
}

#[test]
fn dead_objects_reach_primitives_as_gnu_decodes_them() {
    // A killed buffer, a deleted window, a deleted process, a deleted
    // overlay and a marker pointing nowhere in each argument of the
    // primitives a sweep of every subr found answering otherwise: a killed
    // buffer's freed text is empty (buffer-hash, buffer-line-statistics,
    // object-intervals, current-bidi-paragraph-direction), a window
    // argument is decode_live_window'd (font-at, the bidi scan), each
    // argument is checked in GNU's order (posn-at-point's fix_position,
    // fringe-bitmaps-at-pos's window point, internal-complete-buffer's
    // flag, the default sentinel's Finsert), get-process returns only a
    // process itself, and make-hash-table signals with signal_error.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r##"(progn
(setq print-gensym nil print-circle nil print-length 20 print-level 4)
(defvar dd-deny-prefixes '("kill-emacs" "suspend" "recursive-edit" "top-level" "exit-" "abort-" "read" "sleep-" "sit-for" "accept-process" "sqlite" "module" "native-" "comp-" "dump" "pdumper" "unexec" "daemon" "x-" "w32" "ns-" "dbus" "gnutls" "debug" "prin" "terpri" "write-char" "external-debugging" "open-dribble" "open-termscript" "redirect-debugging" "send-string-to-terminal" "set-input-mode" "set-output-flow" "set-quit-char" "resume-tty" "suspend-tty" "delete-terminal" "delete-frame" "make-frame" "make-terminal-frame" "garbage-collect" "memory-" "malloc" "call-process" "make-process" "make-network" "make-serial" "make-pipe" "start-kbd-macro" "end-kbd-macro" "execute-kbd-macro" "call-last-kbd" "command-execute" "call-interactively" "execute-extended" "yes-or-no" "y-or-n" "play-sound" "ding" "beep" "unix-sync" "thread" "mutex" "condition-" "make-thread" "treesit" "invocation-" "list-system" "current-cpu" "get-internal-run" "current-time" "float-time" "time-" "random" "emacs-pid" "getenv" "setenv" "system-" "user-" "group-" "file-" "directory-" "delete-file" "rename-file" "copy-file" "make-directory" "delete-directory" "set-file" "add-name-to-file" "make-symbolic-link" "insert-file" "write-region" "find-file" "do-auto-save" "lock-" "unlock-" "inotify" "sxhash" "re--describe" "process-attributes" "num-processors" "network-" "current-idle" "recent-keys" "lossage" "discard-input" "input-pending" "track-mouse" "profiler" "Snarf" "init-image" "lookup-image" "load" "require" "autoload" "eval" "funcall" "apply" "throw" "signal" "mapatoms" "maphash" "map-" "mapc" "mapcar" "mapconcat" "mapcan" "fset" "defalias" "setplist" "makunbound" "fmakunbound" "set-default" "setq-default" "defvar" "defconst" "internal--define-uninitialized" "set-standard" "set-locale" "set-time-zone" "define-" "unintern" "obarray-clear" "set-keyboard-coding" "set-terminal-coding" "set-safe-terminal" "set-binary-mode" "kill-buffer" "kill-all-local" "set-buffer-multibyte" "set-window-configuration" "redisplay" "force-mode-line" "message" "minibuffer-message" "set-message" "display-warning" "run-hook" "run-mode-hooks" "byte-code" "make-byte-code" "make-closure" "internal-make-closure" "make-interpreted-closure" "frame-" "set-frame-" "select-frame" "handle-switch-frame" "make-char-table" "bury-buffer" "set-window-buffer" "switch-to" "pop-to" "set-buffer" "other-window" "delete-other-windows" "delete-window" "split-window" "select-window" "set-frame-selected-window" "set-minibuffer-window" "next-frame" "previous-frame" "process-send" "signal-process" "kill-process" "interrupt-process" "stop-process" "continue-process" "quit-process" "set-process" "store-kbd" "set-match-data" "store-match-data"))
(defun dd-denied (name) (seq-some (lambda (p) (string-prefix-p p name)) dd-deny-prefixes))
(defvar dd-dead nil)
(defun dd-make-dead ()
  (list (cons 'DEAD-BUFFER (let ((b (generate-new-buffer "dd"))) (kill-buffer b) b))
        (cons 'DEAD-WINDOW (let ((w (split-window))) (delete-window w) w))
        (cons 'DEAD-PROCESS (let ((p (make-pipe-process :name "dd" :noquery t))) (delete-process p) p))
        (cons 'DEAD-OVERLAY (with-temp-buffer (let ((o (make-overlay 1 1))) (delete-overlay o) o)))
        (cons 'DETACHED-MARKER (make-marker))))
(defun dd-walk (v depth)
  (let ((d (rassq v dd-dead)))
    (cond (d (car d))
          ((> depth 4) '...)
          ((consp v) (let ((out nil) (n 0))
                       (while (and (consp v) (< n 20)) (push (dd-walk (car v) (1+ depth)) out) (setq v (cdr v) n (1+ n)))
                       (let ((tail (if (consp v) '... (dd-walk v (1+ depth))))) (nconc (nreverse out) tail))))
          ((and (vectorp v) (< (length v) 20)) (apply #'vector (mapcar (lambda (x) (dd-walk x (1+ depth))) v)))
          (t v))))
(defun dd-show (v)
  (condition-case nil
      (let ((s (prin1-to-string (dd-walk v 0))))
        (if (string-match-p "#<\\|0x[0-9a-f]\\{6,\\}" s) (list 'opaque (type-of v)) s))
    (error 'unprintable)))
(setq dd-dead (dd-make-dead))
(let ((subrs '(bidi-find-overridden-directionality buffer-hash buffer-line-statistics current-bidi-paragraph-direction font-at fringe-bitmaps-at-pos get-process internal-complete-buffer internal-default-process-sentinel make-hash-table object-intervals posn-at-point)))
  (dolist (f subrs)
    (when (fboundp f)
      (let* ((arity (func-arity f)) (min (car arity)) (max (if (numberp (cdr arity)) (cdr arity) 3))
             (npos (min 3 max)))
        (dotimes (pos npos)
          (dolist (dead dd-dead)
            (let ((args (make-list (max min (1+ pos)) nil)))
              (setcar (nthcdr pos args) (cdr dead))
              (message "%s" (format "%s %d %s => %s" f pos (car dead)
                                    (dd-show (condition-case e (with-temp-buffer (apply f args)) (error (list 'ERR e))))))
              (ignore-errors (delete-other-windows))))))))))"##,
        ],
    );
}

#[test]
fn window_kinds_and_links_are_read_from_the_window_record() {
    // window.c tells a window's kind from w->contents and its flags, so
    // no symbol names a kind; Fwindow_parent and its siblings read the
    // link of decode_valid_window, and Fwindow_top_child and
    // Fwindow_left_child the first child of a combination of their
    // direction.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(dolist (f (list
  (lambda () (let ((w (split-window))) (list (mapcar (lambda (n) (and (intern-soft n) t)) '("internal-vertical" "internal-horizontal" "deleted" "leaf")) (windowp w) (window-valid-p w) (window-live-p w) (eq (window-parent w) (window-parent)) (window-live-p (window-parent w)) (window-valid-p (window-parent w)) (eq (window-top-child (window-parent w)) (selected-window)) (window-left-child (window-parent w)) (eq (window-next-sibling) w) (eq (window-prev-sibling w) (selected-window)))))
  (lambda () (let ((w (split-window nil nil t))) (list (mapcar (lambda (n) (and (intern-soft n) t)) '("internal-vertical" "internal-horizontal")) (window-top-child (window-parent w)) (eq (window-left-child (window-parent w)) (selected-window)) (window-combination-limit (window-parent w)) (condition-case e (window-combination-limit w) (error e)) (progn (delete-window w) (list (windowp w) (window-valid-p w) (window-live-p w))))))
  (lambda () (let ((w (split-window))) (delete-window w) (list (condition-case e (window-parent w) (error (car e))) (condition-case e (window-next-sibling w) (error (car e))) (condition-case e (window-prev-sibling w) (error (car e))) (condition-case e (window-top-child w) (error e)) (condition-case e (window-left-child w) (error e)) (condition-case e (window-frame w) (error (car e))) (condition-case e (window-buffer w) (error (car e))))))
  (lambda () (list (window-minibuffer-p (minibuffer-window)) (window-minibuffer-p) (eq (window-next-sibling (frame-root-window)) (minibuffer-window)) (eq (window-prev-sibling (minibuffer-window)) (frame-root-window)) (window-parent (minibuffer-window)) (window-live-p (minibuffer-window)) (window-valid-p (minibuffer-window)) (window-top-child) (window-left-child) (window-parent)))
  (lambda () (list (condition-case e (window-parent 1) (error e)) (condition-case e (window-top-child 'x) (error e)) (windowp 1) (window-valid-p nil) (window-live-p nil) (condition-case e (windowp) (error (car e))) (condition-case e (window-live-p 1 2) (error (car e)))))
  (lambda () (let* ((w (split-window)) (c (current-window-configuration))) (delete-window w) (set-window-configuration c) (list (window-live-p w) (length (window-list)) (mapcar (lambda (n) (and (intern-soft n) t)) '("internal-vertical" "deleted")))))
  (lambda () (let ((w (split-window))) (prog1 (list (frame-windows-min-size nil nil nil t) (frame-windows-min-size nil t nil t) (window-min-size w) (window-min-size (window-parent w))) (delete-window w))))
  (lambda () (let ((w1 (split-window)) (w2 (split-window nil nil t))) (prog1 (list (length (window-list)) (eq (window-parent w1) (window-parent (window-parent w2))) (window-live-p (window-parent w2)) (window-combination-p (window-parent w2) t) (window-combination-p (window-parent w1))) (delete-other-windows))))
  ))
  (prin1 (condition-case e (unwind-protect (funcall f) (delete-other-windows)) (error (list (quote ERR) e)))) (terpri)))"#,
        ],
    );
}

#[test]
fn window_primitives_decode_their_window_as_window_c_does() {
    // Each window primitive decodes its WINDOW argument as window.c's
    // does (decode_any_window, decode_valid_window or decode_live_window,
    // CHECK_VALID_WINDOW where nil is no window), and checks its other
    // arguments in GNU's order.  `window-system-for-display' is left out:
    // GNU's dump preloads term/x-win, which this build has no use for.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(let (names (dead (let ((w (split-window))) (delete-window w) w)))
  (mapatoms (lambda (s) (when (and (subrp (symbol-function s)) (not (special-form-p s))
                                    (string-match-p "\\`\\(set-\\)?window-\\|\\`\\(coordinates-in\\|pos-visible-in\\|delete\\|select\\|next\\|previous\\|scroll\\|recenter\\|move-to\\|other\\)-window" (symbol-name s))
                                    (not (memq s '(delete-window delete-other-windows window-configuration-to-register window-system-for-display))))
                           (push s names))))
  (setq names (sort names (lambda (a b) (string< (symbol-name a) (symbol-name b)))))
  (dolist (s names)
    (let* ((arity (func-arity s)) (min (car arity)))
      (dolist (arg (list dead 1 'x))
        (princ (format "%s %S: %S\n" s (if (eq arg dead) 'dead arg)
                       (condition-case e (progn (apply s arg (make-list (max 0 (1- min)) nil)) 'ok)
                         (error (list (car e) (if (eq (nth 1 e) dead) 'DEAD (nth 1 e)) (if (eq (nth 2 e) dead) 'DEAD (nth 2 e))))))))
      (ignore-errors (delete-other-windows)))))"#,
        ],
    );
}

#[test]
fn frame_and_window_list_primitives_decode_windows_as_gnu_does() {
    // The frame, list, configuration, position and internal window
    // primitives with a deleted window, a fixnum and a symbol in each
    // window argument.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(let ((dead (let ((w (split-window))) (delete-window w) w))
      (cases '((frame-root-window 0) (frame-first-window 0) (frame-selected-window 0) (frame-old-selected-window 0)
               (set-frame-selected-window 1) (set-frame-selected-window 0) (minibuffer-window 0) (set-minibuffer-window 0)
               (window-list 0) (window-list 2) (window-list-1 0) (get-buffer-window 1) (split-window-internal 0)
               (delete-window-internal 0) (delete-other-windows-internal 0) (resize-mini-window-internal 0)
               (run-window-scroll-functions 0) (window-text-pixel-size 0) (set-window-buffer 0) (force-window-update 0)
               (current-window-configuration 0) (window-configuration-frame 0) (posn-at-point 1) (posn-at-x-y 2)
               (window-lines-pixel-dimensions 0) (window-point 0) (set-window-point 0) (set-window-start 0)
               (pos-visible-in-window-p 1) (window-line-height 1) (window-end 0) (window-hscroll 0) (window-margins 0)
               (set-window-margins 0) (window-text-width 0) (window-text-height 0) (window-old-point 0) (window-use-time 0)
               (window-bump-use-time 0) (select-window 0) (next-window 0) (previous-window 0) (window-buffer 0)
               (window-old-buffer 0) (window-parameter 0) (set-window-parameter 0) (window-frame 0)
               (window-old-pixel-width 0) (window-mode-line-height 0) (window-header-line-height 0) (window-tab-line-height 0)
               (window-vscroll 0) (scroll-other-window 0) (recenter 0) (window-swap-states 0) (frame-windows-min-size 0)
               (window-system 0) (window-inside-edges 0) (window-edges 0) (window-body-pixel-edges 0) (window-absolute-pixel-edges 0)
               (window-font-width 0) (window-font-height 0) (window-max-chars-per-line 0) (window-screen-lines 0))))
  (dolist (c cases)
    (let* ((s (car c)) (pos (cadr c)) (arity (func-arity s)) (n (max (1+ pos) (car arity))))
      (dolist (arg (list dead 1 'x))
        (let ((args (make-list n nil)))
          (setcar (nthcdr pos args) arg)
          (princ (format "%s@%d %S: %S\n" s pos (if (eq arg dead) 'dead arg)
                         (condition-case e (progn (apply s args) 'ok)
                           (error (list (car e) (if (eq (nth 1 e) dead) 'DEAD (nth 1 e)) (if (eq (nth 2 e) dead) 'DEAD (nth 2 e)))))))))
      (ignore-errors (delete-other-windows)))))"#,
        ],
    );
}

#[test]
fn killed_buffers_stay_buffer_objects_in_windows_and_variables() {
    // buffer.c's Fkill_buffer clears the buffer's name and leaves the object,
    // which every reference keeps: BUFFER_LIVE_P reads the name, a window
    // shows a buffer object (window.c's w->contents), and a killed buffer is
    // never live again whatever later buffers are made.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(dolist (f (list
  (lambda () (let ((b (get-buffer-create "x1"))) (list (buffer-live-p b) (progn (kill-buffer b) (buffer-live-p b)) (buffer-name b) (condition-case e (set-buffer b) (error e)))))
  (lambda () (let ((b (get-buffer-create "x2"))) (set-window-buffer nil b) (list (eq (window-buffer) b) (progn (kill-buffer b) (eq (window-buffer) b)) (buffer-live-p (window-buffer)))))
  (lambda () (let ((b (get-buffer-create "x3")) (c (current-window-configuration))) (set-window-buffer nil b) (kill-buffer b) (set-window-configuration c) (buffer-name (window-buffer))))
  (lambda () (let ((b (get-buffer-create "x4"))) (save-window-excursion (switch-to-buffer b) (list (eq (window-buffer) b) (eq (current-buffer) b))) ))
  (lambda () (with-temp-buffer (list (buffer-live-p (current-buffer)) (eq (window-buffer) (current-buffer)))))
  (lambda () (let ((b (generate-new-buffer "x5"))) (prog1 (list (get-buffer-window b) (progn (display-buffer b) (window-live-p (get-buffer-window b)))) (kill-buffer b))))
  (lambda () (let ((b (get-buffer-create "x6"))) (set-window-buffer nil b) (list (window-point) (window-start) (with-current-buffer b (insert "hello")) (progn (set-window-point nil 3) (window-point)))))
  (lambda () (buffer-live-p (window-buffer (minibuffer-window))))
  (lambda () (let ((b (get-buffer-create "x7"))) (kill-buffer b) (list (buffer-live-p b) (condition-case e (with-current-buffer b 1) (error e)) (condition-case e (set-window-buffer nil b) (error e)))))
  (lambda () (mapcar (lambda (w) (buffer-name (window-buffer w))) (window-list)))
  (lambda () (let ((b (get-buffer-create "x8"))) (switch-to-buffer b) (kill-buffer b) (list (buffer-name (current-buffer)) (buffer-name (window-buffer)))))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"#,
        ],
    );
}

#[test]
fn fringe_bitmaps_are_found_by_their_fringe_property() {
    // fringe.c's lookup_fringe_bitmap reads the number BITMAP's `fringe'
    // property holds, so a symbol given another's number is that bitmap;
    // Fset_fontset_font takes a script or charset symbol by EQ and names
    // it by SYMBOL_NAME.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(dolist (f (list
  (lambda () (list (define-fringe-bitmap 'zz [1 2 3]) (get 'zz 'fringe) (fringe-bitmap-p 'zz) (get 'left-arrow 'fringe) (fringe-bitmap-p 'left-arrow)))
  (lambda () (let ((u (make-symbol "zz"))) (list (define-fringe-bitmap u [1]) (get u 'fringe) (fringe-bitmap-p u) (progn (destroy-fringe-bitmap u) (get u 'fringe)))))
  (lambda () (progn (put 'yy 'fringe 3) (condition-case e (set-fringe-bitmap-face 'yy 'bold) (error e))))
  (lambda () (condition-case e (destroy-fringe-bitmap 'nosuch) (error e)))
  (lambda () (list (progn (define-fringe-bitmap 'a1 [1]) (get 'a1 'fringe)) (progn (destroy-fringe-bitmap 'a1) (define-fringe-bitmap 'a2 [1]) (get 'a2 'fringe)) (progn (put 'a3 'fringe (get 'a2 'fringe)) (define-fringe-bitmap 'a3 [2]) (list (get 'a3 'fringe) (and (memq 'a3 fringe-bitmaps) t)))))
  (lambda () (condition-case e (define-fringe-bitmap 'a4 [1] nil nil 'center) (error e)))
  (lambda () (condition-case e (define-fringe-bitmap 'a5 [1] nil nil (make-symbol "top")) (error e)))
  (lambda () (progn (put 'a6 'fringe 2) (destroy-fringe-bitmap 'a6) (get 'a6 'fringe)))
  (lambda () (condition-case e (define-fringe-bitmap "x" [1]) (error e)))
  (lambda () (condition-case e (set-fringe-bitmap-face 'nosuch2) (error e)))
  (lambda () (progn (put 'a7 'fringe 999) (list (condition-case e (set-fringe-bitmap-face 'a7) (error e)) (define-fringe-bitmap 'a7 [1]) (get 'a7 'fringe))))
  (lambda () (condition-case e (set-fontset-font t (make-symbol "latin") "Mono") (error e)))
  (lambda () (condition-case e (set-fontset-font t (make-symbol "nosuchscript") "Mono") (error e)))
  ))
  (prin1 (condition-case e (funcall f) (error (list 'ERR e)))) (terpri)))"#,
        ],
    );
}

#[test]
fn cached_symbol_keys_name_symbols_gnu_has_interned() {
    // Every cached key's symbol is interned when an editor is constructed,
    // as lisp.h's lispsym are: each must name a symbol GNU's own startup
    // has interned, or `intern-soft' would find one GNU does not have.
    let source = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/lisp/types/symbols.rs"),
    )
    .unwrap();
    let start = source.find("const KEY_NAMES: &[&str] = &[").unwrap();
    let end = start + source[start..].find("];").unwrap();
    let names: Vec<&str> = source[start..end].split('"').skip(1).step_by(2).collect();
    assert!(names.len() > 300, "{} key names", names.len());
    let program = format!(
        "(dolist (n '({})) (unless (intern-soft n) (princ (format \"%s \" n))))",
        names
            .iter()
            .map(|name| format!("\"{name}\""))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let corpus = Corpus::new();
    assert_same(&corpus, &["--batch", "-Q", "--eval", &program]);
}

#[test]
fn frame_parameters_and_frame_state_follow_frame_c_and_dispnew_c() {
    // frame.c:Fframe_parameter reads a stored parameter without building
    // Fframe_parameters' alist, and matches by EQ; dispnew.c's
    // Fframe_or_buffer_changed_p records every frame's name and sizes its
    // vector by all live buffers; its variable is any symbol.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(defvar fbv nil)
(prin1 (list (frame-or-buffer-changed-p 'fbv) (length fbv) (aref fbv 1) (eq (aref fbv 0) (selected-frame)) (frame-or-buffer-changed-p 'fbv)
             (progn (get-buffer-create "x") (frame-or-buffer-changed-p 'fbv)) (length fbv)
             (progn (get-buffer-create " hidden") (frame-or-buffer-changed-p 'fbv)) (length fbv)
             (progn (with-current-buffer "x" (set-buffer-modified-p t)) (frame-or-buffer-changed-p 'fbv))
             (frame-or-buffer-changed-p 'fbv)
             (progn (with-current-buffer "x" (setq buffer-read-only t)) (frame-or-buffer-changed-p 'fbv))
             (frame-or-buffer-changed-p 'fbv)
             (let ((s (make-symbol "fbw"))) (set s 7) (list (frame-or-buffer-changed-p s) (length (symbol-value s)) (frame-or-buffer-changed-p s)))
             (condition-case e (frame-or-buffer-changed-p 'unbound-fbv) (error e))
             (condition-case e (frame-or-buffer-changed-p 3) (error e))
             (let ((old fbv)) (setq fbv (make-vector 200 'lambda)) (list (frame-or-buffer-changed-p 'fbv) (eq old fbv) (length fbv)))))
(terpri)
(prin1 (list (frame-parameter nil (make-symbol "name"))
             (progn (modify-frame-parameters nil (list (cons (make-symbol "name") "zz"))) (frame-parameter nil 'name))
             (frame-parameter nil 'height) (frame-parameter nil 'width) (frame-parameter nil 'buffer-list)
             (frame-parameter nil 'foreground-color) (frame-parameter nil 'background-color)
             (frame-parameter nil 'font) (frame-parameter nil 'modeline) (frame-parameter nil 'unsplittable)
             (frame-parameter nil 'menu-bar-lines) (frame-parameter nil 'tab-bar-lines) (frame-parameter nil 'nosuch)
             (progn (modify-frame-parameters nil '((nosuch . 3))) (frame-parameter nil 'nosuch))
             (frame-parameter nil 'line-spacing) (frame-parameter nil 'vertical-scroll-bars)
             (let ((u (make-symbol "height"))) (modify-frame-parameters nil (list (cons u 9))) (list (frame-parameter nil u) (frame-parameter nil 'height)))
             (let ((u (make-symbol "foreground-color"))) (modify-frame-parameters nil (list (cons u "red"))) (list (frame-parameter nil u) (frame-parameter nil 'foreground-color)))
             (progn (modify-frame-parameters nil '((buffer-predicate . ignore))) (frame-parameter nil 'buffer-predicate))
             (progn (modify-frame-parameters nil (list (cons (make-symbol "buffer-list") (list (current-buffer))))) (frame-parameter nil 'buffer-list))
             (progn (modify-frame-parameters nil '((buffer-predicate . nil))) (frame-parameter nil 'buffer-predicate))
             (frame-parameter nil 'display-type) (frame-parameter nil 'background-mode)
             (condition-case e (frame-parameter nil "name") (error e))))
(terpri))"#,
        ],
    );
}

#[test]
fn generated_uninterned_symbol_programs_run_as_gnu_runs_them() {
    // 150 generated programs that give a fresh uninterned symbol one of 26
    // roles (function, variable, local variable, property owner, hash
    // test, char-table purpose, error, hook, macro, key, text and overlay
    // property, catch tag, command, watched variable, compiled callee)
    // and print what each role answers.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
(random "uninterned-fuzz")
(defun un-try (f) (condition-case e (funcall f) (error (list 'err (car e) (and (cdr e) (if (symbolp (cadr e)) (symbol-name (cadr e)) (cadr e)))))))
(defvar un-log nil)
(defun un-case (s n)
  (pcase n
    (0 (fset s (lambda (&rest a) (cons 'called a))) (list (funcall s 1) (apply s '(2 3)) (func-arity s) (functionp s) (fboundp s) (commandp s)))
    (1 (set s 41) (list (symbol-value s) (boundp s) (default-value s) (progn (makunbound s) (boundp s))))
    (2 (put s 'zk 7) (list (get s 'zk) (symbol-plist s) (function-get s 'zk) (progn (function-put s 'zj 8) (get s 'zj))))
    (3 (define-hash-table-test s 'equal 'sxhash-equal) (let ((h (make-hash-table :test s))) (puthash "a" 1 h) (list (gethash "a" h) (hash-table-count h) (eq (hash-table-test h) s))))
    (4 (put s 'char-table-extra-slots 1) (let ((ct (make-char-table s 0))) (set-char-table-extra-slot ct 0 'x) (list (char-table-extra-slot ct 0) (eq (char-table-subtype ct) s) (aref ct ?a))))
    (5 (define-error s "Zz failure") (list (condition-case e (signal s '(1)) (error (list (eq (car e) s) (cdr e) (error-message-string e)))) (get s 'error-message)))
    (6 (set s nil) (add-hook s (lambda () (push 'h1 un-log))) (setq un-log nil) (run-hooks s) (list un-log (symbol-value s)))
    (7 (defalias s (cons 'macro (lambda (x) (list 'quote (list x x))))) (list (macroexpand (list s 1)) (eval (list s 2) t) (macrop s)))
    (8 (let ((m (make-sparse-keymap))) (define-key m (vector s) 'ignore) (list (lookup-key m (vector s)) (where-is-internal 'ignore (list m)))))
    (9 (with-temp-buffer (insert "abc") (put-text-property 1 3 s 'v) (list (get-text-property 1 s) (text-properties-at 1) (next-single-property-change 1 s))))
    (10 (with-temp-buffer (insert "abc") (let ((o (make-overlay 1 3))) (overlay-put o s 9) (list (overlay-get o s) (get-char-property 1 s)))))
    (11 (list (plist-get (list s 1) s) (assq s (list (cons s 2))) (memq s (list 'a s)) (intern-soft (symbol-name s)) (eq s (intern (symbol-name s)))))
    (12 (fset s (lambda (x) (interactive "p") (* x 2))) (list (commandp s) (interactive-form s) (call-interactively s)))
    (13 (with-temp-buffer (set (make-local-variable s) 5) (list (local-variable-p s) (buffer-local-value s (current-buffer)) (symbol-value s) (default-boundp s))))
    (14 (eval (list 'defvar s 3)) (list (special-variable-p s) (eval (list 'let (list (list s 4)) (list 'symbol-value (list 'quote s))) t)))
    (15 (fset s 'car) (list (funcall (byte-compile (list 'lambda () (list s ''(1 2))))) (func-arity s) (indirect-function s)))
    (16 (put s 'variable-documentation "Doc of zz.") (list (documentation-property s 'variable-documentation)))
    (17 (let ((log nil)) (set s 1) (add-variable-watcher s (lambda (&rest a) (push (nth 2 a) log))) (set s 2) (list log (get-variable-watchers s))))
    (18 (list (prin1-to-string s) (let ((print-gensym t)) (prin1-to-string s)) (format "%S" (list s)) (symbol-name s)))
    (19 (defalias s 'list) (list (funcall s 1 2) (symbol-function s) (indirect-function s) (eq (symbol-function s) 'list)))
    (20 (set s 10) (list (eval s t) (eval (list 'setq s 11) t) (symbol-value s) (eval (list '1+ s) t)))
    (21 (fset s (lambda () 'z)) (list (funcall (byte-compile (list 'lambda () (list s)))) (eval (list s) t) (mapcar s nil)))
    (22 (with-temp-buffer (make-local-variable s) (list (local-variable-p s) (boundp s) (local-variable-if-set-p s))))
    (23 (list (catch s (throw s 'thrown)) (condition-case e (throw s 1) (no-catch (list (eq (cadr e) s))))))
    (24 (let ((tbl (obarray-make))) (list (intern-soft (symbol-name s) tbl) (eq (intern (symbol-name s) tbl) s))))
    (25 (set s 1) (list (eval (list 'let* (list (list s 2)) s) t) (eval (list 'let (list (list s 3)) (list 'boundp (list 'quote s))) nil)))))
(dotimes (i 150)
  (let* ((s (make-symbol (format "un-%d" (random 5))))
         (n (random 26)))
    (prin1 (list i n (un-try (lambda () (un-case s n))))) (terpri)))
)"#,
        ],
    );
}

#[test]
fn kill_buffer_and_the_selected_windows_buffer_as_gnu_answers() {
    // window_loop's REPLACE_BUFFER_IN_WINDOWS_SAFELY when
    // `replace-buffer-in-windows' is not fbound: other_buffer_safely's
    // buffer, undedicated, with its start, point, hscroll and margins; the
    // readers of the selected window's buffer with a live window (the
    // line-number width's variable, the scroll commands' excursion) and
    // with a deleted one, GNU's answer where its C has one.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
;; kill-buffer when replace-buffer-in-windows is not fboundp: window_loop's
;; REPLACE_BUFFER_IN_WINDOWS_SAFELY replaces the dying buffer in windows.
(defun show (tag form)
  (message "%s %S" tag (condition-case err (funcall form) (error (list 'ERR err)))))

(fmakunbound 'replace-buffer-in-windows)

;; 1. the selected window shows a dedicated buffer that is not current;
;; the replacement is other_buffer_safely's, not the current buffer.
(show "k1"
 (lambda ()
   (let ((b (get-buffer-create "kb1"))
         (h (get-buffer-create " hidden")))
     (with-current-buffer b (insert "hello world\nsecond line\n") (goto-char 5))
     (set-window-buffer nil b)
     (set-window-dedicated-p nil t)
     (set-window-hscroll nil 3)
     (set-buffer h)
     (let ((r (kill-buffer b)))
       (list r (buffer-name (window-buffer)) (window-dedicated-p)
             (window-start) (window-point) (window-hscroll)
             (markerp (window-start)) (buffer-name (current-buffer))
             (buffer-live-p b))))))

;; 2. the dying buffer is current and shown: Fother_buffer becomes
;; current first, then the window shows other_buffer_safely's buffer.
(show "k2"
 (lambda ()
   (let ((b (get-buffer-create "kb2")))
     (with-current-buffer "*scratch*" (erase-buffer) (insert "abc\ndef\n") (goto-char 3))
     (set-window-buffer nil b)
     (set-buffer b)
     (let ((r (kill-buffer b)))
       (list r (buffer-name (window-buffer)) (buffer-name (current-buffer))
             (window-point) (window-start))))))

;; 3. the minibuffer window shows the dying buffer.
(show "k3"
 (lambda ()
   (let ((b (get-buffer-create "kb3"))
         (old (window-buffer (minibuffer-window))))
     (set-window-buffer (minibuffer-window) b)
     (let ((r (kill-buffer b)))
       (prog1 (list r (buffer-name (window-buffer (minibuffer-window))))
         (when (buffer-live-p old) (set-window-buffer (minibuffer-window) old)))))))

;; 4. the replacement window's start is the new buffer's last window start
;; and `inhibit-quit' is restored after the kill.
(show "k4"
 (lambda ()
   (let ((b (get-buffer-create "kb4")) (seen nil))
     (set-window-buffer nil b)
     (set-buffer "*scratch*")
     (list (kill-buffer b) inhibit-quit (buffer-name (window-buffer))
           (window-start) (window-margins)))))

;; 5. a window showing a buffer whose margins are set gets the new
;; buffer's margins.
(show "k5"
 (lambda ()
   (let ((b (get-buffer-create "kb5")))
     (with-current-buffer "*scratch*" (setq left-margin-width 2))
     (set-window-buffer nil b)
     (set-window-margins nil 5 1)
     (set-buffer "*Messages*")
     (prog1 (list (kill-buffer b) (buffer-name (window-buffer)) (window-margins))
       (with-current-buffer "*scratch*" (setq left-margin-width 0))))))

;; 6. buffer-list-update-hook and kill-buffer-hook see the window state.
(show "k6"
 (lambda ()
   (let* ((b (get-buffer-create "kb6")) (log nil))
     (set-window-buffer nil b)
     (with-current-buffer b
       (add-hook 'kill-buffer-hook
                 (lambda () (push (list 'kbh (buffer-name (window-buffer))) log)) nil t))
     (set-buffer "*scratch*")
     (kill-buffer b)
     (list (reverse log) (buffer-name (window-buffer)))))))"##,
        r##"(progn
;; Selected-window buffer readers with a live selected window.
(defun show (tag form)
  (message "%s %S" tag (condition-case err (funcall form) (error (list 'ERR err)))))
(defun fill-buf (name n)
  (with-current-buffer (get-buffer-create name)
    (erase-buffer)
    (dotimes (i n) (insert (format "line %d\n" i)))
    (goto-char (point-min))
    (current-buffer)))
;; line-number-display-width reads display-line-numbers in the current buffer.
(show "ln1" (lambda ()
  (let ((a (fill-buf "lnA" 50)) (b (fill-buf "lnB" 5)))
    (set-window-buffer nil a)
    (with-current-buffer a (setq display-line-numbers t))
    (with-current-buffer b (setq display-line-numbers nil))
    (list (with-current-buffer b (line-number-display-width))
          (with-current-buffer a (line-number-display-width))
          (with-current-buffer b (line-number-display-width 'columns))))))
(show "ln2" (lambda ()
  (let ((a (fill-buf "lnA" 50)) (b (fill-buf "lnB" 5)))
    (with-current-buffer a (setq display-line-numbers nil))
    (with-current-buffer b (setq display-line-numbers t))
    (list (with-current-buffer b (line-number-display-width))
          (with-current-buffer a (line-number-display-width))))))
;; scroll-up scrolls the selected window's buffer, in an excursion.
(show "sc1" (lambda ()
  (let ((a (fill-buf "scA" 200)) (b (fill-buf "scB" 200)))
    (set-window-buffer nil a)
    (set-window-start nil 1)
    (set-buffer b)
    (goto-char 30)
    (let ((r (condition-case e (scroll-up 3) (error (list 'ERR e)))))
      (list r (current-buffer) (point) (window-start)
            (with-current-buffer a (point)) (window-point))))))
(show "sc2" (lambda ()
  (let ((a (fill-buf "scA" 200)) (b (fill-buf "scB" 200)))
    (set-window-buffer nil a)
    (set-window-start nil 1)
    (set-buffer b)
    (let ((r (condition-case e (scroll-down 2) (error (list 'ERR e)))))
      (list r (current-buffer) (point) (window-start) (window-point))))))
(show "sc3" (lambda ()
  (let ((a (fill-buf "scA" 200)) (b (fill-buf "scB" 200)))
    (set-window-buffer nil a)
    (set-window-start nil 1)
    (set-buffer b)
    (condition-case e (scroll-up 'x) (error (list 'ERR e)))))))"##,
        r##"(progn
(defun ws-push (&rest xs) (prin1 xs) (terpri))
(defmacro ws-try (tag form) `(ws-push ,tag (condition-case e (progn ,form 'ok) (error (car e)))))
(defvar ws-objs nil)
(defun ws-setup (n)
  (ws-try (list n 'sel) (select-window (frame-first-window)))
  (ws-try (list n 'dow) (delete-other-windows))
  (ws-try (list n 'stb) (switch-to-buffer (get-buffer-create "wsA")))
  (erase-buffer) (insert "line one\nline two\nline three\n") (goto-char 5)
  (ws-try (list n 'split)
          (let* ((sel (selected-window))
                 (right (split-window sel nil 'right))
                 (below (split-window right nil 'below))
                 (dead (split-window below nil 'below)))
            (set-window-buffer below (get-buffer-create "wsB"))
            (delete-window dead)
            (setq ws-objs (list (cons 'selected sel) (cons 'right right) (cons 'below below) (cons 'dead dead))))))
(ws-setup 0)
(ws-push 'swp (condition-case e (set-window-point (cdr (assq 'below ws-objs)) nil) (error e)))
(ws-setup 1)
(ws-setup 2)
(ignore-errors (select-window (frame-first-window)))
(ignore-errors (select-window (frame-first-window)))
(ignore-errors (delete-other-windows))
(ws-push 'dead-selected (window-live-p (selected-window)) (buffer-name) (window-buffer (selected-window)))

(defun show (tag form)
  (message "%s %S" tag (condition-case err (funcall form) (error (list 'ERR err)))))
(set-buffer "wsA")
(show "d-start" (lambda () (window-start)))
(show "d-end" (lambda () (window-end)))
(show "d-body" (lambda () (list (window-body-height) (window-text-height) (window-mode-line-height) (window-header-line-height) (window-tab-line-height))))
(show "d-recenter" (lambda () (recenter 0)))
(show "d-mtwl" (lambda () (move-to-window-line 0)))
(show "d-scroll" (lambda () (scroll-up 1)))
(show "d-scroll-x" (lambda () (scroll-up 'x)))
(show "d-lndw" (lambda () (line-number-display-width)))
(show "d-pos" (lambda () (pos-visible-in-window-p)))
(show "d-fml" (lambda () (format-mode-line "%b")))
(show "d-wcch" (lambda () (let ((window-configuration-change-hook (list (lambda () (princ "HOOK\n")))))
                            (run-window-configuration-change-hook))))
(show "d-cur" (lambda () (list (buffer-name) (window-live-p (selected-window)))))
)"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn the_review_of_round_332_is_answered_as_gnu_answers() {
    // The probes of round 332's review, each in its own session: a
    // sentinel, a buffer predicate or an unlock handler making the dying
    // buffer current again, `save-current-buffer' and a second
    // `kill-buffer' while the windows are replaced, an error there,
    // kill-buffer's excursion, move-point-visually's buffer, the scratch
    // buffer's creation and its log, and the replacement's window state.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
;; A pipe process's sentinel, run by kill_buffer_processes's Fdelete_process,
;; kills the buffer now current; its Fkill_buffer makes the dying buffer
;; current.  GNU goes on to kill the dying buffer while it is current.
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "s1"
 (lambda ()
   (let* ((b1 (get-buffer-create "dying"))
          (b2 (get-buffer-create "other"))
          (p (make-pipe-process :name "pp" :buffer b1 :noquery t
                                :sentinel (lambda (proc ev)
                                            (princ (format "sentinel cur=%s\n" (buffer-name)))
                                            (when (buffer-live-p b2) (kill-buffer b2))
                                            (princ (format "after kill cur=%s\n" (buffer-name)))))))
     ;; buffer-list order: dying first, so other-buffer of b2 is b1.
     (switch-to-buffer "*scratch*")
     (bury-buffer "*scratch*") (bury-buffer "*Messages*")
     (set-buffer b2)
     (princ (format "list=%S\n" (mapcar #'buffer-name (buffer-list))))
     (let ((r (kill-buffer b1)))
       (list r (buffer-live-p b1) (buffer-live-p b2) (buffer-name (current-buffer))
             (buffer-live-p (current-buffer)))))))
(princ "survived\n"))"##,
        r##"(progn
;; The frame's buffer-predicate, called by Fkill_buffer's second Fother_buffer
;; (the minibuffer-buffer check), makes the dying buffer current.
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar dying (get-buffer-create "dying"))
(show "p1"
 (lambda ()
   (set-frame-parameter nil 'buffer-predicate
                        (lambda (b) (when (buffer-live-p dying) (set-buffer dying)) t))
   (let ((r (with-current-buffer (window-buffer (minibuffer-window))
              (prog1 (kill-buffer dying)
                (princ (format "inner cur=%S\n" (current-buffer)))))))
     (set-frame-parameter nil 'buffer-predicate nil)
     (list r (buffer-live-p dying) (buffer-name)))))
(princ "survived\n"))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar dying (get-buffer-create "dying"))
(defun zz-handler (op &rest args)
  (if (eq op 'unlock-file)
      (progn (princ (format "handler %S\n" op)) (set-buffer dying) nil)
    (let ((inhibit-file-name-handlers (cons 'zz-handler inhibit-file-name-handlers))
          (inhibit-file-name-operation op))
      (apply op args))))
(push '("\\`/zz:" . zz-handler) file-name-handler-alist)
(show "u1"
 (lambda ()
   (with-current-buffer dying
     (setq buffer-file-name "/zz:/tmp/nofile.txt")
     (setq buffer-file-truename "/zz:/tmp/nofile.txt")
     (insert "modified"))
   (set-buffer "*scratch*")
   (let ((r (kill-buffer dying)))
     (list r (buffer-live-p dying) (buffer-name)))))
(princ "survived\n"))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar dying nil)
(defvar log nil)
(advice-add 'get-scratch-buffer-create :before
            (lambda (&rest _) (push (condition-case e (progn (set-buffer dying) (list 'ok (eq (current-buffer) dying))) (error e)) log)))
(advice-add 'get-scratch-buffer-create :after
            (lambda (&rest _) (push (list 'after (eq (current-buffer) dying) (buffer-live-p (current-buffer))) log)))
(show "m3"
 (lambda ()
   (fmakunbound 'replace-buffer-in-windows)
   (kill-buffer "*Messages*")
   (setq dying (get-buffer "*scratch*"))
   (set-window-buffer nil dying)
   (set-buffer " *load*")
   (let ((r (kill-buffer dying)))
     (list r (reverse log) (eq (current-buffer) dying) (buffer-live-p (current-buffer))))))
(set-buffer " *load*")
(show "msgs" (lambda () (and (get-buffer "*Messages*") (with-current-buffer "*Messages*" (buffer-string))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(fmakunbound 'replace-buffer-in-windows)
(defvar b (get-buffer-create "dying"))
(defvar o (get-buffer-create "repl"))
(dolist (n (list "*scratch*" "*Messages*")) (bury-buffer n))
(with-current-buffer o (setq-local left-margin-width -2))
(with-current-buffer b (insert "text in dying") (setq-local foo-local 7))
(defvar m (with-current-buffer b (copy-marker 3)))
(set-window-buffer nil b)
(set-buffer o)
(show "e1" (lambda () (kill-buffer b)))
(setq inhibit-quit nil)
(show "e1b" (lambda () (list (buffer-live-p b) (marker-buffer m) (buffer-local-value 'foo-local b)
                             (buffer-name (window-buffer)) (eq (window-buffer) b)
                             (window-start) (window-point)
                             (with-current-buffer b (list (buffer-string) (point)))
                             (get-buffer-window b)
                             (length (buffer-list)))))
(with-current-buffer o (setq-local left-margin-width 1))
(show "e1c" (lambda () (list (kill-buffer b) (buffer-live-p b) (marker-buffer m)
                             (buffer-name (window-buffer)) (window-margins))))
(show "e1d" (lambda () (list (set-buffer b))))
(show "e1e" (lambda () (with-current-buffer b (rename-buffer "zz")))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar a (get-buffer-create "A"))
(with-current-buffer a (insert "0123456789abcdef") (goto-char 10))
(show "x1"
 (lambda ()
   (let ((b (get-buffer-create "B")))
     (with-current-buffer b
       (add-hook 'kill-buffer-hook (lambda () (with-current-buffer a (goto-char 3))) nil t))
     (set-buffer a)
     (list (kill-buffer b) (buffer-name) (point)))))
(show "x2"
 (lambda ()
   (let ((b (get-buffer-create "B2")))
     (with-current-buffer b
       (add-hook 'kill-buffer-query-functions (lambda () (with-current-buffer a (goto-char 5)) t) nil t))
     (set-buffer a) (goto-char 12)
     (list (kill-buffer b) (buffer-name) (point))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar a (get-buffer-create "A"))
(defvar b (get-buffer-create "B"))
(with-current-buffer a (insert "aaaaaaaaaa\nbbbbbbbbbb\n") (goto-char 3))
(with-current-buffer b (insert "xxxxxxxxxxxxxxxxxxxx\nyyyy\n") (goto-char 8))
(set-window-buffer nil a)
(set-buffer b)
(show "mpv" (lambda () (list (move-point-visually 1) (buffer-name) (point) (with-current-buffer a (point)))))
(show "mpv-1" (lambda () (list (move-point-visually -1) (buffer-name) (point) (with-current-buffer a (point)))))
(show "cont" (lambda () (list (display--line-is-continued-p) (buffer-name) (point) (with-current-buffer a (point))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(advice-add 'get-scratch-buffer-create :override
            (lambda (&rest _) (error "no scratch for you")))
(show "l2"
 (lambda ()
   (fmakunbound 'replace-buffer-in-windows)
   (kill-buffer "*Messages*")
   (set-window-buffer nil "*scratch*")
   (set-buffer " *load*")
   (let* ((old (get-buffer "*scratch*"))
          (r (kill-buffer old)))
     (list r (buffer-live-p old) (buffer-name (window-buffer))
           (buffer-name) inhibit-quit
           (mapcar #'buffer-name (buffer-list))
           (with-current-buffer (window-buffer) major-mode)
           (and (get-buffer "*Messages*") (with-current-buffer "*Messages*" (buffer-string))))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(fmakunbound (quote get-scratch-buffer-create)) (ignore
            (lambda (&rest _) (error "no scratch for you")))
(show "l3"
 (lambda ()
   (fmakunbound 'replace-buffer-in-windows)
   (kill-buffer "*Messages*")
   (set-window-buffer nil "*scratch*")
   (set-buffer " *load*")
   (let* ((old (get-buffer "*scratch*"))
          (r (kill-buffer old)))
     (list r (buffer-live-p old) (buffer-name (window-buffer))
           (buffer-name) inhibit-quit
           (mapcar #'buffer-name (buffer-list))
           (with-current-buffer (window-buffer) major-mode)
           (and (get-buffer "*Messages*") (with-current-buffer "*Messages*" (buffer-string))))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(fmakunbound 'replace-buffer-in-windows)
(setq frame-resize-pixelwise nil)
;; non-selected windows, display counts, prev-buffers, fringes, scroll bars,
;; vscroll, point insertion type.
(show "r1"
 (lambda ()
   (let* ((b (get-buffer-create "kbx"))
          (o (get-buffer-create "repl"))
          (w1 (selected-window))
          (w2 (split-window)))
     (with-current-buffer b (insert (make-string 300 ?x)) (goto-char 50))
     (with-current-buffer o (insert "repl text\nmore\n") (goto-char 4)
                          (setq buffer-display-count 7)
                          (setq-local window-point-insertion-type t)
                          (setq-local left-fringe-width 3)
                          (setq-local scroll-bar-width 5)
                          (setq-local left-margin-width 1))
     (set-window-buffer w1 b)
     (set-window-buffer w2 b)
     (set-window-dedicated-p w2 t)
     (set-window-hscroll w2 2)
     (set-window-start w2 20)
     ;; o first in the buffer list
     (dolist (n (list "*scratch*" "*Messages*")) (bury-buffer n))
     (switch-to-buffer o t t) (set-window-buffer w1 b)
     (set-buffer o)
     (princ (format "list=%S\n" (mapcar #'buffer-name (buffer-list))))
     (let ((before (buffer-local-value 'buffer-display-count o))
           (r (kill-buffer b)))
       (list r before
             (buffer-local-value 'buffer-display-count o)
             (buffer-name (window-buffer w1)) (buffer-name (window-buffer w2))
             (window-dedicated-p w2) (window-start w2) (window-point w2)
             (window-hscroll w2) (window-margins w2) (window-fringes w2)
             (window-scroll-bars w2)
             (window-vscroll w2)
             (let ((p (window-point w2))) (with-current-buffer o (save-excursion (goto-char p) (insert "Z"))) (list p (window-point w2)))
             (mapcar (lambda (e) (buffer-name (car e))) (window-prev-buffers w2))
             (window-next-buffers w2)
             (eq (get-buffer-window o) w1)
             (buffer-name (current-buffer)) (point))))))
(princ "done\n"))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn make_process_and_make_pipe_process_as_process_c_makes_them() {
    // Fmake_process's order of checks (the current directory before
    // `:name', the program search before each argument's CHECK_STRING,
    // `:stop' and `:connection-type' before the coding systems, whose
    // setup comes last), `:stderr''s pipe-process test, create_pty for a
    // nil `:command', the command list kept as given, and
    // Fmake_pipe_process as its own DEFUN (`:stop', `:plist', no
    // `:command'), each probe in its own session.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
;; directory before :name
(show "m1" (lambda () (let ((default-directory "/nonexistent-dir-xyz/")) (make-process :name 7 :command '("true")))))
;; :name before :command program
(show "m2" (lambda () (make-process :name 7 :command '(8))))
;; program CHECK_STRING
(show "m3" (lambda () (make-process :name "p" :command '(8))))
;; program search before args check
(show "m4" (lambda () (make-process :name "p" :command '("no-such-program-xyz" 9))))
(show "m5" (lambda () (make-process :name "p" :command '("true" 9))))
;; odd args
(show "m6" (lambda () (make-process :name "p" :command)))
;; stderr not a pipe process
(show "m7" (lambda () (make-process :name "p" :command '("true") :stderr (make-process :name "q" :command '("true")))))
;; stderr string with nil program
(show "m8" (lambda () (make-process :name "p" :command nil :stderr "x")))
(show "m9" (lambda () (make-process :name "p" :command '("true") :buffer 5)))
(show "m10" (lambda () (make-process :name "p" :command '("true") :coding 'no-such-coding)))
(show "m11" (lambda () (make-process :name "p" :command "true")))
(show "m12" (lambda () (let ((default-directory 5)) (make-process :name "p" :command '("true")))))
(show "procs" (lambda () (mapcar #'process-name (process-list)))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "n1" (lambda () (let ((p (make-process :name "p0" :command nil)))
  (list (process-status p) (process-type p) (stringp (process-tty-name p)) (process-id p) (process-command p)
        (process-buffer p) (process-contact p) (process-coding-system p) (process-live-p p)
        (condition-case e (process-send-string p "hi\n") (error e))
        (progn (delete-process p) (process-status p))))))
(show "n2" (lambda () (let ((p (make-process :name "p1" :command nil :buffer "pb" :connection-type 'pipe)))
  (list (process-status p) (process-type p) (process-tty-name p) (process-buffer p)))))
(show "n3" (lambda () (make-pipe-process :name "pp" :command))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun pinfo (p) (list (process-name p) (process-status p) (process-type p) (process-command p)
                       (and (process-buffer p) (buffer-name (process-buffer p)))
                       (process-plist p) (process-contact p) (process-query-on-exit-flag p)
                       (process-filter p) (process-sentinel p) (process-id p)))
(show "q1" (lambda () (pinfo (make-pipe-process :name "q1"))))
(show "q2" (lambda () (pinfo (make-pipe-process :name "q2" :buffer "qb" :noquery t :stop t :plist '(a 1)))))
(show "q3" (lambda () (pinfo (make-pipe-process :name "q3" :command '("true") :stderr "x" :file-handler t))))
(show "q4" (lambda () (pinfo (make-pipe-process :name "q4" :plist 5))))
(show "q5" (lambda () (make-pipe-process :buffer "x")))
(show "q6" (lambda () (make-pipe-process :name 'x)))
(show "q7" (lambda () (make-pipe-process)))
(show "q8" (lambda () (pinfo (make-pipe-process :name "q8" :buffer 7))))
(show "q9" (lambda () (pinfo (make-pipe-process :name "q9" :coding 'no-such-cs))))
(show "q10" (lambda () (let ((p (make-pipe-process :name "q10" :filter t))) (list (process-status p) (process-filter p)))))
(show "q11" (lambda () (let ((p (make-pipe-process :name "q11" :stop t))) (list (process-status p) (progn (continue-process p) (process-status p))))))
(show "q12" (lambda () (let* ((out nil) (p (make-pipe-process :name "q12" :noquery t :filter (lambda (_ s) (push s out))))) (process-send-string p "hi\n") (accept-process-output p 0.2) (list out (process-status p)))))
(show "m1" (lambda () (make-process :name "m1" :command '("no-such-program-xyz") :coding 'no-such-cs)))
(show "m2" (lambda () (make-process :name "m2" :command '("true") :connection-type 'bogus :coding 'no-such-cs)))
(show "m3" (lambda () (make-process :name "m3" :command '("true") :stop t :connection-type 'bogus)))
(show "m4" (lambda () (pinfo (make-process :name "m4" :command nil :connection-type 'pipe :buffer "m4b"))))
(show "m5" (lambda () (let ((p (make-process :name "m5"))) (list (process-status p) (process-type p) (stringp (process-tty-name p)) (process-id p) (process-contact p)))))
(show "m6" (lambda () (make-process :name "m6" :command '("true") :stderr 5)))
(show "procs" (lambda () (mapcar #'process-name (process-list)))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "c1" (lambda () (let* ((s (propertize "true" 'face 'bold)) (c (list s "a")) (p (make-process :name "c1" :command c :noquery t)))
   (list (eq (car (process-command p)) s) (eq (process-command p) c) (process-command p)))))
(show "c2" (lambda () (let* ((p (make-process :name "c2" :command '("sh" "-c" "echo out; echo err >&2") :stderr "c2err" :buffer "c2out" :noquery t)))
   (while (accept-process-output p 0.2))
   (sleep-for 0.2)
   (list (mapcar #'process-name (process-list))
         (with-current-buffer "c2out" (buffer-string))
         (with-current-buffer "c2err" (buffer-string))
         (process-status (get-process "c2 stderr"))
         (condition-case e (process-send-string (get-process "c2 stderr") "x") (error e))))))
(show "c3" (lambda () (let ((inherit-process-coding-system t)) (list (process-inherit-coding-system-flag (make-pipe-process :name "c3" :noquery t))
   (process-inherit-coding-system-flag (make-process :name "c3b" :command '("true") :buffer "c3b" :noquery t))))))
(show "c4" (lambda () (let ((p (make-process :name "c4" :command '("cat") :noquery t :connection-type 'pipe)) (out nil))
   (set-process-filter p (lambda (_ s) (push s out)))
   (process-send-string p "hello\n") (process-send-eof p)
   (while (accept-process-output p 0.2))
   (list out (process-status p) (process-exit-status p)))))
(show "c5" (lambda () (let ((p (make-process :name "c5" :command nil :noquery t)) (out nil))
   (set-process-filter p (lambda (_ s) (push s out)))
   (process-send-string p "abc\n")
   (accept-process-output p 0.3)
   (list out (process-status p)))))
(show "c6" (lambda () (let ((default-directory "/nonexistent-zz/")) (make-pipe-process :name "c6" :noquery t))))
(show "procs" (lambda () (mapcar #'process-name (process-list)))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "k1" (lambda () (let ((p (make-process :name "k1" :command nil :buffer "k1b" :noquery t))) (list (kill-buffer "k1b") (process-status p) (process-live-p p)))))
(show "k2" (lambda () (let ((p (make-process :name "k2" :command nil :noquery t))) (list (condition-case e (process-send-eof p) (error e)) (process-status p)))))
(show "k3" (lambda () (let ((p (make-process :name "k3" :command nil :noquery t))) (list (condition-case e (signal-process p 'TERM) (error e)) (condition-case e (interrupt-process p) (error e)) (process-status p)))))
(show "k4" (lambda () (let ((p (make-process :name "k4" :command nil :noquery t :connection-type 'pipe))) (list (condition-case e (process-send-string p "x") (error e)) (process-tty-name p) (delete-process p) (process-status p)))))
(show "k5" (lambda () (let ((p (make-pipe-process :name "k5" :noquery t))) (list (condition-case e (process-send-eof p) (error e)) (process-status p) (condition-case e (process-send-string p "x") (error e))))))
(show "k6" (lambda () (let ((p (make-process :name "k6" :command nil :noquery t))) (list (process-contact p) (process-contact p t) (process-type p) (process-running-child-p p))))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn the_review_of_round_333_is_answered_as_gnu_answers() {
    // The probes of round 333's review and of its fixes, each in its own
    // session: create_pty's coding setup only with a pty, the `:stderr'
    // pipe's input closed before the coding setup, a childless pty's
    // signals, send-eof and window size, set-process-window-size through
    // p->infd, process buffers through Fget_buffer_create,
    // `default-process-coding-system' read after find-operation, a send
    // that blocks while timers run, and a childless pty's EIO once
    // another opener of its tty closes it.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "e1" (lambda () (let* ((ev nil) (p (make-process :name "e1" :noquery t :sentinel (lambda (_ s) (push s ev)))))
  (list (process-running-child-p p) (progn (dotimes (_ 3) (accept-process-output nil 0.05)) (process-status p)) (reverse ev)
        (condition-case e (process-send-string p "x\n") (error e))))))
(show "e2" (lambda () (let* ((ev nil) (p (make-process :name "e2" :noquery t :sentinel (lambda (_ s) (push s ev)))))
  (let ((s (make-serial-process :port (process-tty-name p) :speed nil :noquery t)))
    (delete-process s))
  (list (progn (dotimes (_ 3) (accept-process-output nil 0.05)) (process-status p)) (reverse ev) (process-exit-status p)))))
(show "e3" (lambda () (let* ((ev nil) (p (make-process :name "e3" :noquery t :sentinel (lambda (_ s) (push s ev)))))
  (call-process "sh" nil nil nil "-c" (format "echo hi > %s" (process-tty-name p)))
  (list (progn (dotimes (_ 3) (accept-process-output nil 0.05)) (process-status p)) (reverse ev)))))
(show "e4" (lambda () (let* ((out nil) (p (make-process :name "e4" :noquery t :filter (lambda (_ s) (push s out)))))
  (process-send-string p "abc\n")
  (dotimes (_ 3) (accept-process-output nil 0.05))
  (list (process-status p) (reverse out)))))
(show "e6" (lambda () (let* ((ev nil) (p (make-process :name "e6" :noquery t :sentinel (lambda (_ s) (push s ev)))))
  (call-process "sh" nil nil nil "-c" (format "true < %s" (process-tty-name p)))
  (dotimes (_ 3) (accept-process-output nil 0.05))
  (list (process-status p) (condition-case e (process-send-string p "x") (error e))
        (progn (delete-process p) (accept-process-output nil 0.05) (process-status p)) (process-exit-status p) (reverse ev) (memq p (process-list))))))
(show "e7" (lambda () (let* ((ev nil) (p (make-process :name "e7" :noquery t :connection-type 'pipe :sentinel (lambda (_ s) (push s ev)))))
  (list (process-status p) (process-tty-name p)))))
(show "e8" (lambda () (let* ((out nil) (p (make-process :name "e8" :noquery t :filter (lambda (_ s) (push s out)))))
  (with-temp-buffer (call-process "stty" nil t nil "-F" (process-tty-name p) "size"))
  (dotimes (_ 3) (accept-process-output nil 0.05))
  (list (process-status p) (set-process-window-size p 5 6))))))"##,
        r##"(progn
;; create_pty sets up coding systems only with a pty.
(condition-case e
    (let ((p (make-process :name "q1" :connection-type 'pipe :coding 'no-such-coding)))
      (message "q1 ok %S %S %S" (process-status p) (process-coding-system p) (process-tty-name p))
      (delete-process p))
  (error (message "q1 err %S" e)))
(condition-case e
    (let ((p (make-process :name "q1b" :connection-type 'pty :coding 'no-such-coding)))
      (message "q1b ok %S" (process-status p)))
  (error (message "q1b err %S %S" e (mapcar #'process-name (process-list))))))"##,
        r##"(progn
;; set-process-window-size through p->infd.
(let ((p (make-process :name "q2a" :command '("sleep" "3") :connection-type 'pty)))
  (message "pty child %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-process :name "q2b" :command '("sleep" "3") :connection-type 'pipe)))
  (message "pipe child %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-process :name "q2c" :command '("sleep" "3") :connection-type '(pty . pipe))))
  (message "pty-in child %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-process :name "q2d" :command '("sleep" "3") :connection-type '(pipe . pty))))
  (message "pty-out child %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-process :name "q2e" :connection-type 'pty)))
  (message "childless pty %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-process :name "q2e2" :connection-type 'pipe)))
  (message "childless no pty %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-pipe-process :name "q2f")))
  (message "pipe proc %S" (set-process-window-size p 10 20)) (delete-process p))
(let ((p (make-network-process :name "q2g" :server t :service t :host 'local)))
  (message "server %S" (set-process-window-size p 10 20)) (delete-process p))
;; Polled without a wait, so `process-live-p' sees the exit before
;; anything notifies it and the descriptor is still open; the wait
;; then notifies the exit, which closes it.  A poll that waited made
;; the first answer depend on when SIGCHLD arrived, in GNU as here.
(let ((p (make-process :name "q2h" :command '("true") :connection-type 'pty)))
  (while (process-live-p p))
  (message "exited pty child %S" (set-process-window-size p 10 20))
  (accept-process-output nil 0.1)
  (message "notified pty child %S" (set-process-window-size p 10 20)))
(let ((p (make-process :name "q2i" :command '("sleep" "3") :connection-type 'pty)))
  (delete-process p)
  (message "deleted pty child %S" (set-process-window-size p 10 20))))"##,
        r##"(progn
;; The :stderr pipe's input is closed before the coding systems' setup.
(let* ((errp (make-pipe-process :name "q3err")))
  (condition-case e
      (make-process :name "q3" :command '("true") :stderr errp :coding 'no-such-coding)
    (error (message "q3 err %S" e)))
  (message "procs %S" (mapcar #'process-name (process-list)))
  (message "stderr status %S" (process-status errp))
  (condition-case e (progn (process-send-string errp "x") (message "send ok"))
    (error (message "send err %S" e)))))"##,
        r##"(progn
;; Process buffers through Fget_buffer_create.
(setq inherit-process-coding-system t)
(let ((b (generate-new-buffer "q4dead")))
  (kill-buffer b)
  (let ((p (make-pipe-process :name "q4a" :buffer b)))
    (message "pipe dead buffer %S %S %S" (process-buffer p) (marker-buffer (process-mark p))
             (process-inherit-coding-system-flag p))
    (delete-process p))
  (let ((p (make-process :name "q4b" :command '("true") :buffer b)))
    (message "proc dead buffer %S %S %S" (process-buffer p) (marker-buffer (process-mark p))
             (process-inherit-coding-system-flag p))
    (delete-process p))
  (let ((p (make-process :name "q4b2" :buffer b)))
    (message "childless dead buffer %S %S" (process-buffer p) (process-inherit-coding-system-flag p))
    (delete-process p)))
(condition-case e (make-pipe-process :name "q4c" :buffer "") (error (message "empty %S" e)))
(condition-case e (make-process :name "q4d" :command '("true") :buffer "") (error (message "empty2 %S" e)))
(condition-case e (make-process :name "q4d2" :command '("true") :stderr "") (error (message "empty3 %S" e)))
(defvar q4-n 0)
(add-hook 'buffer-list-update-hook (lambda () (setq q4-n (1+ q4-n))))
(let ((p (make-pipe-process :name "q4e" :buffer "q4-new-buffer")))
  (message "hook ran %d %S" q4-n (buffer-live-p (process-buffer p)))
  (delete-process p))
(setq q4-n 0)
(let ((p (make-process :name "q4e2" :command '("true") :buffer "q4-new-buffer2")))
  (message "hook ran2 %d" q4-n)
  (delete-process p))
(condition-case e (make-pipe-process :name "q4f" :buffer 42) (error (message "num %S" e)))
(condition-case e (make-process :name "q4g" :command '("true") :buffer 'sym) (error (message "sym %S" e))))"##,
        r##"(progn
;; Vdefault_process_coding_system read after find-operation-coding-system.
(setq default-process-coding-system '(utf-8 . utf-8))
(defun q5-fn (&rest _) (setq default-process-coding-system '(latin-1 . latin-1)) 0)
(let ((process-coding-system-alist (list (cons "true" 'q5-fn))))
  (let ((p (make-process :name "q5" :command '("true"))))
    (message "q5 %S" (process-coding-system p))))
(setq default-process-coding-system '(utf-8 . utf-8))
(defun q5-net (&rest _) (setq default-process-coding-system '(latin-1 . latin-1)) 0)
(let* ((server (make-network-process :name "q5s" :server t :service t :host 'local))
       (port (process-contact server :service))
       (network-coding-system-alist (list (cons port 'q5-net))))
  (let ((c (make-network-process :name "q5c" :host 'local :service port)))
    (message "q5 net %S" (process-coding-system c))
    (delete-process c))
  (delete-process server)))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
;; childless pipe connection with a bad coding: create_pty sets nothing up
(show "a1" (lambda () (let ((p (make-process :name "a1" :command nil :connection-type 'pipe :coding 'no-such-cs :noquery t)))
   (list (process-status p) (process-coding-system p)))))
;; childless pty with a bad coding: setup_process_coding_systems signals, process removed
(show "a2" (lambda () (make-process :name "a2" :command nil :coding 'no-such-cs :noquery t)))
;; :stderr given as a string naming an existing process
(show "a3" (lambda () (let ((q (make-process :name "a3q" :command '("sleep" "3") :noquery t)))
   (let ((p (make-process :name "a3" :command '("sleep" "3") :stderr "a3q" :noquery t)))
     (list (process-name p) (mapcar #'process-name (process-list)))))))
;; :stderr given as a buffer that has a process
(show "a4" (lambda () (let ((q (make-process :name "a4q" :command '("sleep" "3") :buffer "a4b" :noquery t)))
   (let ((p (make-process :name "a4" :command '("sleep" "3") :stderr (get-buffer "a4b") :noquery t)))
     (list (process-name p) (mapcar #'process-name (process-list)))))))
;; :stderr pipe left behind when make-process fails later
(show "a5" (lambda () (list (condition-case e (make-process :name "a5" :command '("true") :stderr "a5err" :stop t) (error e))
   (mapcar #'process-name (process-list)))))
(show "a6" (lambda () (list (condition-case e (make-process :name "a6" :command '("no-such-prog-zz") :stderr "a6err") (error e))
   (mapcar #'process-name (process-list)))))
(show "procs" (lambda () (mapcar (lambda (p) (list (process-name p) (process-status p))) (process-list)))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
;; send to a :stderr pipe process whose input create_process closed, child alive
(show "b1" (lambda () (let* ((pp (make-pipe-process :name "b1e" :noquery t))
                             (p (make-process :name "b1" :command '("sleep" "2") :stderr pp :noquery t)))
   (list (process-status pp) (condition-case e (process-send-string pp "x") (error e))))))
;; same with the buffer form of :stderr
(show "b2" (lambda () (let* ((p (make-process :name "b2" :command '("sleep" "2") :stderr "b2e" :noquery t)))
   (list (process-status (get-process "b2 stderr")) (condition-case e (process-send-string (get-process "b2 stderr") "x") (error e))))))
;; a make-process with :stderr pipe that fails in setup_process_coding_systems (create_process
;; closes the pipe's input before it)
(show "b3" (lambda () (let* ((pp (make-pipe-process :name "b3e" :noquery t)))
   (list (condition-case e (make-process :name "b3" :command '("true") :stderr pp :coding 'no-such-cs) (error e))
         (process-status pp) (condition-case e (process-send-string pp "x") (error e))))))
;; ...and that fails at the program search (before create_process): pipe still writable
(show "b4" (lambda () (let* ((pp (make-pipe-process :name "b4e" :noquery t)))
   (list (condition-case e (make-process :name "b4" :command '("no-such-prog-zz") :stderr pp) (error e))
         (process-status pp) (condition-case e (process-send-string pp "x") (error e))))))
;; reuse of a :stderr pipe process for a second child
(show "b5" (lambda () (let* ((pp (make-pipe-process :name "b5e" :noquery t)) (out nil))
   (set-process-filter pp (lambda (_ s) (push s out)))
   (make-process :name "b5a" :command '("sh" "-c" "echo one >&2") :stderr pp :noquery t)
   (make-process :name "b5b" :command '("sh" "-c" "echo two >&2; echo two-out") :stderr pp :noquery t :buffer "b5bout")
   (let ((n 0)) (while (and (< n 20) (accept-process-output nil 0.1)) (setq n (1+ n))))
   (sleep-for 0.3) (accept-process-output nil 0.1)
   (list (sort out #'string<) (process-status pp) (with-current-buffer "b5bout" (buffer-string)))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun mk (name &rest more) (let ((out nil)) (list (apply #'make-process :name name :command nil :noquery t
   :filter (lambda (_ s) (push s (car (process-get _ 'outbox)))) more))))
(defun outs (p) (accept-process-output p 0.2) (reverse (car (process-get p 'outbox))))
(defun fresh (name &rest more)
  (let ((p (apply #'make-process :name name :command nil :noquery t more)))
    (process-put p 'outbox (list nil))
    (set-process-filter p (lambda (pr s) (push s (car (process-get pr 'outbox)))))
    p))
(show "d1" (lambda () (let ((p (fresh "d1"))) (list (interrupt-process p t) (outs p) (process-status p)))))
(show "d2" (lambda () (let ((p (fresh "d2"))) (list (quit-process p t) (outs p) (process-status p)))))
(show "d3" (lambda () (let ((p (fresh "d3"))) (list (stop-process p t) (outs p) (process-status p) (continue-process p t) (process-status p)))))
(show "d4" (lambda () (let ((p (fresh "d4"))) (list (stop-process p) (process-status p) (continue-process p) (process-status p)))))
(show "d5" (lambda () (let ((p (fresh "d5"))) (list (kill-process p) (outs p) (process-status p)))))
(show "d6" (lambda () (let ((p (fresh "d6" :connection-type 'pipe))) (list (condition-case e (interrupt-process p) (error e)) (condition-case e (stop-process p) (error e)) (condition-case e (process-running-child-p p) (error e)) (process-status p)))))
(show "d7" (lambda () (let ((p (fresh "d7"))) (list (interrupt-process p 'lambda) (outs p)))))
(show "d8" (lambda () (let ((p (fresh "d8")) (n 0)) (process-send-string p "abc")
   ;; wait for the echo first: a VINTR's ISIG flush drops echo the master has not read yet,
   ;; which depends on the kernel's workqueue timing
   (while (and (< n 50) (not (car (process-get p 'outbox)))) (accept-process-output p 0.1) (setq n (1+ n)))
   (list (interrupt-process p t) (outs p)))))
(show "d9" (lambda () (let ((p (fresh "d9"))) (list (process-send-eof p) (outs p) (process-send-string p "q\n") (outs p))))))"##,
        r##"(progn
;; Sending more than a pipe's capacity to a pipe process nobody reads:
;; GNU's send_process waits in wait_reading_process_output, which runs timers.
(let ((p (make-pipe-process :name "h1" :noquery t)))
  (run-at-time 0.5 nil (lambda () (princ "timer ran\n") (kill-emacs 3)))
  (princ "sending\n")
  (condition-case e (process-send-string p (make-string 200000 ?x)) (error (princ (format "err %S\n" e))))
  (princ "sent\n")))"##,
        r##"(progn
;; A real child that never reads its input: same send loop.
(let ((p (make-process :name "h4" :command '("sleep" "30") :connection-type 'pipe :noquery t)))
  (run-at-time 0.5 nil (lambda () (message "timer ran") (kill-emacs 3)))
  (message "sending")
  (condition-case e (process-send-string p (make-string 200000 ?x)) (error (message "err %S" e)))
  (message "sent")))"##,
        r##"(progn
;; Same for a childless pty: the slave's input queue fills.
(let ((p (make-process :name "h2" :command nil :noquery t)))
  (run-at-time 0.5 nil (lambda () (princ "timer ran\n") (kill-emacs 3)))
  (princ "sending\n")
  (condition-case e (process-send-string p (make-string 200000 ?x)) (error (princ (format "err %S\n" e))))
  (princ "sent\n")))"##,
        r##"(progn
;; A timer that deletes the pipe process while send_process waits.
(let ((p (make-pipe-process :name "h3" :noquery t)))
  (run-at-time 0.5 nil (lambda () (princ "timer deletes\n") (delete-process p)))
  (princ "sending\n")
  (princ (format "result %S\n" (condition-case e (process-send-string p (make-string 200000 ?x)) (error e))))
  (princ "after\n")))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "t1" (lambda () (let ((p (make-pipe-process :name "t1" :stop t :noquery t))) (list (process-send-string p "abc") (process-status p)))))
(show "t2" (lambda () (let ((p (make-pipe-process :name "t2" :noquery t))) (delete-process p) (condition-case e (process-send-string p "abc") (error e)))))
(show "t3" (lambda () (let ((p (make-process :name "t3" :command nil :noquery t))) (delete-process p) (condition-case e (process-send-string p "abc") (error e)))))
(show "t4" (lambda () (let ((p (make-process :name "t4" :command nil :noquery t :connection-type 'pipe))) (delete-process p) (list (condition-case e (process-send-string p "abc") (error e)) (process-status p) (process-live-p p) (memq p (process-list))))))
(show "t5" (lambda () (with-temp-buffer (insert "héllo\n") (let ((p (make-process :name "t5" :command nil :noquery t)) (out nil))
   (set-process-filter p (lambda (_ s) (push s out)))
   (process-send-region p (point-min) (point-max)) (accept-process-output p 0.2) (list out (process-coding-system p))))))
(show "t6" (lambda () (let ((p (make-process :name "t6" :command nil :noquery t :connection-type 'pipe))) (list (condition-case e (process-send-eof p) (error e)) (condition-case e (process-send-string p "x") (error e))))))
(show "t7" (lambda () (let ((p (make-pipe-process :name "t7" :noquery t))) (list (process-send-string p (make-string 1000 ?a)) (process-send-eof p) (process-send-string p (make-string 100000 ?a)))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "u1" (lambda () (let* ((ev nil) (p (make-process :name "u1" :command nil :noquery t :sentinel (lambda (_ s) (push s ev)))))
   (continue-process p) (accept-process-output nil 0.1) (list (reverse ev) (process-status p)))))
(show "u2" (lambda () (let* ((ev nil) (p (make-process :name "u2" :command nil :noquery t :connection-type 'pipe :sentinel (lambda (_ s) (push s ev)))))
   (list (condition-case e (continue-process p) (error e)) (reverse ev)))))
(show "u3" (lambda () (let* ((ev nil) (p (make-process :name "u3" :command '("sleep" "5") :noquery t :sentinel (lambda (_ s) (push s ev)))))
   (stop-process p) (accept-process-output nil 0.2) (continue-process p) (accept-process-output nil 0.2)
   (prog1 (list (reverse ev) (process-status p)) (delete-process p)))))
(show "u4" (lambda () (let* ((ev nil) (p (make-process :name "u4" :command nil :noquery t :sentinel (lambda (_ s) (push s ev)))))
   (continue-process p t) (accept-process-output nil 0.1) (list (reverse ev) (process-status p))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(show "w1" (lambda () (let ((p (make-process :name "w1" :command nil :noquery t)))
   (list (set-process-window-size p 33 77)
         (with-temp-buffer (call-process "stty" nil t nil "-F" (process-tty-name p) "size") (buffer-string))))))
(show "w2" (lambda () (let ((p (make-process :name "w2" :command nil :noquery t :connection-type 'pipe))) (set-process-window-size p 33 77))))
(show "w3" (lambda () (let ((p (make-pipe-process :name "w3" :noquery t))) (set-process-window-size p 33 77))))
(show "w4" (lambda () (let ((p (make-process :name "w4" :command nil :noquery t :connection-type 'pipe))) (set-process-coding-system p 'utf-8 'utf-8))))
(show "w5" (lambda () (let ((p (make-process :name "w5" :command nil :noquery t))) (list (set-process-coding-system p 'latin-1 'latin-1) (process-coding-system p)))))
(show "w6" (lambda () (let ((p (make-process :name "w6" :command nil :noquery t :connection-type 'pipe))) (list (set-process-filter p t) (set-process-filter p nil) (process-filter p)))))
(show "w7" (lambda () (let ((p (make-process :name "w7" :command '("sleep" "3") :noquery t))) (prog1 (set-process-window-size p 20 50) (delete-process p))))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn make_network_process_as_process_c_makes_it() {
    // Fmake_network_process's order of steps and connect_network_socket,
    // each probe in its own session: getaddrinfo's errors as
    // "HOST/SERVICE gai_strerror" for clients, servers and datagram
    // sockets, a family the address has not, the port string, a non-ASCII
    // host; `:nowait''s name lookup answered later, its failure "Name
    // lookup of HOST failed", a datagram client left connecting;
    // `:remote' and `:local' address objects, a malformed one, (FAMILY .
    // VECTOR); a local socket's name and its ignored host; servers'
    // options, backlog, `:stop', `:noquery' and `:plist'; the datagram
    // address of a client and a server; and the errors after
    // make_process, which remove the process.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun noport (v) (if (and (vectorp v) (memq (length v) '(5 9))) (vconcat (butlast (append v nil)) '(0)) v))
(show "a1" (lambda () (make-network-process :name "a1" :host "no-such-host.invalid" :service 80)))
(show "a2" (lambda () (make-network-process :name "a2" :host "no-such-host.invalid" :service t :server t)))
(show "a3" (lambda () (make-network-process :name "a3" :host "no-such-host.invalid" :service 80 :type 'datagram)))
(show "a4" (lambda () (make-network-process :name "a4" :host "no-such-host.invalid" :service 80 :type 'datagram :server t)))
(show "a5" (lambda () (make-network-process :name "a5" :host "127.0.0.1" :service 80 :family 'ipv6)))
(show "a6" (lambda () (make-network-process :name "a6" :host "::1" :service 80 :family 'ipv4)))
(show "a7" (lambda () (make-network-process :name "a7" :host "127.0.0.1" :service t :server t :family 'ipv6)))
(show "a8" (lambda () (make-network-process :name "a8" :host "" :service 80)))
(show "a9" (lambda () (make-network-process :name "a9" :host "no-such-host.invalid" :service 70000)))
(show "a10" (lambda () (make-network-process :name "a10" :host "no-such-host.invalid" :service -1)))
(show "a11" (lambda () (let* ((ev nil) (p (make-network-process :name "a11" :host "no-such-host.invalid" :service 80 :nowait t
                         :sentinel (lambda (_ s) (push s ev)))))
   (list (process-status p) (progn (dotimes (_ 40) (accept-process-output nil 0.05)) (process-status p)) (reverse ev)
         (process-exit-status p) (process-contact p :remote)))))
(show "a12" (lambda () (make-network-process :name "a12" :host "localhost" :service 1 :family 'ipv4)))
(show "a13" (lambda () (open-network-stream "a13" nil "no-such-host.invalid" 80)))
(show "a14" (lambda () (make-network-process :name "a14" :host 'local :service t :server t :family 'ipv6)))
(show "a15" (lambda () (let ((s (make-network-process :name "a15" :host "localhost" :service t :server t)))
   (prog1 (list (noport (process-contact s :local)) (process-contact s :host)) (delete-process s)))))
(show "a16" (lambda () (let ((s (make-network-process :name "a16" :host "127.0.0.1" :service t :server t)))
   (prog1 (let ((c (make-network-process :name "a16c" :host "localhost" :service (process-contact s :service) :family 'ipv4)))
            (prog1 (list (process-status c) (noport (process-contact c :remote))) (delete-process c))) (delete-process s))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun noport (v) (if (and (vectorp v) (memq (length v) '(5 9))) (vconcat (butlast (append v nil)) '(0)) v))
(show "w1" (lambda () (let ((p (make-network-process :name "w1" :host "127.0.0.1" :service t :server t :nowait t))) (list (process-status p) (process-contact p :service)))))
(show "w2" (lambda () (let ((p (make-network-process :name "w2" :host "127.0.0.1" :service 9 :type 'datagram :nowait t)))
  (list (process-status p) (progn (dotimes (_ 10) (accept-process-output nil 0.05)) (process-status p)) (process-contact p :remote) (process-contact p :local)))))
(show "w3" (lambda () (let ((p (make-network-process :name "w3" :host "127.0.0.1" :service 9 :type 'datagram)))
  (list (process-status p) (process-contact p :remote) (process-contact p :local)))))
(show "w4" (lambda () (let ((p (make-network-process :name "w4" :host "127.0.0.1" :service t :type 'datagram :server t)))
  (list (process-status p) (numberp (process-contact p :service)) (process-contact p :remote) (length (process-contact p :local))))))
(show "w5" (lambda () (let ((s (make-network-process :name "w5" :host "127.0.0.1" :service t :server t :keepalive t :reuseaddr nil)))
  (list (process-status s) (process-contact s :reuseaddr)))))
(show "w6" (lambda () (make-network-process :name "w6" :host "127.0.0.1" :service t :server t :bogus-option 5)))
(show "w7" (lambda () (make-network-process :name "w7" :host "127.0.0.1" :service t :server t :linger 'x)))
(show "w8" (lambda () (let ((s (make-network-process :name "w8" :host "127.0.0.1" :service t :server t)))
  (make-network-process :name "w8b" :host "127.0.0.1" :service (process-contact s :service) :server t :reuseaddr nil))))
(show "w9" (lambda () (let* ((ev nil) (p (make-network-process :name "w9" :host "127.0.0.1" :service 1 :nowait t :sentinel (lambda (_ s) (push s ev)))))
  (list (process-status p) (progn (dotimes (_ 20) (accept-process-output nil 0.05)) (process-status p)) (reverse ev)))))
(show "w10" (lambda () (make-network-process :name "w10" :host "127.0.0.1" :service "80x")))
(show "w11" (lambda () (make-network-process :name "w11" :host 5 :service 80)))
(show "w12" (lambda () (make-network-process :name "w12" :host "127.0.0.1" :service 'foo)))
(show "w13" (lambda () (make-network-process :name "w13" :host "héllo" :service 80))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun noport (v) (if (and (vectorp v) (memq (length v) '(5 9))) (vconcat (butlast (append v nil)) '(0)) v))
(show "c1" (lambda () (let ((p (make-network-process :name "c1" :host "127.0.0.1" :service t :server t :noquery t :stop t :plist '(a 1))))
  (prog1 (list (process-status p) (process-query-on-exit-flag p) (process-plist p) (process-command p) (process-type p)) (delete-process p)))))
(show "c2" (lambda () (let* ((s (make-network-process :name "c2s" :host "127.0.0.1" :service t :server t))
                             (port (process-contact s :service))
                             (c (make-network-process :name "c2c" :remote (vector 127 0 0 1 port))))
  (prog1 (list (process-status c) (noport (process-contact c :remote)) (process-contact c :host) (equal (process-contact c :service) nil)) (delete-process c) (delete-process s)))))
(show "c3" (lambda () (make-network-process :name "c3" :remote [1 2 3])))
(show "c4" (lambda () (make-network-process :name "c4" :remote "/nonexistent/sock")))
(show "c5" (lambda () (let ((s (make-network-process :name "c5" :server t :local (vector 127 0 0 1 0))))
  (prog1 (list (process-status s) (numberp (process-contact s :service)) (aref (process-contact s :local) 0)) (delete-process s)))))
(show "c6" (lambda () (let* ((s (make-network-process :name "c6s" :host "127.0.0.1" :service t :server t :type 'datagram))
                             (port (process-contact s :service))
                             (got nil)
                             (c (make-network-process :name "c6c" :host "127.0.0.1" :service port :type 'datagram)))
   (set-process-filter s (lambda (_ str) (push str got)))
   (process-send-string c "hello")
   (dotimes (_ 10) (accept-process-output nil 0.02))
   (list got (equal (process-datagram-address s) (process-contact c :local)) (vectorp (process-contact s :remote))
         (set-process-datagram-address s [127 0 0 1 9]) (process-datagram-address s)
         (set-process-datagram-address s [0 0 0 0 0 0 0 0 9]) (noport (process-contact c :remote))))))
(show "c7" (lambda () (let* ((f (make-temp-name "/tmp/emx-sock-")) (s (make-network-process :name "c7s" :family 'local :service f :server t)))
   (prog1 (let ((c (make-network-process :name "c7c" :family 'local :service f)))
      (list (process-status s) (equal (process-contact s :local) f) (equal (process-contact c :remote) f) (process-contact c :local) (process-status c)))
     (delete-file f)))))
(show "c8" (lambda () (make-network-process :name "c8" :family 'local :host "x" :service "/tmp/emx-no-such-sock")))
(show "c9" (lambda () (make-network-process :name "c9" :family 'local :service (make-string 200 ?a))))
(show "c10" (lambda () (make-network-process :name "c10" :family 'local :service 5)))
(show "c11" (lambda () (make-network-process :name "c11" :host "127.0.0.1" :service t :server t :plist 5)))
(show "c12" (lambda () (list (make-network-process :name "c12" :host "127.0.0.1" :service t :server t :tls-parameters 5) (mapcar #'process-name (process-list)))))
(show "c13" (lambda () (make-network-process :name "c13" :host "127.0.0.1" :service t :server t :coding 'no-such)))
(show "c14" (lambda () (mapcar #'process-name (process-list))))
(show "c15" (lambda () (make-network-process :name "c15" :host "127.0.0.1" :service t :server 'x :type 'foo)))
(show "c16" (lambda () (make-network-process :name "c16" :host "127.0.0.1" :service 1)))
(show "c17" (lambda () (let ((s (make-network-process :name "c17" :host "127.0.0.1" :service t :server 2)))
   (prog1 (process-status s) (delete-process s)))))
(show "c18" (lambda () (make-network-process :name "c18" :remote '(2 . [0 80 127 0 0 1]))))
(show "c19" (lambda () (let ((s (make-network-process :name "c19" :host "127.0.0.1" :service "0" :server t)))
   (prog1 (numberp (process-contact s :service)) (delete-process s))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun noport (v) (if (and (vectorp v) (memq (length v) '(5 9))) (vconcat (butlast (append v nil)) '(0)) v))
(show "d1" (lambda () (let* ((s (make-network-process :name "d1s" :host "127.0.0.1" :service t :server t))
                             (port (process-contact s :service)) (ev nil)
                             (c (make-network-process :name "d1c" :host "127.0.0.1" :service port :nowait t
                                  :sentinel (lambda (_ e) (push e ev)))))
  (list (process-status c) (progn (dotimes (_ 10) (accept-process-output nil 0.02)) (process-status c)) (reverse ev)
        (prog1 (vectorp (process-contact c :local)) (delete-process c) (delete-process s))))))
(show "d2" (lambda () (let* ((s (make-network-process :name "d2s" :host "localhost" :service t :server t :family 'ipv4))
                             (port (process-contact s :service)) (ev nil)
                             (c (make-network-process :name "d2c" :host "localhost" :service port :nowait t :family 'ipv4
                                  :sentinel (lambda (_ e) (push e ev)))))
  (list (process-status c) (noport (process-contact c :remote)) (progn (dotimes (_ 10) (accept-process-output nil 0.02)) (process-status c)) (reverse ev)
        (prog1 (noport (process-contact c :remote)) (delete-process c) (delete-process s))))))
(show "d3" (lambda () (let* ((c (make-network-process :name "d3c" :host "localhost" :service 1 :nowait t :family 'ipv4)))
  (list (process-status c) (process-contact c t t) (progn (dotimes (_ 10) (accept-process-output nil 0.02)) (process-status c)) (process-exit-status c)))))
(show "d4" (lambda () (let* ((f (make-temp-name "/tmp/emx-dg-")) (s (make-network-process :name "d4s" :family 'local :service f :server t :type 'datagram)) (got nil))
  (set-process-filter s (lambda (_ str) (push str got)))
  (prog1 (let ((c (make-network-process :name "d4c" :family 'local :service f :type 'datagram)))
     (process-send-string c "dg")
     (dotimes (_ 10) (accept-process-output nil 0.02))
     (list (process-status s) got (equal (process-contact s :local) f) (equal (process-datagram-address c) f) (equal (process-contact c :remote) f)))
   (delete-file f))))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn the_review_of_round_334_is_answered_as_gnu_answers() {
    // The review of round 334, each probe in its own session: names made
    // unique as make_process makes them; a failed status's data and its
    // message; the mark placed by connect_network_socket's
    // update_process_mark, not at creation; the *Messages* lines of the
    // socket and connection waits; the inherit flag a `:coding' clears;
    // the contact changed in place by plist_put (`:remote' of a datagram
    // process, `:filter', `:sentinel'); a (FAMILY . VECTOR) longer than a
    // sockaddr_storage; a unibyte host's raw byte in the lookup's error;
    // set-process-datagram-address of a process that has no datagram
    // address.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar srv (make-network-process :name "srv" :host "127.0.0.1" :service t :server t))
(defvar port (process-contact srv :service))
(defvar b (get-buffer-create "pb"))
(with-current-buffer b (insert "abc"))
(show "n1" (lambda () (let ((x (make-network-process :name "srv" :host "127.0.0.1" :service t :server t)))
   (prog1 (process-name x) (delete-process x)))))
(show "k1" (lambda () (let* ((c (make-network-process :name "k1" :host "127.0.0.1" :service port :nowait t :buffer b)))
   (let ((m0 (marker-position (process-mark c))))
     (with-current-buffer b (insert "defgh"))
     (dotimes (_ 5) (accept-process-output nil 0.02))
     (prog1 (list m0 (marker-position (process-mark c)) (marker-buffer (process-mark c))) (delete-process c))))))
(show "k2" (lambda () (let* ((c (make-network-process :name "k2" :remote '(99 . [0 0]) :nowait t :buffer b)))
   (list (process-status c) (marker-position (process-mark c)) (marker-buffer (process-mark c))))))
(show "k3" (lambda () (let* ((c (make-network-process :name "k3" :host "127.0.0.1" :service port :buffer b)))
   (prog1 (list (marker-position (process-mark c))) (delete-process c)))))
(show "k4" (lambda () (let* ((c (make-network-process :name "k4" :host "no-such-host.invalid" :service port :nowait t :buffer b)))
   (dotimes (_ 20) (accept-process-output nil 0.05))
   (list (process-status c) (process-exit-status c) (marker-position (process-mark c)) (marker-buffer (process-mark c))))))
(show "k5" (lambda () (let* ((s (make-network-process :name "k5" :host "127.0.0.1" :service t :server t :buffer b)))
   (prog1 (list (marker-position (process-mark s))) (delete-process s))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun noport (v) (if (and (vectorp v) (memq (length v) '(5 9))) (vconcat (butlast (append v nil)) '(0)) v))
(defvar srv (make-network-process :name "srv" :host "127.0.0.1" :service t :server t))
(defvar port (process-contact srv :service))
(defun msgs () (with-current-buffer (messages-buffer) (prog1 (buffer-string) (let ((inhibit-read-only t)) (erase-buffer)))))
(msgs)
(show "m5" (lambda () (let* ((a (make-network-process :name "a5" :remote (vector 127 0 0 1 port) :nowait t)))
   (list (process-send-string a "x") (msgs)))))
(show "m6" (lambda () (let* ((a (make-network-process :name "a6" :remote (vector 127 0 0 1 port) :nowait t)))
   (list (set-process-datagram-address a [1 2 3]) (process-datagram-address a) (msgs))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(setq inherit-process-coding-system t)
(show "h1" (lambda () (let ((s (make-network-process :name "h1" :host "127.0.0.1" :service t :server t :buffer "hb" :coding 'utf-8)))
   (prog1 (process-inherit-coding-system-flag s) (delete-process s)))))
(show "h3" (lambda () (let ((s (make-network-process :name "h3" :host "127.0.0.1" :service t :server t :buffer "hb")))
   (prog1 (process-inherit-coding-system-flag s) (delete-process s)))))
(show "v1" (lambda () (let ((p (make-network-process :name "v1" :remote (cons 2 (make-vector 200 0)))))
   (list (process-status p) (let ((r (process-contact p :remote))) (if (consp r) (list (car r) (length (cdr r))) r))))))
(show "s11" (lambda () (make-network-process :name "s11" :host (string-to-unibyte "h\377x") :service 1)))
(show "e1" (lambda () (let* ((ev nil) (c (make-network-process :name "e1" :host "127.0.0.1" :service 1 :nowait t
                                        :sentinel (lambda (_ e) (push e ev)))))
   (dotimes (_ 10) (accept-process-output nil 0.02))
   (list (process-status c) (process-exit-status c) (reverse ev)))))
(show "i3" (lambda () (let* ((d (make-network-process :name "d" :host "127.0.0.1" :service 9 :type 'datagram))
                             (held (process-contact d t)))
   (set-process-datagram-address d [127 0 0 1 7])
   (let ((now (process-contact d t)))
     (list (eq held now) (plist-get now :remote))))))
(show "f1" (lambda () (let* ((s (make-network-process :name "f1" :host "127.0.0.1" :service t :server t)))
   (set-process-filter s #'ignore)
   (set-process-sentinel s #'ignore)
   (prog1 (list (plist-get (process-contact s t) :filter) (plist-get (process-contact s t) :sentinel))
     (delete-process s))))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn process_descriptors_are_gnu_s() {
    // A pty child's tty opened by the child (emacs_spawn's vfork path):
    // its modes (child_setup_tty), its controlling terminal, the streams
    // a mixed connection type puts on the tty, the order of a shared
    // stdout and stderr, a tty closed by a child still running (EIO),
    // a background job keeping it, and the one descriptor Emacs holds;
    // an exec failure on a pty and on a pipe, a pty's EOF, interrupt
    // and input.  Then the descriptors deactivate_process closes:
    // delete-process's SIGKILL to the child's process group and its
    // descriptors closed at once; process-send-eof's null device as the
    // new output channel, for a child, a pipe process and a connection,
    // and none for a datagram socket; and the master of an input-only
    // pty, which no open_fd slot holds and nothing closes.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun run (tag args &optional ctype)
  (let* ((out nil) (ev nil)
         (p (make-process :name tag :command args :connection-type (or ctype 'pty) :noquery t
                          :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))))
    (let ((n 0)) (while (and (< n 100) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n))))
    (list (process-status p) (process-exit-status p) (apply #'concat (reverse out)) (reverse ev))))
(show "s1" (lambda () (run "s1" '("sh" "-c" "stty -a | tr -s ' ' | sed 's/; /\\n/g' | grep -v rows | grep -v columns | grep -v speed"))))
(show "s2" (lambda () (run "s2" '("sh" "-c" "tty >/dev/null && echo tty; (exec 3</dev/tty) 2>/dev/null && echo ctty; true"))))
(show "s3" (lambda () (run "s3" '("sh" "-c" "echo out; echo err >&2; echo out2") '(pty . pipe))))
(show "s4" (lambda () (run "s4" '("sh" "-c" "echo out; echo err >&2; echo out2") '(pipe . pty))))
(show "s5" (lambda () (run "s5" '("sh" "-c" "test -t 0 && echo in-tty; test -t 1 && echo out-tty; test -t 2 && echo err-tty; true") '(pty . pipe))))
(show "s6" (lambda () (run "s6" '("sh" "-c" "test -t 0 && echo in-tty; test -t 1 && echo out-tty; test -t 2 && echo err-tty; true") '(pipe . pty))))
(show "s7" (lambda () (let* ((out nil) (p (make-process :name "s7" :command '("sh" "-c" "echo a; exec >/dev/null 2>&1 </dev/null; sleep 1") :connection-type 'pty :noquery t :filter (lambda (_ s) (push s out)))))
   (dotimes (_ 5) (accept-process-output p 0.05))
   (list (process-status p) (apply #'concat (reverse out))
         (progn (while (process-live-p p) (accept-process-output p 0.1)) (process-status p)) (process-exit-status p)))))
(show "s8" (lambda () (let* ((out nil) (ev nil) (p (make-process :name "s8" :command '("sh" "-c" "echo a; (sleep 1; echo late) & exit 3") :connection-type 'pty :noquery t
                          :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))))
   (let ((n 0)) (while (and (< n 60) (null ev)) (accept-process-output p 0.05) (setq n (1+ n))))
   (list (process-status p) (process-exit-status p) (apply #'concat (reverse out)) (reverse ev)))))
(defun nfd () (if (file-directory-p "/proc/self/fd") (length (directory-files "/proc/self/fd")) 0))
(show "s9" (lambda () (let* ((before (nfd)) (p (make-process :name "s9" :command '("sleep" "2") :connection-type 'pty :noquery t)))
   (prog1 (- (nfd) before) (delete-process p)))))
(show "s10" (lambda () (let* ((before (nfd)) (p (make-process :name "s10" :command '("sleep" "2") :connection-type '(pty . pipe) :noquery t)))
   (prog1 (- (nfd) before) (delete-process p))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun run (tag args &optional ctype)
  (let* ((out nil) (ev nil)
         (p (make-process :name tag :command args :connection-type (or ctype 'pty) :noquery t
                          :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))))
    (let ((n 0)) (while (and (< n 100) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n))))
    (list (process-status p) (process-exit-status p) (apply #'concat (reverse out)) (reverse ev))))
(let ((coding-system-for-write 'binary)) (write-region "\0\1garbage" nil "badexe" nil 0))
(set-file-modes "badexe" #o755)
(defvar bad (expand-file-name "badexe"))
(show "e1" (lambda () (run "e1" (list bad))))
(show "e2" (lambda () (run "e2" (list bad) 'pipe)))
(show "e3" (lambda () (run "e3" (list bad) '(pty . pipe))))
(show "e4" (lambda () (run "e4" (list bad) '(pipe . pty))))
(show "e5" (lambda () (let* ((out nil) (p (make-process :name "e5" :command '("cat") :connection-type 'pty :noquery t :filter (lambda (_ s) (push s out)))))
   (process-send-string p "abc\n") (process-send-eof p)
   (let ((n 0)) (while (and (< n 60) (process-live-p p)) (accept-process-output p 0.05) (setq n (1+ n))))
   ;; As in e7 below: read what the exited child left.
   (accept-process-output p 0.1)
   (list (process-status p) (apply #'concat (reverse out))))))
(show "e6" (lambda () (let* ((out nil) (p (make-process :name "e6" :command '("sh" "-c" "trap 'echo int' INT; while :; do sleep 0.05; done") :connection-type 'pty :noquery t :filter (lambda (_ s) (push s out)))))
   (sleep-for 0.3) (interrupt-process p t) (sleep-for 0.3) (accept-process-output p 0.1)
   (prog1 (list (process-status p) (apply #'concat (reverse out))) (delete-process p)))))
(show "e7" (lambda () (let* ((p (make-process :name "e7" :command '("sh" "-c" "stty -echo; read x; echo got:$x") :connection-type 'pty :noquery t)) (out nil))
   (set-process-filter p (lambda (_ s) (push s out)))
   (sleep-for 0.2) (process-send-string p "hello\n")
   (let ((n 0)) (while (and (< n 60) (process-live-p p)) (accept-process-output p 0.05) (setq n (1+ n))))
   ;; The loop ends when `process-live-p' sees the exit, which may be
   ;; before the child's last output was read: GNU loses "got:hello" so
   ;; in about half its runs on a loaded machine.  One more wait on the
   ;; exited process reads what it left (wait_reading_process_output's
   ;; "just read whatever data has already been received").
   (accept-process-output p 0.1)
   (list (process-status p) (process-exit-status p) (apply #'concat (reverse out)))))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun fds () (mapcar (lambda (f) (cons f (let ((l (file-symlink-p (concat "/proc/self/fd/" f)))) (and l (replace-regexp-in-string "\\[[0-9]+\\]" "" l)))))
                      (directory-files "/proc/self/fd" nil "^[0-9]")))
(defun new (now before) (sort (delq nil (mapcar #'cdr (seq-difference now before))) #'string<))
(defun settle (p) (let ((n 0)) (while (and (< n 100) (process-live-p p)) (accept-process-output p 0.05) (setq n (1+ n)))))
(make-process :name "warm" :command '("true") :noquery t)
(sleep-for 0.2)
(show "g1" (lambda () (let* ((out nil) (p (make-process :name "g1" :command '("sh" "-c" "sleep 30 & echo $!; wait") :noquery t :filter (lambda (_ s) (push s out)))))
   (while (null out) (accept-process-output p 0.05))
   (let ((child (string-to-number (car out))))
     (delete-process p) (sleep-for 0.3)
     (let ((st (ignore-errors (with-temp-buffer (insert-file-contents (format "/proc/%d/stat" child)) (buffer-string)))))
       (if (and st (not (equal (nth 2 (split-string st)) "Z"))) 'alive 'dead))))))
(show "f1" (lambda () (let* ((before (fds)) (p (make-process :name "f1" :command '("sleep" "2") :connection-type 'pipe :noquery t)))
   (let ((mid (fds))) (process-send-eof p)
     (prog1 (list (new mid before) (new (fds) before)) (delete-process p))))))
(show "f2" (lambda () (let* ((before (fds)) (p (make-process :name "f2" :command '("sleep" "2") :connection-type 'pipe :noquery t)))
   (delete-process p) (new (fds) before))))
(show "f3" (lambda () (let* ((before (fds)) (p (make-process :name "f3" :command '("sh" "-c" "exit 0") :connection-type '(pty . pipe) :noquery t)))
   (settle p) (accept-process-output nil 0.1) (list (process-status p) (new (fds) before)))))
(show "f4" (lambda () (let* ((before (fds)) (p (make-pipe-process :name "f4" :noquery t)))
   (let ((mid (fds))) (process-send-eof p) (process-send-string p "x")
     (prog1 (list (new mid before) (new (fds) before)) (delete-process p))))))
(show "f5" (lambda () (let* ((before (fds)) (p (make-process :name "f5" :command '("cat") :connection-type 'pipe :noquery t)))
   (process-send-eof p) (process-send-eof p)
   (prog1 (new (fds) before) (delete-process p)))))
(show "d1" (lambda () (let* ((got nil) (srv (make-network-process :name "dsrv" :type 'datagram :host "127.0.0.1" :service t :server t :noquery t :filter (lambda (_ s) (push s got))))
        (port (process-contact srv :service))
        (c (make-network-process :name "dcl" :type 'datagram :host "127.0.0.1" :service port :noquery t)))
   (process-send-eof c) (process-send-string c "after-eof")
   (dotimes (_ 10) (accept-process-output nil 0.02))
   (prog1 (list (process-status c) got) (delete-process c) (delete-process srv)))))
(show "f6" (lambda () (let* ((before (fds)) (srv (make-network-process :name "s6" :host "127.0.0.1" :service t :server t :noquery t))
        (c (make-network-process :name "c6" :host "127.0.0.1" :service (process-contact srv :service) :noquery t)))
   (let ((mid (fds))) (process-send-eof c)
     (prog1 (list (new mid before) (new (fds) mid)) (delete-process c) (delete-process srv)))))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn process_spawn_waits_and_ends_are_gnu_s() {
    // The review of round 335: delete-process's SIGKILL to the group of a
    // child still alive only, a child that has exited (unreaped) leaving
    // the group it started alone; a child's last output kept when a job it
    // left in the background holds its pipe; a `:stderr' pipe's unread
    // output holding the child's sentinel back through
    // accept-process-output on the child (status_notify only when no input
    // is pending, WAIT_PROC's own output read first); status_message's
    // "deleted" for a network connection alone; a childless pty's one
    // master.  Then create_process at the descriptor limit: the pipes and
    // the exec monitor's two descriptors made in the parent ("Creating
    // pipe"), the pty's tty opened by the child (emacs_perror on Emacs's
    // own standard error and exit 125), and room for all.  Last, the top
    // of wait_reading_process_output's loop for a WAIT_PROC that has ended:
    // timer_check first, every exited child reaped and out of the input
    // mask, status_notify once no input is pending, and a stopped WAIT_PROC
    // ending the wait at once.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun alive (pid)
  (let ((st (ignore-errors (with-temp-buffer (insert-file-contents (format "/proc/%d/stat" pid)) (buffer-string)))))
    (if (and st (not (equal (nth 2 (split-string st)) "Z"))) 'alive 'dead)))
(defun fds () (mapcar (lambda (f) (cons f (let ((l (file-symlink-p (concat "/proc/self/fd/" f)))) (and l (replace-regexp-in-string "\\[[0-9]+\\]" "" l)))))
                      (directory-files "/proc/self/fd" nil "^[0-9]")))
(defun new (now before) (sort (delq nil (mapcar #'cdr (seq-difference now before))) #'string<))
(make-process :name "warm" :command '("true") :noquery t)
(sleep-for 0.2)
(dolist (mode '(busy call))
  (show mode (lambda () (let* ((out nil)
         (p (make-process :name "g" :command '("sh" "-c" "sleep 30 & echo $!; exec 1>&- 2>&-; sleep 0.2; exit 0") :connection-type 'pipe :noquery t
                          :filter (lambda (_ s) (push s out)))))
    (while (null out) (accept-process-output p 0.05))
    (if (eq mode 'busy)
        (let ((end (+ (float-time) 0.6))) (while (< (float-time) end)))
      (call-process "sleep" nil nil nil "0.6"))
    (let ((child (string-to-number (car out))))
      (delete-process p) (sleep-for 0.2)
      (prog1 (list (process-status p) (alive child)) (ignore-errors (signal-process child 'KILL))))))))
(dolist (ct '(pipe pty))
  (show ct (lambda () (let* ((out nil) (ev nil) (p (make-process :name "bg" :command '("sh" "-c" "echo a; (sleep 1; echo b) &") :connection-type ct :noquery t :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))))
    (let ((t0 (float-time))) (while (< (- (float-time) t0) 0.4)))
    (list (process-status p) (progn (dotimes (_ 5) (accept-process-output nil 0.1)) out) ev)))))
(dolist (ct '(pty pipe))
  (show ct (lambda () (let* ((eo nil) (out nil) (ev nil) (n 0)
         (errp (make-pipe-process :name "e" :noquery t :filter (lambda (_ s) (push s eo))))
         (p (make-process :name "se" :command '("sh" "-c" "echo out; echo err >&2; exit 1") :connection-type ct :noquery t :stderr errp
                          :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))))
    (let ((end (+ (float-time) 0.3))) (while (< (float-time) end)))
    (while (and (< n 60) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n)))
    (list (process-status p) out ev n (progn (accept-process-output nil 0.3) eo) (process-status errp))))))
(show "pipe-delete" (lambda () (let* ((ev nil) (p (make-pipe-process :name "pp" :noquery t :sentinel (lambda (_ e) (push e ev)))))
  (delete-process p) (list ev (process-status p) (process-exit-status p)))))
(show "server-delete" (lambda () (let* ((ev nil) (s (make-network-process :name "s" :host "127.0.0.1" :service t :server t :noquery t :sentinel (lambda (_ e) (push e ev)))))
  (delete-process s) (list ev (process-status s) (process-exit-status s)))))
(show "serial-delete" (lambda () (let* ((m (make-process :name "m" :command nil :connection-type 'pty :noquery t))
       (s (make-serial-process :port (process-tty-name m) :speed 9600 :noquery t)) (ev nil))
  (set-process-sentinel s (lambda (_ e) (push e ev)))
  (delete-process s) (prog1 (list ev (process-status s) (process-exit-status s)) (delete-process m)))))
(dolist (ct '(pty (pipe . pty) (pty . pipe)))
  (show ct (lambda ()
    (let* ((before (fds)) (p (make-process :name "cl" :command nil :connection-type ct :noquery t)))
      (list (new (fds) before) (condition-case e (process-send-eof p) (error e)) (new (fds) before)
            (condition-case e (process-send-string p "abc") (error e)) (process-status p)
            (progn (delete-process p) (new (fds) before))))))))"##,
        r##"(progn
(make-process :name "warm" :command '("true") :noquery t :connection-type 'pty)
(sleep-for 0.3)
(defvar procs nil)
(condition-case e (while t (push (make-pipe-process :name "f" :noquery t) procs)) (error (princ (format "filled %S\n" (car e)))))
(defvar socks nil)
(condition-case e (while t (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks)) (error (princ (format "filled %S\n" (car e)))))
(dotimes (_ 4) (delete-process (pop procs)))
(dotimes (_ (- 16 3)) (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks))
(let* ((out nil) (ev nil)
       (p (condition-case e (make-process :name "x" :command '("sh" "-c" "echo hi") :connection-type '(pty . pipe) :noquery t
                         :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))
            (error (princ (format "error %S\n" e)) nil))))
  (when p
    (let ((n 0)) (while (and (< n 40) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n))))
    (princ (format "%S %S %S %S\n" (process-status p) (process-exit-status p) (apply #'concat (reverse out)) ev)))))"##,
        r##"(progn
(make-process :name "warm" :command '("true") :noquery t :connection-type 'pty)
(sleep-for 0.3)
(defvar procs nil)
(condition-case e (while t (push (make-pipe-process :name "f" :noquery t) procs)) (error (princ (format "filled %S\n" (car e)))))
(defvar socks nil)
(condition-case e (while t (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks)) (error (princ (format "filled %S\n" (car e)))))
(dotimes (_ 4) (delete-process (pop procs)))
(dotimes (_ (- 16 4)) (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks))
(let* ((out nil) (ev nil)
       (p (condition-case e (make-process :name "x" :command '("sh" "-c" "echo hi") :connection-type '(pty . pipe) :noquery t
                         :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))
            (error (princ (format "error %S\n" e)) nil))))
  (when p
    (let ((n 0)) (while (and (< n 40) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n))))
    (princ (format "%S %S %S %S\n" (process-status p) (process-exit-status p) (apply #'concat (reverse out)) ev)))))"##,
        r##"(progn
(make-process :name "warm" :command '("true") :noquery t :connection-type 'pty)
(sleep-for 0.3)
(defvar procs nil)
(condition-case e (while t (push (make-pipe-process :name "f" :noquery t) procs)) (error (princ (format "filled %S\n" (car e)))))
(defvar socks nil)
(condition-case e (while t (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks)) (error (princ (format "filled %S\n" (car e)))))
(dotimes (_ 4) (delete-process (pop procs)))
(dotimes (_ (- 16 5)) (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks))
(let* ((out nil) (ev nil)
       (p (condition-case e (make-process :name "x" :command '("sh" "-c" "echo hi") :connection-type '(pty . pipe) :noquery t
                         :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))
            (error (princ (format "error %S\n" e)) nil))))
  (when p
    (let ((n 0)) (while (and (< n 40) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n))))
    (princ (format "%S %S %S %S\n" (process-status p) (process-exit-status p) (apply #'concat (reverse out)) ev)))))"##,
        r##"(progn
(make-process :name "warm" :command '("true") :noquery t :connection-type 'pty)
(sleep-for 0.3)
(defvar procs nil)
(condition-case e (while t (push (make-pipe-process :name "f" :noquery t) procs)) (error (princ (format "filled %S\n" (car e)))))
(defvar socks nil)
(condition-case e (while t (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks)) (error (princ (format "filled %S\n" (car e)))))
(dotimes (_ 4) (delete-process (pop procs)))
(dotimes (_ (- 16 6)) (push (make-network-process :name "u" :type 'datagram :server t :host "127.0.0.1" :service t :noquery t) socks))
(let* ((out nil) (ev nil)
       (p (condition-case e (make-process :name "x" :command '("sh" "-c" "echo hi") :connection-type '(pty . pipe) :noquery t
                         :filter (lambda (_ s) (push s out)) :sentinel (lambda (_ e) (push e ev)))
            (error (princ (format "error %S\n" e)) nil))))
  (when p
    (let ((n 0)) (while (and (< n 40) (or (process-live-p p) (null ev))) (accept-process-output p 0.05) (setq n (1+ n))))
    (princ (format "%S %S %S %S\n" (process-status p) (process-exit-status p) (apply #'concat (reverse out)) ev)))))"##,
        r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(show "own" (lambda () (let* ((log nil)
       (p (make-process :name "x" :command '("sh" "-c" "echo hi")
                        :filter (lambda (_p s) (push (list 'out s) log))
                        :sentinel (lambda (_p e) (push (list 'sent e) log)))))
  (busy 0.5)
  (list (accept-process-output p) (reverse log) (accept-process-output p) (reverse log)))))
(show "timer" (lambda () (let* ((fired nil) (p (make-process :name "x" :command '("true") :sentinel #'ignore)))
  (busy 0.3)
  (run-at-time 0 nil (lambda () (setq fired t)))
  (list (accept-process-output p) fired (process-status p)))))
(show "timer2" (lambda () (let* ((fired nil) (n 0) (end (+ (float-time) 3)) (p (make-process :name "x" :command '("true") :sentinel #'ignore)))
  (run-at-time 0.2 nil (lambda () (setq fired t)))
  (while (and (not fired) (< (float-time) end)) (accept-process-output p 0.1) (setq n (1+ n)))
  (list fired (>= (float-time) end)))))
(show "siblings" (lambda () (let* ((log nil)
       (q (make-process :name "q" :command '("true") :sentinel (lambda (_p e) (push (list 'q e) log))))
       (p (make-process :name "p" :command '("true") :sentinel (lambda (_p e) (push (list 'p e) log)))))
  (busy 0.4)
  (list (accept-process-output p) (reverse log) (accept-process-output p) (accept-process-output nil 0.1) (reverse log)))))
(show "loop" (lambda () (let* ((done nil) (n 0)
       (q (make-process :name "q" :command '("true")))
       (p (make-process :name "p" :command '("true") :sentinel (lambda (_p _e) (setq done t)))))
  (busy 0.3)
  (while (and (not done) (< n 50)) (accept-process-output p 0.1) (setq n (1+ n)))
  (list done (< n 50)))))
(show "jto" (lambda () (let* ((log nil)
       (q (make-process :name "q" :command '("sleep" "0.1") :sentinel (lambda (_p e) (push (list 'q e) log))))
       (p (make-process :name "p" :command '("sleep" "0.1") :sentinel (lambda (_p e) (push (list 'p e) log)))))
  (busy 0.4)
  (list (accept-process-output p nil nil t) (reverse log) (accept-process-output p nil nil 0) (reverse log)))))
(show "jto2" (lambda () (let* ((log nil)
       (q (make-process :name "q2" :command '("true") :sentinel (lambda (_p e) (push (list 'q e) log))))
       (p (make-process :name "p2" :command '("sh" "-c" "sleep 0.3; echo hi; sleep 1") :filter (lambda (_p s) (push (list 'pout s) log)) :sentinel (lambda (_p e) (push (list 'p e) log)))))
  (busy 0.2)
  (list (accept-process-output p 2 nil t) (reverse log) (accept-process-output p 2 nil t) (reverse log)))))
(show "stopped" (lambda () (let* ((log nil)
       (p (make-process :name "s" :command '("sleep" "5") :sentinel (lambda (_p e) (push (list 'p e) log)))))
  (stop-process p)
  (busy 0.3)
  (let ((t0 (float-time)))
    (prog1 (list (accept-process-output p 1) (process-status p) (< (- (float-time) t0) 0.5)) (delete-process p)))))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn deleted_children_are_reaped_as_handle_child_signal_reaps_them() {
    // process.c's deleted_pid_list, which handle_child_signal walks: a
    // child delete-process killed, alive, ended unreported or stopped; a
    // child call-process and call-process-region do not wait for (BUFFER
    // 0), its input file removed at its end; the synchronous waits; a
    // child stopped and continued (WUNTRACED | WCONTINUED); make-process's
    // :stop; an end that comes while the Lisp thread waits in another
    // child's waitpid or runs native code; and a pid a deleted child had,
    // reused by the next process when /proc/sys/kernel/ns_last_pid can be
    // written.  Each answer and its sentinels' order, and the number of
    // the editor's threads, are GNU's.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r##"(progn
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(defun state (pid)
  (let* ((st (ignore-errors (with-temp-buffer (insert-file-contents (format "/proc/%d/stat" pid)) (buffer-string))))
         (f (and st (split-string (substring st (1+ (string-search ")" st)))))))
    (cond ((or (null f) (/= (string-to-number (nth 1 f)) (emacs-pid))) 'gone)
          ((equal (car f) "Z") 'zombie)
          (t 'alive))))
(defun settle (pid)
  (let ((n 0)) (while (and (< n 100) (not (eq (state pid) 'gone))) (sleep-for 0.02) (setq n (1+ n))))
  (state pid))
(defun tasks () (length (directory-files "/proc/self/task" nil "^[0-9]")))
(defun pid-in (file)
  (let ((n 0) (pid nil))
    (while (and (< n 250) (null pid))
      (setq pid (ignore-errors (with-temp-buffer (insert-file-contents file) (and (> (buffer-size) 1) (string-to-number (buffer-string))))))
      (unless pid (sleep-for 0.02)) (setq n (1+ n)))
    pid))
(defvar dir (make-temp-file "emaxx-reap" t))
(show "delete-live" (lambda () (let* ((log nil)
       (p (make-process :name "dl" :command '("sleep" "30") :noquery t :sentinel (lambda (_ e) (push e log))))
       (pid (process-id p)))
  (delete-process p)
  (list (process-status p) (process-exit-status p) (reverse log) (tasks) (settle pid) (tasks)))))
(show "delete-ended" (lambda () (let* ((log nil)
       (p (make-process :name "de" :command '("sh" "-c" "exit 3") :noquery t :sentinel (lambda (_ e) (push e log))))
       (pid (process-id p)))
  (busy 0.3)
  (delete-process p)
  (list (process-status p) (process-exit-status p) (reverse log) (settle pid)))))
(show "delete-stopped" (lambda () (let* ((log nil)
       (p (make-process :name "ds" :command '("sleep" "30") :noquery t :sentinel (lambda (_ e) (push e log))))
       (pid (process-id p)))
  (signal-process p 'STOP)
  (busy 0.2)
  (delete-process p)
  (list (process-status p) (reverse log) (settle pid)))))
(show "call-process-0" (lambda () (let* ((f (expand-file-name "a" dir))
       (v (call-process "sh" nil 0 nil "-c" (format "echo $$ > %s; sleep 0.3" f)))
       (pid (pid-in f)))
  (list v (tasks) (state pid) (settle pid) (tasks)))))
(show "call-process-region-0" (lambda () (let* ((f (expand-file-name "b" dir)) (td (file-name-as-directory (make-temp-file "emaxx-in" t)))
       (v (let ((temporary-file-directory td)) (call-process-region "abc" nil "sh" nil 0 nil "-c" (format "cat > /dev/null; echo $$ > %s; sleep 0.3" f))))
       (pid (pid-in f))
       (during (length (directory-files td nil "^emacs"))))
  (list v during (settle pid) (length (directory-files td nil "^emacs")) (tasks)))))
(show "call-process-sync" (lambda ()
  (list (call-process "sh" nil nil nil "-c" "exit 3")
        (call-process "sh" nil nil nil "-c" "kill -TERM $$")
        (call-process-region "x" nil "sh" nil nil nil "-c" "cat > /dev/null; exit 4")
        (with-temp-buffer (list (call-process-region "abc" nil "sh" nil t nil "-c" "cat; exit 5") (buffer-string)))
        (tasks))))
(show "stop-continue" (lambda () (let* ((log nil)
       (p (make-process :name "sc" :command '("sleep" "30") :noquery t :sentinel (lambda (_ e) (push e log)))))
  (signal-process p 'STOP) (busy 0.2) (accept-process-output nil 0.1)
  (let ((stopped (list (process-status p) (reverse log))))
    (signal-process p 'CONT) (busy 0.2) (accept-process-output nil 0.1)
    (prog1 (list stopped (process-status p) (reverse log)) (delete-process p))))))
(show "stop-flag" (lambda () (let* ((log nil)
       (p (make-process :name "sf" :command '("sh" "-c" "echo hi; sleep 0.2") :noquery t :stop t
                        :filter (lambda (_ s) (push (list 'out s) log)) :sentinel (lambda (_ e) (push (list 'sen e) log)))))
  (busy 0.4) (accept-process-output nil 0.1)
  (let ((before (list (process-status p) (reverse log))))
    (continue-process p)
    (let ((n 0)) (while (and (< n 40) (not (assq 'sen log))) (accept-process-output nil 0.05) (setq n (1+ n))))
    (list before (process-status p) (reverse log))))))
(show "blocking-syscall" (lambda () (let* ((log nil)
       (p (make-process :name "bs" :command '("sh" "-c" "exit 2") :noquery t :sentinel (lambda (_ e) (push e log)))))
  (call-process "sleep" nil nil nil "0.4")
  (let ((during (list (process-status p) (reverse log))))
    (accept-process-output nil 0.1)
    (list during (process-status p) (process-exit-status p) (reverse log))))))
(show "native-code" (lambda () (let* ((log nil)
       (p (make-process :name "nc" :command '("sh" "-c" "exit 6") :noquery t :sentinel (lambda (_ e) (push e log)))))
  (let ((n 0)) (while (< n 3) (length (number-sequence 1 1000000)) (setq n (1+ n))))
  (let ((during (list (process-status p) (reverse log))))
    (accept-process-output nil 0.1)
    (list during (process-status p) (process-exit-status p) (reverse log))))))
(show "reuse" (lambda () (let* ((p (make-process :name "old" :command '("sleep" "30") :noquery t))
       (pid (process-id p)) (tries 0) (q nil) (log nil) (denied nil))
  (delete-process p)
  (settle pid)
  (while (and (< tries 30) (not denied) (not (and q (= (process-id q) pid))))
    (when q (delete-process q) (settle (process-id q)))
    (setq tries (1+ tries))
    (condition-case nil (write-region (number-to-string (1- pid)) nil "/proc/sys/kernel/ns_last_pid" nil 'silent)
      (error (setq denied t)))
    (setq q (make-process :name "new" :command '("sh" "-c" "sleep 0.2; exit 7") :noquery t :sentinel (lambda (_ e) (push e log)))))
  (let ((n 0)) (while (and (< n 60) (null log)) (accept-process-output nil 0.05) (setq n (1+ n))))
  (list (if denied 'denied (= (process-id q) pid)) (process-status q) (process-exit-status q) log (settle (process-id q))))))
(delete-directory dir t))"##,
        ],
    );
}

#[cfg(unix)]
#[test]
fn children_alive_at_kill_emacs_are_left_as_gnu_leaves_them() {
    // shut_down_emacs's kill_buffer_processes: SIGHUP to each child's
    // group and no wait, so a child that ignores it outlives the editor.
    let corpus = Corpus::new();
    let mut answers = Vec::new();
    for binary in [oracle(), emaxx().to_path_buf()] {
        let file = corpus.directory.join("survived");
        let _ = std::fs::remove_file(&file);
        let program = format!(
            r##"(let ((a (make-process :name "a" :command '("sleep" "30") :noquery t))
      (b (make-process :name "b" :noquery t
                       :command (list "sh" "-c" "trap '' HUP; sleep 0.5; echo survived > {}"))))
  (sleep-for 0.2)
  (princ (format "%d\n" (process-id a)))
  (kill-emacs 0))"##,
            file.display()
        );
        let (out, err, status) = corpus.run(&binary, &["--batch", "-Q", "--eval", &program]);
        let pid: libc::pid_t = out.trim().parse().unwrap_or_else(|_| panic!("{out}{err}"));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !file.exists() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        // SAFETY: a null signal only asks whether PID exists.
        let alive = || unsafe { libc::kill(pid, 0) } == 0;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while alive() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        answers.push((
            status,
            err,
            alive(),
            std::fs::read_to_string(&file).unwrap_or_default(),
        ));
    }
    assert_eq!(
        answers[1], answers[0],
        "Emaxx (left) and GNU (right) differ"
    );
}

#[test]
fn status_notify_walks_the_processes_as_gnu_s() {
    // process.c:status_notify's walk: no read for a filter of t, reads
    // until one finds nothing, the changes handle_child_signal recorded
    // for the other processes reported by continue-process and
    // delete-process, a sentinel that deletes or continues another
    // process cancelling that one's report, a JUST-THIS-ONE wait that
    // leaves a stopped process's output and stop alone, a continued
    // childless pty's "killed\n", and a sentinel's throw leaving the
    // processes after it for the next change (update_tick).
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((log nil)
       (p (make-process :name "s" :command '("sh" "-c" "sleep 0.3; echo hello; sleep 5") :connection-type 'pipe :noquery t
                        :filter (lambda (_ s) (push (list 'out s) log))
                        :sentinel (lambda (_ e) (push (list 'sen e) log)))))
  (set-process-filter p t)
  (busy 0.8)
  (continue-process p)
  (princ (format "paused %S %S\n" (process-status p) (reverse log)))
  (set-process-filter p (lambda (_ s) (push (list 'out s) log)))
  (accept-process-output nil 0.3)
  (princ (format "resumed %S %S\n" (process-status p) (reverse log)))
  (delete-process p))
(let ((read-process-output-max 4096) (log nil))
  (let ((p (make-process :name "s" :command '("sh" "-c" "head -c 20000 /dev/zero | tr '\\0' a; sleep 5") :connection-type 'pipe :noquery t
                         :filter (lambda (_ s) (push (list 'out (length s)) log))
                         :sentinel (lambda (_ e) (push (list 'sen e) log)))))
    (busy 0.5)
    (continue-process p)
    (princ (format "chunks %S\n" (reverse log)))
    (delete-process p)))
(dolist (op '(continue delete))
  (let* ((log nil)
         (p (make-process :name "p" :command '("sleep" "5") :noquery t :connection-type 'pipe :sentinel (lambda (_ e) (push (list 'p e) log))))
         (q (make-process :name "q" :command '("sh" "-c" "echo bye") :noquery t :connection-type 'pipe
                          :filter (lambda (_ s) (push (list 'qout s) log))
                          :sentinel (lambda (_ e) (push (list 'q e) log)))))
    (busy 0.4)
    (if (eq op 'continue) (continue-process p) (delete-process p))
    (princ (format "%s others %S\n" op (reverse log)))
    (delete-process p))))"##,
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(dolist (act '(delete continue))
  (let* ((log nil) b
         (b (make-process :name "b" :command '("sleep" "5") :noquery t :connection-type 'pipe :sentinel (lambda (_ e) (push (list 'b e) log))))
         (a (make-process :name "a" :command '("sleep" "5") :noquery t :connection-type 'pipe
                          :sentinel (lambda (_ e) (push (list 'a e) log)
                                      (when (eq (process-status b) 'stop)
                                        (if (eq act 'delete) (delete-process b) (continue-process b)))))))
    (busy 0.2)
    (signal-process b 'SIGSTOP) (signal-process a 'SIGSTOP)
    (busy 0.3)
    (accept-process-output nil 0.1)
    (busy 0.3) (accept-process-output nil 0.1)
    (princ (format "%s log %S\n" act (reverse log)))
    (delete-process a) (delete-process b)))
(let* ((log nil)
       (p (make-process :name "p" :command '("sleep" "5") :noquery t :connection-type 'pipe :sentinel (lambda (_ e) (push (list 'p e) log))))
       (q (make-process :name "q" :command '("sh" "-c" "echo hi; kill -STOP $$; sleep 5") :connection-type 'pipe :noquery t
                        :filter (lambda (_ s) (push (list 'qout s) log))
                        :sentinel (lambda (_ e) (push (list 'q e) log))))
       (t0 (progn (busy 0.3) (float-time))))
  (princ (format "jto %S %S %S\n" (accept-process-output p 0.6 nil t) (> (- (float-time) t0) 0.5) (reverse log)))
  (accept-process-output nil 0.2)
  (princ (format "after %S\n" (reverse log)))
  (delete-process p) (delete-process q))
(let* ((log nil)
       (p (make-process :name "np" :command nil :connection-type 'pty :noquery t
                        :sentinel (lambda (pp e) (push (list e (process-status pp)) log))))
       (tty (process-tty-name p)))
  (call-process "sh" nil nil nil "-c" (format "echo hi > %s" tty))
  (accept-process-output nil 0.3) (accept-process-output nil 0.3)
  (continue-process p)
  (accept-process-output nil 0.1)
  (delete-process p)
  (princ (format "childless %S %S\n" (process-status p) (reverse log)))))"##,
        r##"(progn
(let* ((log nil)
       (q (make-process :name "q" :command '("true") :connection-type 'pipe :sentinel (lambda (_p e) (push (list 'q e) log))))
       (p (make-process :name "p" :command '("true") :connection-type 'pipe :sentinel (lambda (_p e) (push (list 'p e) log) (throw 'out 'thrown)))))

  (let ((end (+ (float-time) 0.3))) (while (< (float-time) end)))
  (message "c1=%S log=%S" (catch 'out (accept-process-output nil 0.1)) (reverse log))
  (message "c2=%S log=%S" (catch 'out (accept-process-output nil 0.1)) (reverse log))
  (message "c3=%S log=%S" (catch 'out (sit-for 0.1)) (reverse log))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn a_childs_end_waits_for_status_notify_as_gnu_s() {
    // An ended child as GNU's handle_child_signal leaves it: its channel
    // out of the wait set, so status_notify alone reads its output, newest
    // process first, right before its sentinel; p->raw_status not decoded
    // until update_status, so delete-process makes it "killed\n" and
    // continue-process "run"; p->infd still open until the walk reports
    // it, so a signal is sent and kill-buffer's SIGHUP spares a child a
    // deleted pipe process's walk reported; a filter that deletes its own
    // process; and a process locked to another thread, which the walk
    // reports whatever thread waits.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(dolist (wait '(accept sit-for sleep-for accept-p))
  (let* ((log nil)
         (a (make-process :name "a" :command '("sh" "-c" "echo a") :noquery t :connection-type 'pipe
                          :filter (lambda (_ s) (push (list 'a-out (string-trim s)) log))
                          :sentinel (lambda (_ e) (push (list 'a-sen (string-trim e)) log))))
         (b (make-process :name "b" :command '("sh" "-c" "echo b") :noquery t :connection-type 'pipe
                          :filter (lambda (_ s) (push (list 'b-out (string-trim s)) log))
                          :sentinel (lambda (_ e) (push (list 'b-sen (string-trim e)) log)))))
    (busy 0.4)
    (pcase wait
      ('accept (accept-process-output nil 0.1))
      ('sit-for (sit-for 0.1))
      ('sleep-for (sleep-for 0.1))
      ('accept-p (accept-process-output a 0.1)))
    (princ (format "%s %S\n" wait (reverse log)))))
(let* ((log nil)
       (p (make-process :name "p" :command '("sh" "-c" "echo one; exit 2") :noquery t :connection-type 'pipe
                        :filter (lambda (pr s) (push (list 'out (string-trim s)) log) (delete-process pr))
                        :sentinel (lambda (pr e) (push (list 'sen (string-trim e) (process-status pr)) log)))))
  (busy 0.4)
  (accept-process-output nil 0.1)
  (princ (format "self-filter %S\n" (reverse log))))
(let* ((log nil)
       (q (make-process :name "q" :command '("sh" "-c" "exit 4") :noquery t :connection-type 'pipe
                        :sentinel (lambda (pr e) (push (list 'q (string-trim e) (process-status pr)) log))))
       (p (make-process :name "p" :command '("sh" "-c" "echo one; exit 2") :noquery t :connection-type 'pipe
                        :filter (lambda (_ s) (push (list 'out (string-trim s)) log) (delete-process q))
                        :sentinel (lambda (pr e) (push (list 'p (string-trim e) (process-status pr)) log)))))
  (busy 0.4)
  (accept-process-output nil 0.1)
  (princ (format "other-filter %S\n" (reverse log))))
(let* ((log nil)
       (z (make-process :name "z" :command '("sh" "-c" "exit 3") :noquery t :connection-type 'pipe
                        :sentinel (lambda (pr e) (push (list 'z e (process-status pr) (process-exit-status pr)) log))))
       (x (make-process :name "x" :command '("true") :noquery t :connection-type 'pipe
                        :sentinel (lambda (_ e) (push (list 'x e) log) (delete-process z)))))
  (busy 0.4)
  (accept-process-output nil 0.1)
  (princ (format "older-deleted %S\n" (reverse log)))))"##,
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(dolist (how '(process buffer))
  (let* ((log nil)
         (buf (generate-new-buffer "pb"))
         (p (make-process :name "p" :buffer buf :command '("sh" "-c" "exit 3") :noquery t :connection-type 'pipe
                          :sentinel (lambda (pr e) (push (list (string-trim e) (process-status pr) (process-exit-status pr)) log)))))
    (busy 0.4)
    (if (eq how 'process) (delete-process p) (delete-process buf))
    (princ (format "delete-%s %S\n" how (reverse log)))
    (kill-buffer buf)))
(let* ((log nil)
       (p (make-process :name "p" :command '("true") :noquery t :connection-type 'pipe
                        :sentinel (lambda (pp e) (push (list e (process-status pp)) log)))))
  (busy 0.4)
  (continue-process p)
  (princ (format "after-continue %S %S\n" (process-status p) (reverse log)))
  (accept-process-output nil 0.3)
  (princ (format "later %S listed=%S %S\n" (process-status p) (and (memq p (process-list)) t) (reverse log)))
  (delete-process p)
  (princ (format "deleted %S %S\n" (process-status p) (reverse log))))
(dolist (op '(interrupt-process kill-process stop-process continue-process quit-process))
  (let* ((log nil)
         (p (make-process :name "p" :command '("true") :noquery t :connection-type 'pipe
                          :sentinel (lambda (pr e) (push (list e (process-status pr)) log)))))
    (busy 0.4)
    (princ (format "%s status=%S r=%S log=%S" op (process-status p)
                   (condition-case err (processp (funcall op p)) (error err)) (reverse log)))
    (accept-process-output nil 0.1)
    (princ (format " later=%S %S\n" (process-status p) (reverse log)))
    (delete-process p)))
(let* ((log nil)
       (b (generate-new-buffer "b"))
       (q (make-process :name "q" :buffer b :command '("true") :noquery t :connection-type 'pipe
                        :sentinel (lambda (_ e) (push (list 'q e) log))))
       (pp (make-pipe-process :name "pp" :buffer b :noquery t
                              :sentinel (lambda (_ e) (push (list 'pp e) log)))))
  (busy 0.4)
  (princ (format "kill-buffer %S\n" (condition-case err (kill-buffer b) (error err))))
  (princ (format "log %S live=%S\n" (reverse log) (buffer-live-p b)))))"##,
        r##"(progn
(let* ((log nil) p
       (m (make-mutex)) (cv (make-condition-variable m)) (go nil)
       (th (make-thread
            (lambda ()
              (setq p (make-process :name "tp" :command '("sh" "-c" "read l; echo x") :noquery t :connection-type 'pipe
                                    :filter (lambda (_ s) (push (list 'out s (thread-name (current-thread))) log))
                                    :sentinel (lambda (_ e) (push (list 'sen e (thread-name (current-thread))) log))))
              (with-mutex m (while (not go) (condition-wait cv)))
              (push 'thread-done log))
            "T")))
  (while (not p) (sleep-for 0.05))
  ;; The child ends at its input's end, so after make-process has
  ;; returned in T (a SIGCHLD during it is GNU's to lose: handled on
  ;; this thread, where T's block_child_signal does not reach, before
  ;; p->alive).  Then wait until the SIGCHLD handler has reaped it (its
  ;; /proc entry goes with the reap); the bound is only against a hang.
  (process-send-eof p)
  (let ((proc (format "/proc/%d" (process-id p))) (end (+ (float-time) 30)))
    (while (and (file-exists-p proc) (< (float-time) end))))
  (accept-process-output nil 0.3)
  (princ (format "main-wait %S %S\n" (reverse log) (memq p (process-list))))
  (with-mutex m (setq go t) (condition-notify cv t))
  (thread-join th)
  (princ (format "after %S thread=%S\n" (reverse log) (process-thread p)))))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn a_sentinels_or_a_filters_error_is_caught_as_exec_sentinel_does() {
    // exec_sentinel's and read_process_output's internal_condition_case_1
    // with handlers `error' (none when `debug-on-error' is set, the error
    // then reaching the caller's condition-case): every signal caught, a
    // quit with them, given to cmd_error_internal with "error in process
    // sentinel: " or "error in process filter: ", which in batch prints it
    // and kills Emacs with status 255; delete-process's own status_notify
    // as well.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((debug-on-error t)
       (p (make-process :name "a" :command '("true") :noquery t :connection-type 'pipe :sentinel (lambda (_ e) (error "boom %s" e)))))
  (busy 0.3)
  (princ (format "debug %S\n" (condition-case err (accept-process-output nil 0.2) (error (list 'caught err))))))
(let* ((p (make-process :name "q" :command '("sh" "-c" "echo x; sleep 1") :noquery t :connection-type 'pipe
                        :filter (lambda (_ s) (signal 'quit nil)))))
  (busy 0.3)
  (princ (format "quit %S\n" (condition-case err (accept-process-output nil 0.2) (quit (list 'quit err)))))
  (delete-process p))
(let* ((p (make-process :name "b" :command '("true") :noquery t :connection-type 'pipe :sentinel (lambda (_ e) (princ (format "b %S\n" e)))))
       (q (make-process :name "c" :command '("sh" "-c" "echo y") :noquery t :connection-type 'pipe
                        :filter (lambda (_ s) (error "fboom %s" s)))))
  (busy 0.3)
  (accept-process-output nil 0.2)
  (princ "after\n")))"##,
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((p (make-process :name "a" :command '("sleep" "5") :noquery t :connection-type 'pipe :sentinel (lambda (_ e) (error "boom2 %s" e)))))
  (princ (format "del %S\n" (condition-case err (delete-process p) (error (list 'caught err)))))
  (princ "after\n")))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[test]
fn the_wait_reads_its_channels_as_wait_reading_process_output_does() {
    // process.c:wait_reading_process_output: one select over every channel
    // this thread may watch, the ready ones handled in descriptor order
    // from last_read_channel + 1, a channel's read before its connect, and
    // no other channel read after one that read something until the next
    // select; a server's readiness accepts one connection; a connection's
    // end is reported by status_notify; WAIT_PROC's own reads, and what a
    // nested wait read of its output (p->nbytes_read), make the value of
    // `accept-process-output'; a server is no running process to wait for.
    // A thread's wait selects on a process another thread made (only
    // `set-process-thread' locks a descriptor); JUST-THIS-ONE reads no
    // channel delete_read_fd took out (a stopped connection's, a filter of
    // t's); a positive timeout however small runs one pass; Fsleep_for
    // decodes its arguments as GNU's does; and a timed `read-event' ends
    // when a filter sets `quit-flag'.  p2 sleeps after its output: once a
    // read of WAIT_PROC sets wait to MINIMUM, the next select finds a child
    // that has just written and is exiting either still running (the wait
    // returns) or reaped (status_notify runs its sentinel first), a race in
    // GNU's loop as in Emaxx's.  Which thread's wait runs the sentinel of
    // the child the other thread made, and so where it falls in the log,
    // is a race in GNU (under load its main thread's sleeps pass it by
    // now and then), so the threads probe compares the log's entries, not
    // their order.
    let corpus = Corpus::new();
    for program in [
        r##";;; -*- lexical-binding: t -*-
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((log nil)
       (mk (lambda (n) (make-process :name n :command (list "sh" "-c" (format "printf '%s1 '; sleep 0.2; printf '%s2 '; sleep 3" n n))
                                     :connection-type 'pipe :noquery t
                                     :filter (lambda (_ s) (push (list n s) log)))))
       (a (funcall mk "a")) (b (funcall mk "b")) (c (funcall mk "c")))
  (busy 0.1)
  (princ (format "apo1 %S %S\n" (accept-process-output nil 0.05) (reverse log)))
  (busy 0.3)
  (princ (format "apo2 %S %S\n" (accept-process-output nil 0.05) (reverse log)))
  (mapc #'delete-process (list a b c)))
(let* ((log nil)
       (mk (lambda (n) (make-process :name n :command (list "sh" "-c" (format "printf '%s1 '; sleep 0.2; printf '%s2 '; sleep 3" n n))
                                     :connection-type 'pipe :noquery t
                                     :filter (lambda (_ s) (push (list n s) log)))))
       (a (funcall mk "a")) (b (funcall mk "b")))
  (busy 0.1)
  (princ (format "jto %S %S\n" (accept-process-output b 0.05 nil t) (reverse log)))
  (princ (format "jto2 %S %S\n" (accept-process-output b 0.05) (reverse log)))
  (mapc #'delete-process (list a b)))
(let* ((log nil)
       (pp (make-pipe-process :name "pp" :noquery t
                              :filter (lambda (_ s) (push (list 'err (string-trim s)) log))
                              :sentinel (lambda (_ e) (push (list 'pp (string-trim e)) log))))
       (p (make-process :name "p" :command '("sh" "-c" "echo e1 >&2; echo o1; echo e2 >&2; echo o2") :stderr pp :noquery t :connection-type 'pipe
                        :filter (lambda (_ s) (push (list 'out (string-trim s)) log))
                        :sentinel (lambda (_ e) (push (list 'p (string-trim e)) log)))))
  (busy 0.4)
  (princ (format "status %S %S\n" (process-status p) (process-status pp)))
  (princ (format "stderr-wait %S %S\n" (accept-process-output pp 0.1) (reverse log))))
(let* ((log nil)
       (q (make-process :name "q2" :command '("true") :noquery t :sentinel (lambda (_p e) (push (list 'q e) log))))
       (p (make-process :name "p2" :command '("sh" "-c" "sleep 0.3; echo hi; sleep 1") :noquery t :filter (lambda (_p s) (push (list 'pout s) log)) :sentinel (lambda (_p e) (push (list 'p e) log)))))
  (busy 0.2)
  (princ (format "%S\n" (list (accept-process-output p 2 nil t) (reverse log) (accept-process-output p 2 nil t) (reverse log)))))
(princ "end\n")"##,
        r##";;; -*- lexical-binding: t -*-
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((log nil)
       (srv (make-network-process :name "srv" :server t :host "127.0.0.1" :service t :noquery t
                                  :sentinel (lambda (_ e) (push (list 'srv (car (split-string e " from"))) log))))
       (ok (make-network-process :name "ok" :host "127.0.0.1" :service (process-contact srv :service) :nowait t :noquery t
                                 :sentinel (lambda (_ e) (push (list 'ok (string-trim e)) log)))))
  (busy 0.3)
  (accept-process-output nil 0.2)
  (princ (format "connect-and-accept %S\n" (reverse log)))
  (mapc #'delete-process (process-list)))
(let ((srv (make-network-process :name "srv" :server t :service t :host 'local :noquery t)))
  (let ((t0 (float-time)))
    (princ (format "server-wait %S %s\n" (accept-process-output srv 0.3) (if (< (- (float-time) t0) 0.2) "fast" "slow"))))
  (delete-process srv))
(let* ((log nil)
       (srv (make-network-process :name "s2" :server t :service t :host 'local :noquery t
              :filter (lambda (p s) (push (list 'srv-in s) log) (process-send-string p "bye") (delete-process p))
              :sentinel (lambda (_p e) (push (list 'srv-sen (car (split-string e " from"))) log))))
       (cl (make-network-process :name "c2" :host 'local :service (process-contact srv :service) :noquery t
              :filter (lambda (_p s) (push (list 'cl-in s) log))
              :sentinel (lambda (_p e) (push (list 'cl-sen e) log)))))
  (process-send-string cl "hi")
  (accept-process-output nil 0.3)
  (accept-process-output nil 0.3)
  (princ (format "net %S\n" (reverse log)))
  (delete-process srv))
(let* ((log nil) p
       (m (make-mutex)) (cv (make-condition-variable m)) (go nil)
       (th (make-thread
            (lambda ()
              (setq p (make-process :name "tp" :command '("true") :noquery t :connection-type 'pipe
                                    :sentinel (lambda (_ e) (push (list 'tp (string-trim e)) log))))
              (with-mutex m (while (not go) (condition-wait cv)))
              (push (list 'thread-wait (accept-process-output nil 0.3)) log))
            "T")))
  (while (not p) (sleep-for 0.05))
  (busy 0.4)
  (make-process :name "mp" :command '("true") :noquery t :connection-type 'pipe
                :sentinel (lambda (_ e) (push (list 'mp (string-trim e)) log)))
  (busy 0.3)
  (accept-process-output nil 0.2)
  (with-mutex m (setq go t) (condition-notify cv t))
  (thread-join th)
  (princ (format "threads %S\n" (sort log (lambda (a b) (string< (prin1-to-string a) (prin1-to-string b)))))))
(princ "end\n")"##,
        r##";;; -*- lexical-binding: t -*-
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((done nil)
       (p (make-process :name "srv" :command '("sh" "-c" "sleep 0.1; echo ready; sleep 30") :connection-type 'pipe :noquery t
                        :filter (lambda (_ s) (setq done (string-trim s)))))
       (t0 (float-time))
       (th (make-thread (lambda () (while (and (not done) (< (- (float-time) t0) 3)) (accept-process-output nil 0.1))) "worker")))
  (thread-join th)
  (princ (format "worker done=%S %s\n" done (if (< (- (float-time) t0) 1) "soon" "late")))
  (delete-process p))
(let* ((log nil) (srvconn nil)
       (srv (make-network-process :name "srv" :server t :service t :host 'local :noquery t
              :sentinel (lambda (p _e) (setq srvconn p))))
       (cl (make-network-process :name "cl" :host 'local :service (process-contact srv :service) :noquery t
              :filter (lambda (_p s) (push (list 'cl-in s) log)))))
  (while (not srvconn) (accept-process-output nil 0.05))
  (stop-process cl)
  (process-send-string srvconn "hello")
  (busy 0.1)
  (princ (format "stopped jto %S %S\n" (accept-process-output cl 0.2 nil t) log))
  (continue-process cl)
  (princ (format "continued %S %S\n" (accept-process-output cl 0.2) log))
  (setq log nil)
  (set-process-filter cl t)
  (process-send-string srvconn "again")
  (busy 0.1)
  (princ (format "filter-t jto %S %S\n" (accept-process-output cl 0.2 nil t) log))
  (set-process-filter cl (lambda (_p s) (push (list 'cl-in2 s) log)))
  (princ (format "filter back %S %S\n" (accept-process-output cl 0.2) log))
  (delete-process cl) (delete-process srv))
(dolist (form '((sleep-for 1e-6) (sleep-for 1e-10) (accept-process-output nil 1e-9) (sit-for 1e-6)))
  (let ((ran nil))
    (run-at-time 0 nil (lambda () (setq ran t)))
    (eval form t)
    (princ (format "%S timer-ran=%S\n" form ran))))
(dolist (args '(("x") (0.1 1.5) (0 -100) (nil)))
  (princ (format "sleep-for %S %S\n" args (condition-case e (apply #'sleep-for args) (error e)))))
(let* ((t0 (float-time))
       (p (make-process :name "q" :command '("sh" "-c" "sleep 0.1; echo a; sleep 2") :connection-type 'pipe :noquery t
                        :filter (lambda (_ _s) (setq quit-flag t)))))
  (princ (format "read-event %S %s\n" (condition-case nil (progn (read-event nil nil 1) 'after) (quit 'quit))
                 (if (< (- (float-time) t0) 0.5) "soon" "late")))
  (setq quit-flag nil)
  (delete-process p))
(princ (format "read-event x %S\n" (read-event nil nil -1)))
(princ "end\n")"##,
    ] {
        let file = corpus.write("wait.el", program);
        assert_same(&corpus, &["--batch", "-Q", "-l", &file]);
    }
}

#[test]
fn the_processes_at_exit_are_shut_down_as_shut_down_emacs_does() {
    // emacs.c:shut_down_emacs after `kill-emacs-hook': inhibit_sentinels
    // set, then kill_buffer_processes (Qnil) walking Vprocess_alist, each
    // network, serial or pipe connection given to Fdelete_process, whose
    // status_notify reads the output of the other processes that changed
    // (their filters run, their sentinels do not), and each subprocess
    // whose channel is open sent SIGHUP; emacs_gnutls_deinit's message for
    // a TLS connection.  Then kill-buffer's kill_buffer_processes, whose
    // FOR_EACH_PROCESS follows the cdr of a cell its deletion took off the
    // alist to a connection a sentinel deleted, deleting it again.  A
    // filter that runs during the shutdown sees `inhibit-redisplay' t, and
    // one whose error, in batch, kills Emacs during a fatal signal's
    // shutdown ends it with that `kill-emacs''s status.
    let resources = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../emacs/test/lisp/net/network-stream-resources");
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(defvar srv (make-network-process :name "srv" :server t :service t :host 'local :noquery t
  :sentinel (lambda (_p e) (princ (format "srv-sentinel %S\n" e)))))
(defvar cl (make-network-process :name "cl" :host 'local :service (process-contact srv :service) :noquery t
  :sentinel (lambda (_p e) (princ (format "cl-sentinel %S\n" e)))))
(accept-process-output nil 0.3)
(defvar pp (make-pipe-process :name "pp" :noquery t :sentinel (lambda (_p e) (princ (format "pp-sentinel %S\n" e)))))
(defvar ch (make-process :name "ch" :command '("sh" "-c" "echo out1; exit 4") :noquery t :connection-type 'pipe
  :sentinel (lambda (_p e) (princ (format "ch-sentinel %S\n" e)))
  :filter (lambda (_p s) (princ (format "ch-filter %S %S\n" s (length (process-list)))))))
(defvar sl (make-process :name "sl" :command '("sh" "-c" "trap '' HUP; sleep 5") :noquery t :connection-type 'pipe
  :sentinel (lambda (_p e) (princ (format "sl-sentinel %S\n" e)))))
(busy 0.5)
(add-hook 'kill-emacs-hook (lambda () (princ (format "hook %S\n" (mapcar #'process-status (list srv cl pp ch sl))))))
(kill-emacs 0))"##
            .to_string(),
        r##"(progn
(defvar pp (make-pipe-process :name "pp" :noquery t :filter (lambda (_p s) (princ (format "pp-filter %S\n" s)))
  :sentinel (lambda (_p e) (princ (format "pp-sentinel %S\n" e)))))
(defvar ch (make-process :name "ch" :command '("sh" "-c" "echo out1; exit 4") :noquery t :connection-type 'pipe
  :sentinel (lambda (_p e) (princ (format "ch-sentinel %S\n" e)))
  :filter (lambda (_p s) (princ (format "ch-filter %S %S\n" s (mapcar #'process-name (process-list)))))))
(defvar ch2 (make-process :name "ch2" :command '("sh" "-c" "echo out2; exit 5") :noquery t :connection-type 'pipe
  :sentinel (lambda (_p e) (princ (format "ch2-sentinel %S\n" e)))
  :filter (lambda (_p s) (princ (format "ch2-filter %S %S\n" s (mapcar #'process-name (process-list)))))))
(defvar pp2 (make-pipe-process :name "pp2" :noquery t :sentinel (lambda (_p e) (princ (format "pp2-sentinel %S\n" e)))))
(let ((end (+ (float-time) 0.7))) (while (< (float-time) end)))
(princ (format "before %S\n" (mapcar #'process-status (list ch ch2))))
(princ "end\n"))"##
            .to_string(),
        r##"(progn
(defvar b (get-buffer-create "B"))
(defvar ch2 (make-process :name "ch2" :command '("sh" "-c" "sleep 0.3; echo out2; exit 5") :noquery t :connection-type 'pipe
  :sentinel (lambda (_p e) (princ (format "ch2-sentinel %S\n" e)))
  :filter (lambda (_p s) (princ (format "ch2-filter %S\n" s)))))
(defvar pb (make-pipe-process :name "pb" :buffer b :noquery t :sentinel (lambda (_p e) (princ (format "pb-sentinel %S\n" e)))))
(defvar pa (make-pipe-process :name "pa" :buffer b :noquery t
  :sentinel (lambda (_p e) (princ (format "pa-sentinel %S\n" e)) (delete-process pb)
              (let ((end (+ (float-time) 0.8))) (while (< (float-time) end)))
              (princ "pa-sentinel-end\n"))))
(kill-buffer b)
(princ (format "after %S\n" (mapcar #'process-name (process-list))))
(accept-process-output nil 0.1)
(princ "end\n"))"##
            .to_string(),
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(defvar pp (make-pipe-process :name "pp" :noquery t))
(defvar ch (make-process :name "ch" :command '("sh" "-c" "sleep 0.2; echo out1; exit 4") :noquery t :connection-type 'pipe
  :filter (lambda (_p s) (princ (format "filter %S inhibit-redisplay=%S\n" s inhibit-redisplay)))))
(add-hook 'kill-emacs-hook (lambda () (princ (format "hook inhibit-redisplay=%S\n" inhibit-redisplay))))
(busy 0.5)
(kill-emacs 0))"##
            .to_string(),
        r##"(progn
(defvar shutting nil)
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(defvar pp (make-pipe-process :name "pp" :noquery t))
(defvar ch (make-process :name "ch" :command '("sh" "-c" "sleep 0.3; echo out1; exit 4") :noquery t :connection-type 'pipe
  :filter (lambda (_p s) (message "filter %S" s) (when shutting (error "boom in filter")))))
(defvar pp2 (make-pipe-process :name "pp2" :noquery t))
(add-hook 'kill-emacs-hook (lambda () (message "hook")))
(setq shutting t)
(busy 0.6)
(message "signal")
(signal-process (emacs-pid) 'SIGVTALRM)
(busy 0.5)
(message "end"))"##
            .to_string(),
        r##"(progn
(require 'gnutls)
(defvar srv (start-process "srv" nil "gnutls-serv" "--http" "--x509keyfile" "KEYFILE" "--x509certfile" "CERTFILE" "--port" "PORT"))
(set-process-query-on-exit-flag srv nil)
(sleep-for 1)
(let ((c (open-network-stream "t" nil "127.0.0.1" PORT :type 'plain)))
  (set-process-query-on-exit-flag c nil)
  (set-process-sentinel c (lambda (_p e) (princ (format "sentinel %S\n" e))))
  (princ (format "boot %S\n" (gnutls-boot c 'gnutls-x509pki '(:hostname "localhost" :priority "NORMAL:%NO_SHUFFLE_EXTENSIONS" :loglevel 2)))))
(add-hook 'kill-emacs-hook (lambda () (princ "hook\n") (signal-process srv 'SIGTERM)))
(princ "end\n"))"##
            .replace("KEYFILE", &resources.join("key.pem").display().to_string())
            .replace("CERTFILE", &resources.join("cert.pem").display().to_string())
            .replace("PORT", &own_port(1).to_string()),
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", &program]);
    }
}

#[test]
fn gnutls_boot_verifies_and_logs_as_gnutls_c_does() {
    // gnutls.c:gnutls_verify_boot against a gnutls-serv holding GNU's own
    // test certificate: gnutls_certificate_verify_peers2's status and
    // gnutls_x509_crt_check_hostname's mismatch kept apart
    // (p->gnutls_extra_peer_verification), each `:verify-error' choice,
    // the boot's error codes and init stages, `gnutls-peer-status''s
    // warnings and certificate, and the "gnutls.c: [LEVEL] (Emacs) ..."
    // messages GNUTLS_LOG makes at `:loglevel' 1, emacs_gnutls_deinit's
    // among them.
    let resources = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../emacs/test/lisp/net/network-stream-resources");
    let program = r##"(progn
(require 'gnutls)
(defun show (tag form) (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defvar srv (start-process "srv" nil "gnutls-serv" "--http" "--x509keyfile" "KEYFILE" "--x509certfile" "CERTFILE" "--port" "PORT"))
(sleep-for 1)
(dolist (host '("localhost" "example.org"))
  (dolist (ve '(nil t (:hostname) (:trustfiles)))
    (show (format "%s %S" host ve)
          (lambda ()
            (let ((c (open-network-stream "t" nil "127.0.0.1" PORT :type 'plain)))
              (prog1 (condition-case e
                         (progn (gnutls-negotiate :process c :hostname host :verify-error ve :trustfiles '("CERTFILE"))
                                (let ((st (gnutls-peer-status c)))
                                  (list (plist-get st :warnings) (gnutls-peer-status-warning-describe :no-host-match)
                                        (plist-get (plist-get st :certificate) :subject))))
                       (error (list 'ERR e)))
                (delete-process c)))))))
(dolist (params (list '(:hostname "localhost" :trustfiles ("/nonexistent/ca.pem"))
                      '(:hostname "localhost" :trustfiles (5))
                      '(:hostname "localhost" :crlfiles ("/nonexistent/crl.pem"))
                      '(:hostname "localhost" :priority "BOGUS")
                      '(:hostname "localhost" :keylist (("/nonexistent/k" "/nonexistent/c")))
                      '(:hostname "localhost" :verify-error t)
                      '(:hostname "example.org" :verify-error (:hostname) :trustfiles ("CERTFILE"))))
  (let ((c (open-network-stream "t" nil "127.0.0.1" PORT :type 'plain)))
    (princ (format "%S -> %S stage %S\n" params
                   (condition-case e (gnutls-boot c 'gnutls-x509pki params) (error (list 'ERR e)))
                   (gnutls-get-initstage c)))
    (princ (format "   status %S\n" (plist-get (gnutls-peer-status c) :warnings)))
    (delete-process c)))
(let ((c (open-network-stream "t" nil "127.0.0.1" PORT :type 'plain)))
  (princ (format "boot1 %S\n" (condition-case e (gnutls-boot c 'gnutls-x509pki (list :hostname "example.org" :trustfiles '("CERTFILE") :loglevel 1 :verify-flags 'bogus)) (error (list 'ERR e)))))
  (princ (format "deinit %S\n" (gnutls-deinit c)))
  (delete-process c))
(delete-process srv))"##
        .replace("KEYFILE", &resources.join("key.pem").display().to_string())
        .replace("CERTFILE", &resources.join("cert.pem").display().to_string())
        .replace("PORT", &own_port(0).to_string());
    let corpus = Corpus::new();
    assert_same(&corpus, &["--batch", "-Q", "--eval", &program]);
}

#[test]
fn every_change_of_a_childs_status_is_notified() {
    // handle_child_signal's stop (WUNTRACED) and continue (WCONTINUED) as
    // new ticks for status_notify: "stopped (signal)\n" with the stop
    // signal as the exit status, "run" for a continue, changes between two
    // notifications gathered into one; continue-process's own `run' and
    // status_notify, then the kernel's WCONTINUED as another change; an
    // accept-process-output on a stopped child ending at once; another
    // process's stop notified during a wait on the first.  Then
    // status_message of a signal's end that dumped core, and a continue
    // `signal-process' sent, which GNU learns from the child's SIGCHLD.
    let corpus = Corpus::new();
    for program in [
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(dolist (ct '(pipe pty))
  (let* ((log nil)
         (p (make-process :name "s" :command '("sh" "-c" "echo a; sleep 5") :connection-type ct :noquery t
                          :filter (lambda (_p s) (push (list 'out s) log))
                          :sentinel (lambda (pp e) (push (list 'sen e (process-status pp) (process-exit-status pp)) log)))))
    (accept-process-output p 1)
    (signal-process p 'SIGSTOP) (busy 0.3)
    (princ (format "%s stopped %S %S %S\n" ct (process-status p) (process-exit-status p) (reverse log)))
    (accept-process-output nil 0.1)
    (princ (format "%s notified %S\n" ct (reverse log)))
    (continue-process p)
    (princ (format "%s continue-process %S\n" ct (reverse log)))
    (busy 0.3) (accept-process-output nil 0.1)
    (princ (format "%s wcontinued %S\n" ct (reverse log)))
    (signal-process p 'SIGSTOP) (busy 0.1) (signal-process p 'SIGCONT) (busy 0.3)
    (accept-process-output nil 0.1)
    (princ (format "%s coalesced %S\n" ct (reverse log)))
    (signal-process p 'SIGSTOP) (busy 0.3)
    (princ (format "%s apo-on-stopped %S %S\n" ct (accept-process-output p 1) (reverse log)))
    (delete-process p)
    (princ (format "%s deleted %S\n" ct (reverse log)))))
(let* ((log nil)
       (p (make-process :name "p" :command '("sleep" "5") :noquery t :sentinel (lambda (_p e) (push (list 'p e) log))))
       (q (make-process :name "q" :command '("sleep" "5") :noquery t :sentinel (lambda (_p e) (push (list 'q e) log)))))
  (signal-process q 'SIGSTOP) (busy 0.3)
  (princ (format "other %S %S\n" (accept-process-output p 0.1) (reverse log)))
  (signal-process q 'SIGKILL) (busy 0.3) (accept-process-output nil 0.1)
  (princ (format "other-killed %S\n" (reverse log)))
  (delete-process p)))"##,
        r##"(progn
(let* ((log nil) (dir (expand-file-name "cores"))
       (p (progn (make-directory dir t)
                 (make-process :name "c" :command (list "sh" "-c" (concat "ulimit -c unlimited; cd " dir " && exec sleep 5")) :noquery t :connection-type 'pipe
                               :sentinel (lambda (pp e) (push (list e (process-status pp) (process-exit-status pp)) log))))))
  (sleep-for 0.3)
  (signal-process p 'SIGQUIT)
  (while (process-live-p p) (accept-process-output p 0.1))
  (accept-process-output nil 0.1)
  (mapc #'delete-file (directory-files dir t "^core"))
  (princ (format "core %S\n" log)))
(let* ((log nil)
       (p (make-process :name "n" :command '("sh" "-c" "ulimit -c 0; exec sleep 5") :noquery t :connection-type 'pipe
                        :sentinel (lambda (pp e) (push (list e (process-status pp) (process-exit-status pp)) log)))))
  (sleep-for 0.3)
  (signal-process p 'SIGQUIT)
  (while (process-live-p p) (accept-process-output p 0.1))
  (accept-process-output nil 0.1)
  (princ (format "nocore %S\n" log))))"##,
        r##"(progn
(defun busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(let* ((log nil)
       (p (make-process :name "s" :command '("sleep" "5") :connection-type 'pipe :noquery t
                        :sentinel (lambda (_ e) (push e log)))))
  (signal-process p 'SIGSTOP) (busy 0.3) (accept-process-output nil 0.1)
  (princ (format "stopped %S %S\n" (process-status p) log))
  (signal-process p 'SIGCONT)
  (busy 0.3) (accept-process-output nil 0.1)
  (princ (format "cont-later %S %S\n" (process-status p) log))
  (delete-process p)))"##,
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", program]);
    }
}

#[cfg(unix)]
#[test]
fn a_terminal_session_starts_only_where_init_display_does() {
    // dispnew.c:init_display and term.c:init_tty(DEV_TTY, TERM, 1): no
    // TERM, a type terminfo does not know, one that cannot position the
    // cursor and a screen under 3x3 each end the session at once with
    // GNU's text and exit status 1, before anything reaches the screen;
    // standard input that is not a terminal likewise.
    let corpus = Corpus::new();
    let args = ["-nw", "-Q", "--eval", "(kill-emacs 0)"];
    for (term, rows, cols) in [
        (None, 24, 80),
        (Some("emaxx-no-such-terminal"), 24, 80),
        (Some("dumb"), 24, 80),
        (Some("xterm"), 2, 2),
        (Some("xterm"), 2, 80),
    ] {
        let expected = corpus.run_pty(&oracle(), &args, term, rows, cols);
        let actual = corpus.run_pty(emaxx(), &args, term, rows, cols);
        assert_eq!(
            expected.1,
            Some(1),
            "GNU starts with TERM={term:?} at {rows}x{cols}"
        );
        assert_eq!(
            actual, expected,
            "Emaxx (left) and GNU (right) differ for TERM={term:?} at {rows}x{cols}"
        );
    }
    assert_same(&corpus, &args);
}

#[test]
fn read_char_gives_the_input_method_what_keyboard_c_gives_it() {
    // keyboard.c:read_char: `unread-post-input-method-events' first, not
    // given to the input method again; `unread-command-events' and
    // `unread-input-method-events' through `input-method-function' when
    // PREV_EVENT is nil (a key sequence's first event, a `read-event'
    // that inherits it), a character from SPC to 255 but DEL; no event
    // back reads again.  Each list keeps events to spare: a read past
    // them would wait on standard input in GNU too.
    let corpus = Corpus::new();
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn
 (setq input-method-function (lambda (c) (if (eq c ?a) (list ?X c) (if (eq c ?n) nil (list c)))))
 (setq unread-command-events (list ?a ?b ?q ?q ?q))
 (prin1 (list (read-key-sequence nil) unread-post-input-method-events (read-key-sequence nil) (read-key-sequence nil)))
 (terpri)
 (setq unread-command-events (list ?n ?c ?q))
 (prin1 (read-key-sequence nil)) (terpri)
 (setq unread-command-events nil unread-input-method-events (list ?a ?q ?q ?q) unread-post-input-method-events (list ?z))
 (prin1 (list (read-key-sequence nil) (read-key-sequence nil) (read-key-sequence nil))) (terpri)
 (setq unread-input-method-events nil unread-post-input-method-events nil unread-command-events (list ?a ?q))
 (prin1 (list (read-event) unread-command-events unread-post-input-method-events)) (terpri)
 (setq unread-post-input-method-events nil unread-command-events (list ?a ?q))
 (prin1 (list (read-event nil t) (read-event))) (terpri)
 (setq unread-post-input-method-events nil unread-command-events (list ?\s ?\C-a ?\x7f 200 ?q))
 (prin1 (list (read-key-sequence nil) (read-key-sequence nil) (read-key-sequence nil) (read-key-sequence nil))) (terpri))"#,
        ],
    );
}

#[cfg(unix)]
#[test]
fn an_input_method_translates_what_read_char_reads() {
    // keyboard.c:read_char gives a key sequence's first event (and a
    // `read-event' that inherits the input method) to
    // `input-method-function': quail's latin-1-prefix makes ' e an e with
    // acute; the rest of what it returns comes back through
    // `unread-post-input-method-events', not translated again.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "im.el",
        r#"(defvar im-log nil)
(defun im-read () (interactive)
  (push (list 'inherit (read-event nil t)) im-log)
  (push (list 'plain (read-event)) im-log))
(defun im-done () (interactive)
  (push (list 'buffer (buffer-substring-no-properties (point-min) (point-max))
              current-input-method unread-post-input-method-events)
        im-log)
  (with-temp-file (expand-file-name "im.out" command-line-default-directory)
    (insert (format "%S\n" (reverse im-log))))
  (kill-emacs 0))
(global-set-key [f5] #'im-read)
(global-set-key [f6] #'im-done)
(switch-to-buffer "im")
(set-input-method "latin-1-prefix")"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"'"),
        (0.3, b"e"),
        (0.3, b"a"),
        (0.3, b"'"),
        (0.3, b" "),
        (0.3, b"\"o"),
        (0.5, b"\x1b[15~"),
        (0.5, b"'"),
        (0.3, b"a"),
        (0.3, b"'"),
        (0.3, b"a"),
        (0.5, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "im.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "im.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn keystrokes_echo_as_keyboard_c_echoes_them() {
    // keyboard.c's echoing: read_char's echo timer shows a key sequence
    // in progress (help.el's hint appended) once `echo-keystrokes'
    // seconds pass with no input, a prefix command's echo comes from
    // `internal-echo-keystrokes-prefix', a `read-event' inside a command
    // (quoted-insert's) echoes the command's keys and then the key it
    // read, and an error message wiped at the next key lets echoing start
    // again.  An idle timer notes the echo area each time the session goes
    // idle.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "echo.el",
        r#"(defvar echo-log nil)
(run-with-idle-timer 1.6 t
  (lambda ()
    (when (> num-nonmacro-input-events 0)
      (push (current-message) echo-log))
    (when (= (length echo-log) 7)
      (with-temp-file (expand-file-name "echo.out" command-line-default-directory)
        (insert (format "%S\n" (reverse echo-log))))
      (kill-emacs 0))))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x18"),
        (2.4, b"\x07"),
        (2.4, b"\x15"),
        (2.4, b"8"),
        (2.4, b"\x11"),
        (2.4, b"a"),
        (2.4, b"\x18"),
        (0.3, b"4"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "echo.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "echo.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn the_echo_area_is_wiped_as_read_char_wipes_it() {
    // read_char wipes the echo area for an event from the keyboard
    // buffer, running `echo-area-clear-hook' first, and leaves it alone
    // for a keyboard macro's events: a prefix argument's echo stays shown
    // through the command it reads, and a message stays through the
    // commands a macro runs.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "wipe.el",
        r#"(defvar wipe-log nil)
(add-hook 'pre-command-hook
  (lambda () (push (list 'pre this-command (current-message)) wipe-log)))
(add-hook 'post-command-hook
  (lambda () (push (list 'post this-command (current-message)) wipe-log)))
(add-hook 'echo-area-clear-hook
  (lambda () (push (list 'clear (current-message)) wipe-log)))
(defun wipe-macro () (interactive)
  (message "kept")
  (execute-kbd-macro "\C-f\C-f"))
(defun wipe-done () (interactive)
  (with-temp-file (expand-file-name "wipe.out" command-line-default-directory)
    (insert (format "%S\n" (cdr (reverse wipe-log)))))
  (kill-emacs 0))
(global-set-key [f5] #'wipe-macro)
(global-set-key [f6] #'wipe-done)"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x15"),
        (2.4, b"8"),
        (0.3, b"x"),
        (0.5, b"\x1b[15~"),
        (0.8, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "wipe.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "wipe.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_message_ends_echoing_and_times_out_over_the_minibuffer() {
    // xdisp.c's message3 cancels echoing, so a command's message stays
    // shown while the command waits after a key sequence that was being
    // echoed; and command_loop_1 in a minibuffer shows a message over it
    // for `minibuffer-message-timeout' seconds, then clears it and runs
    // `echo-area-clear-hook'.  Timers note the echo area during the waits.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "msg.el",
        r#"(defvar msg-log nil)
(defun msg-note (tag) (push (list tag (current-message)) msg-log))
(add-hook 'echo-area-clear-hook (lambda () (msg-note 'clear)))
(global-set-key "\C-cM" (lambda () (interactive)
  (message "hello")
  (run-at-time 1.5 nil #'msg-note 'waiting)
  (read-event)))
(global-set-key "\C-cN" (lambda () (interactive)
  (let ((set-message-function nil)) (message "hello there"))
  (run-at-time 1.0 nil #'msg-note 'shown)
  (run-at-time 2.8 nil #'msg-note 'timed-out)))
(global-set-key [f6] (lambda () (interactive)
  (with-temp-file (expand-file-name "msg.out" command-line-default-directory)
    (insert (format "%S\n" (reverse msg-log))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x03"),
        (1.5, b"M"),
        (2.2, b"a"),
        (0.5, b"\x1bx"),
        (0.4, b"abc"),
        (0.4, b"\x03N"),
        (3.5, b"\x07"),
        (0.6, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "msg.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "msg.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_help_character_after_a_prefix_runs_prefix_help_command() {
    // read_key_sequence's not_upcase step: an unbound key sequence of two
    // or more keys whose last is the help character (or one of
    // `help-event-list', F1) runs `prefix-help-command', its keys
    // this-command-keys and its echo the sequence's.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "ph.el",
        r#"(defvar ph-log nil)
(defun ph-help () (interactive)
  (push (list 'help (this-command-keys-vector) this-command (current-message)) ph-log))
(setq prefix-help-command #'ph-help)
(add-hook 'pre-command-hook (lambda () (push (list 'pre this-command) ph-log)))
(global-set-key [f7] (lambda () (interactive)
  (with-temp-file (expand-file-name "ph.out" command-line-default-directory)
    (insert (format "%S\n" (reverse ph-log))))
  (kill-emacs 0)))"#,
    );
    // The pause after C-x 4 is well past `echo-keystrokes' (1 s): the
    // prefix is echoed when F1 arrives.
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x18\x08"),
        (0.5, b"\x184"),
        (3.0, b"\x1bOP"),
        (0.5, b"\x03\x08"),
        (0.5, b"\x1b[18~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "ph.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "ph.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_minibuffer_read_and_a_macro_keep_what_the_command_loop_keeps() {
    // minibuf.c's minibuf_save_list gives the reading command back its
    // `current-prefix-arg' and this-command-keys when the read ends, and
    // command_loop_1 and read_key_sequence_vs start each sequence's raw
    // keys empty, so a keyboard macro whose last key begins a Quail
    // translation ends instead of reading its previous keys again.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "mb.el",
        r#"(defvar mb-log nil)
(defun mb-read (s) (interactive (list (read-string "s: ")))
  (push (list 'read s current-prefix-arg (this-command-keys-vector)) mb-log))
(defun mb-macro () (interactive)
  (execute-kbd-macro "ae")
  (push (list 'macro (buffer-string) (this-single-command-raw-keys)) mb-log))
(defun mb-done () (interactive)
  (with-temp-file (expand-file-name "mb.out" command-line-default-directory)
    (insert (format "%S\n" (reverse mb-log))))
  (kill-emacs 0))
(global-set-key [f5] #'mb-read)
(global-set-key [f6] #'mb-macro)
(global-set-key [f7] #'mb-done)
(switch-to-buffer "mb")
(set-input-method "german-postfix")"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x15"),
        (0.3, b"\x1b[15~"),
        (0.3, b"ab"),
        (0.3, b"\r"),
        (0.5, b"\x1b[17~"),
        (0.8, b"\x1b[18~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "mb.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "mb.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_quit_reaches_emacs_alone_not_the_shell_it_runs_under() {
    // sysdep.c:init_sys_modes's narrow_foreground_group: an Emacs started
    // in its shell's process group moves to its own and makes it the
    // terminal's foreground, so the C-g the tty driver turns into SIGINT
    // reaches Emacs alone; reset_sys_modes's widen_foreground_group gives
    // the terminal back to the shell, which goes on.
    let corpus = Corpus::new();
    for binary in [oracle(), emaxx().to_path_buf()] {
        let script = format!(
            "{} -nw -Q --eval '(global-set-key \"Q\" (lambda () (interactive) (kill-emacs 0)))'; echo AFTER rc=$?",
            binary.display()
        );
        let (screen, status) = corpus.run_pty_typing(
            Path::new("/bin/sh"),
            &["-c", &script],
            Some("xterm"),
            24,
            80,
            &[(1.5, b"\x07"), (0.5, b"Q")],
        );
        assert!(
            screen.contains("AFTER rc=0"),
            "{}: the shell did not go on after a C-g: {screen:?}",
            binary.display()
        );
        assert_eq!(status, Some(0), "{}", binary.display());
    }
}

#[cfg(unix)]
#[test]
fn while_no_input_takes_the_key_that_ends_it() {
    // keyboard.c: a key stored inside `while-no-input' sets `quit-flag' to
    // `throw-on-input'; read_char, thrown to with that flag, reads again
    // and returns the key, and the throw comes at the next quit check: the
    // body's read is ended and the key is not run as a command after it.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "wni.el",
        r#"(defvar w-log nil)
(defun w-1 () (interactive) (push (list 'timed (while-no-input (read-event nil nil 3) 'finished)) w-log))
(defun w-2 () (interactive) (push (list 'read (while-no-input (list (read-event) 'after))) w-log))
(defun w-3 () (interactive) (push (list 'key (while-no-input (read-key))) w-log))
(defun w-done () (interactive)
  (push (list 'buffer (buffer-string)) w-log)
  (with-temp-file (expand-file-name "wni.out" command-line-default-directory)
    (insert (format "%S\n" (reverse w-log))))
  (kill-emacs 0))
(global-set-key [f5] #'w-1)
(global-set-key [f6] #'w-2)
(global-set-key [f7] #'w-3)
(global-set-key "Q" #'w-done)
(switch-to-buffer "w")"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (0.5, b"d"),
        (1.0, b"\x1b[17~"),
        (0.5, b"e"),
        (1.0, b"\x1b[18~"),
        (0.5, b"f"),
        (1.0, b"Q"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "wni.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "wni.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn startup_lisp_sees_the_terminal_s_frame_and_writes_to_it() {
    // init_display_interactive gives the initial frame the terminal's size
    // (get_tty_size, else the entry's co and li) before any Lisp runs;
    // `send-string-to-terminal' writes to the terminal, so term/xterm.el's
    // terminal-init-xterm sends its queries and bracketed-paste and focus
    // modes, and `tty-mode-set-strings' and `tty-mode-reset-strings' are
    // sent with the terminal's own modes.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "size.el",
        r#"(with-temp-file (expand-file-name "size.out" command-line-default-directory)
  (insert (format "%S\n" (list (frame-width) (frame-height) (window-height)
                               (terminal-parameter nil 'tty-mode-set-strings)
                               (terminal-parameter nil 'tty-mode-reset-strings)))))
(send-string-to-terminal "<probe>")
(kill-emacs 0)
"#,
    );
    let args = ["-nw", "-Q", "-l", &probe];
    let out = corpus.directory.join("size.out");
    for (rows, cols) in [(30, 100), (0, 0)] {
        let _ = std::fs::remove_file(&out);
        let (expected_screen, expected_status) =
            corpus.run_pty(&oracle(), &args, Some("xterm"), rows, cols);
        let expected = std::fs::read_to_string(&out).ok();
        let _ = std::fs::remove_file(&out);
        let (actual_screen, actual_status) =
            corpus.run_pty(emaxx(), &args, Some("xterm"), rows, cols);
        let actual = std::fs::read_to_string(&out).ok();
        assert!(
            expected.is_some(),
            "GNU's session wrote nothing at {rows}x{cols}"
        );
        assert_eq!(
            actual, expected,
            "Emaxx (left) and GNU (right) differ at {rows}x{cols}"
        );
        assert_eq!(actual_status, expected_status);
        // What Lisp sent, in order, around the terminal's own mode strings.
        let sent = |screen: &str| {
            [
                "\x1b[?1049h",
                "\x1b[>0c",
                "\x1b[?2004h",
                "\x1b[?1004h",
                "<probe>",
                "\x1b[?1004l\x1b[?2004l\x1b[?1l\x1b>",
                "\x1b[?1049l",
            ]
            .iter()
            .map(|piece| screen.find(piece))
            .collect::<Vec<_>>()
        };
        let expected_order = sent(&expected_screen);
        assert!(
            expected_order.iter().all(Option::is_some)
                && expected_order.windows(2).all(|pair| pair[0] < pair[1]),
            "GNU's terminal output: {expected_screen:?}"
        );
        let actual_order = sent(&actual_screen);
        assert!(
            actual_order.iter().all(Option::is_some)
                && actual_order.windows(2).all(|pair| pair[0] < pair[1]),
            "Emaxx's terminal output: {actual_screen:?}"
        );
    }
    // In batch the initial terminal's output is stdout, in order with
    // `princ''s buffered text; TERMINAL is decoded before STRING is
    // checked.
    assert_same(
        &corpus,
        &[
            "--batch",
            "-Q",
            "--eval",
            r#"(progn (princ "a") (send-string-to-terminal "b\n") (princ "c")
  (send-string-to-terminal (string 233 10))
  (send-string-to-terminal "\351\n" (frame-terminal))
  (princ (format "%S %S %S\n"
    (condition-case e (send-string-to-terminal 1) (error e))
    (condition-case e (send-string-to-terminal 1 'foo) (error e))
    (send-string-to-terminal ""))))"#,
        ],
    );
}

#[cfg(unix)]
#[test]
fn a_small_terminal_s_frame_keeps_the_terminal_s_size() {
    // A frame on a terminal narrower or shorter than its windows need has
    // the size adjust_frame_size gives the terminal's (init_display takes
    // anything from 3x3), after the first redisplay as before it; a
    // window too small to show is still displayed without error.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "small.el",
        r#"(run-with-timer 1 nil
  (lambda ()
    (with-temp-file (expand-file-name "small.out" command-line-default-directory)
      (insert (format "%S\n" (list (frame-width) (frame-height) (window-width)
                                   (window-height) (window-body-height)))))
    (kill-emacs 0)))
"#,
    );
    let args = ["-nw", "-Q", "-l", &probe];
    let out = corpus.directory.join("small.out");
    for (rows, cols) in [(3, 3), (24, 5), (5, 24), (3, 80), (24, 9)] {
        let _ = std::fs::remove_file(&out);
        let (_, expected_status) = corpus.run_pty(&oracle(), &args, Some("xterm"), rows, cols);
        let expected = std::fs::read_to_string(&out).ok();
        let _ = std::fs::remove_file(&out);
        let (_, actual_status) = corpus.run_pty(emaxx(), &args, Some("xterm"), rows, cols);
        let actual = std::fs::read_to_string(&out).ok();
        assert!(
            expected.is_some(),
            "GNU's session wrote nothing at {rows}x{cols}"
        );
        assert_eq!(
            actual, expected,
            "Emaxx (left) and GNU (right) differ at {rows}x{cols}"
        );
        assert_eq!(actual_status, expected_status, "at {rows}x{cols}");
    }
}

#[cfg(unix)]
#[test]
fn a_terminal_supports_the_face_attributes_its_entry_and_nc_allow() {
    // xfaces.c:tty_supports_face_attributes_p on a tty frame, whatever its
    // colors: the attributes a tty never shows, a weight, slant,
    // underline, inverse video or strike-through the default face lacks
    // (term.c:tty_capable_p of the entry's strings and NC, a plain
    // underline needing the styled one too), and colors near what they
    // name, apart from the default's and from each other as their standard
    // values are; under each `tty-color-mode'.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "supports.el",
        r##"(defvar sup-attrs
  '((:underline t) (:weight bold) (:inverse-video t) (:slant italic) (:foreground "red") (:weight light)
    (:strike-through t) (:underline (:style wave)) (:underline (:style foo)) (:underline "red")
    (:background "blue") (:foreground "red" :background "blue") (:weight bold :inverse-video t)
    (:slant oblique) (:slant normal) (:weight normal) (:family "x") (:box t) (:overline t) (:height 2.0)
    (:foreground "#ff0001") (:foreground "#123456") (:foreground "white") (:background "black")
    (:foreground "nosuchcolor") (:weight semi-bold) (:weight ultra-light) (:inverse-video nil)
    (:underline nil) (:foreground "red" :background "red") (:foreground "yellow" :background "white")
    bold italic underline (:inherit bold) (:weight bold :underline t) (:foreground "unspecified-fg")))
(defun sup-note (tag)
  (list tag (tty-display-color-cells)
        (mapcar (lambda (a) (if (display-supports-face-attributes-p a) 1 0)) sup-attrs)))
(run-with-timer 1 nil
  (lambda ()
    (let ((r (list (sup-note 'start))))
      (dolist (mode '(never 8 nil))
        (set-frame-parameter nil 'tty-color-mode mode)
        (redisplay t)
        (push (sup-note mode) r))
      (tty-no-underline)
      (push (sup-note 'no-underline) r)
      (with-temp-file (expand-file-name "supports.out" command-line-default-directory)
        (insert (format "%S\n" (nreverse r)))))
    (kill-emacs 0)))
"##,
    );
    let args = ["-nw", "-Q", "-l", &probe];
    let out = corpus.directory.join("supports.out");
    for term in [
        "vt100",
        "xterm-256color",
        "linux",
        "cons25",
        "screen",
        "xterm",
    ] {
        let _ = std::fs::remove_file(&out);
        let (_, expected_status) = corpus.run_pty(&oracle(), &args, Some(term), 24, 80);
        let expected = std::fs::read_to_string(&out).ok();
        let _ = std::fs::remove_file(&out);
        let (_, actual_status) = corpus.run_pty(emaxx(), &args, Some(term), 24, 80);
        let actual = std::fs::read_to_string(&out).ok();
        assert!(
            expected.is_some(),
            "GNU's session wrote nothing under TERM={term}"
        );
        assert_eq!(
            actual, expected,
            "Emaxx (left) and GNU (right) differ under TERM={term}"
        );
        assert_eq!(actual_status, expected_status, "TERM={term}");
    }
}

#[test]
fn a_terminal_s_colors_are_its_terminfo_entry_s_and_its_color_mode_s() {
    // init_tty takes the colors from the entry: none without op, else Co
    // (or the 24-bit forms); `tty-color-mode' is set up by the redisplay
    // that next shows the frame (set_tty_color_mode), `never' turning
    // colors off, 8 the ANSI eight, nil the entry's again, each change
    // recomputing the faces.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "colors.el",
        r#"(run-with-timer 1 nil
  (lambda ()
    (let ((r (list (display-color-cells) (tty-display-color-p)
                   (face-attribute 'font-lock-comment-face :foreground nil t))))
      (dolist (mode '(never 8 ansi8 nil 256 always no))
        (set-frame-parameter nil 'tty-color-mode mode)
        (push (list mode (display-color-cells)) r)
        (redisplay t)
        (push (list mode (display-color-cells) (tty-display-color-p)
                    (face-attribute 'font-lock-comment-face :foreground nil t))
              r))
      (with-temp-file (expand-file-name "colors.out" command-line-default-directory)
        (insert (format "%S\n" (nreverse r)))))
    (kill-emacs 0)))
"#,
    );
    let args = ["-nw", "-Q", "-l", &probe];
    let out = corpus.directory.join("colors.out");
    for term in [
        "xterm",
        "xterm-256color",
        "vt100",
        "linux",
        "screen",
        "ansi",
        "tmux-256color",
    ] {
        let _ = std::fs::remove_file(&out);
        let (_, expected_status) = corpus.run_pty(&oracle(), &args, Some(term), 24, 80);
        let expected = std::fs::read_to_string(&out).ok();
        let _ = std::fs::remove_file(&out);
        let (_, actual_status) = corpus.run_pty(emaxx(), &args, Some(term), 24, 80);
        let actual = std::fs::read_to_string(&out).ok();
        assert!(
            expected.is_some(),
            "GNU's session wrote nothing under TERM={term}"
        );
        assert_eq!(
            actual, expected,
            "Emaxx (left) and GNU (right) differ under TERM={term}"
        );
        assert_eq!(actual_status, expected_status, "TERM={term}");
    }
}

#[cfg(unix)]
#[test]
fn the_terminal_is_read_as_keyboard_c_reads_it() {
    // keyboard.c with interrupt_input: the terminal's SIGIO leaves
    // process_pending_signals to read what it has (handle_async_input's
    // gobble_input) at the next quit check, so a C-g typed while a
    // command runs is handle_interrupt's quit, and any other key inside
    // `while-no-input' its throw; a key typed while a command computes is
    // pending when it asks.  The command loop's and the readers' waits
    // are kbd_buffer_get_event's wait_reading_process_output with READ_KBD
    // -1: a key ends `sit-for' and a timed `read-event', a C-g ends a
    // `read-event' as the quit character (the quit coming at the next
    // check), and timers and process output run while the loop waits.
    // The keys typed around a C-g that quits a busy command are read after
    // it: GNU's controlling tty gives the C-g as SIGINT, the keys before it
    // already read, those after it read later.  A function key's bytes are
    // `read-event''s as the terminal sends them; read_key_sequence's
    // `input-decode-map' makes them the key.
    let corpus = Corpus::new();
    let probe = corpus.write("tty.el", PROBE);
    let f = |n: u8| -> Vec<u8> { format!("\x1b[{n}~").into_bytes() };
    // The steps typed while a command runs are `busy': k-loop's C-g,
    // k-wni's and k-pending's key, k-typeahead's keys.
    let input: Vec<(f64, Vec<u8>)> = vec![
        (0.0, f(15)),
        (busy(0.5), b"\x07".to_vec()),
        (0.5, f(17)),
        (busy(0.5), b"x".to_vec()),
        (3.0, f(18)),
        (0.3, b"a".to_vec()),
        (0.5, f(19)),
        (0.5, b"b".to_vec()),
        (0.6, b"\x07".to_vec()),
        (0.5, f(20)),
        (busy(0.2), b"c".to_vec()),
        (1.0, f(21)),
        (1.0, f(23)),
        (busy(0.5), b"xy".to_vec()),
        (busy(0.5), b"\x07ab".to_vec()),
        (4.0, f(24)),
        (0.5, f(15)),
        (1.0, b"Q".to_vec()),
    ];
    let input: Vec<(f64, &[u8])> = input.iter().map(|(p, b)| (*p, b.as_slice())).collect();
    let expected = corpus.run_tty(&oracle(), &probe, "tty.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "tty.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn the_terminal_bytes_are_decoded_as_keyboard_c_decodes_them() {
    // In a UTF-8 locale `set-keyboard-coding-system' makes the terminal's
    // meta mode pass the 8th bit and its keyboard coding UTF-8:
    // read_decoded_event_from_main_queue decodes a character's bytes for
    // read_key_sequence (self-insert, `read-key') and a `read-event' that
    // inherits the input method, while a plain `read-event' takes the
    // bytes as they come.
    let corpus = Corpus::new();
    let probe = corpus.write("utf8.el", UTF8_PROBE);
    let e_acute: &[u8] = b"\xc3\xa9";
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, e_acute),
        (0.3, b"a"),
        (0.3, b"\x1b[15~"),
        (0.5, e_acute),
        (0.5, e_acute),
        (0.3, e_acute),
        (0.3, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "utf8.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "utf8.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

const UTF8_PROBE: &str = r##"(defvar u8-log nil)
(defun u8-read () (interactive)
  (push (list 'raw (read-event)) u8-log)
  (while (let ((e (read-event nil nil 0.3))) (when e (push (list 'raw-more e) u8-log))))
  (push (list 'inherit (read-event nil t)) u8-log)
  (push (list 'key (read-key)) u8-log)
  (push (list 'mode (current-input-mode) (keyboard-coding-system)) u8-log))
(defun u8-done () (interactive)
  (push (list 'buffer (buffer-substring-no-properties (point-min) (point-max))) u8-log)
  (with-temp-file (expand-file-name "utf8.out" command-line-default-directory)
    (insert (format "%S\n" (reverse u8-log))))
  (kill-emacs 0))
(global-set-key [f5] #'u8-read)
(global-set-key [f6] #'u8-done)
(switch-to-buffer "u8")"##;

const PROBE: &str = r##"(defvar k-log nil)
(defun k-busy (s) (let ((end (+ (float-time) s))) (while (< (float-time) end))))
(defun k-loop () (interactive)
  (push (list 'loop (condition-case nil (let ((n 0)) (while t (setq n (1+ n)))) (quit 'quit-caught))) k-log))
(defun k-wni () (interactive)
  (push (list 'wni (while-no-input (k-busy 3) 'finished)) k-log)
  (push (list 'pending (input-pending-p)) k-log))
(defun k-sit () (interactive)
  (let ((t0 (float-time)))
    (push (list 'sit (sit-for 3) (if (< (- (float-time) t0) 1) 'soon 'late)) k-log)))
(defun k-read () (interactive)
  (push (list 'read-timed (read-event nil nil 2)) k-log)
  (push (list 'read-quit (condition-case nil (progn (read-event) 'after) (quit 'quit))) k-log))
(defun k-pending () (interactive)
  (k-busy 1.5)
  (push (list 'pending-after-busy (input-pending-p)) k-log))
(defun k-proc () (interactive)
  (make-process :name "kp" :command '("sh" "-c" "sleep 0.3; echo out") :noquery t :connection-type 'pipe
                :filter (lambda (_ s) (push (list 'filter (string-trim s)) k-log))
                :sentinel (lambda (_ e) (push (list 'sentinel (string-trim e)) k-log)))
  (run-at-time 0.2 nil (lambda () (push 'timer k-log))))
(defun k-typeahead () (interactive)
  (push (list 'typeahead (condition-case nil (k-busy 3) (quit 'quit))) k-log)
  (let (events)
    (while (let ((event (read-event nil nil 0.3))) (when event (push event events))))
    (push (list 'after (nreverse events)) k-log)))
(defun k-raw () (interactive)
  (let (events)
    (push (read-event) events)
    (while (let ((event (read-event nil nil 0.3))) (when event (push event events))))
    (push (list 'raw (nreverse events)) k-log)))
(defun k-done () (interactive)
  (push (list 'buffer (buffer-substring-no-properties (point-min) (point-max))) k-log)
  (with-temp-file (expand-file-name "tty.out" command-line-default-directory)
    (insert (format "%S\n" (reverse k-log))))
  (kill-emacs 0))
(global-set-key [f5] #'k-loop)
(global-set-key [f6] #'k-wni)
(global-set-key [f7] #'k-sit)
(global-set-key [f8] #'k-read)
(global-set-key [f9] #'k-pending)
(global-set-key [f10] #'k-proc)
(global-set-key [f11] #'k-typeahead)
(global-set-key [f12] #'k-raw)
(global-set-key "Q" #'k-done)
(switch-to-buffer "k")"##;

#[test]
fn read_minibuf_binds_its_entry_variables_as_minibuf_c_does() {
    // Fread_from_minibuffer's KEYMAP is get_keymap's (a non-keymap
    // signals), and minibuf.c:read_minibuf's entry: `minibuffer-default'
    // is DEFAULT for the read (M-n's future history inserts it),
    // `inhibit-read-only' nil, and `minibuffer-completing-file-name'
    // bound, a `lambda' left by an outer read nil in this one and t made
    // `lambda'; the contents keep their properties when
    // `minibuffer-allow-text-properties' is non-nil in the minibuffer at
    // the end; Fread_string binds `minibuffer-completion-table' to nil.
    let corpus = Corpus::new();
    let program = corpus.write(
        "rm.el",
        r#"(require 'ert-x)
(defvar rm-iro) (defvar rm-cfn)
(princ (format "%S\n" (list
  (condition-case e (read-from-minibuffer "p" nil 'foo) (error e))
  (ert-simulate-keys (kbd "M-n RET") (read-string "p: " nil nil "dflt"))
  (ert-simulate-keys (kbd "M-n M-n RET") (read-string "p: " nil nil '("d1" "d2")))
  (let ((inhibit-read-only t))
    (ert-simulate-keys (kbd "RET")
      (minibuffer-with-setup-hook (lambda () (setq rm-iro inhibit-read-only)) (read-string "q: ")))
    rm-iro)
  (let ((minibuffer-completing-file-name t))
    (ert-simulate-keys (kbd "RET")
      (minibuffer-with-setup-hook (lambda () (setq rm-cfn minibuffer-completing-file-name)) (read-string "q: ")))
    (list rm-cfn minibuffer-completing-file-name))
  (let ((minibuffer-completing-file-name 'lambda))
    (ert-simulate-keys (kbd "RET")
      (minibuffer-with-setup-hook (lambda () (setq rm-cfn minibuffer-completing-file-name)) (read-string "q: ")))
    (list rm-cfn minibuffer-completing-file-name))
  (ert-simulate-keys (kbd "RET")
    (minibuffer-with-setup-hook (lambda () (insert (propertize "ab" 'face 'bold)) (setq-local minibuffer-allow-text-properties t))
      (read-string "p: ")))
  (ert-simulate-keys (kbd "RET")
    (minibuffer-with-setup-hook (lambda () (insert (propertize "ab" 'face 'bold))) (read-string "p: ")))
  (let ((minibuffer-completion-table '("a" "b")))
    (list (ert-simulate-keys (kbd "RET")
            (minibuffer-with-setup-hook (lambda () (setq rm-cfn minibuffer-completion-table)) (read-string "p: ")))
          rm-cfn
          (ert-simulate-keys (kbd "RET")
            (minibuffer-with-setup-hook (lambda () (setq rm-cfn minibuffer-completion-table)) (read-from-minibuffer "p: ")))
          rm-cfn)))))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn read_buffer_and_read_command_read_as_minibuf_c_does() {
    // minibuf.c:Fread_buffer: `completion-ignore-case' bound from
    // `read-buffer-completion-ignore-case', the default edited into the
    // prompt by `format-prompt' before its colon, `completing-read' over
    // `internal-complete-buffer' (its `buffer' category), and a
    // `read-buffer-function' given no PREDICATE argument when PREDICATE is
    // nil.
    let corpus = Corpus::new();
    let program = corpus.write(
        "rb.el",
        r#"(require 'ert-x)
(defvar rb-log nil)
(let ((read-buffer-completion-ignore-case t))
  (push (ert-simulate-keys (kbd "RET")
          (minibuffer-with-setup-hook
              (lambda () (push (list (minibuffer-prompt) minibuffer-completion-table completion-ignore-case
                                     (completion-metadata-get (completion-metadata "" minibuffer-completion-table nil) 'category))
                               rb-log))
            (read-buffer "Buf: " (get-buffer "*scratch*"))))
        rb-log))
(push (ert-simulate-keys (kbd "RET") (minibuffer-with-setup-hook (lambda () (push (minibuffer-prompt) rb-log)) (read-buffer "Buf:" "x"))) rb-log)
(push (ert-simulate-keys (kbd "RET") (minibuffer-with-setup-hook (lambda () (push (minibuffer-prompt) rb-log)) (read-buffer "Buf" '("y" "z")))) rb-log)
(let ((read-buffer-function (lambda (&rest args) (push (cons 'rbf args) rb-log) "r")))
  (push (read-buffer "P: " nil t) rb-log)
  (push (read-buffer "P: " nil t nil) rb-log)
  (push (read-buffer "P: " "d" nil #'ignore) rb-log))
(princ (format "%S\n" (reverse rb-log)))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    // Fread_command and Fread_variable: a symbol DEFAULT-VALUE's name (t's
    // too), the name read interned.
    let program = corpus.write(
        "rc.el",
        r#"(require 'ert-x)
(princ (format "%S\n" (list
  (ert-simulate-keys (kbd "RET") (read-command "C: " t))
  (ert-simulate-keys (kbd "RET") (read-command "C: " 'forward-char))
  (ert-simulate-keys (kbd "RET") (read-variable "V: " 'fill-column))
  (ert-simulate-keys (kbd "RET") (read-command "C: " "x")))))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn c_stack_overflow_returns_to_the_top_level_without_unwinding() {
    // sysdep.c:handle_sigsegv's siglongjmp to keyboard.c's command_loop:
    // `condition-case' does not catch the overflow, no unwind form runs and
    // no binding is undone; command_loop's init_eval and top_level_1 again,
    // `normal-top-level' showing internal--top-level-message, and then the
    // batch session's command_loop_2, which waits (a timer ends it).  The
    // depth reached differs (Rust frames are not C's), so only its size is
    // compared.  The children inherit the stack limit emacs.c raised.
    let corpus = Corpus::new();
    let program = corpus.write(
        "so.el",
        r#"(setq max-lisp-eval-depth 10000000)
(defvar so-v 'outer)
(defvar so-log nil)
(add-hook 'kill-emacs-hook
          (lambda ()
            (princ (format "hook %S %S %S %S\n" (integerp so-v) (and (integerp so-v) (> so-v 1000))
                           (recursion-depth) so-log)
                   #'external-debugging-output)))
(defun so-f (n) (let ((so-v n)) (unwind-protect (1+ (so-f (1+ n))) (setq so-log 'ran))))
(run-at-time 2 nil (lambda () (kill-emacs 7)))
(message "before")
(condition-case e (so-f 0) (error (message "caught %S" e)))
(message "after %S" so-v)"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    let program = corpus.write(
        "ulimit.el",
        r#"(princ (shell-command-to-string "ulimit -s"))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[cfg(unix)]
#[test]
fn c_stack_overflow_in_a_terminal_command_returns_to_its_command_loop() {
    // A command that recurses past the C stack: handle_sigsegv's
    // siglongjmp to command_loop, which shows "Re-entering top level after
    // C stack overflow" at the top level and reads the next command, the
    // command's binding of so-v not undone.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "so.el",
        r#"(setq max-lisp-eval-depth 10000000)
(defvar so-v 'outer)
(defvar so-log nil)
(defun so-f (n) (let ((so-v n)) (1+ (so-f (1+ n)))))
(add-hook 'echo-area-clear-hook (lambda () (push (list 'clear (current-message)) so-log)))
(global-set-key [f5] (lambda () (interactive) (so-f 0)))
(global-set-key [f6]
  (lambda () (interactive)
    (push (list (current-message) (integerp so-v) (recursion-depth)) so-log)
    (with-temp-file (expand-file-name "so.out" command-line-default-directory)
      (insert (format "%S\n" so-log)))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~"), (4.0, b"\x1b[17~")];
    let expected = corpus.run_tty(&oracle(), &probe, "so.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "so.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn c_stack_overflow_leaves_the_frames_unwind_records_undone() {
    // init_eval empties the specpdl without unbinding: `save-excursion',
    // `save-restriction' and `save-current-buffer' (interpreted or
    // compiled), `eval-buffer''s excursion, `execute-kbd-macro''s
    // pop_kbd_macro (so the recovered command loop goes on reading the
    // macro) are not undone, and when_entered_debugger is -1 again.
    let corpus = Corpus::new();
    let common = r#"(setq max-lisp-eval-depth 10000000)
(defvar so-log nil)
(defun so-f (n) (1+ (so-f (1+ n))))
(run-at-time 2 nil (lambda () (kill-emacs 7)))
"#;
    let excursion = |name: &str, compile: &str| {
        corpus.write(
            name,
            &format!(
                r#"{common}(defvar so-b (get-buffer-create "so"))
(with-current-buffer so-b (insert "hello world, hello"))
(defun so-x ()
  (with-current-buffer so-b
    (save-excursion
      (save-restriction
        (narrow-to-region 2 8)
        (goto-char 5)
        (save-current-buffer (set-buffer (get-buffer-create "other")) (so-f 0))))))
{compile}
(add-hook 'kill-emacs-hook
          (lambda ()
            (princ (format "hook %S\n" (with-current-buffer so-b (list (point) (buffer-narrowed-p))))
                   #'external-debugging-output)))
(so-x)"#
            ),
        )
    };
    let program = excursion("sx.el", "");
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    let program = excursion("sxb.el", "(byte-compile 'so-x)");
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    let program = corpus.write(
        "evb.el",
        &format!(
            r#"{common}(defvar so-b (get-buffer-create "evb"))
(with-current-buffer so-b (insert "(push 'one so-log)\n(so-f 0)\n(push 'three so-log)\n"))
(add-hook 'kill-emacs-hook
          (lambda ()
            (princ (format "hook %S\n" (list so-log (mapcar #'buffer-name eval-buffer-list)
                                             (with-current-buffer so-b (point))))
                   #'external-debugging-output)))
(with-current-buffer so-b (goto-char 3) (eval-buffer so-b nil nil nil t))"#
        ),
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    let program = corpus.write(
        "kmac.el",
        &format!(
            r#"{common}(add-hook 'kill-emacs-hook
          (lambda ()
            (princ (format "hook %S\n" (list (reverse so-log) executing-kbd-macro
                                             executing-kbd-macro-index))
                   #'external-debugging-output)))
(global-set-key [f5] (lambda () (interactive) (push 'f5 so-log) (so-f 0)))
(global-set-key [f6] (lambda () (interactive) (push 'f6 so-log)))
(execute-kbd-macro [f5 f6])"#
        ),
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    let program = corpus.write(
        "wed.el",
        r#"(setq max-lisp-eval-depth 10000000)
(defvar so-log nil)
(defun so-f (n) (1+ (so-f (1+ n))))
(setq debug-on-error t debugger (lambda (&rest a) (push (list 'dbg (cadr a)) so-log) nil))
(condition-case nil (error "first") ((debug error) nil))
(push (list 'entered internal-when-entered-debugger) so-log)
(run-at-time 2 nil (lambda ()
  (push (list 'entered internal-when-entered-debugger) so-log)
  (condition-case nil (error "second") ((debug error) nil))
  (princ (format "%S\n" (reverse so-log)) #'external-debugging-output)
  (kill-emacs 7)))
(so-f 0)"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[cfg(unix)]
#[test]
fn c_stack_overflow_in_minibuffer_setup_leaves_the_minibuffer_active() {
    // read_minibuf's unwind records are dropped with the rest: the
    // recovered command loop runs with the minibuffer at its depth.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "so.el",
        r#"(setq max-lisp-eval-depth 10000000)
(defvar so-go nil)
(defun so-f (n) (1+ (so-f (1+ n))))
(add-hook 'minibuffer-setup-hook (lambda () (when so-go (setq so-go nil) (so-f 0))))
(global-set-key [f5] (lambda () (interactive) (setq so-go t) (read-from-minibuffer "Q: ")))
(global-set-key [f6]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "so.out" command-line-default-directory)
      (insert (format "%S\n" (list (recursion-depth) (minibuffer-depth) (minibufferp)
                                   (minibuffer-window-active-p (minibuffer-window))))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~"), (6.0, b"\x1b[17~")];
    let expected = corpus.run_tty(&oracle(), &probe, "so.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "so.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn signals_in_handler_bind_handlers_are_signal_or_quit_s() {
    // signal_or_quit's SKIP_CONDITIONS around a handler-bind handler: a
    // signal inside it is searched as any other, so Vsignaling_function
    // is set from the last one (here a void-variable that loading
    // cl-print for debug-early's backtrace signals and catches in
    // custom-initialize-reset), and handler-binds inside the handler and
    // outside its form see the signals.
    let corpus = Corpus::new();
    let program = corpus.write(
        "sf.el",
        r#"(setq command-error-function
      (lambda (data context signal)
        (princ (format "%S|%S|%S\n" data context signal) #'external-debugging-output)
        (kill-emacs 3)))
(car 1)"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    let program = corpus.write(
        "hb.el",
        r#"(define-error 'hb-custom "Custom")
(defvar hb-log nil)
(condition-case nil
    (handler-bind ((error (lambda (e) (push (list 'outermost e) hb-log))))
      (handler-bind ((error (lambda (_e)
                              (condition-case nil
                                  (handler-bind ((error (lambda (e2) (push (list 'inner e2) hb-log))))
                                    (car 1))
                                (error (push 'inner-caught hb-log)))
                              (signal 'hb-custom nil)))
                     (hb-custom (lambda (e) (push (list 'sibling e) hb-log))))
        (car 2)))
  (error (push 'caught hb-log)))
(let ((signal-hook-function (lambda (s d) (push (list 'hook s d) hb-log))))
  (condition-case nil
      (handler-bind ((error (lambda (_e) (condition-case nil (aref [] 3) (error nil)))))
        (car 2))
    (error nil)))
(princ (format "%S\n" (reverse hb-log)))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn handler_bind_handlers_get_room_as_signal_or_quit_gives_them() {
    // eval.c:signal_or_quit's HANDLER_BIND case runs the handler after
    // max_ensure_room (20), so a handler for `excessive-lisp-nesting' runs
    // at the depth that signaled it.
    let corpus = Corpus::new();
    let program = corpus.write(
        "hb.el",
        r#"(defun f (n) (f (1+ n)))
(defvar hb-log nil)
(condition-case nil
    (handler-bind ((excessive-lisp-nesting (lambda (e) (push (list 'hb (car e)) hb-log))))
      (f 0))
  (error (push 'caught hb-log)))
(princ (format "%S %S\n" (reverse hb-log) max-lisp-eval-depth))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn read_event_runs_help_form_as_read_char_does() {
    // keyboard.c:read_char: a help character read while `help-form' is
    // non-nil is made part of this-command-keys and `last-input-event',
    // `help-form-show' shows the form's help, and the next event is read
    // and returned (the window configuration put back).
    let corpus = Corpus::new();
    let program = corpus.write(
        "hf.el",
        r#"(require 'ert-x)
(defvar hf-log nil)
(let ((help-form '(progn (push (list 'shown (this-command-keys-vector) last-input-event) hf-log) nil)))
  (push (ert-simulate-keys (vector ?\C-h ?x)
          (list (read-event) (this-command-keys-vector) last-input-event))
        hf-log)
  (push (ert-simulate-keys (vector ?\C-h ?\s ?y)
          (list (read-char) last-input-event))
        hf-log))
(push (let ((help-form nil)) (ert-simulate-keys (vector ?\C-h) (read-event))) hf-log)
(princ (format "%S\n" (reverse hf-log)))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn recursive_edit_unwinds_as_recursive_edit_unwind_does() {
    // keyboard.c:recursive_edit_unwind: Fset_buffer of the buffer current
    // at entry (when it was not the selected window's) signals if that
    // buffer was killed during the recursive edit, before the level is
    // given back.
    let corpus = Corpus::new();
    let program = corpus.write(
        "reu.el",
        r#"(defvar reu-b (generate-new-buffer "reu"))
(global-set-key [f5] (lambda () (interactive) (kill-buffer reu-b)))
(princ (format "%S\n" (list
  (condition-case e
      (with-current-buffer reu-b
        (let ((unread-command-events (list 'f5 ?\C-\M-c)) (executing-kbd-macro t))
          (recursive-edit)))
    (error e))
  (recursion-depth))))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn the_mark_after_a_command_is_command_loop_1_s() {
    // keyboard.c:command_loop_1 after each command with the mark active
    // (Vrun_hooks being set): the one-command `transient-mark-mode' steps
    // from `only' to `identity' to nil, a set `deactivate-mark'
    // deactivates the mark, and `activate-mark-hook' runs after a change
    // or with another buffer current.
    let corpus = Corpus::new();
    let program = corpus.write(
        "mk.el",
        r#";;; -*- lexical-binding: t -*-
(defvar log nil)
(switch-to-buffer (get-buffer-create "m"))
(insert "hello world") (goto-char 1)
(transient-mark-mode 1)
(add-hook 'activate-mark-hook (lambda () (push (list 'act this-command) log)))
(add-hook 'deactivate-mark-hook (lambda () (push (list 'deact this-command) log)))
(add-hook 'post-command-hook (lambda () (push (list 'post this-command mark-active deactivate-mark transient-mark-mode) log)))
(global-set-key [f5] (lambda () (interactive) (setq transient-mark-mode 'only) (push-mark nil t t)))
(global-set-key [f6] (lambda () (interactive) (let ((deactivate-mark nil)) (insert "Z"))))
(global-set-key [f8] (lambda () (interactive) (with-current-buffer (get-buffer-create "other") (insert "x"))))
(execute-kbd-macro [?\C-@ ?\C-f ?\C-f f6 ?\C-f ?X ?\C-f f5 ?\C-f ?\C-f f8 ?\C-f])
(prin1 (list (buffer-string) (point) (mark t) mark-active transient-mark-mode (reverse log)))
(terpri)"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_batch_error_reaches_cmd_error_through_the_top_level_command_loop() {
    // emacs.c:main's Frecursive_edit runs top_level_1 under cmd_error in
    // batch too: an error leaving `execute-kbd-macro' is reported with
    // cmd_error's "After N kbd macro iterations: " (pop_kbd_macro gives
    // back `executing-kbd-macro' but not executing_kbd_macro, which only
    // a macro's normal end clears), and command-error-default-function
    // prints it to stderr and exits -1.  The macro's commands run in the
    // selected window's buffer, not `with-temp-buffer''s; the backtrace's
    // funcall-interactively frame has the command as its first argument.
    let corpus = Corpus::new();
    for form in [
        "(with-temp-buffer (execute-kbd-macro [?\\C-f] 3))",
        "(progn (insert \"ab\") (goto-char 1) (execute-kbd-macro [?\\C-f] 5))",
        "(progn (insert \"ab\") (goto-char 1) (execute-kbd-macro [?\\C-f] 1) (forward-char 5))",
        "(progn (execute-kbd-macro [?a ?b] 2) (princ (buffer-string)) (car 1))",
        // command_loop's entry gives `normal-top-level''s message back.
        "(progn (setq internal--top-level-message \"X\") (let ((unread-command-events (list ?a ?\\r)) (executing-kbd-macro t)) (read-string \"p: \")) (princ internal--top-level-message))",
    ] {
        assert_same(&corpus, &["--batch", "-Q", "--eval", form]);
    }
}

#[cfg(unix)]
#[test]
fn a_throw_to_top_level_runs_the_startup_form_again() {
    // keyboard.c's command_loop at the top level: a throw to `top-level'
    // ends command_loop_2, and top_level_1 evaluates `top-level' again
    // (normal-top-level, which says it is back there) before the next
    // command loop, whose entry runs the post-command hooks.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "tl.el",
        r#"(defvar tl-log nil)
(defun tl-top () (interactive) (top-level))
(add-hook 'post-command-hook (lambda () (push (list this-command (current-message)) tl-log)))
(global-set-key [f6] #'tl-top)
(global-set-key [f7] (lambda () (interactive)
  (with-temp-file (expand-file-name "tl.out" command-line-default-directory)
    (insert (format "%S\n" (cdr (reverse tl-log)))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[17~"), (1.0, b"\x1b[18~")];
    let expected = corpus.run_tty(&oracle(), &probe, "tl.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "tl.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn recursive_edit_runs_a_command_loop_on_the_terminal() {
    // keyboard.c's Frecursive_edit inside a command: recursive_edit_1's
    // command loop reads the terminal's keys at depth 1, its `exit' catch
    // returning nil for exit-recursive-edit and abort-recursive-edit
    // throwing to `top-level'; the debugger's *Backtrace* commands run in
    // it, and `q' and `c' leave it.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "re.el",
        r#"(defvar re-log nil)
(global-set-key [f5] (lambda () (interactive)
  (push (list 'depth (recursion-depth)) re-log)
  (push (list 'v (catch 'x (recursive-edit) 'normal)) re-log)
  (push (list 'after (recursion-depth) (buffer-name)) re-log)))
(global-set-key [f6] (lambda () (interactive) (push (list 'in (recursion-depth) (minibuffer-depth)) re-log)))
(global-set-key [f8] (lambda () (interactive) (let ((debug-on-error t)) (car 1))))
(add-hook 'post-command-hook (lambda () (push (list 'pch (and (symbolp this-command) this-command) (recursion-depth) (buffer-name)) re-log)))
(global-set-key [f7] (lambda () (interactive)
  (with-temp-file (expand-file-name "re.out" command-line-default-directory)
    (insert (format "%S\n" (reverse re-log))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (0.5, b"\x1b[17~"),
        (0.5, b"\x1b\x03\x03"),
        (0.5, b"\x1b[15~"),
        (0.5, b"\x1d"),
        (0.5, b"\x1b[19~"),
        (1.0, b"n"),
        (0.5, b"q"),
        (0.8, b"\x1b[19~"),
        (1.0, b"c"),
        (0.8, b"\x1b[18~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "re.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "re.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn an_error_escaping_cmd_error_throws_to_top_level() {
    // eval.c:signal_or_quit: an error no handler takes (here one signaled
    // by `command-error-function' while cmd_error reports another) is
    // Fthrow (Qtop_level, Qt); command_loop's catch takes it and the
    // session goes on at the top level.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "ce.el",
        r#"(defvar ce-log nil)
(switch-to-buffer "ce")
(add-hook 'post-command-hook (lambda () (push (list (and (symbolp this-command) this-command) (current-message)) ce-log)))
(global-set-key [f6] (lambda () (interactive) (setq command-error-function (lambda (&rest _) (error "boom")))))
(global-set-key [f7] (lambda () (interactive)
  (with-temp-file (expand-file-name "ce.out" command-line-default-directory)
    (insert (format "%S\n" (cdr (reverse ce-log)))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[17~"),
        (0.5, b"\x02"),
        (1.0, b"a"),
        (0.5, b"\x1b[18~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "ce.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "ce.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn point_leaves_invisible_text_after_a_command() {
    // command_loop_1's adjust_point_for_property: a command that leaves
    // point inside invisible text has it moved to the run's end it went
    // toward, or past the run when the buffer is unchanged.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "pa.el",
        r#"(defvar pa-log nil)
(switch-to-buffer "pa")
(insert "abcdefghij")
(put-text-property 3 6 'invisible t)
(goto-char 2)
(add-hook 'post-command-hook (lambda () (push (point) pa-log)))
(global-set-key [f7] (lambda () (interactive)
  (with-temp-file (expand-file-name "pa.out" command-line-default-directory)
    (insert (format "%S\n" (reverse pa-log))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x06"),
        (0.3, b"\x06"),
        (0.3, b"\x02"),
        (0.3, b"\x02"),
        (0.3, b"\x05"),
        (0.3, b"\x01"),
        (0.3, b"\x1b[18~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "pa.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "pa.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_macro_takes_a_command_s_keys_once_no_prefix_argument_is_pending() {
    // finalize_kbd_macro_chars runs after a command only with no prefix
    // argument pending, so a prefix argument typed just before the macro
    // ends is not part of it.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "km.el",
        r#"(switch-to-buffer "km")
(global-set-key [f7] (lambda () (interactive)
  (with-temp-file (expand-file-name "km.out" command-line-default-directory)
    (insert (format "%S %S\n" last-kbd-macro
                    (with-current-buffer "km" (buffer-string)))))
  (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x18("),
        (0.3, b"a"),
        (0.3, b"\x15"),
        (0.3, b"\x18)"),
        (1.0, b"\x1b[18~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "km.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "km.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn signals_through_catches_and_out_of_handlers_follow_signal_or_quit() {
    // An interpreted `catch' passes a signal on as it came, its search and
    // what that skipped kept; a handler's `kill-emacs' or throw leaves
    // signal_or_quit at once (no debugger, no panic); handlers run for
    // each signal however the collector reused the objects of earlier
    // ones, and for a signal of an object already handled; the C core's
    // condition-case handlers (unlock-file's `file-error') respect the
    // skipped entries; GNU's skip count, which a marker passed on the way
    // advances by one step; the conditions of `handler-bind-1' as the
    // objects themselves; `signal-hook-function' given `signal''s own
    // arguments; and lexbound_p seeing the environments `eval' and a
    // load replaced.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "c1.el",
            r##";;; -*- lexical-binding: t -*-
(define-error 'p-custom "Custom")
(defvar log nil)
(defun show (n r) (princ (format "%s: %S %S\n" n r (reverse log))) (setq log nil))
;; 1: catch between first signal and form; cc between catch and form
(show 1 (condition-case e
    (handler-bind ((error (lambda (_e) (push 'h log) (signal 'p-custom nil))))
      (condition-case nil
          (catch 'tag (car 1))
        (p-custom 'wrong)))
  (p-custom (list 'right e))))
;; 2: function frame between catch and cc
(defun c1-f () (catch 'tag (car 1)))
(show 2 (condition-case e
    (handler-bind ((error (lambda (_e) (push 'h log) (signal 'p-custom nil))))
      (condition-case nil
          (list (c1-f))
        (p-custom 'wrong)))
  (p-custom (list 'right e))))
;; 3: signal-hook-function count for an error passing through catch
(show 3 (let ((signal-hook-function (lambda (s _d) (push s log))))
  (condition-case nil (list (catch 'x (car 1))) (error 'caught))))
;; 4: handler-bind run count through catch
(show 4 (condition-case nil
    (handler-bind ((error (lambda (e) (push (car e) log))))
      (list (catch 'x (list (car 1)))))
  (error 'caught)))
;; 5: hook count, handler's error through a catch
(show 5 (let ((signal-hook-function (lambda (s _d) (push s log))))
  (condition-case nil
      (handler-bind ((wrong-type-argument (lambda (_e) (signal 'p-custom nil))))
        (list (catch 'x (list (car 1)))))
    (error 'caught))))
;; 6: debugger count via debug-on-error
(show 6 (let ((debug-on-error t) (debugger (lambda (&rest a) (push (cadr a) log) (throw 'out 'dbg))))
          (catch 'out (handler-bind ((error (lambda (_e) (signal 'p-custom nil))))
                        (list (catch 'x (list (car 1))))))))
;; 7: outer handler-bind sees handler's error once
(show 7 (condition-case nil
    (handler-bind ((p-custom (lambda (e) (push (list 'outer e) log))))
      (handler-bind ((wrong-type-argument (lambda (_e) (signal 'p-custom nil))))
        (list (catch 'x (list (car 1))))))
  (error 'caught)))"##,
        ),
        (
            "r1.el",
            r##";;; -*- lexical-binding: t -*-
(defvar log nil)
(defun show (n r) (princ (format "%s: %S %S\n" n r (reverse log))) (setq log nil))
(show 1 (condition-case e2
  (handler-bind ((error (lambda (_e) (push 'outer log))))
    (condition-case e
        (handler-bind ((error (lambda (_e) (push 'inner log))))
          (car 1))
      (error (signal e nil))))
  (error (list 'top e2))))
(show 2 (condition-case e2
  (handler-bind ((error (lambda (_e) (push 'outer log))))
    (let ((saved nil))
      (condition-case e
          (handler-bind ((error (lambda (_e) (push 'inner log))))
            (car 1))
        (error (setq saved e)))
      (push 'between log)
      (signal saved nil)))
  (error (list 'top e2))))
(show 3 (let ((obj nil))
  (condition-case nil (handler-bind ((error (lambda (e) (setq obj e) (push 'h1 log)))) (car 1)) (error nil))
  (condition-case nil (handler-bind ((error (lambda (e) (push (list 'h2 (eq e obj)) log)))) (signal obj nil)) (error nil))
  'done))
(show 4 (let ((signal-hook-function (lambda (s d) (push (list 'hook s) log))))
  (condition-case e (handler-bind ((error (lambda (e) (push 'h log)))) (condition-case e (car 1) (error (signal e nil)))) (error 'x))))"##,
        ),
        (
            "hb1.el",
            r##";;; -*- lexical-binding: t -*-
(defvar log nil)
(defun show (n r) (princ (format "%s: %S %S\n" n r (reverse log))) (setq log nil))
(show 1 (condition-case e (handler-bind-1 (lambda () (car 1)) '("x" error) (lambda (e) (push 'ran log))) (error (car e))))
(show 2 (condition-case e (handler-bind-1 (lambda () (car 1)) 42 (lambda (e) (push 'ran log))) (error (car e))))
(show 3 (condition-case e (handler-bind-1 (lambda () (car 1)) (list (make-symbol "error")) (lambda (e) (push 'ran log))) (error (car e))))
(show 4 (let ((conds (list 'arith-error)))
  (condition-case e (handler-bind-1 (lambda () (setcar conds 'error) (car 1)) conds (lambda (e) (push 'ran log))) (error (car e)))))
(show 5 (condition-case e (handler-bind-1 (lambda () (car 1)) '(error . arith-error) (lambda (e) (push 'ran log))) (error (car e))))
(show 6 (condition-case e (handler-bind-1 (lambda () (car 1)) (list (make-symbol "t")) (lambda (e) (push 'ran log))) (error (car e))))
(show 7 (condition-case e (handler-bind-1 (lambda () (signal 'quit nil)) 'error (lambda (e) (push 'ran log))) (t (car e))))"##,
        ),
        (
            "g1.el",
            r##";;; -*- lexical-binding: t -*-
(let ((n 0) (iters 300))
  (dotimes (i iters)
    (condition-case nil
        (handler-bind ((error (lambda (_e) (setq n (1+ n)))))
          (car i))
      (error nil))
    (when (= 0 (% i 3)) (garbage-collect)))
  (princ (format "ran %d of %d\n" n iters)))
(let ((n 0) (iters 300))
  (dotimes (i iters)
    (condition-case nil
        (handler-bind ((error (lambda (_e) (setq n (1+ n)))))
          (signal 'error (list i)))
      (error nil))
    (garbage-collect))
  (princ (format "ran2 %d of %d\n" n iters)))"##,
        ),
        (
            "lexdef.el",
            r##";;; -*- lexical-binding: t -*-
(defvar lexdef-file (make-temp-file "lexdef" nil ".el"))
(princ (format "r1 %S\n" (condition-case e (let ((byte-compile-dest-file-function 1)) (require 'bytecomp) 'no-error) (error e))))
(princ (format "r2 %S\n" (condition-case e (let ((lexdef-zz 1)) (eval '(defvar lexdef-zz 2) t) 'no-error) (error e))))
(princ (format "r3 %S\n" (condition-case e (let ((lexdef-yy 1)) (funcall (lambda () (eval '(defvar lexdef-yy 2) t))) 'no-error) (error e))))
(princ (format "r4 %S\n" (condition-case e (let ((lexdef-xx 1)) (with-temp-buffer (insert "(defvar lexdef-xx 2)") (eval-buffer)) 'no-error) (error e))))
(princ (format "r5 %S\n" (condition-case e (let ((lexdef-ww 1)) (with-temp-buffer (insert "(defvar lexdef-ww 2)") (write-region nil nil lexdef-file nil 'q)) (load lexdef-file nil t t) 'no-error) (error e))))"##,
        ),
        (
            "ul.el",
            r##";;; -*- lexical-binding: t -*-
(put 'my-c 'error-conditions '(my-c))
(put 'my-c 'error-message "My C")
(defvar log nil)
(advice-add 'make-lock-file-name :override (lambda (_fn) (push 'mlfn log) (signal 'my-c nil)))
(princ (format "r %S %S\n"
  (condition-case e
      (handler-bind ((my-c (lambda (_) (push 'h log) (signal 'file-error '("from handler")))))
        (unlock-file (expand-file-name "emaxx-ul-target" temporary-file-directory)))
    (file-error (list 'outer e)))
  (reverse log)))"##,
        ),
        (
            "k1.el",
            r##";;; -*- lexical-binding: t -*-
(define-error 'p-custom "Custom")
(define-error 'p-other "Other")
(defvar log nil)
;; Nested SKIP_CONDITIONS: GNU's `skip' counter advances by one per loop
;; step, not by the entries a SKIP_CONDITIONS jump passed over.
(princ (format "k1 %S\n"
  (condition-case e
      (handler-bind ((error (lambda (_e) (push 'h2 log) (signal 'p-other (list 'h2)))))
        (condition-case e2
            (handler-bind ((error (lambda (_e) (push 'h1 log) (signal 'p-custom '(h1)))))
              (condition-case nil (car 1) (arith-error 'no)))
          (p-other (list 'cc2-caught e2))))
    (error (list 'outer e)))) #'external-debugging-output)
(princ (format "k1log %S\n" (reverse log)) (function external-debugging-output))
(setq log nil)"##,
        ),
        (
            "t9.el",
            r##"(handler-bind ((error (lambda (e) (kill-emacs 9))))
  (car 1))"##,
        ),
        (
            "t11.el",
            r##"(setq debugger (lambda (&rest a) (princ (format "DEBUGGER %S\n" a) #'external-debugging-output) (throw 'dbg 'from-debugger)))
(princ (format "r1 %S\n" (catch 'dbg (let ((debug-on-error t)) (catch 'x (handler-bind ((error (lambda (e) (throw 'x 'thrown)))) (car 1)))))))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn nested_data_reads_on_the_read_stack_as_read0_s() {
    // read0 keeps the data nested in an object on its read stack, in the
    // heap: a million levels of lists, vectors, quotes, `function',
    // backquotes and commas, records, closures and dotted tails read as
    // GNU's, a hundred thousand nested labels too, and a function stream
    // collecting garbage in the middle of nested data finds each element
    // read so far kept (mark_lread marks the stack's entries).
    let corpus = Corpus::new();
    let program = corpus.write(
        "deep.el",
        r##";;; -*- lexical-binding: t -*-
(defun rd-depth (v step)
  (let ((d 0)) (while (setq v (funcall step v)) (setq d (1+ d))) d))
(defun rd-probe (name text step)
  (condition-case err
      (princ (format "%s %d\n" name (rd-depth (car (read-from-string text)) step)))
    (error (princ (format "%s err %S\n" name err)))))
(defun rd-repeat (n s) (let ((parts nil)) (dotimes (_ n) (push s parts)) (apply #'concat parts)))
(let ((n 1000000))
  (rd-probe "list" (concat (make-string n ?\() (make-string n ?\))) #'car)
  (rd-probe "vector" (concat (make-string n ?\[) (make-string n ?\]))
            (lambda (v) (and (> (length v) 0) (aref v 0))))
  (rd-probe "quote" (concat (make-string n ?') "a") (lambda (v) (and (consp v) (cadr v))))
  (rd-probe "function" (concat (rd-repeat n "#'") "f") (lambda (v) (and (consp v) (cadr v))))
  (rd-probe "backquote" (concat (rd-repeat n "`,") "a") (lambda (v) (and (consp v) (cadr v))))
  (rd-probe "record" (concat (rd-repeat n "#s(r ") (make-string n ?\)))
            (lambda (v) (and (recordp v) (> (length v) 1) (aref v 1))))
  (rd-probe "bytecode" (concat (rd-repeat n "#[(x) (") "x" (rd-repeat n ") nil]"))
            (lambda (v) (and (interpreted-function-p v) (car (aref v 1)))))
  (rd-probe "dotted" (concat (rd-repeat n "(a . ") "nil" (make-string n ?\)))
            (lambda (v) (and (consp v) (cdr v))))
  (rd-probe "unclosed" (make-string n ?\() #'car)
  (rd-probe "mismatched" (concat (make-string n ?\() "]") #'car))
(let* ((n 100000)
       (text (let ((parts nil))
               (dotimes (i n) (push (format "#%d=(#%d# " (1+ i) (1+ i)) parts))
               (concat (apply #'concat (nreverse parts)) (make-string n ?\)))))
       (v (car (read-from-string text)))
       (d 0))
  (while (and (consp v) (eq (car v) v)) (setq v (cadr v) d (1+ d)))
  (princ (format "labels %d %S\n" d v)))
(defun rd-gc-stream (s)
  (let ((i 0) (n (length s)))
    (lambda (&optional ch)
      (if ch (setq i (1- i))
        (when (zerop (% i 2000)) (garbage-collect))
        (when (< i n) (prog1 (aref s i) (setq i (1+ i))))))))
(dolist (shape '(("[" "]" aref) ("(" ")" nth) ("#s(r " ")" record)))
  (let* ((n 20000)
         (text (let ((parts nil))
                 (dotimes (i n) (push (format "%s\"s%d\" " (car shape) i) parts))
                 (concat (apply #'concat (nreverse parts)) (rd-repeat n (cadr shape)))))
         (v (read (rd-gc-stream text)))
         (d 0))
    (while (and v (equal (if (eq (nth 2 shape) 'record) (aref v 1) (elt v 0)) (format "s%d" d)))
      (setq v (if (eq (nth 2 shape) 'record) (and (> (length v) 2) (aref v 2)) (and (> (length v) 1) (elt v 1)))
            d (1+ d)))
    (princ (format "gc %s %d %S\n" (car shape) d v))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    // Each entry's closer, the syntax errors of the entries an object goes
    // into, and string_props_from_rev_list's triples set in order (an
    // out-of-range one signals before a later triple is found short).
    let program = corpus.write(
        "syntax.el",
        r##"(dolist (s '("#(\"abc\" 0 10 (face bold) 1)" "#(\"abc\" 0 1 (face bold) 1)" "#(\"abc\" 0 1)" "#()" "#(1 2 3)" "#s()" "#s(hash-table data (1 2))" "#^[nil]" "#^^[3 0]" "#[1 2]" "#[(x) (x)]" "(a . b c)" "(a . )" "( . a)" "[a . b]" "'." "(a . b" "#1=(a . #1#)" "#1=#1#" "#1=[#1#]" "(quote . a)" "`(a ,b ,@c)" "#'f" "(#! foo\n a)" "[a )" "#s(a ]" "(a]" "#&3\"a\"" ")" "]" "(a . b . c)" "(a #@3xyzb)"))
  (condition-case err (princ (format "%S -> %S\n" s (let ((print-circle t)) (format "%S" (car (read-from-string s)))))
    (error (princ (format "%S -> err %S\n" s err)))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn reads_share_the_read_stack_and_end_as_read0_ends() {
    // Every read works on the one read stack (lread.c's rdstack), from the
    // depth it finds there: a read the main thread makes through while a
    // thread's read is suspended in a collection pushes above the thread's
    // entries and leaves them as it found them; the end of the input after
    // a `#!' line or a `#@' skip at the top level, or inside a datum from a
    // function stream, is end_of_file_error; and a label naming a symbol
    // with position signals in the substitution while
    // `symbols-with-pos-enabled' is nil, as substitute_object_recurse does.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "threads.el",
            r##";;; -*- lexical-binding: t -*-
(defun ystream (s)
  (let ((i 0))
    (lambda (&optional ch)
      (if ch (setq i (1- i))
        (thread-yield)
        (when (< i (length s)) (prog1 (aref s i) (setq i (1+ i))))))))
(let ((th (make-thread (lambda () (read (ystream "[a (b c) #s(r d) e]"))))))
  (garbage-collect)
  (princ (format "main: %S\n" (read "[x y z]")))
  (princ (format "thread: %S\n" (thread-join th))))"##,
        ),
        (
            "stream-eof.el",
            r##";;; -*- lexical-binding: t -*-
(defun str-stream (s)
  (let ((i 0) (n (length s)))
    (lambda (&optional ch)
      (if ch (setq i (1- i))
        (when (< i n) (prog1 (aref s i) (setq i (1+ i))))))))
(dolist (s '("" "(a" "[a" "'" "#s(a" "\"abc" "?" "(a . b"))
  (princ (format "%S -> %S\n" s (condition-case err (read (str-stream s)) (error err)))))"##,
        ),
        (
            "positions.el",
            r##";;; -*- lexical-binding: t -*-
(defun show (tag f)
  (condition-case err
      (princ (format "%s -> %s\n" tag (let ((print-circle t) (print-symbols-bare nil)) (format "%S" (funcall f)))))
    (error (princ (format "%s -> err %S\n" tag err)))))
(dolist (swp '(nil t))
  (dolist (s '("(#1=a #1# b)" "#1=[a #1# b]" "#1=[(a) #1#]" "(x #1=[(a) #1#])" "#1=(a #1#)" "(#1=\"s\" #1#)" "(#1=[b] #1#)" "(#1=[] #1#)" "(#1=#s(a b) #1#)" "(#1=#'a #1#)" "(#1=nil #1#)" "(#1=#:u #1#)"))
    (show (format "swp=%S %S" swp s) (lambda () (let ((symbols-with-pos-enabled swp)) (read-positioning-symbols s))))))"##,
        ),
        (
            "load-end.el",
            r##";;; -*- lexical-binding: t -*-
(defvar v1)
(dolist (text '("(setq v1 1)\n#!foo" "(setq v1 3)\n#@5abcde" "(setq v1 12) #@0 (setq v1 13)" "(setq v1 4)\n#!foo\n(setq v1 5)"))
  (let ((file (make-temp-file "rdend" nil ".el" text)))
    (setq v1 nil)
    (princ (format "%S load %S v1=%S\n" text
                   (condition-case err (load file nil t) (error (car err))) v1))
    (setq v1 nil)
    (princ (format "%S eval-buffer %S v1=%S\n" text
                   (condition-case err (with-temp-buffer (insert text) (eval-buffer) 'ok) (error (car err))) v1))
    (delete-file file)))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn menus_parse_their_items_as_parse_menu_item_and_menu_c_do() {
    // x-popup-menu parses MENU into menu_items as menu.c does even where
    // no menu can show (a batch session's initial frame): each item's
    // :visible, name, :enable, :filter, :keys and :button forms and a
    // command's `menu-enable' property are evaluated, errors in them
    // ignored, `x-pre-popup-menu-hook' run, a menu inside a menu entry
    // refused; old-fashioned menus, lists of keymaps and POSITION are
    // checked as list_of_panes and x_popup_menu_1 check them, and
    // x-popup-dialog emulates its dialog with a menu.
    let corpus = Corpus::new();
    let program = corpus.write(
        "menus.el",
        r##"(defvar log nil)
(defun note (x) (push x log) t)
(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(setq x-pre-popup-menu-hook (list (lambda () (note 'hook))))
(defvar m (make-sparse-keymap "Title"))
(define-key m [a] (list 'menu-item "A" 'ignore :visible '(note 'vis-a)))
(define-key m [b] (list 'menu-item '(progn (note 'name-b) "B") 'ignore :enable '(note 'en-b)))
(define-key m [c] (list 'menu-item "C" 'forward-char :keys (lambda () (note 'keys-c) "K")))
(define-key m [d] (list 'menu-item "D" 'ignore :filter (lambda (d) (note (list 'filter d)) 'backward-char)))
(define-key m [e] (list 'menu-item "E" 'ignore :visible '(error "boom")))
(define-key m [f] (list 'menu-item "F" 'ignore :button '(:toggle . (note 'sel-f))))
(define-key m [g] '("Old" "help" . ignore))
(put 'my-cmd 'menu-enable '(note 'menu-enable))
(define-key m [h] '("H" . my-cmd))
(show "t" (lambda () (x-popup-menu t m)))
(show "log" (lambda () (reverse log)))
(setq log nil)
(show "list" (lambda () (x-popup-menu t (list m (make-sparse-keymap "Two")))))
(show "log2" (lambda () (reverse log)))
(setq log nil)
(show "old" (lambda () (x-popup-menu t '("T" ("P" ("a" . 1) "s" nil ("b" . 2))))))
(show "log3" (lambda () (reverse log)))
(show "bad1" (lambda () (x-popup-menu t '("T" (1 ("a" . 1))))))
(show "bad2" (lambda () (x-popup-menu t '("T" ("P")))))
(show "bad3" (lambda () (x-popup-menu t '("T" ("P" (1 . 1))))))
(show "bad4" (lambda () (x-popup-menu t '(1 ("P" ("a" . 1))))))
(show "bad5" (lambda () (x-popup-menu t 'foo)))
(show "bad6" (lambda () (x-popup-menu t (list m 'foo))))
(show "pos1" (lambda () (x-popup-menu '((1 2) foo) m)))
(show "pos2" (lambda () (x-popup-menu '((1.5 2) nil) m)))
(show "pos3" (lambda () (x-popup-menu (list (list 1 2) (selected-frame)) m)))
(show "pos4" (lambda () (x-popup-menu (list (list (expt 2 40) 2) (selected-frame)) m)))
(show "pos5" (lambda () (x-popup-menu (list (list 1 2) (selected-window)) m)))
(show "pos6" (lambda () (x-popup-menu 'sym m)))
(show "pos7" (lambda () (x-popup-menu nil 'foo)))
(show "reent" (lambda () (let ((mm (make-sparse-keymap "R")))
   (define-key mm [z] (list 'menu-item "Z" 'ignore :visible '(progn (x-popup-menu t (make-sparse-keymap "In")) t)))
   (x-popup-menu t mm))))
(show "reent2" (lambda () (let ((mm (make-sparse-keymap "R")))
   (define-key mm [z] (list 'menu-item "Z" 'ignore :visible '(condition-case e (x-popup-menu t (make-sparse-keymap "In")) (error (note e)))))
   (x-popup-menu t mm))))
(show "log4" (lambda () (reverse log)))
(show "dialog" (lambda () (x-popup-dialog t '("Q" ("Yes" . y) ("No" . n)))))
(show "dialog2" (lambda () (x-popup-dialog 'foo '("Q" ("Yes" . y)))))
(show "event" (lambda () (x-popup-menu (list 'mouse-1 (list (selected-window) 1 '(0 . 0) 0)) m)))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn call_interactively_reads_keys_as_callint_c_reads_them() {
    // callint.c checks KEYS as a vector before anything else (before the
    // interactive form, so a non-command with a bad KEYS signals
    // `vectorp'), and the `e' code takes the first event with
    // parameters from KEYS or, with none, from the command's keys.
    let corpus = Corpus::new();
    let program = corpus.write(
        "callint.el",
        r##"(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun pick (&rest events) (interactive "e\ne") events)
(show "str" (lambda () (call-interactively 'car nil "x")))
(show "list" (lambda () (call-interactively 'forward-char nil (list 1))))
(show "none" (lambda () (call-interactively (lambda (e) (interactive "e") e) nil [a b])))
(show "one" (lambda () (call-interactively (lambda (e) (interactive "e") e) nil [a (mouse-1 (nil)) (b)])))
(show "two" (lambda () (call-interactively 'pick nil [a (down-mouse-1 (nil)) b (mouse-1 (nil))])))
(show "short" (lambda () (call-interactively 'pick nil [(mouse-1 (nil))])))
(show "inhibit" (lambda () (let ((inhibit-mouse-event-check t)) (call-interactively 'pick nil [a b]))))
(show "cmdkeys" (lambda () (call-interactively (lambda (e) (interactive "e") e))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn call_interactively_keeps_the_answers_it_read_while_later_codes_run_lisp() {
    // callint.c:Fcall_interactively keeps ARGS and VISARGS, the answers
    // read so far and their visible forms, in one array the collector
    // marks (SAFE_NALLOCA, cleared at its allocation) until Ffuncall
    // calls the command with ARGS: a later code letter's Lisp (`X'
    // evaluates what it reads, each prompt is format-message's) and the
    // `command-debug-status' binding's watcher collect and allocate, and
    // the command still gets the strings read first, and a later prompt
    // still shows an `S' answer's text and an `n' answer's digits.  The
    // answers come from `unread-command-events' through the minibuffer
    // (`executing-kbd-macro' non-nil), kept out of the history.
    let corpus = Corpus::new();
    let program = corpus.write(
        "callint-collect.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defun ci-churn ()
  (garbage-collect) (dotimes (_ 60000) (make-string 7 ?z))
  (garbage-collect) (dotimes (_ 60000) (make-string 7 ?y))
  'evaluated)
(defvar ci-prompts nil)
(add-hook 'minibuffer-setup-hook (lambda () (push (minibuffer-prompt) ci-prompts)))
(defun ci-run (input spec)
  (let ((executing-kbd-macro t) (history-add-new-input nil)
        (unread-command-events (append input nil)))
    (call-interactively
     (eval `(lambda (&rest args) (interactive ,spec) args) t))))
(prin1 (ci-run "alpha-one\rbeta-two\r(ci-churn)\rdelta-four\r(ci-churn)\r"
               "sFirst: \nsSecond %s: \nXExpr: \nsFourth: \nXExpr2: "))
(terpri)
(setq ci-prompts nil)
(prin1 (list (ci-run "gamma-three\r4711\r(ci-churn)\repsilon\r"
                     "SSym: \nnNum: \nXExpr: \nsLast %s %s: ")
             (car ci-prompts)))
(terpri)
(add-variable-watcher 'command-debug-status
                      (lambda (_s _n op _w) (when (eq op 'let) (ci-churn))))
(prin1 (ci-run "zeta-six\reta-seven\r" "sA: \nsB: "))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn call_interactively_keeps_more_answers_than_its_stack_array_holds() {
    // callint.c's SAFE_NALLOCA takes the heap past MAX_ALLOCA, an array
    // recorded for the collector: twelve answers (nine strings, a symbol,
    // an `X' answer whose Lisp collects and reallocates, then a string
    // whose prompt shows the ninth and tenth answers' visible forms) are
    // kept past the eight that Emaxx's array holds on the stack.
    let corpus = Corpus::new();
    let program = corpus.write(
        "callint-many.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defun ci-churn ()
  (garbage-collect) (dotimes (_ 60000) (make-string 7 ?z))
  (garbage-collect) (dotimes (_ 60000) (make-string 7 ?y))
  'evaluated)
(defvar ci-prompts nil)
(add-hook 'minibuffer-setup-hook (lambda () (push (minibuffer-prompt) ci-prompts)))
(prin1 (let ((executing-kbd-macro t) (history-add-new-input nil)
             (unread-command-events
              (append "one-1\rtwo-2\rthree-3\rfour-4\rfive-5\rsix-6\rseven-7\reight-8\rnine-9\rten-10\r(ci-churn)\rtwelve-12\r" nil)))
         (list (call-interactively
                (lambda (&rest args)
                  (interactive "s1: \ns2: \ns3: \ns4: \ns5: \ns6: \ns7: \ns8: \ns9: \nS10: \nX11: \nsLast %9$s %10$s: ")
                  args))
               (car ci-prompts))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn kill_all_local_variables_keeps_what_the_watchers_left() {
    // buffer.c:reset_buffer_local_variables reads each binding of
    // local_var_alist as its walk reaches it, after the watchers of the
    // bindings before it ran: a `makunbound' watcher that sets a later
    // permanent local to a new string and collects leaves that string the
    // binding's value (the old one, which nothing marks any more, freed),
    // and a permanent hook keeps its permanent functions.  A second call
    // runs no watcher.  GNU 30.2 prints ("new-kkk" (e2-kept-fn)
    // (makunbound)) and ("new-kkk" (e2-kept-fn)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "killall-watchers.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e2-ops nil)
(dolist (s '(e2-a e2-keep e2-hook)) (set-default s nil))
(put 'e2-keep 'permanent-local t)
(put 'e2-hook 'permanent-local 'permanent-local-hook)
(defun e2-kept-fn ()) (put 'e2-kept-fn 'permanent-local-hook t)
(defun e2-other-fn ())
(add-variable-watcher
 'e2-a (lambda (_s _n op _w)
         (push op e2-ops)
         (when (eq op 'makunbound)
           (setq e2-keep (concat "new-" (make-string 3 ?k)))
           (garbage-collect)
           (dotimes (_ 60000) (make-string 7 ?z))
           (garbage-collect))))
(with-temp-buffer
  (setq-local e2-a 1 e2-keep (concat "old-" (make-string 4 ?x))
              e2-hook (list 'e2-other-fn 'e2-kept-fn))
  (setq e2-ops nil)
  (kill-all-local-variables)
  (prin1 (list e2-keep e2-hook e2-ops))
  (terpri)
  (kill-all-local-variables)
  (prin1 (list e2-keep e2-hook))
  (terpri))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn kill_all_local_variables_leaves_a_kept_binding_the_watchers_remade() {
    // reset_buffer_local_variables keeps a permanent binding where it
    // stands in local_var_alist and splices out the ones it deletes, so a
    // kept binding a watcher kills during the walk stays killed, and one
    // the watcher makes anew (a permanent local, or a partially permanent
    // hook with all its functions) stays as the watcher left it, with the
    // binding made after the call listed last.
    let corpus = Corpus::new();
    let program = corpus.write(
        "killall-remade.el",
        r##";;; -*- lexical-binding: t -*-
(defun e2-locals ()
  (let (locals)
    (dolist (binding (buffer-local-variables) (nreverse locals))
      (when (and (consp binding)
                 (string-prefix-p "e2-" (symbol-name (car binding))))
        (push binding locals)))))
(dolist (s '(e2-a e2-b e2-keep e2-keep2 e2-hook)) (set-default s nil))
(put 'e2-keep 'permanent-local t)
(put 'e2-keep2 'permanent-local t)
(put 'e2-hook 'permanent-local 'permanent-local-hook)
(defun e2-kept-fn ()) (put 'e2-kept-fn 'permanent-local-hook t)
(defun e2-other-fn ())
(defvar e2-case nil)
(add-variable-watcher
 'e2-a (lambda (_s _n op _w)
         (when (eq op 'makunbound)
           (pcase e2-case
             ('kill (kill-local-variable 'e2-keep))
             ('remake (kill-local-variable 'e2-keep)
                      (setq-local e2-keep (concat "re" "made")))
             ('remake-hook (kill-local-variable 'e2-hook)
                           (setq-local e2-hook (list 'e2-other-fn 'e2-kept-fn)))))))
(dolist (case '(kill remake remake-hook))
  (setq e2-case case)
  (with-temp-buffer
    (setq-local e2-keep 1 e2-hook (list 'e2-other-fn 'e2-kept-fn) e2-a 1
                e2-keep2 2 e2-b 2)
    (kill-all-local-variables)
    (prin1 (list case (e2-locals) e2-keep e2-hook))
    (setq-local e2-b 3)
    (prin1 (e2-locals))
    (terpri)))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn an_auto_save_error_is_shown_after_a_bell_that_collects() {
    // fileio.c:auto_save_error rings the bell, whose `ring-bell-function'
    // can collect, then formats the error it was handed, a Lisp_Object
    // of its frame, into the warning.  A write that cannot open its
    // auto-save file reports its file-missing error with the file's
    // name; the build before printed a "peculiar error" of freed words.
    // GNU 30.2: the warning, then (1 t).
    let corpus = Corpus::new();
    let program = corpus.write(
        "autosave-error.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defun e2-churn ()
  (garbage-collect) (dotimes (_ 60000) (make-string 7 ?z)) (garbage-collect))
(defvar e2-bells 0)
(setq ring-bell-function (lambda () (setq e2-bells (1+ e2-bells)) (e2-churn)))
(with-current-buffer (get-buffer-create "e2-autosave")
  (insert "some text")
  (setq buffer-auto-save-file-name
        (concat "/nonexistent-e2-dir/" (make-string 3 ?s) "/#e2#"))
  (do-auto-save t t)
  (princ (format "%S\n" (list e2-bells (recent-auto-save-p)))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_hash_table_literal_keeps_its_data_while_its_test_collects() {
    // lread.c:hash_table_from_plist walks the literal's DATA list as it
    // Fputhash'es each pair, a hash function that collects running
    // between.  GNU 30.2: (3 (("key-one" "value-one") ("key-two"
    // ("value" "two")) ("key-three" "value-three"))), as before.
    let corpus = Corpus::new();
    let program = corpus.write(
        "hash-literal.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defun e2-churn ()
  (garbage-collect)
  (dotimes (_ 60000) (make-string 7 ?z) (cons 1 2))
  (garbage-collect))
(define-hash-table-test 'e2-test #'string=
  (lambda (key) (e2-churn) (sxhash-equal key)))
(let ((table (read (concat "#s(hash-table test e2-test data ("
                           "\"key-one\" \"value-one\" \"key-two\" (\"value\" \"two\") "
                           "\"key-three\" \"value-three\"))"))))
  (let (pairs)
    (maphash (lambda (k v) (push (list k v) pairs)) table)
    (prin1 (list (hash-table-count table) (nreverse pairs))))
  (terpri))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_search_keeps_its_cached_pattern_while_syntax_propertize_collects() {
    // search.c:compile_pattern marks the cache cell busy and the search
    // reads `cp->buf' through the cell; a syntax-propertize-function the
    // matcher runs, which replaces the buffer's syntax table, searches
    // with the same pattern and another (each compiled into a cell of its
    // own) and collects, leaves the running search its pattern.  GNU
    // 30.2: ((44 "xx") (47 "yy") (nil 1) (44 "xx" 1)), as before.
    let corpus = Corpus::new();
    let program = corpus.write(
        "search-propertize.el",
        r##";;; -*- lexical-binding: t -*-
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defvar e2-calls 0)
(defun e2-churn ()
  (garbage-collect) (dotimes (_ 60000) (make-string 7 ?z)) (garbage-collect))
(with-temp-buffer
  (insert (make-string 41 ?\s) "xx-yy" "  ")
  (put-text-property 20 30 'syntax-table '(0))
  (setq-local parse-sexp-lookup-properties t)
  (setq-local syntax-propertize-function
              (lambda (_start _end)
                (setq e2-calls (1+ e2-calls))
                (let ((table (make-syntax-table)))
                  (modify-syntax-entry ?- "w" table)
                  (set-syntax-table table))
                (save-excursion (save-match-data
                  (goto-char (point-min))
                  (re-search-forward "\\sw+" nil t)
                  (re-search-forward "\\sw+\\(?:-\\sw+\\)?" nil t)))
                (e2-churn)))
  (setq-local syntax-propertize--done -1)
  (goto-char (point-min))
  (prin1 (list (list (re-search-forward "\\sw+" nil t) (match-string 0))
               (list (re-search-forward "\\sw+" nil t) (match-string 0))
               (list (re-search-forward "\\sw+" nil t) e2-calls)
               (progn (goto-char (point-min))
                      (list (re-search-forward "\\sw+" nil t) (match-string 0)
                            e2-calls))))
  (terpri))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_change_runs_the_overlay_hooks_its_buffer_last_recorded() {
    // buffer.c:report_overlay_modification records the overlays' hooks
    // before a change in last_overlay_modification_hooks, staticpro'd,
    // and runs after it what the vector holds then: a `deactivate-mark'
    // watcher that changes another buffer with overlays (after
    // signal_before_change, at prepare_to_modify_buffer_1's Fset)
    // records that buffer's hooks over the first buffer's, and the
    // first change's after-hooks run none of its own (the recorded
    // overlay is not in the current buffer).  GNU 30.2 prints ("abXcdef"
    // "0123x456789" ((a nil) (b nil) (b t))).
    let corpus = Corpus::new();
    let program = corpus.write(
        "overlay-hooks-recorded.el",
        r##";;; -*- lexical-binding: t -*-
(defvar e2-log nil)
(defvar e2-b (generate-new-buffer "e2-b"))
(with-current-buffer e2-b
  (insert "0123456789")
  (overlay-put (make-overlay 2 8) 'modification-hooks
               (list (lambda (_o after &rest _) (push (list 'b after) e2-log)))))
(defvar e2-nest nil)
(add-variable-watcher
 'deactivate-mark
 (lambda (_s _n op _w)
   (when (and e2-nest (eq op 'set))
     (setq e2-nest nil)
     (with-current-buffer e2-b (goto-char 5) (insert "x")))))
(with-temp-buffer
  (insert "abcdef")
  (overlay-put (make-overlay 2 5) 'modification-hooks
               (list (lambda (_o after &rest _) (push (list 'a after) e2-log))))
  (goto-char 3)
  (setq e2-nest t)
  (insert "X")
  (prin1 (list (buffer-string) (with-current-buffer e2-b (buffer-string))
               (reverse e2-log))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn kill_all_local_variables_leaves_killed_a_hook_its_watcher_killed() {
    // buffer.c:reset_buffer_local_variables holds the binding's cons
    // (`tmp') across a partially permanent hook's watchers: when its own
    // `makunbound' watcher kills the binding, XCDR (XCAR (tmp)) is still
    // the value the binding had (swap_in_global_binding wrote it back),
    // the kept elements are computed from it and told to the watchers,
    // and XSETCDR stores them into the cons no longer in the buffer's
    // list, so the variable stays killed.  GNU 30.2 prints (nil nil
    // ((makunbound nil t) (makunbound (e2-kept) t))); round 439 made the
    // binding again with (e2-kept), and this round so far made it again
    // empty and told the watchers nil.
    let corpus = Corpus::new();
    let program = corpus.write(
        "killall-hook-killed.el",
        r##";;; -*- lexical-binding: t -*-
(defvar e2-h nil)
(defvar e2-log nil)
(put 'e2-h 'permanent-local 'permanent-local-hook)
(defun e2-kept ()) (put 'e2-kept 'permanent-local-hook t)
(defun e2-other ())
(defvar e2-inside nil)
(add-variable-watcher
 'e2-h (lambda (_s new op where)
         (push (list op new (bufferp where)) e2-log)
         (when (and (eq op 'makunbound) (not e2-inside))
           (let ((e2-inside t)) (kill-local-variable 'e2-h)))))
(with-temp-buffer
  (setq-local e2-h (list 'e2-other 'e2-kept))
  (setq e2-log nil)
  (kill-all-local-variables)
  (prin1 (list (local-variable-p 'e2-h) e2-h (reverse e2-log))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn treesit_pattern_expand_maps_its_elements_through_the_function() {
    // treesit.c:Ftreesit_pattern_expand expands a vector or list with
    // Fmapconcat (Qtreesit_pattern_expand, pattern, " "), which calls
    // the function by its symbol on each element as it reaches it, and
    // concat3 keeps the pieces' properties; treesit-query-expand is the
    // same Fmapconcat over the query.  An advice sees every element.
    // GNU 30.2 prints (#("(a ZZ [ZZ . \"s\"])" 3 5 (face bold) 7 9 (face
    // bold)) #("ZZ (b @c)" 0 2 (face bold)) 11).
    let corpus = Corpus::new();
    let program = corpus.write(
        "treesit-pattern-advice.el",
        r##";;; -*- lexical-binding: t -*-
(defvar e2-seen nil)
(advice-add 'treesit-pattern-expand :around
            (lambda (f p)
              (push p e2-seen)
              (if (eq p 'zz) (propertize "ZZ" 'face 'bold) (funcall f p))))
(prin1 (list (treesit-pattern-expand '(a zz [zz :anchor "s"]))
             (treesit-query-expand '(zz (b @c)))
             (length e2-seen)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn treesit_pattern_expand_maps_through_its_own_symbol_after_unintern() {
    // treesit.c's Fmapconcat calls name Qtreesit_pattern_expand, the
    // symbol syms_of_treesit interned at startup, not whatever symbol
    // the name reads as later: with the name uninterned, both subrs
    // still expand through the original symbol's function.
    // GNU 30.2 prints ("(a b [c d])" "(a) b").
    let corpus = Corpus::new();
    let program = corpus.write(
        "treesit-pattern-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((f (symbol-function 'treesit-pattern-expand))
      (q (symbol-function 'treesit-query-expand)))
  (unintern "treesit-pattern-expand" obarray)
  (prin1 (list (condition-case e (funcall f '(a b [c d])) (error e))
               (condition-case e (funcall q '((a) b)) (error e)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn sort_takes_value_lt_and_identity_by_their_symbols_after_unintern() {
    // sort.c's tim_sort compares PREDICATE with Qvaluelt and KEYFUNC
    // with Qidentity by EQ: the symbols fns.c interned at startup stay
    // the defaults after an unintern of their names, and the symbols
    // interned since are ordinary functions, void here.
    // GNU 30.2 prints ((1 2 3) (void-function value<) (1 2 3)
    // (void-function identity)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "sort-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old-lt 'value<) (old-id 'identity) (id-fn (symbol-function 'identity)))
  (unintern "value<" obarray)
  (unintern "identity" obarray)
  (let ((new-lt (intern "value<")) (new-id (intern "identity")))
    (prin1 (list (sort (list 3 1 2) :lessp old-lt)
                 (condition-case e (sort (list 3 1 2) :lessp new-lt) (error e))
                 (sort (list 3 1 2) :key old-id)
                 (condition-case e (sort (list 3 1 2) :key new-id) (error e))))
    (fset new-id id-fn)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn parse_partial_sexp_takes_syntax_table_by_its_symbol_after_unintern() {
    // syntax.c's Fparse_partial_sexp reads COMMENTSTOP as -1 when it is
    // EQ to Qsyntax_table, any other non-nil value as 1: a symbol of the
    // name interned after an unintern stops at the comment's start, not
    // after the string's.  GNU 30.2 prints (2 10).
    let corpus = Corpus::new();
    let program = corpus.write(
        "ppss-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old 'syntax-table))
  (unintern "syntax-table" obarray)
  (let ((new (intern "syntax-table")))
    (with-temp-buffer
      (insert "\"ab\" ;c\nd")
      (prin1 (list (progn (parse-partial-sexp 1 (point-max) nil nil nil old) (point))
                   (progn (parse-partial-sexp 1 (point-max) nil nil nil new) (point)))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn secure_hash_takes_iv_auto_by_its_symbol_after_unintern() {
    // fns.c's extract_data_from_object tests OBJECT with EQ against
    // Qiv_auto: after an unintern of the name the symbol interned since
    // is an invalid object.  GNU 30.2 prints (32 (error "Invalid object
    // argument" iv-auto)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "iv-auto-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old 'iv-auto))
  (unintern "iv-auto" obarray)
  (let ((new (intern "iv-auto")))
    (prin1 (list (length (secure-hash 'md5 old 4))
                 (condition-case e (secure-hash 'md5 new 4) (error e))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn face_attributes_take_unspecified_by_its_symbol_after_unintern() {
    // xfaces.c's UNSPECIFIEDP is EQ (ATTR, Qunspecified): the symbol
    // interned after an unintern of the name is an ordinary value, not
    // relative and not merged away.  GNU 30.2 prints (t nil "red" t t t).
    let corpus = Corpus::new();
    let program = corpus.write(
        "unspecified-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old 'unspecified))
  (unintern "unspecified" obarray)
  (let ((new (intern "unspecified")))
    (prin1 (list (face-attribute-relative-p :foreground old)
                 (face-attribute-relative-p :foreground new)
                 (merge-face-attribute :foreground old "red")
                 (eq new (merge-face-attribute :foreground new "red"))
                 (face-attribute-relative-p :height old)
                 (face-attribute-relative-p :height new)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn treesit_pattern_keywords_are_their_symbols_after_unintern() {
    // treesit.c's Ftreesit_pattern_expand tests PATTERN with BASE_EQ
    // against QCanchor, QCquestion, QCstar, QCplus, QCequal, QCmatch and
    // QCpred: after an unintern of the names the keywords interned since
    // are printed as any other symbol.  GNU 30.2 prints (("." "?" "*"
    // "+" "#equal" "#match" "#pred") (":anchor" ":?" ":*" ":+" ":equal"
    // ":match" ":pred") ". ? * + #equal #match #pred" ":anchor :? :* :+
    // :equal :match :pred").
    let corpus = Corpus::new();
    let program = corpus.write(
        "treesit-keywords-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((olds (list :anchor :? :* :+ :equal :match :pred))
      (names '(":anchor" ":?" ":*" ":+" ":equal" ":match" ":pred")))
  (dolist (n names) (unintern n obarray))
  (let ((news (mapcar #'intern names)))
    (prin1 (list (mapcar #'treesit-pattern-expand olds)
                 (mapcar #'treesit-pattern-expand news)
                 (treesit-query-expand olds)
                 (treesit-query-expand news)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn treesit_load_name_override_is_found_by_its_symbol() {
    // treesit.c's treesit_find_override_name compares each entry's
    // language with LANGUAGE_SYMBOL by EQ: an entry made for a symbol
    // that has been uninterned overrides only that symbol's library,
    // and the symbol interned since loads by its own name.  The test
    // reads only which library each failure names, as the candidate
    // lists differ by the libraries' versions.  GNU 30.2 prints ((nil
    // not-found t nil) (nil not-found nil t)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "treesit-override-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old (intern "r442lang")))
  (setq treesit-load-name-override-list
        (list (list old "libtree-sitter-r442other" "tree_sitter_r442other")))
  (unintern "r442lang" obarray)
  (let ((new (intern "r442lang")))
    (prin1 (mapcar (lambda (language)
                     (let ((answer (treesit-language-available-p language t)))
                       (list (car answer) (cadr answer)
                             (and (string-search "r442other" (nth 2 answer)) t)
                             (and (string-search "r442lang" (nth 2 answer)) t))))
                   (list old new)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn where_is_internal_skips_the_mouse_prefixes_by_their_symbols() {
    // keymap.c's where_is_internal skips, without menus, a map reached by
    // a sequence whose first event's base is in Vmouse_events (Fmemq of
    // the symbols syms_of_keymap listed): a prefix of the name interned
    // after an unintern of `mode-line' is an ordinary event.  GNU 30.2
    // prints (nil [mode-line 98] ([mode-line 97]) ([mode-line 98])).
    let corpus = Corpus::new();
    let program = corpus.write(
        "where-is-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((map (make-sparse-keymap)) (old 'mode-line))
  (define-key map (vector old ?a) 'r442-a)
  (unintern "mode-line" obarray)
  (let ((new (intern "mode-line")))
    (define-key map (vector new ?b) 'r442-b)
    (prin1 (list (where-is-internal 'r442-a (list map) t)
                 (where-is-internal 'r442-b (list map) t)
                 (where-is-internal 'r442-a (list map))
                 (where-is-internal 'r442-b (list map))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn init_image_library_takes_an_image_type_by_its_symbol_after_unintern() {
    // image.c's lookup_image_type compares TYPE with EQ against each
    // image type's symbol: after an unintern of the names the symbols
    // interned since name no type.  GNU 30.2 prints (t t t t)((t t t t)
    // (nil nil nil nil)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "image-type-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((olds (list 'pbm 'png 'xbm 'svg)) (names '("pbm" "png" "xbm" "svg")))
  (prin1 (mapcar #'init-image-library olds))
  (dolist (n names) (unintern n obarray))
  (prin1 (list (mapcar #'init-image-library olds)
               (mapcar #'init-image-library (mapcar #'intern names)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn locale_info_takes_its_items_by_their_symbols_after_unintern() {
    // fns.c's Flocale_info compares ITEM with EQ against Qcodeset,
    // Qdays, Qmonths and Qpaper: the symbols interned after an unintern
    // of the names are no items, and the answer is nil.  GNU 30.2 under
    // LC_ALL=C prints (("ANSI_X3.4-1968" [...] [...] (210 297)) (nil
    // nil nil nil)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "locale-info-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((olds (list 'codeset 'days 'months 'paper))
      (names '("codeset" "days" "months" "paper")))
  (dolist (n names) (unintern n obarray))
  (let ((news (mapcar #'intern names)))
    (prin1 (list (mapcar #'locale-info olds)
                 (mapcar #'locale-info news)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn signal_process_reads_an_uninterned_signal_name() {
    // process.c's Fsignal_process reads a symbol's SYMBOL_NAME, whatever
    // obarray it is in: an uninterned `0' names signal 0, which tests
    // the process and answers 0.  GNU 30.2 prints 0.
    let corpus = Corpus::new();
    let program = corpus.write(
        "signal-name-uninterned.el",
        r##";;; -*- lexical-binding: t -*-
(prin1 (condition-case e (signal-process (emacs-pid) (make-symbol "0")) (error e)))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn treesit_reads_an_uninterned_language_name() {
    // treesit.c's treesit_load_language builds the library's name from
    // Fsymbol_name (language_symbol): an uninterned language names the
    // same library as an interned one of its name.  The test reads only
    // the library named, as the candidate lists differ by the libraries'
    // versions.  GNU 30.2 prints (nil not-found t).
    let corpus = Corpus::new();
    let program = corpus.write(
        "treesit-language-uninterned.el",
        r##";;; -*- lexical-binding: t -*-
(let ((answer (treesit-language-available-p (make-symbol "r442u") t)))
  (prin1 (list (car answer) (cadr answer)
               (and (string-match-p "libtree-sitter-r442u[.:]" (nth 2 answer)) t))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn find_operation_coding_system_names_an_uninterned_operation() {
    // coding.c's Ffind_operation_coding_system prints SDATA (SYMBOL_NAME
    // (operation)) in its error.  GNU 30.2 prints ((error "Too few
    // arguments") (error "Too few arguments for operation
    // `insert-file-contents'")).
    let corpus = Corpus::new();
    let program = corpus.write(
        "find-operation-uninterned.el",
        r##";;; -*- lexical-binding: t -*-
(let ((s (make-symbol "insert-file-contents")))
  (put s 'target-idx 0)
  (prin1 (list (condition-case e (find-operation-coding-system s) (error e))
               (progn (put s 'target-idx 3)
                      (condition-case e (find-operation-coding-system s 1) (error e))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn json_serialize_reads_a_key_by_its_name_as_it_is_now() {
    // json.c's json_out_object writes SYMBOL_NAME (key): a symbol whose
    // name string was changed after it was interned is written with the
    // name it has now.  GNU 30.2 prints ("x442key" "{\"x442key\":1}"
    // "{\"x442key\":2}").
    let corpus = Corpus::new();
    let program = corpus.write(
        "json-key-renamed.el",
        r##";;; -*- lexical-binding: t -*-
(let ((k (intern (copy-sequence "r442key"))))
  (aset (symbol-name k) 0 ?x)
  (prin1 (list (symbol-name k)
               (json-serialize (list (cons k 1)))
               (json-serialize (list k 2)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn messages_read_uninterned_private_and_renamed_symbols_by_their_names() {
    // print.c, doprnt.c and the C messages read SYMBOL_NAME: an
    // uninterned or a private obarray's symbol prints its name, and a
    // symbol whose name string was changed prints the name it has now,
    // in format-message, an error's message and the top level's report.
    // Round 441 gives GNU's answers; the test guards them.  GNU 30.2
    // prints ("foo bar" "Symbol's function definition is void: x442abc"
    // "Symbol's value as variable is void: zoo") and reports the void
    // function x442abc.
    let corpus = Corpus::new();
    let program = corpus.write(
        "messages-renamed.el",
        r##";;; -*- lexical-binding: t -*-
(let ((s (intern (copy-sequence "r442abc"))))
  (aset (symbol-name s) 0 ?x)
  (prin1 (list (format-message "%s %S" (make-symbol "foo") (intern "bar" (obarray-make)))
               (condition-case e (funcall s) (error (error-message-string e)))
               (condition-case e (symbol-value (make-symbol "zoo"))
                 (error (error-message-string e)))))
  (terpri)
  (funcall s))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn mapatoms_visits_only_the_initial_obarray_s_symbols() {
    // lread.c's map_obarray walks the obarray's buckets: an uninterned
    // symbol, a private obarray's and one uninterned since are not
    // visited (`r442-count' itself is the first of the name).  Round 441
    // gives GNU's answer; the test guards it.  GNU 30.2 prints (1 3 2
    // 1).
    let corpus = Corpus::new();
    let program = corpus.write(
        "mapatoms-count.el",
        r##";;; -*- lexical-binding: t -*-
(defun r442-count ()
  (let ((n 0))
    (mapatoms (lambda (s) (when (string-prefix-p "r442-" (symbol-name s)) (setq n (1+ n)))))
    n))
(let ((before (r442-count)) (ob (obarray-make)))
  (intern "r442-a") (intern "r442-b") (make-symbol "r442-c") (intern "r442-d" ob)
  (let ((mid (r442-count)))
    (unintern "r442-a" obarray)
    (prin1 (list before mid (r442-count)
                 (let ((n 0)) (mapatoms (lambda (_) (setq n (1+ n))) ob) n)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_face_made_after_unintern_holds_unspecified_as_its_symbol() {
    // xfaces.c's Finternal_make_lisp_face fills a new face's vector
    // with Qunspecified, and Fface_attributes_as_vector its own: after
    // an unintern of the name they hold the old symbol, which
    // UNSPECIFIEDP (EQ against Qunspecified) takes for unspecified.
    // GNU 30.2 prints (t t "red" t t).
    let corpus = Corpus::new();
    let program = corpus.write(
        "face-made-after-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old 'unspecified))
  (unintern "unspecified" obarray)
  (intern "unspecified")
  (internal-make-lisp-face 'r443f)
  (let ((v (internal-get-lisp-face-attribute 'r443f :foreground t)))
    (prin1 (list (eq v old)
                 (face-attribute-relative-p :foreground v)
                 (merge-face-attribute :foreground v "red")
                 (internal-lisp-face-empty-p 'r443f t)
                 (eq (aref (face-attributes-as-vector nil) 1) old)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn transient_mark_mode_only_ends_after_unintern_of_identity() {
    // keyboard.c's command_loop_1, after a command with the mark
    // active, sets transient-mark-mode from `only' to Qidentity and
    // from a value EQ to Qidentity to nil: after an unintern of
    // `identity' the mode still ends after the second command.
    // post-command-hook sees each value before the loop changes it.
    // GNU 30.2 prints ((("only" nil) ("only" nil) ("identity" t) ("nil"
    // nil) ("nil" nil)) nil nil).
    let corpus = Corpus::new();
    let program = corpus.write(
        "tmm-only-after-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(let ((old 'identity) (log nil))
  (unintern "identity" obarray)
  (fset (intern "identity") (symbol-function old))
  (switch-to-buffer (get-buffer-create "r443-tmm"))
  (insert "abcdefghij")
  (goto-char 1)
  (push-mark (point) t t)
  (setq transient-mark-mode 'only)
  (add-hook 'post-command-hook
            (lambda ()
              (push (list (if (symbolp transient-mark-mode)
                              (symbol-name transient-mark-mode)
                            transient-mark-mode)
                          (eq transient-mark-mode old))
                    log)))
  (execute-kbd-macro (kbd "C-f C-f C-f C-f"))
  (prin1 (list (nreverse log) transient-mark-mode (eq transient-mark-mode old))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn void_variable_is_signalled_with_its_symbol_after_unintern() {
    // data.c's Fsymbol_value and Fdefault_value, eval.c's eval_sub and
    // Fdefault_toplevel_value, buffer.c's Fbuffer_local_value and the
    // byte-code varref signal with xsignal1 (Qvoid_variable, ...): after
    // an unintern of the name the signal is the old symbol, an error
    // condition-case catches with its message.  GNU 30.2 prints six
    // (t "Symbol's value as variable is void: r443-unbound").
    let corpus = Corpus::new();
    let program = corpus.write(
        "void-variable-after-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(defvar r443-unbound nil)
(makunbound 'r443-unbound)
(let ((old 'void-variable))
  (unintern "void-variable" obarray)
  (intern "void-variable")
  (prin1 (mapcar (lambda (f)
                   (condition-case e (progn (funcall f) 'no-error)
                     (error (list (eq (car e) old) (error-message-string e)))))
                 (list (lambda () (symbol-value 'r443-unbound))
                       (lambda () (eval 'r443-unbound))
                       (lambda () (default-value 'r443-unbound))
                       (lambda () (default-toplevel-value 'r443-unbound))
                       (lambda () (buffer-local-value 'r443-unbound (current-buffer)))
                       (make-byte-code 0 "\010\207" [r443-unbound] 1)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn values_the_c_code_stores_are_its_symbols_after_unintern() {
    // GNU's C stores the symbols it interned at startup: syntax.c's
    // Fparse_partial_sexp Qsyntax_table for a generic comment's style,
    // coding.c's produce_charset the Qcharset property and
    // Ffind_coding_systems_region_internal Qraw_text, keymap.c's
    // Fcopy_keymap Qkeymap and minibuf.c's Ftest_completion Qlambda as a
    // function table's action.  After an unintern of each name they are
    // the old symbols.  GNU 30.2 prints t for each.
    let corpus = Corpus::new();
    let program = corpus.write(
        "stores-after-unintern.el",
        r##";;; -*- lexical-binding: t -*-
(defun r443-show (label value) (princ (format "%s: %S\n" label value)))
(r443-show "ppss-comment-style"
           (let ((old 'syntax-table))
             (unintern "syntax-table" obarray)
             (intern "syntax-table")
             (with-temp-buffer
               (let ((table (make-syntax-table)))
                 (modify-syntax-entry ?! "!" table)
                 (set-syntax-table table)
                 (insert "a ! b")
                 (eq (nth 7 (parse-partial-sexp 1 5)) old)))))
(r443-show "decode-charset"
           (let ((old 'charset))
             (unintern "charset" obarray)
             (intern "charset")
             (eq (car (text-properties-at
                       0 (decode-coding-string "\e$B$\"\e(B" 'iso-2022-jp)))
                 old)))
(r443-show "find-coding-systems"
           (let ((old 'raw-text))
             (unintern "raw-text" obarray)
             (intern "raw-text")
             (condition-case e
                 (and (memq old (find-coding-systems-region-internal (string #x3042 ?a) nil)) t)
               (error e))))
(r443-show "copy-keymap"
           (let ((old 'keymap) (m (make-sparse-keymap)))
             (unintern "keymap" obarray)
             (intern "keymap")
             (eq (car (copy-keymap m)) old)))
(r443-show "test-completion"
           (let* ((seen nil) (old 'lambda) (table (lambda (_s _p action) (setq seen action) nil)))
             (unintern "lambda" obarray)
             (intern "lambda")
             (test-completion "a" table)
             (eq seen old)))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn lookup_image_map_takes_a_hot_spot_shape_by_its_symbol() {
    // xdisp.c's on_hot_spot_p tests an area's shape with EQ against
    // Qrect, Qcircle and Qpoly: after an unintern of a shape's name the
    // symbol interned since is no shape, nor is an uninterned one of the
    // name.  GNU 30.2 prints ((((rect (0 . 0) 10 . 10) area-old) nil
    // nil) (((circle (5 . 5) . 3) area-old) nil nil) (((poly . [0 0 10 0
    // 10 10 0 10]) area-old) nil nil)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "hot-spot-shapes.el",
        r##";;; -*- lexical-binding: t -*-
(defun r443-maps (kind shape)
  (let* ((old (intern kind))
         (map-old (list (list (cons old shape) 'area-old)))
         (_ (unintern kind obarray))
         (new (intern kind))
         (map-new (list (list (cons new shape) 'area-new)))
         (map-un (list (list (cons (make-symbol kind) shape) 'area-un))))
    (list (lookup-image-map map-old 5 5) (lookup-image-map map-new 5 5)
          (lookup-image-map map-un 5 5))))
(prin1 (list (r443-maps "rect" (cons (cons 0 0) (cons 10 10)))
             (r443-maps "circle" (cons (cons 5 5) 3))
             (r443-maps "poly" (vector 0 0 10 0 10 10 0 10))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn json_serialize_signals_a_key_s_name_that_is_not_unicode() {
    // json.c's json_out_object writes SYMBOL_NAME (key) with
    // json_out_string, whose string_not_unicode signals
    // (wrong-type-argument json-value-p STR): the key's name string
    // itself, for a unibyte non-ASCII name, a raw byte or one changed
    // to a raw byte after the symbol was made.  GNU 30.2 prints
    // ((wrong-type-argument json-value-p t nil (233) t)
    // (wrong-type-argument json-value-p t t (4194281) t)
    // (wrong-type-argument json-value-p t t (4194281 122) t)
    // "{\"ok\":1}").
    let corpus = Corpus::new();
    let program = corpus.write(
        "json-key-not-unicode.el",
        r##";;; -*- lexical-binding: t -*-
(defun r443-json (s)
  (condition-case e (json-serialize (list (cons s 1)))
    (error (let ((datum (nth 2 e)))
             (list (car e) (nth 1 e) (stringp datum)
                   (and (stringp datum) (multibyte-string-p datum))
                   (and (stringp datum) (append datum nil))
                   (eq datum (symbol-name s)))))))
(prin1 (list (r443-json (make-symbol "\351"))
             (r443-json (make-symbol (string-to-multibyte "\351")))
             (let* ((name (copy-sequence "zz")) (s (make-symbol name)))
               (aset name 0 #x3fffe9)
               (r443-json s))
             (r443-json (make-symbol "ok"))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[cfg(unix)]
#[test]
fn a_mouse_command_gets_its_event_as_callint_c_gives_it() {
    // A click the terminal reports (xt-mouse's translation) runs its
    // `mouse-1' binding with the click, the command's keys giving the
    // `e' code its event; a click on the menu bar runs
    // `menu-bar-open-mouse', whose menu C-g cancels.  post-command-hook
    // notes each command and its keys.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "mouse.el",
        r#"(xterm-mouse-mode 1)
(defvar ms-log nil)
(global-set-key [mouse-1]
  (lambda (e) (interactive "e")
    (push (list 'click (car e) (posn-point (event-start e))) ms-log)))
(define-key global-map [down-mouse-1] nil)
(add-hook 'post-command-hook
  (lambda ()
    (push (list (if (symbolp this-command) this-command 'lambda)
                (mapcar (lambda (k) (if (consp k) (car k) k)) (this-command-keys-vector)))
          ms-log)))
(global-set-key [f6]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "mouse.out" command-line-default-directory)
      (insert (format "%S\n" (reverse ms-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[<0;5;3M"),
        (0.1, b"\x1b[<0;5;3m"),
        (1.0, b"\x1b[<0;2;1M"),
        (0.1, b"\x1b[<0;2;1m"),
        (1.5, b"\x07"),
        (1.0, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "mouse.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "mouse.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_click_on_a_prompting_keymap_menus_as_read_char_x_menu_prompt_does() {
    // read_char after a click (an event with parameters) echoes the keys
    // at once, then pops up the keymap's menu (read_char_x_menu_prompt):
    // C-g refuses it, so read_key_sequence returns -1 and no command runs;
    // a choice is recorded as record_menu_key records it, after the keys
    // the menu read, and echoed.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "menu.el",
        r#"(xterm-mouse-mode 1)
(defvar ms-log nil)
(defvar pick-map (make-sparse-keymap "Pick"))
(defun pick-b () (interactive) (push 'ran-b ms-log))
(defun pick-a () (interactive) (push 'ran-a ms-log))
(define-key pick-map [b] '(menu-item "Bee" pick-b))
(define-key pick-map [a] '(menu-item "Ay" pick-a))
(global-set-key [mouse-3] pick-map)
(global-set-key [down-mouse-3] nil)
(add-hook 'pre-command-hook
  (lambda () (push (list 'pre (if (symbolp this-command) this-command 'lambda)) ms-log)))
(add-hook 'post-command-hook
  (lambda ()
    (push (list 'post (if (symbolp this-command) this-command 'lambda) this-original-command
                (mapcar (lambda (k) (if (consp k) (car k) k)) (this-command-keys-vector))
                (if (consp last-nonmenu-event) (car last-nonmenu-event) last-nonmenu-event)
                (current-message))
          ms-log)))
(global-set-key [f6]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "menu.out" command-line-default-directory)
      (insert (format "%S\n" (reverse ms-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[<2;5;3M"),
        (0.1, b"\x1b[<2;5;3m"),
        (1.5, b"\x07"),
        (1.0, b"\x1b[<2;5;3M"),
        (0.1, b"\x1b[<2;5;3m"),
        (1.5, b"\x1b[B"),
        (0.3, b"\r"),
        (1.0, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "menu.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "menu.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn unread_events_unwrap_as_read_char_unwraps_them() {
    // read_char takes `(t . EVENT)' as not reread, `(no-record . EVENT)'
    // as reread and already recorded, then undoes read_char_x_menu_prompt's
    // `(EVENT . disabled)' for a symbol or fixnum, which counts as a menu
    // event for `last-nonmenu-event'; x_popup_menu_1 measures a list of
    // keymaps with list_length before reading any of them.
    let corpus = Corpus::new();
    let program = corpus.write(
        "unread.el",
        r##"(defun show (tag form)
  (princ (format "%s %S\n" tag (condition-case err (funcall form) (error (list 'ERR err))))))
(defun rks (events)
  (let ((unread-command-events events))
    (list (read-key-sequence nil) (this-command-keys-vector)
          last-input-event last-nonmenu-event unread-command-events)))
(define-key global-map "\C-cz" 'ignore)
(show "plain" (lambda () (rks (list ?\C-c ?z))))
(show "dis" (lambda () (rks (list '(3 . disabled) '(122 . disabled)))))
(show "dis1" (lambda () (rks (list 3 '(122 . disabled)))))
(show "t-dis" (lambda () (rks (list '(t . (3 . disabled)) '(no-record . (122 . disabled))))))
(show "t" (lambda () (rks (list '(t . 3) '(t . 122)))))
(show "norec" (lambda () (rks (list '(no-record . 3) '(no-record . 122)))))
(show "dis-str" (lambda () (rks (list '("x" . disabled)))))
(show "menu-bar" (lambda () (let ((last-nonmenu-event 'before)) (rks (list 'menu-bar ?\C-c ?z)))))
(show "recent" (lambda () (let ((unread-command-events (list '(no-record . 97) '(t . 98) 99)))
   (list (read-event) (read-event) (read-event) (append (last (append (recent-keys) nil) 3) nil)))))
(defvar m (make-sparse-keymap "Title"))
(define-key m [a] '(menu-item "A" ignore))
(setq x-pre-popup-menu-hook (list (lambda () (princ "hook\n"))))
(show "dotted-maps" (lambda () (x-popup-menu t (cons m 5))))
(show "circ-maps" (lambda () (let ((l (list m m))) (setcdr (cdr l) l) (x-popup-menu t l))))
(show "maps-2" (lambda () (x-popup-menu t (list m (make-sparse-keymap "Two")))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[cfg(unix)]
#[test]
fn a_tty_menu_tracks_the_mouse_and_holds_off_collection_as_term_c_does() {
    // read_menu_input sets `track-mouse' to t around read_menu_command, so
    // xt-mouse reports the pointer's motion and the item under it is the
    // one RET picks; a timer run inside the menu sees `track-mouse' t,
    // `inhibit-redisplay' t and `garbage-collect' returning nil, since
    // tty_menu_show inhibits collection while the menu shows; both are as
    // they were once the menu is gone.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "track.el",
        r#"(xterm-mouse-mode 1)
(defvar ms-log nil)
(defvar mm-map (make-sparse-keymap "MousePick"))
(define-key mm-map [three] '(menu-item "Three" (lambda () (interactive) (push 'three ms-log))))
(define-key mm-map [two] '(menu-item "Two" (lambda () (interactive) (push 'two ms-log))))
(define-key mm-map [one] '(menu-item "One" (lambda () (interactive) (push 'one ms-log))))
(global-set-key [mouse-3] mm-map)
(global-set-key [down-mouse-3] nil)
(defvar mp-a (make-sparse-keymap "PA"))
(define-key mp-a [b] '(menu-item "Bee" ignore))
(define-key mp-a [a] '(menu-item "Ay" ignore))
(global-set-key [f5] (lambda () (interactive)
  (run-at-time 0.5 nil (lambda () (push (list 'timer track-mouse inhibit-redisplay (and (garbage-collect) t)) ms-log)))
  (push (list 'menu (x-popup-menu t mp-a) track-mouse) ms-log)))
(global-set-key [f6]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "track.out" command-line-default-directory)
      (insert (format "%S\n" (list (reverse ms-log) track-mouse (and (garbage-collect) t)))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[<2;5;3M"),
        (0.1, b"\x1b[<2;5;3m"),
        (1.5, b"\x1b[<35;6;5M"),
        (0.5, b"\r"),
        (1.0, b"\x1b[15~"),
        (1.5, b"\x1b[B"),
        (0.3, b"\r"),
        (1.0, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "track.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "track.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn read_char_auto_saves_and_redisplays_as_keyboard_c_does() {
    // read_char auto-saves when more than `auto-save-interval' (and 20)
    // input events have come since the last auto-save and no input is
    // pending, and, for a key sequence the command loop reads, once
    // `auto-save-timeout' seconds (a quarter of it times the buffer's
    // delay level, four for a small one) pass without input; Fredisplay
    // with input pending and `redisplay-dont-pause' nil does nothing.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "autosave.el",
        r#"(defvar as-log nil)
(setq auto-save-interval 20 auto-save-timeout 1000)
(find-file (expand-file-name "f.txt" (make-temp-file "as" t)))
(add-hook 'auto-save-hook (lambda () (push (list 'save num-nonmacro-input-events) as-log)))
(global-set-key [f5] (lambda () (interactive)
  (push (list 'f5 (buffer-size) (and buffer-auto-save-file-name (file-exists-p buffer-auto-save-file-name))) as-log)))
(global-set-key [f7] (lambda () (interactive) (setq auto-save-interval 0 auto-save-timeout 1)))
(global-set-key [f6] (lambda () (interactive)
  (sleep-for 1.5)
  (push (list 'redisplay (let ((redisplay-dont-pause nil)) (redisplay)) (input-pending-p)) as-log)))
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "autosave.out" command-line-default-directory)
      (insert (format "%S\n" (reverse as-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"aaaaaaaaaaaaaaaaaaaaaaaaa"),
        (1.0, b"\x1b[15~"),
        (0.5, b"\x1b[18~"),
        (0.5, b"bbb"),
        (2.5, b"\x1b[15~"),
        (0.5, b"\x1b[17~"),
        (0.3, b"xyz"),
        (2.5, b"\x1b[19~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "autosave.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "autosave.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn special_event_leaving_another_buffer_current_replays_the_key_sequence() {
    // read_char runs a special event's `special-event-map' binding and,
    // when the binding leaves another buffer current, returns -2: the
    // keymaps may have changed, so read_key_sequence puts the keys read so
    // far on the kboard's side queue (which, with one kboard, read_char
    // does not read) and reads the sequence from its start.  The C-x typed
    // before SIGUSR1 is gone, and the b after it inserts itself.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "sigbuf.el",
        r#"(switch-to-buffer "t")
(get-buffer-create "other")
(defvar sb-cmds nil)
(add-hook 'pre-command-hook
  (lambda () (push (list (key-description (this-command-keys)) (buffer-name)) sb-cmds)))
(define-key special-event-map [sigusr1] (lambda () (interactive) (set-buffer "other")))
(global-set-key [f5] (lambda () (interactive)
  (run-at-time 1 nil (lambda () (signal-process (emacs-pid) 'sigusr1)))))
(global-set-key [f6]
  (lambda () (interactive)
    (let ((out (list (with-current-buffer "t" (buffer-string))
                     (with-current-buffer "other" (buffer-string))
                     (reverse sb-cmds))))
      (with-temp-file (expand-file-name "sigbuf.out" command-line-default-directory)
        (insert (format "%S\n" out))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (0.2, b"\x18"),
        (2.0, b"b"),
        (1.0, b"\x1b[17~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "sigbuf.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "sigbuf.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

/// A probe's report of what each redisplay since the last one was asked
/// for: `redisplay--all-windows-cause' and `redisplay--mode-lines-cause'
/// counts but cause 0 (GNU's oracle compiles what it loaded natively at
/// first, its subprocesses' output redisplaying for nothing), and the
/// arguments `pre-redisplay-function' got but nil, the windows named.
#[cfg(unix)]
const REDISPLAY_REPORT: &str = r#"(setq redisplay--all-windows-cause (make-hash-table)
      redisplay--mode-lines-cause (make-hash-table))
(defvar rr-pre nil)
(defvar rr-out nil)
(defvar rr-w1 (selected-window))
(defvar rr-w2 (split-window))
(defun rr-name (w) (cond ((eq w rr-w1) 'w1) ((eq w rr-w2) 'w2) ((window-minibuffer-p w) 'mini) (t w)))
(setq pre-redisplay-function
      (lambda (w) (push (if (consp w) (mapcar #'rr-name w) w) rr-pre)))
(defun rr-causes (h)
  (let (l)
    (maphash (lambda (k v) (unless (eq k 0) (push (cons k v) l))) h)
    (sort l (lambda (a b) (< (car a) (car b))))))
(defun rr-report (tag)
  (push (list tag (rr-causes redisplay--all-windows-cause)
              (rr-causes redisplay--mode-lines-cause) (delq nil (reverse rr-pre)))
        rr-out)
  (clrhash redisplay--all-windows-cause)
  (clrhash redisplay--mode-lines-cause)
  (setq rr-pre nil))
(defvar rr-prev nil)
(global-set-key [f5]
  (lambda () (interactive)
    ;; The first key starts the count: what startup redisplayed is not
    ;; any step's.
    (if rr-prev
        (rr-report rr-prev)
      (clrhash redisplay--all-windows-cause)
      (clrhash redisplay--mode-lines-cause)
      (setq rr-pre nil))
    (let ((step (pop rr-steps))) (setq rr-prev (car step)) (funcall (cdr step)))))
(global-set-key [f8]
  (lambda () (interactive)
    (rr-report rr-prev)
    (with-temp-file (expand-file-name "redisplay.out" command-line-default-directory)
      (insert (format "%S\n" (reverse rr-out))))
    (kill-emacs 0)))
"#;

#[cfg(unix)]
#[test]
fn redisplay_considers_the_windows_marked_as_xdisp_c_does() {
    // redisplay_internal considers every window when
    // windows_or_buffers_changed or update_mode_lines hold a cause, only
    // those marked (REDISPLAY_SOME) when they hold 2, and passes
    // `pre-redisplay-function' t, the marked windows, or nil.  Narrowing
    // a buffer only another window shows asks for nothing; typing in the
    // selected window's own buffer marks no other window.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "flags.el",
        &format!(
            "{REDISPLAY_REPORT}{}",
            r#"(set-window-buffer rr-w2 (get-buffer-create "other"))
(with-current-buffer "other" (dotimes (i 50) (insert (format "line %d\n" i))))
(switch-to-buffer "t")
(defvar rr-steps
  (list (cons 'start #'ignore)
        (cons 'fmlu (lambda () (force-mode-line-update)))
        (cons 'fmlu-all (lambda () (force-mode-line-update t)))
        (cons 'other-insert (lambda () (with-current-buffer "other" (goto-char (point-max)) (insert "x"))))
        (cons 'set-start (lambda () (set-window-start rr-w2 20)))
        (cons 'overlay (lambda () (with-current-buffer "other" (overlay-put (make-overlay 1 5) 'face 'bold))))
        (cons 'narrow (lambda () (with-current-buffer "other" (narrow-to-region 1 30))))
        (cons 'select (lambda () (select-window rr-w2)))
        (cons 'select-back (lambda () (select-window rr-w1)))
        (cons 'modified (lambda () (set-buffer-modified-p nil)))
        (cons 'redraw (lambda () (redraw-display)))))"#
        ),
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, b"\x1b[15~" as &[u8]), 9));
    input.push((1.0, b"abc"));
    input.push((1.0, b"\x1b[15~"));
    input.push((1.0, b"\x1b[15~"));
    input.push((1.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "redisplay.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "redisplay.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn indirect_buffers_the_log_and_margins_mark_windows_as_gnu_does() {
    // buffer_window_count is the base buffer's, so a window showing an
    // indirect buffer is marked by its buffer's changes; message_dolog
    // marks the log buffer; apply_window_adjustment garbages the frame
    // when a window shows margins; and typing then moving point by a
    // character asks check_point_in_composition about the buffer.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "marks.el",
        &format!(
            "{REDISPLAY_REPORT}{}",
            r#"(defvar rr-ind (make-indirect-buffer (get-buffer-create "base") "ind"))
(set-window-buffer rr-w2 rr-ind)
(switch-to-buffer "t")
(defvar rr-steps
  (list (cons 'start #'ignore)
        (cons 'ind-fmlu (lambda () (with-current-buffer "ind" (force-mode-line-update))))
        (cons 'base-insert (lambda () (with-current-buffer "base" (insert "x"))))
        (cons 'ind-update (lambda () (force-window-update rr-ind)))
        (cons 'log-shown (lambda () (set-window-buffer rr-w2 (messages-buffer))))
        (cons 'logged (lambda () (message "logged")))
        (cons 'margins (lambda () (set-window-margins rr-w2 2)))
        (cons 'typed #'ignore)))"#
        ),
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, b"\x1b[15~" as &[u8]), 7));
    input.push((1.0, b"a"));
    input.push((0.5, b"b"));
    input.push((0.5, b"\x02"));
    input.push((1.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "redisplay.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "redisplay.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn messages_resize_the_mini_window_as_xdisp_c_does() {
    // echo_area_display: a message that changes the mini window's height
    // has the frame redisplayed at once and marked again for the next
    // redisplay; resize_echo_area_exactly shrinks the window after the
    // command (causes 42 and 30); `resize-mini-windows' t resizes it
    // exactly, nil never.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "tall.el",
        &format!(
            "{REDISPLAY_REPORT}{}",
            r#"(defvar rr-steps
  (list (cons 'start #'ignore)
        (cons 'tall (lambda () (message "%s" (make-string 130 ?m))))
        (cons 'short (lambda () (message "short")))
        (cons 'cleared (lambda () (message nil)))
        (cons 'exact (lambda () (setq resize-mini-windows t)
                       (message "%s" (make-string 130 ?m))))
        (cons 'exact-short (lambda () (message "short")))
        (cons 'none (lambda () (setq resize-mini-windows nil)
                      (message "%s" (make-string 130 ?m))))))"#
        ),
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, b"\x1b[15~" as &[u8]), 6));
    input.push((1.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "redisplay.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "redisplay.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn face_changes_free_realized_faces_as_xfaces_c_does() {
    // A frame's face definition changing marks the frame for redisplay
    // (f->face_change, fset_redisplay); a change for every frame
    // (clear-face-cache, a face made or copied for new frames) sets
    // face_change, which redisplay_internal turns into cause 47.  The
    // definitions for new frames alone, or a face with `face-no-inherit',
    // ask for nothing, and after anything is displayed init_iterator
    // outside redisplay frees no realized faces
    // (`inhibit-free-realized-faces').
    let corpus = Corpus::new();
    let probe = corpus.write(
        "faces.el",
        &format!(
            "{REDISPLAY_REPORT}{}",
            r#"(defvar rr-steps
  (list (cons 'start #'ignore)
        (cons 'all-frames (lambda () (set-face-attribute 'bold nil :weight 'normal)))
        (cons 'frame (lambda () (set-face-attribute 'bold (selected-frame) :weight 'bold)))
        (cons 'defaults (lambda () (set-face-attribute 'italic t :slant 'normal)))
        (cons 'clear (lambda () (clear-face-cache)))
        (cons 'no-inherit (lambda () (put 'underline 'face-no-inherit t)
                            (set-face-attribute 'underline (selected-frame) :underline nil)))
        (cons 'copy (lambda () (internal-copy-lisp-face 'bold 'rr-copy t nil)))
        (cons 'copy-format (lambda () (internal-copy-lisp-face 'bold 'rr-copy2 t nil)
                             (list (format-mode-line "x") inhibit-free-realized-faces)))))"#
        ),
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, b"\x1b[15~" as &[u8]), 7));
    input.push((1.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "redisplay.out", "C", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "redisplay.out", "C", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn windows_display_from_a_start_inside_a_line_as_start_display_does() {
    // start_display shows a window from its start wherever that falls in
    // a line: a continued line is walked from its start, its first row
    // then beginning at the start with x 0 and the continuation width the
    // walk reached (the wrap-prefix past the line's first row, TABs
    // stopping where they would on the row the start was on, no repeated
    // line number); a truncated line's row begins at the start and
    // hscroll_window_tree measures point from there, its line-number
    // glyphs counted once point lies past the hscroll.  pos_visible_p,
    // buffer_posn_from_coords and posn-at-point (keyboard.c's composition
    // of the two) measure the same display.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "midstart.el",
        r#"(defvar ms-log nil)
(switch-to-buffer (get-buffer-create "mid"))
(dotimes (i 3) (insert (mapconcat (lambda (n) (format "%03d" n)) (number-sequence (* i 100) (+ (* i 100) 99)) "") "\n"))
(goto-char 110) (insert "\t\tT")
(put-text-property 1 200 'wrap-prefix ">>")
(goto-char 150)
(defun ms-grid ()
  (mapcar (lambda (xy) (let ((p (posn-at-x-y (car xy) (cdr xy))))
                         (list (posn-point p) (posn-object-x-y p) (posn-col-row p))))
          '((0 . 0) (2 . 0) (10 . 1) (79 . 0) (78 . 2) (20 . 3))))
(defun ms-report (tag)
  (push (list tag (window-start) (point) (window-hscroll) (window-end nil t)
              (posn-x-y (posn-at-point)) (posn-x-y (posn-at-point (window-start)))
              (pos-visible-in-window-p 200 nil t) (pos-visible-in-window-p 400 nil t)
              (ms-grid))
        ms-log))
(defun ms-f5 () (interactive) (set-window-start nil 105))
(defun ms-f6 () (interactive) (ms-report 'wrapped)
  (setq-local display-line-numbers t) (set-window-start nil 51))
(defun ms-f7 () (interactive) (ms-report 'numbered)
  (setq truncate-lines t) (set-window-start nil 101))
(defun ms-f9 () (interactive) (ms-report 'truncated)
  (set-window-start nil 51))
(defun ms-f10 () (interactive) (ms-report 'truncated-again))
(global-set-key [f5] #'ms-f5)
(global-set-key [f6] #'ms-f6)
(global-set-key [f7] #'ms-f7)
(global-set-key [f9] #'ms-f9)
(global-set-key [f10] #'ms-f10)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "midstart.out" command-line-default-directory)
      (insert (format "%S\n" (reverse ms-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (3.0, b"\x1b[17~"),
        (3.0, b"\x1b[18~"),
        (3.0, b"\x1b[20~"),
        (3.0, b"\x1b[21~"),
        (3.0, b"\x1b[19~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "midstart.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "midstart.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn positions_in_a_window_measure_its_display_as_the_iterator_does() {
    // pos_visible_p's y counts the tab and header lines above the text
    // (start_display's current_y), so posn-at-point, which describes that
    // place with posn-at-x-y, lands on the text below a header line.
    // buffer_posn_from_coords below the last row stops at ZV, and
    // make_lispy_position's COL is it.hpos: the line-number glyphs
    // counted, and past an element's end the cells beyond it.  A start
    // inside text a display string replaces shows the string, and the
    // overlay strings at a start show from their first, after-strings
    // before before-strings, point after them all.  With only the current
    // line hscrolled, rows other than point's are measured unscrolled.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "positions.el",
        r#"(defvar rf-log nil)
(switch-to-buffer (get-buffer-create "rf"))
(dotimes (i 3) (insert (mapconcat (lambda (n) (format "%03d" n)) (number-sequence (* i 100) (+ (* i 100) 99)) "") "\n"))
(insert "a last line without a newline")
(put-text-property 98 104 'display "<DISP>")
(overlay-put (make-overlay 401 401) 'before-string "BEFORE")
(overlay-put (make-overlay 395 401) 'after-string "AFT")
(goto-char 150)
(defun rf-xy (x y)
  (let ((p (posn-at-x-y x y)))
    (list (posn-point p) (posn-object-x-y p) (posn-col-row p))))
(defun rf-report (tag)
  (push (list tag (window-start) (point) (window-hscroll)
              (posn-x-y (posn-at-point)) (posn-col-row (posn-at-point))
              (posn-point (posn-at-point (window-start)))
              (pos-visible-in-window-p 104 nil t) (pos-visible-in-window-p 401 nil t)
              (pos-visible-in-window-p 402 nil t)
              (rf-xy 3 0) (rf-xy 1 1) (rf-xy 5 20) (rf-xy 50 20) (rf-xy 79 3))
        rf-log))
(defun rf-f5 () (interactive) (set-window-start nil 101))
(defun rf-f6 () (interactive) (rf-report 'display-string)
  (setq header-line-format "HDR") (set-window-start nil 400) (goto-char 401))
(defun rf-f7 () (interactive) (rf-report 'overlay-strings)
  (setq-local display-line-numbers t) (set-window-start nil 1) (goto-char 150))
(defun rf-f9 () (interactive) (rf-report 'numbered)
  (setq header-line-format nil) (setq-local display-line-numbers nil)
  (setq truncate-lines t) (setq-local auto-hscroll-mode 'current-line)
  (goto-char 250))
(defun rf-f10 () (interactive) (rf-report 'current-line))
(global-set-key [f5] #'rf-f5)
(global-set-key [f6] #'rf-f6)
(global-set-key [f7] #'rf-f7)
(global-set-key [f9] #'rf-f9)
(global-set-key [f10] #'rf-f10)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "positions.out" command-line-default-directory)
      (insert (format "%S\n" (reverse rf-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (3.0, b"\x1b[17~"),
        (3.0, b"\x1b[18~"),
        (3.0, b"\x1b[20~"),
        (3.0, b"\x1b[21~"),
        (3.0, b"\x1b[19~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "positions.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "positions.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn redisplay_and_the_display_iterator_run_lisp_as_xdisp_c_does() {
    // The display iterator runs `fontification-functions' for the text
    // it passes that is not yet fontified (handle_fontified_prop):
    // pos-visible-in-window-p to POS, or through the window's last row
    // when POS does not show or is t (whose answer is then that row's
    // start), posn-at-x-y to the glyph it lands on, and
    // window-text-pixel-size from FROM's line to TO.  redisplay_window
    // runs a window other than the selected one with its buffer's point
    // at the window's (TEMP_SET_PT_BOTH from w->pointm), so its
    // fontification sees that point.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "iterlisp.el",
        r#"(defvar il-log nil)
(defvar il-calls nil)
(defun il-fontify (pos)
  (push (cons pos (point)) il-calls)
  (put-text-property pos (min (point-max) (+ pos 100)) 'fontified t))
(switch-to-buffer (get-buffer-create "il"))
(dotimes (i 60) (insert (format "line %02d %s\n" i (make-string 60 ?x))))
(goto-char 1)
(setq-local fontification-functions '(il-fontify))
(defun il-reset ()
  (with-silent-modifications
    (put-text-property (point-min) (point-max) 'fontified nil))
  (setq il-calls nil))
(defmacro il-call (tag form)
  `(progn (il-reset)
          (let ((value ,form))
            (push (list ,tag value (mapcar #'car (reverse il-calls))) il-log))))
(defun il-f5 () (interactive)
  (il-call 'visible (pos-visible-in-window-p 700 nil t))
  (il-call 'below (pos-visible-in-window-p 3000 nil t))
  (il-call 'end (pos-visible-in-window-p t nil t))
  (il-call 'xy (posn-point (posn-at-x-y 3 6)))
  (il-call 'size (window-text-pixel-size nil 1 300))
  (with-silent-modifications
    (put-text-property (point-min) (point-max) 'fontified t)))
(defun il-f6 () (interactive)
  (split-window)
  (set-window-point (next-window) 1500)
  (with-silent-modifications
    (put-text-property 1100 (point-max) 'fontified nil))
  (setq il-calls nil)
  (goto-char 200))
(defun il-f7 () (interactive)
  (push (list 'other-window-points
              (delete-dups (mapcar #'cdr il-calls))
              (point) (window-point (next-window)))
        il-log))
(global-set-key [f5] #'il-f5)
(global-set-key [f6] #'il-f6)
(global-set-key [f7] #'il-f7)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "iterlisp.out" command-line-default-directory)
      (insert (format "%S\n" (reverse il-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (3.0, b"\x1b[17~"),
        (3.0, b"\x1b[18~"),
        (3.0, b"\x1b[19~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "iterlisp.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "iterlisp.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn the_display_iterator_fetches_text_where_xdisp_c_fetches_it() {
    // A function in `fontification-functions' that marks one character
    // a call shows each buffer position a display iterator fetches
    // (get_next_display_element, whose handle_stop runs
    // handle_fontified_prop), in order: a row walked to its end fetches
    // through its newline, a continued row through the next row's first
    // element, a row `word-wrap' broke through the element that did not
    // fit, a truncated row through its newline (forward_to_next_line_start,
    // no more than 500 elements past the edge); invisible text and text a
    // display string replaces only where they start; start_display fetches
    // the window's start before walking from its line's start.  So for
    // vertical-motion, move-to-window-line (displayed_window_lines' walk
    // first), pos-visible-in-window-p (POS's whole row when nothing shows
    // before it, the last row whole), posn-at-x-y (to the glyph at X),
    // posn-at-point and window-text-pixel-size (TO itself, no lower than
    // Y-LIMIT's row).  A function that leaves its position unfontified is
    // not called again until the next stop compute_stop_pos finds, and is
    // called with `inhibit-redisplay' bound to t.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "iterfetch.el",
        r#"(defvar ft-log nil)
(defvar ft-decline nil)
(defvar ft-seen nil)
(defvar ft-res nil)
(defun ft-fontify (pos)
  (push pos ft-log)
  (push inhibit-redisplay ft-seen)
  (unless (memq pos ft-decline)
    (put-text-property pos (1+ pos) 'fontified t)))
(switch-to-buffer (get-buffer-create "ft"))
(dotimes (i 40)
  (insert (format "line %02d %s\n" i (make-string (if (= (% i 3) 0) 100 20) ?x))))
(goto-char 1)
(setq-local fontification-functions '(ft-fontify))
(defun ft-reset ()
  (with-silent-modifications
    (put-text-property (point-min) (point-max) 'fontified nil)))
(defun ft-ranges (l)
  (let (out beg prev)
    (dolist (p l)
      (cond ((and prev (= p (1+ prev))) (setq prev p))
            (t (when beg (push (if (= beg prev) beg (cons beg prev)) out))
               (setq beg p prev p))))
    (when beg (push (if (= beg prev) beg (cons beg prev)) out))
    (nreverse out)))
(defmacro ft-run (tag &rest body)
  `(progn (ft-reset) (setq ft-log nil)
          (let ((v (progn ,@body)))
            (push (list ',tag v (point) (ft-ranges (reverse ft-log))) ft-res))))
(defun ft-f5 () (interactive)
  (ft-run vm3 (goto-char 1) (vertical-motion 3))
  (ft-run vm-mid (goto-char 150) (vertical-motion 2))
  (ft-run vm-back (goto-char 400) (vertical-motion -3))
  (ft-run vm-col (goto-char 150) (vertical-motion '(5 . 2)))
  (ft-run vm-bol (goto-char 139) (vertical-motion -1))
  (ft-run mtwl (move-to-window-line -1))
  (ft-run pv-mid (goto-char 1) (pos-visible-in-window-p 150 nil t))
  (ft-run pv-row (goto-char 1) (pos-visible-in-window-p 247 nil t))
  (ft-run pv-last (goto-char 1) (pos-visible-in-window-p 840 nil t))
  (ft-run pv-far (goto-char 1) (pos-visible-in-window-p 1500 nil t))
  (ft-run pv-t (goto-char 1) (pos-visible-in-window-p t nil t))
  (ft-run xy (goto-char 1) (posn-point (posn-at-x-y 3 4)))
  (ft-run xy0 (goto-char 1) (posn-point (posn-at-x-y 0 3)))
  (ft-run pap (goto-char 200) (posn-point (posn-at-point 200)))
  (ft-run size (goto-char 1) (window-text-pixel-size nil 150 300))
  (ft-run size-bol (goto-char 1) (window-text-pixel-size nil 139 200))
  (ft-run size-y (goto-char 1) (window-text-pixel-size nil 1 t nil 3))
  (with-silent-modifications (put-text-property 120 130 'invisible t))
  (ft-run invisible (goto-char 1) (pos-visible-in-window-p 150 nil t))
  (with-silent-modifications (remove-text-properties 120 130 '(invisible nil)))
  (with-silent-modifications (put-text-property 120 130 'display "ZZ"))
  (ft-run display (goto-char 1) (pos-visible-in-window-p 150 nil t))
  (with-silent-modifications (remove-text-properties 120 130 '(display nil)))
  (with-silent-modifications (put-text-property 120 400 'invisible t))
  (ft-run inside-invisible (goto-char 1) (pos-visible-in-window-p 200 nil t))
  (with-silent-modifications (remove-text-properties 120 400 '(invisible nil)))
  (setq truncate-lines t)
  (ft-run tr-pos (goto-char 1) (pos-visible-in-window-p 300 nil t))
  (ft-run tr-tail (goto-char 1) (pos-visible-in-window-p 100 nil t))
  (ft-run tr-vm (goto-char 1) (vertical-motion 3))
  (goto-char 1) (forward-line 2) (insert (make-string 1200 ?y))
  (ft-run tr-long (goto-char 1) (pos-visible-in-window-p 1500 nil t))
  (goto-char 1) (forward-line 2) (delete-char 1200)
  (setq truncate-lines nil)
  (setq word-wrap t)
  (dotimes (i 3) (with-silent-modifications (goto-char (+ 20 (* i 15))) (insert " ")))
  (ft-run ww-row (goto-char 1) (pos-visible-in-window-p 139 nil t))
  (ft-run ww-overflow (goto-char 1) (pos-visible-in-window-p 70 nil t))
  (ft-run ww-vm (goto-char 1) (vertical-motion 1))
  (setq word-wrap nil)
  (setq ft-decline '(30 31 32 33 34 35 36 37 38 39 40))
  (ft-run declined (goto-char 1) (pos-visible-in-window-p 60 nil t))
  (setq ft-decline '(1))
  (ft-run declined-size (goto-char 1) (window-text-pixel-size nil 1 700))
  (setq ft-decline nil)
  (push (list 'inhibit-redisplay (delete-dups ft-seen)) ft-res)
  (ft-reset) (goto-char 1))
(global-set-key [f5] #'ft-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "iterfetch.out" command-line-default-directory)
      (insert (format "%S\n" (reverse ft-res))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~"), (5.0, b"\x1b[19~")];
    let expected = corpus.run_tty(&oracle(), &probe, "iterfetch.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "iterfetch.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn redisplay_fontifies_the_text_its_walks_fetch_as_redisplay_window_does() {
    // A function in `fontification-functions' that marks one character a
    // call shows the text each of redisplay_window's iterator walks
    // fetches, in order: try_window's rows from a start, with
    // TRY_WINDOW_CHECK_MARGINS start_display again and partial_line_height
    // (the row below the window); the recenter label's init_iterator at
    // point, the scroll margin's walk and move_it_vertically_backward;
    // try_scrolling's walks to point, below the window and above it,
    // under `scroll-conservatively', `scroll-step' with `scroll-margin' and
    // `scroll-*-aggressively'; the check of a start set with NOFORCE; and
    // Frecenter's own walks (start_display at point, move_it_by_lines,
    // move_it_vertically_backward) for no argument, a positive and a
    // negative one.  Each step records what the previous one's command
    // and redisplay fontified.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "redisplayfetch.el",
        r#"(defvar rf-log nil)
(defvar rf-res nil)
(defvar rf-stage 0)
(defun rf-fontify (pos)
  (push pos rf-log)
  (put-text-property pos (1+ pos) 'fontified t))
(switch-to-buffer (get-buffer-create "rf"))
(dotimes (i 120)
  (insert (format "line %03d %s\n" i (make-string (if (= (% i 3) 0) 100 20) ?x))))
(goto-char 1)
(setq-local fontification-functions '(rf-fontify))
(defun rf-ranges (l)
  (let (out beg prev)
    (dolist (p l)
      (cond ((and prev (= p (1+ prev))) (setq prev p))
            (t (when beg (push (if (= beg prev) beg (cons beg prev)) out))
               (setq beg p prev p))))
    (when beg (push (if (= beg prev) beg (cons beg prev)) out))
    (nreverse out)))
(defun rf-note (tag)
  (push (list tag (point) (window-start) (rf-ranges (reverse rf-log))) rf-res)
  (setq rf-log nil))
(defun rf-scene (vars)
  (dolist (v '(scroll-conservatively scroll-step scroll-margin
               scroll-up-aggressively scroll-down-aggressively))
    (kill-local-variable v))
  (dolist (b vars) (set (make-local-variable (car b)) (cdr b)))
  (set-window-start nil 1)
  (goto-char 1))
(defconst rf-stages
  '((initial (goto-char 3000))
    (far (forward-line 12))
    (below (scroll-up 5))
    (scrolled (rf-scene nil))
    (scene (goto-char 3000) (recenter) (rf-note 'recenter))
    (centered (goto-char 5000) (recenter 3) (rf-note 'recenter-3))
    (at-3 (goto-char 6100) (recenter -4) (rf-note 'recenter-minus-4))
    (at-minus-4 (rf-scene '((scroll-conservatively . 101))))
    (conservative (forward-line 30))
    (conservative-down (forward-line -40))
    (conservative-up (rf-scene '((scroll-margin . 3) (scroll-step . 2))))
    (stepped (forward-line 15))
    (step-down (forward-line -14))
    (step-up (forward-line 2))
    (step-on (rf-scene nil))
    (noforce (set-window-start nil 1001 t))
    (noforce-shown (goto-char 1500) (set-window-start nil 2001 t))
    (noforce-hidden (rf-scene '((scroll-margin . 2) (scroll-up-aggressively . 0.3)
                                (scroll-down-aggressively . 0.2))))
    (aggressive (forward-line 25))
    (aggressive-down (forward-line -30))
    (aggressive-up)))
(defun rf-f5 () (interactive)
  (let ((stage (nth rf-stage rf-stages)))
    (rf-note (car stage))
    (with-silent-modifications
      (put-text-property (point-min) (point-max) 'fontified nil))
    (setq rf-stage (1+ rf-stage))
    (eval (cons 'progn (cdr stage)) t)))
(global-set-key [f5] #'rf-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "redisplayfetch.out" command-line-default-directory)
      (insert (format "%S\n" (reverse rf-res))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, &b"\x1b[15~"[..]), 20));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "redisplayfetch.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "redisplayfetch.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn redisplay_offers_a_declined_position_once_a_walk_and_none_from_the_current_matrix() {
    // A function in `fontification-functions' that marks one character a
    // call but leaves one position unfontified: each walk of the display
    // iterator that stops there offers it again (try_window's rows, then
    // partial_line_height's walk under TRY_WINDOW_CHECK_MARGINS), while
    // the iterator moves past it to its next stop; a command that only
    // moves point inside the window is served from the current matrix
    // (try_cursor_movement) with no walk and no call; point moved below
    // the window recenters, and an edit is displayed again.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "declinedwalks.el",
        r#"(defvar dw-log nil)
(defvar dw-res nil)
(defvar dw-decline nil)
(defvar dw-stage 0)
(defun dw-fontify (pos)
  (push pos dw-log)
  (unless (memq pos dw-decline)
    (put-text-property pos (1+ pos) 'fontified t)))
(switch-to-buffer (get-buffer-create "dw"))
(dotimes (i 120)
  (insert (format "line %03d %s\n" i (make-string (if (= (% i 3) 0) 100 20) ?x))))
(goto-char 1)
(setq-local fontification-functions '(dw-fontify))
(defun dw-ranges (l)
  (let (out beg prev)
    (dolist (p l)
      (cond ((and prev (= p (1+ prev))) (setq prev p))
            (t (when beg (push (if (= beg prev) beg (cons beg prev)) out))
               (setq beg p prev p))))
    (when beg (push (if (= beg prev) beg (cons beg prev)) out))
    (nreverse out)))
(defconst dw-stages
  '((initial (setq dw-decline '(500))
             (with-silent-modifications
               (put-text-property (point-min) (point-max) 'fontified nil)))
    (declined (forward-line 1))
    (moved (forward-line 30))
    (below (scroll-up 3))
    (scrolled (goto-char 2000) (insert "y"))
    (inserted)))
(defun dw-f5 () (interactive)
  (let ((stage (nth dw-stage dw-stages)))
    (push (list (car stage) (point) (window-start) (dw-ranges (reverse dw-log))) dw-res)
    (setq dw-log nil)
    (setq dw-stage (1+ dw-stage))
    (eval (cons 'progn (cdr stage)) t)))
(global-set-key [f5] #'dw-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "declinedwalks.out" command-line-default-directory)
      (insert (format "%S\n" (reverse dw-res))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, &b"\x1b[15~"[..]), 5));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "declinedwalks.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "declinedwalks.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn redisplay_walks_move_it_vertically_and_the_recenter_fallbacks_as_xdisp_does() {
    // A buffer ending without a newline, its last line's start left
    // unfontified: the recenter label's scroll-margin walk from a start
    // on that line reaches ZV, where move_it_vertically goes back to the
    // line's start with move_it_by_lines 0, two more walks that offer it;
    // so does try_scrolling's under `scroll-step'.  Under
    // `scroll-down-aggressively' 1 the recenter label moves back over the
    // whole window and displays from point's line instead.  With the
    // buffer's end folded, `pos-visible-in-window-p' of t answers the
    // place past the ellipsis, point-max the place of point-max.  A
    // function that signals is called at the window's start once by
    // try_window's walk and once by its margin check's start_display, not
    // again by partial_line_height's copy of that iterator.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "zvwalks.el",
        r#"(defvar zw-log nil)
(defvar zw-res nil)
(defvar zw-decline nil)
(defvar zw-stage 0)
(defun zw-fontify (pos)
  (push pos zw-log)
  (unless (memq pos zw-decline)
    (put-text-property pos (1+ pos) 'fontified t)))
(defun zw-err (pos) (push pos zw-log) (error "zw %d" pos))
(switch-to-buffer (get-buffer-create "zw"))
(dotimes (i 120) (insert (format "line %03d\n" i)))
(insert "last line")
(defvar zw-last (line-beginning-position))
(setq-local fontification-functions '(zw-fontify))
(defun zw-ranges (l)
  (let (out beg prev)
    (dolist (p l)
      (cond ((and prev (= p (1+ prev))) (setq prev p))
            (t (when beg (push (if (= beg prev) beg (cons beg prev)) out))
               (setq beg p prev p))))
    (when beg (push (if (= beg prev) beg (cons beg prev)) out))
    (nreverse out)))
(defconst zw-stages
  '((initial (setq-local scroll-margin 3) (goto-char (point-max)))
    (end (setq zw-decline (list zw-last))
         (set-window-start nil zw-last t) (goto-char 1))
    (zv-margin (setq zw-decline nil) (setq-local scroll-step 1)
               (goto-char (point-max)))
    (end-again (setq zw-decline (list zw-last))
               (set-window-start nil zw-last t) (goto-char 1))
    (zv-scroll-margin (setq zw-decline nil)
                      (kill-local-variable 'scroll-step)
                      (kill-local-variable 'scroll-margin)
                      (setq-local scroll-down-aggressively 1.0)
                      (goto-char 1) (forward-line 80) (recenter 0))
    (top-80 (forward-line -40))
    (aggressive (kill-local-variable 'scroll-down-aggressively)
                (setq buffer-invisibility-spec '((zw . t)))
                (put-text-property (+ zw-last 4) (point-max) 'invisible 'zw)
                (goto-char (point-max)))
    (folded (push (list 'pos-t (pos-visible-in-window-p t nil t)
                        (pos-visible-in-window-p (point-max) nil t))
                  zw-res)
            (setq-local fontification-functions '(zw-err))
            (goto-char 1))
    (erroring (setq-local fontification-functions '(zw-fontify)))))
(defun zw-f5 () (interactive)
  (let ((stage (nth zw-stage zw-stages)))
    (push (list (car stage) (point) (window-start) (zw-ranges (reverse zw-log))) zw-res)
    (setq zw-log nil)
    (setq zw-stage (1+ zw-stage))
    (with-silent-modifications
      (put-text-property (point-min) (point-max) 'fontified nil))
    (eval (cons 'progn (cdr stage)) t)))
(global-set-key [f5] #'zw-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "zvwalks.out" command-line-default-directory)
      (insert (format "%S\n" (reverse zw-res))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, &b"\x1b[15~"[..]), 8));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "zvwalks.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "zvwalks.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn redisplay_scroll_margins_window_end_and_iterator_stops_as_xdisp_does() {
    // try_cursor_movement scrolls a point moved back into the bottom
    // margin; try_scrolling's top margin adds the rows short of ZV only
    // when move_it_vertically stops at ZV itself, not at the line start
    // move_it_by_lines 0 takes it back to.  `pos-visible-in-window-p' of
    // t stops at x 0 on the last row, a truncated row reaching its edge
    // before ZV goes on to the next line, and ZV beginning its row stops
    // the iterator before that row's line number.  A window start inside a
    // line: compute_window_start_on_continuation_line's pos_visible_p
    // walks from the start it set, and partial_line_height's copy of the
    // iterator start_display walked to the start does not stop there
    // again.  Under the long-line optimizations the recenter label goes
    // back by lines and keeps its centering.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "marginwalks.el",
        r#"(defvar mw-log nil)
(defvar mw-res nil)
(defvar mw-stage 0)
(defun mw-decline (pos) (push pos mw-log))
(defun mw-ranges (l)
  (let (out beg prev)
    (dolist (p l)
      (cond ((and prev (= p (1+ prev))) (setq prev p))
            (t (when beg (push (if (= beg prev) beg (cons beg prev)) out))
               (setq beg p prev p))))
    (when beg (push (if (= beg prev) beg (cons beg prev)) out))
    (nreverse out)))
(defun mw-lines (name n last)
  (switch-to-buffer (get-buffer-create name))
  (dotimes (i n) (insert (format "line %03d\n" i)))
  (insert last)
  (goto-char 1))
(defun mw-pos-t ()
  (push (list 'pos-t (pos-visible-in-window-p t nil t)
              (pos-visible-in-window-p (point-max) nil t))
        mw-res))
(mw-lines "tc" 200 "")
(setq-local scroll-conservatively 101)
(defun mw-midline (name lines-first)
  (mw-lines name 40 (concat (make-string 2000 ?q) "\n"))
  (unless lines-first (goto-char (point-max)))
  (dotimes (i 40) (insert (format "line %03d\n" i)))
  (setq-local scroll-margin 2)
  (setq-local fontification-functions '(mw-decline))
  (set-window-start nil (+ 361 79) t)
  (goto-char (+ 361 (* 79 6) 3)))
(defconst mw-stages
  '((initial (forward-line 21))
    (down21 (setq-local scroll-margin 3))
    (margin3 (forward-line -1))
    (back1 (mw-lines "zw" 120 "last line")
           (setq-local scroll-margin 3)
           (setq-local scroll-conservatively 10)
           (set-window-start nil (save-excursion (goto-char (point-max))
                                                 (line-beginning-position)))
           (goto-char (point-max)))
    (atend (forward-line -5))
    (up5 (mw-lines "pv" 20 "last line"))
    (last-row (mw-pos-t) (forward-line 1) (recenter 0))
    (above-last-row (mw-pos-t)
                    (setq-local truncate-lines t)
                    (save-excursion (goto-char (point-max))
                                    (insert (make-string 100 ?z))))
    (past-edge (mw-pos-t) (set-window-start nil 1))
    (past-edge-last-row (mw-pos-t)
                        (mw-lines "pv2" 5 (make-string 200 ?x))
                        (setq truncate-lines t))
    (past-edge-above (mw-pos-t) (set-window-hscroll nil 10))
    (hscrolled (mw-pos-t)
               (set-window-hscroll nil 0)
               (mw-lines "pv3" 5 "last line\n")
               (setq-local display-line-numbers t))
    (empty-zv-line-numbered (mw-pos-t) (mw-midline "cw" t))
    (short-line-start (forward-char 1))
    (short-moved (force-mode-line-update t))
    (short-forced (mw-midline "cw2" nil))
    (long-line-start (forward-char 1))
    (long-moved (force-mode-line-update t))
    (long-forced (mw-lines "ll" 0 (make-string 60000 ?x))
                 (insert "\n")
                 (dotimes (i 200) (insert (format "line %03d\n" i)))
                 (setq-local truncate-lines t)
                 (goto-char 1) (forward-line 150) (recenter 0))
    (at150 (setq-local scroll-down-aggressively 1.0) (forward-line -40))
    (up40)))
(defun mw-f5 () (interactive)
  (let ((stage (nth mw-stage mw-stages)))
    (push (list (car stage) (point) (window-start) (mw-ranges (reverse mw-log))) mw-res)
    (setq mw-log nil)
    (setq mw-stage (1+ mw-stage))
    (eval (cons 'progn (cdr stage)) t)))
(global-set-key [f5] #'mw-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "marginwalks.out" command-line-default-directory)
      (insert (format "%S\n" (reverse mw-res))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((2.0, &b"\x1b[15~"[..]), 20));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "marginwalks.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "marginwalks.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn text_changes_at_the_old_point_resume_auto_hscroll_as_insdel_c_does() {
    // `set-window-hscroll' suspends auto-hscroll in the window; insdel.c's
    // marker adjustments resume it when a change in the selected window's
    // buffer covers or touches its old point, the markers not yet moved:
    // an insertion there or reaching it from before, a deletion around or
    // up to it, translate-region's and replace-match's replacements.
    // Changes made in place (same-length case and translation changes,
    // subst-char-in-region, transpose-regions without LEAVE_MARKERS), ones
    // that stop short of it, in another buffer or with another window
    // selected leave it suspended.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "autohscroll.el",
        r#"(defvar hs-res nil)
(defvar hs-i 0)
(defvar hs-phase 0)
(defvar hs-win nil)
(defun hs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "hs"))
  (let ((inhibit-read-only t)) (erase-buffer))
  (dotimes (i 30) (insert (format "%03d %s\n" i (make-string 200 ?a))))
  (setq truncate-lines t)
  (goto-char (+ 1 (* 205 5) 6))
  (setq hs-win (selected-window)))
(defconst hs-changes
  '((insert-at-point (insert "x"))
    (insert-3-after (save-excursion (goto-char (+ (point) 3)) (insert "y")))
    (insert-2-before-4 (save-excursion (goto-char (- (point) 2)) (insert "abcd")))
    (insert-3-before-1 (save-excursion (goto-char (- (point) 3)) (insert "q")))
    (delete-around (save-excursion (delete-region (- (point) 1) (+ (point) 1))))
    (delete-after-1 (save-excursion (delete-region (+ (point) 1) (+ (point) 3))))
    (delete-up-to-point (save-excursion (delete-region (- (point) 3) (point))))
    (translate-multibyte (translate-region (point) (+ (point) 3) (let ((tb (make-char-table 'translation-table))) (aset tb ?a ?é) tb)))
    (translate-same (translate-region (point) (+ (point) 3) (let ((tb (make-char-table 'translation-table))) (aset tb ?a ?b) tb)))
    (subst-same (subst-char-in-region (point) (+ (point) 3) ?a ?b))
    (upcase-same (upcase-region (point) (+ (point) 3)))
    (transpose (transpose-regions (- (point) 2) (point) (+ (point) 1) (+ (point) 4)))
    (transpose-leave (transpose-regions (- (point) 2) (point) (+ (point) 1) (+ (point) 4) t))
    (replace-match (save-excursion (re-search-forward "a+") (replace-match "R")))
    (message-other (with-current-buffer "*Messages*" (let ((inhibit-read-only t)) (save-excursion (goto-char (point-max)) (insert "m")))))
    (unselected (select-window (split-window))
                (switch-to-buffer (get-buffer-create "other"))
                (with-current-buffer "hs" (save-excursion (goto-char (window-point hs-win)) (insert "v"))))))
(defun hs-f5 () (interactive)
  (let ((change (nth hs-i hs-changes)))
    (pcase hs-phase
      (0 (hs-buf))
      (1 (set-window-hscroll nil 30))
      (2 (push (list (car change) 'before (window-hscroll hs-win)) hs-res)
         (condition-case err (eval (cons 'progn (cdr change)) t)
           (error (push (list (car change) 'error err) hs-res))))
      (3 (push (list (car change) 'after (window-hscroll hs-win)) hs-res)
         (setq hs-i (1+ hs-i))))
    (setq hs-phase (% (1+ hs-phase) 4))))
(global-set-key [f5] #'hs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "autohscroll.out" command-line-default-directory)
      (insert (format "%S\n" (reverse hs-res))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, &b"\x1b[15~"[..]), 63));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "autohscroll.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "autohscroll.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
    // replace-match on an empty match (replace_range's range ends where
    // it starts), a case change that makes one character two
    // (replace_range_2's adjust_markers_bytepos over what it puts) and
    // set-buffer-multibyte's per-byte edits.
    let probe = corpus.write(
        "autohscroll2.el",
        r#"(defvar hs-res nil)
(defvar hs-i 0)
(defvar hs-phase 0)
(defvar hs-win nil)
(defun hs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "hs"))
  (let ((inhibit-read-only t)) (erase-buffer))
  (set-buffer-multibyte t)
  (dotimes (i 30) (insert (format "%03d %s\n" i (make-string 200 ?a))))
  (setq truncate-lines t)
  (goto-char (+ 1 (* 205 5) 6))
  (setq hs-win (selected-window)))
(defconst hs-changes
  '((rm-empty-1-before nil (save-excursion (goto-char (1- (point))) (looking-at "") (replace-match "R")))
 (rm-empty-2-before-RR nil (save-excursion (goto-char (- (point) 2)) (looking-at "") (replace-match "RR")))
 (rm-empty-at-point nil (save-excursion (looking-at "") (replace-match "R")))
 (rm-empty-empty-at-point nil (save-excursion (looking-at "") (replace-match "")))
 (upcase-sharp-s-2-before (save-excursion (goto-char (- (point) 2)) (delete-char 1) (insert "ß"))
   (save-excursion (upcase-region (- (point) 2) (- (point) 1))))
 (upcase-sharp-s-1-before (save-excursion (goto-char (- (point) 1)) (delete-char 1) (insert "ß"))
   (save-excursion (upcase-region (- (point) 1) (point))))
 (sbm-nil-raw-at-point (save-excursion (delete-char 1) (insert (unibyte-string 128)))
   (set-buffer-multibyte nil))
 (sbm-t-raw-before (progn (set-buffer-multibyte nil) (save-excursion (goto-char (1- (point))) (delete-char 1) (insert 128)))
   (set-buffer-multibyte t))
 (sbm-control-no-raw nil (set-buffer-multibyte nil))))
(defun hs-f5 () (interactive)
  (let ((change (nth hs-i hs-changes)))
    (pcase hs-phase
      (0 (hs-buf)
         (condition-case err (eval (nth 1 change) t)
           (error (push (list (car change) 'setup-error err) hs-res))))
      (1 (set-window-hscroll nil 30))
      (2 (push (list (car change) 'before (window-hscroll hs-win) (window-point hs-win) (window-old-point hs-win)) hs-res)
         (condition-case err (eval (nth 2 change) t)
           (error (push (list (car change) 'error err) hs-res))))
      (3 (push (list (car change) 'after (window-hscroll hs-win) (window-point hs-win) (window-old-point hs-win)) hs-res)
         (setq hs-i (1+ hs-i))))
    (setq hs-phase (% (1+ hs-phase) 4))))
(global-set-key [f5] #'hs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "autohscroll2.out" command-line-default-directory)
      (dolist (r (reverse hs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, &b"\x1b[15~"[..]), 35));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "autohscroll2.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "autohscroll2.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn long_lines_turn_on_the_long_line_optimizations_as_xdisp_c_does() {
    // redisplay_window finds a line longer than `long-line-threshold' in
    // the buffer it displays and sets its long_line_optimizations_p for
    // good; then current_column approximates a column past the threshold
    // by the distance from the line's start, scan_for_column takes one
    // column a character for truncated lines past `large-hscroll-threshold'
    // (here characters two columns wide tell the approximation from the
    // count), and the command hooks run under the labeled large narrowing
    // around point.  A whole-window scroll of the truncated long lines is
    // window_scroll_for_long_lines' (point taken half a window down),
    // recenter moves by vmotion, and hscroll_window_tree finds point past
    // `large-hscroll-threshold' by fast_move_it_horizontally, with no
    // line-number columns and never at the end of a line.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "longlines.el",
        r#"(defvar ll-log nil)
(switch-to-buffer (get-buffer-create "long"))
(insert (make-string 100000 ?あ) "\nshort line\n")
(dotimes (i 60) (insert (format "line %d\n" i)))
(goto-char (point-min))
(setq long-line-optimizations-region-size 20000)
(push (list 'before (long-line-optimizations-p)) ll-log)
(add-hook 'post-command-hook
          (lambda ()
            (when (memq this-command '(ll-f6 ll-f7))
              (push (list 'post this-command (point-min) (point-max)
                          (condition-case err (progn (widen) (list (point-min) (point-max)))
                            (error err)))
                    ll-log))))
(defun ll-f5 () (interactive)
  (redisplay t)
  (push (list 'f5 (long-line-optimizations-p) (current-column)) ll-log))
(defun ll-f6 () (interactive)
  (goto-char 60001)
  (push (list 'f6 (current-column)) ll-log))
(defun ll-f7 () (interactive)
  (setq truncate-lines t)
  (goto-char 20001)
  (push (list 'f7 (current-column) (progn (move-to-column 30000) (point))
              (progn (goto-char 5001) (current-column)))
        ll-log))
(defun ll-f9 () (interactive)
  (goto-char (point-min))
  (scroll-up)
  (push (list 'f9 (window-start) (point)) ll-log)
  (recenter 3)
  (push (list 'f9-recenter (window-start) (point)) ll-log))
(global-set-key [f5] #'ll-f5)
(global-set-key [f6] #'ll-f6)
(global-set-key [f7] #'ll-f7)
(global-set-key [f9] #'ll-f9)
(defun ll-f10 () (interactive)
  (set-window-start nil 1)
  (goto-char 100001))
(defun ll-f11 () (interactive)
  (push (list 'f11 (window-hscroll) (point)) ll-log)
  (display-line-numbers-mode 1)
  (goto-char 50001))
(defun ll-f12 () (interactive)
  (push (list 'f12 (window-hscroll) (point)) ll-log))
(global-set-key [f10] #'ll-f10)
(global-set-key [f11] #'ll-f11)
(global-set-key [f12] #'ll-f12)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "longlines.out" command-line-default-directory)
      (insert (format "%S\n" (reverse ll-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![
        (0.5, b"\x1b[15~"),
        (3.0, b"\x1b[17~"),
        (3.0, b"\x1b[18~"),
        (3.0, b"\x1b[20~"),
        (3.0, b"\x1b[21~"),
        (3.0, b"\x1b[23~"),
        (3.0, b"\x1b[24~"),
        (3.0, b"\x1b[19~"),
    ];
    let expected = corpus.run_tty(&oracle(), &probe, "longlines.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "longlines.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn a_window_start_at_a_before_string_answers_as_gnu_does() {
    // start_display at a start after a newline shows the overlay strings
    // there first; one inside a continued row restores the iterator to
    // the string.  A string taller than the window: pos-visible-in-
    // window-p stops at the last row's start, inside the string, at its
    // position; find_row_edges ends a row in the middle of the string at
    // its position plus one; the force_start block moves point to the
    // start of the row half way down, and the cursor stays there while
    // point does not move.  window-end's UPDATE walks only when the
    // recorded end is not up to date, and vertical-motion from a string
    // at BEGV steps through the string's rows.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "beforestring.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun bs-buf ()
  (switch-to-buffer (get-buffer-create "bs"))
  (erase-buffer) (remove-overlays)
  (setq truncate-lines nil)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (forward-line 5) (point))
(defun bs-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun bs-long ()
  (let ((p (bs-buf))) (delete-region p (line-end-position)) (insert (make-string 200 ?a)) p))
(defun bs-tall (n)
  (mapconcat (lambda (i) (format "T%02d\n" i)) (number-sequence 0 (1- n)) ""))
(defun bs-q (tag)
  (push (list tag (window-start) (point) (window-end) (window-end nil t)
              (pos-visible-in-window-p (point) nil t)
              (pos-visible-in-window-p (1+ (point)) nil t)
              (let ((p (posn-at-point))) (and p (posn-col-row p)))
              (count-screen-lines (window-start) (window-end)))
        bs-res))
(defconst bs-stages
  '((let ((p (bs-buf))) (bs-ov p 'before-string "XX") (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (bs-ov p 'before-string "B00\nB01\nB02\n") (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (bs-ov p 'before-string "B00\nB01\nB02\n") (set-window-start nil p) (goto-char (+ p 25)))
    (let ((p (bs-buf))) (bs-ov (- p 9) 'after-string "AFT\n" p) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display "D1\nD2\n") (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-long))) (bs-ov (+ p 79) 'before-string "ZZ") (set-window-start nil (+ p 79)) (goto-char (+ p 79)))
    (let ((p (bs-long))) (bs-ov (+ p 100) 'before-string "Y1\nY2") (set-window-start nil (+ p 100)) (goto-char (+ p 100)))
    (let ((p (bs-long))) (bs-ov (+ p 79) 'before-string "W1\nW2\n") (set-window-start nil (+ p 79)) (goto-char (+ p 85)))
    (let ((p (bs-buf))) (bs-ov p 'before-string "R1\nR2\n") (goto-char p) (recenter 0))
    (let ((p (bs-buf))) (bs-ov p 'before-string (bs-tall 30)) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (bs-ov p 'before-string (bs-tall 22)) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (bs-ov p 'before-string (bs-tall 21)) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (bs-ov p 'before-string (bs-tall 20)) (set-window-start nil p) (goto-char p))
    (let* ((p (bs-long)) (s (+ p 100)))
      (bs-ov s 'before-string "Y1\nY2") (set-window-start nil s) (goto-char s)
      (save-restriction
        (narrow-to-region s 408)
        (dolist (n '(0 1 2 3 25))
          (push (list 'narrowed n (save-excursion (goto-char s) (list (vertical-motion n) (point)))) bs-res))))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "beforestring.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.0, &b"\x1b[15~"[..]), 14));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "beforestring.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "beforestring.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn the_review_of_round_356_is_answered_as_gnu_answers() {
    // window_scroll leaves the window's end invalid, so window-end's
    // UPDATE walks again in the command that scrolled.  move_it_by_lines
    // stops on a row that begins a string, even one following another
    // string at the same position, and goes on from the row it reached.
    // find_row_edges counts a previous row that showed only a string's
    // newline as having seen the string only when that newline is the
    // string's first character.  pos_visible_p adds the line numbers'
    // width at the last row's stop.  start_display from inside a
    // continued line keeps the continuation_lines_width its walk reached
    // past the strings at the start.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "review356.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun bs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "bs"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines nil word-wrap nil line-prefix nil wrap-prefix nil display-line-numbers nil)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (set-window-start nil 1) (sit-for 0) 46)
(defun bs-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun bs-long ()
  (let ((p (bs-buf))) (delete-region p (+ p 8)) (goto-char p) (insert (make-string 200 ?a)) p))
(defun bs-tall (n)
  (mapconcat (lambda (i) (format "T%02d\n" i)) (number-sequence 0 (1- n)) ""))
(defun bs-vm (tag from ns)
  (dolist (n ns)
    (push (list tag n (save-excursion (goto-char from) (list (vertical-motion n) (point)))) bs-res)))
(defun bs-q (tag)
  (push (list tag (window-start) (point) (window-end) (window-end nil t)
              (pos-visible-in-window-p (point) nil t)
              (let ((p (posn-at-point))) (and p (posn-col-row p)))
              (posn-string (posn-at-x-y 1 0))
              (posn-point (posn-at-x-y 3 1)))
        bs-res))
(defconst bs-stages
  '((progn (bs-buf) (scroll-up 5) (push (list 'scroll-up (window-start) (window-end nil t)) bs-res))
    (progn (bs-buf) (scroll-up 10) (sit-for 0) (scroll-down 3)
           (push (list 'scroll-down (window-start) (window-end nil t)) bs-res))
    (let ((p (bs-buf)))
      (bs-ov p 'before-string "X1\nX2\n") (bs-ov p 'before-string "Y1\n") (sit-for 0)
      (bs-vm 'two (- p 9) '(1 2 3 4 5))
      (remove-overlays)
      (bs-ov (+ p 3) 'before-string "Q1\nQ2\n") (sit-for 0)
      (bs-vm 'mid p '(1 2 3))
      (push (list 'mid-csl (count-screen-lines p (+ p 9))) bs-res)
      (remove-overlays)
      (bs-ov (+ p 7) 'after-string "\nF1\nF2" (+ p 8)) (sit-for 0)
      (bs-vm 'aft p '(1 2 3)))
    (let ((p (bs-buf))) (bs-ov p 'before-string (concat "T00\n" (make-string 25 ?\n)))
         (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (setq display-line-numbers t) (bs-ov p 'before-string (bs-tall 30))
         (set-window-start nil p) (goto-char p)
         (push (list 'lnum (pos-visible-in-window-p p nil t) (pos-visible-in-window-p (1+ p) nil t)
                     (let ((pp (posn-at-point p))) (and pp (posn-col-row pp))))
               bs-res)
         (bs-buf))
    (let ((p (bs-long))) (setq wrap-prefix ">>") (bs-ov (+ p 79) 'before-string "ZZ\n")
         (set-window-start nil (+ p 79)) (goto-char (+ p 79)))
    (let ((p (bs-long))) (setq wrap-prefix ">>") (bs-ov (+ p 77) 'before-string "SSSSSS")
         (set-window-start nil (+ p 77)) (goto-char (+ p 77)))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "review356.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 7));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "review356.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "review356.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn vertical_motion_goal_columns_and_rows_at_zv_answer_as_gnu_does() {
    // Fvertical_motion moves to the goal column on the row the iterator
    // reached, column 0 included, and while the iterator is in an overlay
    // string (not a display string) with a newline still ahead, moves a
    // line further and to the column again.  A backward move that comes
    // forward again keeps the row it reached.  display_line makes an empty
    // row at ZV after a string's final newline, and window_end_pos comes
    // from the last row that displays text, the display string's end.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "goal357.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun vm-buf ()
  (switch-to-buffer (get-buffer-create "vm"))
  (erase-buffer) (remove-overlays) (setq truncate-lines nil word-wrap nil)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (forward-line 5) (point))
(defun vm-col (tag from col ns)
  (dolist (n ns)
    (push (list tag col n (save-excursion (goto-char from) (list (vertical-motion (cons col n)) (point)))) bs-res)))
(defun vm-setup (fn) (let ((p (vm-buf))) (funcall fn p) (set-window-start nil 1) (goto-char 1) (sit-for 0) p))
(defun vm-all ()
  (let ((p (vm-setup (lambda (p) (overlay-put (make-overlay p p) 'before-string "B00\nB01\nB02\n")))))
    (dolist (c '(0 1 2 3 5 9)) (vm-col 'bol-bs (- p 9) c '(1 2 3 4)))
    (dolist (c '(0 2 5)) (vm-col 'bol-bs-up (+ p 18) c '(-1 -2 -3 -4)))
    (dolist (c '(0 2)) (vm-col 'bol-bs-at p c '(0 1 2))))
  (let ((p (vm-setup (lambda (p) (put-text-property p (+ p 4) 'display "D1\nD2\n")))))
    (dolist (c '(0 1 4)) (vm-col 'bol-disp (- p 9) c '(1 2 3))))
  (let ((p (vm-setup (lambda (p) (put-text-property (+ p 2) (+ p 4) 'display "E1\nE2\nE3\n")))))
    (dolist (c '(0 1 3 6)) (vm-col 'mid-disp (- p 9) c '(1 2 3 4 5))))
  (let ((p (vm-setup (lambda (p) (overlay-put (make-overlay (+ p 3) (+ p 3)) 'before-string "Q1\nQ2\n")))))
    (dolist (c '(0 2 4 7)) (vm-col 'mid-bs (- p 9) c '(1 2 3 4))))
  (let ((p (vm-setup (lambda (p) (overlay-put (make-overlay p p) 'before-string "R1\nR2\nR3")))))
    (dolist (c '(0 1 2 4)) (vm-col 'bol-bs2 (- p 9) c '(1 2 3 4))))
  (let ((p (vm-setup (lambda (p) (overlay-put (make-overlay (+ p 7) (+ p 8)) 'after-string "\nF1\nF2")))))
    (dolist (c '(0 1 4 9)) (vm-col 'aft p c '(1 2 3 4))))
  (let ((p (vm-setup (lambda (p) (delete-region p (+ p 8)) (insert (make-string 150 ?b))
                       (overlay-put (make-overlay (+ p 100) (+ p 100)) 'before-string "X1\nX2\n")
                       (overlay-put (make-overlay (+ p 100) (+ p 100)) 'before-string "Y1\n")))))
    (dolist (c '(0 1 5 30)) (vm-col 'cont p c '(1 2 3 4)))))
(defun bs-buf (&optional n)
  (switch-to-buffer (get-buffer-create "bs"))
  (erase-buffer) (remove-overlays)
  (setq truncate-lines nil display-line-numbers nil)
  (dotimes (i (or n 20)) (insert (format "line %03d\n" i)))
  (goto-char (point-max)) (point))
(defun bs-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun bs-vm (tag from ns)
  (dolist (n ns)
    (push (list tag n (save-excursion (goto-char from) (list (vertical-motion n) (point)))) bs-res)))
(defun bs-q (tag)
  (push (list tag (window-start) (point) (window-end) (window-end nil t)
              (pos-visible-in-window-p (point) nil t)
              (let ((p (posn-at-point))) (and p (posn-col-row p)))
              (count-screen-lines (window-start) (point-max) t))
        bs-res)
  (let ((z (point-max)))
    (bs-vm (list tag 'from-above) (- z 9) '(1 2 3 4))
    (bs-vm (list tag 'from-zv) z '(0 -1 -2 1))))
(defconst bs-stages
  '((vm-all)
    (let ((z (bs-buf))) (bs-ov z 'before-string "Z1\nZ2\n") (set-window-start nil 1) (goto-char z))
    (let ((z (bs-buf))) (bs-ov (1- z) 'after-string "A1\nA2\n" z) (set-window-start nil 1) (goto-char z))
    (let ((z (bs-buf))) (delete-char -1) (setq z (point-max)) (put-text-property (- z 4) z 'display "D1\nD2\n")
         (set-window-start nil 1) (goto-char z))
    (let ((z (bs-buf 0))) (bs-ov z 'before-string "E1\nE2\n") (set-window-start nil 1) (goto-char z))
    (let ((z (bs-buf))) (setq display-line-numbers t) (bs-ov z 'before-string "N1\nN2\n")
         (set-window-start nil 1) (goto-char z))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 1) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "goal357.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 6));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "goal357.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "goal357.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn the_review_of_round_358_is_answered_as_gnu_answers() {
    // A `display' string ends where pop_it's iterate_out_of_display_
    // property leaves IT_CHARPOS, and the check at the top of
    // move_it_in_display_line_to's loop stops a move there before
    // handle_stop loads the next string: adjacent strings are not one.
    // pos_visible_p at a window start inside replaced text reaches it
    // at once; a string ending on the window's last row past its start
    // answers the element after it there (the it2 branch), and one
    // replacing the line's newline ends past the line.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "rv358.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun bs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "bs"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines nil display-line-numbers nil header-line-format nil)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (set-window-start nil 1) (sit-for 0) 46)
(defun bs-tall (n &optional pfx)
  (mapconcat (lambda (i) (format "%s%02d\n" (or pfx "T") i)) (number-sequence 0 (1- n)) ""))
(defun bs-at (q)
  (list q (pos-visible-in-window-p q nil t) (pos-visible-in-window-p q)
        (let ((pp (posn-at-point q))) (and pp (list (posn-col-row pp) (posn-point pp))))))
(defun bs-q (tag)
  (push (list tag (window-start) (point) (window-end) (window-end nil t)
              (let ((pp (posn-at-point))) (and pp (list (posn-col-row pp) (posn-point pp))))
              (mapcar #'bs-at '(46 47 48 49 50 51)))
        bs-res))
(defun bs-pv (tag qs)
  (push (list tag (window-start) (mapcar #'bs-at qs)) bs-res))
(defconst bs-stages
  '((let ((p (bs-buf))) (put-text-property p (+ p 2) 'display "A") (put-text-property (+ p 2) (+ p 4) 'display (bs-tall 30 "B")) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (put-text-property p (+ p 2) 'display "A\n") (put-text-property (+ p 2) (+ p 4) 'display (bs-tall 30 "B")) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (put-text-property p (+ p 2) 'display (bs-tall 30 "A")) (put-text-property (+ p 2) (+ p 4) 'display "B") (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (put-text-property p (+ p 2) 'display (bs-tall 30 "A")) (put-text-property (+ p 2) (+ p 4) 'display (bs-tall 3 "B")) (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (put-text-property p (+ p 2) 'display (bs-tall 10 "A")) (put-text-property (+ p 2) (+ p 4) 'display (bs-tall 30 "B")) (set-window-start nil p) (goto-char p))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(defun bs-f6 () (interactive)
  (let ((p (bs-buf))) (put-text-property 136 138 'display "A") (put-text-property 138 140 'display (bs-tall 10 "B")) (set-window-start nil 1) (bs-pv 'J1 '(136 137 138 139 140)))
  (let ((p (bs-buf))) (setq display-line-numbers t) (put-text-property 136 138 'display "A") (put-text-property 138 140 'display (bs-tall 10 "B")) (set-window-start nil 1) (bs-pv 'J2 '(136 137 138 139 140)))
  (let ((p (bs-buf)) (o nil)) (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (setq o (make-overlay (+ p 4) (+ p 4))) (overlay-put o 'before-string "BEF") (set-window-start nil p) (bs-pv 'J3 '(46 47 49 50)))
  (let ((p (bs-buf))) (put-text-property 228 229 'display "S") (put-text-property 229 230 'display (bs-tall 5 "T")) (set-window-start nil p) (bs-pv 'J4 '(227 228 229 230)))
  (let ((p (bs-buf))) (put-text-property p (+ p 2) 'display (bs-tall 3 "A")) (put-text-property (+ p 2) (+ p 4) 'display (bs-tall 30 "B")) (set-window-start nil p) (bs-pv 'J5 '(46 47 48 49 50)))
  (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (concat (bs-tall 20 "D") "E")) (set-window-start nil p) (bs-pv 'A '(46 47 49 50 51)))
  (let ((p (bs-buf))) (put-text-property p (+ p 8) 'display (concat (bs-tall 20 "D") "E")) (set-window-start nil p) (bs-pv 'B '(46 47 53 54 55)))
  (let ((p (bs-buf))) (put-text-property p (+ p 8) 'display (bs-tall 21 "D")) (set-window-start nil p) (bs-pv 'B2 '(46 47 53 54 55)))
  (let ((p (bs-buf))) (setq display-line-numbers t) (put-text-property p (+ p 4) 'display (concat (bs-tall 20 "D") "E")) (set-window-start nil p) (bs-pv 'B3 '(46 47 49 50 51)))
  (let ((p (bs-buf))) (put-text-property 226 230 'display (bs-tall 5 "S")) (set-window-start nil p) (bs-pv 'C '(225 226 227 229 230 231)))
  (let ((p (bs-buf))) (put-text-property 228 230 'display (bs-tall 5 "S")) (set-window-start nil p) (bs-pv 'C2 '(226 227 228 229 230 231)))
  (let ((p (bs-buf))) (put-text-property 228 230 'display "SS") (set-window-start nil p) (bs-pv 'C3 '(226 227 228 229 230 231)))
  (let ((p (bs-buf))) (setq display-line-numbers t) (put-text-property 228 230 'display (bs-tall 5 "S")) (set-window-start nil p) (bs-pv 'C4 '(226 227 228 229 230 231)))
  (let ((p (bs-buf))) (setq header-line-format "H") (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil p) (bs-pv 'D '(46 47 49 50)))
  (let ((p (bs-buf))) (setq header-line-format "H" display-line-numbers t) (put-text-property p (+ p 4) 'display (concat (bs-tall 25 "D") "XYZ")) (set-window-start nil p) (bs-pv 'D2 '(46 47 49 50)))
  (let ((p (bs-buf))) (goto-char p) (insert (make-string 200 ?x)) (put-text-property (+ p 100) (+ p 104) 'display (bs-tall 30 "D")) (set-window-start nil p) (bs-pv 'E (list (+ p 99) (+ p 100) (+ p 101) (+ p 104) (+ p 105))))
  (let ((p (bs-buf))) (goto-char p) (insert (make-string 200 ?x)) (put-text-property (+ p 100) (+ p 104) 'display (concat (bs-tall 25 "D") "XYZ")) (set-window-start nil p) (bs-pv 'E2 (list (+ p 99) (+ p 100) (+ p 101) (+ p 104) (+ p 105))))
  (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (concat (bs-tall 10 "D") "E")) (set-window-start nil 1) (bs-pv 'G '(46 47 49 50 51)))
  (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil (+ p 1)) (bs-pv 'S1 '(46 47 48 49 50)))
  (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil (+ p 2)) (bs-pv 'S2 '(47 48 49 50)))
  (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (concat (bs-tall 21 "D") "E")) (set-window-start nil p) (bs-pv 'S4 '(46 47 49 50 51)))
  (let ((p (bs-buf)) (o nil)) (setq o (make-overlay p (+ p 4))) (overlay-put o 'display (bs-tall 30 "D")) (set-window-start nil p) (bs-pv 'S5 '(46 47 49 50)))
  (let ((p (bs-buf))) (put-text-property p (+ p 9) 'display (bs-tall 30 "D")) (set-window-start nil p) (bs-pv 'S6 '(46 47 54 55 56))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f6] #'bs-f6)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "rv358.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 5));
    input.push((1.5, b"\x1b[17~"));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "rv358.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "rv358.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn a_display_string_taller_than_the_window_answers_as_gnu_does() {
    // move_it_to does not stop inside a `display' string: pos_visible_p
    // of the string's position stops at the last row, IT_CHARPOS there,
    // and of the text it replaces finds the last row partly visible and
    // answers where the element after the string falls below the window.
    // The force_start block puts point at the string's position on the
    // row half way down, where set_cursor_from_row puts the cursor on
    // the string's first glyph (or one with a `cursor' property), and
    // try_cursor_movement keeps it there while point does not move.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "tall358.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun bs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "bs"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines nil display-line-numbers nil)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (set-window-start nil 1) (sit-for 0) 46)
(defun bs-tall (n &optional pfx)
  (mapconcat (lambda (i) (format "%s%02d\n" (or pfx "T") i)) (number-sequence 0 (1- n)) ""))
(defun bs-q (tag)
  (let ((p 46))
    (push (list tag (window-start) (point) (window-end) (window-end nil t)
                (pos-visible-in-window-p (point) nil t)
                (let ((pp (posn-at-point))) (and pp (posn-col-row pp)))
                (mapcar (lambda (q) (list q (pos-visible-in-window-p q nil t) (pos-visible-in-window-p q)))
                        (list p (+ p 1) (+ p 3) (+ p 4) (+ p 9) (+ p 10))))
          bs-res)))
(defconst bs-stages
  '((let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-buf))) (setq display-line-numbers t) (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (concat (bs-tall 25 "D") "XYZ")) (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-buf))) (setq display-line-numbers t) (put-text-property p (+ p 4) 'display (concat (bs-tall 25 "D") "XYZ")) (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-buf))) (put-text-property p (+ p 9) 'display (bs-tall 30 "D")) (set-window-start nil p) (goto-char (+ p 12)))
    (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (concat (bs-tall 3 "D") (propertize "CUR" 'cursor t) "\n" (bs-tall 25 "E"))) (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-buf))) (put-text-property (+ p 2) (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil p) (goto-char (+ p 6)))
    (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (bs-tall 30 "D")) (set-window-start nil (- p 18)) (goto-char (- p 18)))
    (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display (bs-tall 21 "D")) (set-window-start nil p) (goto-char p))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "tall358.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 9));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "tall358.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "tall358.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn the_review_of_round_357_is_answered_as_gnu_answers() {
    // Fvertical_motion's goal: move_it_in_display_line to first_x + to_x
    // stops at the element whose glyph reaches past it (a TAB's, a wide
    // character's), at a truncated row's edge, at a continued row's next
    // element past its end, after invisible text at a row's start, with
    // the window's hscroll and the line numbers counted and the column
    // rounded; move_it_by_lines 0 leaves the iterator on the row of its
    // position's text (past strings there part-way along a line, before
    // them at ZV).  A display string replacing a line's newline makes no
    // row for it, and pos_visible_p places positions in the text a string
    // replaces where it3 stops: past the string, or at the glyph before it
    // when the string holds a newline.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "rv357.el",
        r#"(defvar vm-res nil)
(defvar vm-stage 0)
(defun vm-buf (&optional line)
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "vm"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines nil word-wrap nil display-line-numbers nil line-prefix nil wrap-prefix nil)
  (set-window-hscroll nil 0)
  (dotimes (i 30) (insert (format "line %03d\n" i)))
  (goto-char 1) (forward-line 5)
  (when line (let ((p (point))) (delete-region p (line-end-position)) (insert line)))
  (goto-char 1) (forward-line 5) (point))
(defun vm-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun vm-col (tag from cols ns)
  (dolist (col cols)
    (dolist (n ns)
      (push (list tag col n (save-excursion (goto-char from)
                                            (list (vertical-motion (if col (cons col n) n)) (point))))
            vm-res))))
(defun vm-fin () (set-window-start nil 1) (goto-char 1) (sit-for 0))
(defun vm-pv (tag ps)
  (push (list tag (count-screen-lines (point-min) (point-max) t) (window-end nil t)
              (mapcar (lambda (q) (list q (pos-visible-in-window-p q nil t))) ps))
        vm-res))
(defconst vm-stages
  '((let ((p (vm-buf "\tabc\tdef"))) (vm-fin) (vm-col 'tab (- p 9) '(0 1 3 7 8 9 12 15 16 30) '(1)))
    (let ((p (vm-buf "日本語abc"))) (vm-fin) (vm-col 'wide (- p 9) '(0 1 2 3 4 5 6 7 20) '(1)))
    (let ((p (vm-buf))) (vm-fin) (vm-col 'float (- p 9) '(2.0 2.4 2.5 2.6 3.49 -0.4 -0.6 -1.6) '(1 0)))
    (let ((p (vm-buf (concat (make-string 30 ?x) "abcdefghij"))))
      (setq truncate-lines t) (set-window-hscroll nil 25) (vm-fin)
      (vm-col 'hscroll (- p 9) '(0 1 3 7 20 60) '(1 0)))
    (let ((p (vm-buf (make-string 150 ?y))))
      (setq line-prefix "> " wrap-prefix ">> ") (vm-fin)
      (vm-col 'pfx (- p 9) '(0 1 2 3 5 79) '(1 2 3)))
    (let ((p (vm-buf)))
      (put-text-property p (+ p 3) 'invisible t) (vm-fin)
      (vm-col 'invis (- p 9) '(0 1 2 5 9) '(1 2)))
    (let ((p (vm-buf (make-string 70 ?z))))
      (let ((w (split-window-right 30))) (set-window-buffer w (current-buffer)) (vm-fin)
           (vm-col 'win (- p 9) '(0 5 20 28 40 60) '(1 2 3))))
    (let ((p (vm-buf)))
      (vm-ov (- p 5) 'before-string "Z1\nZ2\n") (put-text-property p (+ p 4) 'display "D") (vm-fin)
      (vm-col 'npp p '(nil 0 1 2 3) '(-1 -2 0))
      (vm-col 'mid (- p 5) '(nil 0 1 2) '(0 1)))
    (let ((p (vm-buf (make-string 150 ?a))))
      (vm-ov (+ p 79) 'before-string "X1\nX2\n") (vm-fin)
      (vm-col 'cont (+ p 79) '(nil 0 5) '(0 1)))
    (let ((p (vm-buf)))
      (put-text-property (+ p 5) (+ p 9) 'display "Y1\nY2\n") (vm-fin)
      (vm-pv 'nlrep (list (- p 9) p (+ p 5) (+ p 7) (+ p 8) (+ p 9) (+ p 18)))
      (vm-col 'nlrep (- p 9) '(nil) '(1 2 3 4))
      (vm-col 'nlrep-up (+ p 18) '(nil) '(-1 -2 -3 -4))
      (vm-col 'nlrep-at (+ p 8) '(nil) '(0 1 -1)))
    (let ((p (vm-buf)))
      (put-text-property p (+ p 4) 'display "DD") (vm-fin)
      (vm-pv 'nonl (list p (+ p 1) (+ p 3) (+ p 4)))
      (put-text-property p (+ p 4) 'display "D1\nD2")
      (put-text-property (+ p 11) (+ p 14) 'display "E1\nE2")
      (sit-for 0)
      (vm-pv 'nl (list p (+ p 1) (+ p 3) (+ p 4) (+ p 11) (+ p 12) (+ p 13) (+ p 14))))
    (let ((p (vm-buf)) (z (progn (goto-char (point-max)) (delete-char -1) (point-max))))
      (vm-ov z 'before-string "Z1\nZ2\n") (set-window-start nil (- z 100)) (goto-char (- z 50)) (sit-for 0)
      (vm-col 'zv z '(nil 0 1) '(0 -1 -2)))))
(defun vm-f5 () (interactive)
  (let ((stage (nth vm-stage vm-stages)))
    (setq vm-stage (1+ vm-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'vm-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "rv357.out" command-line-default-directory)
      (dolist (r (reverse vm-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 11));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "rv357.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "rv357.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn the_second_review_of_round_357_is_answered_as_gnu_answers() {
    // move_it_in_display_line under `word-wrap': a goal past a continued
    // row's glyphs that the element after them does not reach moves
    // again to one short of the x reached, the row's last glyph
    // (end-of-visual-line on a word longer than the window).
    // move_it_vertically_backward 0 at BEGV walks through the strings
    // there to its text's row, and a move back from that row has no line
    // start to go back to; at ZV the iterator stays before strings that
    // begin rows of their own; a row beginning inside a `display' string
    // leaves the iterator after it.  pos_visible_p's it3 walks the
    // string's row from its start, prefix first, to the first element at
    // or past the position, or to the string's newline.  CUR-COL starts
    // the goal move at point.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "rv357b.el",
        r#"(defvar vm-res nil)
(defvar vm-stage 0)
(defun vm-buf (&optional line)
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "vm"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines nil word-wrap nil display-line-numbers nil line-prefix nil wrap-prefix nil)
  (visual-line-mode -1)
  (set-window-hscroll nil 0)
  (dotimes (i 30) (insert (format "line %03d\n" i)))
  (goto-char 1) (forward-line 5)
  (when line (let ((p (point))) (delete-region p (line-end-position)) (insert line)))
  (goto-char 1) (forward-line 5) (point))
(defun zv-buf (&optional last)
  (vm-buf)
  (erase-buffer)
  (dotimes (i 12) (insert (format "line %03d\n" i)))
  (insert (or last "tail"))
  (point-max))
(defun vm-ov (pos prop str &optional end pri)
  (let ((ov (make-overlay pos (or end pos))))
    (overlay-put ov prop str) (when pri (overlay-put ov 'priority pri)) ov))
(defun vm-fin () (set-window-start nil 1) (goto-char 1) (sit-for 0))
(defun vm-col (tag from cols ns)
  (dolist (col cols)
    (dolist (n ns)
      (push (list tag col n (save-excursion (goto-char from)
                                            (condition-case e (list (vertical-motion (if col (cons col n) n)) (point))
                                              (error (list 'err e)))))
            vm-res))))
(defun vm-cmd (tag start cmd)
  (goto-char start) (sit-for 0)
  (setq this-command cmd) (call-interactively cmd) (setq last-command cmd) (sit-for 0)
  (push (list tag start (point) (let ((x (posn-at-point))) (and x (posn-col-row x)))) vm-res))
(defun vm-pv (tag ps)
  (push (list tag (window-end nil t)
              (mapcar (lambda (q) (list q (pos-visible-in-window-p q nil t)
                                        (let ((x (posn-at-point q))) (and x (posn-col-row x)))))
                      ps))
        vm-res))
(defun zv-q (tag)
  (let ((z (point-max)))
    (set-window-start nil 1) (goto-char z) (sit-for 0)
    (push (list tag (window-end nil t) (pos-visible-in-window-p z nil t)
                (count-screen-lines 1 z t))
          vm-res)
    (vm-col tag z '(nil 0 1) '(0 -1 -2))
    (vm-col (list tag 'up) (- z 13) '(nil 0 1) '(1 2 3))))
(defconst vm-stages
  '((let ((p (vm-buf (concat "see https://example.com/" (make-string 120 ?u) " and more text"))))
      (visual-line-mode 1) (set-window-start nil 1) (sit-for 0)
      (dolist (d '(0 30 100 150)) (vm-cmd 'url (+ p d) #'end-of-visual-line)))
    (let ((p (vm-buf (make-string 200 ?a))))
      (visual-line-mode 1) (set-window-start nil 1) (sit-for 0)
      (dolist (d '(3 90 170)) (vm-cmd 'long (+ p d) #'end-of-visual-line))
      (setq display-line-numbers t) (sit-for 0)
      (dolist (d '(3 90)) (vm-cmd 'lnum (+ p d) #'end-of-visual-line)))
    (let ((p (vm-buf (concat (make-string 150 ?w) " tail"))))
      (setq word-wrap t) (vm-fin)
      (vm-col 'wwlong p '(0 70 77 78 79 80 85 200) '(1 2))
      (setq display-line-numbers t) (sit-for 0)
      (vm-col 'wwln p '(74 75 76 77 80) '(1 2)))
    (let ((p (vm-buf))) (vm-ov 1 'before-string "A\nB\n") (vm-fin)
      (vm-col 'begv 1 '(nil 0 1 3) '(0 1 2 -1))
      (vm-col 'begv3 4 '(nil 0 1 3) '(0 -1 -2))
      (vm-col 'begv10 10 '(nil 0 1 3) '(-1 -2 -3)))
    (let ((p (vm-buf))) (put-text-property 1 4 'display "D1\nD2\n") (vm-fin)
      (vm-col 'begvd 1 '(nil 0 1 3) '(0 1 -1))
      (vm-col 'begvd5 5 '(nil 0 1 3) '(0 -1))
      (vm-buf) (vm-ov 1 'before-string "A\nB") (vm-fin)
      (vm-col 'begvb 1 '(nil 0 1 3) '(0 1 -1))
      (vm-col 'begvb3 4 '(nil 0 1 3) '(0 -1)))
    (let ((z (zv-buf))) (vm-ov z 'before-string "A\n" nil 2) (vm-ov z 'before-string "B\n" nil 1) (zv-q 'two))
    (let ((z (zv-buf (make-string 79 ?t)))) (vm-ov z 'before-string "Z1\nZ2\n") (zv-q 'edge))
    (let ((p (vm-buf)))
      (put-text-property (+ p 3) (+ p 5) 'display "DD\nEE") (vm-fin)
      (dolist (q (list (+ p 5) (+ p 6) (+ p 8)))
        (vm-col (list 'td q) q '(nil 0 1 2) '(0 1 -1))))
    (let ((p (vm-buf)))
      (setq line-prefix "> ")
      (put-text-property p (+ p 4) 'display "D1\nD2") (vm-fin)
      (vm-pv 'pfx (list p (+ p 1) (+ p 3) (+ p 4) (+ p 5)))
      (setq line-prefix nil)
      (put-text-property p (+ p 4) 'display nil)
      (vm-ov (+ p 2) 'before-string "BS")
      (put-text-property (+ p 2) (+ p 5) 'display "E1\nE2") (sit-for 0)
      (vm-pv 'bs (list (+ p 2) (+ p 3) (+ p 4) (+ p 5) (+ p 6))))
    (let ((p (vm-buf (make-string 120 ?c))))
      (put-text-property (+ p 75) (+ p 80) 'display "HHHHHHH") (vm-fin)
      (vm-pv 'edge (list (+ p 75) (+ p 76) (+ p 79) (+ p 80) (+ p 81)))
      (goto-char (+ p 2))
      (push (list 'cc (condition-case e (vertical-motion 1 nil 1e10) (error e))
                  (condition-case e (vertical-motion 1 nil 'a) (error e))
                  (save-excursion (list (vertical-motion '(5 . 0) nil 2) (point)))
                  (save-excursion (list (vertical-motion '(1 . 0) nil 2) (point)))
                  (save-excursion (list (vertical-motion '(1 . 0) nil 0) (point)))
                  (save-excursion (list (vertical-motion 0 nil -5) (point))))
            vm-res))))
(defun vm-f5 () (interactive)
  (let ((stage (nth vm-stage vm-stages)))
    (setq vm-stage (1+ vm-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'vm-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "rv357b.out" command-line-default-directory)
      (dolist (r (reverse vm-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 9));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "rv357b.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "rv357b.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn vertical_motion_in_batch_moves_by_lines_as_vmotion_does() {
    // Noninteractively Fvertical_motion runs vmotion: neither COLS nor
    // CUR-COL is converted, so no range or type error.
    let corpus = Corpus::new();
    let form = r#"(progn (insert "abc\ndef\nghi\n") (goto-char 1)
  (princ (list (vertical-motion (cons 1e10 1)) (point)
               (vertical-motion (cons (expt 2 70) 1)) (point)
               (vertical-motion (cons 0.0e+NaN -1)) (point)
               (vertical-motion 1 nil 1e10) (point)
               (vertical-motion 1 nil 'a) (point))))"#;
    let args = ["-Q", "--batch", "--eval", form];
    let expected = corpus.run(&oracle(), &args);
    let actual = corpus.run(emaxx(), &args);
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn truncated_lines_whose_strings_hold_newlines_answer_as_gnu_does() {
    // display_line ends a truncated line's row at a newline in an overlay
    // or `display' string and begins the next at x 0, each row hscrolled
    // from its own start: window-start, point, window-end with and
    // without UPDATE, pos-visible-in-window-p, posn-at-point,
    // vertical-motion and count-screen-lines over before-strings,
    // after-strings and display strings with newlines, hscrolled, with
    // line numbers and from window starts at the strings.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "rv359.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun bs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "bs"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines t display-line-numbers nil line-prefix nil)
  (set-window-hscroll nil 0)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (set-window-start nil 1) (sit-for 0) 46)
(defun bs-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun bs-long (p) (delete-region p (+ p 8)) (goto-char p) (insert (make-string 200 ?a)) p)
(defun bs-q (tag)
  (let ((p 46))
    (push (list tag (window-start) (point) (window-end) (window-end nil t)
                (pos-visible-in-window-p (point) nil t)
                (let ((pp (posn-at-point))) (and pp (posn-col-row pp)))
                (mapcar (lambda (q) (list q (pos-visible-in-window-p q nil t))) (list (- p 9) p (+ p 3) (+ p 8) (+ p 9)))
                (mapcar (lambda (n) (save-excursion (goto-char (- p 9)) (list n (vertical-motion n) (point)))) '(1 2 3 4 5))
                (mapcar (lambda (n) (save-excursion (goto-char (+ p 9)) (list n (vertical-motion n) (point)))) '(-1 -2 -3 -4))
                (count-screen-lines (window-start) (+ p 20)))
          bs-res)))
(defconst bs-stages
  '((let ((p (bs-buf))) (bs-ov p 'before-string "B00\nB01\nB02\n") (goto-char p))
    (let ((p (bs-buf))) (set-window-hscroll nil 2) (bs-ov p 'before-string "B00\nB01\nB02\n") (goto-char p))
    (let ((p (bs-buf))) (bs-ov (+ p 7) 'after-string "\nA1\nA2" (+ p 8)) (goto-char (+ p 3)))
    (let ((p (bs-buf))) (put-text-property p (+ p 4) 'display "D1\nD2\n") (goto-char (+ p 5)))
    (let ((p (bs-buf))) (bs-ov (+ p 3) 'before-string "Q1\nQ2\n") (goto-char (+ p 3)))
    (let ((p (bs-buf))) (bs-long p) (bs-ov (+ p 100) 'before-string "X1\nX2\n") (goto-char (+ p 3)))
    (let ((p (bs-buf))) (bs-long p) (bs-ov (+ p 50) 'before-string "Y1\nY2\n") (goto-char (+ p 3)))
    (let ((p (bs-buf))) (setq display-line-numbers t) (bs-ov p 'before-string "N00\nN01\n") (goto-char p))
    (let ((p (bs-buf))) (bs-ov p 'before-string "B00\nB01\nB02\n") (set-window-start nil p) (goto-char p))
    (let ((p (bs-buf))) (bs-ov (+ p 3) 'before-string "Q1\nQ2\n") (set-window-start nil (+ p 3)) (goto-char (+ p 3)))
    (let ((p (bs-buf))) (set-window-hscroll nil 3) (bs-ov (+ p 3) 'before-string "QQQQQ1\nQQQQQ2\n") (goto-char (+ p 6)))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "rv359.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 11));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "rv359.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "rv359.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn the_review_of_round_359_is_answered_as_gnu_answers() {
    // hscroll_window_tree walks from the cursor row's start display_pos,
    // where init_iterator loads the overlay strings at the position
    // again, to point or the first newline; the cursor on a truncated
    // row of strings at ZV is on its first glyph; a truncated row's walk
    // out of a string reseats at the next newline past the edge
    // (forward_to_next_line_start); move_it_by_lines at ZV counts the
    // row past last_visible_x, first_visible_x included; posn-at-x-y
    // past a string's newline counts DX from it, and under
    // `current-line' adds the hscroll only on the row reaching point;
    // it3 counts the line numbers it has not produced.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "rv359r.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defvar bs-qs nil)
(defvar bs-vm nil)
(setq-default auto-hscroll-mode t)
(defun bs-buf (&optional n)
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "bs"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines t display-line-numbers nil line-prefix nil)
  (kill-local-variable 'auto-hscroll-mode)
  (set-window-hscroll nil 0)
  (dotimes (i (or n 100)) (insert (format "line %03d\n" i)))
  (goto-char 1) (set-window-start nil 1) (sit-for 0) 46)
(defun bs-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun bs-long (p n) (delete-region p (+ p 8)) (goto-char p) (insert (make-string n ?a)) p)
(defun bs-hs (h) (setq-local auto-hscroll-mode nil) (set-window-hscroll nil h))
(defun bs-q (tag)
  (push (list tag (window-hscroll) (window-start) (point)
              (pos-visible-in-window-p (point) nil t)
              (let ((pp (posn-at-point))) (and pp (list (posn-col-row pp) (posn-point pp))))
              (mapcar (lambda (q) (list q (pos-visible-in-window-p q nil t))) bs-qs)
              (mapcar (lambda (m) (save-excursion (goto-char (car m)) (list (vertical-motion (cdr m)) (point)))) bs-vm)
              (count-screen-lines (window-start) (point))
              (mapcar (lambda (x) (let ((pp (posn-at-x-y x 5))) (and pp (list (posn-point pp) (car (posn-object-x-y pp))))))
                      '(0 3 6 7 20)))
        bs-res))
(defconst bs-stages
  '((let ((p (bs-buf))) (setq bs-qs '(100 146 236) bs-vm '((37 . 2) (37 . 4) (256 . -2))) (bs-long p 200) (bs-ov (+ p 100) 'before-string "X1\nX2\n") (goto-char (+ p 190)))
    (let ((p (bs-buf))) (setq-local auto-hscroll-mode 'current-line) (bs-long p 200) (bs-ov (+ p 100) 'before-string "X1\nX2\n") (goto-char (+ p 190)))
    (let ((p (bs-buf))) (setq-local auto-hscroll-mode 'current-line) (setq display-line-numbers t) (bs-long p 200) (bs-ov (+ p 100) 'before-string "X1\nX2\n") (goto-char (+ p 190)))
    (let ((p (bs-buf))) (bs-long p 200) (bs-ov 145 'after-string "X1\nX2\n" 146) (goto-char 236))
    (let ((p (bs-buf))) (setq bs-qs '(46 49 52) bs-vm '((37 . 2) (37 . 3))) (bs-ov 49 'before-string (concat "B00\n" (make-string 100 ?Y))) (goto-char 52))
    (let ((p (bs-buf))) (setq-local auto-hscroll-mode 'current-line) (bs-ov 49 'before-string (concat "B00\n" (make-string 100 ?Y))) (goto-char 52))
    (let ((p (bs-buf 10))) (setq bs-qs '(81 90) bs-vm '((73 . 2) (73 . 3))) (goto-char (point-max)) (delete-char -1) (bs-ov (1- (point-max)) 'after-string (concat "\nZ1\n" (make-string 100 ?z)) (point-max)) (goto-char (point-max)))
    (let ((p (bs-buf))) (setq bs-qs '(46 100 136) bs-vm '((1 . 5) (1 . 6) (37 . 2))) (bs-long p 200) (bs-hs 50) (goto-char 136))
    (let ((p (bs-buf))) (bs-long p 90) (bs-hs 50) (goto-char 20))
    (let ((p (bs-buf))) (setq bs-qs '(46 49 52) bs-vm '((37 . 2))) (bs-ov 49 'before-string "B00\nB01\n") (goto-char 1))
    (let ((p (bs-buf))) (bs-hs 2) (setq display-line-numbers t) (put-text-property p (+ p 4) 'display "D1\nD2\n") (goto-char (+ p 5)))
    (let ((p (bs-buf))) (bs-hs 1) (bs-ov 49 'before-string (concat "B00\n" (propertize "B01" 'face 'region) "\n")) (goto-char 10))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "rv359r.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 12));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "rv359r.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "rv359r.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn display_strings_across_newlines_answer_as_gnu_does() {
    // A `display' string that replaces a newline does not end the
    // display line: pop_it's iterate_out_of_display_property leaves the
    // iterator at the text after it, in the next line, whose characters
    // join the string's last row, and a final newline it replaces leaves
    // no empty row at ZV.  A row after a string's newline starting a
    // later line has that line's number.  A `display' string nested in
    // an overlay string replaces its characters (string_from_display_
    // prop_p), and move_it_by_lines landing inside it goes one past the
    // overlay's position.  From inside text a string replaces past a
    // newline it covers, vertical-motion starts at the raw line start
    // before point, where the iterator delivers the string from its
    // start.  A row after an overlay string's newline starts where the
    // strings were loaded, past invisible text or an empty display string
    // at their position.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "rv360.el",
        r#"(defvar st-stage 0)
(defvar st-res nil)
(defvar st-p nil)
(defun st-buf (&optional n)
  (switch-to-buffer (get-buffer-create "st"))
  (erase-buffer) (remove-overlays)
  (setq truncate-lines nil display-line-numbers nil word-wrap nil line-prefix nil wrap-prefix nil)
  (dotimes (i (or n 20)) (insert (format "line %03d\n" i)))
  (goto-char 1) (forward-line 5) (setq st-p (point)))
(defun st-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun st-vm (tag from ns)
  (dolist (n ns)
    (push (list tag from n (save-excursion (goto-char from) (list (vertical-motion n) (point)))) st-res)))
(defun st-lm (tag from ns)
  (dolist (n ns)
    (push (list tag 'lm from n (save-excursion (goto-char from)
                                               (condition-case e (progn (line-move n t) (point)) (error (car e)))))
          st-res)))
(defun st-q (tag)
  (let ((p st-p))
    (push (list tag 'csl (count-screen-lines (point-min) (point-max) t)
                'we (window-end) (window-end nil t) 'pt (point)
                'cur (let ((x (posn-at-point))) (and x (posn-col-row x))))
          st-res)
    (dolist (q (list (- p 9) p (+ p 5) (+ p 7) (+ p 8) (+ p 9) (+ p 12) (+ p 17) (+ p 18) (+ p 27)
                     (- (point-max) 5) (- (point-max) 1) (point-max)))
      (push (list tag 'posn q (let ((x (posn-at-point q))) (and x (posn-col-row x)))
                  (pos-visible-in-window-p q nil t))
            st-res))
    (st-vm (list tag 'a) (- p 9) '(1 2 3 4))
    (st-vm (list tag 'b) (+ p 27) '(-1 -2 -3 -4))
    (st-vm (list tag 'c) (+ p 12) '(0 1 -1))
    (st-vm (list tag 'd) (+ p 5) '(0 1 -1 (3 . 1)))
    (st-vm (list tag 'z) (point-max) '(0 -1 -2))
    (st-lm (list tag 'e) (- p 9) '(1 2 3))
    (st-lm (list tag 'f) (+ p 27) '(-1 -2 -3))))
(defconst st-stages
  '(;; 1 display string ending in newline over two lines
    (progn (st-buf) (put-text-property st-p (+ st-p 18) 'display "FOLD\n") (set-window-start nil 1) (goto-char 1))
    ;; 2 display string over a line's newline and the whole next line
    (progn (st-buf) (put-text-property (+ st-p 8) (+ st-p 18) 'display " [+]\n") (set-window-start nil 1) (goto-char 1))
    ;; 3 display string without newline over "005\n": the next line joins its row
    (progn (st-buf) (put-text-property (+ st-p 5) (+ st-p 9) 'display "Y1Y2") (set-window-start nil 1) (goto-char 1))
    ;; 4 overlay display ending in newline over "005\n"
    (progn (st-buf) (st-ov (+ st-p 5) 'display "Y1\nY2\n" (+ st-p 9)) (set-window-start nil 1) (goto-char 1))
    ;; 5 overlay display without newline over the lone newline
    (progn (st-buf) (st-ov (+ st-p 8) 'display "Z" (+ st-p 9)) (set-window-start nil 1) (goto-char 1))
    ;; 6 display "X\n" over the lone newline
    (progn (st-buf) (put-text-property (+ st-p 8) (+ st-p 9) 'display "X\n") (set-window-start nil 1) (goto-char 1))
    ;; 7 display "X" over the lone newline
    (progn (st-buf) (put-text-property (+ st-p 8) (+ st-p 9) 'display "X") (set-window-start nil 1) (goto-char 1))
    ;; 8 display without newline over two lines
    (progn (st-buf) (put-text-property st-p (+ st-p 18) 'display "FOLD") (set-window-start nil 1) (goto-char 1))
    ;; 9 display without newline over the final "019\n"
    (progn (st-buf) (let ((z (point-max))) (put-text-property (- z 4) z 'display "Y1Y2")) (set-window-start nil 1) (goto-char 1))
    ;; 10 display ending in newline over the final "019\n", point at ZV
    (progn (st-buf) (let ((z (point-max))) (put-text-property (- z 4) z 'display "Y1\nY2\n")) (set-window-start nil 1) (goto-char (point-max)))
    ;; 11 fold over two lines with line numbers, point inside the second covered line
    (progn (st-buf) (setq display-line-numbers t) (put-text-property st-p (+ st-p 18) 'display "FOLD\n") (set-window-start nil 1) (goto-char (+ st-p 12)))
    ;; 12 display over two lines, a long first part continued, point in the covered text
    (progn (st-buf) (put-text-property (+ st-p 4) (+ st-p 18) 'display (concat (make-string 100 ?w) "\n")) (set-window-start nil 1) (goto-char (+ st-p 12)))
    ;; 13 display string nested in a before-string
    (progn (st-buf) (st-ov st-p 'before-string (concat "ab" (propertize "X" 'display "D") "\ncd\n")) (set-window-start nil 1) (goto-char 1) (sit-for 0)
      (dolist (c '(0 1 2 3 5)) (st-vm (list 'nest c) (- st-p 9) (list (cons c 1) (cons c 2) (cons c 3)))))
    ;; 14 display string with newlines nested in a before-string
    (progn (st-buf) (st-ov st-p 'before-string (concat "ab" (propertize "X" 'display "P1\nP2") "cd\nef\n")) (set-window-start nil 1) (goto-char 1) (sit-for 0)
      (dolist (c '(0 1 2 3 5)) (st-vm (list 'nest2 c) (- st-p 9) (list (cons c 1) (cons c 2) (cons c 3) (cons c 4)))))
    ;; 15 line numbers, "A\nB" over a line's newline and the two lines after
    (progn (st-buf) (setq display-line-numbers t) (put-text-property (+ st-p 8) (+ st-p 27) 'display "A\nB") (set-window-start nil 1) (goto-char (+ st-p 30)))
    ;; 16 after-string "A\n" ending at a line's newline, the newline invisible
    (progn (st-buf) (st-ov (+ st-p 7) 'after-string "A\n" (+ st-p 8)) (put-text-property (+ st-p 8) (+ st-p 9) 'invisible t) (set-window-start nil 1) (goto-char 1))
    ;; 17 after-string "A\n" ending at a line's newline, an empty display string over it
    (progn (st-buf) (st-ov (+ st-p 7) 'after-string "A\n" (+ st-p 8)) (put-text-property (+ st-p 8) (+ st-p 9) 'display "") (set-window-start nil 1) (goto-char 1))
    ))
(defun st-f5 () (interactive)
  (when (> st-stage 0) (st-q st-stage))
  (let ((stage (nth st-stage st-stages)))
    (setq st-stage (1+ st-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'st-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "rv360.out" command-line-default-directory)
      (dolist (r (reverse st-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))
"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 17));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "rv360.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "rv360.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn wide_characters_at_a_truncated_rows_edges_answer_as_gnu_does() {
    // display_line moves to first_visible_x and produces again the
    // element that x falls in: a wide character, a glyphless escape or a
    // `(space :width N)' stretch whole, from the row's first column, a
    // TAB or an `:align-to' space for the columns left to its end; and
    // move_it_in_display_line_to stops for a truncated row's edge once
    // the element just consumed has brought x to last_visible_x or past
    // it, so pos-visible-in-window-p and posn-at-point of a position
    // past the edge give the end of a wide character crossing it.
    // window-start, point, window-end, pos-visible-in-window-p,
    // posn-at-point and posn-at-x-y over wide characters, stretches and
    // TABs at a horizontally scrolled row's left edge, in buffer text, an
    // overlay string and a display string, with line numbers, and over
    // wide characters crossing the right edge.  hscroll_window_tree
    // reads w->cursor.x, the cursor's column on the row as drawn: a
    // column more after a wide character produced again, the last
    // truncation glyph for a point they hide -- so with `hscroll-margin'
    // 0 a hidden point leaves the window's hscroll alone, and with 1 it
    // does when two truncation glyphs cover a wide character.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "wide.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(setq-default auto-hscroll-mode t)
(defun bs-buf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "bs"))
  (widen) (erase-buffer) (remove-overlays)
  (setq truncate-lines t display-line-numbers nil line-prefix nil hscroll-margin 5)
  (kill-local-variable 'auto-hscroll-mode)
  (set-window-hscroll nil 0)
  (dotimes (i 100) (insert (format "line %03d\n" i)))
  (goto-char 1) (set-window-start nil 1) (sit-for 0) 46)
(defun bs-ov (pos prop str &optional end)
  (let ((ov (make-overlay pos (or end pos)))) (overlay-put ov prop str) ov))
(defun bs-q (tag)
  (push (list tag (window-hscroll) (window-start) (point) (window-end) (window-end nil t)
              (pos-visible-in-window-p (point) nil t)
              (let ((pp (posn-at-point))) (and pp (list (posn-col-row pp) (posn-point pp))))
              (mapcar (lambda (q) (list q (pos-visible-in-window-p q nil t)
                                         (let ((pp (posn-at-point q))) (and pp (posn-col-row pp)))))
                      '(46 47 48 49 50 51 120 124 125 126 127))
              (mapcar (lambda (x) (let ((pp (posn-at-x-y x 5))) (list x (posn-point pp) (posn-col-row pp))))
                      '(0 1 2 3 4 78 79))
              (current-column)
              (save-excursion (move-to-column 3) (point))
              (save-excursion (goto-char 46) (list (vertical-motion 1) (point))))
        bs-res))
(defmacro wc-st (&rest body) `(let ((p (bs-buf))) (setq-local auto-hscroll-mode nil) ,@body))
(defconst bs-stages
  '((wc-st (goto-char 46) (insert "a日本ab") (set-window-hscroll nil 1) (goto-char 48))
    (wc-st (goto-char 46) (insert "日本語ab") (set-window-hscroll nil 1) (goto-char 47))
    (wc-st (goto-char 46) (insert "日本語ab") (set-window-hscroll nil 2) (goto-char 48))
    (wc-st (goto-char 46) (insert "日本語ab") (set-window-hscroll nil 3) (goto-char 49))
    (wc-st (goto-char 46) (insert "日本語ab") (set-window-hscroll nil 3) (goto-char 46))
    (wc-st (bs-ov 46 'before-string "日本") (set-window-hscroll nil 1) (goto-char 47))
    (wc-st (goto-char 46) (insert "Xbcdef") (put-text-property 46 47 'display "日本") (set-window-hscroll nil 1) (goto-char 48))
    (wc-st (goto-char 46) (insert "ab") (bs-ov 48 'after-string "日本語") (set-window-hscroll nil 3) (goto-char 48))
    (wc-st (goto-char 46) (insert "Xbcdef") (put-text-property 46 47 'display '(space :width 3)) (set-window-hscroll nil 1) (goto-char 48))
    (wc-st (goto-char 46) (insert "Xbcdef") (put-text-property 46 47 'display '(space :width 5)) (set-window-hscroll nil 3) (goto-char 46))
    (wc-st (goto-char 46) (insert "Xbcdef") (put-text-property 46 47 'display '(space :align-to 3)) (set-window-hscroll nil 1) (goto-char 48))
    (wc-st (goto-char 46) (insert "日\tcd") (set-window-hscroll nil 3) (goto-char 49))
    (wc-st (goto-char 46) (insert "a日本ab") (setq display-line-numbers t) (set-window-hscroll nil 2) (goto-char 49))
    (wc-st (goto-char 46) (insert "日" (make-string 120 ?x)) (set-window-hscroll nil 1) (goto-char 48))
    (wc-st (goto-char 46) (insert (make-string 77 ?y) "日日" (make-string 40 ?x)) (set-window-hscroll nil 1) (goto-char 48))
    (wc-st (goto-char 46) (insert (make-string 79 ?y) "日日zz") (goto-char 47))
    (wc-st (goto-char 46) (insert (make-string 76 ?y) "\tzz") (goto-char 47))
    (let ((p (bs-buf))) (goto-char 46) (insert (make-string 79 ?y) "日日zz") (goto-char 127))
    (let ((p (bs-buf))) (goto-char 46) (insert "日" (make-string 120 ?x)) (set-window-hscroll nil 1) (goto-char 125))
    (let ((p (bs-buf))) (goto-char 46) (insert "日本語abcdefghij" (make-string 100 ?x)) (set-window-hscroll nil 3) (goto-char 50))
    (let ((p (bs-buf))) (goto-char 46) (insert "日本語abcdefghij" (make-string 100 ?x)) (set-window-hscroll nil 3) (goto-char 49))
    (let ((p (bs-buf))) (goto-char 46) (insert "日本語" (make-string 100 ?x)) (set-window-hscroll nil 3) (goto-char 120))
    (let ((p (bs-buf))) (goto-char 46) (insert "日本語" (make-string 100 ?x)) (set-window-hscroll nil 3) (goto-char 119))
    (let ((p (bs-buf))) (setq hscroll-margin 0) (goto-char 46) (insert (make-string 60 ?a)) (set-window-hscroll nil 5) (goto-char 48))
    (let ((p (bs-buf))) (setq hscroll-margin 0) (goto-char 46) (insert "aaaa日" (make-string 50 ?a)) (set-window-hscroll nil 5) (goto-char 48))
    (let ((p (bs-buf))) (setq hscroll-margin 1) (goto-char 46) (insert "aaaa日" (make-string 50 ?a)) (set-window-hscroll nil 5) (goto-char 48))
    (let ((p (bs-buf))) (setq hscroll-margin 1) (goto-char 46) (insert (make-string 60 ?a)) (set-window-hscroll nil 5) (goto-char 48))
    (wc-st (goto-char 46) (insert "日本語a\tb") (set-window-hscroll nil 3) (goto-char 50))
    (wc-st (goto-char 46) (delete-region 46 (line-end-position)) (insert "日本") (set-window-hscroll nil 3) (goto-char 48))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "wide.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 29));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "wide.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "wide.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn vertical_motion_lends_its_window_the_current_buffer() {
    // indent.c:Fvertical_motion, when its window shows another buffer
    // than the current one: "Set the window's buffer temporarily to the
    // current buffer", and restore_window_buffer afterwards.  Each
    // wset_buffer's adjust_window_count leaves the window's base line to
    // be found again, so a mode line that had given up on the line
    // number ("??": lines too long on average for
    // `line-number-display-limit-width') shows it again after the
    // motion, as after `count-screen-lines', which calls it; a motion in
    // the window's own buffer, and no motion, leave it given up.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "vm363.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defun bs-q (tag)
  (push (list tag (window-start) (point) (buffer-name (window-buffer)) (window-point)
              (format-mode-line "%l"))
        bs-res))
(defun longbuf ()
  (delete-other-windows)
  (switch-to-buffer (get-buffer-create "long"))
  (erase-buffer)
  (dotimes (i 200) (insert (format "%03d " i) (make-string 400 ?x) "\n"))
  (goto-char (point-min)))
(defun qq () (forward-line 150) (redisplay) (goto-char (point-min)) (redisplay))
(defvar bs-stages
  '((progn (longbuf) (qq))
    (progn (with-temp-buffer nil) (force-mode-line-update))
    (progn (qq) (with-current-buffer "*scratch*" (vertical-motion 1)) (force-mode-line-update))
    (progn (qq) (with-current-buffer "*scratch*" (vertical-motion 0)) (force-mode-line-update))
    (progn (qq) (with-temp-buffer (insert "a\nb\n") (goto-char 1) (vertical-motion 1)) (force-mode-line-update))
    (progn (qq) (with-temp-buffer (insert "a\nb\n") (goto-char 1)) (force-mode-line-update))
    (progn (qq) (with-current-buffer "*scratch*" (count-screen-lines)) (force-mode-line-update))
    (progn (qq) (vertical-motion 0) (force-mode-line-update))
    (progn (qq) (with-current-buffer "*scratch*" (vertical-motion 1 (selected-window))) (force-mode-line-update))
    (progn (qq) (with-current-buffer "*scratch*"
                  (condition-case e (vertical-motion '(a . 1)) (error (push e bs-res))))
           (force-mode-line-update))
    (progn (qq) (force-mode-line-update))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (eval stage t))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "vm363.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 11));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "vm363.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "vm363.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn set_minibuffer_window_leaves_each_frame_its_own_minibuffer_window() {
    // minibuf.c:Fset_minibuffer_window stores the global minibuf_window
    // only: a frame's own minibuffer window (FRAME_MINIBUF_WINDOW) stays
    // its own, so deleting the frame deletes it, as delete_frame deletes
    // the frame's windows, and the minibuffer buffer's window count
    // drops with it.  kill-buffer does not kill the buffer minibuf_window
    // shows, and a frame switch makes minibuf_window the frame's again
    // (move_minibuffers_onto_frame).
    let corpus = Corpus::new();
    let probe = corpus.write(
        "smw.el",
        r#"(defvar smw-stage 0)
(defvar smw-res nil)
(defvar f1 (selected-frame))
(defvar f2 nil)
(defvar m2 nil)
(defun smw-q (tag)
  (push (list tag
              (condition-case e
                  (list (length (frame-list))
                        (and m2 (window-live-p m2))
                        (and m2 (window-valid-p m2))
                        (and f2 (frame-live-p f2) (eq (minibuffer-window f2) m2))
                        (eq (minibuffer-window f1) (minibuffer-window))
                        (length (get-buffer-window-list " *Minibuf-0*" t t)))
                (error (list 'ERR e))))
        smw-res))
(defvar smw-stages
  '((progn (setq f2 (make-frame)) (select-frame f2) (setq m2 (minibuffer-window f2)))
    (progn (set-minibuffer-window (minibuffer-window f1)))
    (progn (select-frame f1) (setq zz (get-buffer-create "zz"))
           (set-window-buffer m2 zz) (set-minibuffer-window m2)
           (push (list 'kill (kill-buffer zz) (buffer-live-p zz)) smw-res))
    (progn (select-frame f2) (select-frame f1)
           (push (list 'kill (kill-buffer zz) (buffer-live-p zz)) smw-res))
    (progn (delete-frame f2) (garbage-collect))
    (progn (push (condition-case e (progn (select-window m2) 'selected) (error (car e)))
                 smw-res))))
(defun smw-f5 () (interactive)
  (when (> smw-stage 0) (smw-q smw-stage))
  (let ((stage (nth smw-stage smw-stages)))
    (setq smw-stage (1+ smw-stage))
    (when stage (condition-case e (eval stage t) (error (push (list 'STAGE-ERR e) smw-res))))))
(global-set-key [f5] #'smw-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "smw.out" command-line-default-directory)
      (dolist (r (reverse smw-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 6));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "smw.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "smw.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn windows_of_every_frame_count_for_their_buffers() {
    // window.c:Fforce_window_update of a buffer answers t when a window
    // shows it, on any visible frame of the terminal (buffer_window_count,
    // then window_loop's REDISPLAY_BUFFER_WINDOWS with Qvisible), and
    // `get-buffer-window-list' counts those windows: through a second and
    // a third frame, a configuration restored while another frame is
    // selected, an indirect buffer on another frame and its base killed,
    // a dead frame's configuration, a minibuffer read and a quit, deleted
    // frames, a temporary buffer shown and killed and a window state put
    // back.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "fr363.el",
        r#"(defvar bs-stage 0)
(defvar bs-res nil)
(defvar f1 (selected-frame))
(defun counts ()
  (mapcar (lambda (b) (list (buffer-name b) (force-window-update b)
                            (length (get-buffer-window-list b t t))))
          (seq-filter (lambda (b) (not (string-prefix-p " *Echo" (buffer-name b))))
                      (sort (buffer-list)
                            (lambda (a b) (string< (buffer-name a) (buffer-name b)))))))
(defun chk ()
  (set-window-buffer (selected-window) (window-buffer))
  (dolist (f (frame-list))
    (with-selected-frame f (set-window-buffer (selected-window) (window-buffer)))))
(defun bs-q (tag)
  (push (list tag (condition-case e (progn (chk) (list (length (frame-list)) (counts)))
                    (error (list 'ERR e))))
        bs-res))
(defvar bs-stages
  '((progn (switch-to-buffer (get-buffer-create "a")) (setq f2 (make-frame)))
    (progn (select-frame f2) (switch-to-buffer (get-buffer-create "b")) (split-window)
           (set-window-buffer (next-window) "a"))
    (progn (setq cfg2 (current-window-configuration f2)) (delete-other-windows))
    (progn (select-frame f1) (set-window-configuration cfg2))
    (progn (setq ind (make-indirect-buffer "b" "bi"))
           (with-selected-frame f2 (set-window-buffer (selected-window) ind)))
    (progn (kill-buffer "b"))
    (progn (setq f3 (make-frame))
           (with-selected-frame f3 (switch-to-buffer (get-buffer-create "c"))
                                (split-window) (split-window nil nil t)))
    (progn (setq cfg3 (current-window-configuration f3)) (delete-frame f3))
    (progn (condition-case e (set-window-configuration cfg3) (error (push e bs-res))))
    (progn (kill-buffer "c") (kill-buffer "a"))
    (progn (let ((unread-command-events (listify-key-sequence "abc\r")))
             (setq rd (read-from-minibuffer "in: "))))
    (progn (let ((unread-command-events (listify-key-sequence "\C-g")))
             (condition-case nil (read-from-minibuffer "in2: ") (quit (setq rd 'quit)))))
    (progn (select-frame f2) (delete-frame f1))
    (progn (setq f4 (make-frame)) (delete-other-frames f4))
    (progn (switch-to-buffer "*scratch*")
           (with-temp-buffer (switch-to-buffer (current-buffer)) (split-window)))
    (progn (delete-other-windows)
           (let ((ws (window-state-get nil t)))
             (split-window) (window-state-put ws (frame-root-window))))))
(defun bs-f5 () (interactive)
  (when (> bs-stage 0) (bs-q bs-stage))
  (let ((stage (nth bs-stage bs-stages)))
    (setq bs-stage (1+ bs-stage))
    (when stage (condition-case e (eval stage t) (error (push (list 'STAGE-ERR e) bs-res))))))
(global-set-key [f5] #'bs-f5)
(global-set-key [f8]
  (lambda () (interactive)
    (with-temp-file (expand-file-name "fr363.out" command-line-default-directory)
      (dolist (r (reverse bs-res)) (insert (format "%S\n" r))))
    (kill-emacs 0)))"#,
    );
    let mut input: Vec<(f64, &[u8])> = vec![(0.5, b"\x1b[15~")];
    input.extend(std::iter::repeat_n((1.5, &b"\x1b[15~"[..]), 16));
    input.push((5.0, b"\x1b[19~"));
    let expected = corpus.run_tty(&oracle(), &probe, "fr363.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "fr363.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
#[cfg(target_os = "linux")]
fn failed_writes_of_the_output_streams_are_the_exit_status() {
    // No writer of stdout or stderr reads fwrite's, putc's or fflush's
    // result: `message', `princ', `ding', `flush-standard-output' and
    // `external-debugging-output' go on as if the bytes were written.
    // sysdep.c's close_output_streams, which exit runs, reports a failed
    // stdout ("Write error to standard output" with fclose's errno, 0
    // when the failure was an earlier write's) and exits with
    // EXIT_FAILURE for it, for the line-buffered error stream and for
    // stderr, whatever status `kill-emacs' was given.  A stream closed
    // at startup is /dev/null opened for reading (init_standard_fds), so
    // its writes fail too.
    use std::os::unix::process::CommandExt;
    #[derive(Clone, Copy, Debug)]
    enum Sink {
        Pipe,
        Full,
        Closed,
    }
    let corpus = Corpus::new();
    let full_device = || {
        std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap()
    };
    let run = |binary: &Path, form: &str, out: Sink, err: Sink| {
        let full = full_device;
        let mut command = Command::new(binary);
        command
            .args(["--batch", "-Q", "--eval", form])
            .current_dir(&corpus.directory)
            .env("HOME", &corpus.directory)
            .env("LC_ALL", "C")
            .stdin(std::process::Stdio::null());
        if let Sink::Full = out {
            command.stdout(std::process::Stdio::from(full()));
        }
        if let Sink::Full = err {
            command.stderr(std::process::Stdio::from(full()));
        }
        let closed = [
            (matches!(out, Sink::Closed), libc::STDOUT_FILENO),
            (matches!(err, Sink::Closed), libc::STDERR_FILENO),
        ];
        // SAFETY: close is async-signal-safe and touches the child's own
        // descriptors only.
        unsafe {
            command.pre_exec(move || {
                for (close, descriptor) in closed {
                    if close {
                        libc::close(descriptor);
                    }
                }
                Ok(())
            });
        }
        let Output {
            status,
            stdout,
            stderr,
        } = command.output().unwrap();
        let text = |bytes: &[u8]| {
            String::from_utf8_lossy(bytes).replace(&binary.display().to_string(), "EMACS")
        };
        (text(&stdout), text(&stderr), status.code())
    };
    for (form, out, err) in [
        (r#"(princ "x\n")"#, Sink::Full, Sink::Pipe),
        (
            r#"(progn (princ "x\n") (kill-emacs 3))"#,
            Sink::Full,
            Sink::Pipe,
        ),
        (
            r#"(progn (princ "x\n") (message "r=%S" (condition-case e (flush-standard-output) (error e))) (message "after"))"#,
            Sink::Full,
            Sink::Pipe,
        ),
        (r#"(princ "x\n")"#, Sink::Closed, Sink::Pipe),
        (
            r#"(progn (ding t) (message "r=%S" (condition-case e (ding t) (error e))))"#,
            Sink::Full,
            Sink::Pipe,
        ),
        (
            r#"(progn (message "r=%S" (condition-case e (length (princ (make-string 20000 ?a))) (error e))) (message "n"))"#,
            Sink::Full,
            Sink::Pipe,
        ),
        (
            r#"(progn (message "hi") (princ "out\n"))"#,
            Sink::Pipe,
            Sink::Full,
        ),
        (
            r#"(progn (message "hi") (princ "out\n"))"#,
            Sink::Pipe,
            Sink::Closed,
        ),
        (
            r#"(progn (message "hi") (princ "out\n") (kill-emacs 7))"#,
            Sink::Pipe,
            Sink::Full,
        ),
        (
            r#"(progn (external-debugging-output ?a) (princ "ok\n"))"#,
            Sink::Pipe,
            Sink::Full,
        ),
        (
            r#"(progn (message "hi") (kill-emacs))"#,
            Sink::Pipe,
            Sink::Full,
        ),
        (
            r#"(let ((cursor-in-echo-area t)) (message "kept") (princ "x\n"))"#,
            Sink::Full,
            Sink::Pipe,
        ),
        // Nothing failed: the streams are flushed and the status kept.
        (
            r#"(progn (princ "x") (let ((cursor-in-echo-area t)) (message "kept")) (kill-emacs 5))"#,
            Sink::Pipe,
            Sink::Pipe,
        ),
    ] {
        assert_eq!(
            run(emaxx(), form, out, err),
            run(&oracle(), form, out, err),
            "Emaxx (left) and GNU (right) differ for {form} with stdout {out:?}, stderr {err:?}"
        );
    }
    // fprintf to stderr is no different: the dumper's report of its
    // fingerprint and a startup error fail without stopping the editor.
    let dump = corpus.directory.join("full363.pdmp");
    let form = format!(
        r#"(progn (princ "before\n") (dump-emacs-portable "{}") (princ "after\n"))"#,
        dump.display()
    );
    assert_eq!(
        run(emaxx(), &form, Sink::Pipe, Sink::Full),
        run(&oracle(), &form, Sink::Pipe, Sink::Full),
        "Emaxx (left) and GNU (right) differ for a dump with stderr full"
    );
    let missing = |binary: &Path| {
        Command::new(binary)
            .args(["--batch", "--dump-file", "/nonexistent/emaxx363.pdmp"])
            .env("LC_ALL", "C")
            .stdin(std::process::Stdio::null())
            .stderr(std::process::Stdio::from(full_device()))
            .output()
            .unwrap()
            .status
            .code()
    };
    assert_eq!(missing(emaxx()), missing(&oracle()));
    // `--version', `--help' and `--fingerprint' print with stdio as well;
    // the report names the binary once init_cmdargs has set initial_argv,
    // which `--help' and `--fingerprint' exit before, and "emacs" until
    // then.
    for args in [["--version"], ["--help"], ["--fingerprint"]] {
        let report = |binary: &Path| {
            let Output { status, stderr, .. } = Command::new(binary)
                .args(args)
                .env("LC_ALL", "C")
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::from(full_device()))
                .output()
                .unwrap();
            (
                String::from_utf8_lossy(&stderr).replace(&binary.display().to_string(), "EMACS"),
                status.code(),
            )
        };
        assert_eq!(report(emaxx()), report(&oracle()), "arguments {args:?}");
    }
}

#[test]
#[cfg(target_os = "linux")]
fn an_interactive_exit_reports_a_failed_stderr() {
    // sysdep.c's close_output_streams is exit's for every session: after
    // a write of stderr has failed (here on a full device that
    // `redirect-debugging-output' put in its place) an interactive
    // `kill-emacs' with status 0 exits with EXIT_FAILURE; with stderr
    // sound the status is kill-emacs's.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "ex363.el",
        r#"(global-set-key [f5]
  (lambda () (interactive)
    (redirect-debugging-output "/dev/full")
    (external-debugging-output ?a)
    (kill-emacs 0)))
(global-set-key [f6] (lambda () (interactive) (kill-emacs 0)))
(global-set-key [f7] (lambda () (interactive) (kill-emacs 7)))"#,
    );
    let status = |binary: &Path, key: &[u8]| {
        corpus.share_eln_cache();
        let mut command = Command::new(binary);
        command
            .args(["-nw", "-Q", "-l", &probe])
            .current_dir(&corpus.directory)
            .env("HOME", &corpus.directory)
            .env("LC_ALL", "C.UTF-8")
            .env("TERM", "xterm");
        let mut session = PtySession::spawn(command, 24, 80, false);
        session.steps(&[(0.5, key)]);
        session.finish().1
    };
    for key in [&b"\x1b[15~"[..], b"\x1b[17~", b"\x1b[18~"] {
        let expected = status(&oracle(), key);
        assert!(expected.is_some(), "GNU's session did not exit");
        assert_eq!(status(emaxx(), key), expected, "key {key:?}");
    }
}

#[test]
fn a_restart_leaves_buffered_output_unwritten() {
    // emacs.c:Fkill_emacs with RESTART is shut_down_emacs and execvp:
    // nothing flushes stdio, so what the first process still buffered for
    // stdout is gone; its messages and the second process's output are
    // there.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "restart363.el",
        r#"(let ((marker (expand-file-name "restart363.marker" command-line-default-directory)))
  (if (file-exists-p marker)
      (progn (delete-file marker) (princ "second-run\n") (message "second-msg"))
    (write-region "" nil marker nil 'silent)
    (princ "first-run-pending\n")
    (message "first-msg")
    (let ((cursor-in-echo-area t)) (message "partial-err"))
    (kill-emacs nil t)))"#,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &probe]);
}

#[test]
fn printed_text_reaches_its_output_as_the_walk_goes() {
    // print.c writes while it walks: printchar hands the output a character
    // and strout a block.  A function printed to is called where the walk
    // stands, `print-unreadable-function' finds everything before its
    // object written (on stdout, where it owes a message its newline; a
    // buffer holds nothing before print_finish), an error in the middle of
    // a print leaves what was written before it, and what Lisp changes
    // meanwhile (the print variables, the object) is what the printer reads
    // next: a list's first element after its parenthesis, a quoted object
    // after the quote, a buffer's name after `#<buffer ', a label's table
    // entry after its `=', a string's intervals after its text, a hash
    // table's entries after `#s(hash-table', a symbol's name for each
    // character, the string `princ' prints for each character with the
    // sizes read at the start.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "walk-order.el",
            r##";;; -*- lexical-binding: t -*-
;; A function printed to is called where the walk stands, and
;; `print-unreadable-function' finds everything before it written.
(let* ((log nil)
       (print-unreadable-function (lambda (_o _e) (push 'unreadable log) "R")))
  (prin1 (list 1 "ab" (current-buffer) 'sym 2.5 [x "y"] (make-bool-vector 3 t))
         (lambda (c) (push c log)))
  (princ (format "%S\n" (reverse log))))
;; What is on stdout when `print-unreadable-function' runs owes the
;; message its newline.
(let ((print-unreadable-function (lambda (_o _e) (message "in the middle") nil)))
  (prin1 (list 1 (make-marker) 2))
  (terpri))
(let ((print-unreadable-function (lambda (_o _e) (message "at the start") nil)))
  (prin1 (make-marker))
  (terpri))
(let ((print-unreadable-function (lambda (_o _e) (message "princ") "str")))
  (princ (list "a" (make-marker) "b"))
  (terpri))
;; A buffer printed to holds nothing before print_finish.
(with-temp-buffer
  (let* ((seen nil)
         (print-unreadable-function
          (lambda (o _e) (push (buffer-string) seen) nil)))
    (insert "old")
    (prin1 (list 1 (current-buffer) 2 (make-marker)) (current-buffer))
    (princ (format "%S %S\n" seen (buffer-string)))))"##,
        ),
        (
            "walk-errors.el",
            r##";;; -*- lexical-binding: t -*-
;; An error in the middle of a print leaves what was written before it.
(princ (format " -> %S\n"
  (condition-case err
      (let ((print-unreadable-function (lambda (_o _e) (error "stop"))))
        (prin1 (list 'a "b" 3 (make-marker) 'never)))
    (error err))))
(princ (format " -> %S\n"
  (condition-case err
      (let ((n 0))
        (prin1 '(a b c d) (lambda (c) (setq n (1+ n)) (when (= n 4) (error "fourth")) (write-char c))))
    (error err))))
;; Into a buffer nothing is inserted: print_finish is not reached.
(with-temp-buffer
  (princ (format "%S %S\n"
    (condition-case err
        (let ((print-unreadable-function (lambda (_o _e) (error "stop"))))
          (prin1 (list 'a (make-marker)) (current-buffer)))
      (error err))
    (buffer-string))))
;; The depth limit is reached after its two hundred parentheses.
(let ((deep nil))
  (dotimes (_ 250) (setq deep (list deep)))
  (princ (format "\n -> %S\n" (condition-case err (prin1 deep) (error err)))))
;; A throw out of the function printed to.
(princ (format " -> %S\n"
  (catch 'done
    (prin1 '(1 2 3) (lambda (c) (write-char c) (when (= c ?2) (throw 'done 'thrown)))))))
(message "end")"##,
        ),
        (
            "walk-uncaught.el",
            r##"(let ((print-unreadable-function (lambda (_o _e) (error "stop"))))
  (prin1 (list 'a "b" 3 (make-marker) 'never)))"##,
        ),
        (
            "walk-variables.el",
            r##";;; -*- lexical-binding: t -*-
;; The print variables are read where the printer needs them, after what
;; it wrote before.
(defun show (form) (princ (format "%S\n" form)))
(show (let ((out nil) (print-length nil))
        (prin1 '((1 2 3 4) (1 2 3 4) (1 2 3 4))
               (lambda (c) (push c out) (when (eq c ?3) (setq print-length 2))))
        (concat (reverse out))))
(show (let ((out nil) (print-level nil))
        (prin1 '(1 (2 (3 (4))) (5 (6 (7))))
               (lambda (c) (push c out) (when (eq c ?4) (setq print-level 2))))
        (concat (reverse out))))
(show (let ((out nil) (print-quoted t))
        (prin1 '('a 'b #'c) (lambda (c) (push c out) (when (eq c ?a) (setq print-quoted nil))))
        (concat (reverse out))))
(show (let ((out nil) (print-escape-newlines nil))
        (prin1 "a\nb\nc" (lambda (c) (push c out) (when (eq c ?b) (setq print-escape-newlines t))))
        (concat (reverse out))))
(show (let ((out nil) (print-escape-control-characters nil))
        (prin1 "a\1b\2c" (lambda (c) (push c out) (when (eq c ?b) (setq print-escape-control-characters t))))
        (concat (reverse out))))
(show (let ((out nil) (print-escape-multibyte nil))
        (prin1 "a\u00e9b\u00e9c" (lambda (c) (push c out) (when (eq c ?b) (setq print-escape-multibyte t))))
        (concat (reverse out))))
(show (let ((out nil) (print-gensym nil))
        (prin1 (list (make-symbol "g") (make-symbol "h")) (lambda (c) (push c out) (when (eq c ?g) (setq print-gensym t))))
        (concat (reverse out))))
(show (let ((out nil) (print-integers-as-characters nil))
        (prin1 '(97 98 99) (lambda (c) (push c out) (when (eq c ?7) (setq print-integers-as-characters t))))
        (concat (reverse out))))
(show (let ((out nil) (float-output-format nil))
        (prin1 '(1.5 2.5) (lambda (c) (push c out) (when (eq c ?1) (setq float-output-format "%.3f"))))
        (concat (reverse out))))
(show (let ((out nil) (print-circle nil) (x (list 1)))
        (prin1 (list x x) (lambda (c) (push c out)))
        (concat (reverse out))))
(show (let* ((out nil) (print-unreadable-function nil) (m (make-marker)))
        (prin1 (list m m) (lambda (c) (push c out)
                            (when (eq c ?>) (setq print-unreadable-function (lambda (_o _e) "U")))))
        (concat (reverse out))))
;; And the objects: a vector's slots, a hash table's entries, a marker's
;; buffer, a bool vector's bits.
(show (let ((out nil) (v (vector 1 2 3)))
        (prin1 v (lambda (c) (push c out) (when (eq c ?1) (aset v 2 'z))))
        (concat (reverse out))))
(show (let ((out nil) (l (list 1 2 3)))
        (prin1 l (lambda (c) (push c out) (when (eq c ?1) (setcdr l '(x . y)))))
        (concat (reverse out))))
(show (let ((out nil) (b (make-bool-vector 16 nil)))
        (prin1 b (lambda (c) (push c out) (when (eq c ?&) (aset b 0 t) (aset b 6 t) (aset b 8 t) (aset b 14 t))))
        (concat (reverse out))))
(show (with-temp-buffer
        (let ((out nil) (m (point-marker)))
          (prin1 m (lambda (c) (push c out) (when (eq c ?<) (set-marker m nil))))
          (concat (reverse out)))))"##,
        ),
        (
            "walk-objects.el",
            r##";;; -*- lexical-binding: t -*-
;; What a function printed to changes in the object is what the walk
;; reads next.
(defun show (form) (princ (format "%S\n" form)))
(show (let ((l (list 'a 'b 'c)) (acc nil))
        (prin1 l (lambda (c) (push c acc) (when (= c ?\() (setcar l 'z))))
        (concat (nreverse acc))))
(show (let ((l (list 'quote 'b)) (acc nil))
        (prin1 l (lambda (c) (push c acc) (when (= c ?\') (setcar (cdr l) 'y))))
        (concat (nreverse acc))))
(show (let ((l (list 'function 'b)) (acc nil))
        (prin1 l (lambda (c) (push c acc) (when (= c ?\') (setcar (cdr l) 'y))))
        (concat (nreverse acc))))
(show (let ((acc nil) (b (generate-new-buffer "bufname")))
        (prin1 b (lambda (c) (push c acc) (when (= c ?<) (with-current-buffer b (rename-buffer "other")))))
        (concat (nreverse acc))))
(show (let ((print-circle t) (x (list 1)) (acc nil))
        (prin1 (list x x x) (lambda (c) (push c acc) (when (= c ?=) (clrhash print-number-table))))
        (concat (nreverse acc))))
(show (let ((s (propertize "abcd" 'k 'v)) (acc nil) (print-charset-text-property t))
        (prin1 s (lambda (c) (push c acc) (when (= c ?b) (set-text-properties 0 4 nil s))))
        (concat (nreverse acc))))
(show (let ((s (propertize "abcd" 'k 'v)) (acc nil))
        (prin1 s (lambda (c) (push c acc) (when (= c ?b) (set-text-properties 0 4 nil s))))
        (concat (nreverse acc))))
(show (let ((acc nil) (h (make-hash-table)))
        (puthash 'a 1 h) (puthash 'b 2 h)
        (prin1 h (lambda (c) (push c acc) (when (= c ?#) (puthash 'c 3 h))))
        (concat (nreverse acc))))
(show (let ((acc nil) (s (make-symbol "abcdef")))
        (prin1 s (lambda (c) (push c acc) (when (= c ?b) (aset (symbol-name s) 3 ?Z))))
        (concat (nreverse acc))))
(show (let ((s (make-symbol "abc"))) (aset (symbol-name s) 0 ?X) (prin1-to-string s)))
;; `princ' reads its string again for each character, with the sizes it
;; read at the start; `prin1' reads a copy, unless
;; `print-charset-text-property' is t.
(show (let ((s (copy-sequence "a\u00e9bcdef")) (acc nil))
        (princ s (lambda (c) (push c acc) (when (= c ?b) (aset s 1 ?x))))
        (nreverse acc)))
(show (let ((s (copy-sequence "abcdef")) (out nil))
        (prin1 s (lambda (c) (push c out) (when (eq c ?b) (aset s 4 ?X))))
        (concat (reverse out))))
(show (let ((s (copy-sequence "abcdef")) (out nil) (print-charset-text-property t))
        (prin1 s (lambda (c) (push c out) (when (eq c ?b) (aset s 4 ?X))))
        (concat (reverse out))))
(show (let ((s (copy-sequence "a\u00e9bcdef")) (out nil) (print-charset-text-property t))
        (prin1 s (lambda (c) (push c out) (when (eq c ?b) (aset s 1 ?x))))
        (reverse out)))
;; A string found in `print-number-table' is a strout of its data as it
;; is: a unibyte one's bytes on stdout, each handed to a function as the
;; C char it is.
(let ((print-circle t) (print-continuous-numbering t)
      (print-number-table (make-hash-table :test 'eq)) (y "str"))
  (puthash y (string-to-unibyte "\351") print-number-table)
  (prin1 (list y))
  (prin1 (list y) (lambda (c) (princ (format " %d" c))))
  (puthash y "multi\u00e9" print-number-table)
  (prin1 (list y))
  (prin1 (list y) (lambda (c) (princ (format " %d" c))))
  (with-temp-buffer (prin1 (list y) (current-buffer)) (princ (format " %S" (append (buffer-string) nil))))
  (terpri))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn a_print_into_a_buffer_inside_another_shares_the_print_buffer() {
    // print.c's print_buffer is one static.  A print into a buffer run from
    // inside another (by `print-unreadable-function': `prin1-to-string',
    // `format' with %S, `error-message-string', a print into a temporary
    // buffer) sets the outer text aside, and print_unwind copies it back
    // over what the inner print left but leaves `pos' and `pos_byte' where
    // that print ended, so the outer print goes on from there.  A print to
    // a function or to stdout leaves it alone, Fprinc's print_string of a
    // plain string leaves the depth of a print under way alone too, and the
    // print stack entries of an inner print left by an error are the outer
    // print's to finish.  Of a multibyte text set aside print_unwind copies
    // as many bytes as it had characters, and what the outer print then
    // holds is counted as the inner print left it.  `print-level' is
    // compared as any fixnum.
    let corpus = Corpus::new();
    let program = corpus.write(
        "nested.el",
        r##";;; -*- lexical-binding: t -*-
;; print.c's print_buffer is one static: a print into a buffer run from
;; inside another sets the outer text aside, and print_unwind copies it
;; back but leaves `pos' where the inner print ended.
(defun show (form) (princ (format "%S\n" form)))
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'zz))))
        (prin1-to-string (list 1 2 (current-buffer) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'zz) nil)))
        (prin1-to-string (list 1 2 (get-buffer-create "pb364") 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (format "%S" 'q))))
        (prin1-to-string (list 1 2 (current-buffer) 3 4 5))))
(show (let ((print-unreadable-function
             (lambda (_o _e) (with-temp-buffer (prin1 'abcdefgh (current-buffer)) "R"))))
        (prin1-to-string (list 1 2 (current-buffer) 3 4 5))))
(show (let ((print-unreadable-function
             (lambda (_o _e) (with-temp-buffer (prin1 'ab (current-buffer)) "R"))))
        (with-temp-buffer
          (prin1 (list 1 2 (current-buffer) 3 4 5) (current-buffer))
          (buffer-string))))
;; An inner print longer than the outer text so far.
(show (let ((print-unreadable-function
             (lambda (_o _e) (prin1-to-string '(a long inner list of symbols)) nil)))
        (prin1-to-string (list 1 (make-marker) 2))))
;; An inner print of nothing: `pos' is zero.
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string (intern "")) nil)))
        (prin1-to-string (list 1 2 (make-marker) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (with-temp-buffer (princ "" (current-buffer))) nil)))
        (prin1-to-string (list 1 2 (make-marker) 3))))
;; Multibyte text set aside: print_unwind copies as many bytes as it
;; had characters, and `pos' stays the inner print's, so what the outer
;; print inserts is counted a character a byte.
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'abcdef) nil)))
        (prin1-to-string (list "\u00e9\u00e9\u00e9\u00e9" (make-marker) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'abcdef) nil)))
        (format "%S" (list "\u00e9\u00e9\u00e9\u00e9" (make-marker) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'abcdefghijklmnopq) nil)))
        (prin1-to-string (list "\u00e9\u00e9\u00e9\u00e9" (make-marker) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'abc) nil)))
        (prin1-to-string (list 'x "\u20ac" (make-marker) 3))))
;; Two levels.
(show (let ((print-unreadable-function
             (lambda (_o _e)
               (let ((print-unreadable-function (lambda (_o _e) (prin1-to-string 'k) nil)))
                 (prin1-to-string (list 'x (make-marker) 'y))))))
        (prin1-to-string (list 1 2 3 4 5 (make-marker) 6))))
;; `error-message-string', `format' and `message' print into
;; print_buffer too.
(show (let ((print-unreadable-function (lambda (_o _e) (error-message-string '(wrong-type-argument x 1)) nil)))
        (prin1-to-string (list 1 2 (make-marker) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (format "%s%S" "st" "r") nil)))
        (prin1-to-string (list 1 2 (make-marker) 3))))
(show (let ((print-unreadable-function (lambda (_o _e) (format "%d%s" 12 'sym) nil)))
        (prin1-to-string (list 1 2 (make-marker) 3))))
;; A print to a function or a string printed by `princ' leaves it alone.
(show (let ((print-unreadable-function
             (lambda (_o _e) (prin1 'inner #'ignore) (princ "plain" #'ignore) "R")))
        (prin1-to-string (list 1 2 (current-buffer) 3))))
;; A print to stdout in the middle of one into a buffer.
(show (let ((print-unreadable-function (lambda (_o _e) (prin1 'to-stdout) (terpri) nil)))
        (prin1-to-string (list 1 2 (make-marker) 3))))
;; An inner print left by an error.
(show (let ((print-unreadable-function
             (lambda (_o _e)
               (condition-case nil
                   (let ((print-unreadable-function (lambda (_o _e) (error "x"))))
                     (prin1-to-string (list 'p 'q (make-marker))))
                 (error nil))
               nil)))
        (prin1-to-string (list 1 2 3 (make-marker) 4))))
;; `princ' of a plain string is print_string alone: the depth of a print
;; under way is not reset by it, as it is by any other print.
(show (let ((print-level 3)
            (print-unreadable-function (lambda (_o _e) (princ "s" #'ignore) "U")))
        (prin1-to-string (list (current-buffer) '(1 (2 (3 (4))))))))
(show (let ((print-level 3)
            (print-unreadable-function (lambda (_o _e) (prin1 "s" #'ignore) "U")))
        (prin1-to-string (list (current-buffer) '(1 (2 (3 (4))))))))
(show (let ((print-level 3)
            (print-unreadable-function (lambda (_o _e) (princ (propertize "s" 'a 'b) #'ignore) "U")))
        (prin1-to-string (list (current-buffer) '(1 (2 (3 (4))))))))
(show (let ((print-level 3) (print-continuous-numbering t)
            (print-unreadable-function (lambda (_o _e) (princ "s" #'ignore) "U")))
        (prin1-to-string (list (current-buffer) '(1 (2 (3 (4))))))))
;; `print-level' is compared as any fixnum.
(show (let ((print-level -1)) (list (prin1-to-string '(a)) (prin1-to-string [a (b)]) (prin1-to-string 5))))
(show (let ((print-level 0)) (list (prin1-to-string '(a)) (prin1-to-string [a (b)]))))
(show (let ((print-level 1.5)) (prin1-to-string '(a (b (c))))))
(show (let ((print-length -1)) (prin1-to-string '(a b c))))
(show (let ((print-length 0)) (list (prin1-to-string '(a b c)) (prin1-to-string [a b]) (prin1-to-string (make-bool-vector 20 t)))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn terpri_asks_what_printchar_last_wrote() {
    // Fterpri with ENSURE in a batch session asks whether the last
    // character printchar wrote on stdout was a newline
    // (`printchar_stdout_last'), which strout leaves alone: after a newline
    // from printchar, an object printed by strout alone (a fixnum, a float,
    // `princ' of a string, `##', a killed buffer, a frame, an obarray, a
    // truncated list's `...') leaves the line "begun", and one with a
    // character from printchar (a symbol's name, a closing parenthesis,
    // quote or `>') does not.  A function is an error, a symbol that is no
    // function is asked like stdout, and a buffer or a marker for the
    // beginning of its line.
    let corpus = Corpus::new();
    let program = corpus.write(
        "terpri.el",
        r##";;; -*- lexical-binding: t -*-
;; `terpri' with ENSURE asks for the last character printchar wrote
;; (`printchar_stdout_last'), which strout leaves alone.
(defvar n 0)
(defmacro after (&rest body)
  `(progn
     (setq n (1+ n))
     (write-char ?\n)
     ,@body
     (let ((r (terpri nil t)))
       (princ (format "<%d %S>\n" n r)))))
(after (prin1 5))
(after (prin1 -17))
(after (prin1 (expt 10 30)))
(after (prin1 2.5))
(after (prin1 1.0e+INF))
(after (princ "str"))
(after (prin1 "str"))
(after (princ "line\n"))
(after (prin1 "line\n"))
(after (princ ""))
(after (prin1 ""))
(after (prin1 'sym))
(after (princ 'sym))
(after (prin1 nil))
(after (prin1 t))
(after (prin1 :key))
(after (prin1 (intern "")))
(after (let ((print-gensym t)) (prin1 (make-symbol ""))))
(after (let ((print-gensym t)) (prin1 (make-symbol "g"))))
(after (prin1 '(a b)))
(after (prin1 '(a . b)))
(after (prin1 []))
(after (prin1 [a b]))
(after (prin1 (record 'r 1)))
(after (prin1 (make-hash-table)))
(after (prin1 (let ((h (make-hash-table :test 'equal))) (puthash 1 2 h) h)))
(after (prin1 (make-bool-vector 3 t)))
(after (prin1 (make-bool-vector 0 t)))
(after (prin1 (make-marker)))
(after (prin1 (with-temp-buffer (rename-buffer "tb") (point-marker))))
(after (prin1 (get-buffer-create "named")))
(after (princ (get-buffer-create "named")))
(after (prin1 (let ((b (generate-new-buffer "k"))) (kill-buffer b) b)))
(after (prin1 (symbol-function 'car)))
(after (prin1 (selected-window)))
(after (prin1 (selected-frame)))
(after (prin1 (frame-terminal)))
(after (prin1 (current-window-configuration)))
(after (prin1 (obarray-make)))
(after (prin1 (with-temp-buffer (rename-buffer "ob") (insert "abc") (make-overlay 1 2))))
(after (prin1 (let ((o (make-overlay 1 1))) (delete-overlay o) o)))
(after (prin1 (make-finalizer #'ignore)))
(after (prin1 (current-thread)))
(after (prin1 (make-mutex "mx")))
(after (prin1 (make-condition-variable (make-mutex "m2") "cv")))
(after (prin1 (font-spec :family "Fam")))
(after (let ((p (make-pipe-process :name "pp" :noquery t))) (prin1 p)))
(after (let ((p (make-pipe-process :name "pq" :noquery t))) (princ p)))
(after (let ((print-integers-as-characters t)) (prin1 ?a)))
(after (let ((print-integers-as-characters t)) (prin1 ?\n)))
(after (let ((print-integers-as-characters t)) (prin1 ?\()))
(after (let ((print-integers-as-characters t)) (prin1 #x80)))
(after (let ((print-length 1)) (prin1 '(a b c))))
(after (let ((print-length 1)) (prin1 [a b c])))
(after (let ((print-length 0)) (prin1 '(a b c))))
(after (let ((print-level 0)) (prin1 '(a))))
(after (let ((print-circle t) (x (list 'a))) (prin1 (list x x))))
(after (let ((print-circle t) (x (list 'a))) (setcdr x x) (prin1 x)))
(after (let ((x (list 'a))) (setcdr x x) (prin1 x)))
(after (prin1 ''a))
(after (prin1 '#'car))
(after (prin1 '`(a ,b ,@c)))
(after (prin1 (propertize "p" 'k 'v)))
(after (let ((print-escape-multibyte t)) (prin1 "\u00e9")))
(after (let ((print-escape-newlines t)) (prin1 "a\n")))
(after (prin1 (string-to-unibyte "\351")))
(after (princ (string-to-unibyte "\351")))
(after (print 'x))
(after (terpri))
(after (write-char ?\n))
(after (write-char ?z))
(after (prin1 (read-positioning-symbols "foo")))
(after (let ((print-symbols-bare t)) (prin1 (read-positioning-symbols "foo"))))
(after (prin1 (make-char-table 'tst)))
(after (prin1 (byte-compile (lambda (x) x))))
(after (let ((print-circle t) (print-continuous-numbering t)
             (print-number-table (make-hash-table :test 'eq)) (y "str"))
         (puthash y "label\n" print-number-table)
         (prin1 y)))
;; A function is an error; a buffer asks for the beginning of its line.
(princ (format "%S\n" (condition-case err (terpri #'ignore t) (error err))))
(princ (format "%S\n" (condition-case err (terpri 'no-such-function-364 t) (error err))))
(princ (format "%S\n" (condition-case err (terpri 'no-such-function-364) (error err))))
(with-temp-buffer
  (let ((standard-output (current-buffer)))
    (princ (format "%S\n" (list (terpri nil t) (progn (princ "a") (terpri nil t)) (terpri nil t)
                                (terpri) (buffer-string)))
           t)))
(with-temp-buffer
  (insert "ab\ncd")
  (let ((m (copy-marker 4)))
    (princ (format "%S\n" (list (terpri m t) (progn (set-marker m 6) (terpri m t)) (buffer-string) m (point))))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn the_standard_display_table_shows_what_goes_to_stdout() {
    // With `standard-display-table' a display table, printchar and strout
    // hand stdout each character through printchar_to_stream: the
    // characters among the elements of the character's vector in the
    // table, each an ASCII byte or its multibyte form, encoded by itself
    // with `coding-system-for-write'.  printchar notes its character
    // before the write and owes the newline after it, strout owes it after
    // its whole block, so a character whose coding system signals owes the
    // session nothing, and what was written before it stays written.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "table.el",
            r##";;; -*- lexical-binding: t -*-
;; With `standard-display-table' a display table, printchar and strout
;; hand stdout each character through printchar_to_stream: the
;; characters among the elements of its vector in the table, or itself.
(setq standard-display-table (make-display-table))
(aset standard-display-table ?a (vector ?< ?A ?>))
(aset standard-display-table ?b (vector))
(aset standard-display-table ?c (vector ?c 'not-a-char ?c -1 #x400000 ?!))
(aset standard-display-table ?d "string")
(aset standard-display-table ?e ?E)
(aset standard-display-table #xe9 (vector ?e ?'))
(aset standard-display-table ?\n (vector ?$ ?\n))
(aset standard-display-table ?\" (vector ?\' ?\'))
(princ "abcde xyz\n")
(prin1 "abcde")
(terpri)
(prin1 '(a b c d e 1 2.5 "a\u00e9"))
(terpri)
(print 'abc)
(write-char ?a)
(write-char ?\n)
(write-char #xe9)
(write-char #x3fffe9)
(terpri)
(princ (format "%S\n" (list (terpri nil t) (progn (write-char ?b) (terpri nil t)) (progn (princ "b") (terpri nil t)))))
(prin1 (symbol-function 'car))
(terpri)
(let ((print-unreadable-function (lambda (_o _e) "a\u00e9b")))
  (prin1 (list (make-marker))))
(terpri)
;; The element of an element is not looked up again; a function
;; printed to and a buffer do not look at the table.
(aset standard-display-table ?< (vector ?\[))
(princ "a<\n")
(prin1 'abc (lambda (c) (external-debugging-output c)))
(external-debugging-output ?\n)
(princ (format "%S\n" (with-temp-buffer (prin1 'abc (current-buffer)) (buffer-string))))
(message "abc")
;; With a coding system each character is encoded by itself.
(let ((coding-system-for-write 'utf-8))
  (princ "a\u00e9\u20ac\n")
  (write-char #xe9)
  (write-char #x3fffe9)
  (terpri))
(let ((coding-system-for-write 'latin-1))
  (princ "a\u00e9\u20ac\n")
  (write-char #xe9)
  (terpri))
(let ((coding-system-for-write 'utf-16))
  (princ "e\u00e9\n"))
;; A table that is no display table is none.
(setq standard-display-table (make-char-table 'other))
(aset standard-display-table ?a (vector ?Z))
(princ "abc\n")
(setq standard-display-table nil)
(princ "abc\n")"##,
        ),
        (
            "table-errors.el",
            r##";; A character whose coding system signals owes the session no newline;
;; what was written before it does.
(setq standard-display-table (make-display-table))
(message "%S" (condition-case err (let ((coding-system-for-write 'nosuch-coding-zz)) (princ "\u00e9a")) (error err)))
(message "m1")
(message "%S" (condition-case err (let ((coding-system-for-write 'nosuch-coding-zz)) (princ "a\u00e9b")) (error err)))
(message "m2")
(message "%S" (condition-case err (let ((coding-system-for-write 'nosuch-coding-zz)) (write-char #xe9)) (error err)))
(message "m3")
(message "%S" (condition-case err (let ((coding-system-for-write 'nosuch-coding-zz)) (prin1 '(a "\u00e9" b))) (error err)))
(message "m4")
(message "%S" (condition-case err (let ((coding-system-for-write 'nosuch-coding-zz)) (prin1 (intern "\u00e9"))) (error err)))
(message "m5")
(message "%S" (terpri nil t))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn a_batch_error_is_printed_onto_the_debugging_output() {
    // keyboard.c's Fcommand_error_default_function in a batch session is
    // print_error_message onto `external-debugging-output' and Fterpri:
    // the context by write_string (a C string to its first NUL, each byte
    // handed over as a C char), the message by Fprinc and each datum by
    // Fprin1, or Fprinc for a file-error, an end-of-file or a user-error,
    // a character at a time through printchar_to_stream.  A unibyte
    // string's bytes are the characters of those codes from `princ' and
    // raw bytes from `prin1'; the print variables and
    // `print-unreadable-function' are the session's (cmd_error's
    // `print-level' and `print-length' aside); `standard-display-table'
    // and the coding systems show the characters; the caller is logged.
    let corpus = Corpus::new();
    for (name, text) in [
        ("error1.el", r##"(error "plain %d" 1)"##),
        (
            "error2.el",
            r##"(signal (quote wrong-type-argument) (list "str\351" (string-to-unibyte "raw\351") (quote sym) 1.5 (list "a\nb")))"##,
        ),
        (
            "error3.el",
            r##"(signal (quote file-error) (list "Opening \351" (string-to-unibyte "u\351") "/no/such"))"##,
        ),
        (
            "error4.el",
            r##"(user-error "user %s" (string-to-unibyte "\351"))"##,
        ),
        (
            "error5.el",
            r##"(signal (quote my-undefined-error) (list 1 "two"))"##,
        ),
        (
            "error6.el",
            r##"(signal (quote error) (list (string-to-unibyte "uni\351") "multi\351" (string-to-unibyte "\351")))"##,
        ),
        (
            "error7.el",
            r##"(princ "on stdout") (error "after stdout")"##,
        ),
        (
            "error8.el",
            r##"(let ((print-escape-nonascii t) (print-escape-newlines t)) (signal (quote wrong-type-argument) (list "a\nb\351" (string-to-unibyte "\351"))))"##,
        ),
        (
            "error9.el",
            r##"(setq standard-display-table (make-display-table)) (aset standard-display-table ?e (vector ?E ?E)) (error "defeated")"##,
        ),
        (
            "error10.el",
            r##"(signal (quote end-of-file) (list "eof \351" (quote x)))"##,
        ),
        ("error11.el", r##"(signal (quote error) nil)"##),
        ("error12.el", r##"(signal (quote error) (list "" 1 2))"##),
        ("error13.el", r##"(signal (quote quit) nil)"##),
        (
            "error14.el",
            r##"(define-error (quote my-err) "My error: \351") (signal (quote my-err) (list (make-marker) (current-buffer) [1 "v"]))"##,
        ),
        (
            "error15.el",
            r##"(let ((print-unreadable-function (lambda (o e) "UNREADABLE"))) (signal (quote wrong-type-argument) (list (make-marker))))"##,
        ),
        (
            "error16.el",
            r##"(let ((print-length 2) (print-level 1)) (signal (quote wrong-type-argument) (list (list 1 2 3 4) (list (list 1)))))"##,
        ),
        (
            "error17.el",
            r##"(command-error-default-function (quote (error "msg" 1)) "\303\251 " nil)"##,
        ),
        (
            "error18.el",
            r##"(command-error-default-function (quote (error "msg" 1)) "ctx: " (quote some-caller))"##,
        ),
        (
            "error19.el",
            r##"(command-error-default-function (quote (wrong-type-argument listp 5)) (string-to-multibyte "c\351\0tail ") t)"##,
        ),
        (
            "error20.el",
            r##"(add-hook (quote kill-emacs-hook) (lambda () (princ (format "log=%S" (with-current-buffer "*Messages*" (buffer-string)))))) (command-error-default-function (quote (error "msg" 1)) "ctx: " (quote some-caller))"##,
        ),
        (
            "error21.el",
            r##"(let ((standard-output (lambda (c) (princ (string c ?.) (function external-debugging-output))))) (error "std %S" (quote out)))"##,
        ),
        (
            "error22.el",
            r##"(let ((coding-system-for-write (quote latin-1))) (error "caf\351 %s" (string 8364)))"##,
        ),
        ("error23.el", r##"(error "%s" (make-string 3 #x3fff80))"##),
        (
            "error24.el",
            r##"(signal (quote wrong-type-argument) (list (symbol-function (quote car)) (make-bool-vector 9 t) (quote (quote q)) (make-symbol "") :k))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn a_print_of_nothing_still_owes_the_batch_newline() {
    // print.c's strout sets `noninteractive_need_newline' whatever it
    // wrote, so a print of nothing to stdout through strout (`princ' of an
    // empty string, an empty label from `print-number-table', an
    // unreadable object printed as "") makes the next message begin with a
    // newline; a print that reaches neither printchar nor strout for
    // stdout (into a buffer, to a function, an unreadable object its
    // function handled) does not.
    let corpus = Corpus::new();
    let program = corpus.write(
        "nothing.el",
        r##";;; -*- lexical-binding: t -*-
;; A strout of nothing still owes the batch session its newline before
;; the next message (`noninteractive_need_newline'); a print that calls
;; neither printchar nor strout for stdout owes none.
(message "start")
(princ "")
(message "after princ of the empty string")
(prin1 (intern ""))
(message "after a symbol with no name")
(princ (intern ""))
(message "after princ of it")
(princ (make-string 0 ?x))
(message "after another empty string")
(princ "" #'ignore)
(message "after an empty string to a function")
(with-temp-buffer (princ "" (current-buffer)))
(message "after an empty string into a buffer")
(let ((print-unreadable-function (lambda (_o _e) "")))
  (prin1 (make-marker)))
(message "after an unreadable object printed as nothing")
(let ((print-unreadable-function (lambda (_o _e) t)))
  (prin1 (make-marker)))
(message "after an unreadable object not printed")
(let ((print-circle t) (print-continuous-numbering t)
      (print-number-table (make-hash-table :test 'eq)) (y "str"))
  (puthash y "" print-number-table)
  (prin1 y))
(message "after an empty label")
(princ (propertize "" 'a 'b))
(message "after an empty string with properties")
(terpri nil t)
(message "after terpri")
(terpri nil t)
(message "after a terpri that printed nothing")
(write-char ?a)
(message "after a character")
(message "and again")
(princ "x")
(message nil)
(message "after a cleared message")
(prin1-to-string 'x)
(format "%S" 'x)
(message "after prints into strings")"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_print_copies_its_text_once_the_change_hooks_have_run() {
    // print.c:print_finish is `insert_1_both (print_buffer.buffer, pos,
    // pos_byte, 0, 1, 0)' in the buffer current then, and
    // `signal_after_change (PT - print_buffer.pos, 0, print_buffer.pos)'.
    // insert_1_both copies out of print_buffer after
    // prepare_to_modify_buffer, so a print its hooks run into a buffer
    // (`format' with %S is one) writes over the waiting text and leaves
    // `pos' where it ended: the after-change hooks are told of that many
    // characters, and the text inserted is what the partial copies left.
    // A print of no characters is no insertion (a read-only buffer takes
    // it) and still the signal; no properties are inherited and no
    // compositions updated; a hook that switches buffers moves the
    // insertion; and a unibyte buffer takes a text with multibyte
    // characters as copy_text made it before the hooks ran.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "g1.el",
            r##"(let ((tb (generate-new-buffer "tb")) (l nil))
  (with-temp-buffer
    (add-hook 'before-change-functions (lambda (&rest _) (prin1 'hk tb)) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (prin1 'outer-text (current-buffer))
    (prin1 l)))"##,
        ),
        (
            "g2.el",
            r##";; Two before-change functions each run a print into print_buffer.
(let ((l nil))
  (with-temp-buffer
    (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'hk)) nil t)
    (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'xyz1)) t t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (prin1 'outer-text (current-buffer))
    (prin1 (list l (buffer-string)))))"##,
        ),
        (
            "g3.el",
            r##";; The hook's print is longer than the text being inserted.
(let ((l nil))
  (with-temp-buffer
    (add-hook 'before-change-functions (lambda (&rest _) (prin1-to-string '(a much longer piece of text))) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (prin1 'ab (current-buffer))
    (prin1 (list l (buffer-string)))))"##,
        ),
        (
            "g4.el",
            r##";; first-change-hook and a print to a buffer from it.
(let ((l nil) (tb (generate-new-buffer "tb")))
  (with-temp-buffer
    (add-hook 'first-change-hook (lambda () (princ "first" tb)) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (princ "some text" (current-buffer))
    (princ "more" (current-buffer))
    (prin1 (list l (buffer-string) (with-current-buffer tb (buffer-string))))))"##,
        ),
        (
            "g5.el",
            r##";; The after-change function prints: the insertion is done by then.
(let ((l nil))
  (with-temp-buffer
    (add-hook 'after-change-functions (lambda (&rest a) (push (list a (format "%S" a)) l)) nil t)
    (prin1 '(outer text) (current-buffer))
    (terpri (current-buffer))
    (prin1 (list l (buffer-string)))))"##,
        ),
        (
            "g6.el",
            r##";; A marker stream, hooks that print, point before and after the marker.
(let ((l nil))
  (with-temp-buffer
    (insert "0123456789")
    (let ((m (copy-marker 4)))
      (goto-char 8)
      (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'q)) nil t)
      (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
      (prin1 'abc m)
      (prin1 (list l (buffer-string) (point) m))
      (goto-char 2)
      (princ "XY" m)
      (prin1 (list l (buffer-string) (point) m)))))"##,
        ),
        (
            "g7.el",
            r##";; Text properties' modification hooks and overlays' insertion hooks run a print.
(let ((l nil))
  (with-temp-buffer
    (insert "0123456789")
    (let ((o (make-overlay 3 7)))
      (overlay-put o 'insert-in-front-hooks (list (lambda (&rest a) (push (cons 'front (cdr a)) l) (format "%S" a))))
      (overlay-put o 'modification-hooks (list (lambda (&rest a) (push (cons 'mod (cdr a)) l) (format "%S" 'zz))))
      (goto-char 5)
      (prin1 'inside (current-buffer))
      (goto-char 3)
      (prin1 'front (current-buffer))
      (prin1 (list (reverse l) (buffer-string))))))"##,
        ),
        (
            "g8.el",
            r##";; A read-only destination: the error comes from print_finish, after the walk.
(let ((n 0))
  (with-temp-buffer
    (setq buffer-read-only t)
    (let ((print-unreadable-function (lambda (_o _e) (setq n (1+ n)) nil)))
      (prin1 (list (condition-case e (prin1 (list 1 (make-marker)) (current-buffer)) (error e)) n (buffer-string)
                   (condition-case e (princ "" (current-buffer)) (error e))
                   (prin1-to-string '(still works)))))))"##,
        ),
        (
            "g9.el",
            r##";; A hook that kills or switches the buffer while the text waits.
(let ((ob (generate-new-buffer "ob")) (l nil))
  (with-temp-buffer
    (add-hook 'before-change-functions (lambda (&rest _) (set-buffer ob)) nil t)
    (prin1 'moved (current-buffer))
    (prin1 (list (buffer-name) (buffer-string) (with-current-buffer ob (buffer-string))))))"##,
        ),
        (
            "g10.el",
            r##";; Multibyte text waiting while a hook prints.
(let ((l nil))
  (with-temp-buffer
    (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'h)) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (princ "aébc" (current-buffer))
    (prin1 (list l (append (buffer-string) nil)))))"##,
        ),
        (
            "g11.el",
            r##";; Compositions at the border of what a print inserts are left alone.
(with-temp-buffer
  (insert "abcdef")
  (compose-region 2 5)
  (goto-char 3)
  (prin1 'x (current-buffer))
  (prin1 (list (buffer-string) (find-composition 2 nil nil t) (get-text-property 2 'composition)))
  (goto-char 3)
  (insert "y")
  (prin1 (list (buffer-string) (find-composition 2 nil nil t))))"##,
        ),
        (
            "g-unibyte.el",
            r##";; A unibyte buffer takes a text with multibyte characters as copy_text
;; made it before insert_1_both ran the hooks; `pos' is the hook's
;; print's all the same.
(let ((l nil))
  (with-temp-buffer
    (set-buffer-multibyte nil)
    (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'hijkl)) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (princ "\u00e9\u00e9" (current-buffer))
    (prin1 (list l (append (buffer-string) nil)))))
(let ((l nil))
  (with-temp-buffer
    (set-buffer-multibyte nil)
    (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'hijklmnop)) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (princ "ab\u00e9\u00e9\u00e9" (current-buffer))
    (prin1 (list l (append (buffer-string) nil)))))
(let ((l nil))
  (with-temp-buffer
    (set-buffer-multibyte nil)
    (add-hook 'before-change-functions (lambda (&rest _) (format "%S" 'h)) nil t)
    (add-hook 'after-change-functions (lambda (&rest a) (push a l)) nil t)
    (princ "abc" (current-buffer))
    (princ (string-to-unibyte "x\351y") (current-buffer))
    (prin1 (string-to-unibyte "x\351y") (current-buffer))
    (prin1 (list "\u00e9" 'abc) (current-buffer))
    (prin1 (list l (append (buffer-string) nil)))))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn a_code_that_is_no_character_is_written_as_char_string_stores_it() {
    // Fwrite_char and Fexternal_debugging_output check for a fixnum and no
    // more; printchar and printchar_to_stream take it as an unsigned int.
    // A function is called with that number.  Any other output stores
    // CHAR_STRING's bytes: char_string resolves a modifier bit and drops
    // what is left of them, and signals for a code still past MAX_CHAR; a
    // negative int is its low byte alone in printchar and the two-byte
    // form's arithmetic in printchar_to_stream.  With
    // `standard-display-table' each goes through printchar_to_stream, and a
    // character whose coding system signals owes the session no newline.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "codes1.el",
            r##"(dolist (n (list -1 -2 -129 -1000 -65536 #x400000 #x3fffff #x3fff80 #x8000041 #x4000041
                 #x10000041 #x20000061 #x2000040 #x100000041 (1+ (ash 1 32)) (- (ash 1 31))
                 #x7fffffff #xffffffff most-negative-fixnum))
  (condition-case e (write-char n) (error (princ (format "E%S" e))))
  (princ "|")
  (condition-case e (write-char n 'external-debugging-output) (error (princ (format "E%S" e))))
  (external-debugging-output ?|)
  (condition-case e (write-char n (lambda (c) (princ (format "%S" c)))) (error (princ (format "E%S" e))))
  (princ "|")
  (condition-case e (external-debugging-output n) (error (princ (format "E%S" e))))
  (external-debugging-output ?\n)
  ;; In a buffer a negative code whose low byte is no ASCII character is
  ;; a byte that is no character, and what is read back is past it.
  (unless (and (>= (logand n #xffffffff) #x80000000) (>= (logand n #xff) #x80))
    (with-temp-buffer
      (condition-case e (write-char n (current-buffer)) (error (princ (format "E%S" e))))
      (princ (format "%S" (append (buffer-string) nil)))))
  (terpri))"##,
        ),
        (
            "codes2.el",
            r##"(setq standard-display-table (make-display-table))
(aset standard-display-table ?| (vector ?! ?|))
(dolist (n (list -1 -2 -129 -1000 -65536 #x400000 #x3fffff #x3fff80 #x8000041 #x4000041
                 #x10000041 #x20000061 #x2000040 #x100000041 (1+ (ash 1 32)) (- (ash 1 31))
                 #x7fffffff #xffffffff most-negative-fixnum))
  (condition-case e (write-char n) (error (princ (format "E%S" e))))
  (princ "|")
  (condition-case e (write-char n 'external-debugging-output) (error (princ (format "E%S" e))))
  (external-debugging-output ?|)
  (condition-case e (write-char n (lambda (c) (princ (format "%S" c)))) (error (princ (format "E%S" e))))
  (princ "|")
  (condition-case e (external-debugging-output n) (error (princ (format "E%S" e))))
  (external-debugging-output ?\n)
  ;; In a buffer a negative code whose low byte is no ASCII character is
  ;; a byte that is no character, and what is read back is past it.
  (unless (and (>= (logand n #xffffffff) #x80000000) (>= (logand n #xff) #x80))
    (with-temp-buffer
      (condition-case e (write-char n (current-buffer)) (error (princ (format "E%S" e))))
      (princ (format "%S" (append (buffer-string) nil)))))
  (terpri))"##,
        ),
        (
            "n1.el",
            r##"(setq standard-display-table (make-display-table))
(condition-case nil (let ((coding-system-for-write 'nosuch-coding-zz)) (princ "aé")) (error nil))
(message "m")"##,
        ),
        ("p1.el", r##"(write-char -1 'external-debugging-output)"##),
        ("p2.el", r##"(external-debugging-output #x400000)"##),
        ("w1.el", r##"(write-char -1)"##),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn a_print_ends_in_the_buffer_it_began_in() {
    // print_prepare's record_unwind_current_buffer: the buffer current
    // when a print began is current when it ends, whatever a function
    // printed to or `print-unreadable-function' selected (which
    // print_vectorlike_unreadable undoes itself when the callback buffer
    // lives).  print_finish works in the buffer current by then: the
    // insertion and the marker printed to go where the hooks, or a
    // destination killed during the walk, left the print; a marker outside
    // its buffer's accessible part is the error's datum; a print of
    // nothing still signals the change; the print stack keeps the entries
    // of a print left by a throw or an error for the print it was run
    // from; and `princ' reads a string the function printed to changes at
    // the sizes it had.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "a1.el",
            r##"(with-temp-buffer
  (let ((b (get-buffer-create "other")))
    (prin1 'x (lambda (c) (set-buffer b)))
    (princ (buffer-name))))"##,
        ),
        (
            "a2.el",
            r##"(with-temp-buffer
  (let* ((b (get-buffer-create "other"))
         (print-unreadable-function (lambda (o e) (set-buffer b) nil)))
    (prin1 (list 'a (make-marker)) (current-buffer))
    (princ (format "%S %S" (buffer-string) (with-current-buffer b (buffer-string))))))"##,
        ),
        (
            "a3.el",
            r##"(with-temp-buffer
  (let* ((b (get-buffer-create "other"))
         (print-unreadable-function (lambda (o e) (set-buffer b) nil)))
    (prin1 (make-marker))
    (princ (buffer-name))))"##,
        ),
        (
            "m1.el",
            r##"(let ((ob (get-buffer-create "other")))
  (with-temp-buffer
    (rename-buffer "home")
    (let ((m (point-marker)))
      (add-hook 'after-change-functions (lambda (&rest _) (set-buffer ob)) nil t)
      (prin1 'q m)
      (prin1 (list m (with-current-buffer "home" (buffer-string)))))))"##,
        ),
        (
            "m2.el",
            r##"(with-temp-buffer
  (let* ((cur (current-buffer)) (dest (generate-new-buffer "dst"))
         (m (with-current-buffer dest (insert "abc") (copy-marker 2)))
         (print-unreadable-function (lambda (o e) (kill-buffer dest) nil)))
    (prin1 (list 'aa (make-marker)) m)
    (prin1 (list m (buffer-string)))))"##,
        ),
        (
            "e1.el",
            r##"(with-temp-buffer
  (insert "hello world")
  (let ((m (copy-marker 8)))
    (narrow-to-region 1 4)
    (condition-case e (prin1 'x m) (error (prin1 e)))))"##,
        ),
        (
            "d1.el",
            r##"(with-temp-buffer
  (insert "abcdef") (goto-char 4)
  (let ((log nil))
    (add-hook 'after-change-functions (lambda (b e l) (push (list b e l) log)) nil t)
    (princ "" (current-buffer))
    (terpri (point-min-marker) t)
    (prin1 log)))"##,
        ),
        (
            "f1.el",
            r##"(let ((acc nil))
  (prin1 '(a b c)
         (lambda (c) (push c acc)
           (when (= c ?b)
             (catch 'k (prin1 '(x y z) (lambda (d) (when (= d ?y) (throw 'k nil))))))))
  (princ (concat (nreverse acc))))"##,
        ),
        (
            "f2.el",
            r##"(let ((print-unreadable-function
       (lambda (o e)
         (condition-case nil
             (let ((print-unreadable-function (lambda (o e) (error "x"))))
               (prin1-to-string (list 1 (make-marker) 2)))
           (error nil))
         nil)))
  (princ (prin1-to-string (list 'a (make-marker) 'c))))"##,
        ),
        (
            "t3.el",
            r##";; A string the function printed to makes shorter or longer.
(let ((s (copy-sequence "aébcdef")) (acc nil))
  (princ s (lambda (c) (push c acc) (when (= c ?b) (aset s 1 ?x))))
  (prin1 (nreverse acc)))
(let ((s (copy-sequence "aébcdef")) (acc nil))
  (princ s (lambda (c) (push c acc) (when (= c ?a) (aset s 1 ?x))))
  (prin1 (nreverse acc)))
(let ((s (copy-sequence "axbcdéf")) (acc nil))
  (princ s (lambda (c) (push c acc) (when (= c ?b) (aset s 1 ?é))))
  (prin1 (nreverse acc)))
(let ((s (copy-sequence "abcdef")) (acc nil))
  (princ s (lambda (c) (push c acc) (when (= c ?b) (aset s 4 ?é))))
  (prin1 (nreverse acc)))
(let ((s (copy-sequence "abcdéf")) (acc nil))
  (princ s (lambda (c) (push c acc) (when (= c ?b) (aset s 4 ?e))))
  (prin1 (nreverse acc)))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[cfg(unix)]
#[test]
fn printing_to_t_fills_the_echo_area_and_the_message_log() {
    // In an interactive session a print to t is print_prepare's
    // setup_echo_area_for_printing (a message that held the echo area
    // since the last print ends the log's open line and the echo area
    // starts empty) and then, for each printchar and strout, the text in
    // the echo area and in the message log, its line left open.
    // Fterpri with ENSURE asks for the beginning of a line in the echo
    // area's text, `current-message' is nil while that text is empty,
    // and print_error_message onto t (Fcommand_error_default_function)
    // writes the context as the C string it is and logs a caller that
    // is a symbol, t among them.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "echo364.el",
        r##";; -*- lexical-binding: t -*-
(defvar dump-log nil)
(defun note (tag &rest extra) (push (list tag extra (current-message) (with-current-buffer (messages-buffer) (buffer-substring (max 1 (- (point-max) 120)) (point-max)))) dump-log))
(defun finish ()
  (with-temp-buffer
    (dolist (e (reverse dump-log)) (insert (format "%S\n" e)))
    (write-region (point-min) (point-max) (expand-file-name "echo364.out" command-line-default-directory) nil 'silent))
  (kill-emacs 0))
(condition-case err
    (progn
      (message "start")
      (with-temp-buffer (insert "abc") (princ "x") (note 'te-1 (terpri nil t) (terpri nil t)))
      (message "m") (with-temp-buffer (insert "abc") (note 'te-2 (terpri nil t) (terpri nil t)))
      (message "m") (with-temp-buffer (princ "x\n") (note 'te-3 (terpri nil t) (terpri nil t)))
      (message "m") (with-temp-buffer (insert "abc\n") (princ "x") (note 'te-4 (terpri nil t)))
      (message "m") (with-temp-buffer (note 'te-5 (terpri nil t)))
      (message "m") (with-temp-buffer (princ "a") (princ "") (note 'te-6 (terpri nil t)))
      (message "m") (with-temp-buffer (princ "a") (let ((standard-output (current-buffer))) (note 'te-7 (terpri nil t) (terpri nil t) (buffer-string))))
      (message "m") (with-temp-buffer (set-buffer-multibyte nil) (princ "\351") (prin1 "\351\u00e9") (write-char 233) (note 'unibyte-cur))
      (message "m") (let ((print-unreadable-function (lambda (o e) (buffer-name)))) (with-temp-buffer (rename-buffer "cbuf") (prin1 (make-marker)) (note 'cb-buffer)))
      (message "m") (prin1 (list (current-buffer) (buffer-name))) (note 'curbuf-print)
      (message "m") (command-error-default-function '(error "msg" 1) "ctx " t) (note 'cedf-t)
      (message "m") (command-error-default-function '(error "msg" 1) "ctx " nil) (note 'cedf-nil)
      (message "m") (command-error-default-function '(error "msg" 1) "ctx " 'caller) (note 'cedf-sym)
      (message "m") (command-error-default-function '(error "msg" 1) "ctx " "str") (note 'cedf-str)
      (message "m") (command-error-default-function '(error "msg" 1) "ctx " :kw) (note 'cedf-kw)
      (message "m") (command-error-default-function '(error "msg" 1) "\u00e9: " (intern "\u00e9")) (note 'cedf-mb)
      (message "m") (command-error-default-function '(quit) "" 'x) (note 'cedf-quit)
      (message "m") (command-error-default-function '(minibuffer-quit) "" 'minibuffer-quit) (note 'cedf-mbq)
      (message "m") (command-error-default-function '(user-error "u" 1 "two") "" nil) (note 'cedf-user)
      (message "m") (command-error-default-function '(file-error "Opening" "no such" "/x") "" 'f) (note 'cedf-file)
      (message "m") (command-error-default-function '(my-undefined 1 "two") "" 'f) (note 'cedf-undef)
      (message "m") (command-error-default-function '(error "") "" 'f) (note 'cedf-empty)
      (message "m") (command-error-default-function '(error "") "" nil) (note 'cedf-empty-nil)
      (message "m") (let ((print-unreadable-function (lambda (o e) (message "inner") nil))) (command-error-default-function (list 'wrong-type-argument 'x (make-marker)) "" 'f)) (note 'cedf-unread)
      (message "m") (let ((standard-output (current-buffer))) (with-temp-buffer (command-error-default-function '(error "to-echo-not-buffer") "" nil) (note 'cedf-stdout (buffer-string))))
      )
  (error (push (list 'ERR err) dump-log)))
(finish)"##,
    );
    let expected = corpus.run_tty(&oracle(), &probe, "echo364.out", "C.UTF-8", &[]);
    let actual = corpus.run_tty(emaxx(), &probe, "echo364.out", "C.UTF-8", &[]);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn stdout_is_written_a_character_and_a_block_at_a_time() {
    // print.c's printchar is `fwrite (str, 1, len, stdout)' and strout
    // one fwrite of its block, so stdio decides what reaches the
    // descriptor when: characters fill the stream's buffer and leave it
    // a buffer at a time, where a block that does not fit fills the
    // buffer and sends its whole blocks in one write.  Each editor is
    // given a datagram socket for stdout, which keeps every write apart,
    // and the sizes of the writes are compared one by one; what a print
    // wrote before `print-unreadable-function' ran is there for its
    // `flush-standard-output'.
    use std::os::unix::net::UnixDatagram;
    let corpus = Corpus::new();
    let writes = |binary: &Path, form: &str| {
        let (ours, theirs) = UnixDatagram::pair().expect("a datagram socket pair");
        let mut child = Command::new(binary)
            .args(["--batch", "-Q", "--eval", form])
            .current_dir(&corpus.directory)
            .env("HOME", &corpus.directory)
            .env("LC_ALL", "C")
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::from(std::os::fd::OwnedFd::from(
                theirs,
            )))
            .stderr(std::process::Stdio::null())
            .spawn()
            .expect("the editor starts");
        ours.set_nonblocking(true)
            .expect("a nonblocking datagram socket");
        let mut sizes = Vec::new();
        let mut datagram = vec![0u8; 1 << 20];
        // The writes are taken as they come, so the editor never waits
        // on a full socket; those left when it has exited are the last.
        let status = loop {
            let exited = child.try_wait().expect("the editor's status");
            while let Ok(size) = ours.recv(&mut datagram) {
                sizes.push(size);
            }
            match exited {
                Some(status) => break status.code(),
                None => std::thread::sleep(std::time::Duration::from_millis(2)),
            }
        };
        (sizes, status)
    };
    for form in [
        r##"(prin1 (make-string 20000 ?x))"##,
        r##"(princ (make-string 20000 ?x))"##,
        r##"(print (make-string 20000 ?x))"##,
        r##"(progn (princ "ab") (princ (make-string 20000 ?x)) (prin1 (quote sym)))"##,
        r##"(dotimes (i 3000) (prin1 (list i "str" (quote sym) 1.5)) (terpri))"##,
        r##"(let ((print-unreadable-function (lambda (o e) (flush-standard-output) nil))) (prin1 (list (make-string 5000 ?a) (make-marker) (make-string 5000 ?b))))"##,
        r##"(progn (prin1 (make-string 5000 233)) (princ (make-string 5000 233)) (prin1 (make-vector 3000 (quote abc))))"##,
        r##"(progn (princ (make-string 4000 ?a)) (princ (make-string 4000 ?b)) (princ (make-string 4000 ?c)) (write-char ?d) (princ (make-string 9000 ?e)))"##,
        r##"(progn (write-char ?a) (flush-standard-output) (princ "bcd") (flush-standard-output) (prin1 1234567) (terpri) (flush-standard-output))"##,
        r##"(let ((standard-display-table (make-display-table))) (prin1 (make-string 10000 ?x)) (princ (make-string 10000 ?y)))"##,
        r##"(progn (prin1 (make-string 6000 ?x)) (error "in the middle"))"##,
    ] {
        let expected = writes(&oracle(), form);
        assert!(
            !expected.0.is_empty(),
            "GNU wrote nothing to its stdout for {form}"
        );
        assert_eq!(
            writes(emaxx(), form),
            expected,
            "Emaxx (left) and GNU (right) differ for {form}"
        );
    }
}

#[test]
fn the_printer_reads_its_variables_as_c_reads_them() {
    // print.c reads Vstandard_output and its DEFVARs as C variables: the
    // dynamic values.  An entry of one of those names in a lexical
    // environment (the alist `eval' is given) is what a reference
    // evaluates to and nothing the printer sees: the output still goes to
    // stdout, and the limits and formats are the variables' own.
    let corpus = Corpus::new();
    let program = corpus.write(
        "lexenv.el",
        r##";;; -*- lexical-binding: t -*-
(eval '(princ "x1\n") '((standard-output . ignore)))
(eval '(progn (princ standard-output) (terpri)) '((standard-output . ignore)))
(eval '(print 'x2) '((standard-output . ignore)))
(eval '(progn (terpri) (write-char ?w) (prin1 "s") (princ (prin1-to-string 'q)))
      '((standard-output . ignore)))
(eval '(princ (list print-length print-circle (prin1-to-string '(1 2 3))))
      '((print-length . 1) (print-circle . t)))
(eval '(princ (format "%S" '(1 2 3))) '((print-length . 1)))
(eval '(princ (error-message-string '(error "a" (1 2 3))))
      '((print-length . 1) (standard-output . ignore)))
(eval '(message "%S" (list 1 2 3 float-output-format (prin1-to-string 1.5)))
      '((float-output-format . "%.3f")))
(terpri)
(let ((acc nil))
  (eval '(progn (princ "to stdout") (terpri)) (list (cons 'standard-output (lambda (c) (push c acc)))))
  (princ (list 'collected acc))
  (terpri))
(let ((standard-output (lambda (_c) nil)))
  (eval '(progn (princ "dropped") (princ standard-output)) '((standard-output . t))))
(princ (condition-case err
           (eval '(with-output-to-string (princ "kept") (princ standard-output))
                 '((standard-output . t)))
         (error (list 'signaled err))))
(terpri)
(eval '(princ (list noninteractive)) '((noninteractive . nil)))
(terpri)"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn prin1_conses_the_copy_print_prune_string_charset_makes() {
    // print.c's Lisp_String case prints `print_prune_string_charset
    // (obj)' unless `print-charset-text-property' is t: Fcopy_sequence of
    // the string, for a function, a buffer, a string or stdout alike.
    // `memory-use-counts' shows the string and its characters consed, and
    // none for `princ', a symbol, the empty string or the variable at t.
    let corpus = Corpus::new();
    let program = corpus.write(
        "consed.el",
        r##";;; -*- lexical-binding: t -*-
;; print_prune_string_charset copies each string `prin1' prints unless
;; `print-charset-text-property' is t: a string and its characters
;; consed, whatever the print goes to.
(defun consed (thunk)
  (let ((before (memory-use-counts)) after)
    (dotimes (_ 100) (funcall thunk))
    (setq after (memory-use-counts))
    (list (- (nth 4 after) (nth 4 before)) (- (nth 6 after) (nth 6 before)))))
(prin1-to-string "warm")
(princ (list
        'function (consed (lambda () (prin1 "beta" #'ignore)))
        'princ (consed (lambda () (princ "beta" #'ignore)))
        'buffer (with-temp-buffer (consed (lambda () (prin1 "beta" (current-buffer)))))
        'string (consed (lambda () (prin1-to-string "beta")))
        'format (consed (lambda () (format "%S" "beta")))
        'list (consed (lambda () (prin1-to-string '("ab" sym "cde" 1.5))))
        'kept (let ((print-charset-text-property t)) (consed (lambda () (prin1 "beta" #'ignore))))
        'properties (let ((s (propertize "beta" 'face 'bold))) (consed (lambda () (prin1 s #'ignore))))
        'multibyte (consed (lambda () (prin1 "é€" #'ignore)))
        'empty (consed (lambda () (prin1 "" #'ignore)))
        'symbol (consed (lambda () (prin1 'beta #'ignore)))))
(terpri)
(princ (list 'stdout (consed (lambda () (prin1 "b")))))
(terpri)"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn what_lisp_changes_during_a_print_is_read_where_print_c_reads_it() {
    // print.c reads what it prints when it gets there.  The string a
    // `prin1' goes on with is print_prune_string_charset's copy, made
    // before `#(' is written; a marker's and an overlay's buffer are read
    // again for the name once the positions are written, a window's
    // buffer after " on ", a frame's name before `#<frame ', a font
    // spec's slots each at its turn; print_error_message reads a datum
    // once its separator is written and the tail once the datum is
    // printed; a label whose negation is no fixnum wraps as make_fixnum
    // does; and signal_error makes a proper list the error's data.
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "copy.el",
            r##";; print.c:2349 copies the string (print_prune_string_charset) before it writes "#(" (2352):
;; what the function printed to does to the string from then on is not printed.
(let* ((s (propertize (copy-sequence "abcd") 'face 'bold)) (acc nil))
  (prin1 s (lambda (c) (push c acc) (when (= c ?#) (aset s 0 ?Z))))
  (princ (concat (nreverse acc))) (terpri))
(let* ((s (propertize (copy-sequence "abcd") 'face 'bold)) (acc nil))
  (prin1 s (lambda (c) (push c acc) (when (= c ?\() (aset s 1 ?Y))))
  (princ (concat (nreverse acc))) (terpri))"##,
        ),
        (
            "unreadable.el",
            r##";;; -*- lexical-binding: t -*-
(defmacro try (&rest body) `(condition-case err (progn ,@body) (error (princ (format "[err %S]" err)))))
;; ACT runs when the text printed so far ends with SUFFIX
(defmacro collect-at (obj suffix &rest act)
  `(let ((acc nil) (done nil))
     (try (prin1 ,obj (lambda (c) (push c acc)
                        (when (and (not done) (string-suffix-p ,suffix (concat (reverse acc)))) (setq done t) ,@act))))
     (princ (concat (nreverse acc))) (terpri)))
(defvar b1 (generate-new-buffer "first"))
(defvar b2 (generate-new-buffer "second"))
(with-current-buffer b1 (insert "0123456789"))
(with-current-buffer b2 (insert "abcdefghij"))
;; a marker's buffer is read again for its name
(let ((m (with-current-buffer b1 (copy-marker 3))))
  (collect-at m "at 3" (set-marker m 5 b2))
  (set-marker m 3 b1)
  (collect-at m "at 3 in" (set-marker m 5 b2))
  (set-marker m 3 b1)
  (collect-at m "#<marker" (set-marker m 5 b2))
  (set-marker m 3 b1)
  (collect-at m "in " (with-current-buffer b1 (rename-buffer "renamed-first")))
  (with-current-buffer b1 (rename-buffer "first")))
;; an overlay's buffer too
(let ((o (with-current-buffer b1 (make-overlay 2 4))))
  (collect-at o "from 2" (move-overlay o 6 7 b2))
  (move-overlay o 2 4 b1)
  (collect-at o "to 4 in" (move-overlay o 6 7 b2))
  (move-overlay o 2 4 b1)
  (collect-at o "#<overlay" (move-overlay o 6 7 b2))
  (move-overlay o 2 4 b1)
  (collect-at o "in " (with-current-buffer b1 (rename-buffer "renamed-first")))
  (with-current-buffer b1 (rename-buffer "first")))
;; a window's buffer and its name are read after " on "
(set-window-buffer (selected-window) b1)
(collect-at (selected-window) " o" (with-current-buffer b1 (rename-buffer "renamed-first")))
(with-current-buffer b1 (rename-buffer "first"))
(collect-at (selected-window) " on" (set-window-buffer (selected-window) b2))
(set-window-buffer (selected-window) b1)
(collect-at (selected-window) "#<window" (set-window-buffer (selected-window) b2))
(set-window-buffer (selected-window) b1)
(collect-at (selected-window) "#<window 1" (set-window-buffer (selected-window) b2))
(set-window-buffer (selected-window) b1)
;; a process's name
(let ((p (make-pipe-process :name "pipe-one" :noquery t)))
  (collect-at p "#<proc" (ignore))
  (collect-at (list p) "(" (delete-process p))
  (collect-at p "#" (ignore)))
;; a frame's name is read before "#<frame "
(let ((acc nil) (done nil) (f (selected-frame)))
  (try (prin1 f (lambda (c) (push c acc) (when (and (not done) (= c ?#)) (setq done t) (try (modify-frame-parameters f '((name . "newname")))))))
       (princ (replace-regexp-in-string "0x[0-9a-f]+" "PTR" (concat (nreverse acc)))) (terpri))
  (princ (replace-regexp-in-string "0x[0-9a-f]+" "PTR" (prin1-to-string f))) (terpri))"##,
        ),
        (
            "car.el",
            r##";; the datum is read after its separator has been written (to a function here:
;; Fcommand_error_default_function prints onto `external-debugging-output')
(defvar acc nil)
(defvar data (list 'foo 1 2 3))
(defun external-debugging-output (c) (push c acc) (when (and (= c ?,) (eq (nth 2 data) 2)) (setcar (cddr data) 'changed)))
(add-hook 'kill-emacs-hook (lambda () (princ (concat (reverse acc)))))
(command-error-default-function data "" nil)"##,
        ),
        (
            "tail.el",
            r##";; print_error_message (print.c:1108-1119): FOR_EACH_TAIL reads XCDR (tail) after the datum
;; is printed, and XCAR (tail) after the separator is written.
(let* ((data (list 'foo 1 (make-marker) 2 3))
       (print-unreadable-function (lambda (_o _e) (setcdr (cddr data) (list 'replaced)) nil)))
  (princ (error-message-string data)) (terpri))"##,
        ),
        (
            "font.el",
            r##";; print.c:1913 reads each slot of a font spec when the walk reaches it.
(let ((spec (font-spec :family "Foo" :size 12.5 :weight 'bold)) (acc nil) (done nil))
  (prin1 spec (lambda (c) (push c acc)
                (unless done (setq done t) (font-put spec :size 99.5) (font-put spec :family "Bar") (font-put spec :weight 'light))))
  (princ (concat (nreverse acc))) (terpri))"##,
        ),
        (
            "label.el",
            r##";; print.c:2274: make_fixnum (- n) of the most negative fixnum is that fixnum again.
(let ((x (list 'x)) (print-circle t) (print-continuous-numbering t) (print-number-table (make-hash-table :test 'eq)))
  (puthash x most-negative-fixnum print-number-table)
  (prin1 (list x x)) (terpri))"##,
        ),
        (
            "list.el",
            r##";; eval.c:2001 signal_error: a proper list ARG is the error's data itself.
(princ (condition-case err (terpri '(lambda (c)) t) (error err))) (terpri)"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn a_print_keeps_what_it_reads_alive_and_no_longer() {
    // The copy of a string a `prin1' reads and its intervals' plists
    // live while the print runs, whatever Lisp it runs does to the string
    // and however much it collects; and what a print left by a throw was
    // printing is garbage once no print is running (print.c's stack is
    // no root of its collector).
    let corpus = Corpus::new();
    for (name, text) in [
        (
            "plists.el",
            r##";; the function printed to drops the string's properties and collects garbage
;; while the string is printed: GNU prints the copy print_prune_string_charset made
(defvar junk nil)
(defun churn () (garbage-collect) (setq junk nil) (dotimes (i 300000) (setq junk (cons (list i 'junk "junk") junk))) (garbage-collect))
(defun mk () (mapconcat (lambda (i) (propertize (string (+ ?a i)) 'face (list 'x i (list 'y 1.5 i) (format "str%d" i)))) (number-sequence 0 7) ""))
(let* ((s (mk)) (acc nil) (done nil))
  (prin1 s (lambda (c) (push c acc)
             (when (and (= c ?\") (not done)) (setq done t) (set-text-properties 0 8 nil s) (churn))))
  (princ (concat (nreverse acc))) (terpri))
(let* ((s (mk)) (acc nil) (done nil))
  (prin1 s (lambda (c) (push c acc)
             (when (and (= c ?x) (not done)) (setq done t) (set-text-properties 0 8 nil s) (churn))))
  (princ (concat (nreverse acc))) (terpri))"##,
        ),
        (
            "unreadable.el",
            r##";; same through print-unreadable-function on stdout, a buffer and prin1-to-string
(defvar junk nil)
(defun churn () (garbage-collect) (setq junk nil) (dotimes (i 300000) (setq junk (cons (list i 'junk "junk") junk))) (garbage-collect))
(defun mk () (mapconcat (lambda (i) (propertize (string (+ ?a i)) 'face (list 'x i (if (= i 1) (make-marker) 0) (format "str%d" i)))) (number-sequence 0 7) ""))
(let* ((s (mk)) (done nil)
       (print-unreadable-function (lambda (_o _e) (unless done (setq done t) (set-text-properties 0 8 nil s) (churn)) nil)))
  (prin1 s) (terpri))
(let* ((s (mk)) (done nil)
       (print-unreadable-function (lambda (_o _e) (unless done (setq done t) (set-text-properties 0 8 nil s) (churn)) nil)))
  (princ (prin1-to-string s)) (terpri))
(let* ((s (mk)) (done nil)
       (print-unreadable-function (lambda (_o _e) (unless done (setq done t) (set-text-properties 0 8 nil s) (churn)) nil)))
  (princ (format "%S" s)) (terpri))
(let* ((s (mk)) (done nil)
       (print-unreadable-function (lambda (_o _e) (unless done (setq done t) (set-text-properties 0 8 nil s) (churn)) nil)))
  (with-temp-buffer (prin1 s (current-buffer)) (princ (buffer-string))) (terpri))"##,
        ),
        (
            "left.el",
            r##";;; -*- lexical-binding: t -*-
;; every print left by a throw leaves its stack entries; what they point to
(dotimes (i 3000)
  (let ((big (list 1 (make-vector 100000 i))))
    (catch 'out (prin1 big (lambda (c) (when (= c ?1) (throw 'out nil)))))))
(garbage-collect)
(princ (format "done %S\n" (let ((rss 0)) (with-temp-buffer (insert-file-contents "/proc/self/status") (when (re-search-forward "VmRSS:[ \t]*\\([0-9]+\\)" nil t) (setq rss (string-to-number (match-string 1))))) (if (> rss 1000000) 'rss-over-1GB 'rss-under-1GB))))"##,
        ),
    ] {
        let program = corpus.write(name, text);
        assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    }
}

#[test]
fn the_standard_display_table_is_looked_up_as_disp_char_vector_does() {
    // disptab.h: DISP_TABLE_P wants the purpose `display-table' and six
    // extra slots; DISP_CHAR_VECTOR answers an ASCII character from the
    // table's own ASCII slot (never its parent, the default only while
    // no ASCII character has an entry) and any other with char_table_ref
    // and then the default.
    let corpus = Corpus::new();
    let program = corpus.write(
        "lookup.el",
        r##";;; -*- lexical-binding: t -*-
;; DISP_CHAR_VECTOR: an ASCII character's entry is the table's own `ascii' slot (no parent; the
;; default only when the table has no ASCII entry at all); any other character's is char_table_ref's.
(defun show (tag) (princ (format "%s: " tag)) (princ "abé€") (write-char ?a) (write-char ?é) (prin1 'b)
  (dolist (c (list ?a ?b #xe9 #x20ac)) (external-debugging-output c)) (external-debugging-output ?\n) (terpri))
(let ((standard-display-table (make-display-table)) (parent (make-display-table)))
  (aset parent ?a (vector ?P)) (aset parent #xe9 (vector ?Q))
  (set-char-table-parent standard-display-table parent)
  (show "parent only")
  (aset standard-display-table ?b (vector ?B))
  (show "parent, own ascii entry")
  (aset standard-display-table #x20ac (vector ?E))
  (show "parent, own entries"))
(let ((standard-display-table (make-display-table)))
  (set-char-table-range standard-display-table nil (vector ?D))
  (show "default only")
  (aset standard-display-table ?b (vector ?B))
  (show "default, own ascii entry")
  (aset standard-display-table #x20ac (vector ?E))
  (show "default, own entries"))
(let ((standard-display-table (make-display-table)))
  (set-char-table-range standard-display-table t (vector ?T))
  (show "range t")
  (set-char-table-range standard-display-table '(0 . 127) (vector ?A))
  (show "ascii range"))
(put 'display-table 'char-table-extra-slots 3)
(let ((standard-display-table (make-char-table 'display-table)))
  (aset standard-display-table ?a (vector ?<)) (aset standard-display-table #xe9 (vector ?>))
  (show "three extra slots"))
(put 'display-table 'char-table-extra-slots 6)"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn primitives_read_and_store_variables_as_c_reads_and_stores_them() {
    // GNU's C reads a variable as the C variable a DEFVAR forwards to or
    // with Fsymbol_value (data.c:find_symbol_value), and stores one with
    // an assignment or Fset (set_internal): always the dynamic binding,
    // the buffer's where the variable is local.  Only eval_sub's own
    // reference of a symbol form looks in the lexical environment (Fassq
    // over Vinternal_interpreter_environment), with the forms that bind
    // or assign there (`let', `setq', `condition-case', closures).  So
    // an entry named like a special variable in the alist `eval' is given
    // is what a reference in the form evaluates to and nothing a
    // primitive, a hook run by name or a function called from the form
    // sees: the reader, file names, searches, obarrays, columns, buffers
    // and their hooks, text properties, processes, formats, times and
    // timers, load, keymaps, the minibuffer, syntax scans, undo, case
    // conversion and the command loop each keep the variables' own
    // values, and what C stores (`features', `deactivate-mark',
    // `last-coding-system-used') leaves the entry alone.
    let corpus = Corpus::new();
    corpus.write("zz-probe-lib.el", r##";;; -*- lexical-binding: t -*-
(setq zz-probe-loaded (list load-in-progress (file-name-nondirectory load-file-name) lexical-binding))
(provide 'zz-probe-lib)
"##);
    corpus.write(
        "zz-probe-lib2.el",
        r##"(setq zz-probe-lib2-count (1+ (if (boundp 'zz-probe-lib2-count) zz-probe-lib2-count 0)))
(provide 'zz-probe-lib2)
"##,
    );
    corpus.write("zz-probe-data.txt", "probe line\n");
    let program = corpus.write(
        "lexenv-c-reads.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro zz (n form)
  `(princ (format "%d: %S\n" ,n (condition-case err ,form (error (list 'ERR err))))))
(defvar zz-here (symbol-value 'default-directory))
;; --- the evaluator's own references see the lexical entry
(zz 1 (eval 'tab-width '((tab-width . 2))))
(zz 2 (eval '(list case-fold-search (symbol-value 'case-fold-search)) '((case-fold-search . lex))))
(zz 3 (eval '(progn (setq tab-width 3) (list tab-width (symbol-value 'tab-width))) '((tab-width . 2))))
(zz 4 (eval '(funcall (lambda () default-directory)) '((default-directory . "lex"))))
(zz 5 (eval '(let ((fill-column 5)) (list fill-column (symbol-value 'fill-column))) '((fill-column . 9))))
(zz 6 (eval '(condition-case tab-width (error "x") (error (car tab-width))) '((tab-width . 2))))
(zz 7 (eval '(intern-soft "car" obarray) '((obarray . []))))
(zz 8 (eval '(with-temp-buffer (insert "abc") buffer-read-only) '((buffer-read-only . t))))
(zz 9 (eval '(with-temp-buffer (setq buffer-read-only t) (insert "x") (buffer-string)) '((buffer-read-only . nil))))
(zz 10 (eval '(directory-file-name default-directory) '((default-directory . "/lex/"))))
(zz 11 (eval '(progn (setq zz-cv-g 1) (list zz-cv-g (boundp 'zz-cv-g))) '((zz-cv-g . 0))))
(zz 12 (eval '(progn (set 'zz-cv-h 1) (list zz-cv-h (symbol-value 'zz-cv-h))) '((zz-cv-h . 0))))
(zz 13 (eval '(let ((case-fold-search nil)) (string-match "A" "a")) '((case-fold-search . t))))
(zz 14 (eval '(let ((zz-cv-j 1)) (list zz-cv-j (boundp 'zz-cv-j))) '((zz-cv-j . 0))))
(zz 15 (eval '(with-temp-buffer (insert "abc") (set-mark 3) (list mark-active (symbol-value 'mark-active))) '((mark-active . lex))))
;; --- reader
(zz 16 (eval '(read "#1=(a . #1#)") '((read-circle . nil))))
(zz 17 (eval '(car (read-from-string "#1=(a #1#)")) '((read-circle . nil))))
(zz 18 (eval '(read "zzs-foo") '((read-symbol-shorthands . (("zzs-" . "zzlong-"))))))
(zz 19 (eval '(with-temp-buffer (insert "(a . b)") (goto-char 1) (read (current-buffer))) '((standard-input . nil) (read-circle . nil))))
(zz 20 (eval '(symbol-name (read "zz-cv-fresh")) '((obarray . []))))
(zz 21 (eval '(condition-case e (read) (error e)) '((standard-input . "(1 2)"))))
zz-cv-read-by-the-form-above
;; --- obarrays
(zz 22 (eval '(intern-soft "car") '((obarray . []))))
(zz 23 (eval '(intern "zz-cv-new-sym") '((obarray . []))))
(zz 24 (eval '(let ((n 0)) (mapatoms (lambda (_) (setq n (1+ n)))) (> n 1000)) '((obarray . []))))
(zz 25 (eval '(unintern "zz-cv-new-sym") '((obarray . []))))
;; --- files
(zz 26 (eval '(string= (expand-file-name "x") (expand-file-name "x" zz-here)) '((default-directory . "/nonexistent/"))))
(zz 27 (eval '(file-exists-p "zz-probe-data.txt") '((default-directory . "/nonexistent/"))))
(zz 28 (eval '(file-attribute-size (file-attributes "zz-probe-data.txt")) '((default-directory . "/nonexistent/"))))
(zz 29 (eval '(with-temp-buffer (insert-file-contents (expand-file-name "zz-probe-data.txt" zz-here)) (buffer-string))
             '((after-insert-file-functions . (zz-undefined-hook-fn)) (coding-system-for-read . utf-16) (inhibit-eol-conversion . t)
               (file-name-handler-alist . ((".*" . zz-undefined-handler))) (set-auto-coding-function . zz-undefined-fn))))
(zz 30 (eval '(find-file-name-handler "/:x" 'expand-file-name) '((file-name-handler-alist . nil))))
(zz 31 (eval '(find-file-name-handler "/:x" 'expand-file-name)
             '((inhibit-file-name-handlers . (file-name-non-special)) (inhibit-file-name-operation . expand-file-name))))
(zz 32 (eval '(getenv "ZZ_CV_VAR") '((process-environment . ("ZZ_CV_VAR=lex")))))
(zz 33 (eval '(file-relative-name (expand-file-name "sub/x")) '((default-directory . "/nonexistent/"))))
(zz 34 (eval '(sort (directory-files "." nil "\\`zz-probe") 'string<) '((default-directory . "/nonexistent/"))))
(zz 35 (eval '(file-name-completion "zz-probe-lib2" zz-here) '((completion-ignored-extensions . (".el")) (completion-regexp-list . ("zzz")))))
(zz 36 (eval '(sort (file-name-all-completions "zz-probe-l" zz-here) 'string<) '((completion-regexp-list . ("zzz")) (completion-ignore-case . t))))
(zz 37 (eval '(let ((f (make-temp-file "zz-cv-")))
                (unwind-protect
                    (with-temp-buffer (insert "a\nb") (write-region nil nil f nil 'silent)
                                      (file-attribute-size (file-attributes f)))
                  (delete-file f)))
             '((coding-system-for-write . utf-16) (write-region-annotate-functions . (zz-undefined-hook-fn))
               (temporary-file-directory . "/nonexistent/") (file-name-handler-alist . ((".*" . zz-undefined-handler))))))
(zz 38 (eval '(equal (user-login-name) (symbol-value 'user-login-name)) '((user-login-name . "lex"))))
(zz 39 (eval '(equal (user-full-name) (symbol-value 'user-full-name)) '((user-full-name . "lex"))))
(zz 40 (eval '(equal (invocation-name) (symbol-value 'invocation-name)) '((invocation-name . "lex"))))
(zz 41 (eval '(equal (invocation-directory) (symbol-value 'invocation-directory)) '((invocation-directory . "lex"))))
;; --- search and case folding
(zz 42 (eval '(string-match "A" "a") '((case-fold-search . nil))))
(zz 43 (eval '(with-temp-buffer (insert "abc ABC") (goto-char 1) (search-forward "B" nil t)) '((case-fold-search . nil))))
(zz 44 (eval '(with-temp-buffer (insert "abc") (goto-char 1) (re-search-forward "B" nil t)) '((case-fold-search . nil))))
(zz 45 (eval '(with-temp-buffer (insert "abc") (goto-char 1) (looking-at "A")) '((case-fold-search . nil))))
(zz 46 (eval '(with-temp-buffer (insert "a  b") (goto-char 1) (re-search-forward "a b" nil t)) '((search-spaces-regexp . "[ ]+"))))
(zz 47 (eval '(char-equal ?a ?A) '((case-fold-search . nil))))
(zz 48 (eval '(with-temp-buffer (insert "aA") (compare-buffer-substrings nil 1 2 nil 2 3)) '((case-fold-search . nil))))
(zz 49 (eval '(replace-regexp-in-string "A" "x" "aAa") '((case-fold-search . nil))))
(zz 50 (eval '(try-completion "A" '("abc" "abd")) '((completion-ignore-case . t))))
(zz 51 (eval '(all-completions "a" '("abc" "axe")) '((completion-regexp-list . ("x")))))
(zz 52 (eval '(test-completion "ABC" '("abc")) '((completion-ignore-case . t))))
;; --- indentation and columns
(zz 53 (eval '(with-temp-buffer (insert "a\tb") (current-column)) '((tab-width . 2))))
(zz 54 (eval '(with-temp-buffer (indent-to 10) (buffer-string)) '((indent-tabs-mode . nil))))
(zz 55 (eval '(with-temp-buffer (insert "\tx") (goto-char 1) (move-to-column 4 t) (buffer-string)) '((indent-tabs-mode . nil) (tab-width . 2))))
(zz 56 (eval '(with-temp-buffer (insert "\^A\tb") (current-column)) '((ctl-arrow . nil) (tab-width . 3))))
(zz 57 (eval '(with-temp-buffer (insert "\t x") (current-indentation)) '((tab-width . 1))))
(zz 58 (eval '(string-width "a\tb") '((tab-width . 2))))
(zz 59 (eval '(char-width ?\t) '((tab-width . 2))))
(zz 60 (eval '(with-temp-buffer (insert "a\rb") (current-column)) '((selective-display . t))))
(zz 61 (eval '(with-temp-buffer (insert (propertize "ab" 'invisible 'zz) "c") (current-column)) '((buffer-invisibility-spec . nil))))
(zz 62 (eval '(with-temp-buffer (insert (propertize "ab" 'invisible t) "c") (invisible-p 1)) '((buffer-invisibility-spec . nil))))
(zz 63 (eval '(string-width "日本") '((char-width-table . nil))))
(zz 64 (eval '(with-temp-buffer (insert "ab\tcd") (goto-char 1) (move-to-column 5) (point)) '((tab-width . 2))))
;; --- buffers and markers
(zz 65 (eval '(with-temp-buffer (insert "abc") (buffer-string)) '((buffer-read-only . t))))
(zz 66 (eval '(with-temp-buffer (set 'buffer-read-only t) (condition-case e (insert "x") (error (car e))))
             '((buffer-read-only . nil) (inhibit-read-only . t))))
(zz 67 (eval '(buffer-local-value 'tab-width (current-buffer)) '((tab-width . 2))))
(zz 68 (eval '(list (symbol-value 'tab-width) (boundp 'zz-unbound-lex) (default-value 'fill-column))
             '((tab-width . 2) (zz-unbound-lex . 1) (fill-column . 3))))
(zz 69 (eval '(with-temp-buffer (insert 233) (list (multibyte-string-p (buffer-string)) (position-bytes 2))) '((enable-multibyte-characters . nil))))
(zz 70 (eval '(with-temp-buffer (insert "x") (set-buffer-modified-p nil) (insert "y") (buffer-modified-p))
             '((first-change-hook . (zz-undefined-hook-fn)) (before-change-functions . (zz-undefined-hook-fn))
               (after-change-functions . (zz-undefined-hook-fn)))))
(zz 71 (eval '(with-temp-buffer (let ((n 0)) (add-hook 'after-change-functions (lambda (&rest _) (setq n (1+ n))) nil t) (insert "a") n))
             '((inhibit-modification-hooks . t))))
(zz 72 (eval '(let ((b (generate-new-buffer "zz-cv"))) (kill-buffer b))
             '((kill-buffer-hook . (zz-undefined-hook-fn)) (kill-buffer-query-functions . (ignore)) (buffer-list-update-hook . (zz-undefined-hook-fn)))))
(zz 73 (eval '(with-temp-buffer (insert "abc") (goto-char 2) (let ((m (point-marker))) (insert "X") (list (marker-position m) (point) deactivate-mark (symbol-value 'deactivate-mark))))
             '((deactivate-mark . lex))))
(zz 74 (eval '(with-temp-buffer (insert "abc") (set-mark 1) (condition-case e (region-beginning) (error (car e))))
             '((mark-even-if-inactive . nil) (mark-active . nil) (transient-mark-mode . t))))
(zz 75 (eval '(with-temp-buffer (fundamental-mode) major-mode)
             '((change-major-mode-hook . (zz-undefined-hook-fn)) (after-change-major-mode-hook . (zz-undefined-hook-fn)))))
(zz 76 (eval '(with-temp-buffer (insert "abc") (buffer-substring 1 3))
             '((buffer-access-fontify-functions . (zz-undefined-hook-fn)))))
(zz 77 (eval '(with-temp-buffer (self-insert-command 2 ?x) (buffer-string))
             '((auto-fill-function . zz-undefined-fn) (post-self-insert-hook . (zz-undefined-hook-fn)) (last-command-event . ?q))))
(zz 78 (eval '(with-temp-buffer (insert "ab") (goto-char 1) (self-insert-command 1 ?x) (buffer-string)) '((overwrite-mode . overwrite-mode-textual))))
;; --- text properties
(zz 79 (eval '(with-temp-buffer (insert (propertize "abc" 'read-only t)) (condition-case e (progn (delete-region 1 2) 'deleted) (error (car e))))
             '((inhibit-read-only . t))))
(zz 80 (eval '(with-temp-buffer (insert (propertize "a" 'zzp 1)) (insert-and-inherit "b") (get-text-property 2 'zzp))
             '((text-property-default-nonsticky . ((zzp . t))))))
(zz 81 (eval '(with-temp-buffer (insert (propertize "a" 'zzalt 5)) (get-char-property 1 'zzmain)) '((char-property-alias-alist . ((zzmain zzalt))))))
(zz 82 (eval '(with-temp-buffer (insert "a") (get-text-property 1 'zzq)) '((default-text-properties . (zzq 9)))))
(zz 83 (eval '(with-temp-buffer (insert (propertize "ab" 'field 'x) "cd") (goto-char 4) (line-beginning-position)) '((inhibit-field-text-motion . t))))
;; --- processes and coding variables
(zz 84 (eval '(call-process "sh" nil nil nil "-c" "exit 3") '((exec-path . nil) (process-environment . nil))))
(zz 85 (eval '(with-temp-buffer (list (call-process "sh" nil t nil "-c" "printf 'a\\r\\nb'") (buffer-string)))
             '((coding-system-for-read . utf-8-dos) (default-process-coding-system . (utf-8-dos . utf-8-dos)))))
(zz 86 (eval '(with-temp-buffer (insert "a\nb") (call-process-region 1 (point-max) "cat" t t) (buffer-string))
             '((coding-system-for-write . utf-8-dos) (coding-system-for-read . no-conversion))))
(zz 87 (eval '(decode-coding-string "a\r\nb" 'utf-8) '((inhibit-eol-conversion . t))))
(zz 88 (eval '(progn (encode-coding-string "é" 'utf-8) (list last-coding-system-used (symbol-value 'last-coding-system-used)))
             '((last-coding-system-used . zz-lex))))
(zz 89 (eval '(list (check-coding-system 'utf-8) (coding-system-p 'utf-8)) '((coding-system-list . nil) (coding-system-alist . nil))))
(zz 90 (eval '(find-operation-coding-system 'insert-file-contents "x.el") '((file-coding-system-alist . nil))))
(zz 91 (eval '(find-operation-coding-system 'call-process "sh") '((process-coding-system-alist . (("sh" . latin-1))))))
(zz 92 (eval '(detect-coding-string "abc" t) '((coding-category-list . nil))))
(zz 93 (eval '(let ((p (make-pipe-process :name "zz-cv" :noquery t))) (prog1 (process-coding-system p) (delete-process p)))
             '((coding-system-for-read . utf-16) (coding-system-for-write . utf-16))))
;; --- numbers and formatting
(zz 94 (eval '(format "%x" -255) '((binary-as-unsigned . t))))
(zz 95 (eval '(list (number-to-string 1.5) (format "%s" 0.1) (prin1-to-string 2.5)) '((float-output-format . "%.3f"))))
(zz 96 (eval '(expt 2 100) '((integer-width . 8))))
(zz 97 (eval '(prin1-to-string '(1 2 3 4)) '((print-length . 2))))
;; --- time and timers
(zz 98 (eval '(length (current-time)) '((current-time-list . nil))))
(zz 99 (eval '(time-add '(0 1 0 0) '(0 1 0 0)) '((current-time-list . nil))))
(zz 100 (eval '(encode-time '(0 0 0 1 1 1970 nil nil t)) '((current-time-list . nil))))
(zz 101 (eval '(let ((ran nil)) (run-at-time 0 nil (lambda () (setq ran t))) (sleep-for 0.1) ran) '((timer-list . nil))))
(zz 102 (eval '(let ((tm (run-at-time 1000 nil (function ignore))))
                (prog1 (list (and (memq tm (symbol-value 'timer-list)) t) timer-list) (cancel-timer tm)))
             '((timer-list . lex) (timer-idle-list . nil))))
;; --- load
(zz 103 (eval '(load "zz-cv-nonexistent-lib" t t) '((load-path . ("/")))))
(zz 104 (eval '(list (load (expand-file-name "zz-probe-lib" zz-here) nil t) (symbol-value 'zz-probe-loaded))
              '((load-suffixes . (".zz")) (load-file-rep-suffixes . (".q")) (load-file-name . "lex") (load-in-progress . nil))))
(zz 105 (eval '(file-name-nondirectory (locate-library "zz-probe-lib" nil (list zz-here)))
              '((load-suffixes . (".zz")) (load-file-rep-suffixes . (".q")))))
(zz 106 (eval '(member ".el" (get-load-suffixes)) '((load-suffixes . (".zz")) (load-file-rep-suffixes . ("")))))
(zz 107 (eval '(list (featurep 'zz-probe-lib) features (featurep 'zz-lex-feature)) '((features . (zz-lex-feature)))))
(zz 108 (eval '(list (require 'zz-probe-lib2 (expand-file-name "zz-probe-lib2.el" zz-here)) (boundp 'zz-probe-lib2-count))
              '((features . (zz-probe-lib2)))))
(zz 109 (eval '(progn (provide 'zz-cv-prov) (list features (featurep 'zz-cv-prov))) '((features . lex))))
(zz 110 (eval '(load (expand-file-name "zz-probe-lib.el" zz-here) nil t)
              '((load-source-file-function . zz-undefined-fn) (load-read-function . zz-undefined-fn) (load-prefer-newer . t))))
(zz 111 (eval '(with-temp-buffer (insert "(setq zz-cv-eb 5)") (eval-buffer) (symbol-value 'zz-cv-eb))
              '((load-read-function . zz-undefined-fn) (standard-output . zz-undefined-fn))))
;; --- keymaps
(zz 112 (eval '(key-binding "\C-x\C-f") '((overriding-local-map . (keymap (24 keymap (6 . zz-cmd)))) (overriding-terminal-local-map . nil))))
(zz 113 (eval '(lookup-key (let ((m (make-sparse-keymap))) (define-key m "\M-a" 'zz) m) [27 97]) '((meta-prefix-char . 28))))
(zz 114 (eval '(key-description "\M-a") '((meta-prefix-char . 28))))
(zz 115 (eval '(command-remapping 'kill-line) '((overriding-local-map . (keymap (remap keymap (kill-line . zz-kill)))))))
(zz 116 (eval '(where-is-internal 'find-file nil t) '((overriding-local-map . (keymap (97 . find-file))))))
(zz 117 (eval '(keymapp minibuffer-local-map) '((minibuffer-local-map . 7))))
(zz 118 (eval '(lookup-key (current-global-map) "\C-x\C-f") '((global-map . nil))))
;; --- minibuffer
(zz 119 (eval '(list (minibuffer-depth) (minibufferp) (minibuffer-prompt)) '((enable-recursive-minibuffers . t))))
(zz 120 (eval '(condition-case e (read-string "zz-prompt: ") (error e)) '((minibuffer-history . lex) (history-add-new-input . nil))))
(zz 121 (eval '(condition-case e (yes-or-no-p "zz-q ") (error e)) '((use-short-answers . t) (yes-or-no-prompt . "LEX"))))
;; --- syntax tables
(zz 122 (eval '(with-temp-buffer (set-syntax-table emacs-lisp-mode-syntax-table) (insert "(a ; )\n b)") (goto-char 1) (forward-sexp) (point))
              '((parse-sexp-ignore-comments . t))))
(zz 123 (eval '(with-temp-buffer (insert "a(b") (put-text-property 2 3 'syntax-table '(2)) (goto-char 1) (skip-syntax-forward "w") (point))
              '((parse-sexp-lookup-properties . t))))
(zz 124 (eval '(with-temp-buffer (insert "foo_bar baz") (goto-char 1) (forward-word) (point)) '((words-include-escapes . t))))
(zz 125 (eval '(with-temp-buffer (insert "aéb c") (goto-char 1) (forward-word) (point)) '((multibyte-syntax-as-symbol . t))))
(zz 126 (eval '(with-temp-buffer (set-syntax-table emacs-lisp-mode-syntax-table) (insert "; x\n(a") (nth 0 (parse-partial-sexp 1 (point-max))))
              '((parse-sexp-ignore-comments . nil))))
;; --- undo
(zz 127 (eval '(with-temp-buffer (buffer-enable-undo) (insert "abc") (symbol-value 'buffer-undo-list)) '((buffer-undo-list . t))))
(zz 128 (eval '(with-temp-buffer (buffer-enable-undo) (insert "abc") (undo-boundary) (insert "d") (list buffer-undo-list (length (symbol-value 'buffer-undo-list))))
              '((buffer-undo-list . t))))
(zz 129 (eval '(with-temp-buffer (buffer-enable-undo) (insert "abc") (undo-boundary) (delete-region 1 2) (undo-boundary)
                                 (primitive-undo 1 (symbol-value 'buffer-undo-list)) (buffer-string))
              '((buffer-undo-list . t) (inhibit-read-only . nil))))
(zz 130 (eval '(with-temp-buffer (buffer-enable-undo) (insert (make-string 100 ?x)) (garbage-collect) (consp (symbol-value 'buffer-undo-list)))
              '((undo-outer-limit . 1) (undo-limit . 1) (undo-strong-limit . 1) (undo-outer-limit-function . zz-undefined-fn)
                (post-gc-hook . (zz-undefined-hook-fn)))))
;; --- casefiddle
(zz 131 (eval '(with-temp-buffer (insert "foo bar") (upcase-region 1 4) (buffer-string)) '((buffer-read-only . t))))
(zz 132 (eval '(with-temp-buffer (insert "foo bar") (set-mark 1) (goto-char 4) (upcase-region 1 8 t) (buffer-string))
              '((region-extract-function . zz-undefined-fn))))
(zz 133 (eval '(with-temp-buffer (insert "foo-bar") (goto-char 1) (capitalize-word 1) (buffer-string)) '((case-symbols-as-words . t))))
;; --- inhibit-* and friends
(zz 134 (eval '(progn (message "zz-shown-%d" 1) nil) '((inhibit-message . t))))
(zz 135 (eval '(progn (message "zz-batch-%d" 2) nil) '((noninteractive . nil))))
(zz 136 (eval '(condition-case nil (progn (setq quit-flag t) (eval '(ignore)) 'no-quit) (quit 'quit)) '((inhibit-quit . t))))
(zz 137 (eval '(catch 'zz-dbg (condition-case e (car 1) ((debug error) (car e))))
              (list '(debug-on-error . t) (cons 'debugger (lambda (&rest _) (throw 'zz-dbg 'entered))))))
(zz 138 (eval '(redisplay) '((inhibit-redisplay . t))))
(zz 139 (eval '(funcall (lambda () (let ((f nil)) (setq f (lambda (n) (if (= n 0) 0 (1+ (funcall f (1- n)))))) (funcall f 200))))
              '((max-lisp-eval-depth . 50))))
;; --- hooks run by name
(zz 140 (eval '(run-hooks 'zz-cv-hook) '((zz-cv-hook . (zz-undefined-hook-fn)))))
(zz 141 (eval '(run-hook-with-args-until-success 'zz-cv-hook 1) '((zz-cv-hook . (identity)))))
(zz 142 (eval '(progn (garbage-collect) 'gc-done) '((post-gc-hook . (zz-undefined-hook-fn)) (garbage-collection-messages . t))))
;; --- display and command loop
(zz 143 (eval '(call-interactively (lambda (n) (interactive "p") n)) '((current-prefix-arg . 5) (prefix-arg . 6))))
(zz 144 (eval '(save-window-excursion (with-temp-buffer (switch-to-buffer (current-buffer)) (execute-kbd-macro "abc")
                                                         (list (buffer-string) this-command last-command-event)))
              '((executing-kbd-macro . nil) (last-command-event . 0) (this-command . lex) (unread-command-events . (120)))))
(zz 145 (eval '(save-window-excursion (with-temp-buffer (switch-to-buffer (current-buffer)) (execute-kbd-macro (kbd "C-u 3 a")) (buffer-string)))
              '((prefix-arg . 7) (current-prefix-arg . 9) (last-prefix-arg . 2))))
(zz 146 (eval '(stringp (documentation 'car t)) '((internal-doc-file-name . "/nonexistent/DOC") (doc-directory . "/nonexistent/"))))
(zz 147 (eval '(progn (with-output-to-temp-buffer "*zz-cv-out*" (princ "hi")) (with-current-buffer "*zz-cv-out*" (buffer-string)))
              '((temp-buffer-show-function . zz-undefined-fn) (temp-buffer-setup-hook . (zz-undefined-hook-fn)) (temp-buffer-show-hook . (zz-undefined-hook-fn)))))
(zz 148 (eval '(purecopy "abc") '((purify-flag . t))))
;; --- `let' of a special variable binds it dynamically; a reference still finds the entry
(zz 149 (eval '(let ((default-directory "/")) (expand-file-name "x")) '((default-directory . "/nonexistent/"))))
(zz 150 (eval '(let ((tab-width 4)) (with-temp-buffer (insert "a\tb") (current-column))) '((tab-width . 2))))
(zz 151 (eval '(let ((case-fold-search nil)) (list case-fold-search (string-match "A" "a"))) '((case-fold-search . lex))))
(zz 152 (eval '(with-temp-buffer (insert "abc") (set-buffer-modified-p nil) (let ((buffer-read-only t)) (condition-case e (insert "x") (error (car e))))) '((buffer-read-only . nil))))
(zz 153 (eval '(with-temp-buffer (insert "ab") (let ((inhibit-read-only t)) (setq buffer-read-only t) (insert "c") (buffer-string))) '((inhibit-read-only . nil))))
(zz 154 (eval '(let ((standard-output (lambda (_c) nil))) (print 1) 'printed) '((standard-output . lex))))
(zz 155 (eval '(with-output-to-string (prin1 '(1 2 3))) '((print-length . 1) (standard-output . lex))))
(zz 156 (eval '(let ((print-escape-newlines t)) (prin1-to-string "a\nb")) '((print-escape-newlines . nil))))
;; --- functions called with the entries in place
(zz 157 (eval '(funcall 'symbol-value 'tab-width) '((tab-width . 2))))
(zz 158 (eval '(mapcar #'symbol-value '(tab-width fill-column)) '((tab-width . 2) (fill-column . 3))))
(zz 159 (eval '(local-variable-p 'tab-width) '((tab-width . 2))))
(zz 160 (eval '(default-toplevel-value 'tab-width) '((tab-width . 2))))
(zz 161 (eval '(run-hook-with-args 'zz-h 1) '((zz-h . (zz-undefined-hook-fn)))))
(zz 162 (eval '(with-temp-buffer (insert "abc") (let ((o (make-overlay 1 3))) (overlay-put o 'modification-hooks '(zz-undefined-hook-fn)) (goto-char 2) (insert "x") (buffer-string))) '((inhibit-modification-hooks . t))))
(zz 163 (eval '(with-temp-buffer (insert "abc def") (goto-char 1) (kill-word 1) (buffer-string)) '((kill-ring . nil) (interprogram-cut-function . zz-undefined-fn))))
(zz 164 (eval '(with-temp-buffer (insert "abc") (copy-region-as-kill 1 3) (current-kill 0)) '((kill-ring . lex) (kill-ring-yank-pointer . lex))))
(zz 165 (eval '(with-temp-buffer (insert "abc") (goto-char 1) (delete-char 1 t) (list (buffer-string) (car (symbol-value 'kill-ring)))) '((kill-ring . lex))))
;; --- more searches, scans and motion
(zz 166 (eval '(with-temp-buffer (insert "hello") (goto-char 1) (search-forward "L" nil t) ) '((case-fold-search . nil) (search-upper-case . nil))))
(zz 167 (eval '(with-temp-buffer (insert "hello world") (goto-char 1) (word-search-forward "World" nil t)) '((case-fold-search . nil))))
(zz 168 (eval '(with-temp-buffer (insert "hello world") (goto-char (point-max)) (search-backward "O" nil t)) '((case-fold-search . nil))))
(zz 169 (eval '(with-temp-buffer (insert "Hello") (goto-char 1) (re-search-forward "h\\(e\\)" nil t) (replace-match "X\\1") (buffer-string)) '((case-fold-search . nil) (case-replace . nil))))
(zz 170 (eval '(with-temp-buffer (insert "a.b") (goto-char 1) (list (progn (forward-sexp) (point)) (progn (backward-sexp) (point)))) '((parse-sexp-ignore-comments . t) (forward-sexp-function . zz-undefined-fn))))
(zz 171 (eval '(with-temp-buffer (insert "(a (b) c)") (goto-char 2) (up-list) (point)) '((forward-sexp-function . zz-undefined-fn))))
(zz 172 (eval '(with-temp-buffer (insert "(a (b) c)") (scan-lists 1 1 0)) '((parse-sexp-ignore-comments . t))))
(zz 173 (eval '(with-temp-buffer (insert "abc\ndef") (goto-char 5) (list (line-beginning-position) (line-end-position) (pos-bol) (pos-eol))) '((inhibit-field-text-motion . t))))
(zz 174 (eval '(with-temp-buffer (insert "abc") (add-text-properties 1 3 '(face bold)) (list (buffer-modified-p) (text-properties-at 1))) '((inhibit-modification-hooks . t) (buffer-read-only . t) (inhibit-read-only . nil))))
;; --- more formats, numbers and times
(zz 175 (eval '(current-time-string 0 t) '((current-time-list . nil))))
(zz 176 (eval '(with-temp-buffer (insert "é") (set-buffer-multibyte nil) (buffer-string)) '((enable-multibyte-characters . t))))
(zz 177 (eval '(string-to-multibyte "\351") '((enable-multibyte-characters . nil))))
(zz 178 (eval '(char-charset ?a) '((charset-list . nil))))
(zz 179 (eval '(mapcar (lambda (s) (string-to-number s)) '("1e3" "0x10" "1.5")) '((read-integer-overflow-as-float . t))))
(zz 180 (eval '(list (format "%.2f" 1.005) (format "%e" 12345.678) (format "%g" 0.0001) (format "%5.1f|%-6d|%06d" 2.25 7 -7)) '((float-output-format . "%.1f"))))
(zz 181 (eval '(list (truncate 1e10) (ash 1 70) (logand -1 255) (* 1.0 most-positive-fixnum)) '((integer-width . 4))))
(zz 182 (eval '(format-time-string "%Y-%m-%d %H:%M:%S %Z" 86400 t) '((current-time-list . nil) (system-time-locale . "zz"))))
(zz 183 (eval '(decode-time 3600 t) '((current-time-list . nil))))
(zz 184 (eval '(time-convert 1.5 'list) '((current-time-list . nil))))
(zz 185 (eval '(time-less-p '(0 1) '(0 2)) '((current-time-list . nil))))
(zz 186 (eval '(let ((tm (run-with-idle-timer 1000 nil (function ignore)))) (prog1 (and (memq tm (symbol-value 'timer-idle-list)) t) (cancel-timer tm))) '((timer-idle-list . lex))))
(zz 187 (eval '(timerp (run-with-timer 1000 nil 'ignore)) '((timer-list . lex))))
;; --- more keymaps
(zz 188 (eval '(let ((m (make-sparse-keymap))) (define-key m [?\C-c ?a] 'zz) (list (lookup-key m [?\C-c ?a]) (key-description (where-is-internal 'zz m t)))) '((meta-prefix-char . 3))))
(zz 189 (eval '(let ((m (make-sparse-keymap))) (define-key m (kbd "ESC a") 'zz) (lookup-key m "\M-a")) '((meta-prefix-char . 28))))
(zz 190 (eval '(minor-mode-key-binding "\C-x\C-f") '((minor-mode-map-alist . ((t keymap (24 keymap (6 . zz-cmd))))) (minor-mode-overriding-map-alist . nil) (emulation-mode-map-alists . nil))))
(zz 191 (eval '(key-binding "\C-x\C-f") '((minor-mode-map-alist . ((t keymap (24 keymap (6 . zz-cmd))))))))
(zz 192 (eval '(current-minor-mode-maps) '((minor-mode-map-alist . ((t keymap (24 keymap (6 . zz-cmd))))))))
(zz 193 (eval '(with-temp-buffer (use-local-map (let ((m (make-sparse-keymap))) (define-key m "a" 'zz-local) m)) (key-binding "a")) '((overriding-local-map . nil))))
;; --- more of the minibuffer, the environment and the printer
(zz 194 (eval '(input-pending-p) '((unread-command-events . (1)))))
(zz 195 (eval '(sit-for 0) '((unread-command-events . (1)))))
(zz 196 (eval '(prefix-numeric-value current-prefix-arg) '((current-prefix-arg . (4)))))
(zz 197 (eval '(progn (setenv "ZZ_CV_SET" "1") (list (getenv "ZZ_CV_SET") process-environment)) '((process-environment . lex))))
(zz 198 (eval '(with-temp-buffer (call-process "sh" nil t nil "-c" "echo $ZZ_CV_SET") (buffer-string)) '((process-environment . ("ZZ_CV_SET=lex")))))
(zz 199 (eval '(abbreviate-file-name (expand-file-name "x")) '((abbreviated-home-dir . "zz") (directory-abbrev-alist . (("x" . "y"))))))
(zz 200 (eval '(completing-read "zz-cr: " '("a")) '((completing-read-function . zz-undefined-fn))))
(zz 201 (eval '(read-number "zz-n: " 5) '((read-number-history . lex))))
(zz 202 (eval '(y-or-n-p "zz-y ") '((use-short-answers . nil) (y-or-n-p-use-read-key . t))))
(zz 203 (eval '(read-file-name "zz-f: ") '((read-file-name-function . zz-undefined-fn))))
(zz 204 (eval '(read-buffer "zz-b: ") '((read-buffer-function . zz-undefined-fn))))
(zz 205 (eval '(read-coding-system "zz-cs: ") '((completion-ignore-case . nil))))
(zz 206 (eval '(read-minibuffer "zz-m: ") '((minibuffer-local-map . lex))))
(zz 207 (eval '(message "%S" '(1 2 3)) '((print-length . 1) (message-log-max . nil))))
(zz 208 (eval '(format "%S" "a\nb") '((print-escape-newlines . t))))
(zz 209 (eval '(error-message-string '(wrong-type-argument listp 1)) '((print-length . 0))))
;; --- what C stores goes to the variable, not to the entry
(zz 210 (eval '(progn (decode-coding-string "a" 'utf-8) (list last-coding-system-used (symbol-value 'last-coding-system-used))) '((last-coding-system-used . lex))))
(zz 211 (eval '(with-temp-buffer (call-process "sh" nil t nil "-c" "echo a") (list last-coding-system-used (symbol-value 'last-coding-system-used))) '((last-coding-system-used . lex))))
(zz 212 (eval '(progn (load (expand-file-name "zz-probe-lib" zz-here) nil t) (list load-history current-load-list)) '((load-history . lex) (current-load-list . lex2))))
(zz 213 (eval '(with-temp-buffer (buffer-disable-undo) (list buffer-undo-list (symbol-value 'buffer-undo-list))) '((buffer-undo-list . lex))))
(zz 214 (eval '(with-temp-buffer (buffer-disable-undo) (buffer-enable-undo) (list buffer-undo-list (symbol-value 'buffer-undo-list))) '((buffer-undo-list . lex))))
(zz 215 (eval '(with-temp-buffer (insert-file-contents (expand-file-name "zz-probe-data.txt" zz-here)) (list last-coding-system-used (symbol-value 'last-coding-system-used) buffer-file-coding-system)) '((last-coding-system-used . lex) (buffer-file-coding-system . lex2))))
(zz 216 (eval '(progn (call-interactively 'ignore) (list this-command last-command real-this-command)) '((this-command . lex) (last-command . lex2) (real-this-command . lex3))))
(zz 217 (eval '(with-temp-buffer (set-buffer-multibyte nil) (list enable-multibyte-characters (symbol-value 'enable-multibyte-characters))) '((enable-multibyte-characters . lex))))
(zz 218 (eval '(with-temp-buffer (insert "x") (set-buffer-modified-p nil) (list buffer-undo-list buffer-file-name default-directory)) '((buffer-undo-list . lex) (buffer-file-name . lex2) (default-directory . lex3))))
(zz 219 (eval '(save-window-excursion (with-temp-buffer (switch-to-buffer (current-buffer)) (execute-kbd-macro "a") (list this-command last-command-event last-input-event deactivate-mark unread-command-events executing-kbd-macro)))
             '((this-command . lex) (last-command-event . lex2) (last-input-event . lex3) (deactivate-mark . lex4) (unread-command-events . nil) (executing-kbd-macro . lex6))))
(zz 220 (eval '(with-temp-buffer (insert "abc") (set-mark 1) (goto-char 3) (deactivate-mark) (list mark-active deactivate-mark)) '((mark-active . lex) (deactivate-mark . lex2))))
(zz 221 (eval '(progn (define-coding-system-alias 'zz-cv-alias 'utf-8) (list coding-system-list coding-system-alist)) '((coding-system-list . lex) (coding-system-alist . lex2))))
(zz 222 (eval '(with-temp-buffer (insert "ab") (goto-char 1) (list (progn (self-insert-command 1 ?x) last-command-event) (buffer-string))) '((last-command-event . lex))))
(zz 223 (eval '(progn (set-coding-system-priority 'utf-8) (list coding-category-list (car (symbol-value 'coding-category-list)))) '((coding-category-list . lex))))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
    // Forms evaluated in another environment take that environment's
    // dialect: a documentation property that is a form is `Feval (tem,
    // Qnil)' and `backtrace-eval' is eval_sub under the frame's own
    // environment, so a lambda's parameter named like a special variable
    // is specbound there and the primitives it calls see it.  Flet's
    // `Fmemq (var, Vinternal_interpreter_environment)' signals for an
    // environment that is no list or is circular.  And a parameter of
    // that name in a lexical lambda is a dynamic binding wherever it is.
    let program = corpus.write(
        "lexenv-dialect.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro zz (n form)
  `(princ (format "%d: %S\n" ,n (condition-case err ,form (error (list 'ERR err))))))
(defun zz-lexdbg (n exp) (backtrace-eval exp n))
;; --- a documentation property that is a form: Feval (tem, Qnil)
(zz 1 (progn (put 'zz-v 'variable-documentation '(funcall (lambda (tab-width) (with-temp-buffer (insert "\t") (format "%d" (current-column)))) 3)) (documentation-property 'zz-v 'variable-documentation t)))
(zz 2 (progn (put 'zz-v 'variable-documentation '(condition-case tab-width (signal 'error nil) (error (condition-case e2 (with-temp-buffer (insert "\t") (format "%d" (current-column))) (error (format "%S" e2)))))) (documentation-property 'zz-v 'variable-documentation t)))
(zz 3 (progn (defun zz-fd () nil) (put 'zz-fd 'function-documentation '(funcall (lambda (case-fold-search) (format "%S" (string-match "A" "a"))) nil)) (documentation 'zz-fd t)))
(zz 4 (progn (put 'zz-v 'variable-documentation '(funcall (lambda (print-length) (format "%S" '(1 2 3))) 1)) (documentation-property 'zz-v 'variable-documentation t)))
(zz 5 (progn (put 'zz-v 'variable-documentation '(mapconcat (lambda (print-length) (prin1-to-string '(1 2 3))) '(1 2) " ")) (documentation-property 'zz-v 'variable-documentation t)))
(zz 6 (progn (put 'zz-v 'variable-documentation '(let ((zz-undecl "dyn")) (if (boundp 'zz-undecl) (symbol-value 'zz-undecl) "lex"))) (documentation-property 'zz-v 'variable-documentation t)))
(zz 7 (progn (put 'zz-v 'variable-documentation '(let ((zz-undecl 5)) (format "%S" (funcall (lambda () (boundp 'zz-undecl)))))) (documentation-property 'zz-v 'variable-documentation t)))
(zz 8 (progn (put 'zz-v 'variable-documentation '(format "%S" (special-variable-p (progn (defvar zz-docdv) 'zz-docdv)))) (documentation-property 'zz-v 'variable-documentation t)))
(zz 9 (progn (put 'zz-v 'variable-documentation '(format "%S" (list (functionp (lambda (x) x)) (interpreted-function-p (lambda (x) x)) (aref (lambda (x) x) 2)))) (documentation-property 'zz-v 'variable-documentation t)))
(zz 10 (progn (defmacro zz-dm () (format "%S" lexical-binding)) (put 'zz-v 'variable-documentation '(zz-dm)) (documentation-property 'zz-v 'variable-documentation t)))
(zz 11 (funcall (byte-compile (lambda () (put 'zz-v 'variable-documentation '(funcall (lambda (tab-width) (with-temp-buffer (insert "\t") (format "%d" (current-column)))) 3)) (documentation-property 'zz-v 'variable-documentation t)))))
(zz 12 (eval '(progn (put 'zz-v 'variable-documentation '(funcall (lambda (tab-width) (with-temp-buffer (insert "\t") (format "%d" (current-column)))) 3)) (documentation-property 'zz-v 'variable-documentation t)) nil))
;; --- backtrace-eval: eval_sub under the frame's environment
(defvar zz-r nil)
(zz 13 (funcall '(lambda () (zz-lexdbg 1 '(let ((zz-q 1)) (boundp 'zz-q))))))
(zz 14 (funcall '(lambda () (zz-lexdbg 1 '(funcall (lambda (tab-width) (with-temp-buffer (insert "\t") (current-column))) 3)))))
(zz 15 (funcall '(lambda () (zz-lexdbg 1 '(interpreted-function-p (lambda (x) x))))))
(zz 16 (funcall '(lambda () (zz-lexdbg 1 '(aref (lambda (x) x) 2)))))
(zz 17 (funcall (lambda () (zz-lexdbg 1 '(let ((zz-q 1)) (boundp 'zz-q))))))
(zz 18 (let ((zz-lv 'lex)) (funcall (lambda () (zz-lexdbg 1 'zz-lv)))))
(zz 19 (let ((zz-lv 'lex)) (funcall (lambda () (zz-lexdbg 1 '(setq zz-lv 'changed)) zz-lv))))
(zz 20 (let ((zz-lv 'lex)) (funcall '(lambda () (zz-lexdbg 1 '(condition-case nil zz-lv (error 'void)))))))
(zz 21 (let ((zz-lv 'lex)) (funcall '(lambda () (zz-lexdbg 2 '(condition-case nil zz-lv (error 'void)))))))
(zz 22 (let ((zz-lv 'lex)) (funcall '(lambda () (zz-lexdbg 3 '(condition-case nil zz-lv (error 'void)))))))
(zz 23 (eval '(funcall (lambda () (zz-lexdbg 1 '(let ((zz-q 1)) (boundp 'zz-q))))) nil))
(zz 24 (eval '(let ((zz-dynv 5)) (zz-lexdbg 1 '(list zz-dynv (boundp 'zz-dynv)))) nil))
(zz 25 (eval '(let ((tab-width 5)) (zz-lexdbg 2 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))) nil))
(zz 26 (let ((tab-width 5)) (zz-lexdbg 2 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))))
(zz 27 (let ((tab-width 5)) (funcall (lambda () (zz-lexdbg 3 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))))))
(zz 28 (funcall (lambda (tab-width) (zz-lexdbg 1 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))) 3))
(zz 29 (funcall '(lambda (tab-width) (zz-lexdbg 1 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))) 3))
(zz 30 (funcall '(lambda (tab-width) (zz-lexdbg 2 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))) 3))
(zz 31 (funcall '(lambda (tab-width) (zz-lexdbg 3 '(with-temp-buffer (insert "\t") (list tab-width (current-column))))) 3))
(zz 32 (let ((zz-lv 'lex)) (funcall (lambda (a) (mapcar (lambda (x) (if (consp x) (car x) x)) (zz-lexdbg 1 '(backtrace--locals 1)))) 1)))
(zz 33 (let ((zz-lv 'lex)) (funcall (lambda (a) (list zz-lv (backtrace--locals 1))) 1)))
(zz 34 (let ((zz-lv 'lex)) (funcall (lambda (a) (list zz-lv (backtrace--locals 2))) 1)))
(zz 35 (let ((zz-lv 'lex)) (funcall (lambda (a) (list zz-lv (backtrace--locals 3))) 1)))
(zz 36 (let ((tab-width 3)) (funcall (lambda (a) (list (backtrace--locals 1) (backtrace--locals 2) (backtrace--locals 3))) 1)))
(zz 37 (funcall '(lambda (zz-da) (list (backtrace--locals 1) (backtrace--locals 2))) 1))
(zz 38 (funcall (lambda (zz-la) (let ((zz-l2 2) (tab-width 4)) (list zz-la (backtrace--locals 1) (backtrace--locals 2)))) 1))
;; --- Flet's Fmemq over a lexical environment that is no list
(zz 39 (eval '(let ((zz-x 3)) zz-x) '((zz-y . 1) . 2)))
(zz 40 (let ((al (list (cons 'zz-y 1)))) (setcdr al al) (car (condition-case e (eval '(let ((zz-q 1)) (boundp 'zz-q)) al) (error e)))))
(zz 41 (eval '(let* ((zz-x 3)) zz-x) '((zz-y . 1) . 2)))
;; --- a lambda's parameter named like a special variable is specbound
(defvar zz-r nil)
(zz 42 (funcall (lambda (default-directory) (list default-directory (equal (expand-file-name "x") (expand-file-name "x" (symbol-value 'default-directory))) (file-relative-name "/zz/a"))) "/zz/"))
(zz 43 (funcall (lambda (default-directory) (with-temp-buffer (list default-directory (equal (symbol-value 'default-directory) default-directory)))) "/zz/"))
(zz 44 (funcall (lambda (default-directory) (with-temp-buffer (call-process "pwd" nil t) (equal (buffer-string) "/\n"))) "/"))
(zz 45 (funcall (lambda (standard-output) (princ "to-stdout-or-lexical") (terpri) standard-output) 'ignore))
(zz 46 (funcall (lambda (standard-output) (with-output-to-string (princ "inner"))) 'ignore))
(zz 47 (funcall (lambda (buffer-file-name) (list buffer-file-name (buffer-file-name) (symbol-value 'buffer-file-name))) "/zz/f"))
(zz 48 (funcall (lambda (buffer-read-only) (with-temp-buffer (insert "x") (list buffer-read-only (buffer-string)))) t))
(zz 49 (funcall (lambda (inhibit-read-only) (with-temp-buffer (setq buffer-read-only t) (condition-case e (insert "x") (error (car e))))) t))
(zz 50 (funcall (lambda (case-fold-search) (with-temp-buffer (insert "abc") (goto-char 1) (list (search-forward "B" nil t) (looking-back "A" 1) (char-equal ?a ?A)))) nil))
(zz 51 (funcall (lambda (print-length print-level) (list (format "%S" '(1 2 3 (4 (5)))) (prin1-to-string '(1 2 3)) (with-output-to-string (print '(1 2 3))) (error-message-string '(error "x" (1 2 3))))) 1 1))
(zz 52 (funcall (lambda (print-escape-newlines print-escape-nonascii print-escape-multibyte) (prin1-to-string "a\né")) t t t))
(zz 53 (funcall (lambda (float-output-format) (list (format "%s" 1.5) (number-to-string 1.5) (prin1-to-string 1.5))) "%.3f"))
(zz 54 (funcall (lambda (text-quoting-style) (list (format-message "`a'") (substitute-quotes "`a'") (error-message-string '(void-variable x)))) 'grave))
(zz 55 (funcall (lambda (tab-width indent-tabs-mode) (with-temp-buffer (insert "\t") (indent-to 20) (list (current-column) (buffer-string) (current-indentation)))) 2 nil))
(zz 56 (funcall (lambda (fill-column left-margin) (with-temp-buffer (insert "aaa bbb ccc ddd eee") (fill-region 1 (point-max)) (buffer-string))) 8 2))
(zz 57 (funcall (lambda (major-mode mode-name) (with-temp-buffer (list major-mode mode-name (symbol-value 'major-mode)))) 'zz-mode "Zz"))
(zz 58 (funcall (lambda (load-path) (list (length load-path) (stringp (locate-library "subr")))) nil))
(zz 59 (funcall (lambda (features) (list features (featurep 'subr-x) (require 'subr-x))) nil))
(zz 60 (funcall (lambda (obarray) (list (intern-soft "car") (symbolp (intern "zz-lam-new")) (read "car"))) (obarray-make)))
(zz 61 (funcall (lambda (process-environment) (list (getenv "ZZ_LAM") (with-temp-buffer (call-process "sh" nil t nil "-c" "echo ${ZZ_LAM:-unset}") (buffer-string)))) '("ZZ_LAM=lex")))
(zz 62 (funcall (lambda (exec-path) (stringp (executable-find "sh"))) nil))
(zz 63 (funcall (lambda (coding-system-for-read coding-system-for-write) (let ((f (make-temp-file "zz"))) (unwind-protect (progn (with-temp-buffer (insert "é") (write-region nil nil f nil 'silent)) (list (file-attribute-size (file-attributes f)) (with-temp-buffer (insert-file-contents f) (buffer-string)))) (delete-file f)))) 'latin-1 'latin-1))
(zz 64 (funcall (lambda (buffer-file-coding-system enable-multibyte-characters) (with-temp-buffer (list buffer-file-coding-system enable-multibyte-characters (multibyte-string-p (buffer-string)) (symbol-value 'enable-multibyte-characters)))) 'utf-16 nil))
(zz 65 (funcall (lambda (system-time-locale) (format-time-string "%a %b" 0 t)) "fr_FR.UTF-8"))
(zz 66 (funcall (lambda (completion-ignore-case completion-regexp-list) (list (try-completion "A" '("abc" "abd")) (all-completions "a" '("abc" "abd")) (test-completion "ABC" '("abc")))) t '("d$")))
(zz 67 (funcall (lambda (inhibit-quit quit-flag) (list inhibit-quit quit-flag (symbol-value 'inhibit-quit) (symbol-value 'quit-flag))) t nil))
(zz 68 (funcall (lambda (debug-on-error) (condition-case e (car 1) (error (car e)))) t))
(zz 69 (funcall (lambda (gc-cons-threshold gc-cons-percentage) (garbage-collect) (list gc-cons-threshold (= gc-cons-threshold (symbol-value 'gc-cons-threshold)))) 1 0.9))
(zz 70 (funcall (lambda (max-lisp-eval-depth) (list max-lisp-eval-depth (> (symbol-value 'max-lisp-eval-depth) 100))) 10))
(zz 71 (funcall (lambda (last-command this-command) (call-interactively 'ignore) (list last-command this-command (symbol-value 'this-command))) 'lc 'tc))
(zz 72 (funcall (lambda (unread-command-events) (list unread-command-events (input-pending-p))) '(?a)))
(zz 73 (funcall (lambda (deactivate-mark mark-active) (with-temp-buffer (insert "x") (list deactivate-mark mark-active (symbol-value 'deactivate-mark)))) 'lex 'lex2))
(zz 74 (funcall (lambda (buffer-undo-list) (with-temp-buffer (buffer-enable-undo) (insert "x") (list buffer-undo-list (consp (symbol-value 'buffer-undo-list))))) 'lex))
(zz 75 (funcall (lambda (parse-sexp-ignore-comments parse-sexp-lookup-properties) (with-temp-buffer (emacs-lisp-mode) (insert "(a ; )\n b)") (goto-char 1) (condition-case nil (progn (forward-sexp) (point)) (error 'err)))) nil nil))
(zz 76 (funcall (lambda (search-spaces-regexp) (list (string-match "a b" "a   b") (with-temp-buffer (insert "a   b") (goto-char 1) (re-search-forward "a b" nil t)))) "[ ]+"))
(zz 77 (funcall (lambda (inhibit-changing-match-data) (string-match "a" "a") (match-data)) t))
(zz 78 (funcall (lambda (data-directory doc-directory) (list (stringp (documentation 'car)) data-directory)) "/zz/" "/zz/"))
(zz 79 (funcall (lambda (load-in-progress load-file-name) (list load-in-progress (symbol-value 'load-in-progress) (equal load-file-name (symbol-value 'load-file-name)))) 'lex "lexname"))
(zz 80 (funcall (lambda (lexical-binding) (list lexical-binding (symbol-value 'lexical-binding) (eval '(let ((zz-q 1)) (boundp 'zz-q)) lexical-binding) (aref (lambda (x) x) 2))) nil))
(zz 81 (funcall (lambda (lexical-binding) (with-temp-buffer (insert "(setq zz-r (let ((zz-q 1)) (boundp 'zz-q)))") (eval-buffer) (list lexical-binding zz-r))) nil))
(zz 82 (funcall (lambda (noninteractive) (list noninteractive (symbol-value 'noninteractive))) nil))
(zz 83 (funcall (lambda (features load-history) (provide 'zz-lam-feat) (list features load-history (featurep 'zz-lam-feat))) 'lex 'lex2))
(zz 84 (funcall (lambda (values) (eval-expression 5) (list values (car (symbol-value 'values)))) 'lex))
(zz 85 (funcall (lambda (temporary-file-directory) (let ((f (make-temp-file "zz"))) (prog1 (list temporary-file-directory (file-exists-p f)) (delete-file f)))) "/nonexistent-zz/"))
(zz 86 (funcall (lambda (inhibit-message message-log-max) (message "zz-lam-msg") (current-message)) t nil))
(zz 87 (funcall (lambda (window-system initial-window-system) (list window-system (display-graphic-p) (framep (selected-frame)))) 'x 'x))
(zz 88 (funcall (lambda (kill-ring interprogram-cut-function) (with-temp-buffer (insert "abc") (kill-region 1 3) (list kill-ring (car (symbol-value 'kill-ring))))) 'lex nil))
(zz 89 (funcall (lambda (minibuffer-history history-length) (condition-case e (read-string "p: ") (error (car e)))) 'lex 0))
(zz 90 (funcall (lambda (auto-save-default make-backup-files create-lockfiles) (let ((f (make-temp-file "zz"))) (unwind-protect (with-current-buffer (find-file-noselect f) (insert "x") (let ((inhibit-message t)) (save-buffer)) (prog1 (list (buffer-modified-p) (file-exists-p (concat f "~"))) (kill-buffer))) (delete-file f) (ignore-errors (delete-file (concat f "~")))))) nil nil nil))"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_native_function_that_takes_a_vector_is_called_as_funcall_subr_calls_it() {
    // A native-compiled function with lexical binding and `&rest' is a
    // subr whose maximum is MANY (comp.c:make_subr): eval_sub's SUBRP
    // branch checks its minimum before any argument is evaluated,
    // evaluates the counted arguments into a vector that stops where the
    // list ends, and calls `aMANY (argnum, vals)'; Ffuncall, Fapply and
    // Bcall reach it through funcall_subr.  `ignore', `always',
    // `apply-partially', `error' and `user-error' are such functions in
    // the image.  The same forms through each entry, with every count up
    // to and past the eight eval_sub keeps beside its frame, an argument
    // list cut short or grown while an argument evaluates, collections
    // while the vector waits and while the callee runs, signals and
    // throws through the call, the frame a handler sees, the debugger at
    // the call and at its exit (the function cell read after it, so that
    // a definition the debugger changes is the one called), a thread's own
    // first call, and the depth limit met inside.
    let corpus = Corpus::new();
    let program = corpus.write(
        "many-native.el",
        r##";;; -*- lexical-binding: t -*-
;; Calls of native-compiled functions that take their arguments as a
;; vector (MANY): from the interpreter, funcall, apply, byte code and a
;; thread, compared with GNU's answers.
(defvar zz-many-n 0)
(defmacro zz-many-probe (&rest body)
  `(progn (setq zz-many-n (1+ zz-many-n))
          (princ (format "%d: %S\n" zz-many-n
                         (condition-case e (progn ,@body) (t (list 'signal e)))))))
(zz-many-probe (list (subrp (symbol-function 'ignore)) (subr-arity (symbol-function 'ignore))
                (subr-arity (symbol-function 'apply-partially))
                (subr-arity (symbol-function 'user-error))
                (subr-arity (symbol-function 'always))))
(zz-many-probe (ignore))
(zz-many-probe (ignore 1))
(zz-many-probe (ignore 1 2 3 4 5 6 7 8))
(zz-many-probe (ignore 1 2 3 4 5 6 7 8 9))
(zz-many-probe (always))
(zz-many-probe (always 1 2 3))
(zz-many-probe (funcall (apply-partially 'list)))
(zz-many-probe (funcall (apply-partially 'list 1)))
(zz-many-probe (funcall (apply-partially 'list 1 2 3 4 5 6 7)))
(zz-many-probe (funcall (apply-partially 'list 1 2 3 4 5 6 7 8)))
(zz-many-probe (funcall (apply-partially 'list 1 2 3 4 5 6 7 8 9 10 11 12)))
(zz-many-probe (apply-partially))
(zz-many-probe (user-error))
(zz-many-probe (user-error "boom %d" 7))
(zz-many-probe (user-error "boom %d %S %S %S %S %S %S %S %S" 1 2 3 4 5 6 7 8 9))
(zz-many-probe (error "plain %S" '(a b)))
(zz-many-probe (ignore 1 (car 1) (setq zz-many-n (+ zz-many-n 100))))
(zz-many-probe (apply-partially 'list 1 . 2))
(zz-many-probe (funcall 'ignore 1 2))
(zz-many-probe (funcall 'apply-partially))
(zz-many-probe (funcall #'user-error))
(zz-many-probe (apply 'ignore '(1 2 3)))
(zz-many-probe (funcall (apply #'apply-partially 'list (number-sequence 1 20))))
(zz-many-probe (apply #'user-error nil))
(zz-many-probe (mapcar #'always '(1 2 3)))
(zz-many-probe (mapcar (apply-partially #'apply-partially 'list 0) '(1 2)))
;; From byte code.
(zz-many-probe (funcall (funcall (byte-compile (lambda () (apply-partially 'list 1 2))))))
(zz-many-probe (funcall (byte-compile (lambda () (list (ignore 1 2 3) (always) (always 1 2 3 4 5 6 7 8 9))))))
(zz-many-probe (funcall (byte-compile (lambda () (user-error "from bc %d" 3)))))
(zz-many-probe (funcall (byte-compile (lambda (f) (funcall f))) 'apply-partially))
;; The argument list cut short while an argument evaluates: eval_sub's
;; vector stops at the list's end.
(defvar zz-many-form nil)
(zz-many-probe (setq zz-many-form (list 'apply-partially ''list '(progn (setcdr (nthcdr 3 zz-many-form) nil) 1) 2 3))
          (funcall (eval zz-many-form t)))
(zz-many-probe (setq zz-many-form (list 'apply-partially ''list '(progn (setcdr (nthcdr 3 zz-many-form) nil) 1) 2 3 4 5 6 7 8 9 10))
          (funcall (eval zz-many-form t)))
(zz-many-probe (setq zz-many-form (list 'user-error '(progn (setcdr zz-many-form nil) "gone")))
          (eval zz-many-form t))
;; The list grown while an argument evaluates: the count was taken before.
(zz-many-probe (setq zz-many-form (list 'apply-partially ''list '(progn (nconc zz-many-form (list 8 9)) 1) 2))
          (funcall (eval zz-many-form t)))
;; Collections while arguments wait and while the callee runs.
(zz-many-probe (funcall (apply-partially 'list (copy-sequence "abc") (progn (garbage-collect) 1)
                                    (make-list 3 'x) (progn (garbage-collect) 2))))
(zz-many-probe (let ((r nil))
            (dotimes (i 2000)
              (setq r (funcall (apply-partially 'list (make-string 10 ?a) i (list i)))))
            r))
;; Nested: a native MANY function that calls the interpreter, which
;; calls another.
(zz-many-probe (funcall (apply-partially (lambda (&rest xs) (list (apply #'always xs) (ignore xs) xs)) 1 2)))
;; Signals and throws through the call.
(zz-many-probe (catch 'm2 (funcall (apply-partially (lambda (&rest xs) (throw 'm2 xs)) 1 2) 3)))
(zz-many-probe (condition-case e (funcall (apply-partially #'user-error "in %s") 'callee) (user-error (list 'caught e))))
;; The frame a handler sees: the function and its evaluated arguments.
(zz-many-probe (let (frame)
            (condition-case nil
                (handler-bind ((error (lambda (_)
                                        (setq frame (seq-find (lambda (f) (eq (nth 1 f) 'user-error))
                                                              (backtrace-frames))))))
                  (user-error "frame %d" (+ 1 2)))
              (error nil))
            frame))
(zz-many-probe (let (frame)
            (condition-case nil
                (handler-bind ((error (lambda (_)
                                        (setq frame (seq-find (lambda (f) (eq (nth 1 f) 'ignore))
                                                              (backtrace-frames))))))
                  (ignore 1 (car 2)))
              (error nil))
            frame))
;; The debugger entered at the call (debug-on-next-call) and at its exit.
(zz-many-probe (let ((seen nil))
            (let ((debugger (lambda (&rest args) (push (list (car args) (cadr args)) seen) nil)))
              (setq debug-on-next-call t)
              (always 1 2))
            (setq debug-on-next-call nil)
            (nreverse seen)))
;; The function cell is read after the debugger entered at the call
;; (eval_sub's do_debug_on_call): the definition it left is the one called.
(defun zz-many-new (&rest xs) (list 'new xs))
(defmacro zz-many-redefined (form)
  `(zz-many-probe (let ((orig (symbol-function ',(car form))))
               (unwind-protect
                   (let ((debugger (lambda (&rest args)
                                     (if (eq (car args) 'exit) (cadr args)
                                       (fset ',(car form) #'zz-many-new) nil))))
                     (setq debug-on-next-call t)
                     ,form)
                 (setq debug-on-next-call nil)
                 (fset ',(car form) orig)))))
(zz-many-redefined (always 1 2))
(zz-many-redefined (always 1 2 3 4 5 6 7 8 9))
(zz-many-redefined (user-error "x %d" 1))
(zz-many-probe (let ((orig (symbol-function 'always)))
            (unwind-protect
                (let ((debugger (lambda (&rest args)
                                  (if (eq (car args) 'exit) (cadr args)
                                    (fmakunbound 'always) nil))))
                  (setq debug-on-next-call t)
                  (always 1 2))
              (setq debug-on-next-call nil)
              (fset 'always orig))))
;; A thread's own outermost call.
(zz-many-probe (let ((r nil))
            (thread-join (make-thread (lambda () (setq r (list (ignore 1 2) (always 3)
                                                              (funcall (apply-partially 'list 4 5)))))))
            r))
;; Deep recursion through the call.
(zz-many-probe (let ((max-lisp-eval-depth 400))
            (defun zz-many-deep (n) (if (= n 0) 0 (1+ (funcall (apply-partially #'zz-many-deep (1- n))))))
            (zz-many-deep 60)))
(zz-many-probe (let ((max-lisp-eval-depth 100))
            (defun zz-many-deeper (n) (always (zz-many-deeper (1+ n))))
            (car (condition-case e (zz-many-deeper 0) (error e)))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn native_code_calls_byte_code_through_funcall_as_ffuncall_does() {
    // Native code's `funcall' is Ffuncall itself (its relocation entry):
    // maybe_quit, the depth, record_in_backtrace, debug_on_next_call and
    // maybe_gc, then funcall_general, funcall_lambda and exec_byte_code
    // for a byte-code callee, then the debugger at the exit of a marked
    // frame and the frame's pop (eval.c:Ffuncall, funcall_lambda).  The
    // same calls of byte-code functions from native code, compared with
    // GNU's answers: each arity and its errors, throws and signals
    // through the call, the frames the callee and a handler-bind handler
    // see, the debugger at the call and at its exit, collections inside
    // the callee, a callee that redefines itself, the depth limit met
    // with native code and byte code calling each other, and a
    // dynamic-binding callee.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-funcall-byte-code.el",
        r##";;; -*- lexical-binding: t -*-
;; Native code's funcall of byte-code functions.
(defvar zz-n 0)
(defvar zz-log nil)
(defmacro zz-probe (&rest body)
  `(progn (setq zz-n (1+ zz-n))
          (princ (format "%d: %S\n" zz-n
                         (condition-case e (progn ,@body) (t (list 'signal e)))))))
(define-error 'zz-error "zz error")
;; Native callers.
(defun zz-nat-0 (f) (funcall f))
(defun zz-nat-1 (f x) (funcall f x))
(defun zz-nat-2 (f x y) (funcall f x y))
(defun zz-nat-3 (f x y z) (funcall f x y z))
(defun zz-nat-catch (f tag v) (catch tag (funcall f tag v)))
(defun zz-nat-cc (f x) (condition-case e (funcall f x) (zz-error (list 'caught e))))
(defun zz-nat-dnc (f x) (setq debug-on-next-call t) (funcall f x))
(defun zz-nat-twice (f x) (list (funcall f x) (funcall f x)))
(dolist (f '(zz-nat-0 zz-nat-1 zz-nat-2 zz-nat-3 zz-nat-catch zz-nat-cc zz-nat-dnc zz-nat-twice))
  (native-compile f))
;; Byte-code callees.
(defun zz-bc-id (x) x)
(defun zz-bc-opt (a &optional b) (list a b))
(defun zz-bc-rest (a &rest r) (list a r))
(defun zz-bc-throw (tag v) (throw tag (list 'thrown v)))
(defun zz-bc-signal (x) (signal 'zz-error (list x)))
(defun zz-bc-frames (x)
  (list x (backtrace-frame 0 'zz-bc-frames) (backtrace-frame 1 'zz-bc-frames)))
(defun zz-bc-mark (x) (backtrace-debug 1 t) (list 'marked x))
(defun zz-bc-gc (x)
  (let ((l (make-list 1000 x)))
    (garbage-collect)
    (let ((v (make-vector 100 x))) (garbage-collect) (list (length l) (aref v 99) x))))
(defun zz-bc-redefine (x)
  (fset 'zz-bc-redefine (lambda (y) (list 'new y)))
  (list 'old x))
(defun zz-bc-depth (f n)
  (setq zz-n-depth (1+ zz-n-depth))
  (zz-nat-2 f f n))
(defvar zz-n-depth 0)
(defun zz-bc-hb (x) (signal 'zz-error (list x)))
(dolist (f '(zz-bc-id zz-bc-opt zz-bc-rest zz-bc-throw zz-bc-signal zz-bc-frames zz-bc-mark
             zz-bc-gc zz-bc-redefine zz-bc-depth zz-bc-hb))
  (byte-compile f))
(zz-probe (list (native-comp-function-p (symbol-function 'zz-nat-1))
                (byte-code-function-p (symbol-function 'zz-bc-id))))
;; The call, by symbol and by the function itself.
(zz-probe (zz-nat-1 'zz-bc-id 'foo))
(zz-probe (zz-nat-1 (symbol-function 'zz-bc-id) 'foo))
(zz-probe (zz-nat-1 #'zz-bc-opt 1))
(zz-probe (zz-nat-2 #'zz-bc-opt 1 2))
(zz-probe (zz-nat-3 #'zz-bc-rest 1 2 3))
(zz-probe (zz-nat-1 #'zz-bc-rest 1))
;; Wrong numbers of arguments.
(zz-probe (zz-nat-0 #'zz-bc-id))
(zz-probe (zz-nat-2 #'zz-bc-id 1 2))
(zz-probe (zz-nat-3 #'zz-bc-opt 1 2 3))
(zz-probe (zz-nat-0 (symbol-function 'zz-bc-opt)))
;; A throw to native code's catch, a signal to its condition-case.
(zz-probe (zz-nat-catch #'zz-bc-throw 'zz-tag 7))
(zz-probe (zz-nat-cc #'zz-bc-signal 5))
(zz-probe (zz-nat-1 #'zz-bc-signal 6))
;; The frames the callee sees.
(zz-probe (zz-nat-1 #'zz-bc-frames 42))
(zz-probe (zz-nat-1 (symbol-function 'zz-bc-frames) 43))
;; The debugger at the call's exit, and at the next call.
(zz-probe (let ((debugger (lambda (&rest args) (push args zz-log) (list 'debugger args)))
                (zz-log nil))
            (list (zz-nat-1 #'zz-bc-mark 1) zz-log)))
(zz-probe (let ((debugger (lambda (&rest args) (push (car args) zz-log) (if (eq (car args) 'exit) (list 'exit-value (cadr args)) nil)))
                (zz-log nil))
            (list (zz-nat-dnc #'zz-bc-id 2) debug-on-next-call (reverse zz-log))))
;; Collections inside the callee.
(zz-probe (zz-nat-1 #'zz-bc-gc 'g))
(zz-probe (let ((gc-cons-threshold 10000)) (zz-nat-1 #'zz-bc-gc (list 'h))))
;; A callee that replaces its own definition.
(zz-probe (zz-nat-twice 'zz-bc-redefine 3))
;; The depth limit, native code and byte code calling each other.
(zz-probe (let ((max-lisp-eval-depth 200))
            (setq zz-n-depth 0)
            (list (condition-case e (zz-nat-2 #'zz-bc-depth #'zz-bc-depth 0) (error (car e)))
                  zz-n-depth)))
;; A dynamic-binding byte-code callee.
(defvar zz-dyn-reader (byte-compile (eval '(lambda (zzdyn) (list zzdyn (symbol-value 'zzdyn))) nil)))
(zz-probe (list (byte-code-function-p zz-dyn-reader) (aref zz-dyn-reader 0)))
(zz-probe (zz-nat-1 zz-dyn-reader 'dyn))
;; A handler-bind handler sees the callee's frame.
(zz-probe (let ((zz-log nil))
            (list (condition-case e
                      (handler-bind ((zz-error (lambda (err) (push (list err (backtrace-frame 0 'zz-bc-hb)) zz-log))))
                        (zz-nat-1 #'zz-bc-hb 9))
                    (zz-error (list 'caught e)))
                  zz-log)))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn native_code_calls_apply_as_fapply_does() {
    // Native code's `apply' is Fapply itself (its relocation entry): the
    // spread list counted by list_length (FOR_EACH_TAIL's cycle test and
    // its maybe_quit), Ffuncall at once for a list of no element or one,
    // and for two or more FUN, the first argument, read through its
    // function cell and indirect_function when that holds a symbol, and
    // the call of a SUBRP whose maximum exceeds the count and whose
    // minimum the count meets padded with nil (eval.c:Fapply), which
    // Ffuncall's frame shows.  The same calls from native code, compared
    // with GNU's answers: native, dynamic-binding native, byte-code and C
    // callees, the single argument whose FUN is the list itself, aliases
    // and fset's refusal of a cycle, the functions apply cannot call, the
    // spread list's shapes, and a quit pending while the list is counted.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-apply.el",
        r##";;; -*- lexical-binding: t -*-
;; Native code's apply.
(defvar zz-n 0)
(defvar zz-log nil)
(defmacro zz-probe (&rest body)
  `(progn (setq zz-n (1+ zz-n))
          (princ (format "%d: %S\n" zz-n
                         (condition-case e (progn ,@body) (t (list 'signal e)))))))
(defun zz-frame (name) (backtrace-frame 0 name))
;; Native callers.
(defun zz-nat-apply1 (l) (apply l))
(defun zz-nat-apply2 (f l) (apply f l))
(defun zz-nat-apply3 (f x l) (apply f x l))
(defun zz-nat-apply4 (f x y l) (apply f x y l))
(defun zz-nat-quit-apply (f l) (setq quit-flag t) (apply f l))
(dolist (f '(zz-nat-apply1 zz-nat-apply2 zz-nat-apply3 zz-nat-apply4 zz-nat-quit-apply))
  (native-compile f))
;; Callees: native, dynamic-binding native, byte code.
(defun zz-nat-opt (a &optional b c) (list a b c (zz-frame 'zz-nat-opt)))
(native-compile 'zz-nat-opt)
(let ((lexical-binding nil))
  (eval '(defun zz-nat-dyn (a &optional b c) (list a b c (zz-frame 'zz-nat-dyn))) nil))
(native-compile 'zz-nat-dyn)
(defun zz-bc-opt (a &optional b c) (list a b c (zz-frame 'zz-bc-opt)))
(byte-compile 'zz-bc-opt)
(defun zz-mapconcat-frame (_) (format "%S" (zz-frame 'mapconcat)))
(zz-probe (list (native-comp-function-p (symbol-function 'zz-nat-dyn))
                (subr-arity (symbol-function 'zz-nat-dyn))
                (subr-arity (symbol-function 'zz-nat-opt))
                (byte-code-function-p (symbol-function 'zz-bc-opt))))
;; Fapply pads with nil a SUBRP whose maximum exceeds the count and whose
;; minimum the count meets, when the spread list has two or more
;; elements; Ffuncall's frame shows the padding.
(zz-probe (zz-nat-apply2 #'zz-nat-opt '(1 2)))
(zz-probe (zz-nat-apply2 'zz-nat-opt '(1 2)))
(zz-probe (zz-nat-apply3 'zz-nat-opt 1 '(2)))
(zz-probe (zz-nat-apply4 'zz-nat-opt 1 2 nil))
(zz-probe (zz-nat-apply2 #'zz-nat-dyn '(1 2)))
(zz-probe (zz-nat-apply2 #'zz-bc-opt '(1 2)))
(zz-probe (zz-nat-apply2 #'mapconcat (list #'zz-mapconcat-frame '(a))))
(zz-probe (zz-nat-apply3 #'mapconcat #'zz-mapconcat-frame '((a))))
(zz-probe (zz-nat-apply2 #'mapconcat (list #'zz-mapconcat-frame '(a) "-")))
;; With a single argument, Fapply's FUN is the list itself, which no SUBRP
;; is: the call is not padded.
(zz-probe (zz-nat-apply1 (list #'mapconcat #'zz-mapconcat-frame '(a))))
(zz-probe (zz-nat-apply1 (list 'mapconcat #'zz-mapconcat-frame '(a))))
(zz-probe (zz-nat-apply2 #'aset (list (make-vector 2 0) 1)))
(zz-probe (zz-nat-apply2 #'substring '("abcd" 1)))
(zz-probe (zz-nat-apply2 #'list '(1 2 3)))
(zz-probe (zz-nat-apply4 #'list 1 2 '(3 4)))
;; The function through aliases; a cycle is refused by fset.
(defalias 'zz-alias1 'mapconcat)
(defalias 'zz-alias2 'zz-alias1)
(defun zz-alias-frame (_) (format "%S" (zz-frame 'zz-alias2)))
(zz-probe (zz-nat-apply2 'zz-alias2 (list #'zz-alias-frame '(a))))
(zz-probe (defalias 'zz-alias1 'zz-alias2))
(zz-probe (zz-nat-apply2 'zz-alias2 (list #'zz-alias-frame '(b))))
;; Functions apply cannot call.
(zz-probe (zz-nat-apply2 'when '(t 1)))
(zz-probe (zz-nat-apply2 'if '(t 1 2)))
(zz-probe (zz-nat-apply2 'zz-void '(1 2)))
(zz-probe (zz-nat-apply2 nil '(1 2)))
;; The spread list's shapes.
(zz-probe (zz-nat-apply1 nil))
(zz-probe (zz-nat-apply1 '(list 1 2)))
(zz-probe (zz-nat-apply2 #'list nil))
(zz-probe (zz-nat-apply3 #'list 1 '(2 . 3)))
(zz-probe (let ((l (list 1 2))) (setcdr (cdr l) l)
            (condition-case e (zz-nat-apply3 #'list 0 l) (error (car e)))))
;; A quit pending when apply counts the list.
(zz-probe (let ((zz-log nil))
            (condition-case nil
                (zz-nat-quit-apply (lambda (&rest a) (push a zz-log)) '(1 2 3))
              (quit (list 'quit zz-log)))))
(zz-probe (let ((zz-log nil))
            (condition-case nil
                (zz-nat-quit-apply (lambda (&rest a) (push a zz-log)) '(1))
              (quit (list 'quit zz-log)))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_dumped_window_is_a_dead_window_of_the_process_that_loads_the_dump() {
    // pdumper.c:dump_vectorlike writes PVEC_WINDOW with
    // dump_nilled_pseudovec: every Lisp field nil and the rest zero.  A
    // window that a variable of the dumped session held is therefore, in
    // the process started from the dump, a deleted window on no frame,
    // `#<window 0>', beside the windows window.c makes for that process's
    // first frame.  It is none of those -- both processes number their
    // first windows alike -- so the selected window of the new process
    // stays live, and every primitive answers for the dumped one as
    // window.c does for a window whose contents are nil: WINDOWP holds,
    // WINDOW_VALID_P and WINDOW_LIVE_P do not, and decode_valid_window
    // and decode_live_window signal.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dumped-window-probe.el",
        r#"(dolist (name '(zz-dumped-selected zz-dumped-root zz-dumped-mini))
  (let ((w (symbol-value name)))
    (princ (format "%s: %S\n" name
                   (list (windowp w) (window-live-p w) (window-valid-p w)
                         (type-of w) (cl-type-of w)
                         (condition-case e (window-buffer w) (error e))
                         (condition-case e (window-frame w) (error e))
                         (condition-case e (window-parent w) (error e))
                         (condition-case e (window-next-sibling w) (error e))
                         (condition-case e (window-prev-sibling w) (error e))
                         (condition-case e (window-top-child w) (error e))
                         (condition-case e (window-left-child w) (error e))
                         (condition-case e (window-parameter w 'x) (error e))
                         (condition-case e (window-parameters w) (error e))
                         (condition-case e (window-list-1 w t t) (error e))
                         (condition-case e (window-list nil nil w) (error e))
                         (condition-case e (next-window w) (error e))
                         (condition-case e (window-start w) (error e))
                         (condition-case e (window-point w) (error e))
                         (condition-case e (window-prev-buffers w) (error e))
                         (condition-case e (window-minibuffer-p w) (error e))
                         (condition-case e (window-dedicated-p w) (error e))
                         (condition-case e (select-window w) (error e))
                         (condition-case e (set-window-buffer w (current-buffer)) (error e))
                         (condition-case e (delete-window w) (error e))
                         (eq w (selected-window)) (equal w (selected-window))
                         (eq w (frame-root-window)) (eq w (minibuffer-window))
                         (prin1-to-string w))))))
(princ (format "shared: %S\n"
               (list (eq (car zz-dumped-list) (cadr zz-dumped-list))
                     (eq (car zz-dumped-list) zz-dumped-selected)
                     (eq zz-dumped-selected zz-dumped-mini))))
(garbage-collect)
;; The windows of this process are its own, and live.
(princ (format "live: %S\n"
               (list (window-live-p (selected-window)) (window-valid-p (selected-window))
                     (framep (window-frame)) (bufferp (window-buffer))
                     (eq (selected-window) (frame-root-window))
                     (window-live-p (minibuffer-window))
                     (length (window-list-1 nil t t))
                     (windowp (split-window))
                     (length (window-list-1 nil t t))
                     (windowp zz-dumped-selected) (window-live-p zz-dumped-selected)
                     (prin1-to-string zz-dumped-selected))))
"#,
    );
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-dumped-window.pdmp"))
            .display()
            .to_string();
        // loadup.el's load--fixup-all-elns needs both directories to fix
        // the session's native units up for the dump: it names each unit
        // relative to the binary's directory, which the process started
        // from the dump resolves physically, so both are given as their
        // true names (the oracle is reached through a link here).
        let dump = corpus.write(
            &format!("{name}-dump-window.el"),
            &format!(
                r#"(setq zz-dumped-selected (selected-window)
      zz-dumped-root (frame-root-window)
      zz-dumped-mini (minibuffer-window)
      zz-dumped-list (list (selected-window) (selected-window)))
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        )
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert!(
        expected.0.contains("#<window 0>"),
        "GNU prints the dumped window as nilled: {expected:?}"
    );
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for a dumped window"
    );
}

#[test]
fn a_dumped_session_s_buffer_local_c_variables_are_the_loading_process_s() {
    // search.c's Vcase_fold_search and syntax.c's
    // parse_sexp_lookup_properties are C variables: the process started
    // from a dump has them as its current buffer's bindings leave them
    // (here *scratch*'s own parse-sexp-lookup-properties, the dumped
    // default case-fold-search), and another buffer's own binding when
    // that one is current.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dumped-c-variables-probe.el",
        r#"(princ (format "%S\n"
               (list (buffer-name) case-fold-search parse-sexp-lookup-properties
                     (default-value 'case-fold-search)
                     (string-match "abc" "ABC")
                     (save-excursion (goto-char 1) (forward-word) (point))
                     (save-excursion (goto-char 1) (looking-at "\\w+") (match-end 0))
                     (with-current-buffer "zz-folding"
                       (list case-fold-search (save-excursion (goto-char 1) (search-forward "WORLD" nil t))))
                     (with-temp-buffer (list case-fold-search parse-sexp-lookup-properties
                                             (string-match "abc" "ABC")))
                     (progn (setq-default case-fold-search t) (string-match "abc" "ABC")))))
"#,
    );
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-dumped-c-variables.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-c-variables.el"),
            &format!(
                r#"(setq-default case-fold-search nil)
(with-current-buffer (get-buffer-create "zz-folding")
  (insert "Hello World")
  (setq-local case-fold-search t))
(setq-local parse-sexp-lookup-properties t)
(insert "a_b c")
(put-text-property 2 3 'syntax-table (string-to-syntax "w"))
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        )
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert!(
        expected.0.starts_with("(\"*scratch*\" nil t nil nil"),
        "GNU keeps the dumped default and *scratch*'s binding: {expected:?}"
    );
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for the dumped C variables"
    );
}

#[test]
fn a_dumped_sessions_evaluator_c_variables_and_nil_plist_are_the_images() {
    // pdumper.c dumps a forwarded symbol's C variable with it
    // (dump_fwd_obj, dump_fwd_int, dump_fwd_bool) and a buffer's local
    // bindings with the buffer: the process started from the dump has the
    // dumped values of the evaluator's C variables and acts on them (a
    // property read through overriding-plist-environment, the nesting
    // limit), a dumped buffer's own bindings while it is current, the
    // plists of nil and t, and a private obarray with its symbol.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dumped-evaluator-variables-probe.el",
        r#"(defalias 'r0-rec (lambda (k) (if (> k 0) (1+ (r0-rec (1- k))) 0)))
(princ (format "%S\n"
  (list throw-on-input overriding-plist-environment (get 'r0-sym 'r0-prop)
        max-lisp-eval-depth (condition-case e (r0-rec 1300) (error (car e)))
        undo-inhibit-record-point attempt-orderly-shutdown-on-fatal-signal
        inhibit-quit quit-flag debug-on-next-call symbols-with-pos-enabled
        (with-current-buffer "r0-dump"
          (list inhibit-quit max-lisp-eval-depth (get 'r0-sym 'r0-prop)
                (condition-case e (r0-rec 400) (error (car e)))))
        (default-value 'max-lisp-eval-depth) (get nil 'r0-dumped) (get t 'r0-dumped)
        (obarrayp r0-obarray) (symbol-name (intern-soft "r0-private" r0-obarray))
        (intern-soft "r0-private"))))
"#,
    );
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-dumped-evaluator-variables.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-evaluator-variables.el"),
            &format!(
                r#"(setq throw-on-input 'dumped
      overriding-plist-environment '((r0-sym r0-prop 5))
      max-lisp-eval-depth 1234
      undo-inhibit-record-point t
      attempt-orderly-shutdown-on-fatal-signal nil)
(put nil 'r0-dumped 'on-nil)
(put t 'r0-dumped 'on-t)
(defvar r0-obarray (obarray-make))
(intern "r0-private" r0-obarray)
(with-current-buffer (get-buffer-create "r0-dump")
  (setq-local inhibit-quit 'local-dumped)
  (setq-local max-lisp-eval-depth 321)
  (setq-local overriding-plist-environment '((r0-sym r0-prop 6))))
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        )
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert!(
        expected
            .0
            .starts_with("(dumped ((r0-sym r0-prop 5)) 5 1234 excessive-lisp-nesting t nil"),
        "GNU keeps the dumped C variables: {expected:?}"
    );
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for the dumped evaluator C variables"
    );
}

#[test]
fn a_c_variable_makunbound_detached_stays_plain_in_the_image_as_gnu() {
    // pdumper.c dumps a symbol's redirect as it is: one makunbound made
    // SYMBOL_PLAINVAL (data.c:set_internal) and setq gave a value is a
    // plain symbol in the process started from the dump, with that value,
    // and its C variable is the one the dump has: a DEFVAR_LISP's is
    // staticpro'd and dumped, a DEFVAR_INT's or DEFVAR_BOOL's is dumped
    // only through a forwarded symbol and is zero.  So the twelve
    // evaluator C variables and a KBOARD one, after the load: their
    // values, and what C does with its own (no quit pending, no property
    // from overriding-plist-environment, the nesting limit, no debugger
    // call, eq of a positioned symbol, the undo list, case folding, a
    // syntax-table property); and load-path alone, which startup and the
    // probe's load read.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "detached-c-variables-probe.el",
        r#"(defvar pd-n 0)
(defalias 'pd-rec (lambda () (setq pd-n (1+ pd-n)) (pd-rec)))
(defalias 'pd-nop (lambda (x) x))
(princ (format "%S\n"
  (list
   (mapcar (lambda (v) (list v (boundp v) (and (boundp v) (symbol-value v))))
           '(quit-flag inhibit-quit throw-on-input overriding-plist-environment
             max-lisp-eval-depth debug-on-next-call symbols-with-pos-enabled
             undo-inhibit-record-point attempt-orderly-shutdown-on-fatal-signal
             case-fold-search parse-sexp-lookup-properties last-command))
   (condition-case nil (progn (pd-nop 1) 'no-quit) (quit 'quit))
   (get 'pd-sym 'pd-prop)
   (progn (setq pd-n 0) (condition-case e (pd-rec) (error (list (car e) pd-n))))
   (let* ((dlog nil) (debugger (lambda (&rest args) (push (car args) dlog) nil)))
     (pd-nop 1) dlog)
   (eq (read-positioning-symbols "pm-foo") 'pm-foo)
   (with-temp-buffer
     (buffer-enable-undo) (insert "abc") (undo-boundary) (goto-char 2) (insert "x")
     (length buffer-undo-list))
   (string-match "abc" "ABC")
   (with-temp-buffer (insert "(ab)") (put-text-property 1 2 'syntax-table (string-to-syntax "."))
     (scan-sexps 1 1))
   (condition-case nil (let ((inhibit-quit t)) (setq quit-flag t) (prog1 'held (setq quit-flag nil)))
     (quit 'quit)))))
"#,
    );
    let run = |binary: &Path, name: &str, detached: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-detached.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-detached.el"),
            &format!(
                r#"(dolist (entry '{detached})
  (makunbound (car entry))
  (set (car entry) (cdr entry)))
(put 'pd-sym 'pd-prop 1)
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        let (stdout, _, status) = corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        );
        (stdout, status)
    };
    let detached = "((quit-flag . pd-x) (inhibit-quit . pd-x) (throw-on-input . pd-x)
                     (overriding-plist-environment . ((pd-sym pd-prop 9)))
                     (max-lisp-eval-depth . 300) (debug-on-next-call . pd-x)
                     (symbols-with-pos-enabled . t) (undo-inhibit-record-point . t)
                     (attempt-orderly-shutdown-on-fatal-signal . nil)
                     (case-fold-search . nil) (parse-sexp-lookup-properties . t)
                     (last-command . pd-x))";
    let expected = run(&oracle(), "gnu", detached);
    assert_eq!(expected.1, Some(0), "GNU's probe failed: {expected:?}");
    assert!(
        expected.0.contains(") no-quit 1 (excessive-lisp-nesting "),
        "GNU keeps the symbols plain and the C variables its own: {expected:?}"
    );
    assert_eq!(
        run(emaxx(), "emaxx", detached),
        expected,
        "Emaxx (left) and GNU (right) differ for the detached C variables"
    );
    let load_path = "((load-path . (\"/pd-lp\")))";
    let expected = run(&oracle(), "gnu-load-path", load_path);
    assert_eq!(
        run(emaxx(), "emaxx-load-path", load_path),
        expected,
        "Emaxx (left) and GNU (right) differ for a detached load-path"
    );
}

#[test]
fn dump_emacs_portable_refuses_threads_mutexes_and_configurations_as_gnu() {
    // pdumper.c:dump_vectorlike signals "unsupported object type in
    // dump" for a mutex, a condition variable, a window configuration
    // and a thread other than the main one, each held by a variable when
    // dump-emacs-portable runs; each refusal leaves the session able to
    // try the next.  The rest of each message (GNU's pseudovector type
    // number) is not compared.
    let corpus = Corpus::new();
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-refused.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-refused.el"),
            &format!(
                r#"(defvar r0-held nil)
(princ (format "%S\n"
  (mapcar (lambda (make)
            (setq r0-held (funcall make))
            (prog1 (condition-case e
                       (let ((load--bin-dest-dir (file-truename invocation-directory))
                             (load--eln-dest-dir (file-truename source-directory)))
                         (dump-emacs-portable "{image}") 'dumped)
                     (error (list (car e)
                                  (string-prefix-p "unsupported object type in dump: "
                                                   (cadr e)))))
              (setq r0-held nil)))
          (list (lambda () (make-mutex "r0"))
                (lambda () (make-condition-variable (make-mutex)))
                (lambda () (current-window-configuration))
                (lambda () (let ((th (make-thread #'ignore))) (thread-join th) th))))))
"#
            ),
        );
        let (stdout, _, status) = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        (stdout.lines().last().unwrap_or("").to_owned(), status)
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(
        expected,
        (
            "((error t) (error t) (error t) (error t))".to_owned(),
            Some(0)
        ),
        "GNU refuses each object"
    );
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for the refused dumps"
    );
}

#[test]
fn dumped_buffers_keep_their_text_tables_and_indirect_family() {
    // pdumper.c:dump_buffer writes a live buffer with its text, point,
    // local variables (a buffer-local case-fold-search among them), its
    // syntax and case tables and its base_buffer; the process started
    // from the dump has those buffers, the dumped *scratch* current and
    // in the first window (window.c:init_window_once_for_pdumper), and an
    // indirect buffer that shares its base's text and markers again.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dumped-buffers-probe.el",
        r#"(dolist (name '(zz-scratch zz-base zz-indirect zz-window-buffer))
  (let ((b (symbol-value name)))
    (princ (format "%s: %S\n" name
                   (list (bufferp b) (buffer-live-p b) (buffer-name b)
                         (buffer-base-buffer b)
                         (with-current-buffer b (buffer-string))
                         (eq b (current-buffer)) (and (memq b (buffer-list)) t))))))
(princ (format "window: %S\n"
               (list (buffer-name (window-buffer)) (eq (window-buffer) zz-scratch)
                     (eq (get-buffer "*scratch*") zz-scratch)
                     (eq (current-buffer) zz-scratch))))
(princ (format "list: %S\n"
               (seq-remove (lambda (name) (string-prefix-p " *load*" name))
                           (mapcar #'buffer-name (buffer-list)))))
(with-current-buffer zz-base
  (princ (format "base: %S\n"
                 (list case-fold-search (local-variable-p 'case-fold-search)
                       (string (char-syntax ?_)) (downcase ?X) (upcase ?y)
                       (save-excursion (goto-char 1) (search-forward "text" nil t))
                       (point)))))
(with-current-buffer zz-indirect
  (princ (format "indirect: %S\n"
                 (list case-fold-search (string (char-syntax ?_)) (downcase ?X)
                       (point) (marker-buffer zz-marker) (marker-position zz-marker)
                       (save-excursion (goto-char 1) (search-forward "text" nil t)))))
  (goto-char 1)
  (insert "!"))
(princ (format "after: %S\n"
               (list (with-current-buffer zz-base (list (buffer-string) (point)))
                     (marker-position zz-marker))))
(garbage-collect)
(princ (format "gc: %S\n"
               (list (buffer-live-p zz-base) (buffer-live-p zz-indirect)
                     (buffer-name (window-buffer)) (marker-position zz-marker))))
(princ (format "kill: %S\n"
               (list (kill-buffer zz-base) (buffer-live-p zz-indirect)
                     (marker-buffer zz-marker) (buffer-live-p zz-base))))
"#,
    );
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-dumped-buffers.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-buffers.el"),
            &format!(
                r#"(setq zz-scratch (current-buffer))
(setq zz-base (get-buffer-create "zz-base"))
(with-current-buffer zz-base
  (insert "Base TEXT")
  (goto-char 2)
  (setq-local case-fold-search nil)
  (let ((table (make-syntax-table)))
    (modify-syntax-entry ?_ "w" table)
    (set-syntax-table table))
  (let ((table (copy-case-table (standard-case-table))))
    (set-case-syntax-pair ?X ?y table)
    (set-case-table table)))
(setq zz-indirect (make-indirect-buffer zz-base "zz-indirect"))
(with-current-buffer zz-indirect (goto-char 6) (setq zz-marker (copy-marker 4)))
(with-current-buffer zz-scratch (insert "dumped scratch"))
(setq zz-window-buffer (window-buffer (selected-window)))
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        )
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert!(
        expected.0.contains("base: (nil t \"w\" 121 88 nil 2)"),
        "GNU keeps the base's local variable and tables: {expected:?}"
    );
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for dumped buffers"
    );
}

#[cfg(unix)]
#[test]
fn a_line_prefix_on_a_terminal_is_its_property_symbol_not_its_name() {
    // The display iterator asks first whether the buffer has a
    // `line-prefix' or `wrap-prefix' text property at all, then reads it
    // as get_line_prefix_it_property does, with Qline_prefix: after an
    // `unintern' of `line-prefix', text under the old symbol starts its
    // row with the prefix and text under the one interned since does
    // not (the column posn-at-point gives the second character).
    let corpus = Corpus::new();
    let probe = corpus.write(
        "line-prefix.el",
        r#"(defvar lp-log nil)
(defun lp-pair (name) (let ((old (intern name))) (unintern name obarray) (cons old (intern name))))
(global-set-key [f5]
  (lambda () (interactive)
    (let ((p (lp-pair "line-prefix")))
      (switch-to-buffer (get-buffer-create "lp"))
      (dolist (s (list (car p) (cdr p)))
        (erase-buffer)
        (insert "abc")
        (put-text-property 1 3 s ">>")
        (redisplay)
        (push (posn-col-row (posn-at-point 2)) lp-log)))
    (with-temp-file (expand-file-name "line-prefix.out" command-line-default-directory)
      (insert (format "%S\n" (reverse lp-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(1.0, b"\x1b[15~")];
    let expected = corpus.run_tty(&oracle(), &probe, "line-prefix.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "line-prefix.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn terminal_display_specs_and_options_are_their_symbols_not_their_names() {
    // xdisp.c compares a stretch's keys with QCwidth and QCalign_to, a
    // margin spec's location with Qleft_margin and `resize-mini-windows'
    // with Qgrow_only: after an `unintern' of each name the old symbol
    // is still that one (the stretch's width counts in the text's size,
    // the margin's string leaves the text area, the mini-window keeps
    // its height), and the one interned since is another symbol.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "tty-specs.el",
        r#"(defvar ts-log nil)
(defun ts-pair (name) (let ((old (intern name))) (unintern name obarray) (cons old (intern name))))
(defun ts-size (spec)
  (with-temp-buffer
    (set-window-buffer nil (current-buffer))
    (insert "abc")
    (put-text-property 1 2 'display spec)
    (car (window-text-pixel-size nil 1 4))))
(global-set-key [f5]
  (lambda () (interactive)
    (let ((w (ts-pair ":width")) (a (ts-pair ":align-to")) (m (ts-pair "left-margin"))
          (g (ts-pair "grow-only")))
      (push (mapcar #'ts-size (list (list 'space (car w) 5) (list 'space (cdr w) 5)
                                   (list 'space (car a) 6) (list 'space (cdr a) 6)
                                   (list (list 'margin (car m)) "XX")
                                   (list (list 'margin (cdr m)) "XX")))
            ts-log)
      (dolist (v (list (car g) (cdr g)))
        (let ((resize-mini-windows v))
          (message "a\nb\nc")
          (redisplay)
          (message "x")
          (redisplay)
          (push (window-height (minibuffer-window)) ts-log)
          (message nil)
          (redisplay))))
    (with-temp-file (expand-file-name "tty-specs.out" command-line-default-directory)
      (insert (format "%S\n" (reverse ts-log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(1.0, b"\x1b[15~")];
    let expected = corpus.run_tty(&oracle(), &probe, "tty-specs.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "tty-specs.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[cfg(unix)]
#[test]
fn mode_line_constructs_are_their_symbols_not_their_names() {
    // xdisp.c:display_mode_element compares a list's head with QCeval
    // and QCpropertize: after an `unintern' of each name the old symbol
    // still evaluates or propertizes, and the one interned since is a
    // symbol whose value decides as any other's (format-mode-line on a
    // terminal; in batch it answers "").
    let corpus = Corpus::new();
    let probe = corpus.write(
        "mode-line-heads.el",
        r#"(defun ml-pair (name) (let ((old (intern name))) (unintern name obarray) (cons old (intern name))))
(global-set-key [f5]
  (lambda () (interactive)
    (let* ((e (ml-pair ":eval")) (p (ml-pair ":propertize"))
           (log (list (format-mode-line (list "" (list (car e) '(concat "x" "y"))))
                      (format-mode-line (list "" (list (cdr e) '(concat "x" "y"))))
                      (format-mode-line (list "" (list (car p) "ab" 'face 'bold)))
                      (format-mode-line (list "" (list (cdr p) "ab" 'face 'bold))))))
      (with-temp-file (expand-file-name "mode-line-heads.out" command-line-default-directory)
        (insert (format "%S\n" log))))
    (kill-emacs 0)))"#,
    );
    let input: Vec<(f64, &[u8])> = vec![(1.0, b"\x1b[15~")];
    let expected = corpus.run_tty(&oracle(), &probe, "mode-line-heads.out", "C.UTF-8", &input);
    let actual = corpus.run_tty(emaxx(), &probe, "mode-line-heads.out", "C.UTF-8", &input);
    assert!(expected.is_some(), "GNU's session wrote nothing");
    assert_eq!(actual, expected, "Emaxx (left) and GNU (right) differ");
}

#[test]
fn names_with_control_characters_intern_as_any_other_name() {
    // lread.c's intern_driver files a symbol under any name, its bytes
    // and characters compared by oblookup: a name holding U+001F or
    // U+001E is interned like any other, found again by `intern' and
    // `intern-soft', seen by `mapatoms' and printed with its character
    // escaped, and `unintern' takes it out; a keyword of such a name is
    // its own value.  GNU 30.2 prints
    // ((t t t "a\^_5" t nil nil) (t t t "a\^^5" t nil nil) (t t) (t t)
    // ("c\^_1" nil)), the control characters raw.
    let corpus = Corpus::new();
    let program = corpus.write(
        "marked-names.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro r444-try (form) `(condition-case e ,form (error (list 'error (car e)))))
(defun r444-marked (code)
  (let* ((name (string ?a code ?5))
         (s (intern name))
         (seen nil))
    (mapatoms (lambda (x) (when (eq x s) (setq seen t))))
    (list (eq s (intern name))
          (eq (intern-soft name) s)
          (eq (symbol-name s) name)
          (format "%S" s)
          seen
          (progn (unintern s obarray) (intern-soft name))
          (eq (intern name) s))))
(prin1 (list (r444-try (r444-marked #x1f))
             (r444-try (r444-marked #x1e))
             (r444-try (let ((ob (obarray-make)))
                         (list (eq (intern (string ?b #x1f) ob) (intern (string ?b #x1f) ob))
                               (eq (intern (string ?b #x1e) ob)
                                   (intern-soft (string ?b #x1e) ob)))))
             (r444-try (let ((k (intern (string ?: ?k #x1f))))
                         (list (keywordp k) (eq (symbol-value k) k))))
             (r444-try (let ((s (make-symbol (string ?c #x1f ?1))))
                         (list (format "%S" s) (intern-soft (symbol-name s)))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn interactive_form_takes_the_spec_from_anywhere_in_a_lambda_s_body() {
    // data.c's Finteractive_form of a lambda list is `Fassq
    // (Qinteractive, Fcdr (XCDR (fun)))': the first element of the body
    // that is a cons whose car is `interactive', whatever comes before
    // it -- a form, a number, a doc string, a `declare' of any symbol.
    // GNU 30.2 prints ((interactive "p") t (interactive "P")
    // (interactive "s") (interactive "i") nil).
    let corpus = Corpus::new();
    let program = corpus.write(
        "interactive-assq.el",
        r##";;; -*- lexical-binding: t -*-
(prin1 (list (interactive-form '(lambda () (message "x") (interactive "p")))
             (commandp '(lambda () (ignore) (interactive)))
             (interactive-form '(lambda () "doc" (declare (indent 1)) (interactive "P")))
             (interactive-form (list 'lambda nil (list (make-symbol "declare")) '(interactive "s")))
             (interactive-form '(lambda () 3 (interactive "i")))
             (commandp '(lambda () (foo)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn backtrace_eval_through_an_alias_evaluates_in_its_caller_s_frame() {
    // eval.c's Fbacktrace_eval reads the specpdl whichever way it was
    // reached: called through an alias (defalias of a new symbol to
    // backtrace-eval, or of another to that one), by funcall, apply,
    // from byte code or nested in its own evaluation, frame 0 is its own
    // call and EXP is eval_sub under the environment of the frame with
    // the lexical variable, an assignment made there included.  GNU 30.2
    // prints (42 42 (7) 8 9 (10 11) 12 (13 14) (error void-variable)).
    let corpus = Corpus::new();
    let program = corpus.write(
        "backtrace-eval-alias.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro r444-try (form) `(condition-case e ,form (error (list 'error (car e)))))
(defalias 'r444-bt #'backtrace-eval)
(defalias 'r444-bt2 'r444-bt)
(defun r444-f (n) (let ((r444-x n)) (r444-bt 'r444-x 0)))
(defun r444-g (n) (let ((r444-x n)) (r444-bt '(setq r444-x (* 2 r444-x)) 0) r444-x))
(defalias 'r444-b (byte-compile (lambda (f) (funcall f 'r444-x 0))))
(prin1 (list (r444-try (r444-f 42))
             (r444-try (r444-g 21))
             (r444-try (let ((r444-x 7)) (funcall #'r444-bt '(list r444-x) 0)))
             (r444-try (let ((r444-x 8)) (apply #'r444-bt '(r444-x 0))))
             (r444-try (let ((r444-x 9)) (r444-bt2 'r444-x 0)))
             (r444-try (mapcar (lambda (r444-x) (r444-bt 'r444-x 0)) '(10 11)))
             (r444-try (let ((r444-x 12)) (r444-b 'r444-bt)))
             (r444-try (let ((r444-x 13))
                         (r444-bt '(let ((r444-z 14)) (r444-bt '(list r444-x r444-z) 0)) 0)))
             (r444-try (let ((r444-x 15))
                         (r444-bt '(funcall (lambda (r444-z) (r444-bt '(list r444-x r444-z) 1)) 16)
                                  0)))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn buffer_slot_defaults_answer_for_the_forwarded_symbol_only() {
    // buffer.c's DEFVAR_PER_BUFFER forwards the symbol it interned, and
    // data.c's default_value, buffer_local_value and default-boundp
    // reach the slot through that symbol's redirect alone: a symbol of
    // the same name made by make-symbol, interned in another obarray or
    // interned again after the forwarded one was uninterned is a plain
    // void variable, on a live buffer as on a killed one.  GNU 30.2
    // prints ((error void-variable) nil (error void-variable)
    // (error void-variable) (error void-variable) (error void-variable)
    // (error void-variable) fundamental-mode nil fundamental-mode t
    // ((error void-variable) nil (error void-variable))).
    let corpus = Corpus::new();
    let program = corpus.write(
        "buffer-slot-names.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro r444-try (form) `(condition-case e ,form (error (list 'error (car e)))))
(let ((s (make-symbol "mode-name"))
      (p (intern "buffer-read-only" (obarray-make)))
      (b (generate-new-buffer "r444-killed")))
  (kill-buffer b)
  (prin1 (list (r444-try (default-value s))
               (default-boundp s)
               (r444-try (default-toplevel-value p))
               (r444-try (buffer-local-value s (current-buffer)))
               (r444-try (default-value (make-symbol "major-mode")))
               (r444-try (buffer-local-value (make-symbol "major-mode") b))
               (r444-try (buffer-local-value (make-symbol "buffer-file-name") b))
               (r444-try (buffer-local-value 'major-mode b))
               (r444-try (default-value 'mode-name))
               (r444-try (default-value 'major-mode))
               (default-boundp 'buffer-read-only)
               (progn (unintern "mode-name" obarray)
                      (let ((new (intern "mode-name")))
                        (list (r444-try (default-value new))
                              (default-boundp new)
                              (r444-try (buffer-local-value new b))))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn nil_and_t_have_one_cell_each_whatever_reads_them() {
    // globals.h's lispsym holds nil and t: every word naming them is
    // lisp.h's make_lisp_symbol of those cells, so get, put,
    // symbol-plist and setplist reach the same plist whether nil and t
    // come from the reader, intern, a list, a byte-compiled function's
    // constants, a hash table, symbol-function or a symbol's value; and
    // a symbol named "nil" that make-symbol or a private obarray made is
    // another symbol.  The answer is GNU's.
    let corpus = Corpus::new();
    let program = corpus.write(
        "nil-and-t-cells.el",
        r##";;; -*- lexical-binding: t -*-
(defun r445-get (s p) (get s p))
(defun r445-plist (s) (symbol-plist s))
(defun r445-put (s p v) (put s p v))
(defun r445-consts () (list nil t 'nil 't))
(byte-compile 'r445-get)
(byte-compile 'r445-plist)
(byte-compile 'r445-put)
(byte-compile 'r445-consts)
(defvar r445-holder (list (read "nil") (intern "t")))
(let* ((h (make-hash-table :test 'eq))
       (sources (list nil t (read "nil") (read "t") (intern "nil") (intern "t")
                      (caar (read-from-string "(nil . t)")) (cdar (read-from-string "(nil . t)"))
                      (nth 0 (r445-consts)) (nth 1 (r445-consts))
                      (nth 0 r445-holder) (nth 1 r445-holder)
                      (intern-soft "nil") (intern-soft "t")
                      (aref (vector nil t) 0) (aref (vector nil t) 1))))
  (puthash nil 'n h)
  (puthash t 'tt h)
  (put nil 'r445-a 1)
  (r445-put t 'r445-a 2)
  (put (read "nil") 'r445-b 3)
  (r445-put (intern "t") 'r445-b 4)
  (prin1 (list (mapcar #'symbolp sources)
               (mapcar (lambda (s) (if (eq s nil) 'n (if (eq s t) 'tt s))) sources)
               (mapcar #'symbol-name sources)
               (mapcar (lambda (s) (gethash s h)) sources)
               (mapcar (lambda (s) (list (get s 'r445-a) (r445-get s 'r445-b))) sources)
               (equal (symbol-plist nil) (r445-plist (read "nil")))
               (eq (symbol-plist t) (r445-plist (intern "t")))
               (plist-get (symbol-plist nil) 'r445-b)
               (plist-get (r445-plist t) 'r445-a)
               (let ((m (make-symbol "nil")) (p (intern "t" (obarray-make))))
                 (put m 'r445-a 'other)
                 (setplist p '(r445-a private))
                 (list (eq m nil) (eq p t) (symbolp m) (symbol-name p)
                       (get m 'r445-a) (get p 'r445-a) (get nil 'r445-a) (get t 'r445-a)))
               (let ((old-nil (symbol-plist nil)) (old-t (symbol-plist t)))
                 (setplist nil '(r445-c 5))
                 (setplist (read "t") (list 'r445-c 6))
                 (prog1 (list (get (intern "nil") 'r445-c) (r445-get t 'r445-c)
                              (symbol-plist (intern-soft "nil")) (r445-plist 't)
                              (get nil 'r445-a) (get t 'r445-a))
                   (setplist nil old-nil)
                   (setplist t old-t)))
               (list (get nil 'r445-a) (get t 'r445-b))
               (progn (garbage-collect) (list (get nil 'r445-a) (get t 'r445-b)
                                              (plist-get (r445-plist nil) 'r445-b)))
               (list (symbolp nil) (symbolp t) (eq nil 'nil) (eq t 't)
                     (eq (intern "nil") (read "nil")) (eq (intern "t") (read "t"))))))
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn nil_and_t_s_plists_and_t_s_function_survive_a_dump_and_a_load() {
    // pdumper.c dumps lispsym's entries as copied objects
    // (dump_object_emacs_ptr, dump_drain_copied_objects) and the load
    // copies them into lispsym (RELOC_EMACS_COPY_FROM_DUMP): nil's and
    // t's plists and t's function cell are the dumped session's, and
    // every reference to nil and t in the dump is the same cell.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dumped-nil-and-t-probe.el",
        r#"(garbage-collect)
(princ (format "%S\n"
               (list (get nil 'zz-dumped) (get t 'zz-dumped) (get (read "nil") 'zz-dumped)
                     (plist-get (symbol-plist nil) 'zz-list)
                     (eq (car (plist-get (symbol-plist nil) 'zz-list)) t)
                     (eq (cadr (plist-get (symbol-plist nil) 'zz-list)) nil)
                     (fboundp t) (funcall t 20) (eq (car zz-dumped-pair) nil)
                     (eq (cdr zz-dumped-pair) t) (symbolp (car zz-dumped-pair))
                     (symbol-name (cdr zz-dumped-pair))
                     (eq (intern "nil") (car zz-dumped-pair))
                     (progn (put nil 'zz-after 1) (garbage-collect) (get (car zz-dumped-pair) 'zz-after)))))
"#,
    );
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-dumped-nil-t.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-nil-t.el"),
            &format!(
                r#"(put nil 'zz-dumped "nil's")
(put t 'zz-dumped (list 1 2))
(put nil 'zz-list (list t nil 'zz-sym))
(fset t (lambda (x) (* x 2)))
(setq zz-dumped-pair (cons nil t))
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        )
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for nil and t after a dump"
    );
}

#[test]
fn a_dumped_variable_alias_points_at_its_target_after_the_load() {
    // lisp.h's val.alias is a raw pointer to the target's struct
    // Lisp_Symbol, which pdumper.c's dump_symbol writes with
    // dump_field_lv_rawptr: RELOC_DUMP_TO_DUMP_PTR_RAW for a dumped
    // target and RELOC_DUMP_TO_EMACS_PTR_RAW for one of lispsym's (nil
    // and t, which defvaralias takes for a base variable), never the
    // target's Lisp_Object.
    let corpus = Corpus::new();
    let probe = corpus.write(
        "dumped-alias-probe.el",
        r#"(garbage-collect)
(princ (format "%S\n"
               (list zz-alias-base zz-alias-nil zz-alias-t
                     (indirect-variable 'zz-alias-base) (indirect-variable 'zz-alias-nil)
                     (indirect-variable 'zz-alias-t)
                     (eq (indirect-variable 'zz-alias-builtin) 'case-fold-search)
                     (eq zz-alias-builtin case-fold-search)
                     (progn (setq zz-alias-base 9) zz-base)
                     (condition-case err (setq zz-alias-t 1) (error err)))))
"#,
    );
    let run = |binary: &Path, name: &str| {
        let image = corpus
            .directory
            .join(format!("{name}-dumped-alias.pdmp"))
            .display()
            .to_string();
        let dump = corpus.write(
            &format!("{name}-dump-alias.el"),
            &format!(
                r#"(defvar zz-base 5)
(defvaralias 'zz-alias-base 'zz-base)
(defvaralias 'zz-alias-nil nil)
(defvaralias 'zz-alias-t t)
(defvaralias 'zz-alias-builtin 'case-fold-search)
(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable "{image}"))
"#
            ),
        );
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        corpus.run(
            binary,
            &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
        )
    };
    let expected = run(&oracle(), "gnu");
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        run(emaxx(), "emaxx"),
        expected,
        "Emaxx (left) and GNU (right) differ for an alias after a dump"
    );
}

/// Dump the session DUMP (Lisp, with `{image}' where the image's file
/// name goes) with BINARY, load the image and run PROBE in it.
fn dump_and_probe(
    corpus: &Corpus,
    binary: &Path,
    name: &str,
    dump: &str,
    probe: &str,
) -> (String, String, Option<i32>) {
    let image = corpus
        .directory
        .join(format!("{name}.pdmp"))
        .display()
        .to_string();
    let dump = corpus.write(
        &format!("{name}-dump.el"),
        &format!(
            "{}\n(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename source-directory)))
  (dump-emacs-portable \"{image}\"))\n",
            dump
        ),
    );
    let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
    assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
    let probe = corpus.write(&format!("{name}-probe.el"), probe);
    corpus.run(
        binary,
        &["--dump-file", &image, "--batch", "-Q", "-l", &probe],
    )
}

/// The dumped session of the two tests below: an ordinary symbol, an
/// alias, a watched variable, an uninterned and a private obarray's
/// symbol, a C-defined function's plist, and a C variable of each
/// forward kind set from Lisp.
const SYMBOL_KINDS_DUMP: &str = r#"(setq zz-ord 42)
(fset 'zz-ord (lambda () 7))
(put 'zz-ord 'zz-p 1)
(defvaralias 'zz-alias 'zz-ord)
(defvar zz-watched 1)
(setq zz-watch-log nil)
(add-variable-watcher 'zz-watched (lambda (s n o w) (push (list s n o w) zz-watch-log)))
(setq zz-unint (make-symbol "zz-u"))
(set zz-unint 5)
(fset zz-unint (lambda () 8))
(put zz-unint 'zz-p 2)
(setq zz-ob (obarray-make))
(setq zz-priv (intern "zz-p" zz-ob))
(set zz-priv 6)
(put zz-priv 'zz-p 3)
(intern "zz-q" zz-ob)
(put 'car 'zz-p 4)
(defvar-local zz-local 'dflt)
(setq overriding-plist-environment '((zz-k zz-p 9)))
(setq print-quoted nil)
(setq max-lisp-eval-depth 1234)
(setq undo-inhibit-record-point t)
(setq-default fill-column 33)
(setq-default case-fold-search nil)
(setq last-command 'zz-cmd)
(setq zz-syms (list 'zz-ord 'car 'fill-column 'last-command 'max-lisp-eval-depth
                    'case-fold-search zz-unint zz-priv 'zz-watched))"#;

#[test]
fn symbols_of_every_kind_answer_as_gnu_s_after_a_dump_and_a_load() {
    // pdumper.c maps every dumped symbol where it lies, its words
    // relocated (dump_symbol, dump_do_dump_relocation), a forwarded one's
    // val.fwd pointing at its dumped Lisp_Objfwd, Lisp_Intfwd,
    // Lisp_Boolfwd, Lisp_Buffer_Objfwd or Lisp_Kboard_Objfwd (dump_fwd),
    // whose variable's value the emacs relocations set; lispsym's
    // entries are copied in.  After the load each kind answers as it
    // did, and C reads the variables Lisp sets.
    let corpus = Corpus::new();
    let probe = r#"(garbage-collect)
(defun zz-deep (n) (if (= n 0) 0 (1+ (zz-deep (1- n)))))
(let* ((a (get-buffer-create "zz-a")) (b (get-buffer-create "zz-b"))
       (dumped (list print-quoted max-lisp-eval-depth undo-inhibit-record-point
                     (default-value 'fill-column) (default-value 'case-fold-search)
                     last-command (get 'zz-k 'zz-p) (format "%S" ''x)))
       (result
        (list
         dumped
         (list zz-ord (zz-ord) (get 'zz-ord 'zz-p) zz-alias (indirect-variable 'zz-alias)
               (progn (setq zz-alias 43) zz-ord))
         (list (symbol-value zz-unint) (funcall zz-unint) (get zz-unint 'zz-p)
               (symbol-name zz-unint) (intern-soft "zz-u"))
         (list (symbol-value zz-priv) (get zz-priv 'zz-p) (symbol-name zz-priv)
               (eq (intern-soft "zz-p" zz-ob) zz-priv) (intern-soft "zz-p"))
         (list (get 'car 'zz-p) (subrp (symbol-function 'car)) (funcall 'car '(1 2)))
         (progn (setq zz-watched 2) zz-watch-log)
         (mapcar #'special-variable-p
                 (list 'zz-ord 'zz-watched 'fill-column 'case-fold-search 'last-command
                       'max-lisp-eval-depth 'print-quoted 'overriding-plist-environment
                       'zz-local zz-unint zz-priv))
         (mapcar #'local-variable-if-set-p
                 (list 'zz-ord 'zz-local 'fill-column 'case-fold-search 'last-command
                       'print-quoted))
         (progn
           (with-current-buffer a (setq fill-column 11 zz-local 'a case-fold-search t))
           (with-current-buffer b (setq fill-column 22))
           (list (buffer-local-value 'fill-column a) (buffer-local-value 'fill-column b)
                 (buffer-local-value 'zz-local a) (buffer-local-value 'zz-local b)
                 (buffer-local-value 'case-fold-search a)
                 (buffer-local-value 'case-fold-search b)
                 (default-value 'fill-column) (local-variable-p 'fill-column a)
                 (local-variable-p 'zz-local b)))
         (list (with-current-buffer a (erase-buffer) (insert "ABC") (goto-char 1)
                                    (search-forward "abc" nil t))
               (with-current-buffer b (erase-buffer) (insert "ABC") (goto-char 1)
                                    (search-forward "abc" nil t))
               (progn (setq print-quoted t) (format "%S" ''x))
               (progn (setq overriding-plist-environment '((zz-k zz-p 10)))
                      (get 'zz-k 'zz-p))
               (progn (setq max-lisp-eval-depth 100)
                      (condition-case err (zz-deep 500) (error (car err))))
               (progn (setq last-command 'zz-after) last-command)))))
  (let ((print-length nil) (print-quoted t))
    (princ (format "%S\n" result))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-kinds", SYMBOL_KINDS_DUMP, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-kinds", SYMBOL_KINDS_DUMP, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for the symbols after a dump"
    );
}

#[test]
fn interning_and_mapatoms_find_each_dumped_symbol_once_after_a_load() {
    // The dumped obarray is the loaded one (dump_obarray and its bucket
    // words): intern of a dumped name finds the dumped symbol, an
    // uninterned one stays out, a private obarray holds its own, and
    // mapatoms visits each symbol once.
    let corpus = Corpus::new();
    let probe = r#"(garbage-collect)
(let ((seen (make-hash-table :test 'eq)) (count 0) (private nil))
  (mapatoms (lambda (s) (setq count (1+ count)) (puthash s t seen)))
  (mapatoms (lambda (s) (push (symbol-name s) private)) zz-ob)
  (princ (format "%S\n"
                 (list (mapcar (lambda (s) (eq (intern (symbol-name s)) s)) zz-syms)
                       (mapcar (lambda (s) (eq (intern-soft (symbol-name s)) s)) zz-syms)
                       (= count (hash-table-count seen))
                       (mapcar (lambda (s) (gethash s seen)) zz-syms)
                       (sort private #'string<)
                       (eq (intern "zz-p" zz-ob) zz-priv)
                       (eq (intern "zz-alias") (indirect-variable 'zz-alias))
                       (progn (unintern "zz-ord" obarray) (intern-soft "zz-ord"))
                       (eq (intern "zz-ord") (car zz-syms))))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-intern", SYMBOL_KINDS_DUMP, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-intern", SYMBOL_KINDS_DUMP, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for interning after a dump"
    );
}

#[test]
fn the_c_variables_answer_as_gnu_s_after_a_dump_and_a_load() {
    // pdumper.c writes a forwarded symbol's forward with the variable's
    // address relative to the executable (dump_field_emacs_ptr) and the
    // variable's value as an emacs relocation (dump_fwd_int,
    // dump_fwd_bool; a DEFVAR_LISP's by its staticpro), a kboard
    // variable's forward as its offset alone (dump_fwd_kboard_obj), and
    // any other C variable's symbol as it is.  After the load: the
    // evaluator's variables and C's reads of them (a pending quit, the
    // nesting limit, a syntax-table property), a counter the session set
    // and one it did not, the kboard's variables (init_kboard's), C
    // variables set from Lisp (a cached key's and two others'), a
    // per-buffer one's default and a buffer's value, a watched one, two
    // Lisp variables the C code binds, and C variables' symbols
    // makunbound detached.
    let corpus = Corpus::new();
    let dump = r#"(setq throw-on-input 'zz-throw)
(setq-default parse-sexp-lookup-properties t)
(setq attempt-orderly-shutdown-on-fatal-signal nil)
(setq strings-consed 1000000000)
(setq zz-conses cons-cells-consed)
(setq overriding-terminal-local-map (make-sparse-keymap))
(setq last-prefix-arg '(4))
(setq print-escape-newlines t)
(setq history-delete-duplicates t)
(setq-default word-wrap t)
(setq zz-w (get-buffer-create "zz-w"))
(with-current-buffer zz-w (setq word-wrap nil) (setq-local zz-l 1))
(setq display-fill-column-indicator-column 55)
(setq display-buffer-alist '(("zz" zz-display)))
(setq font-lock-mode 'zz-flm)
(setq print-escape-control-characters t)
(makunbound 'print-escape-control-characters)
(setq print-escape-control-characters 'zz-plain)
(setq print-circle t)
(makunbound 'print-circle)"#;
    let probe = r#"(garbage-collect)
(defun zz-deep (n) (if (= n 0) 0 (1+ (zz-deep (1- n)))))
(let ((result
       (list
        (list quit-flag inhibit-quit throw-on-input inhibit-changing-match-data
              (default-value 'parse-sexp-lookup-properties)
              attempt-orderly-shutdown-on-fatal-signal debug-on-next-call
              symbols-with-pos-enabled max-lisp-eval-depth)
        (list (>= strings-consed 1000000000) (< strings-consed 1001000000)
              (>= cons-cells-consed zz-conses) (integerp floats-consed)
              (progn (setq symbols-consed 7) (< symbols-consed 100)))
        (list overriding-terminal-local-map last-prefix-arg last-command
              (boundp 'overriding-terminal-local-map))
        (list print-escape-newlines (prin1-to-string "a\nb") history-delete-duplicates
              (default-value 'word-wrap) (buffer-local-value 'word-wrap zz-w)
              (local-variable-p 'word-wrap zz-w) (buffer-local-value 'zz-l zz-w)
              display-fill-column-indicator-column
              (get-variable-watchers 'display-fill-column-indicator-column)
              display-buffer-alist font-lock-mode)
        (list (boundp 'print-escape-control-characters)
              (symbol-value 'print-escape-control-characters)
              (boundp 'print-circle))
        (mapcar #'special-variable-p
                '(quit-flag throw-on-input max-lisp-eval-depth strings-consed
                  overriding-terminal-local-map word-wrap print-escape-newlines
                  history-delete-duplicates display-buffer-alist font-lock-mode
                  print-escape-control-characters))
        (list (condition-case nil
                  (let ((inhibit-quit t)) (setq quit-flag t) (prog1 'held (setq quit-flag nil)))
                (quit 'quit))
              (progn (setq max-lisp-eval-depth 100)
                     (condition-case err (zz-deep 500) (error (car err))))
              (with-temp-buffer
                (insert "(ab)")
                (put-text-property 1 2 'syntax-table (string-to-syntax "."))
                (scan-sexps 1 1))))))
  (let ((print-length nil) (print-escape-newlines nil))
    (princ (format "%S\n" result))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-cvars", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-cvars", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for the C variables after a dump"
    );
}

#[test]
fn the_initial_frame_terminal_and_kboard_answer_as_gnu_s_after_a_load() {
    // pdumper.c nils the frames, windows and terminals it dumps
    // (dump_nilled_pseudovec); a dumped Emacs makes its own after the
    // load: the kboard by syms_of_keyboard_for_pdumper's allocate_kboard
    // (init_kboard's fields, local-function-key-map's parent the loaded
    // function-key-map), the minibuffer list and the frame list reset
    // (init_minibuf_once_for_pdumper, init_frame_once_for_pdumper), then
    // the initial terminal, frame and windows by make_initial_frame
    // (init_window_once_for_pdumper, a late hook), the minibuffer window
    // showing the dumped " *Minibuf-0*" found by name; init_buffer gives
    // the first buffers this process's directory.  The same answers in
    // the -Q image and after a dump of a session that set kboard
    // variables and held the frame, the root window and the minibuffer.
    // (GNU's dumper refuses an object holding the main thread, "fixup
    // object not dumped", so its identity is asked of the running one.)
    let corpus = Corpus::new();
    let dump = r#"(setq last-command 'zz-cmd)
(setq last-kbd-macro [?a ?b])
(define-key local-function-key-map [f13] [zz-key])
(define-key input-decode-map [f14] [yy-key])
(setq zz-frame (selected-frame))
(setq zz-mini (window-buffer (minibuffer-window)))
(setq zz-root (frame-root-window))"#;
    let probe = r#"(garbage-collect)
(let* ((f (selected-frame))
       (root (frame-root-window f))
       (mini (minibuffer-window f))
       (term (frame-terminal f)))
  (let ((result
         (list
          (list (frame-parameter f 'minibuffer) (frame-parameter f 'name)
                (terminal-name term) (terminal-live-p term)
                (eq term (car (terminal-list))) (length (terminal-list))
                (eq terminal-frame f) (frame-live-p f)
                (frame-width f) (frame-height f) (frame-parameter f 'menu-bar-lines))
          (list (format "%S" (window-list f t))
                (mapcar (lambda (w) (buffer-name (window-buffer w))) (window-list f t))
                (eq root (selected-window)) (eq (frame-selected-window f) root)
                (window-minibuffer-p mini) (eq mini (minibuffer-window))
                (buffer-name (window-buffer mini))
                (minibufferp (window-buffer mini) t)
                (window-live-p root) (eq (window-frame mini) f))
          (list (eq (keymap-parent local-function-key-map) function-key-map)
                input-decode-map (lookup-key local-function-key-map [f13])
                last-command last-kbd-macro window-system
                (eq term (frame-terminal (window-frame mini))))
          (list (length (frame-list)) (eq (car (frame-list)) f)
                (minibufferp (window-buffer mini))
                (let (bufs)
                  (dolist (b (buffer-list)) (when (minibufferp b) (push (buffer-name b) bufs)))
                  bufs))
          (list (equal (with-current-buffer "*scratch*" default-directory)
                       (file-name-as-directory default-directory))
                (with-current-buffer "*Messages*" default-directory)
                (with-current-buffer (window-buffer mini) default-directory))
          (list (eq main-thread (current-thread)) (threadp main-thread)
                (equal (all-threads) (list main-thread)))
          (if (boundp 'zz-frame)
              (list (frame-live-p zz-frame) (eq zz-frame f)
                    (eq zz-mini (window-buffer mini)) (buffer-live-p zz-mini)
                    (minibufferp zz-mini) (window-live-p zz-root) (eq zz-root root))
            'none))))
    (let ((print-length nil))
      (princ (format "%S\n" result)))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-frame", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-frame", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for the initial frame after a dump"
    );
    let probe = corpus.write("frame-q-probe.el", probe);
    let expected = corpus.run(&oracle(), &["--batch", "-Q", "-l", &probe]);
    assert_eq!(expected.2, Some(0), "GNU's -Q probe failed: {expected:?}");
    assert_eq!(
        corpus.run(emaxx(), &["--batch", "-Q", "-l", &probe]),
        expected,
        "Emaxx (left) and GNU (right) differ for the initial frame of the -Q image"
    );
}

#[test]
fn the_first_buffers_display_count_and_time_are_the_loading_process_s() {
    // pdumper.c's dump_buffer writes each buffer's display_count as 0
    // (2813), and the dumped Emacs's make_initial_frame shows the current
    // buffer in its root window (set_window_buffer: the count plus one,
    // the time now); init_buffer's get_minibuffer resets the minibuffer
    // (reset_buffer: count 0, time nil).  A session that showed *scratch*
    // twice more and set its display time to 1 second past the epoch,
    // dumped and loaded, and the -Q image.
    let corpus = Corpus::new();
    let dump = r#"(set-window-buffer (selected-window) (current-buffer))
(set-window-buffer (selected-window) (current-buffer))
(setq buffer-display-time (list 0 1 0 0))
(setq zz-dc (list buffer-display-count buffer-display-time))"#;
    let probe = r#"(princ (format "%S\n" (list (if (boundp 'zz-dc) zz-dc 'none) buffer-display-count
                             (time-less-p (list 0 1 0 0) buffer-display-time)
                             (time-less-p (time-subtract nil 600) buffer-display-time)
                             (with-current-buffer " *Minibuf-0*"
                               (list buffer-display-count buffer-display-time))
                             (with-current-buffer "*Messages*"
                               (list buffer-display-count buffer-display-time)))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-display", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-display", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for the buffers' display after a dump"
    );
    let probe = corpus.write("display-q-probe.el", probe);
    let expected = corpus.run(&oracle(), &["--batch", "-Q", "-l", &probe]);
    assert_eq!(expected.2, Some(0), "GNU's -Q probe failed: {expected:?}");
    assert_eq!(
        corpus.run(emaxx(), &["--batch", "-Q", "-l", &probe]),
        expected,
        "Emaxx (left) and GNU (right) differ for the buffers' display in the -Q image"
    );
}

#[test]
fn a_key_s_symbol_after_a_load_is_the_dumped_one() {
    // GNU's Qfoo is lispsym's entry, into which the load copies the
    // dumped cell (pdumper.c 5544), and the dumped lists hold the same
    // entry: what C compares with Qlambda, QCtest or Qinteger and what it
    // returns is the symbol a dumped list holds.  A DEFSUBR's symbol
    // (`car') with it.  After a dump of a session that holds the four
    // symbols in a list and put a property on `lambda', and in the -Q
    // image (the reader's symbols, the image's).
    let corpus = Corpus::new();
    let dump = r#"(setq zz-keys (list 'car 'lambda :test 'integer))
(put 'lambda 'zz-p 1)"#;
    let probe = r#"(garbage-collect)
(let* ((l (if (boundp 'zz-keys) zz-keys (list 'car 'lambda :test 'integer)))
       (car-symbol (nth 0 l)) (lam (nth 1 l)) (kw (nth 2 l)) (int (nth 3 l)))
  (princ (format "%S\n"
                 (list (eq car-symbol 'car) (eq lam 'lambda) (eq kw :test) (eq int 'integer)
                       (eq car-symbol (intern-soft "car")) (eq lam (intern-soft "lambda"))
                       (funcall car-symbol '(7 8))
                       (funcall (list lam '(x) '(* x 2)) 21)
                       (functionp (list lam '(x) 'x))
                       (hash-table-test (make-hash-table kw 'equal))
                       (eq (type-of 1) int)
                       (eq (symbol-value kw) kw) (keywordp kw)
                       (get lam 'zz-p)
                       (if (boundp 'zz-keys) 'dumped 'image)))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-keys", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-keys", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for a key's symbol after a dump"
    );
    let probe = corpus.write("keys-q-probe.el", probe);
    let expected = corpus.run(&oracle(), &["--batch", "-Q", "-l", &probe]);
    assert_eq!(expected.2, Some(0), "GNU's -Q probe failed: {expected:?}");
    assert_eq!(
        corpus.run(emaxx(), &["--batch", "-Q", "-l", &probe]),
        expected,
        "Emaxx (left) and GNU (right) differ for a key's symbol in the -Q image"
    );
}

#[test]
fn a_key_the_dump_uninterned_is_the_dumped_cell_after_the_load() {
    // Funintern leaves Qfoo naming lispsym's entry, and the load copies
    // the dumped cell into it, `interned' included (pdumper.c 1510,
    // 5544): what `type-of' returns for a window configuration and an
    // overlay after the load is the symbol the session held before its
    // unintern, not interned, and not the name interned again.  GNU
    // answers (t nil "window-configuration" t nil t nil nil).
    let corpus = Corpus::new();
    let dump = r#"(setq zz-old-wc (intern-soft "window-configuration"))
(unintern "window-configuration" obarray)
(setq zz-old-ov (intern-soft "overlay"))
(unintern "overlay" obarray)
(setq zz-new-ov (intern "overlay"))"#;
    let probe = r#"(garbage-collect)
(princ (format "%S\n"
  (list (eq (type-of (current-window-configuration)) zz-old-wc)
        (intern-soft "window-configuration")
        (symbol-name (type-of (current-window-configuration)))
        (eq (type-of (make-overlay 1 1)) zz-old-ov)
        (eq (type-of (make-overlay 1 1)) zz-new-ov)
        (eq (intern-soft "overlay") zz-new-ov)
        (eq zz-old-ov zz-new-ov)
        (eq (type-of (make-overlay 1 1)) 'overlay))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-unkeys", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-unkeys", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for an uninterned key after a dump"
    );
}

#[test]
fn a_private_obarray_s_chains_answer_as_gnu_s_after_a_dump_and_a_load() {
    // pdumper.c's dump_obarray writes a private obarray with its buckets
    // (dump_obarray_buckets), and dump_symbol each symbol's `next', its
    // bucket's chain, as a raw pointer (dump_field_lv_rawptr).  The
    // loaded obarray has the dumped chains: four symbols in one bucket
    // and one with an empty name in another, found by intern-soft,
    // unlinked by unintern from the middle and the head of a chain,
    // visited by mapatoms, and filed again when the obarray grows and
    // when it is cleared.
    let corpus = Corpus::new();
    let dump = r#"(setq zz-ob8 (obarray-make))
(dolist (n '("zz-s1" "zz-s0" "zz-s4" "" "zz-s5" "zz-s15" "zz-s18"))
  (put (intern n zz-ob8) 'zz-n n))
(setq zz-held (intern-soft "zz-s4" zz-ob8))"#;
    let probe = r#"(garbage-collect)
(let* ((names '("zz-s1" "zz-s0" "zz-s4" "" "zz-s5" "zz-s15" "zz-s18"))
       (found (lambda () (mapcar (lambda (n) (get (intern-soft n zz-ob8) 'zz-n)) names)))
       (atoms (lambda () (let (all) (mapatoms (lambda (s) (push (symbol-name s) all)) zz-ob8)
                               (sort all #'string<))))
       (result
        (list
         (format "%S" zz-ob8)
         (internal--obarray-buckets zz-ob8)
         (funcall found)
         (eq (intern-soft "zz-s4" zz-ob8) zz-held)
         (eq (intern "zz-s15" zz-ob8) (intern-soft "zz-s15" zz-ob8))
         (funcall atoms)
         (unintern "zz-s4" zz-ob8)
         (intern-soft "zz-s4" zz-ob8)
         (get zz-held 'zz-n)
         (internal--obarray-buckets zz-ob8)
         (funcall found)
         (unintern "zz-s18" zz-ob8)
         (internal--obarray-buckets zz-ob8)
         (funcall atoms)
         (progn (garbage-collect) (funcall found))
         (progn (dolist (n '("zz-t0" "zz-t1" "zz-t2" "zz-t3" "zz-t4" "zz-t5"))
                  (put (intern n zz-ob8) 'zz-n n))
                (format "%S" zz-ob8))
         (internal--obarray-buckets zz-ob8)
         (progn (garbage-collect) (funcall found))
         (eq (intern "zz-s4" zz-ob8) zz-held)
         (funcall atoms)
         (progn (obarray-clear zz-ob8)
                (list (format "%S" zz-ob8) (intern-soft "zz-s1" zz-ob8) (funcall atoms)))
         (progn (intern "zz-new" zz-ob8) (garbage-collect) (funcall atoms)))))
  (let ((print-length nil))
    (princ (format "%S\n" result))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-chains", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-chains", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for a private obarray after a dump"
    );
}

#[test]
fn an_uninterned_symbol_answers_as_gnu_s_after_a_dump_and_a_load() {
    // pdumper.c's dump_symbol writes an uninterned symbol as any other,
    // its header's `interned' and `trapped_write' copied, its value or
    // alias (dump_field_lv_rawptr), function and plist relocated: its
    // value, function and plist, an uninterned and an interned alias of
    // it, and a watcher (the `watchers' property) answer after the load
    // as before it, and none of the names is interned.
    let corpus = Corpus::new();
    let dump = r#"(setq zz-log nil)
(defun zz-watch (s n o w) (push (list (symbol-name s) n o w) zz-log))
(setq zz-hold-u (make-symbol "zz-u"))
(set zz-hold-u 10)
(fset zz-hold-u (lambda () 11))
(put zz-hold-u 'zz-p 12)
(setq zz-hold-ua (make-symbol "zz-ua"))
(defvaralias zz-hold-ua zz-hold-u)
(defvaralias 'zz-ia zz-hold-u)
(setq zz-hold-uw (make-symbol "zz-uw"))
(set zz-hold-uw 20)
(add-variable-watcher zz-hold-uw #'zz-watch)
(setq zz-log nil)"#;
    let probe = r#"(garbage-collect)
(let* ((u zz-hold-u) (ua zz-hold-ua) (uw zz-hold-uw)
       (result
        (list
         (list (symbol-value u) (funcall u) (get u 'zz-p) (symbol-name u)
               (intern-soft "zz-u") (copy-sequence (symbol-plist u)))
         (list (symbol-value ua) (eq (indirect-variable ua) u) zz-ia
               (eq (indirect-variable 'zz-ia) u) (intern-soft "zz-ua")
               (progn (set ua 13) (symbol-value u))
               (progn (setq zz-ia 14) (symbol-value ua)))
         (list (get-variable-watchers uw) (copy-sequence (symbol-plist uw))
               (progn (set uw 21) (makunbound uw) (reverse zz-log)))
         (progn (setq zz-log nil)
                (remove-variable-watcher uw #'zz-watch)
                (set uw 22)
                (list zz-log (get-variable-watchers uw) (symbol-value uw)))
         (progn (add-variable-watcher u #'zz-watch)
                (setq zz-ia 15)
                (set u 16)
                (garbage-collect)
                (list (reverse zz-log) (symbol-value ua) (get-variable-watchers u)
                      (copy-sequence (symbol-plist u)))))))
  (let ((print-length nil))
    (princ (format "%S\n" result))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-uninterned", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-uninterned", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for an uninterned symbol after a dump"
    );
}

#[test]
fn a_watched_symbol_answers_as_gnu_s_after_a_dump_and_a_load() {
    // pdumper.c's dump_symbol copies trapped_write, and data.c keeps the
    // watchers in the symbol's `watchers' property, which the dump
    // relocates with the plist: a watched ordinary symbol and a watched
    // symbol of a private obarray notify their watcher of each set, let,
    // makunbound and set through an alias after the load, stop when it
    // is removed, and notify again when one is added.
    let corpus = Corpus::new();
    let dump = r#"(defvar zz-w 1)
(setq zz-log nil)
(defun zz-watch (s n o w) (push (list (symbol-name s) n o w) zz-log))
(add-variable-watcher 'zz-w #'zz-watch)
(put 'zz-w 'zz-p 2)
(setq zz-obw (obarray-make))
(setq zz-pw (intern "zz-pw" zz-obw))
(set zz-pw 30)
(add-variable-watcher zz-pw #'zz-watch)
(setq zz-log nil)"#;
    let probe = r#"(garbage-collect)
(let ((result
       (list
        (list (get-variable-watchers 'zz-w) (copy-sequence (symbol-plist 'zz-w))
              (special-variable-p 'zz-w) zz-w
              (get-variable-watchers zz-pw) (symbol-value zz-pw)
              (eq (intern-soft "zz-pw" zz-obw) zz-pw))
        (progn (setq zz-w 2) (let ((zz-w 3)) nil) (set zz-pw 31) (makunbound 'zz-w)
               (defvaralias 'zz-w-alias 'zz-w)
               (setq zz-w-alias 4)
               (reverse zz-log))
        (progn (setq zz-log nil)
               (remove-variable-watcher 'zz-w #'zz-watch)
               (remove-variable-watcher zz-pw #'zz-watch)
               (setq zz-w 5) (set zz-pw 32)
               (list zz-log (get-variable-watchers 'zz-w) (get-variable-watchers zz-pw)
                     zz-w (symbol-value zz-pw) (copy-sequence (symbol-plist 'zz-w))))
        (progn (add-variable-watcher 'zz-w #'zz-watch)
               (garbage-collect)
               (setq zz-w 6)
               (reverse zz-log)))))
  (let ((print-length nil))
    (princ (format "%S\n" result))))
"#;
    let expected = dump_and_probe(&corpus, &oracle(), "gnu-watched", dump, probe);
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(&corpus, emaxx(), "emaxx-watched", dump, probe),
        expected,
        "Emaxx (left) and GNU (right) differ for a watched symbol after a dump"
    );
}

#[test]
fn a_dumped_native_compilation_unit_answers_as_gnu_s_after_a_load_and_a_second_dump() {
    // pdumper.c's dump_native_comp_unit writes a unit as one of the
    // dump's pseudovectors, its file the pair load--fixup-all-elns made
    // and its handle NULL, and RELOC_NATIVE_COMP_UNIT reopens it where it
    // lies (dump_do_dump_relocation): its file resolved from the
    // executable's directory, a new lambda guard, load_comp_unit; then
    // RELOC_NATIVE_SUBR resolves each of its subrs.  A unit the dumping
    // session compiled and loaded answers after the load as before it,
    // and again after a second dump by the loaded session (which read
    // the documentation back and gave the unit a fresh file string): its
    // named and anonymous subrs called, each one's unit, the unit's file
    // and its entry in comp-loaded-comp-units-h, a fresh file string kept
    // across a collection, and a preloaded unit likewise.  Each editor
    // compiles its own .eln (under its own name), and each names a unit's
    // file from its own executable's directory (emacs_execdir), so the
    // file is compared by its truename with the one the session compiled;
    // the preloaded units are GNU's .eln files in both, compared by name.
    // The eln destination is empty: dump_do_dump_relocation decides once,
    // by the first unit, whether the image is installed, so every unit,
    // the session's own included, resolves by its path from the
    // executable's directory.
    let corpus = Corpus::new();
    corpus.write(
        "zz-unit.el",
        r#";;; -*- lexical-binding: t -*-
(defun zz-add (a b) "Add A and B." (+ a b))
(defun zz-make () (lambda (x) (* x 3)))
(defvar zz-times3 (zz-make))
"#,
    );
    std::fs::create_dir_all(corpus.directory.join("eln-dest")).unwrap();
    let dump_to = |image: &str| {
        format!(
            r#"(let ((load--bin-dest-dir (file-truename invocation-directory))
      (load--eln-dest-dir (file-truename "eln-dest/")))
  (dump-emacs-portable (expand-file-name (concat invocation-name "{image}"))))
"#
        )
    };
    let dump = corpus.write(
        "unit-dump.el",
        &format!(
            r#"(require 'comp)
(setq zz-eln (expand-file-name (concat invocation-name "-eln/zz-unit.eln")))
(make-directory (file-name-directory zz-eln) t)
(load (native-compile (expand-file-name "zz-unit.el") zz-eln) nil t)
(setq zz-held (list (symbol-function 'zz-add) zz-times3
                    (subr-native-comp-unit (symbol-function 'zz-add))
                    (symbol-function 'file-name-sans-extension)))
{}"#,
            dump_to("-unit-1.pdmp")
        ),
    );
    let probe = corpus.write(
        "unit-probe.el",
        r#"(garbage-collect)
(let* ((named (symbol-function 'zz-add))
       (unit (subr-native-comp-unit named))
       (file (native-comp-unit-file unit))
       (pre (symbol-function 'file-name-sans-extension))
       (pre-unit (subr-native-comp-unit pre))
       (pre-file (native-comp-unit-file pre-unit))
       (result
        (list
         (list (zz-add 1 2) (funcall zz-times3 5) (funcall (zz-make) 6)
               (subr-native-elisp-p named) (subr-native-elisp-p zz-times3)
               (native-comp-function-p named) (subr-arity named) (func-arity zz-times3)
               (condition-case err (zz-add 1) (error (car err))))
         (list (eq unit (subr-native-comp-unit zz-times3))
               (eq unit (subr-native-comp-unit (zz-make))) (eq (zz-make) zz-times3)
               (eq named (car zz-held)) (eq zz-times3 (nth 1 zz-held))
               (eq unit (nth 2 zz-held)))
         (list (stringp file) (file-exists-p file)
               (equal (file-truename file) (file-truename zz-eln))
               (eq unit (gethash file comp-loaded-comp-units-h))
               (documentation 'zz-add))
         (list (subr-native-elisp-p pre) (eq pre (nth 3 zz-held))
               (stringp pre-file) (file-exists-p pre-file)
               (file-name-nondirectory pre-file)
               (eq pre-unit (gethash pre-file comp-loaded-comp-units-h))
               (file-name-sans-extension "a/b.el"))
         (progn (native-comp-unit-set-file unit (copy-sequence file))
                (garbage-collect)
                (list (equal (native-comp-unit-file unit) file)
                      (eq (native-comp-unit-file unit) file)
                      (zz-add 2 3) (funcall zz-times3 7))))))
  (let ((print-length nil))
    (princ (format "%S\n" result))))
"#,
    );
    let redump = corpus.write(
        "unit-redump.el",
        &format!("(load {:?} nil t)\n{}", probe, dump_to("-unit-2.pdmp")),
    );
    let run = |binary: &Path| {
        let name = binary.file_name().unwrap().to_str().unwrap();
        let image = |number: u32| {
            corpus
                .directory
                .join(format!("{name}-unit-{number}.pdmp"))
                .display()
                .to_string()
        };
        let dumped = corpus.run(binary, &["--batch", "-Q", "-l", &dump]);
        assert_eq!(dumped.2, Some(0), "{name} did not dump: {dumped:?}");
        let first = corpus.run(
            binary,
            &["--dump-file", &image(1), "--batch", "-Q", "-l", &probe],
        );
        let redumped = corpus.run(
            binary,
            &["--dump-file", &image(1), "--batch", "-Q", "-l", &redump],
        );
        assert_eq!(
            redumped.2,
            Some(0),
            "{name} did not dump again: {redumped:?}"
        );
        let second = corpus.run(
            binary,
            &["--dump-file", &image(2), "--batch", "-Q", "-l", &probe],
        );
        (first, second)
    };
    let expected = run(&oracle());
    assert_eq!(expected.0.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        expected.1.2,
        Some(0),
        "GNU's second probe failed: {expected:?}"
    );
    assert_eq!(
        expected.0, expected.1,
        "GNU answers the same after the second dump"
    );
    assert_eq!(
        run(emaxx()),
        expected,
        "Emaxx (left) and GNU (right) differ for a native compilation unit after a dump"
    );
}

/// The dumped session of the test below: a C variable's keymap with a
/// key defined in it, a char-table variable and a vector variable with
/// an entry stored, a charset and a coding system defined, a watcher
/// added to a C variable, and a list that holds the variables' values.
const SYMS_OF_VARIABLES_DUMP: &str = r#"(define-key minibuffer-local-map (kbd "C-c z") 'zz-cmd)
(aset auto-fill-chars ?z 'zz)
(aset latin-extra-code-table 200 t)
(define-charset 'zz-charset "ZZ test charset" :short-name "ZZ"
  :code-space [33 126] :code-offset #xF0000)
(define-coding-system 'zz-coding "ZZ test coding" :coding-type 'charset
  :mnemonic ?Z :charset-list '(iso-8859-1))
(setq zz-wlog nil)
(add-variable-watcher 'overlay-arrow-string
                      (lambda (s n o w) (push (list s n w) zz-wlog)))
(setq zz-held (list latin-extra-code-table minibuffer-local-map auto-fill-chars
                    special-event-map char-width-table overlay-arrow-variable-list
                    face--new-frame-defaults char-script-table
                    redisplay--all-windows-cause features))"#;

#[test]
fn the_syms_of_variables_and_tables_answer_as_gnu_s_after_a_dump_and_a_load() {
    // A dumped Emacs runs no syms_of_* and no init_*_once (emacs.c 1967's
    // and 2313's `if (!initialized)'): each DEFVAR's value, the keymaps
    // and char-tables the C code made for its variables, the charsets'
    // and coding systems' tables and syms_of_alloc's watchers are the
    // dump's.  After the load each value is the one a dumped list holds,
    // with the key, the entries, the charset, the coding system and the
    // watcher defined before the dump.
    let corpus = Corpus::new();
    let probe = r#"(garbage-collect)
(let ((print-length nil) (print-escape-nonascii t))
  (princ
   (format "%S\n"
    (list
     (list (eq (nth 0 zz-held) latin-extra-code-table) (aref latin-extra-code-table 200)
           (length latin-extra-code-table) (special-variable-p 'latin-extra-code-table)
           (eq (nth 5 zz-held) overlay-arrow-variable-list) overlay-arrow-variable-list
           (eq (nth 6 zz-held) face--new-frame-defaults)
           (eq (nth 8 zz-held) redisplay--all-windows-cause)
           (eq (nth 9 zz-held) features))
     (list (eq (nth 1 zz-held) minibuffer-local-map)
           (lookup-key minibuffer-local-map (kbd "C-c z")) (keymapp minibuffer-local-map)
           (eq (nth 3 zz-held) special-event-map)
           (lookup-key special-event-map [sigusr1]))
     (list (eq (nth 2 zz-held) auto-fill-chars) (aref auto-fill-chars ?z)
           (aref auto-fill-chars ?\s) (aref auto-fill-chars ?a)
           (char-table-subtype auto-fill-chars)
           (eq (nth 4 zz-held) char-width-table) (char-width ?\x80) (char-width ?a)
           (eq (nth 7 zz-held) char-script-table) (aref char-script-table ?a))
     (list (charsetp 'zz-charset) (decode-char 'zz-charset 65)
           (encode-char (decode-char 'zz-charset 65) 'zz-charset)
           (charset-description 'zz-charset) (and (memq 'zz-charset charset-list) t)
           (charset-dimension 'zz-charset))
     (list (coding-system-p 'zz-coding) (encode-coding-string (string ?a #xe9) 'zz-coding)
           (decode-coding-string "a\351" 'zz-coding) (coding-system-get 'zz-coding :mnemonic)
           (coding-system-eol-type 'zz-coding) (coding-system-type 'zz-coding))
     (list (charset-id-internal 'ascii) (charset-id-internal 'eight-bit)
           (charset-id-internal 'unicode) (charset-dimension 'emacs)
           (encode-char #x3fff80 'eight-bit) (decode-char 'eight-bit #x80)
           (coding-system-type 'no-conversion) (coding-system-type 'undecided)
           (coding-system-eol-type 'undecided)
           (encode-coding-string (string ?a #x3fff80) 'no-conversion)
           (decode-coding-string "a\200" 'undecided))
     (list (progn (setq overlay-arrow-string "->") zz-wlog)
           (length (get-variable-watchers 'overlay-arrow-string))
           (length (get-variable-watchers 'gc-cons-threshold))
           (length (get-variable-watchers 'gc-cons-percentage)))))))
"#;
    let expected = dump_and_probe(
        &corpus,
        &oracle(),
        "gnu-syms-of",
        SYMS_OF_VARIABLES_DUMP,
        probe,
    );
    assert_eq!(expected.2, Some(0), "GNU's probe failed: {expected:?}");
    assert_eq!(
        dump_and_probe(
            &corpus,
            emaxx(),
            "emaxx-syms-of",
            SYMS_OF_VARIABLES_DUMP,
            probe
        ),
        expected,
        "Emaxx (left) and GNU (right) differ for the syms_of_* variables after a dump"
    );
}
#[test]
fn native_code_passes_and_returns_nil_and_t_as_the_cells_they_are() {
    // comp.c emits nil as the immediate 0 (emit_NILP compares with it)
    // and every other symbol, t among them, through d_reloc, which the
    // load fills with each symbol's word: native code given nil and t
    // tests, returns and stores them as the same objects the
    // interpreter's nil and t are, reads their plists, and calls t's
    // function cell.  The answer is GNU's.
    let corpus = Corpus::new();
    let program = corpus.write(
        "native-nil-and-t.el",
        r##";;; -*- lexical-binding: t -*-
(defun zz-nt (a b)
  (list (if a 'yes 'no) (null a) (eq b t) (symbolp a) (symbolp b)
        (get a 'zz-p) (get b 'zz-p) (symbol-name a) (symbol-name b)
        (cons a b) (eq (car (list a)) nil) t nil 'zz-sym
        (and b (not a)) (memq t (list a b)) (if (eq b t) (funcall b 5) b)))
(native-compile 'zz-nt)
(put nil 'zz-p 'nil-prop)
(put t 'zz-p 't-prop)
(fset t (lambda (x) (+ x 1)))
(let ((r (zz-nt nil t)))
  (prin1 (list (subr-native-elisp-p (symbol-function 'zz-nt)) r
               (eq (nth 11 r) t) (eq (nth 12 r) nil) (eq (car (nth 9 r)) nil)
               (eq (cdr (nth 9 r)) t) (eq (nth 13 r) 'zz-sym)
               (zz-nt t nil) (zz-nt (intern "nil") (read "t")))))
(fset t nil)
(terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn an_interpreted_lambda_list_binds_and_signals_as_funcall_lambda() {
    // eval.c:funcall_lambda takes each parameter as its word
    // (maybe_remove_pos_from_symbol: a symbol with position stands for
    // its symbol only while `symbols-with-pos-enabled' is set), signals
    // invalid-function for one that is no bare symbol, compares it with
    // Qand_rest and Qand_optional by BASE_EQ (a misplaced or repeated
    // keyword, or &rest last, signals invalid-function, a missing
    // argument first), and binds the bare symbol: lexically in the
    // closure's environment, nil, t and keywords included, or by
    // specbind, which signals setting-constant for nil and t.  The
    // answer is GNU's.
    let corpus = Corpus::new();
    let program = corpus.write(
        "lambda-list.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro r445-r (form) `(condition-case err (list 'ok ,form) (error (list 'err err))))
(defvar r445-dv 'top)
(dolist (args '((&rest) (a &rest) (&rest &rest a) (&rest &optional a) (&optional &optional a)
                (&optional &rest a) (&rest a b) (a &optional) (&optional) (a . b) (1) ("a")
                (a &rest b . c)))
  (prin1 (list args
               (r445-r (funcall (make-interpreted-closure args '((list 1)) '(t)) 1 2))
               (r445-r (funcall (list 'lambda args '(list 1)) 1 2))
               (r445-r (funcall (list 'lambda args '(list 1))))))
  (terpri))
(dolist (args '((nil) (t) (&optional nil) (&rest t) (:k) (a nil)))
  (prin1 (list args
               (r445-r (let ((internal-make-interpreted-closure-function nil))
                         (aref (funcall (make-interpreted-closure args '((function (lambda () 0))) '(t))
                                        :k)
                               2)))
               (r445-r (funcall (list 'lambda args '(list 1 (symbol-value 'nil) (symbol-value 't)))
                                :k))
               (r445-r (funcall (list 'lambda args '(list 1)) 2))))
  (terpri))
(let ((x (position-symbol 'r445-px 5))
      (rest (position-symbol '&rest 7))
      (opt (position-symbol '&optional 9))
      (dv (position-symbol 'r445-dv 11)))
  (dolist (args (list (list x) (list opt x) (list rest x) (list dv)))
    (dolist (flag '(nil t))
      (prin1
       (list flag
             (r445-r (let ((symbols-with-pos-enabled flag))
                       (funcall (make-interpreted-closure args '((list r445-dv)) '(t)) 1)))
             (r445-r (let ((symbols-with-pos-enabled flag))
                       (funcall (list 'lambda args '(list (boundp 'r445-px) r445-dv)) 2)))
             (r445-r (let ((symbols-with-pos-enabled flag)
                           (internal-make-interpreted-closure-function nil))
                       (mapcar (lambda (b)
                                 (if (consp b)
                                     (list (symbol-with-pos-p (car b)) (bare-symbol (car b)) (cdr b))
                                   b))
                               (aref (funcall (make-interpreted-closure
                                               args '((function (lambda () 0))) '(t))
                                              3)
                                     2))))))
      (terpri))))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn a_form_s_head_and_setq_s_variable_are_taken_as_their_words() {
    // eval.c:eval_sub keeps the form's head as its word: a symbol (a
    // symbol with position while `symbols-with-pos-enabled' is set) has
    // its function read through XSYMBOL, and the frame records the head
    // as written; any other head is quoted with Ffunction (nil's is
    // void-function).  Fsetq evaluates the value, looks the symbol as
    // written up in the lexical environment (Fassq, EQ) and calls Fset,
    // whose CHECK_SYMBOL and set_internal signal for the rest.  The
    // answer is GNU's.
    let corpus = Corpus::new();
    let program = corpus.write(
        "head-and-setq.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro r445-r (form) `(condition-case err (list 'ok ,form) (error (list 'err err))))
(defun r445-frames ()
  (let (fr)
    (mapbacktrace (lambda (ev fn ar _fl)
                    (when (memq (if (and (symbolp fn) (symbol-with-pos-p fn)) 'pos fn) '(r445-f pos t))
                      (push (list ev (symbol-with-pos-p fn) (bare-symbol fn) ar) fr))))
    (nreverse fr)))
(defun r445-f (&rest a) (list 'f a (r445-frames)))
(defmacro r445-m (x) `(list 'm ',x))
(defvar r445-dyn 1)
(let* ((pf (position-symbol 'r445-f 3))
       (pm (position-symbol 'r445-m 5))
       (pd (position-symbol 'r445-dyn 7))
       (pl (position-symbol 'r445-lex 9)))
  (fset t (lambda (&rest a) (list 't a (r445-frames))))
  (dolist (flag '(nil t))
    (prin1
     (list flag
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list pf 1 '(+ 1 1)) t)))
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list pm '(a b)) t)))
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list t 1 2) t)))
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list nil 1) t)))
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list (list 'lambda '(x) '(* x 2)) 4) t)))
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list 1 2) t)))
           (r445-r (let ((symbols-with-pos-enabled flag))
                     (eval (list 'let '((r445-lex 1)) (list 'setq pl 5 pd 6) '(list r445-lex r445-dyn)) t)))
           (r445-r (let ((symbols-with-pos-enabled flag)) (eval (list 'setq pd 8) nil)))
           (r445-r (eval '(setq nil 1) t))
           (r445-r (eval '(setq t t) t))
           (r445-r (eval '(setq :k :k) t))
           (r445-r (eval '(setq :k 1) t))
           (r445-r (eval '(let ((x 0)) (setq 1 (setq x 2)) x) t))
           (r445-r (eval '(let ((x 0)) (list (condition-case e (setq "s" (setq x 3)) (error e)) x)) t))
           (r445-r (eval '(let ((x 0)) (setq x 1 x) x) t))
           r445-dyn))
    (terpri))
  (fset t nil))
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}

#[test]
fn setq_of_a_lexically_bound_nil_or_t_sets_its_binding_as_fsetq_does() {
    // eval.c:Fsetq looks the symbol up in the lexical environment first
    // (Fassq, EQ of the words) and sets a binding it finds, nil's and
    // t's included; funcall_lambda binds them lexically in a closure.
    // Only where none is found does Fset's set_internal signal
    // setting-constant: setq and set of nil and t in dynamic code, and
    // let and let* of them, which bind dynamically (both are special).
    // The answer is GNU's.
    let corpus = Corpus::new();
    let program = corpus.write(
        "setq-lexical-nil.el",
        r##";;; -*- lexical-binding: t -*-
(defmacro r445-r (form) `(condition-case err (list 'ok ,form) (error (list 'err err))))
(let ((internal-make-interpreted-closure-function nil))
  (dolist (f (list (make-interpreted-closure '(nil) '((setq nil 5) (list 1)) '(t))
                   (make-interpreted-closure '(t) '((setq t 6) (list 2)) '(t))
                   (make-interpreted-closure '(nil) '((list (setq nil 7) (function (lambda () 0)))) '(t))
                   (make-interpreted-closure '(t) '((list (setq t 8) (symbol-value 't) (function (lambda () 0)))) '(t))
                   (make-interpreted-closure '(nil) '((set 'nil 5) (list 3)) '(t))
                   (make-interpreted-closure '(t) '((set 't 5) (list 4)) '(t))
                   (make-interpreted-closure '(nil) '((setq nil 7) (let ((nil 1)) 0)) '(t))
                   (make-interpreted-closure '(t) '((setq t 7) (let* ((t 1)) 0)) '(t))
                   (make-interpreted-closure '(nil) '((list (setq nil 7) (function (lambda () (setq nil 9))))) '(t))))
    (prin1 (r445-r (funcall f :k))) (terpri))
  (prin1 (r445-r (funcall (make-interpreted-closure '(nil t) '((list (setq nil 1 t 2) (function (lambda () 0)))) '(t)) :a :b)))
  (terpri)
  (let ((g (car (cdr (funcall (make-interpreted-closure '(nil) '((list (setq nil 7) (function (lambda () (setq nil 9) (list 9))))) '(t)) :k)))))
    (prin1 (list (r445-r (funcall g)) g)) (terpri)))
(dolist (form '((let ((nil 1)) (setq nil 2))
                (let ((t 1)) (setq t 2))
                (let* ((nil 1)) 0)
                (let* ((t 1)) 0)
                (setq nil 3)
                (setq t 3)
                (set 'nil 3)
                (set 't 3)
                (setq nil nil)
                (setq t t)
                (funcall (lambda (&optional nil) (setq nil 9)))
                (funcall (lambda (t) (setq t 9)) 1)))
  (prin1 (list (r445-r (eval form t)) (r445-r (eval form nil)))) (terpri))
(prin1 (list nil t (symbol-value 'nil) (symbol-value 't))) (terpri)
"##,
    );
    assert_same(&corpus, &["--batch", "-Q", "-l", &program]);
}
