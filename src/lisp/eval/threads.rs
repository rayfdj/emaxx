use super::*;
use crate::lisp::types::Kind;
use crate::lisp::types::LispErrorKind;
use std::cell::Cell;

thread_local! {
    /// The buffer a process read goes through: read_process_output's
    /// SAFE_ALLOCA of readmax bytes, which nothing clears, kept for the
    /// thread's next read where a fresh zeroed one cleared
    /// `read-process-output-max' bytes each time a channel was polled.
    static READ_BUFFER: std::cell::RefCell<Vec<u8>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// The most a thread's read buffer keeps between reads.
const READ_BUFFER_KEPT: usize = 1 << 20;

/// F with a buffer of LEN bytes for one read.
fn with_read_buffer<T>(len: usize, f: impl FnOnce(&mut [u8]) -> T) -> T {
    READ_BUFFER.with(|cell| match cell.try_borrow_mut() {
        Ok(mut buffer) if len <= READ_BUFFER_KEPT => {
            if buffer.len() < len {
                buffer.resize(len, 0);
            }
            f(&mut buffer[..len])
        }
        _ => f(&mut vec![0; len]),
    })
}

/// Drain a non-blocking stream: bytes read plus whether the peer closed.
/// emacs_read of at most LIMIT bytes from a nonblocking STREAM (retried
/// when interrupted): the bytes read, or the end of the stream (an error
/// other than EAGAIN counting as one).
fn read_chunk<R: std::io::Read>(stream: &mut R, limit: usize) -> (Vec<u8>, bool) {
    with_read_buffer(limit, |chunk| {
        loop {
            match stream.read(chunk) {
                Ok(0) => return (Vec::new(), true),
                Ok(n) => return (chunk[..n].to_vec(), false),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    return (Vec::new(), false);
                }
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return (Vec::new(), true),
            }
        }
    })
}

/// update_status of a child that ended: its status.
fn record_child_exit(process: &mut ProcessState, status: std::process::ExitStatus) {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;

        if let Some(signal) = status.signal() {
            process.host.status = ProcessStatus::Signal;
            process.host.exit_code = Some(signal);
            process.host.exit_signal = Some(signal);
            process.host.core_dumped = status.core_dumped();
            return;
        }
    }
    process.host.core_dumped = false;
    process.host.status = ProcessStatus::Exit;
    process.host.exit_code = status.code();
    process.host.exit_signal = None;
}

/// update_status of a stopped child: its status (stop SIGNAL).
fn record_child_stop(process: &mut ProcessState, signal: i32) {
    process.host.status = ProcessStatus::Stop;
    process.host.exit_code = Some(signal);
    process.host.exit_signal = Some(signal);
}

/// update_status of a continued child (WCONTINUED), and
/// process_send_signal's SIGCONT: `run' again.
fn record_child_continue(process: &mut ProcessState) {
    process.host.status = ProcessStatus::Run;
    process.host.exit_code = None;
    process.host.exit_signal = None;
}

/// process.c:update_status: the change handle_child_signal recorded, if
/// one is pending (p->raw_status_new), made the process's status.
fn update_status(process: &mut ProcessState) {
    match process.host.pending_status.take() {
        Some(ChildStatusEvent::Stopped(signal)) => record_child_stop(process, signal),
        Some(ChildStatusEvent::Continued) => record_child_continue(process),
        Some(ChildStatusEvent::Exited(status)) => record_child_exit(process, status),
        None => {}
    }
}

/// p->infd >= 0: the process's input channel is open, which only
/// deactivate_process closes (a child's end takes it out of the select
/// mask alone, delete_read_fd).
/// Whether a select on FD alone, with no wait, would find it ready to
/// read (or at its end, or failed, which a read reports).
#[cfg(unix)]
fn descriptor_ready(fd: std::os::fd::RawFd) -> bool {
    let mut entry = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: ENTRY is one valid pollfd and the timeout is zero.
    let ready = unsafe { libc::poll(&mut entry, 1, 0) };
    ready > 0 && entry.revents != 0
}

/// XCDR of an entry (NAME . PROCESS) of Vprocess_alist.
fn alist_entry_process(entry: Value) -> Option<ProcessRef> {
    match entry.kind() {
        Kind::Cons(entry) => match entry.cdr.get().kind() {
            Kind::Process(process) => Some(process),
            _ => None,
        },
        _ => None,
    }
}

fn infd_open(process: &ProcessState) -> bool {
    process
        .host
        .runtime
        .as_ref()
        .is_some_and(|runtime| runtime.child.stdout.is_some() || runtime.pty_output.is_some())
        || process.host.module_pipe.is_some()
        || process.host.pipe_input.is_some()
        || process.host.network.is_some()
        || process.host.serial.is_some()
}

/// Whether the child of a process has ended (handle_child_signal's
/// p->alive = 0 and delete_read_fd of its output): its output is read
/// by status_notify alone from then on.
fn child_ended(process: &ProcessState) -> bool {
    process
        .host
        .runtime
        .as_ref()
        .is_some_and(|runtime| runtime.child_ended)
}

/// What process_send_signal signals: a childless pty's process, which is
/// never alive, or the process group GID.
#[cfg(unix)]
pub(crate) enum SignalTarget {
    Childless,
    Group(i32),
}

/// What a pass of the thread scheduler services besides the threads.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WaitEvents {
    None,
    All,
}

pub(super) enum ChildStatusEvent {
    /// WIFSTOPPED, with WSTOPSIG.
    Stopped(i32),
    Continued,
    Exited(std::process::ExitStatus),
}

/// The child's change of status that handle_child_signal recorded (or,
/// with no handler, waitpid finds now): a stop, a continue or its end.
#[cfg(unix)]
fn poll_child_status(child: &mut SpawnedChild) -> std::io::Result<Option<ChildStatusEvent>> {
    use std::os::unix::process::ExitStatusExt;
    let Some(status) = child.status_change()? else {
        return Ok(None);
    };
    if libc::WIFSTOPPED(status) {
        return Ok(Some(ChildStatusEvent::Stopped(libc::WSTOPSIG(status))));
    }
    if libc::WIFCONTINUED(status) {
        return Ok(Some(ChildStatusEvent::Continued));
    }
    Ok(Some(ChildStatusEvent::Exited(
        std::process::ExitStatus::from_raw(status),
    )))
}

#[cfg(not(unix))]
fn poll_child_status(child: &mut SpawnedChild) -> std::io::Result<Option<ChildStatusEvent>> {
    child
        .try_wait()
        .map(|status| status.map(ChildStatusEvent::Exited))
}

/// status_message of (signal SIG CORE): strsignal's text, its first letter
/// lowercased, and " (core dumped)\n" when CORE, else "\n".
fn signal_status_message(signal: i32, core_dumped: bool) -> String {
    let message = signal_event_message(signal);
    if core_dumped {
        format!("{} (core dumped)\n", message.trim_end_matches('\n'))
    } else {
        message
    }
}

#[cfg(unix)]
fn signal_event_message(signal: i32) -> String {
    // GNU uses strsignal and lowercases its initial character for sentinel
    // events (for example, SIGPIPE begins with "broken pipe"; Darwin's
    // description also includes the signal number).
    // SAFETY: strsignal returns either null or a process-lifetime C string.
    let description = unsafe {
        let pointer = libc::strsignal(signal);
        (!pointer.is_null()).then(|| {
            std::ffi::CStr::from_ptr(pointer)
                .to_string_lossy()
                .into_owned()
        })
    }
    .unwrap_or_else(|| "unknown".into());
    let mut characters = description.chars();
    let Some(first) = characters.next() else {
        return "unknown\n".into();
    };
    format!("{}{}\n", first.to_lowercase(), characters.as_str())
}

#[cfg(not(unix))]
fn signal_event_message(_signal: i32) -> String {
    "killed\n".into()
}

/// What send_process's write of a connection's socket did.
enum NetworkWrite {
    /// The bytes written, or the error that wrote none.
    Done(std::io::Result<usize>),
    /// sendto's EMSGSIZE, which send_process reports as "Sending
    /// datagram".
    DatagramTooLarge(std::io::Error),
}

/// One write of send_process's loop on a connection: a datagram's sendto
/// to its datagram_address (repeated while interrupted); else
/// emacs_gnutls_write when p->gnutls_p, nothing written being the errno
/// it left; else emacs_write_sig, which writes until all is written or a
/// write fails, retrying an interrupted one.
fn network_write(
    network: &mut NetworkRuntime,
    tls: &mut ProcessGnuTlsState,
    input: &[u8],
) -> NetworkWrite {
    fn write_sig<W: std::io::Write>(stream: &mut W, input: &[u8]) -> std::io::Result<usize> {
        let mut written = 0;
        while written < input.len() {
            match stream.write(&input[written..]) {
                Ok(0) => break,
                Ok(count) => written += count,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                Err(error) if written == 0 => return Err(error),
                Err(_) => break,
            }
        }
        Ok(written)
    }
    match network {
        #[cfg(unix)]
        NetworkRuntime::Datagram { socket, address } => {
            use std::os::fd::AsRawFd;
            loop {
                // SAFETY: INPUT and the address are live for the call.
                let sent = unsafe {
                    libc::sendto(
                        socket.as_raw_fd(),
                        input.as_ptr().cast(),
                        input.len(),
                        0,
                        address.as_ptr(),
                        address.length,
                    )
                };
                if sent >= 0 {
                    return NetworkWrite::Done(Ok(sent as usize));
                }
                let error = std::io::Error::last_os_error();
                match error.raw_os_error() {
                    Some(libc::EINTR) => continue,
                    Some(libc::EMSGSIZE) => return NetworkWrite::DatagramTooLarge(error),
                    _ => return NetworkWrite::Done(Err(error)),
                }
            }
        }
        #[cfg(not(unix))]
        NetworkRuntime::Datagram { .. } => {
            NetworkWrite::Done(Err(std::io::Error::from(std::io::ErrorKind::Unsupported)))
        }
        NetworkRuntime::Stream(_) | NetworkRuntime::UnixStream(_)
            if tls.gnutls_p && tls.session.is_some() =>
        {
            let Some(session) = tls.session.as_mut() else {
                return NetworkWrite::Done(Ok(0));
            };
            let (written, errno) = session.send(input);
            NetworkWrite::Done(if written > 0 || input.is_empty() {
                Ok(written)
            } else {
                Err(std::io::Error::from_raw_os_error(errno))
            })
        }
        NetworkRuntime::Stream(stream) => NetworkWrite::Done(write_sig(stream, input)),
        NetworkRuntime::UnixStream(stream) => NetworkWrite::Done(write_sig(stream, input)),
        NetworkRuntime::Listener(_) | NetworkRuntime::UnixListener(_) => {
            NetworkWrite::Done(Err(std::io::Error::from_raw_os_error(libc::ENOTCONN)))
        }
    }
}

/// sysdep.c:emacs_write_sig on FD: writes until all of INPUT is written
/// or one fails, an interrupted one retried; the bytes written, or the
/// error when none were.
#[cfg(unix)]
fn fd_write_sig(fd: std::os::fd::RawFd, input: &[u8]) -> std::io::Result<usize> {
    let mut written = 0;
    while written < input.len() {
        // SAFETY: the rest of INPUT is borrowed for the call; FD is live.
        let count =
            unsafe { libc::write(fd, input[written..].as_ptr().cast(), input.len() - written) };
        if count > 0 {
            written += count as usize;
            continue;
        }
        if count == 0 {
            break;
        }
        let error = std::io::Error::last_os_error();
        if error.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if written == 0 {
            return Err(error);
        }
        break;
    }
    Ok(written)
}

/// gnutls.c:emacs_gnutls_deinit of a process's TLS state: false (nil)
/// while p->gnutls_p is false, which leaves the session as it is; else
/// the credentials ("Deallocating x509 credentials" or "Deallocating
/// anon credentials" logged at 2 against p->gnutls_log_level) and the
/// session freed, the stage put below GNUTLS_STAGE_INIT, the
/// certificates freed, gnutls_p cleared, and true.
fn gnutls_deinit(tls: &mut ProcessGnuTlsState) -> bool {
    if !tls.gnutls_p {
        return false;
    }
    if let Some(session) = tls.session.take() {
        crate::lisp::eval::gnutls_log(
            2,
            tls.log_level,
            if session.credential_is_x509() {
                "Deallocating x509 credentials"
            } else {
                "Deallocating anon credentials"
            },
        );
        drop(session);
        if tls.initstage >= GNUTLS_STAGE_INIT {
            tls.initstage = GNUTLS_STAGE_INIT - 1;
        }
    }
    tls.certificates = None;
    tls.gnutls_p = false;
    true
}

/// Where Fprocess_send_eof's null device goes: the open_fd slot of the
/// channel it replaces, WRITE_TO_SUBPROCESS.
enum NullOutputSlot {
    /// A child's input pipe.
    ChildInput,
    /// A pipe process's writer, beside its SUBPROCESS_STDIN.
    PipeWriter(Option<fs::File>),
    /// No channel slot: ProcessState's own.
    Process,
}

fn terminate_child_without_blocking(mut runtime: RunningProcess) {
    // record_kill_process: while p->alive, the child on deleted_pid_list
    // and SIGKILL to its process group, which handle_child_signal reaps
    // whenever it exits.  GNU's handler clears p->alive as soon as the
    // child exits, so a child that has exited is left to its status, and
    // its group, which may outlive it, alone.
    #[cfg(unix)]
    runtime.child.record_kill_process(None);
    #[cfg(not(unix))]
    let exited = matches!(runtime.child.try_wait(), Ok(Some(_)));
    #[cfg(not(unix))]
    if !exited {
        let _ = runtime.child.kill();
    }
    // deactivate_process: every descriptor the process holds is closed
    // now (an input-only pty's master excepted, which no open_fd slot
    // holds; spawn_persistent_process keeps it open).
    runtime.child.stdin = None;
    runtime.child.stdout = None;
    runtime.child.stderr = None;
    runtime.pty_input = None;
    runtime.pty_output = None;
    // The handler, not this owner, reaps the child: dropping RUNTIME
    // closes what is left and waits for nothing.
    #[cfg(not(unix))]
    if !matches!(runtime.child.try_wait(), Ok(Some(_))) {
        let _ = crate::lisp::primitives::spawn_helper_thread("process-reaper", move || {
            let _ = runtime.child.wait();
        });
    }
}

/// thread.h's `struct thread_state', PVEC_THREAD: a Lisp thread, its
/// fields in thread.h's order.  The eight Lisp words come first, which
/// mark_object traces (PSEUDOVECSIZE (struct thread_state,
/// event_object)); then the C part, which holds here what the scheduler
/// keeps of the thread where thread.h keeps its C stack, specpdl, jump
/// buffer and condition variables: those are the thread's continuation
/// and its parked `context'.  520 bytes with the header, VECSIZE 64
/// words, as GNU's.  The fields are cells: the object is reached through
/// every handle of it at once.
#[repr(C)]
pub struct ThreadState {
    /// m_last_thing_searched and m_saved_last_thing_searched: a parked
    /// thread's are in its context; nil here.
    pub(super) m_last_thing_searched: Cell<Value>,
    pub(super) m_saved_last_thing_searched: Cell<Value>,
    /// The NAME Fmake_thread was given: nil or the string itself.
    pub(super) name: Cell<Value>,
    /// The FUNCTION it runs; nil once it has ended.
    pub(super) function: Cell<Value>,
    /// What FUNCTION returned: nil until then, and for one that signaled.
    pub(super) result: Cell<Value>,
    /// The error thread-signal sent it and its data, which the thread
    /// signals where it next runs (post_acquire_global_lock).  A nil
    /// error_symbol keeps its data until overwritten.
    pub(super) error_symbol: Cell<Value>,
    pub(super) error_data: Cell<Value>,
    /// The mutex, condition variable or thread it waits for (Fthread__blocker),
    /// nil when it waits for none.
    pub(super) event_object: Cell<Value>,
    /// m_stack_bottom: the thread's stack, its continuation (the
    /// coroutine and the stack it runs on), one pointer for the Rust
    /// types that own them; none for the main thread, whose stack is the
    /// process's, and once the thread has ended.  Only the scheduler
    /// frees it: step_thread when the thread returns, the editor's
    /// shutdown for a suspended thread (it runs it to its end) and the
    /// editor's state for a thread that never ran.
    pub(super) continuation: Cell<Option<Box<continuations::ThreadContinuation>>>,
    /// stack_top, m_catchlist, m_handlerlist and m_handlerlist_sentinel:
    /// the stack's top and the handler chain, the continuation's and the
    /// context's here.
    _c_stack: [usize; 4],
    /// m_specpdl: a parked thread's specpdl, handlers, backtrace, match
    /// data and bytecode stack (thread.h's m_specpdl to
    /// m_lisp_eval_depth, the search registers and bc), none while it
    /// runs or once it has ended.
    pub(super) context: Cell<Option<Box<thread_context::ThreadExecutionContext>>>,
    /// m_specpdl_end, m_specpdl_ptr and m_lisp_eval_depth: in the context.
    _specpdl: [usize; 3],
    /// m_current_buffer: the buffer current in the thread when it last
    /// ran (the one it was made in until it runs), by its id.
    pub(super) buffer_id: Cell<u64>,
    /// m_search_regs and m_saved_search_regs: in the context.
    _search_regs: [usize; 6],
    /// m_waiting_for_user_input_p: whether the thread's event wait
    /// services process callbacks on behalf of user input.
    pub(super) waiting_for_user_input: Cell<bool>,
    /// m_getcjmp and thread_id: read_char's jump buffer and the system
    /// thread, of which a Lisp thread here has neither.
    _getcjmp: [usize; 26],
    /// thread_condvar: what the thread's waiting is here, the
    /// scheduler's state of it and the time its sleep ends.
    pub(super) status: Cell<ThreadStatus>,
    pub(super) wake_at: Cell<Option<std::time::Instant>>,
    _thread_condvar: [usize; 2],
    /// wait_condvar, thread_name and not_holding_lock: the waiting's.
    _wait_condvar: [usize; 3],
    /// next_thread: the next of all_threads (`Interpreter::all_threads').
    pub(super) next_thread: Cell<Option<ThreadRef>>,
    /// bc: the bytecode stack, in the context.
    _bc: [usize; 3],
}

/// PSEUDOVECSIZE (struct thread_state, event_object).
const THREAD_LISP_WORDS: usize = (std::mem::offset_of!(ThreadState, event_object) + WORD) / WORD;
/// The vector header's size, which thread.h's offsets count.
const HEADER: usize = std::mem::size_of::<crate::lisp::alloc::VectorHeader>();
const WORD: usize = std::mem::size_of::<usize>();

// thread.h's layouts, as gdb's `ptype /o' gives them in the configured
// GNU build, counted from the vector header.
const _: () = {
    use std::mem::{offset_of, size_of};
    assert!(offset_of!(ThreadState, m_last_thing_searched) + HEADER == 8);
    assert!(offset_of!(ThreadState, m_saved_last_thing_searched) + HEADER == 16);
    assert!(offset_of!(ThreadState, name) + HEADER == 24);
    assert!(offset_of!(ThreadState, function) + HEADER == 32);
    assert!(offset_of!(ThreadState, result) + HEADER == 40);
    assert!(offset_of!(ThreadState, error_symbol) + HEADER == 48);
    assert!(offset_of!(ThreadState, error_data) + HEADER == 56);
    assert!(offset_of!(ThreadState, event_object) + HEADER == 64);
    assert!(offset_of!(ThreadState, continuation) + HEADER == 72);
    assert!(offset_of!(ThreadState, _c_stack) + HEADER == 80);
    assert!(offset_of!(ThreadState, context) + HEADER == 112);
    assert!(offset_of!(ThreadState, buffer_id) + HEADER == 144);
    assert!(offset_of!(ThreadState, _search_regs) + HEADER == 152);
    assert!(offset_of!(ThreadState, waiting_for_user_input) + HEADER == 200);
    assert!(offset_of!(ThreadState, _getcjmp) + HEADER == 208);
    assert!(offset_of!(ThreadState, status) + HEADER == 416);
    assert!(offset_of!(ThreadState, _wait_condvar) + HEADER == 464);
    assert!(offset_of!(ThreadState, next_thread) + HEADER == 488);
    assert!(offset_of!(ThreadState, _bc) + HEADER == 496);
    assert!(HEADER + size_of::<ThreadState>() == 520);
    assert!(THREAD_LISP_WORDS == 8);
    assert!(offset_of!(LispMutex, name) + HEADER == 8);
    assert!(offset_of!(LispMutex, owner) + HEADER == 16);
    assert!(offset_of!(LispMutex, count) + HEADER == 24);
    assert!(offset_of!(LispMutex, _condition) + HEADER == 32);
    assert!(HEADER + size_of::<LispMutex>() == 80);
    assert!(offset_of!(LispCondVar, mutex) + HEADER == 8);
    assert!(offset_of!(LispCondVar, name) + HEADER == 16);
    assert!(offset_of!(LispCondVar, _cond) + HEADER == 24);
    assert!(HEADER + size_of::<LispCondVar>() == 72);
};

impl crate::lisp::alloc::vectors::Vectorlike for ThreadState {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::Thread;
    const LISP_SLOTS: usize = THREAD_LISP_WORDS;
}

impl ThreadState {
    /// A thread named NAME that will run FUNCTION in the buffer BUFFER_ID
    /// (thread.c's Fmake_thread and the main thread's initializer): its
    /// Lisp words nil but those, its C part zero but the scheduler's.
    pub(super) fn new(name: Value, function: Value, buffer_id: u64) -> Self {
        let nil = || Cell::new(Value::Nil);
        Self {
            m_last_thing_searched: nil(),
            m_saved_last_thing_searched: nil(),
            name: Cell::new(name),
            function: Cell::new(function),
            result: nil(),
            error_symbol: nil(),
            error_data: nil(),
            event_object: nil(),
            continuation: Cell::new(None),
            _c_stack: [0; 4],
            context: Cell::new(None),
            _specpdl: [0; 3],
            buffer_id: Cell::new(buffer_id),
            _search_regs: [0; 6],
            waiting_for_user_input: Cell::new(false),
            _getcjmp: [0; 26],
            status: Cell::new(ThreadStatus::Runnable),
            wake_at: Cell::new(None),
            _thread_condvar: [0; 2],
            _wait_condvar: [0; 3],
            next_thread: Cell::new(None),
            _bc: [0; 3],
        }
    }

    /// thread_live_p: the thread has not ended.
    #[inline]
    pub(super) fn live(&self) -> bool {
        !matches!(self.status.get(), ThreadStatus::Finished)
    }

    /// Whether the thread has a stack: one made and not ended.
    pub(super) fn has_stack(&self) -> bool {
        let continuation = self.continuation.take();
        let has_stack = continuation.is_some();
        self.continuation.set(continuation);
        has_stack
    }

    /// Whether the thread's continuation has run and is suspended (a
    /// continuation that ended is gone).
    pub(super) fn suspended(&self) -> bool {
        let continuation = self.continuation.take();
        let suspended = continuation.as_ref().is_some_and(|stack| stack.started());
        self.continuation.set(continuation);
        suspended
    }

    /// The parked context, read in place: taken out of its cell for
    /// BODY and put back (nothing BODY does reaches this thread's).
    pub(super) fn with_context<R>(
        &self,
        body: impl FnOnce(Option<&mut Box<thread_context::ThreadExecutionContext>>) -> R,
    ) -> R {
        let mut context = self.context.take();
        let result = body(context.as_mut());
        self.context.set(context);
        result
    }
}

/// thread.h's `struct Lisp_Mutex', PVEC_MUTEX: its name, mark_object's
/// one Lisp word, then the lisp_mutex_t: the owner, which mark_object
/// does not follow (a thread pointer, compared and never read here),
/// the count of its owner's locks, and the condition its waiters wait
/// on, which is the scheduler's here.  80 bytes with the header.
#[repr(C)]
pub struct LispMutex {
    pub(super) name: Cell<Value>,
    pub(super) owner: Cell<Option<ThreadRef>>,
    pub(super) count: Cell<u32>,
    _condition: [usize; 6],
}

impl LispMutex {
    /// A free mutex named NAME (Fmake_mutex's lisp_mutex_init).
    pub(super) fn new(name: Value) -> Self {
        Self {
            name: Cell::new(name),
            owner: Cell::new(None),
            count: Cell::new(0),
            _condition: [0; 6],
        }
    }
}

impl crate::lisp::alloc::vectors::Vectorlike for LispMutex {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::Mutex;
    const LISP_SLOTS: usize = 1;
}

/// thread.h's `struct Lisp_CondVar', PVEC_CONDVAR: its mutex and its
/// name, mark_object's two Lisp words, then the sys_cond_t its waiters
/// wait on, which is the scheduler's here.  72 bytes with the header.
#[repr(C)]
pub struct LispCondVar {
    pub(super) mutex: Cell<Value>,
    pub(super) name: Cell<Value>,
    _cond: [usize; 6],
}

impl LispCondVar {
    /// A condition variable of MUTEX named NAME (Fmake_condition_variable).
    pub(super) fn new(mutex: Value, name: Value) -> Self {
        Self {
            mutex: Cell::new(mutex),
            name: Cell::new(name),
            _cond: [0; 6],
        }
    }
}

impl crate::lisp::alloc::vectors::Vectorlike for LispCondVar {
    const TAG: crate::lisp::alloc::VectorTag = crate::lisp::alloc::VectorTag::CondVar;
    const LISP_SLOTS: usize = 2;
}

/// The words of the object THREAD is that its fields' Debug forms show:
/// none of its Lisp words, which are objects the printer walks.
impl std::fmt::Debug for ThreadState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ThreadState")
            .field("status", &self.status.get())
            .field("buffer_id", &self.buffer_id.get())
            .finish_non_exhaustive()
    }
}

/// A thread object, thread.h's `struct thread_state *' (XTHREAD of a
/// thread): the one handle a thread is reached through, whatever names
/// it (a value, current_thread, main_thread, all_threads, a joiner's
/// wait, a process's lock).  Two handles are the same thread when they
/// name the same object.
#[derive(Clone, Copy)]
pub struct ThreadRef(crate::lisp::alloc::VectorlikeRef<ThreadState>);

/// A mutex object, thread.h's `struct Lisp_Mutex *' (XMUTEX of a mutex).
#[derive(Clone, Copy)]
pub struct MutexRef(crate::lisp::alloc::VectorlikeRef<LispMutex>);

/// A condition variable object, thread.h's `struct Lisp_CondVar *'
/// (XCONDVAR of a condition variable).
#[derive(Clone, Copy)]
pub struct CondVarRef(crate::lisp::alloc::VectorlikeRef<LispCondVar>);

macro_rules! thread_object_handle {
    ($handle:ident, $object:ty, $variant:ident) => {
        impl $handle {
            /// The object HEADER heads.
            ///
            /// # Safety
            /// HEADER is an allocated pseudovector of the handle's kind.
            #[inline]
            pub(crate) unsafe fn from_raw(header: *mut crate::lisp::alloc::VectorHeader) -> Self {
                // SAFETY: the caller's contract.
                Self(unsafe { crate::lisp::alloc::VectorlikeRef::from_raw(header) })
            }

            /// allocate_pseudovector of OBJECT, with allocate_vectorlike's
            /// tally_consing of its bytes.
            pub(super) fn allocate(object: $object) -> Self {
                crate::lisp::native_comp::note_lisp_allocation(
                    HEADER + std::mem::size_of::<$object>(),
                );
                Self(crate::lisp::alloc::VectorlikeRef::allocate(object))
            }

            /// The object as a Lisp value.
            #[inline]
            pub(crate) fn value(self) -> Value {
                Value::$variant(self)
            }

            /// The object's address.
            #[inline]
            pub(crate) fn identity(self) -> usize {
                self.0.identity()
            }

            #[inline]
            pub(crate) fn mark_bit(&self) -> crate::lisp::alloc::vectors::VectorMark<'_> {
                self.0.mark_bit()
            }
        }

        impl std::ops::Deref for $handle {
            type Target = $object;

            #[inline]
            fn deref(&self) -> &$object {
                &self.0
            }
        }

        impl PartialEq for $handle {
            #[inline]
            fn eq(&self, other: &Self) -> bool {
                self.0.ptr_eq(&other.0)
            }
        }

        impl Eq for $handle {}

        impl std::hash::Hash for $handle {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                self.identity().hash(state);
            }
        }

        impl std::fmt::Debug for $handle {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "{}<0x{:x}>", stringify!($variant), self.identity())
            }
        }
    };
}

thread_object_handle!(ThreadRef, ThreadState, Thread);
thread_object_handle!(MutexRef, LispMutex, Mutex);
thread_object_handle!(CondVarRef, LispCondVar, CondVar);

impl MutexRef {
    /// Whether THREAD owns the mutex (mutex->owner == THREAD).
    #[inline]
    pub(super) fn is_owned_by(self, thread: ThreadRef) -> bool {
        self.owner.get() == Some(thread)
    }
}

impl InterpreterState {
    /// FOR_EACH_PROCESS: the process of each cell of Vprocess_alist, in
    /// its order (the newest first).  The walk holds the alist's head,
    /// not the interpreter: a caller that runs Lisp between its steps
    /// keeps the cells it has yet to walk on its stack, as GNU's walk
    /// keeps its tail.
    pub(super) fn alist_processes(&self) -> impl Iterator<Item = ProcessRef> + use<> {
        let mut tail = self.process_alist;
        std::iter::from_fn(move || {
            while let Kind::Cons(cell) = tail.kind() {
                tail = cell.cdr.get();
                if let Some(process) = alist_entry_process(cell.car.get()) {
                    return Some(process);
                }
            }
            None
        })
    }

    /// What each process on Vprocess_alist holds of the operating system,
    /// let go as the editor ends: dropped (a child an embedding owns terminated and
    /// reaped, a descriptor closed), or with FORGET left to the system as
    /// Fkill_emacs's exit leaves it.  The objects stay, holding nothing.
    pub(super) fn release_process_hosts(&mut self, forget: bool) {
        let processes = self.alist_processes().collect::<Vec<_>>();
        self.process_alist = Value::Nil;
        for process in processes {
            let host = std::mem::replace(
                &mut *process.get_mut(self).host,
                ProcessHost::new(ProcessStatus::Closed),
            );
            if forget {
                std::mem::forget(host);
            } else {
                drop(host);
            }
        }
    }

    /// thread.c's all_threads: the threads not yet ended, the main thread
    /// first and then each in the order it was made (the order the
    /// scheduler steps them in).
    pub(super) fn all_threads(&self) -> impl Iterator<Item = ThreadRef> + use<> {
        std::iter::successors(Some(self.main_thread), |thread| thread.next_thread.get())
    }
}

/// A process object, process.h's `struct Lisp_Process *' (XPROCESS of a
/// process): the one handle a process is reached through, whatever names
/// it (a value, Vprocess_alist, a channel's chan_process, a connection's
/// server, a child's standard error).  Two handles are the same process
/// when they name the same object.  `state' and `state_mut' borrow the
/// object from the interpreter, so nothing that can run Lisp, suspend or
/// switch threads can be called while a borrow lives; that is what makes
/// the `&mut' sound, every handle of the object being a copy of a word.
#[derive(Clone, Copy)]
pub struct ProcessRef(crate::lisp::alloc::VectorlikeRef<ProcessState>);

impl ProcessRef {
    /// The object HEADER heads.
    ///
    /// # Safety
    /// HEADER is an allocated PVEC_PROCESS.
    #[inline]
    pub(crate) unsafe fn from_raw(header: *mut crate::lisp::alloc::VectorHeader) -> Self {
        // SAFETY: the caller's contract.
        Self(unsafe { crate::lisp::alloc::VectorlikeRef::from_raw(header) })
    }

    /// allocate_process: OBJECT as a pseudovector, with
    /// allocate_vectorlike's tally_consing of its bytes.
    pub(crate) fn allocate(object: ProcessState) -> Self {
        crate::lisp::native_comp::note_lisp_allocation(
            HEADER + std::mem::size_of::<ProcessState>(),
        );
        Self(crate::lisp::alloc::VectorlikeRef::allocate(object))
    }

    /// The process as a Lisp object.
    #[inline]
    pub(crate) fn value(self) -> Value {
        Value::Process(self)
    }

    /// The object's address.
    #[inline]
    pub(crate) fn identity(self) -> usize {
        self.0.identity()
    }

    #[inline]
    pub(crate) fn mark_bit(&self) -> crate::lisp::alloc::vectors::VectorMark<'_> {
        self.0.mark_bit()
    }

    /// The object's address, for the image copier's stores.
    #[cfg(test)]
    pub(super) fn as_ptr(self) -> *mut ProcessState {
        self.0.as_ptr()
    }

    /// The object, for the collector, the dumper and the image copier,
    /// which read it while nothing else does.
    #[inline]
    pub(crate) fn object(&self) -> &ProcessState {
        // SAFETY: an allocated PVEC_PROCESS (the handle's contract); its
        // callers read it while no borrow of `state_mut' lives.
        unsafe { &*self.0.as_ptr() }
    }

    /// The process's state, its object (XPROCESS).
    #[inline]
    pub(super) fn get(self, _interp: &InterpreterState) -> &ProcessState {
        // SAFETY: an allocated PVEC_PROCESS; the borrow is the
        // interpreter's, so no `get_mut' of any handle lives beside it.
        unsafe { &*self.0.as_ptr() }
    }

    /// The process's state to change.
    #[inline]
    pub(super) fn get_mut(self, _interp: &mut InterpreterState) -> &mut ProcessState {
        // SAFETY: an allocated PVEC_PROCESS; the borrow is the
        // interpreter's exclusive one, so no other borrow of the object
        // made through a handle lives beside it.
        unsafe { &mut *self.0.as_ptr() }
    }

    /// `get', for the readers written when a process's state was a side
    /// table's entry that could be missing: Some for every process.
    #[inline]
    pub(super) fn state(self, interp: &InterpreterState) -> Option<&ProcessState> {
        Some(self.get(interp))
    }

    /// `get_mut', Some for every process.
    #[inline]
    pub(super) fn state_mut(self, interp: &mut InterpreterState) -> Option<&mut ProcessState> {
        Some(self.get_mut(interp))
    }
}

impl PartialEq for ProcessRef {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

impl Eq for ProcessRef {}

impl std::hash::Hash for ProcessRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.identity().hash(state);
    }
}

impl std::fmt::Debug for ProcessRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Process<0x{:x}>", self.identity())
    }
}

impl Interpreter {
    pub fn process_plist_value(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).map(|process| process.plist)
    }

    /// GNU's `Vprocess_alist' membership: a process stays visible to
    /// `process-list', `get-process', and `get-buffer-process' after it
    /// exits until status_notify processes the change -- process.c:7853
    /// removes it there (`delete-exited-processes', default t) right
    /// before the sentinel runs -- or `delete-process' removes it.
    fn in_process_alist(process: &ProcessState) -> bool {
        process.host.in_alist
    }

    /// remove_process's `Vprocess_alist = Fdelq (Frassq (proc,
    /// Vprocess_alist), Vprocess_alist)': the process's cell taken off,
    /// its cdr left as it was, so a FOR_EACH_PROCESS walk standing on it
    /// goes on to the cells that followed it then.
    fn leave_process_alist(&mut self, process: ProcessRef) {
        let state = process.get_mut(self);
        if !state.host.in_alist {
            return;
        }
        state.host.in_alist = false;
        let mut previous: Option<crate::lisp::types::SharedCons> = None;
        let mut tail = self.process_alist;
        while let Kind::Cons(cell) = tail.kind() {
            let next = cell.cdr.get();
            if alist_entry_process(cell.car.get()) == Some(process) {
                match previous {
                    None => self.process_alist = next,
                    Some(previous) => previous.cdr.set(next),
                }
                return;
            }
            previous = Some(cell);
            tail = next;
        }
    }

    /// process.c:remove_process: the process leaves Vprocess_alist and its
    /// channels close (deactivate_process), its status and sentinel left
    /// as they are.  The unwind of a make-process or make-pipe-process
    /// that signaled once the process was made, which start_process_unwind
    /// does only for a process with no child; deactivate_process signals
    /// none.
    pub(crate) fn remove_process(&mut self, process: ProcessRef) {
        self.leave_process_alist(process);
        if let Some(process) = process.state_mut(self) {
            Self::deactivate_process_channels(process);
        }
    }

    /// deactivate_process's closing of every channel the process holds (a
    /// child that has ended goes with them).
    fn deactivate_process_channels(process: &mut ProcessState) {
        gnutls_deinit(&mut process.host.gnutls);
        if process.host.read_output_delay > 0 {
            crate::lisp::primitives::process_output_delay_given_up();
            process.host.read_output_delay = 0;
            process.read_output_skip = false;
        }
        process.host.serial = None;
        process.host.module_pipe = None;
        process.host.pipe_input = None;
        process.host.network = None;
        process.host.null_output = None;
        process.host.dns_request = None;
        if let Some(runtime) = process.host.runtime.as_mut() {
            runtime.child.stdin = None;
            runtime.child.stdout = None;
            runtime.child.stderr = None;
            runtime.pty_input = None;
            runtime.pty_output = None;
        }
        if child_ended(process) {
            process.host.runtime = None;
        }
    }

    /// process.c:create_pty: a `real' process with no child, p->pid -2.
    /// With PTY (a pseudo-terminal's master, the slave when create_pty
    /// opens it, and its name), the master is both the channel read and
    /// the one written, and the slave stays open as WRITE_TO_SUBPROCESS.
    pub(crate) fn make_childless_pty_process(
        &mut self,
        process: ProcessRef,
        pty: Option<(fs::File, Option<fs::File>, Option<String>)>,
    ) -> Result<(), LispError> {
        let Some(process) = process.state_mut(self) else {
            return Ok(());
        };
        process.process_type = Value::symbol("real");
        process.host.childless_pid = Some(-2);
        if let Some((master, slave, name)) = pty {
            // p->infd = p->outfd = pty_fd: one descriptor.
            let master = std::sync::Arc::new(master);
            process.host.module_pipe = Some((std::sync::Arc::clone(&master), None));
            process.host.pipe_input = Some((slave, master));
            if let Some(name) = name {
                // pset_tty_name (p, build_string (pty_name)), p->pty_in =
                // p->pty_out = true.
                process.tty_name = Value::string(&name);
                process.pty_in = true;
                process.pty_out = true;
            }
        }
        Ok(())
    }

    /// pset_command (p, Fcopy_sequence (command)).
    pub(crate) fn set_process_command(&mut self, process: ProcessRef, command: Value) {
        if let Some(process) = process.state_mut(self) {
            process.command = command;
        }
    }

    /// create_process's child for PROCESS once it is forked: its pid,
    /// its pty's name and the channels RUNTIME holds.
    pub(crate) fn attach_process_runtime(&mut self, process: ProcessRef, runtime: RunningProcess) {
        let os_pid = runtime.child.id();
        // pset_tty_name (p, build_string (pty_name)), with p->pty_in and
        // p->pty_out for the streams on it.
        let tty_name = runtime
            .pty_slave_name
            .as_deref()
            .map_or(Value::Nil, Value::string);
        let (pty_in, pty_out) = (runtime.pty_input.is_some(), runtime.pty_output.is_some());
        if let Some(process) = process.state_mut(self) {
            process.host.os_pid = Some(os_pid);
            if !tty_name.is_nil() {
                process.tty_name = tty_name;
                process.pty_in = pty_in;
                process.pty_out = pty_out;
            }
            process.host.runtime = Some(runtime);
        }
    }

    /// Fprocess_id: the child's pid, a childless pty process's -2, else nil.
    pub(crate) fn process_id_value(&self, process: ProcessRef) -> Value {
        match process.state(self) {
            Some(process) => match (process.host.os_pid, process.host.childless_pid) {
                (Some(pid), _) => Value::Integer(i64::from(pid)),
                (None, Some(pid)) => Value::Integer(i64::from(pid)),
                (None, None) => Value::Nil,
            },
            None => Value::Nil,
        }
    }

    /// Fprocess_list: Fmapcar (Qcdr, Vprocess_alist).
    pub fn process_list_value(&self) -> Value {
        Value::list(self.alist_processes().map(ProcessRef::value))
    }

    /// Vprocess_alist itself, for a FOR_EACH_PROCESS walk of its cells.
    pub(crate) fn process_alist(&self) -> Value {
        self.process_alist
    }

    /// kill_buffer_processes's test as its walk reaches PROCESS, whose buffer
    /// is to be BUFFER_ID (any, for None): Some(true) for a network,
    /// serial or pipe connection, which Fdelete_process deletes,
    /// Some(false) for a subprocess whose input channel is open (p->infd >=
    /// 0), which is sent SIGHUP, and None for any other.
    pub(crate) fn kill_buffer_process_action(
        &self,
        process: ProcessRef,
        buffer_id: Option<u64>,
    ) -> Option<bool> {
        let process = process.get(self);
        if buffer_id.is_some_and(|buffer_id| process.host.buffer_id != Some(buffer_id)) {
            return None;
        }
        if process.kind() != ProcessKind::Real {
            Some(true)
        } else if infd_open(process) {
            Some(false)
        } else {
            None
        }
    }

    pub fn set_process_plist_value(&mut self, process: ProcessRef, plist: Value) -> bool {
        if let Some(process) = process.state_mut(self) {
            process.plist = plist;
            true
        } else {
            false
        }
    }

    pub fn set_process_gnutls_boot_parameters(
        &mut self,
        process: ProcessRef,
        parameters: Value,
    ) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        process.gnutls_boot_parameters = parameters;
        true
    }

    pub(crate) fn process_gnutls_boot_parameters(&self, process: ProcessRef) -> Option<Value> {
        process
            .state(self)
            .map(|process| process.gnutls_boot_parameters)
    }

    pub(crate) fn clear_process_gnutls_boot_parameters(&mut self, process: ProcessRef) -> bool {
        self.set_process_gnutls_boot_parameters(process, Value::Nil)
    }

    pub fn process_gnutls_initstage(&self, process: ProcessRef) -> Option<i64> {
        process
            .state(self)
            .map(|process| process.host.gnutls.initstage)
    }

    /// gnutls.c:emacs_gnutls_deinit: nil while p->gnutls_p is false, the
    /// session left as it is; else the session and its credentials freed,
    /// the stage put below GNUTLS_STAGE_INIT, p->gnutls_p cleared, and t.
    pub fn deinit_process_gnutls(&mut self, process: ProcessRef) -> Option<bool> {
        process
            .state_mut(self)
            .map(|process| gnutls_deinit(&mut process.host.gnutls))
    }

    /// Fgnutls_boot's session for PROCESS, at GNUTLS_STAGE_CRED_SET,
    /// with p->gnutls_complete_negotiation_p.
    pub(crate) fn install_process_gnutls(
        &mut self,
        process: ProcessRef,
        session: ProcessGnuTlsSession,
        complete_negotiation: bool,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        process.host.gnutls.session = Some(session);
        process.host.gnutls.initstage = GNUTLS_STAGE_CRED_SET;
        process.host.gnutls.complete_negotiation_p = complete_negotiation;
        Ok(())
    }

    /// Fgnutls_boot's "Mark PROC as a GnuTLS process": its session
    /// forgotten (a session whose gnutls_p emacs_gnutls_deinit left set
    /// aside), the stage GNUTLS_STAGE_EMPTY.
    pub(crate) fn reset_process_gnutls(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.session = None;
            process.host.gnutls.initstage = GNUTLS_STAGE_EMPTY;
        }
    }

    /// p->gnutls_log_level of PROCESS.
    pub(crate) fn process_gnutls_log_level(&self, process: ProcessRef) -> i32 {
        process
            .state(self)
            .map_or(0, |process| process.host.gnutls.log_level)
    }

    pub(crate) fn set_process_gnutls_log_level(&mut self, process: ProcessRef, level: i32) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.log_level = level;
        }
    }

    /// p->gnutls_certificates of PROCESS: CERTIFICATES, or none.
    pub(crate) fn set_process_gnutls_certificates(
        &mut self,
        process: ProcessRef,
        certificates: Option<GnuTlsCertificates>,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.certificates = certificates;
        }
    }

    /// p->gnutls_extra_peer_verification |= FLAGS.
    pub(crate) fn add_process_gnutls_extra_peer_verification(
        &mut self,
        process: ProcessRef,
        flags: u32,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.extra_peer_verification |= flags;
        }
    }

    pub(crate) fn set_process_gnutls_initstage(&mut self, process: ProcessRef, stage: i64) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.initstage = stage;
        }
    }

    /// p->gnutls_p of PROCESS.
    pub(crate) fn process_gnutls_p(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.host.gnutls.gnutls_p)
    }

    pub(crate) fn set_process_gnutls_p(&mut self, process: ProcessRef, gnutls_p: bool) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.gnutls_p = gnutls_p;
        }
    }

    /// p->gnutls_complete_negotiation_p of PROCESS.
    pub(crate) fn process_gnutls_complete_negotiation(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.host.gnutls.complete_negotiation_p)
    }

    /// p->gnutls_handshakes_tried++, the count after it.
    pub(crate) fn count_gnutls_handshake(&mut self, process: ProcessRef) -> u32 {
        process.state_mut(self).map_or(0, |process| {
            process.host.gnutls.handshakes_tried =
                process.host.gnutls.handshakes_tried.saturating_add(1);
            process.host.gnutls.handshakes_tried
        })
    }

    /// One gnutls_handshake of PROCESS's session, and whether
    /// emacs_gnutls_handle_error found its error fatal; None with no
    /// session.
    pub(crate) fn process_gnutls_handshake_step(
        &mut self,
        process: ProcessRef,
    ) -> Option<(std::ffi::c_int, bool)> {
        let session = process.state_mut(self)?.host.gnutls.session.as_mut()?;
        Some(session.handshake_step())
    }

    /// The raw state of PROCESS's session, which gnutls_verify_boot
    /// queries without Lisp running.
    pub(crate) fn process_gnutls_raw_state(
        &self,
        process: ProcessRef,
    ) -> Option<*mut std::ffi::c_void> {
        Some(
            process
                .state(self)?
                .host
                .gnutls
                .session
                .as_ref()?
                .raw_state(),
        )
    }

    /// p->gnutls_peer_verification, which gnutls_verify_boot sets.
    pub(crate) fn set_process_gnutls_peer_verification(
        &mut self,
        process: ProcessRef,
        verification: u32,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.gnutls.peer_verification = verification;
        }
    }

    /// What Fgnutls_peer_status reads of PROCESS at GNUTLS_STAGE_READY:
    /// its session, p->gnutls_peer_verification,
    /// p->gnutls_extra_peer_verification and p->gnutls_certificates.  The
    /// caller queries them without invoking Lisp or yielding; they remain
    /// owned by this process throughout that synchronous query.
    pub(crate) fn process_gnutls_peer_state(
        &self,
        process: ProcessRef,
    ) -> Option<(*mut std::ffi::c_void, u32, u32, Vec<*mut std::ffi::c_void>)> {
        let tls = &process.state(self)?.host.gnutls;
        if tls.initstage != GNUTLS_STAGE_READY {
            return None;
        }
        Some((
            tls.session.as_ref()?.raw_state(),
            tls.peer_verification,
            tls.extra_peer_verification,
            tls.certificates
                .as_ref()
                .map(|certificates| certificates.handles().to_vec())
                .unwrap_or_default(),
        ))
    }

    pub(crate) fn process_gnutls_bye(
        &mut self,
        process: ProcessRef,
        continue_transport: bool,
    ) -> Result<std::ffi::c_int, LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        // Fgnutls_bye: gnutls_deinit_certificates, then gnutls_bye.
        process.host.gnutls.certificates = None;
        let session = process
            .host
            .gnutls
            .session
            .as_mut()
            .ok_or_else(|| LispError::Signal("GnuTLS session is not initialized".into()))?;
        Ok(session.bye(continue_transport))
    }

    /// CHECK_THREAD and XTHREAD of VALUE.
    pub(crate) fn resolve_thread(&self, value: &Value) -> Result<ThreadRef, LispError> {
        match value.kind() {
            Kind::Thread(thread) => Ok(thread),
            other => Err(wrong_type_argument("threadp", other.value())),
        }
    }

    /// CHECK_MUTEX and XMUTEX of VALUE.
    pub(crate) fn resolve_mutex(&self, value: &Value) -> Result<MutexRef, LispError> {
        match value.kind() {
            Kind::Mutex(mutex) => Ok(mutex),
            other => Err(wrong_type_argument("mutexp", other.value())),
        }
    }

    /// CHECK_CONDVAR and XCONDVAR of VALUE.
    pub(crate) fn resolve_condition_variable(
        &self,
        value: &Value,
    ) -> Result<CondVarRef, LispError> {
        match value.kind() {
            Kind::CondVar(condvar) => Ok(condvar),
            other => Err(wrong_type_argument("condition-variable-p", other.value())),
        }
    }

    /// CHECK_PROCESS and XPROCESS of VALUE: the process's handle.
    pub fn resolve_process_id(&self, value: &Value) -> Result<ProcessRef, LispError> {
        match value.kind() {
            Kind::Process(process) => Ok(process),
            other => Err(wrong_type_argument("processp", other.value())),
        }
    }

    /// process.c:open_channel_for_module duplicates the pipe's writer. The
    /// module owns the duplicate; the process retains both original ends.
    /// Fmake_pipe_process's channels, for the pipe process PROCESS.
    pub(crate) fn install_pipe_process_channels(
        &mut self,
        process: ProcessRef,
        channels: crate::lisp::primitives::PipeProcessChannels,
    ) {
        if let Some(process) = process.state_mut(self) {
            let (reader, writer) = channels.output;
            process.host.module_pipe = Some((std::sync::Arc::new(reader), Some(writer)));
            let (input, writer) = channels.input;
            process.host.pipe_input = Some((Some(input), std::sync::Arc::new(writer)));
        }
    }

    /// The pipe process PROCESS's SUBPROCESS_STDOUT, create_process's
    /// forkerr as it is (no copy of it made); None once an earlier child
    /// was given it.
    #[cfg(unix)]
    pub(crate) fn pipe_process_stderr_fd(&self, process: ProcessRef) -> Option<std::os::fd::RawFd> {
        use std::os::fd::AsRawFd;
        process
            .state(self)
            .and_then(|process| process.host.module_pipe.as_ref())
            .and_then(|(_, writer)| writer.as_ref())
            .map(AsRawFd::as_raw_fd)
    }

    /// A duplicate of the pipe process PROCESS's SUBPROCESS_STDOUT,
    /// which create_process gives a child as its standard error; None
    /// once an earlier child was given it (forkerr -1).
    pub(crate) fn pipe_process_stderr_writer(
        &self,
        process: ProcessRef,
    ) -> Result<Option<fs::File>, LispError> {
        process
            .state(self)
            .and_then(|process| process.host.module_pipe.as_ref())
            .and_then(|(_, writer)| writer.as_ref())
            .map(|writer| {
                writer
                    .try_clone()
                    .map_err(|error| LispError::Signal(error.to_string()))
            })
            .transpose()
    }

    /// create_process's close_process_fd of the SUBPROCESS_STDOUT of the
    /// pipe process PROCESS once a child has it as its standard error:
    /// the pipe's end comes when the child's copies close.
    pub(crate) fn close_pipe_process_output_writer(&mut self, process: ProcessRef) {
        if let Some((_, writer)) = process
            .state_mut(self)
            .and_then(|process| process.host.module_pipe.as_mut())
        {
            *writer = None;
        }
    }

    /// wait_reading_process_output's read of zero bytes from a pipe
    /// process: deactivate_process closes its channels, and one still
    /// running turns (exit 0).
    pub(crate) fn finish_pipe_process_at_eof(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self)
            && process.kind() == ProcessKind::Pipe
        {
            // "Preserve status of processes already terminated."
            process.tick = crate::lisp::eval::next_process_tick();
            process.host.module_pipe = None;
            process.host.pipe_input = None;
            process.host.null_output = None;
            if process.host.status.is_live() {
                process.host.status = ProcessStatus::Exit;
                process.host.exit_code = Some(0);
                process.host.exit_signal = None;
            }
        }
    }

    /// create_process's close_process_fd of the WRITE_TO_SUBPROCESS and
    /// SUBPROCESS_STDIN of the pipe process PROCESS once it is another
    /// process's standard error.
    pub(crate) fn close_pipe_process_input(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            // close_process_fd of WRITE_TO_SUBPROCESS and SUBPROCESS_STDIN,
            // p->outfd left naming the closed descriptor.
            if process.host.pipe_input.take().is_some() {
                process.host.outfd_stale = true;
            }
        }
    }

    pub(crate) fn open_module_channel(
        &mut self,
        value: &Value,
    ) -> Result<std::ffi::c_int, LispError> {
        let process = self.resolve_process_id(value)?;
        let process = process.state_mut(self).expect("resolved process");
        if process.kind() != ProcessKind::Pipe {
            return Err(wrong_type_argument("pipe-process-p", *value));
        }
        // process.c:open_channel_for_module: report_file_error ("Cannot
        // duplicate file descriptor", Qnil) with dup's errno.
        Self::module_channel_fd(process).map_err(|error| {
            primitives::report_file_errno_files(
                self,
                "Cannot duplicate file descriptor",
                &[],
                &error,
            )
        })
    }

    /// dup of PROCESS's SUBPROCESS_STDOUT, the pipe made for a module
    /// channel the first time; a dead process's descriptor is -1, so the
    /// dup fails with EBADF.
    fn module_channel_fd(process: &mut ProcessState) -> std::io::Result<std::ffi::c_int> {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        let bad_descriptor = || std::io::Error::from_raw_os_error(libc::EBADF);
        if !process.host.status.is_live() {
            return Err(bad_descriptor());
        }
        if process.host.module_pipe.is_none() {
            let mut fds = [-1; 2];
            // SAFETY: PIPE writes exactly two descriptors to FDS. Each is
            // immediately owned, including on later setup failure.
            if unsafe { libc::pipe(fds.as_mut_ptr()) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let reader = unsafe { OwnedFd::from_raw_fd(fds[0]) };
            let writer = unsafe { OwnedFd::from_raw_fd(fds[1]) };
            for fd in [reader.as_raw_fd(), writer.as_raw_fd()] {
                if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } == -1 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            if unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } == -1 {
                return Err(std::io::Error::last_os_error());
            }
            process.host.module_pipe = Some((
                std::sync::Arc::new(fs::File::from(reader)),
                Some(fs::File::from(writer)),
            ));
        }
        // A pipe process another process has as its standard error no
        // longer holds SUBPROCESS_STDOUT: dup of -1 fails with EBADF.
        let Some(writer) = process
            .host
            .module_pipe
            .as_ref()
            .expect("pipe installed")
            .1
            .as_ref()
        else {
            return Err(bad_descriptor());
        };
        // SAFETY: the descriptor is live; the caller assumes ownership of DUP.
        let fd = unsafe { libc::dup(writer.as_raw_fd()) };
        if fd == -1 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(fd)
        }
    }

    /// process.c:make_process: allocate_process of a process named NAME
    /// (already made unique) of TYPE, with HOST its host part, its mark a
    /// marker that points nowhere and its thread the current one, put on
    /// Vprocess_alist.
    fn make_process(&mut self, name: Value, process_type: &str, host: ProcessHost) -> ProcessRef {
        let thread = self.current_thread.value();
        let readmax = self.process_readmax();
        let process = ProcessRef::allocate(ProcessState::new(
            name,
            Value::symbol(process_type),
            Value::Nil,
            thread,
            readmax,
            host,
        ));
        let marker = self.make_marker();
        if let Some(state) = process.state_mut(self) {
            state.mark = marker;
        }
        // Vprocess_alist = Fcons (Fcons (name, val), Vprocess_alist).
        self.process_alist = Value::cons(Value::cons(name, process.value()), self.process_alist);
        process
    }

    /// process.c:make_process: a process named NAME, made unique, with
    /// status `run', a marker that points nowhere, no buffer, command or
    /// coding systems, in Vprocess_alist; Fmake_process's pset_type
    /// `real' (REAL) or Fmake_pipe_process's `pipe'.
    pub(crate) fn create_process(&mut self, real: bool, name: Value) -> Result<Value, LispError> {
        let name = self.make_process_name(name)?;
        let process = self.make_process(
            name,
            if real { "real" } else { "pipe" },
            ProcessHost::new(ProcessStatus::Run),
        );
        if let Some(process) = process.state_mut(self) {
            // Fmake_process's and Fmake_pipe_process's pset_childp (p, Qt).
            process.contact = Value::T;
        }
        Ok(process.value())
    }

    /// Create a network process record (server listener, client stream, or
    /// an accepted server-child stream).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_network_process(
        &mut self,
        name: Value,
        buffer_id: Option<u64>,
        inherit_coding_system_flag: bool,
        filter: Option<Value>,
        sentinel: Option<Value>,
        log: Option<Value>,
        plist: Value,
        network: Option<NetworkRuntime>,
        contact_host: Option<String>,
        contact_service: Option<i64>,
        remote: Option<String>,
        contact: Value,
        decoding: Value,
        encoding: Value,
    ) -> Result<Value, LispError> {
        // make_process: NAME, or NAME<1>, NAME<2>... until no process has
        // it.
        let name = self.make_process_name(name)?;
        let status = match &network {
            Some(NetworkRuntime::Listener(_) | NetworkRuntime::UnixListener(_)) => {
                ProcessStatus::Listen
            }
            Some(
                NetworkRuntime::Stream(_)
                | NetworkRuntime::Datagram { .. }
                | NetworkRuntime::UnixStream(_),
            ) => ProcessStatus::Open,
            // make_process's `run', which a connection reads as `open',
            // until connect_network_socket gives it its socket.
            None => ProcessStatus::Open,
        };
        let process = self.make_process(
            name,
            "network",
            ProcessHost {
                buffer_id,
                network,
                contact_host,
                contact_service,
                remote,
                ..ProcessHost::new(status)
            },
        );
        let buffer = buffer_id
            .and_then(|id| self.buffer_value(id))
            .unwrap_or(Value::Nil);
        let Some(state) = process.state_mut(self) else {
            unreachable!("a process is its state")
        };
        state.buffer = buffer;
        state.filter = filter.unwrap_or_else(|| Value::symbol("internal-default-process-filter"));
        state.sentinel =
            sentinel.unwrap_or_else(|| Value::symbol("internal-default-process-sentinel"));
        state.log = log.unwrap_or(Value::Nil);
        state.inherit_coding_system_flag = inherit_coding_system_flag;
        state.decoding = decoding;
        state.encoding = encoding;
        state.plist = plist;
        state.contact = contact;
        let mark = state.mark_marker();
        let initial_position =
            buffer_id.and_then(|id| self.get_buffer_by_id(id).map(|buffer| buffer.point_max()));
        if let Some(mark) = mark {
            self.set_marker(mark, initial_position, buffer_id)?;
        }
        self.setup_process_coding_systems(decoding, encoding)?;
        Ok(process.value())
    }

    /// Create a serial connection process backed by an already-open port.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_serial_process(
        &mut self,
        name: Value,
        (buffer_id, buffer): (Option<u64>, Value),
        filter: Option<Value>,
        sentinel: Option<Value>,
        plist: Value,
        serial: super::SerialRuntime,
        contact: Value,
        decoding: Value,
        encoding: Value,
        query_on_exit_flag: bool,
        stopped: bool,
    ) -> Result<Value, LispError> {
        let name = self.make_process_name(name)?;
        let process = self.make_process(
            name,
            "serial",
            ProcessHost {
                buffer_id,
                traffic_stopped: stopped,
                serial: Some(serial),
                ..ProcessHost::new(ProcessStatus::Open)
            },
        );
        let Some(state) = process.state_mut(self) else {
            unreachable!("a process is its state")
        };
        state.buffer = buffer;
        state.filter = filter.unwrap_or_else(|| Value::symbol("internal-default-process-filter"));
        state.sentinel =
            sentinel.unwrap_or_else(|| Value::symbol("internal-default-process-sentinel"));
        state.kill_without_query = !query_on_exit_flag;
        state.decoding = decoding;
        state.encoding = encoding;
        state.plist = plist;
        state.contact = contact;
        let mark = state.mark_marker();
        let initial_position =
            buffer_id.and_then(|id| self.get_buffer_by_id(id).map(|buffer| buffer.point_max()));
        if let Some(mark) = mark {
            self.set_marker(mark, initial_position, buffer_id)?;
        }
        self.setup_process_coding_systems(decoding, encoding)?;
        Ok(process.value())
    }

    /// process.c setup_process_coding_systems once a connection has its
    /// channels: setup_coding_system signals `coding-system-error' for an
    /// undefined coding, the process staying registered as GNU leaves it.
    pub(crate) fn setup_process_coding_systems(
        &self,
        decoding: Value,
        encoding: Value,
    ) -> Result<(), LispError> {
        use crate::lisp::primitives::coding::checked_coding_given;
        checked_coding_given(self, &decoding)?;
        checked_coding_given(self, &encoding)?;
        Ok(())
    }

    /// GNU p->childp (process-contact with KEY t): t for a real child,
    /// the full contact plist for a network process.
    pub fn process_contact_plist(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).map(|process| process.contact)
    }

    /// p->name: the Lisp string itself.
    pub fn process_name(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).map(|process| process.name)
    }

    pub fn process_os_id(&self, process: ProcessRef) -> Option<u32> {
        process.state(self).and_then(|process| process.host.os_pid)
    }

    #[cfg(test)]
    pub(crate) fn process_output_delivery_count(&self, process: ProcessRef) -> Option<u64> {
        process
            .state(self)
            .map(|process| process.host.output_delivery_count)
    }

    pub(crate) fn note_process_output_delivery(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            process.host.output_delivery_count =
                process.host.output_delivery_count.saturating_add(1);
        }
    }

    /// GNU `process-command': child processes expose the program followed by
    /// its argument vector; pipe and network process records have no command.
    pub fn process_command_value(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).map(|process| {
            if process.host.traffic_stopped {
                Value::T
            } else {
                process.command
            }
        })
    }

    /// process.c:Fget_process's search of Vprocess_alist for the string
    /// NAME: Fassoc, so the first process whose name is `equal' to it.
    pub(crate) fn find_process_named(&self, name: &Value) -> Option<ProcessRef> {
        self.alist_processes()
            .find(|process| crate::lisp::primitives::strings_equal(&process.get(self).name, name))
    }

    /// process.c:make_process's name for a new process: NAME itself when
    /// no process has it, else the first concat2 (NAME, "<I>"), I from 1,
    /// that none has.
    pub(crate) fn make_process_name(&mut self, name: Value) -> Result<Value, LispError> {
        let mut candidate = name;
        let mut index = 1_i64;
        while self.find_process_named(&candidate).is_some() {
            candidate = crate::lisp::primitives::call(
                self,
                "concat",
                &[name, Value::string(&format!("<{index}>"))],
                &mut Env::new(),
            )?;
            index += 1;
        }
        Ok(candidate)
    }

    pub fn process_sentinel(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).and_then(ProcessState::sentinel)
    }

    /// p->sentinel itself, as Fprocess_sentinel answers it.
    pub fn process_sentinel_value(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).map(|process| process.sentinel)
    }

    /// pset_sentinel: SENTINEL, or `internal-default-process-sentinel'
    /// for none.
    pub fn set_process_sentinel(&mut self, process: ProcessRef, sentinel: Option<Value>) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        process.sentinel =
            sentinel.unwrap_or_else(|| Value::symbol("internal-default-process-sentinel"));
        true
    }

    pub fn set_process_stderr(&mut self, process: ProcessRef, stderr: Option<ProcessRef>) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        // pset_stderrproc.
        process.stderrproc = stderr.map_or(Value::Nil, ProcessRef::value);
        true
    }

    /// p->stderrproc, none when nil.
    pub fn process_stderr(&self, process: ProcessRef) -> Option<ProcessRef> {
        match process.get(self).stderrproc.kind() {
            Kind::Process(stderr) => Some(stderr),
            _ => None,
        }
    }

    /// status_notify's `update_tick = process_tick', set before its walk
    /// so that processes its sentinels change are walked again.
    pub(crate) fn begin_status_notify(&mut self) {
        self.process_update_tick = crate::lisp::eval::current_process_tick();
    }

    /// p->tick != p->update_tick of a process on Vprocess_alist.
    fn status_change_awaits_notification(process: &ProcessState) -> bool {
        process.host.in_alist && process.tick != process.update_tick
    }

    /// status_notify's FOR_EACH_PROCESS: every process, whatever thread it
    /// is locked to, newest first, as the walk starts.  The walk runs
    /// sentinels: the processes are held rooted (SAFE_ALLOCA_LISP), so one
    /// a sentinel takes off the alist and drops stays until the walk has
    /// passed it.
    pub(crate) fn status_notify_order(&self) -> crate::lisp::RootedVec<ProcessRef> {
        crate::lisp::RootedVec::from_iterator(self.alist_processes())
    }

    /// handle_child_signal's records of the children that ended, as its
    /// handler makes them whenever SIGCHLD comes.
    #[cfg(test)]
    pub(crate) fn record_child_signals(&mut self) {
        for process_id in self.child_process_ids() {
            let _ = self.refresh_process_id(process_id);
        }
    }

    /// Every process with a child, whatever thread it is locked to:
    /// handle_child_signal's walk of Vprocess_alist (a child of a process
    /// taken off it is the reaper's, deleted_pid_list's).  Its callers
    /// run no Lisp while they hold it.
    pub(crate) fn child_process_ids(&self) -> Vec<ProcessRef> {
        self.alist_processes()
            .filter(|process| process.get(self).host.runtime.is_some())
            .collect()
    }

    /// status_notify's `if (p->tick != p->update_tick) { p->update_tick =
    /// p->tick; ...': whether PROCESS, still on Vprocess_alist, has a
    /// change to report, which is then taken.
    pub(crate) fn take_process_status_change(&mut self, process: ProcessRef) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        if !Self::status_change_awaits_notification(process) {
            return false;
        }
        process.update_tick = process.tick;
        true
    }

    /// status_notify's `while (...)' of whether to read PROCESS's
    /// remaining output: not with a filter of t, connecting or listening,
    /// a stopped connection (p->command t), no input channel
    /// (p->infd < 0), or when it is DELETING_PROCESS.
    pub(crate) fn status_notify_reads_output(
        &self,
        process: ProcessRef,
        deleting: Option<ProcessRef>,
    ) -> bool {
        if deleting == Some(process) {
            return false;
        }
        process.state(self).is_some_and(|process| {
            process.filter != Value::T
                && !matches!(
                    process.host.status,
                    ProcessStatus::Connect(_) | ProcessStatus::Listen
                )
                && !process.host.traffic_stopped
                && (infd_open(process)
                    || !process.host.pending_stdout.is_empty()
                    || !process.host.pending_stderr.is_empty())
        })
    }

    /// status_notify past its reads: status_message of PROCESS's status
    /// now; a terminal one (signal, exit or closed) removes it from
    /// Vprocess_alist (`delete-exited-processes') or deactivates it; and
    /// p->update_tick = p->tick again, for the changes those made.
    pub(crate) fn status_notify_message(&mut self, process: ProcessRef) -> Option<String> {
        let remove = self
            .symbol_value_key(cached_symbol!("delete-exited-processes"))
            .is_none_or(|value| value.is_truthy());
        let handle = process;
        let process = process.state_mut(self)?;
        // "Get the text to use for the message."
        update_status(process);
        let message = Self::process_status_message(process);
        let ended = matches!(
            process.host.status,
            ProcessStatus::Signal | ProcessStatus::Exit | ProcessStatus::Closed
        );
        if ended {
            gnutls_deinit(&mut process.host.gnutls);
            Self::deactivate_process_channels(process);
        }
        process.update_tick = process.tick;
        if ended && remove {
            self.leave_process_alist(handle);
        }
        Some(message)
    }

    pub fn process_log_function(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).and_then(ProcessState::log)
    }

    /// NETCONN1_P || SERIALCONN1_P || PIPECONN1_P: a process whose contact
    /// is a plist.
    pub(crate) fn is_connection_process(&self, process: ProcessRef) -> bool {
        process.state(self).is_some_and(|process| {
            matches!(
                process.kind(),
                ProcessKind::Network | ProcessKind::Serial | ProcessKind::Pipe
            )
        })
    }

    pub fn is_network_process(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.kind() == ProcessKind::Network)
    }

    /// The live socket descriptor behind a network process, or None when the
    /// process has no runtime left.  process.c:2984 reads `p->infd' here and
    /// signals "Process is not running" when it is negative.
    pub fn network_socket_fd(&self, process: ProcessRef) -> Option<std::os::fd::RawFd> {
        use std::os::fd::AsRawFd;
        match process.state(self)?.host.network.as_ref()? {
            crate::lisp::eval::NetworkRuntime::Listener(listener) => Some(listener.as_raw_fd()),
            crate::lisp::eval::NetworkRuntime::Stream(stream) => Some(stream.as_raw_fd()),
            crate::lisp::eval::NetworkRuntime::Datagram { socket, .. } => Some(socket.as_raw_fd()),
            crate::lisp::eval::NetworkRuntime::UnixListener(listener) => Some(listener.as_raw_fd()),
            crate::lisp::eval::NetworkRuntime::UnixStream(stream) => Some(stream.as_raw_fd()),
        }
    }

    pub(crate) fn is_pipe_process(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.kind() == ProcessKind::Pipe)
    }

    pub fn is_serial_process(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.kind() == ProcessKind::Serial)
    }

    pub fn set_process_contact_plist(
        &mut self,
        process: ProcessRef,
        contact: Value,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        process.contact = contact;
        Ok(())
    }

    /// fns.c:plist_put on p->childp, in place: the value after the first
    /// KEY (EQ) at a key's place replaced, else (KEY VALUE) put at the
    /// list's end; a contact that is no proper plist is plistp's error.
    pub(crate) fn process_contact_plist_put(
        &mut self,
        process: ProcessRef,
        key: Value,
        value: Value,
    ) -> Result<(), LispError> {
        let Some(plist) = process.state(self).map(|process| process.contact) else {
            return Ok(());
        };
        let mut prev: Option<Value> = None;
        let mut tail = plist;
        while let Some((car, cdr)) = tail.cons_values() {
            if !matches!(cdr.kind(), Kind::Cons(_)) {
                break;
            }
            if crate::lisp::types::eq(key, car) {
                cdr.set_car(value)?;
                return Ok(());
            }
            prev = Some(tail);
            tail = cdr.cons_values().map_or(Value::Nil, |(_, next)| next);
        }
        if !tail.is_nil() {
            return Err(wrong_type_argument("plistp", plist));
        }
        let rest = match prev {
            None => plist,
            Some(prev) => prev
                .cons_values()
                .and_then(|(_, value_cell)| value_cell.cons_values())
                .map_or(Value::Nil, |(_, rest)| rest),
        };
        let newcell = Value::cons(key, Value::cons(value, rest));
        match prev {
            None => {
                if let Some(process) = process.state_mut(self) {
                    process.contact = newcell;
                }
            }
            Some(prev) => {
                if let Some((_, value_cell)) = prev.cons_values() {
                    value_cell.set_cdr(newcell)?;
                }
            }
        }
        Ok(())
    }

    /// pset_buffer alone: Fmake_network_process gives a connection its
    /// buffer, and connect_network_socket's update_process_mark its mark.
    pub(crate) fn set_process_buffer_only(
        &mut self,
        process: ProcessRef,
        buffer_id: Option<u64>,
        buffer: Value,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.buffer_id = buffer_id;
            process.buffer = buffer;
        }
    }

    /// update_process_mark: the mark at the end (ZV) of the process's
    /// buffer, pointing nowhere when that buffer is killed or none.
    pub(crate) fn update_process_mark(&mut self, process: ProcessRef) {
        let Some(process) = process.state(self) else {
            return;
        };
        let (mark, buffer_id) = (process.mark_marker(), process.host.buffer_id);
        let position = buffer_id.and_then(|id| self.get_buffer_by_id(id).map(|b| b.point_max()));
        if let Some(mark) = mark {
            let _ = self.set_marker(mark, position, buffer_id);
        }
    }

    #[cfg(unix)]
    pub fn serial_process_fd(&self, process: ProcessRef) -> Result<std::os::fd::RawFd, LispError> {
        use std::os::fd::AsRawFd;

        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        let Some(serial) = process.host.serial.as_ref() else {
            return Err(LispError::Signal("Not a serial process".into()));
        };
        Ok(serial.port.as_raw_fd())
    }

    /// datagram_address[channel] of the datagram process PROCESS.
    pub(crate) fn process_datagram_address(
        &self,
        process: ProcessRef,
    ) -> Result<Option<super::RawSockaddr>, LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        let Some(NetworkRuntime::Datagram { address, .. }) = process.host.network.as_ref() else {
            return Ok(None);
        };
        Ok(Some(address.clone()))
    }

    /// Fset_process_datagram_address's store: ADDRESS replaces the
    /// datagram address of PROCESS when it has the same length.
    pub(crate) fn set_process_datagram_address(
        &mut self,
        process: ProcessRef,
        address: super::RawSockaddr,
    ) -> Result<bool, LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        let Some(NetworkRuntime::Datagram {
            address: current, ..
        }) = process.host.network.as_mut()
        else {
            return Ok(false);
        };
        #[cfg(unix)]
        if current.length != address.length {
            return Ok(false);
        }
        *current = address;
        Ok(true)
    }

    /// connect_network_socket's settings for PROCESS.
    pub(crate) fn network_setup(&self, process: ProcessRef) -> super::NetworkSetup {
        process
            .state(self)
            .map(|process| process.host.network_setup)
            .unwrap_or_default()
    }

    pub(crate) fn set_network_setup(&mut self, process: ProcessRef, setup: super::NetworkSetup) {
        if let Some(process) = process.state_mut(self) {
            process.host.network_setup = setup;
        }
    }

    /// pset_log: LOG, or nil for none.
    pub(crate) fn set_process_log(&mut self, process: ProcessRef, log: Option<Value>) {
        if let Some(process) = process.state_mut(self) {
            process.log = log.unwrap_or(Value::Nil);
        }
    }

    /// Accept one pending connection on a server listener, if any: the
    /// accepted stream's runtime and, for inet listeners, the peer's
    /// socket address (unix peers are unnamed), or the errno of an accept
    /// that failed, an accepted socket beyond FD_SETSIZE's EMFILE among
    /// them (server_accept_connection closes it).
    pub(crate) fn accept_network_connection(
        &mut self,
        process: ProcessRef,
    ) -> Result<Option<AcceptedConnection>, LispError> {
        let Some(process) = process.state_mut(self) else {
            return Ok(None);
        };
        let accepted = match process.host.network.as_ref() {
            Some(NetworkRuntime::Listener(listener)) => {
                listener.accept().and_then(|(stream, addr)| {
                    let stream = crate::lisp::primitives::socket_within_fd_setsize(stream)?;
                    Ok((NetworkRuntime::Stream(stream), Some(addr)))
                })
            }
            Some(NetworkRuntime::UnixListener(listener)) => {
                listener.accept().and_then(|(stream, _)| {
                    let stream = crate::lisp::primitives::socket_within_fd_setsize(stream)?;
                    Ok((NetworkRuntime::UnixStream(stream), None))
                })
            }
            _ => return Ok(None),
        };
        match accepted {
            Ok((runtime, addr)) => {
                let nonblocking = match &runtime {
                    NetworkRuntime::Stream(stream) => stream.set_nonblocking(true),
                    NetworkRuntime::UnixStream(stream) => stream.set_nonblocking(true),
                    _ => Ok(()),
                };
                nonblocking.map_err(|error| LispError::Signal(error.to_string()))?;
                Ok(Some(AcceptedConnection::Stream(runtime, addr)))
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
            Err(error) => Ok(Some(AcceptedConnection::Failed(
                error.raw_os_error().unwrap_or(libc::EIO),
            ))),
        }
    }

    /// Non-blocking read of a network or serial connection. Returns the bytes
    /// read and whether the peer/device closed the connection.
    /// make_process: p->readmax = clip_to_bounds (1,
    /// read_process_output_max, INT_MAX).
    fn process_readmax(&self) -> usize {
        let max = self
            .forwarded_c_value("read-process-output-max")
            .and_then(|value| value.integer_value())
            .unwrap_or(65_536);
        max.clamp(1, i64::from(i32::MAX)) as usize
    }

    /// read_process_output's read on a connection: one read of at most
    /// p->readmax bytes, and whether it found the end of the stream.  The
    /// connection stays open; close_connection_stream acts on that end.
    pub fn poll_connection_stream(
        &mut self,
        process: ProcessRef,
    ) -> Result<(Vec<u8>, bool), LispError> {
        let Some(process) = process.state_mut(self) else {
            return Ok((Vec::new(), false));
        };
        let readmax = process.readmax;
        // read_process_output: emacs_gnutls_read when p->gnutls_p, else
        // a plain read (a blocking client whose handshake failed).
        if process.host.gnutls.gnutls_p
            && let Some(session) = process.host.gnutls.session.as_mut()
        {
            // wait_reading_process_output reads a channel its select found
            // ready, or one whose session holds records already decrypted
            // (emacs_gnutls_record_check_pending); emacs_gnutls_read on an
            // idle socket would report a GNUTLS_E_AGAIN that GNU never
            // asks for.
            #[cfg(unix)]
            {
                use std::os::fd::AsRawFd;
                let socket = match process.host.network.as_ref() {
                    Some(NetworkRuntime::Stream(stream)) => Some(stream.as_raw_fd()),
                    Some(NetworkRuntime::UnixStream(stream)) => Some(stream.as_raw_fd()),
                    _ => None,
                };
                if !session.has_pending_records() && socket.is_some_and(|fd| !descriptor_ready(fd))
                {
                    return Ok((Vec::new(), false));
                }
            }
            return session.receive(readmax);
        }
        Ok(match process.host.network.as_mut() {
            Some(NetworkRuntime::Stream(stream)) => read_chunk(stream, readmax),
            Some(NetworkRuntime::UnixStream(stream)) => read_chunk(stream, readmax),
            Some(NetworkRuntime::Datagram { socket, address }) => {
                // recvfrom of at most readmax bytes into the datagram
                // address, of its length: a longer datagram is truncated.
                let mut bytes = vec![0; readmax];
                #[cfg(unix)]
                {
                    use std::os::fd::AsRawFd;
                    loop {
                        let mut length = address.length;
                        // SAFETY: BYTES holds READMAX bytes, the address its
                        // LENGTH.
                        let read = unsafe {
                            libc::recvfrom(
                                socket.as_raw_fd(),
                                bytes.as_mut_ptr().cast(),
                                readmax,
                                0,
                                address.as_mut_ptr(),
                                &mut length,
                            )
                        };
                        // An empty datagram is a read of zero bytes, which
                        // ends the connection as any other end does; so
                        // does an error but EAGAIN.
                        if read > 0 {
                            bytes.truncate(read as usize);
                            break (bytes, false);
                        }
                        if read == 0 {
                            break (Vec::new(), true);
                        }
                        match std::io::Error::last_os_error().kind() {
                            std::io::ErrorKind::Interrupted => {}
                            std::io::ErrorKind::WouldBlock => break (Vec::new(), false),
                            _ => break (Vec::new(), true),
                        }
                    }
                }
                #[cfg(not(unix))]
                {
                    let _ = (socket, address);
                    bytes.clear();
                    (bytes, false)
                }
            }
            _ => {
                let Some(serial) = process.host.serial.as_mut() else {
                    return Ok((Vec::new(), false));
                };
                let mut bytes = vec![0; readmax];
                match serial.port.read(&mut bytes) {
                    Ok(0) => (Vec::new(), true),
                    Ok(length) => {
                        bytes.truncate(length);
                        (bytes, false)
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted
                        ) =>
                    {
                        (Vec::new(), false)
                    }
                    Err(_) => (Vec::new(), true),
                }
            }
        })
    }

    /// Whether a read of the process's output pipe (or its stderr pipe)
    /// found the end since last asked: read_process_output's first zero
    /// read, which flushes the decoder's carryover.
    pub(crate) fn take_process_pipe_eof(&mut self, process: ProcessRef) -> (bool, bool) {
        process.state_mut(self).map_or((false, false), |process| {
            (
                std::mem::take(&mut process.host.stdout_eof),
                std::mem::take(&mut process.host.stderr_eof),
            )
        })
    }

    /// Vprocess_alist membership (in_process_alist): until status_notify
    /// removes the process, its channel is still read.
    pub(crate) fn process_in_alist(&self, process: ProcessRef) -> bool {
        process.state(self).is_some_and(Self::in_process_alist)
    }

    /// Put bytes read from the process's channel back, unread, ahead of
    /// anything pending: its output stopped before they were handled.
    pub(crate) fn unread_process_output(&mut self, process: ProcessRef, bytes: &[u8]) {
        if let Some(process) = process.state_mut(self) {
            let mut pending = bytes.to_vec();
            pending.append(&mut process.host.pending_stdout);
            process.host.pending_stdout = pending;
        }
    }

    /// process.c status_message for the process's status.
    fn process_status_message(process: &ProcessState) -> String {
        match process.host.status {
            ProcessStatus::Signal => signal_status_message(
                process
                    .host
                    .exit_signal
                    .or(process.host.exit_code)
                    .unwrap_or(9),
                process.host.core_dumped,
            ),
            ProcessStatus::Stop => {
                #[cfg(unix)]
                let stop = libc::SIGSTOP;
                #[cfg(not(unix))]
                let stop = 19;
                signal_event_message(process.host.exit_signal.unwrap_or(stop))
            }
            ProcessStatus::Exit | ProcessStatus::Closed => {
                let code = process.host.exit_code.unwrap_or(0);
                // NETCONN1_P alone: a serial or pipe process's end is
                // "finished".
                if process.kind() == ProcessKind::Network {
                    if code == 0 {
                        "deleted\n".into()
                    } else {
                        "connection broken by remote peer\n".into()
                    }
                } else if code == 0 {
                    "finished\n".into()
                } else {
                    format!("exited abnormally with code {code}\n")
                }
            }
            // "failed with code %s\n" of the status's data, made when the
            // data was given.
            ProcessStatus::Failed => match &process.host.failed_message {
                Some(message) => message.clone(),
                None => format!("failed with code {}\n", process.host.exit_code.unwrap_or(0)),
            },
            ProcessStatus::Run | ProcessStatus::Open => "run".into(),
            // Fcopy_sequence (Fsymbol_name (symbol)) of (connect . ADDRINFOS).
            ProcessStatus::Connect(_) => "connect".into(),
            ProcessStatus::Listen => "listen".into(),
        }
    }

    /// send_process's and Fprocess_send_eof's check that the process
    /// runs: "Process NAME not running: STATUS-MESSAGE".
    pub(crate) fn process_send_check(&self, process: ProcessRef) -> Result<(), LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        // `! EQ (p->status, Qrun)': a connection still connecting (a
        // datagram client a name lookup made, a TLS negotiation that
        // kept its status) is not running.
        if matches!(
            process.host.status,
            ProcessStatus::Run | ProcessStatus::Open
        ) {
            return Ok(());
        }
        // error ("Process %s not running: %s", SDATA (p->name), SDATA
        // (status_message (p))).
        Err(crate::lisp::primitives::values::doprnt_error_sdata(
            None,
            "Process {} not running: {}",
            &[
                process.name,
                Value::string(&Self::process_status_message(process)),
            ],
        ))
    }

    pub(crate) fn take_process_encoder(
        &mut self,
        process: ProcessRef,
    ) -> crate::lisp::primitives::coding::EncoderSpec {
        process
            .state_mut(self)
            .map(|process| std::mem::take(&mut process.host.encoder))
            .unwrap_or_default()
    }

    pub(crate) fn restore_process_encoder(
        &mut self,
        process: ProcessRef,
        encoder: crate::lisp::primitives::coding::EncoderSpec,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.encoder = encoder;
        }
    }

    /// pset_encode_coding_system alone.
    pub(crate) fn set_process_encoding(&mut self, process: ProcessRef, encoding: Value) {
        if let Some(process) = process.state_mut(self) {
            process.encoding = encoding;
        }
    }

    /// setup_process_coding_systems: the coding structs set up afresh
    /// with the process's codings (spec state and CODING_MODE_LAST_BLOCK
    /// gone); the decoding carryover in p->decoding_buf stays.
    pub(crate) fn reset_process_coding_structs(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            process.host.decoder.reset_keeping_carryover();
            process.host.encoder = Default::default();
        }
    }

    /// p->readmax.
    pub(crate) fn process_read_max(&self, process: ProcessRef) -> usize {
        process
            .state(self)
            .map_or(65_536, |process| process.readmax)
    }

    /// Take the process's decoder state (proc_decode_coding_system[] and
    /// its carryover) for one block's decoding.
    pub(crate) fn take_process_decoder(
        &mut self,
        process: ProcessRef,
    ) -> crate::lisp::primitives::coding::BlockDecoder {
        process
            .state_mut(self)
            .map(|process| std::mem::take(&mut process.host.decoder))
            .unwrap_or_default()
    }

    pub(crate) fn restore_process_decoder(
        &mut self,
        process: ProcessRef,
        decoder: crate::lisp::primitives::coding::BlockDecoder,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.decoder = decoder;
        }
    }

    /// read_process_output at the first end of stream: set
    /// CODING_MODE_LAST_BLOCK unless it is already set, and say whether it
    /// was (the read is then the end) and how many bytes are carried over
    /// for the flush.
    pub(crate) fn mark_process_last_block(&mut self, process: ProcessRef) -> (bool, usize) {
        let Some(process) = process.state_mut(self) else {
            return (true, 0);
        };
        let was = process.host.decoder.last_block;
        process.host.decoder.last_block = true;
        (was, process.host.decoder.carryover.len())
    }

    /// handle_child_signal for one process: the change of its child's
    /// status that a SIGCHLD made waitpid report, recorded as
    /// p->raw_status (update_status makes it the status) with a new tick,
    /// and an end taking the child's output out of the select mask
    /// (p->alive = 0, delete_read_fd).  A process off Vprocess_alist,
    /// which the handler does not walk, has its child reaped and nothing
    /// recorded.
    pub(super) fn refresh_process_state(process: &mut ProcessState) -> Result<(), LispError> {
        let Some(runtime) = process.host.runtime.as_mut() else {
            return Ok(());
        };
        if runtime.child_ended {
            return Ok(());
        }
        let Some(event) = poll_child_status(&mut runtime.child)
            .map_err(|error| LispError::Signal(error.to_string()))?
        else {
            return Ok(());
        };
        if matches!(event, ChildStatusEvent::Exited(_)) {
            runtime.child_ended = true;
        }
        if process.host.in_alist {
            process.host.pending_status = Some(event);
            process.tick = crate::lisp::eval::next_process_tick();
        }
        Ok(())
    }

    /// Fget_buffer_process: the newest process on Vprocess_alist whose
    /// buffer it is, its status left as it is.
    pub fn process_value_for_buffer(&mut self, buffer_id: u64) -> Option<Value> {
        let process = self
            .alist_processes()
            .find(|process| process.get(self).host.buffer_id == Some(buffer_id))?;
        Some(process.value())
    }

    /// update_status of PROCESS: its pending change made its status.
    pub(crate) fn update_process_status(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            update_status(process);
        }
    }

    pub(crate) fn refresh_process_id(&mut self, process: ProcessRef) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        Self::refresh_process_state(process)
    }

    /// Fset_process_buffer: BUFFER (nil or a buffer object) is the
    /// process's buffer; BUFFER_ID its id while it is live.
    pub fn set_process_buffer_id(
        &mut self,
        process: ProcessRef,
        buffer_id: Option<u64>,
        buffer: Value,
    ) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        process.host.buffer_id = buffer_id;
        process.buffer = buffer;
        let mark = process.mark_marker();
        let position = buffer_id.and_then(|id| self.get_buffer_by_id(id).map(|b| b.point_max()));
        if let Some(mark) = mark {
            let _ = self.set_marker(mark, position, buffer_id);
        }
        true
    }

    /// The process's buffer object, live or killed, or nil.
    pub(crate) fn process_buffer_value(&self, process: ProcessRef) -> Value {
        process
            .state(self)
            .map_or(Value::Nil, |process| process.buffer)
    }

    pub fn process_buffer_id(&self, process: ProcessRef) -> Option<u64> {
        process
            .state(self)
            .and_then(|process| process.host.buffer_id)
    }

    /// p->mark.
    pub(crate) fn process_mark_value(&self, process: ProcessRef) -> Value {
        process.get(self).mark
    }

    pub fn process_mark_id(&self, process: ProcessRef) -> Option<crate::lisp::types::MarkerRef> {
        process.state(self).and_then(ProcessState::mark_marker)
    }

    /// The process's status for Fprocess_status, after update_status.
    pub fn process_status_value(&mut self, process: ProcessRef) -> Option<Value> {
        let _ = self.refresh_process_id(process);
        self.update_process_status(process);
        process.state(self).map(|process| {
            if process.process_type.is_nil() {
                // A process a dump nilled (dump_nilled_pseudovec): its
                // status word nil, which Fprocess_status answers.
                Value::Nil
            } else if process.host.traffic_stopped {
                Value::symbol("stop")
            } else if process.kind() == ProcessKind::Pipe {
                Value::symbol(match process.host.status {
                    ProcessStatus::Run => "open",
                    ProcessStatus::Exit => "closed",
                    _ => process.host.status.symbol(),
                })
            } else {
                Value::Symbol(process.host.status.symbol().into())
            }
        })
    }

    pub fn process_exit_status_value(&mut self, process: ProcessRef) -> Option<Value> {
        let _ = self.refresh_process_id(process);
        self.update_process_status(process);
        process.state(self).map(|process| {
            // XCAR (XCDR (status)) of a (failed DATA) status.
            if matches!(process.host.status, ProcessStatus::Failed) && !process.status_data.is_nil()
            {
                return process.status_data;
            }
            // Of (connect . ADDRINFOS), the next (PROTOCOL . ADDRESS).  A
            // bare (connect), a name lookup's or the last address's, is
            // XCAR of nil there, which GNU 30.2 does not survive; 0 here.
            #[cfg(unix)]
            if let ProcessStatus::Connect(addrinfos) = &process.host.status
                && let Some(addrinfo) = addrinfos.first()
            {
                return crate::lisp::primitives::addrinfo_to_lisp(addrinfo);
            }
            Value::Integer(process.host.exit_code.unwrap_or(0) as i64)
        })
    }

    /// wait_reading_process_output's test of a non-blocking connect: None
    /// while its socket is not yet writable, else the socket's SO_ERROR,
    /// zero once connected.  A stream that is no TCP socket connected
    /// when it was made.
    #[cfg(unix)]
    pub(crate) fn network_connect_error(&self, process: ProcessRef) -> Option<i32> {
        use std::os::fd::AsRawFd;
        let process = process.state(self)?;
        let Some(NetworkRuntime::Stream(stream)) = process.host.network.as_ref() else {
            return Some(0);
        };
        let fd = stream.as_raw_fd();
        let mut poll = libc::pollfd {
            fd,
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: one live descriptor, and no wait.
        if unsafe { libc::poll(&mut poll, 1, 0) } <= 0 {
            return None;
        }
        let mut error: libc::c_int = 0;
        let mut length = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: ERROR is an int of LENGTH bytes.
        let failed = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_ERROR,
                (&raw mut error).cast(),
                &mut length,
            )
        } != 0;
        if failed {
            error = std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO);
        }
        Some(error)
    }

    #[cfg(not(unix))]
    pub(crate) fn network_connect_error(&self, _process: ProcessRef) -> Option<i32> {
        Some(0)
    }

    /// connecting_status: a non-blocking connect is still under way.
    pub(crate) fn network_process_connecting(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| matches!(process.host.status, ProcessStatus::Connect(_)))
    }

    /// The addresses a failed non-blocking connect goes on to, taken from
    /// its status.
    pub(crate) fn take_network_connect_addresses(
        &mut self,
        process: ProcessRef,
    ) -> Vec<super::NetworkAddrinfo> {
        match process
            .state_mut(self)
            .map(|process| &mut process.host.status)
        {
            Some(ProcessStatus::Connect(addresses)) => std::mem::take(addresses),
            _ => Vec::new(),
        }
    }

    /// connect_network_socket's channel for PROCESS: the socket it made,
    /// and the status it leaves, `listen' for a stream server, (connect .
    /// ADDRINFOS) for a non-blocking client, else as it was (`run', which
    /// a connection reads as `open').
    pub(crate) fn install_network_socket(
        &mut self,
        process: ProcessRef,
        network: NetworkRuntime,
        status: Option<Vec<super::NetworkAddrinfo>>,
    ) {
        if let Some(process) = process.state_mut(self) {
            let listener = matches!(
                network,
                NetworkRuntime::Listener(_) | NetworkRuntime::UnixListener(_)
            );
            process.host.network = Some(network);
            process.host.non_blocking_connect_fd = false;
            if listener {
                process.host.status = ProcessStatus::Listen;
            } else if let Some(addresses) = status {
                // pset_status (p, Fcons (Qconnect, addrinfos)) and
                // add_non_blocking_write_fd.
                process.host.status = ProcessStatus::Connect(addresses);
                process.host.non_blocking_connect_fd = true;
            }
        }
    }

    /// deactivate_process of a connection: emacs_gnutls_deinit, and its
    /// socket closed.
    pub(crate) fn close_network_socket(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            gnutls_deinit(&mut process.host.gnutls);
            process.host.network = None;
            process.host.null_output = None;
            process.host.non_blocking_connect_fd = false;
        }
    }

    /// delete_write_fd of a connection whose connect wait_reading_process_
    /// output saw end: NON_BLOCKING_CONNECT_FD cleared.
    pub(crate) fn clear_non_blocking_connect_fd(&mut self, process: ProcessRef) {
        if let Some(process) = process.state_mut(self) {
            process.host.non_blocking_connect_fd = false;
        }
    }

    /// NON_BLOCKING_CONNECT_FD of PROCESS's live socket.
    pub(crate) fn non_blocking_connect_fd(&self, process: ProcessRef) -> bool {
        process.state(self).is_some_and(|process| {
            process.host.non_blocking_connect_fd && process.host.network.is_some()
        })
    }

    /// pset_status (p, list2 (Qfailed, DATA)), without a tick of its own:
    /// no sentinel hears it.  DEACTIVATE closes the channel first, as
    /// deactivate_process does.
    pub(crate) fn set_network_process_failed(
        &mut self,
        process: ProcessRef,
        data: Value,
        deactivate: bool,
        message: Option<String>,
    ) {
        if let Some(process) = process.state_mut(self) {
            if deactivate {
                gnutls_deinit(&mut process.host.gnutls);
                process.host.network = None;
                process.host.serial = None;
                process.host.null_output = None;
                process.host.non_blocking_connect_fd = false;
            }
            process.host.failed_message = message;
            process.host.status = ProcessStatus::Failed;
            process.host.exit_code = match data.kind() {
                crate::lisp::types::Kind::Integer(errno) => i32::try_from(errno).ok(),
                _ => None,
            };
            process.status_data = data;
        }
    }

    /// p->dns_request for PROCESS, and its (connect) status.
    pub(crate) fn set_network_dns_request(
        &mut self,
        process: ProcessRef,
        request: super::DnsRequest,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.host.dns_request = Some(request);
            process.host.status = ProcessStatus::Connect(Vec::new());
        }
    }

    /// Whether PROCESS has a p->dns_request.
    pub(crate) fn process_has_dns_request(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.host.dns_request.is_some())
    }

    /// FOR_EACH_PROCESS of wait_reading_process_output's asynchronous
    /// checks, in Vprocess_alist's order: the processes with a pending
    /// p->dns_request or a TLS handshake tried and not done.
    /// The checks connect and run sentinels: the processes are held
    /// rooted, as status_notify_order's.
    pub(crate) fn process_ids_for_async_checks(&self) -> crate::lisp::RootedVec<ProcessRef> {
        crate::lisp::RootedVec::from_iterator(self.alist_processes().filter(|process| {
            let process = process.get(self);
            process.host.dns_request.is_some()
                || process.host.gnutls.initstage == super::GNUTLS_STAGE_HANDSHAKE_TRIED
        }))
    }

    /// check_for_dns: None while the lookup is in progress (EAI_INPROGRESS),
    /// else the request, freed, with getaddrinfo's answer.
    pub(crate) fn take_finished_dns_request(
        &mut self,
        process: ProcessRef,
    ) -> Option<(Vec<u8>, super::DnsAnswer)> {
        let process = process.state_mut(self)?;
        let answer = process
            .host
            .dns_request
            .as_ref()?
            .slot
            .lock()
            .ok()?
            .take()?;
        let request = process.host.dns_request.take()?;
        Some((request.host, answer))
    }

    /// A non-blocking connect that failed with ERRNO: deactivate_process
    /// closes its socket, and the status is (failed ERRNO).
    /// wait_reading_process_output's failed connect with no address left:
    /// a new tick, (failed ERRNO), and deactivate_process; status_notify
    /// runs the sentinel.
    pub(crate) fn fail_network_connect(&mut self, process: ProcessRef, errno: i32) {
        self.set_network_process_failed(process, Value::Integer(i64::from(errno)), true, None);
        if let Some(process) = process.state_mut(self) {
            process.tick = crate::lisp::eval::next_process_tick();
            if process.host.read_output_delay > 0 {
                crate::lisp::primitives::process_output_delay_given_up();
                process.host.read_output_delay = 0;
                process.read_output_skip = false;
            }
        }
    }

    pub(crate) fn mark_network_process_open(&mut self, process: ProcessRef) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        process.host.status = ProcessStatus::Open;
        true
    }

    pub fn process_is_live(&self, process: ProcessRef) -> bool {
        // GNU `process-live-p' observes the status last delivered by the
        // process event loop; it does not reap a fast child itself.  Eager
        // refresh here can make Eshell skip deferral before the sentinel has
        // closed handles and resumed the command.
        process
            .state(self)
            .is_some_and(|process| process.host.status.is_live())
    }

    /// p->filter, None for `internal-default-process-filter', which the
    /// event pump runs without calling it.
    pub fn process_filter(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).and_then(ProcessState::filter)
    }

    /// p->filter itself, as Fprocess_filter answers it.
    pub fn process_filter_value(&self, process: ProcessRef) -> Option<Value> {
        process.state(self).map(|process| process.filter)
    }

    pub fn process_output_paused(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| process.host.traffic_stopped || process.filter == Value::T)
    }

    pub fn set_process_filter(
        &mut self,
        process: ProcessRef,
        filter: Option<Value>,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        // pset_filter (p, !NILP (filter) ? filter : Qinternal_default_process_filter).
        process.filter = filter.unwrap_or_else(|| Value::symbol("internal-default-process-filter"));
        Ok(())
    }

    pub fn process_coding_system(&self, process: ProcessRef) -> Result<Value, LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        Ok(Value::cons(process.decoding, process.encoding))
    }

    pub fn set_process_coding_system(
        &mut self,
        process: ProcessRef,
        decoding: Value,
        encoding: Value,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        process.decoding = decoding;
        process.encoding = encoding;
        Ok(())
    }

    pub fn set_process_query_on_exit_flag(
        &mut self,
        process: ProcessRef,
        flag: bool,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        process.kill_without_query = !flag;
        Ok(())
    }

    pub fn process_query_on_exit_flag(&self, process: ProcessRef) -> Result<bool, LispError> {
        process
            .state(self)
            .map(|process| !process.kill_without_query)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))
    }

    pub fn set_process_inherit_coding_system_flag(
        &mut self,
        process: ProcessRef,
        flag: bool,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        process.inherit_coding_system_flag = flag;
        Ok(())
    }

    pub fn process_inherit_coding_system_flag(
        &self,
        process: ProcessRef,
    ) -> Result<bool, LispError> {
        process
            .state(self)
            .map(|process| process.inherit_coding_system_flag)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))
    }

    /// Fprocess_type: p->type, `real', `network', `serial' or `pipe' (nil
    /// for a process a dump nilled).
    pub fn process_type(&self, process: ProcessRef) -> Value {
        process.get(self).process_type
    }

    pub fn set_process_window_size(
        &mut self,
        process: ProcessRef,
        height: u16,
        width: u16,
    ) -> Result<bool, LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        // process.c:Fset_process_window_size: nil for NETCONN_P, else
        // set_window_size of p->infd, the descriptor the process is read
        // from: a child's pty master or its stdout pipe, a childless
        // pty's master, a serial port, a pipe process's pipe; nil once it
        // is closed (infd < 0) or when the ioctl fails, as it does for a
        // pipe.
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;

            let infd = match process.kind() {
                ProcessKind::Network => None,
                ProcessKind::Serial => process
                    .host
                    .serial
                    .as_ref()
                    .map(|serial| serial.port.as_raw_fd()),
                ProcessKind::Real if process.host.childless_pid.is_none() => {
                    process.host.runtime.as_ref().and_then(|runtime| {
                        runtime
                            .pty_output
                            .as_ref()
                            .map(AsRawFd::as_raw_fd)
                            .or_else(|| runtime.child.stdout.as_ref().map(AsRawFd::as_raw_fd))
                    })
                }
                // A childless pty's master, which stays open, unread,
                // once it has read EIO (delete_read_fd).
                ProcessKind::Real => process
                    .host
                    .pipe_input
                    .as_ref()
                    .map(|(_, master)| master.as_raw_fd()),
                ProcessKind::Pipe => process
                    .host
                    .module_pipe
                    .as_ref()
                    .map(|(reader, _)| reader.as_raw_fd()),
            };
            let Some(infd) = infd else {
                return Ok(false);
            };
            let size = libc::winsize {
                ws_row: height,
                ws_col: width,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            // SAFETY: INFD is owned by the process record borrowed above,
            // which stays live through this call, and TIOCSWINSZ only reads
            // the supplied initialized structure.
            Ok(unsafe { libc::ioctl(infd, libc::TIOCSWINSZ, &size) } == 0)
        }
        #[cfg(not(unix))]
        {
            let _ = (process, height, width);
            Ok(false)
        }
    }

    pub fn process_running_child_value(&self, process: ProcessRef) -> Result<Value, LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        if process.kind() != ProcessKind::Real {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not a subprocess",
                &[process.name],
            ));
        }
        if process.host.runtime.is_none()
            && process.host.childless_pid.is_some()
            && let Some((_, master)) = process.host.pipe_input.as_ref()
        {
            // create_pty's process: emacs_get_tty_pgrp of its pty, which
            // no child's session has (its pid, -2, is never the group).
            #[cfg(unix)]
            {
                use std::os::fd::AsRawFd;
                let mut foreground_group: libc::pid_t = -1;
                // SAFETY: master is a live pty descriptor and the ioctl
                // writes one pid_t into initialized caller-owned storage.
                if unsafe {
                    libc::ioctl(
                        master.as_raw_fd(),
                        libc::TIOCGPGRP,
                        &mut foreground_group as *mut libc::pid_t,
                    )
                } == 0
                    && foreground_group != -1
                {
                    return Ok(Value::Integer(i64::from(foreground_group)));
                }
            }
            return Ok(Value::T);
        }
        let Some(runtime) = process.host.runtime.as_ref() else {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not active",
                &[process.name],
            ));
        };
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;

            let input_fd = runtime
                .pty_input
                .as_ref()
                .map(AsRawFd::as_raw_fd)
                .or_else(|| runtime.child.stdin.as_ref().map(AsRawFd::as_raw_fd));
            let Some(input_fd) = input_fd else {
                return Err(LispError::Signal(format!(
                    "Process {} is not active",
                    process.name
                )));
            };
            let mut foreground_group: libc::pid_t = -1;
            // SAFETY: input_fd is a live process input descriptor and the
            // ioctl writes one pid_t into initialized caller-owned storage.
            if unsafe {
                libc::ioctl(
                    input_fd,
                    libc::TIOCGPGRP,
                    &mut foreground_group as *mut libc::pid_t,
                )
            } == 0
            {
                if process
                    .host
                    .os_pid
                    .is_some_and(|pid| pid == foreground_group as u32)
                {
                    return Ok(Value::Nil);
                }
                if foreground_group >= 0 {
                    return Ok(Value::Integer(i64::from(foreground_group)));
                }
            }
            Ok(Value::T)
        }
        #[cfg(not(unix))]
        {
            let _ = runtime;
            Ok(Value::T)
        }
    }

    pub fn set_process_traffic_stopped(
        &mut self,
        process: ProcessRef,
        stopped: bool,
    ) -> Result<bool, LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        if process.kind() == ProcessKind::Real {
            return Ok(false);
        }
        process.host.traffic_stopped = stopped;
        Ok(true)
    }

    /// process_send_signal's checks: a `real' process ("Process %s is not
    /// a subprocess") whose channel is open ("Process %s is not active").
    pub(crate) fn process_signal_check(&self, process: ProcessRef) -> Result<(), LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        if process.kind() != ProcessKind::Real {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not a subprocess",
                &[process.name],
            ));
        }
        if !infd_open(process) {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not active",
                &[process.name],
            ));
        }
        Ok(())
    }

    /// p->pty_in: the process's input is a pty.
    pub(crate) fn process_pty_in(&self, process: ProcessRef) -> bool {
        process.state(self).is_some_and(|process| process.pty_in)
    }

    /// SIGNALS_VIA_CHARACTERS: tcgetattr of the pty and the character that
    /// raises SIGNAL in its foreground group (VINTR, VQUIT, VSUSP), unless
    /// it is disabled or the pty's modes cannot be read.
    #[cfg(unix)]
    pub(crate) fn pty_signal_character(&self, process: ProcessRef, signal: i32) -> Option<u8> {
        use std::os::fd::AsRawFd;
        let process = process.state(self)?;
        let fd = match process.host.runtime.as_ref() {
            Some(runtime) => runtime
                .pty_output
                .as_ref()
                .or(runtime.pty_input.as_ref())?
                .as_raw_fd(),
            None => process.host.pipe_input.as_ref()?.1.as_raw_fd(),
        };
        let index = match signal {
            libc::SIGINT => libc::VINTR,
            libc::SIGQUIT => libc::VQUIT,
            libc::SIGTSTP => libc::VSUSP,
            _ => return None,
        };
        let mut attributes = std::mem::MaybeUninit::<libc::termios>::uninit();
        // SAFETY: fd is a live pty descriptor and tcgetattr initializes the
        // termios value on success.
        if unsafe { libc::tcgetattr(fd, attributes.as_mut_ptr()) } != 0 {
            return None;
        }
        // SAFETY: the successful tcgetattr initialized `attributes'.
        let character = unsafe { attributes.assume_init() }.c_cc[index];
        // CDISABLE, _POSIX_VDISABLE.
        (character != 0).then_some(character)
    }

    /// process_send_signal past its checks: what SIGNAL goes to for
    /// PROCESS (a `real' process, active), and None when CURRENT_GROUP is
    /// `lambda' and the shell owns its terminal, which sends nothing.
    #[cfg(unix)]
    pub(crate) fn process_signal_target(
        &self,
        process: ProcessRef,
        current_group: &Value,
    ) -> Result<Option<SignalTarget>, LispError> {
        use std::os::fd::AsRawFd;

        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        if process.kind() != ProcessKind::Real {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not a subprocess",
                &[process.name],
            ));
        }
        if process.host.runtime.is_none()
            && process.host.childless_pid.is_some()
            && process.host.pipe_input.is_some()
        {
            // create_pty's process: active (its pty is open), never alive.
            return Ok(Some(SignalTarget::Childless));
        }
        let Some(runtime) = process.host.runtime.as_ref().filter(|_| infd_open(process)) else {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not active",
                &[process.name],
            ));
        };
        let pid = process.host.os_pid.ok_or_else(|| {
            crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Process {} is not active",
                &[process.name],
            )
        })? as libc::pid_t;
        let mut group = pid;
        if current_group.is_truthy()
            && let Some(input) = runtime.pty_input.as_ref()
        {
            let mut foreground_group: libc::pid_t = -1;
            // SAFETY: input is a live PTY descriptor and ioctl writes one
            // pid_t into initialized caller-owned storage.
            if unsafe {
                libc::ioctl(
                    input.as_raw_fd(),
                    libc::TIOCGPGRP,
                    &mut foreground_group as *mut libc::pid_t,
                )
            } == 0
                && foreground_group >= 0
            {
                group = foreground_group;
            }
            if current_group.is_key(cached_symbol!("lambda")) && group == pid {
                return Ok(None);
            }
        }
        Ok(Some(SignalTarget::Group(group)))
    }

    /// process_send_signal's SIGCONT: p->raw_status_new = 0, the status
    /// `run' and a new tick (the kernel's WCONTINUED is another).
    #[cfg(unix)]
    pub(crate) fn record_process_continue(&mut self, process: ProcessRef) {
        let _ = self.refresh_process_id(process);
        if let Some(process) = process.state_mut(self) {
            process.host.pending_status = None;
            record_child_continue(process);
            process.tick = crate::lisp::eval::next_process_tick();
        }
    }

    /// process_send_signal's `if (p->alive) kill (- gid, signo)': nothing
    /// for a childless pty's process, which is never alive.
    #[cfg(unix)]
    pub(crate) fn send_process_signal(
        &self,
        process: ProcessRef,
        target: &SignalTarget,
        signal: i32,
    ) {
        let SignalTarget::Group(group) = *target else {
            return;
        };
        if let Some(runtime) = process
            .state(self)
            .and_then(|process| process.host.runtime.as_ref())
        {
            runtime.child.signal_while_alive(-group, signal);
        }
    }

    /// process_send_signal with NOMSG true: SIGNAL to PROCESS's process
    /// group, a SIGCONT's `run' recorded first; false when CURRENT_GROUP is
    /// `lambda' and the shell owns the terminal.
    #[cfg(unix)]
    pub fn signal_process_group(
        &mut self,
        process: ProcessRef,
        signal: i32,
        current_group: &Value,
    ) -> Result<bool, LispError> {
        let Some(target) = self.process_signal_target(process, current_group)? else {
            return Ok(false);
        };
        if signal == libc::SIGCONT {
            self.record_process_continue(process);
        }
        self.send_process_signal(process, &target, signal);
        Ok(true)
    }

    /// process.c:Fdelete_process up to its status_notify: p->raw_status_new
    /// cleared; a connection's status (exit 0) and a new tick; for a
    /// process with a child, the child killed while it is alive
    /// (record_kill_process), and while its channel is open (p->infd >= 0,
    /// which for a child whose end is not yet reported stays so until
    /// status_notify deactivates it) its status (signal 9) unless it
    /// already ended, and a new tick.  True when the caller is to run
    /// status_notify (P, NULL); remove_process follows either way.
    pub fn delete_process(&mut self, process: ProcessRef) -> Result<bool, LispError> {
        // What handle_child_signal has recorded of the child by now.
        self.refresh_process_id(process)?;
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        let kind = process.kind();
        // GNU clears the connection flow-control marker while closing the
        // descriptor, so a stopped connection reports `closed' afterwards.
        process.host.traffic_stopped = false;
        // p->raw_status_new = 0: a change handle_child_signal recorded and
        // update_status has not made the status is dropped.
        process.host.pending_status = None;
        // p->infd >= 0: a channel still open.
        let has_channel = infd_open(process);
        if let Some(runtime) = process.host.runtime.take() {
            terminate_child_without_blocking(runtime);
        }
        // A connection's channels stay open until deactivate_process closes
        // them, when status_notify's walk reaches the process or
        // remove_process follows: close(2) alone, so a peer whose data
        // was not read sees a reset, as GNU's does; a unix listener's
        // socket file stays behind.
        if matches!(
            kind,
            ProcessKind::Network | ProcessKind::Serial | ProcessKind::Pipe
        ) {
            process.host.status = ProcessStatus::Closed;
            process.host.exit_code = Some(0);
            process.host.exit_signal = None;
        } else if !has_channel {
            // p->infd < 0 (a childless pty without one, a process whose
            // end status_notify reported): no status change.
            return Ok(false);
        } else if !matches!(
            process.host.status,
            ProcessStatus::Exit | ProcessStatus::Signal
        ) {
            process.host.status = ProcessStatus::Signal;
            process.host.core_dumped = false;
            #[cfg(unix)]
            {
                process.host.exit_code = Some(libc::SIGKILL);
                process.host.exit_signal = Some(libc::SIGKILL);
            }
            #[cfg(not(unix))]
            {
                process.host.exit_code = None;
                process.host.exit_signal = None;
            }
        }
        process.tick = crate::lisp::eval::next_process_tick();
        Ok(true)
    }

    /// send_process's checks before its loop: the process must be running
    /// (process_send_check); a channel whose output went to the null
    /// device after Fprocess_send_eof takes the bytes and drops them.  True
    /// when the caller is to write them with process_write_some.
    pub fn process_send_begin(&mut self, process: ProcessRef) -> Result<bool, LispError> {
        self.refresh_process_id(process)?;
        // `if (p->raw_status_new) update_status (p)'.
        self.update_process_status(process);
        let process_value = process.value();
        process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        self.process_send_check(process)?;
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        Ok(!process.host.output_to_null)
    }

    /// One emacs_write_sig of send_process's loop on p->outfd: the bytes
    /// written, or None when the channel would block (the caller waits,
    /// accepting output, and tries again).  p->outfd < 0 is "Output file
    /// descriptor of %s is closed"; the stale descriptor create_process
    /// left a `:stderr' pipe process is EBADF; EPIPE makes the status
    /// (exit 256) and closes the process; any other error is
    /// report_file_error ("Writing to process", PROC).
    pub(crate) fn process_write_some(
        &mut self,
        process: ProcessRef,
        input: &[u8],
    ) -> Result<Option<usize>, LispError> {
        let process_value = process.value();
        let p = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        let name = p.name;
        let written = if let Some(network) = p.host.network.as_mut() {
            match network_write(network, &mut p.host.gnutls, input) {
                NetworkWrite::Done(result) => result,
                // report_file_error ("Sending datagram", proc).
                NetworkWrite::DatagramTooLarge(error) => {
                    return Err(crate::lisp::primitives::report_file_errno(
                        self,
                        "Sending datagram",
                        process_value,
                        &error,
                    ));
                }
            }
        } else if let Some(serial) = p.host.serial.as_mut() {
            // emacs_write_sig on the serial port's descriptor.
            #[cfg(unix)]
            {
                use std::os::fd::AsRawFd;
                fd_write_sig(serial.port.as_raw_fd(), input)
            }
            #[cfg(not(unix))]
            {
                let _ = serial;
                Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
            }
        } else if let Some(runtime) = p.host.runtime.as_mut() {
            let mut pty_writer = runtime.pty_input.as_deref();
            let stdin: &mut dyn Write = if let Some(pty) = pty_writer.as_mut() {
                pty
            } else if let Some(stdin) = runtime.child.stdin.as_mut() {
                stdin
            } else {
                return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                    None,
                    "Output file descriptor of {} is closed",
                    &[name],
                ));
            };
            stdin.write(input)
        } else if let Some((_, writer)) = p.host.pipe_input.as_ref() {
            // A pipe process's WRITE_TO_SUBPROCESS, which nothing reads, or
            // a childless pty's master.
            (&**writer).write(input)
        } else if p.host.outfd_stale {
            Err(std::io::Error::from_raw_os_error(libc::EBADF))
        } else {
            return Err(crate::lisp::primitives::values::doprnt_error_sdata(
                None,
                "Output file descriptor of {} is closed",
                &[name],
            ));
        };
        match written {
            Ok(0) if !input.is_empty() => Ok(None),
            Ok(written) => {
                if std::env::var_os("EMAXX_DEBUG_PROCESS_IO").is_some() {
                    crate::errprintln!(
                        "PROC-IO send#{:x} wrote {written} of {}: {:?}",
                        process.identity(),
                        input.len(),
                        String::from_utf8_lossy(&input[..written.min(120)])
                    );
                }
                Ok(Some(written))
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => Ok(Some(0)),
            Err(error) if error.raw_os_error() == Some(libc::EPIPE) => {
                let process = process
                    .state_mut(self)
                    .ok_or_else(|| wrong_type_argument("processp", process_value))?;
                // p->raw_status_new = 0, (exit 256) and a new tick, then
                // deactivate_process: every channel closed, the unread
                // output with them.
                process.host.pending_status = None;
                process.host.status = ProcessStatus::Exit;
                process.host.exit_code = Some(256);
                process.host.exit_signal = None;
                process.tick = crate::lisp::eval::next_process_tick();
                gnutls_deinit(&mut process.host.gnutls);
                process.host.non_blocking_connect_fd = false;
                Self::deactivate_process_channels(process);
                Err(crate::lisp::primitives::values::doprnt_error_sdata(
                    None,
                    "process {} no longer connected to pipe; closed it",
                    &[name],
                ))
            }
            Err(error) => Err(crate::lisp::primitives::report_file_errno(
                self,
                "Writing to process",
                process_value,
                &error,
            )),
        }
    }

    /// write_queue_push: BYTES at the back of the process's write queue,
    /// or at its front for the rest of a batch a full channel left.
    pub(crate) fn write_queue_push(&mut self, process: ProcessRef, bytes: Vec<u8>, front: bool) {
        if let Some(process) = process.state_mut(self) {
            if front {
                process.host.write_queue.push_front(bytes);
            } else {
                process.host.write_queue.push_back(bytes);
            }
        }
    }

    /// write_queue_pop: the front of the process's write queue.
    pub(crate) fn write_queue_pop(&mut self, process: ProcessRef) -> Option<Vec<u8>> {
        process.state_mut(self)?.host.write_queue.pop_front()
    }

    /// Whether the process's write queue holds anything.
    pub(crate) fn write_queue_pending(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| !process.host.write_queue.is_empty())
    }

    /// The bytes written down a child's input flushed.
    pub(crate) fn process_send_flush(&mut self, process: ProcessRef) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        if let Some(runtime) = process.host.runtime.as_mut() {
            let mut pty_writer = runtime.pty_input.as_deref();
            let stdin: Option<&mut dyn Write> = if let Some(pty) = pty_writer.as_mut() {
                Some(pty)
            } else if let Some(stdin) = runtime.child.stdin.as_mut() {
                Some(stdin)
            } else {
                None
            };
            if let Some(stdin) = stdin
                && let Err(error) = stdin.flush()
                && !matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                )
            {
                return Err(LispError::Signal(error.to_string()));
            }
        }
        Ok(())
    }

    /// process.c Fprocess_tty_name: the pty device name, nil for pipes.
    /// STREAM selects which half must be a pty (stdin/stdout); nil accepts
    /// either.
    pub(crate) fn process_tty_name(
        &self,
        process: ProcessRef,
        stream: Option<&Value>,
    ) -> Option<Value> {
        // Fprocess_tty_name: p->tty_name, for stdin when p->pty_in, for
        // stdout when p->pty_out, and for stderr when it is stdout's (no
        // p->stderrproc), whether or not the child still runs.
        let process = process.state(self)?;
        if process.tty_name.is_nil() {
            return None;
        }
        let stream = stream.copied().unwrap_or(Value::Nil);
        let stream_matches = if stream.is_key(cached_symbol!("stdin")) {
            process.pty_in
        } else if stream.is_key(cached_symbol!("stdout")) {
            process.pty_out
        } else if stream.is_key(cached_symbol!("stderr")) {
            process.pty_out && process.stderrproc.is_nil()
        } else {
            true
        };
        stream_matches.then_some(process.tty_name)
    }

    pub fn process_send_eof(
        &mut self,
        process: ProcessRef,
    ) -> Result<(Vec<u8>, Vec<u8>), LispError> {
        let process_value = process.value();
        // Fprocess_send_eof: `if (XPROCESS (proc)->raw_status_new)
        // update_status', then the process must run.
        self.refresh_process_id(process)?;
        self.update_process_status(process);
        self.process_send_check(process)?;
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        // Fprocess_send_eof: a serial port drains its output; a
        // connection shuts down its sending half, so the peer reads the
        // end, and the output channel becomes the null device.
        if let Some(serial) = process.host.serial.as_ref() {
            #[cfg(unix)]
            {
                use std::os::fd::AsRawFd;
                // SAFETY: tcdrain on the port's live descriptor.
                if unsafe { libc::tcdrain(serial.port.as_raw_fd()) } != 0 {
                    return Err(LispError::Signal(format!(
                        "Failed tcdrain: {}",
                        std::io::Error::last_os_error()
                    )));
                }
            }
            #[cfg(not(unix))]
            let _ = serial;
            return Ok((Vec::new(), Vec::new()));
        }
        if process.kind() == ProcessKind::Network {
            match process.host.network.as_ref() {
                Some(NetworkRuntime::Stream(stream)) => {
                    let _ = stream.shutdown(std::net::Shutdown::Write);
                }
                Some(NetworkRuntime::UnixStream(stream)) => {
                    let _ = stream.shutdown(std::net::Shutdown::Write);
                }
                _ => {}
            }
        }
        // A child on a pty takes its EOF character through send_process
        // (process-send-eof's `p->pty_in' branch).  Otherwise
        // close_process_fd (&p->open_fd[WRITE_TO_SUBPROCESS]), then the
        // null device opened as the new p->outfd in that slot: a child's
        // input pipe or a pipe process's writer is closed first, so the
        // null device can take its number; a connection's socket, in no
        // such slot, stays open for reading.
        let slot = if let Some(runtime) = process.host.runtime.as_mut() {
            drop(runtime.child.stdin.take());
            NullOutputSlot::ChildInput
        } else if let Some((reader, writer)) = process.host.pipe_input.take() {
            drop(writer);
            NullOutputSlot::PipeWriter(reader)
        } else {
            drop(process.host.null_output.take());
            NullOutputSlot::Process
        };
        let null = match fs::OpenOptions::new()
            .write(true)
            .open(crate::lisp::primitives::NULL_DEVICE)
        {
            Ok(file) => file,
            Err(error) => {
                // open_fd[WRITE_TO_SUBPROCESS] is -1 and p->outfd still
                // names the closed descriptor.
                process.host.outfd_stale = true;
                return Err(crate::lisp::primitives::report_file_errno(
                    self,
                    "Opening null device",
                    Value::Nil,
                    &error,
                ));
            }
        };
        process.host.output_to_null = true;
        process.host.outfd_stale = false;
        match slot {
            #[cfg(unix)]
            NullOutputSlot::ChildInput => {
                if let Some(runtime) = process.host.runtime.as_mut() {
                    runtime.child.stdin = Some(null);
                }
            }
            #[cfg(not(unix))]
            NullOutputSlot::ChildInput => process.host.null_output = Some(null),
            NullOutputSlot::PipeWriter(reader) => {
                process.host.pipe_input = Some((reader, std::sync::Arc::new(null)));
            }
            NullOutputSlot::Process => process.host.null_output = Some(null),
        }
        // GNU only makes EOF visible after already queued input and returns.
        // Output remains owned by the normal event pump, which preserves
        // filter ordering and avoids an arbitrary synchronous drain timeout.
        Ok((Vec::new(), Vec::new()))
    }

    /// The descriptors of fd_callback_info that belong to processes, each
    /// a process's p->infd (chan_process[fd]), in descriptor order: with
    /// `read', FOR_READ and PROCESS_FD (add_process_read_fd, not since
    /// taken out by delete_read_fd: a filter or a stopped connection's
    /// command of t, an ended child, a pty's EIO), with `connect',
    /// FOR_WRITE and NON_BLOCKING_CONNECT_FD; `thread' is
    /// fd_callback_info[fd].thread, the process's, and `waiting' its
    /// waiting_thread.
    #[cfg(unix)]
    pub(crate) fn process_channels(&self) -> Vec<WaitChannel> {
        let mut channels: Vec<WaitChannel> = self
            .alist_processes()
            .filter_map(|process| self.channel_of(process))
            .collect();
        channels.sort_by_key(|channel| channel.fd);
        channels
    }

    /// PROCESS's p->infd as a WaitChannel.
    #[cfg(unix)]
    fn channel_of(&self, handle: ProcessRef) -> Option<WaitChannel> {
        let process = handle.get(self);
        let fd = process_infd_of(process)?;
        let read_fd_deleted = child_ended(process)
            || process.host.read_fd_deleted
            || process
                .host
                .runtime
                .as_ref()
                .is_some_and(|runtime| runtime.pty_output.is_some() && runtime.stdout_at_end);
        let read = !process.host.non_blocking_connect_fd
            && !process.host.traffic_stopped
            && process.filter != Value::T
            && !read_fd_deleted;
        Some(WaitChannel {
            fd,
            process: handle,
            read,
            connect: process.host.non_blocking_connect_fd,
            thread: self.fd_thread_locks.get(&fd).copied(),
            waiting: process.host.waiting_thread,
            read_output_delay: process.host.read_output_delay,
            read_output_skip: process.read_output_skip,
            tls_pending: process.host.gnutls.gnutls_p
                && process
                    .host
                    .gnutls
                    .session
                    .as_ref()
                    .is_some_and(ProcessGnuTlsSession::has_pending_records),
        })
    }

    /// The process channel at FD as wait_reading_process_output finds it
    /// now (chan_process[fd] and its flags), if a process still has it.
    #[cfg(unix)]
    pub(crate) fn channel_at(&self, fd: std::os::fd::RawFd) -> Option<WaitChannel> {
        self.alist_processes()
            .find(|process| process_infd_of(process.get(self)) == Some(fd))
            .and_then(|process| self.channel_of(process))
    }

    /// PROCESS's p->infd, whatever its flags.
    #[cfg(unix)]
    pub(crate) fn process_infd(&self, process: ProcessRef) -> Option<std::os::fd::RawFd> {
        process.state(self).and_then(process_infd_of)
    }

    /// update_tick != process_tick: some status change status_notify has
    /// not walked over yet.
    pub(crate) fn status_changes_pending(&self) -> bool {
        self.process_update_tick != crate::lisp::eval::current_process_tick()
    }

    /// Whether any channel has NON_BLOCKING_CONNECT_FD (num_pending_connects
    /// > 0).
    pub(crate) fn connects_pending(&self) -> bool {
        self.alist_processes()
            .any(|process| process.get(self).host.non_blocking_connect_fd)
    }

    /// wait_reading_process_output's test of WAIT_PROC once
    /// `if (wait_proc->raw_status_new) update_status (wait_proc)': its
    /// status `run' (a connection's open one) or connecting_status.
    pub(crate) fn wait_proc_running(&mut self, process: ProcessRef) -> bool {
        // Only what handle_child_signal has recorded (raw_status_new): a
        // child found ended here, after the loop's look at the status
        // changes, would end the wait before status_notify ran its
        // sentinel.
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        update_status(process);
        matches!(
            process.host.status,
            ProcessStatus::Run | ProcessStatus::Open | ProcessStatus::Connect(_)
        )
    }

    /// The status `listen' of a server.
    pub(crate) fn process_listening(&self, process: ProcessRef) -> bool {
        process
            .state(self)
            .is_some_and(|process| matches!(process.host.status, ProcessStatus::Listen))
    }

    /// Whether PROCESS is a network, serial or pipe connection
    /// (NETCONN_P, SERIALCONN_P, PIPECONN_P), and a pipe one.
    pub(crate) fn process_connection_kind(&self, process: ProcessRef) -> (bool, bool) {
        process.state(self).map_or((false, false), |process| {
            (
                process.kind() != ProcessKind::Real,
                process.kind() == ProcessKind::Pipe,
            )
        })
    }

    /// wait_reading_process_output after a read of zero from a connection
    /// (or an error): `p->tick = ++process_tick', deactivate_process, then
    /// for a pipe connection a `run' status made (exit 0), for any other
    /// the raw status decoded and a `run' made (exit 256).
    pub(crate) fn end_process_channel(&mut self, process: ProcessRef) {
        let Some(process) = process.state_mut(self) else {
            return;
        };
        process.tick = crate::lisp::eval::next_process_tick();
        Self::deactivate_process_channels(process);
        let pipe = process.kind() == ProcessKind::Pipe;
        if !pipe {
            update_status(process);
        }
        if matches!(
            process.host.status,
            ProcessStatus::Run | ProcessStatus::Open
        ) {
            process.host.status = if process.kind() == ProcessKind::Real {
                ProcessStatus::Exit
            } else {
                ProcessStatus::Closed
            };
            process.host.exit_code = Some(if pipe { 0 } else { 256 });
            process.host.exit_signal = None;
        }
    }

    /// wait_reading_process_output's EIO on a pty: delete_read_fd, and for
    /// a process with pid -2, which no SIGCHLD reports, `p->tick =
    /// ++process_tick' and the status `failed'.
    pub(crate) fn delete_read_fd_after_eio(&mut self, process: ProcessRef) {
        let Some(process) = process.state_mut(self) else {
            return;
        };
        if let Some(runtime) = process.host.runtime.as_mut() {
            runtime.stdout_at_end = true;
        }
        process.host.read_fd_deleted = true;
        if process.host.childless_pid == Some(-2) {
            process.tick = crate::lisp::eval::next_process_tick();
            process.host.status = ProcessStatus::Failed;
            process.host.exit_code = None;
            process.host.exit_signal = None;
        }
    }

    /// The carryover p->decoding_buf holds for the next read.
    pub(crate) fn process_decoding_carryover(&self, process: ProcessRef) -> usize {
        process
            .state(self)
            .map_or(0, |process| process.host.decoder.carryover.len())
    }

    /// Another Lisp thread lives, which thread_select lets run while this
    /// one waits.
    pub(crate) fn other_threads_live(&self) -> bool {
        self.all_threads()
            .any(|thread| thread != self.current_thread && thread.live())
    }

    /// Another Lisp thread could run now: thread_select's release of the
    /// lock lets it, where with none ready the select itself blocks.
    pub(crate) fn other_threads_ready(&self) -> bool {
        self.all_threads()
            .any(|thread| thread != self.current_thread && self.thread_ready(thread, true))
    }

    /// thread_select's release of the global lock for a wait of at most
    /// SLICE: the other threads run (this one blocked if it can be
    /// suspended, else each ready one stepped).
    pub(crate) fn let_other_threads_run(
        &mut self,
        env: &mut Env,
        slice: std::time::Duration,
    ) -> Result<(), LispError> {
        if continuations::can_suspend(self) {
            self.sleep_current_thread(env, slice)
        } else {
            self.drive_threads_inner(env, true, WaitEvents::None, true)
        }
    }

    /// current_thread.
    #[inline]
    pub(crate) fn current_thread(&self) -> ThreadRef {
        self.current_thread
    }

    /// main_thread.
    #[inline]
    pub(crate) fn main_thread(&self) -> ThreadRef {
        self.main_thread
    }

    /// CONSP (p->status) && EQ (XCAR (p->status), Qexit), the raw status
    /// not decoded.
    pub(crate) fn process_status_exit(&self, process: ProcessRef) -> bool {
        process.state(self).is_some_and(|process| {
            matches!(
                process.host.status,
                ProcessStatus::Exit | ProcessStatus::Closed
            )
        })
    }

    /// compute_input_wait_mask's (and compute_write_mask's) mark of a
    /// channel: fd_callback_info[fd].waiting_thread = current_thread.
    pub(crate) fn set_process_waiting_thread(&mut self, channel: &WaitChannel) {
        let thread = self.current_thread;
        channel.process.get_mut(self).host.waiting_thread = Some(thread);
    }

    /// clear_waiting_thread_state: the channels this thread's wait marked
    /// are free for another thread's.
    pub(crate) fn clear_waiting_thread_state(&mut self) {
        let thread = self.current_thread;
        for process in self.alist_processes() {
            let process = process.get_mut(self);
            if process.host.waiting_thread == Some(thread) {
                process.host.waiting_thread = None;
            }
        }
        crate::lisp::primitives::clear_keyboard_waiting_thread(thread);
    }

    /// The emacs_read (emacs_gnutls_read, recvfrom) of read_process_output
    /// on PROCESS's p->infd: at most p->readmax bytes, with what an
    /// earlier read handed back unread first.
    #[cfg(unix)]
    pub(crate) fn read_process_channel(
        &mut self,
        process: ProcessRef,
    ) -> Result<ChannelOutcome, LispError> {
        let Some(p) = process.state_mut(self) else {
            return Ok(ChannelOutcome::Error);
        };
        if !p.host.pending_stdout.is_empty() {
            return Ok(ChannelOutcome::Data(std::mem::take(
                &mut p.host.pending_stdout,
            )));
        }
        let readmax = p.readmax;
        let mut bytes = Vec::new();
        if let Some((reader, _)) = p.host.module_pipe.as_ref() {
            let mut reader: &fs::File = reader;
            return Ok(
                match read_nonblocking_channel(&mut reader, &mut bytes, Some(readmax))? {
                    ChannelRead::End => ChannelOutcome::End,
                    ChannelRead::Eio => ChannelOutcome::Eio,
                    ChannelRead::More if bytes.is_empty() => ChannelOutcome::WouldBlock,
                    ChannelRead::More => ChannelOutcome::Data(bytes),
                },
            );
        }
        if let Some(runtime) = p.host.runtime.as_mut() {
            if let Some(mut pty) = runtime.pty_output.as_deref() {
                return Ok(
                    match read_nonblocking_channel(&mut pty, &mut bytes, Some(readmax))? {
                        ChannelRead::End => ChannelOutcome::End,
                        ChannelRead::Eio => ChannelOutcome::Eio,
                        ChannelRead::More if bytes.is_empty() => ChannelOutcome::WouldBlock,
                        ChannelRead::More => ChannelOutcome::Data(bytes),
                    },
                );
            }
            if let Some(pipe) = runtime.child.stdout.as_mut() {
                return Ok(
                    match read_nonblocking_channel(pipe, &mut bytes, Some(readmax))? {
                        ChannelRead::End => {
                            runtime.stdout_at_end = true;
                            ChannelOutcome::End
                        }
                        ChannelRead::Eio => ChannelOutcome::Eio,
                        ChannelRead::More if bytes.is_empty() => ChannelOutcome::WouldBlock,
                        ChannelRead::More => ChannelOutcome::Data(bytes),
                    },
                );
            }
            return Ok(ChannelOutcome::Error);
        }
        if p.host.network.is_none() && p.host.serial.is_none() {
            return Ok(ChannelOutcome::Error);
        }
        let (bytes, eof) = self.poll_connection_stream(process)?;
        Ok(if !bytes.is_empty() {
            ChannelOutcome::Data(bytes)
        } else if eof {
            ChannelOutcome::End
        } else {
            ChannelOutcome::WouldBlock
        })
    }

    /// read_process_output's adaptive read buffering after a read of
    /// NBYTES of at most READMAX: a short read (under 256 bytes) lengthens
    /// p->read_output_delay by two READ_OUTPUT_DELAY_INCREMENTs up to
    /// READ_OUTPUT_DELAY_MAX_MAX, a full one shortens it by one; a delay
    /// left sets p->read_output_skip.  The change of process_output_delay_count,
    /// and whether process_output_skip is to be set.
    pub(crate) fn adapt_read_output_delay(
        &mut self,
        process: ProcessRef,
        nbytes: usize,
        readmax: usize,
    ) -> (i32, bool) {
        const INCREMENT: i64 = 10_000_000;
        const MAX_MAX: i64 = INCREMENT * 7;
        let Some(process) = process.state_mut(self) else {
            return (0, false);
        };
        if process.adaptive_read_buffering == 0 {
            return (0, false);
        }
        let mut count = 0;
        let mut delay = process.host.read_output_delay;
        if nbytes < 256 {
            if delay < MAX_MAX {
                if delay == 0 {
                    count += 1;
                }
                delay += INCREMENT * 2;
            }
        } else if delay > 0 && nbytes == readmax {
            delay -= INCREMENT;
            if delay == 0 {
                count -= 1;
            }
        }
        process.host.read_output_delay = delay;
        if delay != 0 {
            process.read_output_skip = true;
        }
        (count, delay != 0)
    }

    /// p->nbytes_read += NBYTES.
    pub(crate) fn add_process_nbytes_read(&mut self, process: ProcessRef, nbytes: usize) {
        if let Some(process) = process.state_mut(self) {
            process.nbytes_read += nbytes as u64;
        }
    }

    /// p->nbytes_read.
    pub(crate) fn process_nbytes_read(&self, process: ProcessRef) -> u64 {
        process.state(self).map_or(0, |process| process.nbytes_read)
    }

    /// p->read_output_skip = 0.
    pub(crate) fn clear_process_read_output_skip(&mut self, channel: &WaitChannel) {
        channel.process.get_mut(self).read_output_skip = false;
    }

    /// send_process after each write to a stream (not a datagram): with
    /// adaptive_read_buffering 1, a delay is given up
    /// (p->read_output_delay and p->read_output_skip 0).  Whether it had
    /// one, for process_output_delay_count.
    pub(crate) fn reset_read_output_delay_after_write(&mut self, process: ProcessRef) -> bool {
        let Some(process) = process.state_mut(self) else {
            return false;
        };
        if matches!(process.host.network, Some(NetworkRuntime::Datagram { .. })) {
            return false;
        }
        if process.host.read_output_delay > 0 && process.adaptive_read_buffering == 1 {
            process.host.read_output_delay = 0;
            process.read_output_skip = false;
            return true;
        }
        false
    }

    /// Fmake_process's and Fmake_pipe_process's p->adaptive_read_buffering
    /// from `process-adaptive-read-buffering'.
    pub(crate) fn set_process_adaptive_read_buffering(
        &mut self,
        process: ProcessRef,
        value: Value,
    ) {
        if let Some(process) = process.state_mut(self) {
            process.adaptive_read_buffering = if value.is_nil() {
                0
            } else if value == Value::T {
                1
            } else {
                2
            };
        }
    }

    pub fn queue_file_notification(&mut self, path: &str, action: &str) {
        // A kernel notification belongs only to watches that existed when
        // the filesystem operation occurred.  Resolving recipients later
        // would replay an old event to a newly registered watch for the same
        // path, which can tear down that new watch before its first real
        // event arrives.
        let callbacks = self.file_notify_callbacks_for_path(path, action);
        self.refresh_file_notify_fingerprints_for_path(path);
        self.push_pending_file_notification(path, action, callbacks);
    }

    pub fn queue_file_rename_notification(&mut self, source: &str, target: &str) {
        let source_normalized = source.trim_end_matches('/');
        let mut paired = Vec::new();
        let mut source_only = Vec::new();
        let mut target_only = Vec::new();
        for watch in self.file_notify_watches.values() {
            if !watch.active {
                continue;
            }
            if watch.backend != FileNotifyBackend::SyntheticKqueue {
                continue;
            }
            let Some(watched) = watch.path.as_deref() else {
                continue;
            };
            let covers_source = file_notify_watch_covers(watched, source);
            let covers_target = file_notify_watch_covers(watched, target);
            if covers_source
                && covers_target
                && watched.trim_end_matches('/') != source_normalized
                && watch.flags.iter().any(|flag| flag == "rename")
            {
                paired.push((watch.descriptor, watch.callback));
            } else if covers_source && watch.flags.iter().any(|flag| flag == "rename") {
                source_only.push((watch.descriptor, watch.callback));
            } else if covers_target && watch.flags.iter().any(|flag| flag == "create") {
                target_only.push((watch.descriptor, watch.callback));
            }
        }
        self.refresh_file_notify_fingerprints_for_path(source);
        self.refresh_file_notify_fingerprints_for_path(target);
        self.push_pending_file_notification_with_secondary(source, "renamed", Some(target), paired);
        self.push_pending_file_notification(source, "renamed", source_only);
        self.push_pending_file_notification(target, "created", target_only);
    }

    pub fn queue_directory_deletion_notification(&mut self, path: &str) {
        // kqueue reports deletion of an entry to a parent-directory watch,
        // but deletion of the watched directory itself as EV_REVOKE.  The
        // latter becomes only `stopped' in filenotify.el; reporting both
        // delete and revoke invents an extra `deleted' callback.
        let normalized = path.trim_end_matches('/');
        let mut parent_callbacks = Vec::new();
        let mut exact_callbacks = Vec::new();
        for watch in self.file_notify_watches.values() {
            if !watch.active {
                continue;
            }
            if watch.backend != FileNotifyBackend::SyntheticKqueue {
                continue;
            }
            let Some(watched) = watch.path.as_deref() else {
                continue;
            };
            if watched.trim_end_matches('/') == normalized
                && watch.flags.iter().any(|f| f == "revoke")
            {
                exact_callbacks.push((watch.descriptor, watch.callback));
            } else if file_notify_watch_covers(watched, path)
                && watch.flags.iter().any(|f| f == "delete")
            {
                parent_callbacks.push((watch.descriptor, watch.callback));
            }
        }
        self.refresh_file_notify_fingerprints_for_path(path);
        self.push_pending_file_notification(path, "deleted", parent_callbacks);
        self.push_pending_file_notification(path, "revoked", exact_callbacks);
    }

    fn push_pending_file_notification(
        &mut self,
        path: &str,
        action: &str,
        callbacks: Vec<(Value, Value)>,
    ) {
        self.push_pending_file_notification_with_secondary(path, action, None, callbacks);
    }

    fn push_pending_file_notification_with_secondary(
        &mut self,
        path: &str,
        action: &str,
        secondary_path: Option<&str>,
        mut callbacks: Vec<(Value, Value)>,
    ) {
        // kqueue readiness is level/coalescing based: several operations on
        // the same watched object before the next event-loop drain produce
        // one callback per flag, not one synthetic callback per syscall.
        callbacks.retain(|(descriptor, _)| {
            !self.pending_file_notifications.iter().any(|pending| {
                pending.action == action
                    && pending.path == path
                    && pending.secondary_path.as_deref() == secondary_path
                    && pending
                        .callbacks
                        .iter()
                        .any(|(pending_descriptor, _)| pending_descriptor == descriptor)
            })
        });
        if callbacks.is_empty() {
            return;
        }
        self.pending_file_notifications
            .push(PendingFileNotification {
                path: path.to_string(),
                secondary_path: secondary_path.map(str::to_string),
                action: action.to_string(),
                callbacks,
                raw_event: None,
            });
    }

    pub(crate) fn register_file_notify_watch(
        &mut self,
        descriptor: i64,
        path: Option<String>,
        flags: Vec<String>,
        callback: Value,
    ) -> Result<(), LispError> {
        let fingerprint = path.as_deref().map(file_notify_fingerprint);
        let directory_snapshot = path
            .as_deref()
            .map(|path| {
                file_notify_directory_snapshot(path).map_err(|error| {
                    primitives::file_operation_error(self, "Reading directory", &error, path)
                })
            })
            .transpose()?
            .flatten();
        self.file_notify_watches.insert(
            descriptor,
            FileNotifyWatch {
                descriptor: Value::Integer(descriptor),
                path,
                flags,
                callback,
                active: true,
                backend: FileNotifyBackend::SyntheticKqueue,
                fingerprint,
                directory_snapshot,
                #[cfg(target_os = "macos")]
                host_handle: None,
                #[cfg(target_os = "linux")]
                host_watch_descriptor: None,
                #[cfg(target_os = "linux")]
                host_mask: 0,
            },
        );
        Ok(())
    }

    #[cfg(target_os = "macos")]
    fn close_empty_kqueue_queue(&mut self) {
        if !self
            .file_notify_watches
            .values()
            .any(|watch| watch.backend == FileNotifyBackend::Kqueue)
        {
            self.file_notify_kqueue = None;
        }
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn register_kqueue_file_notify_watch(
        &mut self,
        path: String,
        flags: Vec<String>,
        callback: Value,
    ) -> Result<i64, LispError> {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

        let queue = if let Some(queue) = &self.file_notify_kqueue {
            queue.0.clone()
        } else {
            // SAFETY: kqueue has no pointer arguments and returns a new owned
            // descriptor on success.
            let descriptor = unsafe { libc::kqueue() };
            if descriptor < 0 {
                let error = std::io::Error::last_os_error();
                return Err(file_notify_host_error(
                    "File watching is not available",
                    None,
                    &error,
                ));
            }
            // SAFETY: DESCRIPTOR was returned by kqueue above and ownership
            // is transferred exactly once into OwnedFd.
            let queue = std::sync::Arc::new(unsafe { OwnedFd::from_raw_fd(descriptor) });
            self.file_notify_kqueue = Some(FileNotifyHostQueue(queue.clone()));
            queue
        };

        let encoded = match std::ffi::CString::new(path.as_bytes()) {
            Ok(encoded) => encoded,
            Err(_) => {
                self.close_empty_kqueue_queue();
                return Err(primitives::file_operation_error(
                    self,
                    "File cannot be opened",
                    &std::io::Error::new(ErrorKind::InvalidInput, "file name contains a NUL byte"),
                    &path,
                ));
            }
        };
        // GNU opens vnode watches without following symlinks.  O_EVTONLY
        // obtains a descriptor that consumes no read permission and exists
        // specifically for kqueue/FSEvents observation on Darwin.
        let open_flags = libc::O_NONBLOCK | libc::O_CLOEXEC | libc::O_EVTONLY | libc::O_SYMLINK;
        // SAFETY: ENCODED is NUL-terminated and OPEN_FLAGS requires no mode
        // argument because O_CREAT is absent.
        let descriptor = unsafe { libc::open(encoded.as_ptr(), open_flags) };
        if descriptor < 0 {
            let error = std::io::Error::last_os_error();
            self.close_empty_kqueue_queue();
            return Err(primitives::file_operation_error(
                self,
                "File cannot be opened",
                &error,
                &path,
            ));
        }
        // SAFETY: DESCRIPTOR was returned by open above and ownership is
        // transferred exactly once into OwnedFd.
        let handle = std::sync::Arc::new(unsafe { OwnedFd::from_raw_fd(descriptor) });

        let mut filter_flags = 0_u32;
        for flag in &flags {
            filter_flags |= match flag.as_str() {
                "delete" => libc::NOTE_DELETE,
                "write" => libc::NOTE_WRITE,
                "extend" => libc::NOTE_EXTEND,
                "attrib" => libc::NOTE_ATTRIB,
                "link" => libc::NOTE_LINK,
                "rename" => libc::NOTE_RENAME,
                "revoke" => libc::NOTE_REVOKE,
                _ => 0,
            };
        }

        // SAFETY: zero is a valid starting representation for kevent; every
        // field consumed by kevent is initialized below.
        let mut event = unsafe { std::mem::zeroed::<libc::kevent>() };
        event.ident = descriptor as libc::uintptr_t;
        event.filter = libc::EVFILT_VNODE;
        event.flags = libc::EV_ADD | libc::EV_ENABLE | libc::EV_CLEAR;
        event.fflags = filter_flags;
        // SAFETY: EVENT points to one initialized change, the output list is
        // empty, and QUEUE/HANDLE remain owned by Arc values.
        let registered = unsafe {
            libc::kevent(
                queue.as_raw_fd(),
                &event,
                1,
                std::ptr::null_mut(),
                0,
                std::ptr::null(),
            )
        };
        if registered < 0 {
            let error = std::io::Error::last_os_error();
            self.close_empty_kqueue_queue();
            return Err(primitives::file_operation_error(
                self,
                "Cannot watch file",
                &error,
                &path,
            ));
        }

        let fingerprint = file_notify_fingerprint(&path);
        let directory_snapshot = match file_notify_directory_snapshot(&path) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.close_empty_kqueue_queue();
                return Err(primitives::file_operation_error(
                    self,
                    "Reading directory",
                    &error,
                    &path,
                ));
            }
        };
        self.file_notify_watches.insert(
            descriptor as i64,
            FileNotifyWatch {
                descriptor: Value::Integer(descriptor as i64),
                path: Some(path),
                flags,
                callback,
                active: true,
                backend: FileNotifyBackend::Kqueue,
                fingerprint: Some(fingerprint),
                directory_snapshot,
                host_handle: Some(handle),
            },
        );
        Ok(descriptor as i64)
    }

    /// aspect_to_inotifymask runs before Finotify_add_watch checks its
    /// FILE-NAME, so callers validate the aspects first and only then look
    /// at the other arguments.
    #[cfg(target_os = "linux")]
    pub(crate) fn validate_inotify_aspects(&self, flags: &[Value]) -> Result<(), LispError> {
        inotify_mask_from_flags(flags).map(|_| ())
    }

    #[cfg(target_os = "linux")]
    fn close_empty_inotify_queue(&mut self) {
        if !self
            .file_notify_watches
            .values()
            .any(|watch| watch.backend == FileNotifyBackend::Inotify)
        {
            self.file_notify_inotify = None;
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn register_inotify_file_notify_watch(
        &mut self,
        path: String,
        encoded: Vec<u8>,
        flags: Vec<Value>,
        callback: Value,
    ) -> Result<Value, LispError> {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

        let queue = if let Some(queue) = &self.file_notify_inotify {
            queue.0.clone()
        } else {
            // SAFETY: inotify_init1 returns a new descriptor on success.
            let descriptor = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
            if descriptor < 0 {
                let error = std::io::Error::last_os_error();
                return Err(file_notify_host_error(
                    "File watching is not available",
                    None,
                    &error,
                ));
            }
            // SAFETY: ownership of the new descriptor transfers exactly once.
            let queue = std::sync::Arc::new(unsafe { OwnedFd::from_raw_fd(descriptor) });
            self.file_notify_inotify = Some(FileNotifyHostQueue(queue.clone()));
            queue
        };

        let mask = match inotify_mask_from_flags(&flags) {
            Ok(mask) => mask,
            Err(error) => {
                self.close_empty_inotify_queue();
                return Err(error);
            }
        };
        // ENCODE_FILE refused a NUL before the queue was made.
        let encoded = std::ffi::CString::new(encoded).expect("an encoded file name holds no NUL");
        // GNU combines masks for callers that watch the same inode and then
        // filters each callback with the mask stored on its logical watch.
        // SAFETY: QUEUE is live and ENCODED is NUL-terminated.
        let watch_descriptor = unsafe {
            libc::inotify_add_watch(
                queue.as_raw_fd(),
                encoded.as_ptr(),
                mask | libc::IN_MASK_ADD | libc::IN_EXCL_UNLINK,
            )
        };
        if watch_descriptor < 0 {
            let error = std::io::Error::last_os_error();
            self.close_empty_inotify_queue();
            return Err(file_notify_host_error(
                "Could not add watch for file",
                Some(path.as_str()),
                &error,
            ));
        }

        let mut id = 0_i64;
        loop {
            let occupied = self.file_notify_watches.values().any(|watch| {
                watch.host_watch_descriptor == Some(watch_descriptor)
                    && watch
                        .descriptor
                        .cons_values()
                        .is_some_and(|(_, existing_id)| existing_id == Value::Integer(id))
            });
            if !occupied {
                break;
            }
            id = id.checked_add(1).ok_or_else(|| {
                file_notify_host_error(
                    "Could not add watch for file",
                    Some(path.as_str()),
                    &std::io::Error::from_raw_os_error(libc::EINVAL),
                )
            })?;
        }
        let descriptor = Value::cons(
            Value::Integer(i64::from(watch_descriptor)),
            Value::Integer(id),
        );
        let mut internal_key = -1_i64;
        while self.file_notify_watches.contains_key(&internal_key) {
            internal_key = internal_key.checked_sub(1).ok_or_else(|| {
                file_notify_host_error(
                    "Could not add watch for file",
                    Some(path.as_str()),
                    &std::io::Error::from_raw_os_error(libc::EINVAL),
                )
            })?;
        }
        self.file_notify_watches.insert(
            internal_key,
            FileNotifyWatch {
                descriptor,
                path: Some(path),
                // The aspects the mask accepted, each a known symbol: the
                // name of each that is the symbol interned under it, as
                // inotify.c's Qfoo are.
                flags: flags
                    .iter()
                    .filter_map(|flag| {
                        flag.as_symbol_object()
                            .ok()
                            .filter(|flag| {
                                flag.cell().interned()
                                    == crate::lisp::alloc::SymbolInterned::InInitialObarray
                            })
                            .map(|flag| flag.name_text())
                    })
                    .collect(),
                callback,
                active: true,
                backend: FileNotifyBackend::Inotify,
                fingerprint: None,
                directory_snapshot: None,
                host_watch_descriptor: Some(watch_descriptor),
                host_mask: mask,
            },
        );
        Ok(descriptor)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn remove_inotify_file_notify_watch(
        &mut self,
        descriptor: &Value,
    ) -> Result<(), LispError> {
        use std::os::fd::AsRawFd;

        let Some((key, watch_descriptor)) =
            self.file_notify_watches.iter().find_map(|(key, watch)| {
                (watch.backend == FileNotifyBackend::Inotify && watch.descriptor == *descriptor)
                    .then_some((*key, watch.host_watch_descriptor))
            })
        else {
            // GNU accepts a well-formed descriptor that is no longer live.
            return Ok(());
        };
        let Some(watch_descriptor) = watch_descriptor else {
            return Ok(());
        };
        self.file_notify_watches.remove(&key);
        let descriptor_still_shared = self.file_notify_watches.values().any(|watch| {
            watch.backend == FileNotifyBackend::Inotify
                && watch.host_watch_descriptor == Some(watch_descriptor)
        });
        if !descriptor_still_shared && let Some(queue) = &self.file_notify_inotify {
            // SAFETY: WATCH_DESCRIPTOR belongs to this inotify instance and
            // no remaining logical watch uses it.
            if unsafe { libc::inotify_rm_watch(queue.0.as_raw_fd(), watch_descriptor) } != 0 {
                let error = std::io::Error::last_os_error();
                // GNU removes the logical descriptor (and closes the shared
                // inotify fd when this was its last watch) before reporting
                // the host removal error.  Keep that cleanup ordering so an
                // already-invalid kernel watch cannot strand the queue.
                self.close_empty_inotify_queue();
                // remove_descriptor reports the kernel watch descriptor, not
                // a file name, as the data element.
                return Err(primitives::file_notify_error_with_errno(
                    "Could not rm watch",
                    &error,
                    Value::Integer(i64::from(watch_descriptor)),
                ));
            }
        }
        if !self
            .file_notify_watches
            .values()
            .any(|watch| watch.backend == FileNotifyBackend::Inotify)
        {
            self.file_notify_inotify = None;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn inotify_file_notify_watch_is_active(&self, descriptor: &Value) -> bool {
        self.file_notify_watches.values().any(|watch| {
            watch.backend == FileNotifyBackend::Inotify
                && watch.active
                && watch.descriptor == *descriptor
        })
    }

    pub(crate) fn remove_file_notify_watch(&mut self, descriptor: &Value) -> bool {
        let key = self
            .file_notify_watches
            .iter()
            .find_map(|(key, watch)| (watch.descriptor == *descriptor).then_some(*key));
        let removed = key
            .and_then(|key| self.file_notify_watches.remove(&key))
            .is_some();
        #[cfg(target_os = "macos")]
        if !self
            .file_notify_watches
            .values()
            .any(|watch| watch.backend == FileNotifyBackend::Kqueue)
        {
            self.file_notify_kqueue = None;
        }
        removed
    }

    pub(crate) fn file_notify_watch_is_active(&self, descriptor: &Value) -> bool {
        self.file_notify_watches
            .values()
            .any(|watch| watch.active && watch.descriptor == *descriptor)
    }

    pub(crate) fn file_notify_watch_count(&self) -> usize {
        #[cfg(target_os = "macos")]
        {
            self.file_notify_watches
                .values()
                .filter(|watch| watch.backend == FileNotifyBackend::Kqueue)
                .count()
        }
        #[cfg(not(target_os = "macos"))]
        self.file_notify_watches.len()
    }

    pub(crate) fn invalidate_file_notify_watches_for_path(&mut self, path: &str) {
        for watch in self.file_notify_watches.values_mut() {
            if watch.backend != FileNotifyBackend::SyntheticKqueue {
                // The native backends' terminal event is authoritative:
                // kqueue reports delete/rename/revoke and inotify reports
                // delete-self/move-self followed by ignored.  Closing the
                // host handle here would suppress that callback sequence.
                continue;
            }
            if watch.path.as_deref() == Some(path) {
                watch.active = false;
            }
        }
    }

    pub(crate) fn file_notify_callbacks_for_path(
        &self,
        path: &str,
        action: &str,
    ) -> Vec<(Value, Value)> {
        let backend_flag = match action {
            "created" => "create",
            "deleted" => "delete",
            "changed" => "write",
            "attribute-changed" => "attrib",
            "renamed" => "rename",
            "revoked" => "revoke",
            other => other,
        };
        self.file_notify_watches
            .values()
            .filter_map(|watch| {
                if watch.backend != FileNotifyBackend::SyntheticKqueue {
                    return None;
                }
                watch
                    .path
                    .as_deref()
                    .filter(|_| watch.active)
                    .filter(|_| watch.flags.iter().any(|flag| flag == backend_flag))
                    .filter(|watched| file_notify_watch_covers(watched, path))
                    .map(|_| (watch.descriptor, watch.callback))
            })
            .collect()
    }

    fn refresh_file_notify_fingerprints_for_path(&mut self, event_path: &str) {
        for watch in self.file_notify_watches.values_mut() {
            if watch.backend != FileNotifyBackend::SyntheticKqueue {
                // Kernel events carry the authoritative flags, basenames,
                // rename data, and lifetime.  Synthetic bookkeeping must
                // neither consume nor reshape them.
                continue;
            }
            let Some(watched_path) = watch.path.as_deref() else {
                continue;
            };
            if file_notify_watch_covers(watched_path, event_path) {
                watch.fingerprint = Some(file_notify_fingerprint(watched_path));
                // A native file operation has already succeeded at this
                // point.  If an independent permissions race makes the
                // watched directory unreadable, retain the last good image;
                // the next host readiness poll reports that backend error.
                if let Ok(snapshot) = file_notify_directory_snapshot(watched_path) {
                    watch.directory_snapshot = snapshot;
                }
            }
        }
    }

    #[cfg(target_os = "macos")]
    fn poll_external_file_notifications(&mut self) -> Result<(), LispError> {
        use std::os::fd::AsRawFd;

        let Some(queue) = self
            .file_notify_kqueue
            .as_ref()
            .map(|queue| queue.0.clone())
        else {
            return Ok(());
        };
        let mut ready = Vec::<(i64, u32)>::new();
        loop {
            // SAFETY: zero is a valid output buffer for kevent and TIMEOUT is
            // a nonblocking zero-duration poll.
            let mut event = unsafe { std::mem::zeroed::<libc::kevent>() };
            let timeout = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: EVENT is writable storage for one result; no change
            // list is supplied; QUEUE remains owned for the whole call.
            let count = unsafe {
                libc::kevent(
                    queue.as_raw_fd(),
                    std::ptr::null(),
                    0,
                    &mut event,
                    1,
                    &timeout,
                )
            };
            if count == 0 {
                break;
            }
            if count < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() == ErrorKind::Interrupted {
                    continue;
                }
                return Err(file_notify_host_io_error(
                    "Cannot read file notification queue",
                    "",
                    &error,
                ));
            }
            ready.push((event.ident as i64, event.fflags));
        }

        for (descriptor, host_flags) in ready {
            let Some((
                active,
                path,
                public_descriptor,
                callback_value,
                fingerprint,
                snapshot,
                flags,
            )) = self.file_notify_watches.get(&descriptor).map(|watch| {
                (
                    watch.active,
                    watch.path.clone(),
                    watch.descriptor,
                    watch.callback,
                    watch.fingerprint.clone(),
                    watch.directory_snapshot.clone(),
                    watch.flags.clone(),
                )
            })
            else {
                continue;
            };
            if !active {
                continue;
            }
            let Some(path) = path else {
                continue;
            };
            let callback = (public_descriptor, callback_value);
            let is_directory = matches!(
                fingerprint,
                Some(FileNotifyFingerprint::Present {
                    is_directory: true,
                    ..
                })
            );

            if is_directory
                && host_flags & libc::NOTE_WRITE != 0
                && let Some(next) = file_notify_directory_snapshot(&path).map_err(|error| {
                    primitives::file_operation_error(self, "Reading directory", &error, &path)
                })?
            {
                for (event_path, action, secondary_path) in file_notify_directory_changes(
                    &path,
                    snapshot.as_deref().unwrap_or_default(),
                    &next,
                ) {
                    let backend_flag = file_notify_backend_flag(&action);
                    if flags.iter().any(|flag| flag == backend_flag) {
                        self.push_pending_file_notification_with_secondary(
                            &event_path,
                            &action,
                            secondary_path.as_deref(),
                            vec![callback],
                        );
                    }
                }
                if let Some(live) = self.file_notify_watches.get_mut(&descriptor) {
                    live.directory_snapshot = Some(next);
                    live.fingerprint = Some(file_notify_fingerprint(&path));
                }
            }

            let direct_host_flags = host_flags
                & (libc::NOTE_DELETE
                    | libc::NOTE_EXTEND
                    | libc::NOTE_ATTRIB
                    | libc::NOTE_LINK
                    | libc::NOTE_RENAME
                    | libc::NOTE_REVOKE
                    | if is_directory { 0 } else { libc::NOTE_WRITE });
            if direct_host_flags != 0 {
                let current = file_notify_fingerprint(&path);
                if let Some(live) = self.file_notify_watches.get_mut(&descriptor) {
                    live.fingerprint = Some(current);
                }
                let mut actions = Vec::new();
                for (mask, action) in [
                    (libc::NOTE_DELETE, "delete"),
                    (libc::NOTE_WRITE, "write"),
                    (libc::NOTE_EXTEND, "extend"),
                    (libc::NOTE_ATTRIB, "attrib"),
                    (libc::NOTE_LINK, "link"),
                    (libc::NOTE_RENAME, "rename"),
                    (libc::NOTE_REVOKE, "revoke"),
                ] {
                    if direct_host_flags & mask != 0 && flags.iter().any(|flag| flag == action) {
                        actions.insert(0, Value::Symbol(action.into()));
                    }
                }
                if !actions.is_empty() {
                    let raw_event = Value::list([
                        callback.0,
                        Value::list(actions),
                        Value::String(path.clone().into()),
                    ]);
                    self.pending_file_notifications
                        .push(PendingFileNotification {
                            path: String::new(),
                            secondary_path: None,
                            action: String::new(),
                            callbacks: vec![callback],
                            raw_event: Some(raw_event),
                        });
                }
            }

            if host_flags & (libc::NOTE_DELETE | libc::NOTE_RENAME | libc::NOTE_REVOKE) != 0 {
                self.file_notify_watches.remove(&descriptor);
            }
        }
        if !self
            .file_notify_watches
            .values()
            .any(|watch| watch.backend == FileNotifyBackend::Kqueue)
        {
            self.file_notify_kqueue = None;
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn poll_external_file_notifications(&mut self) -> Result<(), LispError> {
        use std::os::fd::AsRawFd;

        let Some(queue) = self
            .file_notify_inotify
            .as_ref()
            .map(|queue| queue.0.clone())
        else {
            return Ok(());
        };
        let header_size = std::mem::size_of::<libc::inotify_event>();
        let mut buffer = [0_u8; 65_536];
        loop {
            // SAFETY: BUFFER is writable for its full length and QUEUE stays
            // open throughout the nonblocking read.
            let count =
                unsafe { libc::read(queue.as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len()) };
            if count < 0 {
                let error = std::io::Error::last_os_error();
                if error.kind() == ErrorKind::Interrupted {
                    continue;
                }
                if error.kind() == ErrorKind::WouldBlock {
                    break;
                }
                return Err(file_notify_host_io_error(
                    "Error while reading file system events",
                    "",
                    &error,
                ));
            }
            if count == 0 {
                break;
            }

            let count = count as usize;
            let mut offset = 0_usize;
            while offset < count {
                if count - offset < header_size {
                    return Err(file_notify_host_error(
                        "Malformed file system event",
                        None,
                        &std::io::Error::from_raw_os_error(libc::EINVAL),
                    ));
                }
                // SAFETY: the size check above establishes a complete header;
                // kernel event records need not be aligned in a byte buffer.
                let event = unsafe {
                    std::ptr::read_unaligned(
                        buffer[offset..].as_ptr().cast::<libc::inotify_event>(),
                    )
                };
                let record_size = header_size.checked_add(event.len as usize).ok_or_else(|| {
                    file_notify_host_error(
                        "Malformed file system event",
                        None,
                        &std::io::Error::from_raw_os_error(libc::EINVAL),
                    )
                })?;
                if record_size > count - offset {
                    return Err(file_notify_host_error(
                        "Malformed file system event",
                        None,
                        &std::io::Error::from_raw_os_error(libc::EINVAL),
                    ));
                }
                let name = if event.len == 0 {
                    None
                } else {
                    let bytes = &buffer[offset + header_size..offset + record_size];
                    let end = bytes
                        .iter()
                        .position(|byte| *byte == 0)
                        .unwrap_or(bytes.len());
                    // inotify.c inotifyevent_to_event: the name DECODE_FILE'd.
                    Some(primitives::decode_file_name(self, &bytes[..end])?)
                };

                let mut recipients = self
                    .file_notify_watches
                    .values()
                    .filter(|watch| {
                        watch.active
                            && watch.backend == FileNotifyBackend::Inotify
                            && watch.host_watch_descriptor == Some(event.wd)
                            && watch.host_mask & event.mask != 0
                    })
                    .filter_map(|watch| {
                        name.or_else(|| {
                            watch
                                .path
                                .clone()
                                .map(|path| Value::String(SharedText::new(path)))
                        })
                        .map(|event_name| (watch.descriptor, watch.callback, event_name))
                    })
                    .collect::<Vec<_>>();
                // inotify.c keeps logical watches for one kernel descriptor
                // sorted by their public ID and enqueues callbacks in that
                // order.  Hash-map iteration here would make delivery order
                // nondeterministic whenever callers share an inode.
                recipients.sort_by_key(|(descriptor, _, _)| {
                    descriptor
                        .cons_values()
                        .and_then(|(_, id)| id.integer_value())
                        .unwrap_or(i64::MAX)
                });
                for (descriptor, callback, event_name) in recipients {
                    let raw_event = Value::list([
                        descriptor,
                        inotify_aspects(event.mask),
                        event_name,
                        Value::Integer(i64::from(event.cookie)),
                    ]);
                    self.pending_file_notifications
                        .push(PendingFileNotification {
                            path: String::new(),
                            secondary_path: None,
                            action: String::new(),
                            callbacks: vec![(descriptor, callback)],
                            raw_event: Some(raw_event),
                        });
                }

                if event.mask & libc::IN_IGNORED != 0 {
                    let keys = self
                        .file_notify_watches
                        .iter()
                        .filter_map(|(key, watch)| {
                            (watch.backend == FileNotifyBackend::Inotify
                                && watch.host_watch_descriptor == Some(event.wd))
                            .then_some(*key)
                        })
                        .collect::<Vec<_>>();
                    for key in keys {
                        self.file_notify_watches.remove(&key);
                    }
                }
                offset += record_size;
            }
        }

        if !self
            .file_notify_watches
            .values()
            .any(|watch| watch.backend == FileNotifyBackend::Inotify)
        {
            self.file_notify_inotify = None;
        }
        Ok(())
    }

    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    fn poll_external_file_notifications(&mut self) -> Result<(), LispError> {
        Ok(())
    }

    /// Dispatch queued notifications the way read_char dispatches buffered
    /// FILE_NOTIFY_EVENTs: each callback runs through the special-event
    /// binding, and a signal or nonlocal exit propagates to the reader while
    /// the events behind it stay queued for the next read.  Only the command
    /// loop's own condition handler turns such an error into a message, so
    /// nothing is demoted here.
    pub fn run_pending_file_notifications(&mut self, env: &mut Env) -> Result<bool, LispError> {
        self.run_pending_file_notifications_inner(env, true)
    }

    /// Handler-backed watches model Tramp's monitor process filters, whose
    /// callbacks fire inside any process wait.  Kernel watch descriptors are
    /// keyboard-class in process.c (add_keyboard_wait_descriptor), so a
    /// READ_KBD 0 wait never even reads them; their events stay queued for
    /// the keyboard readers.
    pub(crate) fn run_pending_synthetic_file_notifications(
        &mut self,
        env: &mut Env,
    ) -> Result<bool, LispError> {
        self.run_pending_file_notifications_inner(env, false)
    }

    fn run_pending_file_notifications_inner(
        &mut self,
        env: &mut Env,
        include_kernel_events: bool,
    ) -> Result<bool, LispError> {
        let (mut pending, retained): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.pending_file_notifications)
                .into_iter()
                .partition(|notification| {
                    include_kernel_events || notification.raw_event.is_none()
                });
        self.pending_file_notifications = retained;
        let ran = !pending.is_empty();
        // GNU's keyboard event queue keeps the complete event and callback
        // reachable until dispatch. Taking this batch out of the interpreter
        // must not hide later events from a collection in an earlier callback.
        let outcome = self.with_lisp_stack_roots(&pending, |interpreter| {
            for (event_index, notification) in pending.iter().enumerate() {
                for (callback_index, callback) in notification.callbacks.iter().copied().enumerate()
                {
                    let outcome = if let Some(event) = &notification.raw_event {
                        primitives::deliver_raw_file_notification(
                            interpreter,
                            env,
                            *event,
                            callback.1,
                        )
                    } else {
                        primitives::deliver_file_notification(
                            interpreter,
                            env,
                            &notification.path,
                            &notification.action,
                            notification.secondary_path.as_deref(),
                            callback,
                        )
                    };
                    if let Err(error) = outcome {
                        return Err((event_index, callback_index, error));
                    }
                }
            }
            Ok(())
        });
        if let Err((event_index, callback_index, error)) = outcome {
            // The current recipient consumed its event. Preserve the rest,
            // including events newly queued by the failing callback.
            pending.drain(..event_index);
            pending[0].callbacks.drain(..=callback_index);
            if pending[0].callbacks.is_empty() {
                pending.remove(0);
            }
            pending.append(&mut self.pending_file_notifications);
            self.pending_file_notifications = pending;
            return Err(error);
        }
        Ok(ran)
    }

    pub fn service_file_notifications(&mut self, env: &mut Env) -> Result<bool, LispError> {
        self.poll_external_file_notifications()?;
        self.run_pending_file_notifications(env)
    }

    /// keyboard.c:timer_check: the calls deferred to it, then the timers
    /// of timer.el's `timer-list' and `timer-idle-list' that are ripe.
    pub(crate) fn run_pending_timer_events(&mut self, env: &mut Env) -> Result<bool, LispError> {
        // keyboard.c considers the idle timers only while Emacs is idle,
        // timer_idleness_start_time set by the wait for keyboard input.
        let idle = primitives::tty_current_idle_duration()
            .map_or(f64::NAN, |duration| duration.as_secs_f64());
        self.run_pending_timer_events_with_idle(env, idle)
    }

    pub(crate) fn run_pending_timer_events_with_idle(
        &mut self,
        env: &mut Env,
        idle: f64,
    ) -> Result<bool, LispError> {
        self.run_pending_funcalls(env)?;
        primitives::run_due_timers(self, env, idle)
    }

    /// keyboard.c:timer_check_2 first runs the calls deferred to it, the
    /// deletion hooks of a frame or terminal deleted with Lisp unsafe.
    pub(crate) fn run_pending_funcalls(&mut self, env: &mut Env) -> Result<(), LispError> {
        while let Some(call) = self.pending_funcalls.pop() {
            // safe_call2 (Qapply, ...): Fapply's array of the call's
            // words, marked while the function runs.
            let values = call.to_vec()?;
            if let Some(function) = values.first() {
                self.with_lisp_stack_roots(&values, |interp| {
                    interp.safe_funcall(*function, &values[1..], env)
                })?;
            }
        }
        Ok(())
    }

    pub(crate) fn current_thread_is_main(&self) -> bool {
        self.current_thread == self.main_thread
    }

    pub fn current_thread_value(&self) -> Value {
        self.current_thread.value()
    }

    pub(crate) fn make_thread(&mut self, function: Value, name: Value) -> Result<Value, LispError> {
        // thread.c:Fmake_thread stores FUNCTION unchanged. Callability is
        // checked by the child's ordinary funcall, not by a body classifier.
        let continuation = continuations::ThreadContinuation::new(function)
            .map_err(|_| LispError::Signal("Could not start a new thread".into()))?;
        // Its m_current_buffer is the current thread's.
        let thread = ThreadRef::allocate(ThreadState::new(name, function, self.current_buffer_id));
        thread.context.set(Some(Box::default()));
        thread.continuation.set(Some(Box::new(continuation)));
        // Linked into all_threads, at its end.
        let last = self
            .all_threads()
            .last()
            .expect("all_threads has the main thread");
        last.next_thread.set(Some(thread));
        Ok(thread.value())
    }

    pub fn waiting_for_user_input(&self) -> bool {
        self.current_thread.waiting_for_user_input.get()
    }

    pub fn set_waiting_for_user_input(&mut self, waiting: bool) -> bool {
        self.current_thread.waiting_for_user_input.replace(waiting)
    }

    pub fn process_thread_value(&self, process: ProcessRef) -> Result<Value, LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        Ok(process.thread)
    }

    pub fn set_process_thread(
        &mut self,
        process: ProcessRef,
        thread: Option<ThreadRef>,
    ) -> Result<(), LispError> {
        let process_value = process.value();
        let process = process
            .state_mut(self)
            .ok_or_else(|| wrong_type_argument("processp", process_value))?;
        process.thread = thread.map_or(Value::Nil, ThreadRef::value);
        // set_proc_thread: fd_callback_info[p->infd] and [p->outfd].
        #[cfg(unix)]
        {
            let fds = [process_infd_of(process), process_outfd_of(process)];
            for fd in fds.into_iter().flatten() {
                match thread {
                    Some(thread) => {
                        self.fd_thread_locks.insert(fd, thread);
                    }
                    None => {
                        self.fd_thread_locks.remove(&fd);
                    }
                }
            }
        }
        Ok(())
    }

    pub fn ensure_process_owned_by_current_thread(
        &self,
        process: ProcessRef,
    ) -> Result<(), LispError> {
        let process = process
            .state(self)
            .ok_or_else(|| wrong_type_argument("processp", process.value()))?;
        let Kind::Thread(thread) = process.thread.kind() else {
            return Ok(());
        };
        if thread == self.current_thread {
            return Ok(());
        }
        // SDATA of the thread's name, or of its printed form.
        let owner = match thread.name.get() {
            name if matches!(name.kind(), crate::lisp::types::Kind::StringObject(_)) => name,
            _ => Value::string(&format!("#<thread {:p}>", thread.identity() as *const u8)),
        };
        Err(crate::lisp::primitives::values::doprnt_error_sdata(
            None,
            "Attempt to accept output from process {} locked to thread {}",
            &[process.name, owner],
        ))
    }

    fn unlock_processes_for_thread(&mut self, thread: ThreadRef) {
        // update_processes_for_thread_death walks Vprocess_alist: a process
        // already removed from it keeps the thread that locked it.
        let mut unlocked = Vec::new();
        for process in self.alist_processes() {
            let process = process.get_mut(self);
            if process.thread == thread.value() {
                process.thread = Value::Nil;
                // fd_callback_info[p->infd] and [p->outfd] unlocked.
                #[cfg(unix)]
                unlocked.extend([process_infd_of(process), process_outfd_of(process)]);
            }
        }
        for fd in unlocked.into_iter().flatten() {
            self.fd_thread_locks.remove(&fd);
        }
    }

    pub fn make_mutex(&mut self, name: Value) -> Value {
        MutexRef::allocate(LispMutex::new(name)).value()
    }

    pub fn make_condition_variable(&mut self, mutex: MutexRef, name: Value) -> Value {
        CondVarRef::allocate(LispCondVar::new(mutex.value(), name)).value()
    }

    /// The NAME a thread, mutex or condition variable was made with: nil
    /// or the string itself.
    pub fn thread_name(&self, thread: ThreadRef) -> Value {
        thread.name.get()
    }

    /// The condition variable's mutex.
    pub fn condition_variable_mutex(&self, condvar: CondVarRef) -> MutexRef {
        let Kind::Mutex(mutex) = condvar.mutex.get().kind() else {
            unreachable!("a condition variable is made with a mutex");
        };
        mutex
    }

    pub fn condition_variable_name(&self, condvar: CondVarRef) -> Value {
        condvar.name.get()
    }

    pub fn mutex_name(&self, mutex: MutexRef) -> Value {
        mutex.name.get()
    }

    pub fn thread_live(&self, thread: ThreadRef) -> bool {
        thread.live()
    }

    /// Fall_threads: the live threads of all_threads, the main thread
    /// first.
    pub fn live_threads(&self) -> Vec<Value> {
        self.all_threads()
            .filter(|thread| thread.live())
            .map(ThreadRef::value)
            .collect()
    }

    /// Fthread__blocker: the thread's event_object.
    pub fn thread_blocker_value(&self, thread: ThreadRef) -> Value {
        thread.event_object.get()
    }

    pub fn thread_backtrace_frames_snapshot(
        &self,
        thread: ThreadRef,
    ) -> Vec<(bool, Value, Vec<Value>, bool)> {
        if thread == self.current_thread() {
            return self.backtrace_frames_snapshot();
        }
        thread.with_context(|context| {
            context
                .map(|context| {
                    context
                        .backtrace_frames
                        .iter()
                        .rev()
                        .map(|frame| {
                            (
                                frame.evald(),
                                frame.function_snapshot(),
                                frame.args_snapshot(),
                                frame.debug_on_exit(),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default()
        })
    }

    /// THREAD's status set to STATUS, and its event_object to the mutex,
    /// condition variable or thread it now waits for, nil when none.
    fn set_thread_status(thread: ThreadRef, status: ThreadStatus) {
        thread.event_object.set(match status {
            ThreadStatus::Blocked(ThreadBlocker::Mutex(mutex)) => mutex.value(),
            ThreadStatus::Blocked(ThreadBlocker::ConditionVariable(condvar)) => condvar.value(),
            ThreadStatus::Blocked(ThreadBlocker::Thread(other)) => other.value(),
            _ => Value::Nil,
        });
        thread.status.set(status);
    }

    pub fn thread_last_error(&mut self, cleanup: bool) -> Value {
        let value = self.last_thread_error.unwrap_or(Value::Nil);
        if cleanup {
            self.last_thread_error = None;
        }
        value
    }

    pub fn signal_thread(
        &mut self,
        thread: ThreadRef,
        condition: Value,
        data: Value,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        if thread == self.current_thread() {
            return Err(LispError::SignalValue(build_signal_value(condition, data)));
        }
        if thread == self.main_thread() {
            self.deliver_signal_to_main_thread(self.current_thread(), condition, data, env)?;
            return Ok(Value::Nil);
        }
        // thread.c:Fthread_signal stores even into a dead target. Delivery
        // occurs on the target's real stack at post_acquire_global_lock.
        // error_symbol and error_data are independent Lisp fields in GNU's
        // thread_state. A nil condition still retains DATA until overwritten
        // or until the thread object becomes unreachable.
        thread.error_symbol.set(condition);
        thread.error_data.set(data);
        let target_status = thread.status.get();
        if let ThreadStatus::Blocked(ThreadBlocker::ConditionVariable(condvar)) = target_status {
            // thread_signal_callback broadcasts the actual wait_condvar,
            // including for a nil condition and to other waiters on it.
            for waiter in self.all_threads() {
                if waiter.status.get()
                    == ThreadStatus::Blocked(ThreadBlocker::ConditionVariable(condvar))
                {
                    Self::set_thread_status(waiter, ThreadStatus::Runnable);
                }
            }
        }
        if matches!(
            target_status,
            ThreadStatus::Blocked(
                ThreadBlocker::Mutex(_)
                    | ThreadBlocker::ReacquireMutex(_)
                    | ThreadBlocker::ConditionVariable(_)
                    | ThreadBlocker::Thread(_)
            )
        ) {
            // A non-null wait_condvar also makes GNU's callback perform
            // post_acquire_global_lock for the signaling thread itself.
            self.check_thread_signal()?;
        }
        Ok(Value::Nil)
    }

    fn check_thread_signal(&mut self) -> Result<(), LispError> {
        self.check_thread_termination()?;
        let thread = self.current_thread();
        if !thread.error_symbol.get().is_nil() {
            let condition = thread.error_symbol.replace(Value::Nil);
            let data = thread.error_data.replace(Value::Nil);
            return Err(LispError::SignalValue(build_signal_value(condition, data)));
        }
        Ok(())
    }

    pub(super) fn check_thread_termination(&self) -> Result<(), LispError> {
        match self.pending_termination() {
            Some(termination) => Err(LispError::Terminate(termination.clone())),
            None => Ok(()),
        }
    }

    pub fn thread_join(&mut self, thread: ThreadRef, env: &mut Env) -> Result<Value, LispError> {
        if thread == self.current_thread() {
            return Err(LispError::Signal("Cannot join current thread".into()));
        }
        // Fthread_join snapshots the target's injected error on entry, not
        // the eventual body error. Retain that real snapshot across GC/yields.
        let snapshot = (thread.error_symbol.get(), thread.error_data.get());
        let joiner = self.current_thread();
        self.with_lisp_stack_roots(&snapshot, |interpreter| {
            let wait: Result<(), LispError> = (|| {
                while thread.live() {
                    Self::set_thread_status(
                        joiner,
                        ThreadStatus::Blocked(ThreadBlocker::Thread(thread)),
                    );
                    interpreter.drive_threads_inner(env, true, WaitEvents::None, false)?;
                    interpreter.check_thread_signal()?;
                }
                Ok(())
            })();
            Self::set_thread_status(joiner, ThreadStatus::Runnable);
            wait?;
            if !snapshot.0.is_nil() {
                return Err(LispError::SignalValue(build_signal_value(
                    snapshot.0, snapshot.1,
                )));
            }
            Ok(thread.result.get())
        })
    }

    pub(crate) fn yield_current_thread(&mut self, env: &mut Env) -> Result<Value, LispError> {
        // Fthread_yield does not itself read keyboard events or run timers.
        // Woken child event loops resume and service their own due timers.
        self.drive_threads_inner(env, true, WaitEvents::None, true)?;
        Ok(Value::Nil)
    }

    /// The events wait_reading_process_output looks at at the top of an
    /// iteration of its loop, before any select: timer_check among them.
    /// The user signal events and file notifications a wait's pass
    /// services before its timer_check.
    pub(crate) fn run_wait_loop_input_events(&mut self, env: &mut Env) -> Result<(), LispError> {
        self.run_thread_wait_events(env, false)
    }

    fn run_thread_wait_events(
        &mut self,
        env: &mut Env,
        check_timers: bool,
    ) -> Result<(), LispError> {
        if self.waiting_for_user_input() {
            // read_char's CONSP (Vunread_command_events).
            if !primitives::unread_command_events_pending(self) {
                let _ = primitives::run_pending_user_signal_events(self, env)?;
            }
            let _ = self.service_file_notifications(env)?;
        } else {
            let _ = self.run_pending_synthetic_file_notifications(env)?;
        }
        if check_timers {
            let _ = self.run_pending_timer_events(env)?;
        }
        Ok(())
    }

    fn thread_ready(&self, thread: ThreadRef, wake_sleepers: bool) -> bool {
        let status = thread.status.get();
        if matches!(status, ThreadStatus::Finished) {
            return false;
        }
        if self.pending_termination().is_some() {
            return true;
        }
        let signaled = !thread.error_symbol.get().is_nil();
        match status {
            ThreadStatus::Runnable => true,
            ThreadStatus::Blocked(ThreadBlocker::Mutex(mutex)) => {
                signaled || mutex.owner.get().is_none()
            }
            ThreadStatus::Blocked(ThreadBlocker::ReacquireMutex(mutex)) => {
                mutex.owner.get().is_none()
            }
            ThreadStatus::Blocked(ThreadBlocker::ConditionVariable(_)) => signaled,
            ThreadStatus::Blocked(ThreadBlocker::Thread(other)) => signaled || !other.live(),
            ThreadStatus::Blocked(ThreadBlocker::Sleep) => {
                signaled
                    || wake_sleepers
                        && thread
                            .wake_at
                            .get()
                            .is_some_and(|until| std::time::Instant::now() >= until)
            }
            ThreadStatus::Finished => false,
        }
    }

    fn drive_threads_inner(
        &mut self,
        env: &mut Env,
        wake_sleepers: bool,
        service_events: WaitEvents,
        deliver_signal: bool,
    ) -> Result<(), LispError> {
        self.check_thread_termination()?;
        if deliver_signal {
            self.check_thread_signal()?;
        }
        if continuations::can_suspend(self) {
            if service_events != WaitEvents::None {
                self.run_thread_wait_events(env, service_events == WaitEvents::All)?;
            }
            self.with_lisp_stack_roots(&*env, continuations::suspend)?;
        } else {
            let main = self.main_thread();
            let threads = self
                .all_threads()
                .filter(|thread| *thread != main)
                .collect::<Vec<_>>();
            // Each stays an object while the others run: one that ends is
            // unlinked from all_threads and is these words' alone.
            let objects = threads
                .iter()
                .map(|thread| thread.value())
                .collect::<Vec<_>>();
            let advanced = self.with_lisp_stack_roots(&objects, |interpreter| {
                let mut advanced = false;
                for thread in threads {
                    if interpreter.thread_ready(thread, wake_sleepers) {
                        interpreter.step_thread(thread, env)?;
                        advanced = true;
                    }
                }
                Ok::<_, LispError>(advanced)
            })?;
            if service_events != WaitEvents::None {
                self.run_thread_wait_events(env, service_events == WaitEvents::All)?;
            }
            if !advanced {
                if matches!(self.current_thread().status.get(), ThreadStatus::Blocked(_)) {
                    let now = std::time::Instant::now();
                    let nap = self
                        .all_threads()
                        .filter_map(|thread| thread.wake_at.get())
                        .map(|until| until.saturating_duration_since(now))
                        .min()
                        .unwrap_or(std::time::Duration::from_millis(10))
                        .min(std::time::Duration::from_millis(10));
                    if !nap.is_zero() {
                        std::thread::sleep(nap);
                    }
                } else {
                    std::thread::yield_now();
                }
            }
        }
        if deliver_signal {
            self.check_thread_signal()?;
        }
        Ok(())
    }

    /// A real event-loop polling sleep. Only this thread is suspended; its
    /// caller's original deadline and process-poll interval are unchanged.
    pub(crate) fn sleep_current_thread(
        &mut self,
        env: &mut Env,
        duration: std::time::Duration,
    ) -> Result<(), LispError> {
        if !continuations::can_suspend(self) {
            std::thread::sleep(duration);
            return self.check_thread_signal();
        }
        let sleeper = self.current_thread();
        Self::set_thread_status(sleeper, ThreadStatus::Blocked(ThreadBlocker::Sleep));
        sleeper
            .wake_at
            .set(Some(std::time::Instant::now() + duration));
        let result = self.drive_threads_inner(env, true, WaitEvents::None, false);
        Self::set_thread_status(sleeper, ThreadStatus::Runnable);
        sleeper.wake_at.set(None);
        result?;
        self.check_thread_signal()
    }

    pub fn lock_mutex_for_current_thread(
        &mut self,
        mutex: MutexRef,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let waiter = self.current_thread();
        Self::set_thread_status(waiter, ThreadStatus::Blocked(ThreadBlocker::Mutex(mutex)));
        let result = (|| {
            while !self.try_lock_mutex(waiter, mutex) {
                self.drive_threads_inner(env, true, WaitEvents::None, false)?;
                self.check_thread_signal()?;
            }
            Ok(Value::Nil)
        })();
        Self::set_thread_status(waiter, ThreadStatus::Runnable);
        result
    }

    pub fn unlock_mutex_for_current_thread(&mut self, mutex: MutexRef) -> Result<Value, LispError> {
        if !mutex.is_owned_by(self.current_thread()) {
            return Err(LispError::Signal(
                "Cannot unlock mutex owned by another thread".into(),
            ));
        }
        self.unlock_mutex(self.current_thread(), mutex);
        Ok(Value::Nil)
    }

    fn condition_mutex_depth(&self, condvar: CondVarRef) -> Result<(MutexRef, u32), LispError> {
        let mutex = self.condition_variable_mutex(condvar);
        let depth = Some(mutex.count.get())
            .filter(|depth| mutex.is_owned_by(self.current_thread()) && *depth > 0)
            .ok_or_else(|| {
                LispError::Signal(format!(
                    "Condition variable{}s mutex is not held by current thread",
                    if primitives::values::effective_text_quoting_style(self) == "curve" {
                        '\u{2019}'
                    } else {
                        '\''
                    },
                ))
            })?;
        Ok((mutex, depth))
    }

    fn release_condition_mutex(&mut self, mutex: MutexRef) {
        mutex.owner.set(None);
        mutex.count.set(0);
    }

    fn reacquire_condition_mutex(
        &mut self,
        mutex: MutexRef,
        depth: u32,
        env: &mut Env,
    ) -> Result<(), LispError> {
        let waiter = self.current_thread();
        // thread.c clears event_object before this reacquisition. An injected
        // error cannot interrupt it: new_count != 0 restores full ownership.
        Self::set_thread_status(
            waiter,
            ThreadStatus::Blocked(ThreadBlocker::ReacquireMutex(mutex)),
        );
        let result: Result<(), LispError> = (|| {
            while !self.try_lock_mutex(waiter, mutex) {
                self.drive_threads_inner(env, true, WaitEvents::None, false)?;
            }
            mutex.count.set(depth);
            Ok(())
        })();
        Self::set_thread_status(waiter, ThreadStatus::Runnable);
        result?;
        self.check_thread_signal()
    }

    pub fn wait_condition_variable(
        &mut self,
        condvar: CondVarRef,
        env: &mut Env,
    ) -> Result<Value, LispError> {
        let (mutex, depth) = self.condition_mutex_depth(condvar)?;
        let waiter = self.current_thread();
        // The condition variable, and through it the mutex the wait
        // reacquires (which the thread's wait_condvar names and its
        // event_object does not), live while it waits.
        self.with_lisp_stack_roots(&condvar.value(), |interpreter| {
            interpreter.release_condition_mutex(mutex);
            let waiting = ThreadStatus::Blocked(ThreadBlocker::ConditionVariable(condvar));
            Self::set_thread_status(waiter, waiting);
            while waiter.error_symbol.get().is_nil() && waiter.status.get() == waiting {
                interpreter.drive_threads_inner(env, true, WaitEvents::None, false)?;
            }
            interpreter.reacquire_condition_mutex(mutex, depth, env)
        })?;
        Ok(Value::Nil)
    }

    pub fn notify_condition_variable(
        &mut self,
        condvar: CondVarRef,
        notify_all: bool,
        env: &mut Env,
    ) -> Result<(), LispError> {
        let (mutex, depth) = self.condition_mutex_depth(condvar)?;
        self.release_condition_mutex(mutex);
        let waiting = ThreadStatus::Blocked(ThreadBlocker::ConditionVariable(condvar));
        for thread in self.all_threads() {
            if thread.status.get() == waiting {
                Self::set_thread_status(thread, ThreadStatus::Runnable);
                if !notify_all {
                    break;
                }
            }
        }
        self.reacquire_condition_mutex(mutex, depth, env)
    }

    /// thread.c:thread_check_current_buffer: whether a live thread other
    /// than the current one has BUFFER_ID current (a thread not yet run
    /// has the buffer it was made in).
    pub(crate) fn thread_check_current_buffer(&self, buffer_id: u64) -> bool {
        self.all_threads().any(|thread| {
            thread != self.current_thread && thread.buffer_id.get() == buffer_id && thread.live()
        })
    }

    pub(super) fn try_lock_mutex(&mut self, thread: ThreadRef, mutex: MutexRef) -> bool {
        match mutex.owner.get() {
            None => {
                mutex.owner.set(Some(thread));
                mutex.count.set(1);
                true
            }
            Some(owner) if owner == thread => {
                mutex.count.set(mutex.count.get() + 1);
                true
            }
            Some(_) => false,
        }
    }

    pub(super) fn unlock_mutex(&mut self, thread: ThreadRef, mutex: MutexRef) {
        if !mutex.is_owned_by(thread) {
            return;
        }
        if mutex.count.get() > 1 {
            mutex.count.set(mutex.count.get() - 1);
        } else {
            mutex.owner.set(None);
            mutex.count.set(0);
        }
    }

    pub(super) fn finish_thread_success(&mut self, thread: ThreadRef, value: Value) {
        thread.status.set(ThreadStatus::Finished);
        thread.event_object.set(Value::Nil);
        thread.result.set(value);
        thread.function.set(Value::Nil);
        thread.context.set(None);
        thread.wake_at.set(None);
        // run_thread unlinks it from all_threads.
        if let Some(before) = self
            .all_threads()
            .find(|before| before.next_thread.get() == Some(thread))
        {
            before.next_thread.set(thread.next_thread.take());
        }
        self.unlock_processes_for_thread(thread);
    }

    pub(super) fn finish_thread_with_signal(&mut self, thread: ThreadRef, value: Value) {
        self.finish_thread_success(thread, Value::Nil);
        self.last_thread_error = Some(value);
    }

    pub(super) fn deliver_signal_to_main_thread(
        &mut self,
        source: ThreadRef,
        condition: Value,
        data: Value,
        env: &mut Env,
    ) -> Result<(), LispError> {
        // keyboard.c: `(thread-event THREAD ERROR-SYMBOL DATA)', stored in
        // the input queue; read_char runs `special-event-map's binding
        // (thread-handle-event's message) when the main thread next reads.
        let _ = env;
        let source_value = source.value();
        self.pending_thread_events.push(Value::list([
            Value::symbol("thread-event"),
            source_value,
            condition,
            data,
        ]));
        Ok(())
    }

    pub(super) fn step_thread(
        &mut self,
        thread: ThreadRef,
        env: &mut Env,
    ) -> Result<(), LispError> {
        self.materialize_native_backtrace_arguments()?;
        // The stack is the driver's while it runs: out of the object,
        // which the editor state it is given reaches.
        let Some(mut continuation) = thread.continuation.take() else {
            return Ok(());
        };
        let parent = self.current_thread();
        let result = self.with_lisp_stack_roots(&*env, |interpreter| {
            crate::lisp::native_comp::with_thread_suspended(interpreter, |interpreter| {
                interpreter.park_thread_context();
                interpreter.activate_thread_context(thread)?;
                let resumed =
                    continuation.resume(interpreter.state.take().expect("driver owns editor"));
                let completion = match resumed {
                    corosensei::CoroutineResult::Yield(state) => {
                        interpreter.state = Some(state);
                        None
                    }
                    corosensei::CoroutineResult::Return(completion) => {
                        interpreter.state = Some(completion.state);
                        Some(completion.result)
                    }
                };
                interpreter.park_thread_context();
                interpreter.activate_thread_context(parent)?;
                Ok::<_, LispError>(completion)
            })
        });
        if !continuation.done() {
            thread.continuation.set(Some(continuation));
        }
        let Some(completion) = result?? else {
            return Ok(());
        };
        match completion {
            Ok(Ok(value)) => self.finish_thread_success(thread, value),
            Ok(Err(error)) if matches!(error.kind(), LispErrorKind::Terminate(_)) => {
                self.finish_thread_success(thread, Value::Nil);
                return Err(error);
            }
            Ok(Err(error)) => {
                self.finish_thread_with_signal(thread, error_condition_value(&error));
            }
            Err(panic) => {
                self.finish_thread_success(thread, Value::Nil);
                std::panic::resume_unwind(panic);
            }
        }
        Ok(())
    }
}

fn file_notify_watch_covers(watched_path: &str, event_path: &str) -> bool {
    let watched = watched_path.trim_end_matches('/');
    if watched == event_path.trim_end_matches('/') {
        return true;
    }
    event_path
        .rsplit_once('/')
        .is_some_and(|(parent, _)| parent == watched)
}

#[cfg(target_os = "macos")]
fn file_notify_backend_flag(action: &str) -> &str {
    match action {
        "created" => "create",
        "deleted" => "delete",
        "changed" => "write",
        "attribute-changed" => "attrib",
        "renamed" => "rename",
        "revoked" => "revoke",
        other => other,
    }
}

#[cfg(target_os = "linux")]
/// inotify.c:aspect_to_inotifymask of each aspect symbol in FLAGS, by
/// EQ: an unknown one is the datum of the error, as symbol_to_inotifymask
/// reports it.
fn inotify_mask_from_flags(flags: &[Value]) -> Result<u32, LispError> {
    const ASPECTS: &[(crate::lisp::types::symbols::SymbolKey, u32)] = &[
        (cached_symbol!("access"), libc::IN_ACCESS),
        (cached_symbol!("attrib"), libc::IN_ATTRIB),
        (cached_symbol!("close-write"), libc::IN_CLOSE_WRITE),
        (cached_symbol!("close-nowrite"), libc::IN_CLOSE_NOWRITE),
        (cached_symbol!("create"), libc::IN_CREATE),
        (cached_symbol!("delete"), libc::IN_DELETE),
        (cached_symbol!("delete-self"), libc::IN_DELETE_SELF),
        (cached_symbol!("modify"), libc::IN_MODIFY),
        (cached_symbol!("move-self"), libc::IN_MOVE_SELF),
        (cached_symbol!("moved-from"), libc::IN_MOVED_FROM),
        (cached_symbol!("moved-to"), libc::IN_MOVED_TO),
        (cached_symbol!("open"), libc::IN_OPEN),
        (
            cached_symbol!("move"),
            libc::IN_MOVED_FROM | libc::IN_MOVED_TO,
        ),
        (
            cached_symbol!("close"),
            libc::IN_CLOSE_WRITE | libc::IN_CLOSE_NOWRITE,
        ),
        (cached_symbol!("dont-follow"), libc::IN_DONT_FOLLOW),
        (cached_symbol!("onlydir"), libc::IN_ONLYDIR),
        (cached_symbol!("ignored"), libc::IN_IGNORED),
        (cached_symbol!("unmount"), libc::IN_UNMOUNT),
        (cached_symbol!("all-events"), libc::IN_ALL_EVENTS),
    ];
    let mut mask = 0_u32;
    for flag in flags {
        let bits = match flag.kind() {
            Kind::T => Some(libc::IN_ALL_EVENTS),
            Kind::Symbol(symbol) => ASPECTS
                .iter()
                .find(|(key, _)| symbol.is(*key))
                .map(|(_, bits)| *bits),
            _ => None,
        };
        let Some(bits) = bits else {
            // symbol_to_inotifymask sets errno to EINVAL before
            // report_file_notify_error renders it into the data.
            return Err(primitives::file_notify_error_with_errno(
                "Unknown aspect",
                &std::io::Error::from_raw_os_error(libc::EINVAL),
                *flag,
            ));
        };
        mask |= bits;
    }
    Ok(mask)
}

#[cfg(target_os = "linux")]
fn inotify_aspects(mask: u32) -> Value {
    let mut aspects = Vec::new();
    for (bit, name) in [
        (libc::IN_ACCESS, "access"),
        (libc::IN_ATTRIB, "attrib"),
        (libc::IN_CLOSE_WRITE, "close-write"),
        (libc::IN_CLOSE_NOWRITE, "close-nowrite"),
        (libc::IN_CREATE, "create"),
        (libc::IN_DELETE, "delete"),
        (libc::IN_DELETE_SELF, "delete-self"),
        (libc::IN_MODIFY, "modify"),
        (libc::IN_MOVE_SELF, "move-self"),
        (libc::IN_MOVED_FROM, "moved-from"),
        (libc::IN_MOVED_TO, "moved-to"),
        (libc::IN_OPEN, "open"),
        (libc::IN_IGNORED, "ignored"),
        (libc::IN_ISDIR, "isdir"),
        (libc::IN_Q_OVERFLOW, "q-overflow"),
        (libc::IN_UNMOUNT, "unmount"),
    ] {
        if mask & bit != 0 {
            // GNU conses each match while walking this table, so the public
            // list is the reverse of the test order above.
            aspects.insert(0, Value::Symbol(name.into()));
        }
    }
    Value::list(aspects)
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn file_notify_host_error(message: &str, path: Option<&str>, error: &std::io::Error) -> LispError {
    let rendered = error.to_string();
    let detail = rendered
        .split_once(" (os error")
        .map_or(rendered.as_str(), |(detail, _)| detail);
    let mut condition = vec![
        Value::Symbol("file-notify-error".into()),
        Value::String(SharedText::from_host_str(message)),
        Value::String(SharedText::from_host_str(detail)),
    ];
    if let Some(path) = path {
        condition.push(Value::String(SharedText::from_host_str(path)));
    }
    LispError::SignalValue(Value::list(condition))
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn file_notify_host_io_error(message: &str, path: &str, error: &std::io::Error) -> LispError {
    let rendered = error.to_string();
    let detail = rendered
        .split_once(" (os error")
        .map_or(rendered.as_str(), |(detail, _)| detail);
    let mut condition = vec![
        Value::Symbol("file-notify-error".into()),
        Value::String(SharedText::from_host_str(message)),
        Value::String(SharedText::from_host_str(detail)),
    ];
    if !path.is_empty() {
        condition.push(Value::String(SharedText::from_host_str(path)));
    }
    LispError::SignalValue(Value::list(condition))
}

fn file_notify_directory_snapshot(
    path: &str,
) -> Result<Option<Vec<FileNotifyDirectoryEntry>>, std::io::Error> {
    let metadata = match fs::metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if !metadata.is_dir() {
        return Ok(None);
    }
    let mut snapshot = fs::read_dir(path)?
        .map(|entry| {
            let entry = entry?;
            // `directory-files-and-attributes' obtains each entry with
            // AT_SYMLINK_NOFOLLOW before kqueue.c extracts these fields.
            // Following a child symlink here would compare the target's
            // inode/times instead and misclassify link replacement/rename.
            let metadata = fs::symlink_metadata(entry.path())?;
            #[cfg(unix)]
            let (inode, status_changed) = {
                use std::os::unix::fs::MetadataExt;
                (
                    metadata.ino(),
                    Some((metadata.ctime(), metadata.ctime_nsec())),
                )
            };
            #[cfg(not(unix))]
            let (inode, status_changed) = (0, None);
            Ok(FileNotifyDirectoryEntry {
                name: entry.file_name().to_string_lossy().into_owned(),
                inode,
                modified: metadata.modified().ok(),
                status_changed,
                len: metadata.len(),
            })
        })
        .collect::<Result<Vec<_>, std::io::Error>>()?;
    snapshot.sort_by(|left, right| left.name.cmp(&right.name));
    Ok(Some(snapshot))
}

#[cfg(target_os = "macos")]
fn file_notify_directory_changes(
    directory: &str,
    previous: &[FileNotifyDirectoryEntry],
    current: &[FileNotifyDirectoryEntry],
) -> Vec<(String, String, Option<String>)> {
    let mut events = Vec::new();
    let mut current_used = vec![false; current.len()];
    let full_path = |name: &str| {
        std::path::Path::new(directory)
            .join(name)
            .to_string_lossy()
            .into_owned()
    };

    for old in previous {
        if let Some((index, new)) = current
            .iter()
            .enumerate()
            .find(|(index, candidate)| !current_used[*index] && candidate.inode == old.inode)
        {
            current_used[index] = true;
            let old_path = full_path(&old.name);
            if old.name != new.name {
                events.push((old_path, "renamed".into(), Some(full_path(&new.name))));
            } else {
                if old.modified != new.modified || old.len != new.len {
                    events.push((old_path.clone(), "changed".into(), None));
                }
                if old.status_changed != new.status_changed {
                    events.push((old_path, "attribute-changed".into(), None));
                }
            }
            continue;
        }

        // Replacing a directory entry under the same name is neither a
        // create/delete pair nor a rename in GNU's kqueue directory diff; it
        // is a pending entry resolved as a write.
        if let Some((index, _)) = current
            .iter()
            .enumerate()
            .find(|(index, candidate)| !current_used[*index] && candidate.name == old.name)
        {
            current_used[index] = true;
            events.push((full_path(&old.name), "changed".into(), None));
        } else {
            events.push((full_path(&old.name), "deleted".into(), None));
        }
    }

    for (index, new) in current.iter().enumerate() {
        if current_used[index] {
            continue;
        }
        let path = full_path(&new.name);
        events.push((path.clone(), "created".into(), None));
        if new.len > 0 {
            events.push((path, "changed".into(), None));
        }
    }
    events
}

fn file_notify_fingerprint(path: &str) -> FileNotifyFingerprint {
    match fs::symlink_metadata(path) {
        Ok(metadata) => FileNotifyFingerprint::Present {
            modified: metadata.modified().ok(),
            len: metadata.len(),
            is_directory: metadata.is_dir(),
        },
        Err(_) => FileNotifyFingerprint::Missing,
    }
}

/// A process's p->infd: the descriptor its output is read from.
#[cfg(unix)]
fn process_infd_of(process: &ProcessState) -> Option<std::os::fd::RawFd> {
    use std::os::fd::AsRawFd;
    if let Some((reader, _)) = process.host.module_pipe.as_ref() {
        Some(reader.as_raw_fd())
    } else if let Some(runtime) = process.host.runtime.as_ref() {
        runtime
            .pty_output
            .as_ref()
            .map(|pty| pty.as_raw_fd())
            .or_else(|| runtime.child.stdout.as_ref().map(|pipe| pipe.as_raw_fd()))
    } else if let Some(network) = process.host.network.as_ref() {
        Some(match network {
            NetworkRuntime::Listener(listener) => listener.as_raw_fd(),
            NetworkRuntime::Stream(stream) => stream.as_raw_fd(),
            NetworkRuntime::Datagram { socket, .. } => socket.as_raw_fd(),
            NetworkRuntime::UnixListener(listener) => listener.as_raw_fd(),
            NetworkRuntime::UnixStream(stream) => stream.as_raw_fd(),
        })
    } else {
        process
            .host
            .serial
            .as_ref()
            .map(|serial| serial.port.as_raw_fd())
    }
}

/// A process's p->outfd: the descriptor its input is written to.
#[cfg(unix)]
fn process_outfd_of(process: &ProcessState) -> Option<std::os::fd::RawFd> {
    use std::os::fd::AsRawFd;
    if let Some((_, writer)) = process.host.module_pipe.as_ref() {
        return writer.as_ref().map(|writer| writer.as_raw_fd());
    }
    if let Some(runtime) = process.host.runtime.as_ref() {
        return runtime
            .pty_input
            .as_ref()
            .map(|pty| pty.as_raw_fd())
            .or_else(|| runtime.child.stdin.as_ref().map(|pipe| pipe.as_raw_fd()));
    }
    if let Some((_, write_to_subprocess)) = process.host.pipe_input.as_ref() {
        return Some(write_to_subprocess.as_raw_fd());
    }
    process_infd_of(process)
}

/// A process channel wait_reading_process_output may select on.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WaitChannel {
    pub(crate) fd: std::os::fd::RawFd,
    /// chan_process[fd].
    pub(crate) process: ProcessRef,
    pub(crate) read: bool,
    pub(crate) connect: bool,
    /// fd_callback_info[fd].thread and .waiting_thread.
    pub(crate) thread: Option<ThreadRef>,
    pub(crate) waiting: Option<ThreadRef>,
    /// p->read_output_delay and p->read_output_skip.
    pub(crate) read_output_delay: i64,
    pub(crate) read_output_skip: bool,
    /// p->gnutls_p && emacs_gnutls_record_check_pending > 0.
    pub(crate) tls_pending: bool,
}

/// What one read of a process's channel returned: bytes, the end (a
/// read of zero), EAGAIN, a pty's EIO, or another error.
pub(crate) enum ChannelOutcome {
    Data(Vec<u8>),
    End,
    WouldBlock,
    Eio,
    Error,
}

/// What a non-blocking read of a process channel ended on.
enum ChannelRead {
    /// Nothing more for now (EAGAIN, or the read limit reached).
    More,
    /// A zero read: the channel's end.
    End,
    /// EIO, which a pty's master reads once no one has its tty open.
    Eio,
}

fn read_nonblocking_channel<T: Read>(
    pipe: &mut T,
    output: &mut Vec<u8>,
    limit: Option<usize>,
) -> Result<ChannelRead, LispError> {
    with_read_buffer(limit.unwrap_or(4096), |buffer| {
        loop {
            match pipe.read(buffer) {
                Ok(0) => return Ok(ChannelRead::End),
                Ok(read) => {
                    output.extend_from_slice(&buffer[..read]);
                    if limit.is_some() {
                        return Ok(ChannelRead::More);
                    }
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return Ok(ChannelRead::More);
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                #[cfg(unix)]
                Err(error) if error.raw_os_error() == Some(libc::EIO) => {
                    return Ok(ChannelRead::Eio);
                }
                Err(error) => return Err(LispError::Signal(error.to_string())),
            }
        }
    })
}
