//! keyboard.c's input side as a terminal frontend feeds it: gobble_input
//! over the terminal's read_socket_hook, kbd_buffer_store_event's quit
//! character and `throw-on-input', readable_events and get_input_pending,
//! handle_interrupt's quit request and emergency escape, and the
//! terminal's input modes (sysdep.c's init_sys_modes applies them) with
//! the SIGINT, SIGQUIT and SIGWINCH a terminal session receives.
//!
//! The frontend's keyboard buffer (kbd_fetch_ptr .. kbd_store_ptr) holds
//! what gobble_input stored; on GNU/Linux, where INTERRUPT_INPUT makes
//! `interrupt_input' true, input reaches it when SIGIO's
//! handle_input_available_signal leaves process_pending_signals to call
//! handle_async_input, never from get_input_pending itself.

use super::*;

/// t->read_socket_hook: the ready input read and stored; how many events
/// were read, 0 for none, -2 when the terminal is gone.
pub(crate) type ReadSocketHook = std::rc::Rc<dyn Fn(&mut Interpreter, &mut Env) -> i32>;

/// The terminal's reset_sys_modes, init_sys_modes and stuffing.
pub(crate) type SysModesHook = std::rc::Rc<dyn Fn(SysModes)>;

/// The frontend's part of a terminal: t->read_socket_hook
/// (tty_read_avail_input), which reads what the terminal has ready and
/// stores each event with kbd_buffer_store_event, and the test of the
/// keyboard buffer readable_events makes.  The hooks stay in place while
/// they run, as struct terminal's function pointers do.
pub(crate) struct KeyboardTerminal {
    /// Read the ready input, storing it; how many events were read, 0 for
    /// none, -2 when the terminal is gone.
    pub(crate) read_socket_hook: ReadSocketHook,
    /// kbd_fetch_ptr != kbd_store_ptr.
    pub(crate) buffer_nonempty: Box<dyn Fn() -> bool>,
    /// The descriptor add_keyboard_wait_descriptor gave the select.
    pub(crate) fd: Option<i32>,
}

thread_local! {
    static KEYBOARD_TERMINAL: std::cell::RefCell<Option<KeyboardTerminal>> =
        const { std::cell::RefCell::new(None) };
    /// The keyboard descriptor's fd_callback_info[fd].waiting_thread, by
    /// the thread object's address: compared with a thread's, never
    /// followed.
    static KEYBOARD_WAITING_THREAD: std::cell::Cell<Option<usize>> =
        const { std::cell::Cell::new(None) };
    /// keyboard.c's force_quit_count.
    static FORCE_QUIT_COUNT: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
    /// keyboard.c's waiting_for_input: wait_reading_process_output's
    /// set_waiting_for_input around its select, READ_KBD < 0 and the
    /// keyboard the waiting thread's.
    static WAITING_FOR_INPUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// quit_throw_to_read_char's longjmp, which read_char's setjmp
    /// catches: the read returns quit_char.
    static QUIT_THROWN_TO_READ_CHAR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// keyboard.c's quit_char (`set-quit-char').
    static QUIT_CHAR: std::cell::Cell<i64> = const { std::cell::Cell::new(7) };
    /// The controlling terminal's tty_display_info flow_control and
    /// meta_key, None without a terminal session.
    static TTY_INPUT_MODES: std::cell::Cell<Option<TtyInputModes>> =
        const { std::cell::Cell::new(None) };
    /// sysdep.c's reset_sys_modes and init_sys_modes for that terminal.
    static SYS_MODES_HOOK: std::cell::RefCell<Option<SysModesHook>> =
        const { std::cell::RefCell::new(None) };
    /// dispnew.c's frame_garbaged: a size change (SIGWINCH's) the frame
    /// has not been redisplayed for yet.
    static FRAME_GARBAGED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// termchar.h's tty_display_info showing_menu: the terminal is
    /// displaying a tty menu (term.c's read_menu_input sets it around its
    /// read_menu_command loop), so a wait for input must not redisplay.
    static TTY_SHOWING_MENU: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// keyboard.c's input_was_pending: whether input was pending when
    /// read_char last returned (or last redisplayed), which with
    /// `redisplay-dont-pause' lets read_char skip one redisplay of two
    /// while it cannot keep up with the input.
    static INPUT_WAS_PENDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// keyboard.c's input_pending while read_char's redisplay runs: what
    /// it was before, set when input is detected during the redisplay
    /// (update_frame's pause, a Lisp `input-pending-p'); a redisplay that
    /// does not pause leaves it alone.
    static REDISPLAY_INPUT_PENDING: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    /// keyboard.c's last_auto_save: `num-nonmacro-input-events' at the
    /// last auto-save.
    static LAST_AUTO_SAVE: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
    /// keyboard.c's last_non_minibuf_size: the size of the buffer read_char
    /// last found current outside the minibuffer.
    static LAST_NON_MINIBUF_SIZE: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
    /// xdisp.c's redisplaying_p: a redisplay is running, cleared by its
    /// unwind_redisplay record.
    static REDISPLAYING_P: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// get_named_terminal (DEV_TTY): the session's terminal is the
    /// controlling one.
    static DEV_TTY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How many SIGINTs or SIGQUITs arrived (deliver_interrupt_signal) since
/// the main thread's last process_pending_signals, which runs
/// handle_interrupt_signal once for each, as GNU's handler runs it once
/// per signal: a second with `quit-flag' still set is the emergency
/// escape.
static PENDING_INTERRUPTS: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// SIGWINCH arrived (handle_window_change_signal); dispnew.c's
/// do_pending_window_change takes it.
static WINDOW_CHANGED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The controlling terminal's input modes (tty_display_info's
/// flow_control and meta_key: 0 strips the 8th bit, 1 makes it Meta, 2
/// passes it through, 3 makes it Meta after decoding).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct TtyInputModes {
    pub(crate) flow_control: bool,
    pub(crate) meta_key: i32,
}

/// What the terminal's mode hook is asked to do.
#[derive(Clone, PartialEq, Eq, Debug)]
pub(crate) enum SysModes {
    /// reset_sys_modes: the terminal as Emacs found it.
    Reset,
    /// init_sys_modes: Emacs's modes, from the current input modes, SIGIO
    /// requested with `interrupt_input'.
    Init { interrupt_input: bool },
    /// keyboard.c:stuff_buffered_input: these bytes, then what was read
    /// ahead and not used, pushed into the terminal's input.
    Stuff(Vec<u8>),
    /// The terminal was updated: publish its reset_sys_modes again for a
    /// fatal signal (arm_emergency_reset).
    Refresh,
}

/// term.c's init_tty for the controlling terminal: its input modes and
/// the hook that applies and undoes them; None at delete_terminal.
pub(crate) fn set_tty_input_modes(
    modes: Option<TtyInputModes>,
    controlling: bool,
    hook: Option<SysModesHook>,
) {
    TTY_INPUT_MODES.set(modes);
    DEV_TTY.set(modes.is_some() && controlling);
    SYS_MODES_HOOK.with_borrow_mut(|slot| *slot = hook);
}

/// The controlling terminal's input modes, None without one.
pub(crate) fn tty_input_modes() -> Option<TtyInputModes> {
    TTY_INPUT_MODES.get()
}

fn run_sys_modes_hook(op: SysModes) {
    let hook = SYS_MODES_HOOK.with_borrow(Option::clone);
    if let Some(hook) = hook {
        hook(op);
    }
}

/// sysdep.c:reset_all_sys_modes.
pub(crate) fn reset_all_sys_modes() {
    run_sys_modes_hook(SysModes::Reset);
}

/// The most bytes the emergency reset keeps; reset_sys_modes's output for
/// a terminal is far smaller (a `tty-mode-reset-strings' longer than this
/// is cut short there).
#[cfg(unix)]
const EMERGENCY_RESET_BYTES: usize = 4096;

/// One published copy of the controlling terminal's reset_sys_modes, in
/// atomic words only, so that any thread may read it by its type.
#[cfg(unix)]
struct EmergencyResetSlot {
    fd: AtomicI32,
    length: AtomicUsize,
    bytes: [AtomicU8; EMERGENCY_RESET_BYTES],
    old_tty: AtomicTermios,
    has_old_tty: AtomicBool,
    old_flags: AtomicI32,
    inherited_pgroup: AtomicI32,
}

#[cfg(unix)]
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU8, AtomicUsize, Ordering::Relaxed};

/// An atomic word of termios's tcflag_t and speed_t, which are as wide
/// as each other on each host.
#[cfg(target_os = "macos")]
type AtomicTermiosWord = std::sync::atomic::AtomicU64;
#[cfg(all(unix, not(target_os = "macos")))]
type AtomicTermiosWord = std::sync::atomic::AtomicU32;

/// A termios field by field (a copy of its bytes would read its padding).
#[cfg(unix)]
struct AtomicTermios {
    /// c_iflag, c_oflag, c_cflag and c_lflag.
    flags: [AtomicTermiosWord; 4],
    #[cfg(target_os = "linux")]
    line: AtomicU8,
    cc: [AtomicU8; libc::NCCS],
    /// c_ispeed and c_ospeed.
    speeds: [AtomicTermiosWord; 2],
}

#[cfg(unix)]
impl AtomicTermios {
    const fn new() -> Self {
        Self {
            flags: [const { AtomicTermiosWord::new(0) }; 4],
            #[cfg(target_os = "linux")]
            line: AtomicU8::new(0),
            cc: [const { AtomicU8::new(0) }; libc::NCCS],
            speeds: [const { AtomicTermiosWord::new(0) }; 2],
        }
    }

    fn store(&self, tty: &libc::termios) {
        let flags = [tty.c_iflag, tty.c_oflag, tty.c_cflag, tty.c_lflag];
        for (word, flag) in self.flags.iter().zip(flags) {
            word.store(flag, Relaxed);
        }
        #[cfg(target_os = "linux")]
        self.line.store(tty.c_line, Relaxed);
        for (byte, cc) in self.cc.iter().zip(tty.c_cc) {
            byte.store(cc, Relaxed);
        }
        self.speeds[0].store(tty.c_ispeed, Relaxed);
        self.speeds[1].store(tty.c_ospeed, Relaxed);
    }

    /// The termios stored, into TTY (whose other bytes stay as they are).
    fn load(&self, tty: &mut libc::termios) {
        let [iflag, oflag, cflag, lflag] = &self.flags;
        tty.c_iflag = iflag.load(Relaxed);
        tty.c_oflag = oflag.load(Relaxed);
        tty.c_cflag = cflag.load(Relaxed);
        tty.c_lflag = lflag.load(Relaxed);
        #[cfg(target_os = "linux")]
        {
            tty.c_line = self.line.load(Relaxed);
        }
        for (cc, byte) in tty.c_cc.iter_mut().zip(&self.cc) {
            *cc = byte.load(Relaxed);
        }
        tty.c_ispeed = self.speeds[0].load(Relaxed);
        tty.c_ospeed = self.speeds[1].load(Relaxed);
    }
}

#[cfg(unix)]
impl EmergencyResetSlot {
    const fn new() -> Self {
        Self {
            fd: AtomicI32::new(-1),
            length: AtomicUsize::new(0),
            bytes: [const { AtomicU8::new(0) }; EMERGENCY_RESET_BYTES],
            old_tty: AtomicTermios::new(),
            has_old_tty: AtomicBool::new(false),
            old_flags: AtomicI32::new(0),
            inherited_pgroup: AtomicI32::new(0),
        }
    }
}

/// shut_down_emacs's reset_all_sys_modes for a fatal signal, which can
/// arrive on any thread and in the middle of anything (an allocation, a
/// borrow of the terminal's state): what reset_sys_modes would do as of
/// the terminal's last update, readable with no lock or allocation.  The
/// main thread fills the slot not published, then publishes it, so a
/// signal arriving mid-fill reads the previous copy whole.  Every word is
/// atomic, so the static is Sync by its type: the publication is what
/// keeps a reader's copy whole, not what keeps the reads defined.
#[cfg(unix)]
struct EmergencyReset {
    slots: [EmergencyResetSlot; 2],
    /// The slot to read: 0 or 1, or -1 while Emacs's modes are not in
    /// force.
    published: AtomicI32,
}

#[cfg(unix)]
static EMERGENCY_RESET: EmergencyReset = EmergencyReset {
    slots: [EmergencyResetSlot::new(), EmergencyResetSlot::new()],
    published: AtomicI32::new(-1),
};

/// The controlling terminal's state reset_sys_modes restores: its
/// descriptor FD, the bytes it writes (BYTES), the modes and descriptor
/// flags Emacs found, and init_foreground_group's inherited group (0 when
/// Emacs leads its own).
#[cfg(unix)]
pub(crate) struct ResetState<'a> {
    pub(crate) fd: libc::c_int,
    pub(crate) bytes: &'a [u8],
    pub(crate) old_tty: Option<libc::termios>,
    pub(crate) old_flags: libc::c_int,
    pub(crate) inherited_pgroup: libc::pid_t,
}

/// Publish STATE as what a fatal signal resets the terminal with; called
/// by the thread that runs Lisp when Emacs's modes take effect and at each
/// update.
#[cfg(unix)]
pub(crate) fn arm_emergency_reset(state: &ResetState<'_>) {
    use std::sync::atomic::Ordering;
    crate::lisp::runtime::ensure_held();
    let slot = if EMERGENCY_RESET.published.load(Ordering::Acquire) == 0 {
        1
    } else {
        0
    };
    // Only the runtime's holder fills slots, and SLOT is not the published
    // one, so no reader is reading it.
    let target = &EMERGENCY_RESET.slots[slot];
    let length = state.bytes.len().min(EMERGENCY_RESET_BYTES);
    for (byte, &value) in target.bytes.iter().zip(&state.bytes[..length]) {
        byte.store(value, Relaxed);
    }
    target.length.store(length, Relaxed);
    target.fd.store(state.fd, Relaxed);
    if let Some(old_tty) = &state.old_tty {
        target.old_tty.store(old_tty);
    }
    target.has_old_tty.store(state.old_tty.is_some(), Relaxed);
    target.old_flags.store(state.old_flags, Relaxed);
    target
        .inherited_pgroup
        .store(state.inherited_pgroup, Relaxed);
    EMERGENCY_RESET
        .published
        .store(slot as i32, Ordering::Release);
}

/// Emacs's modes are no longer in force (reset_sys_modes ran).
#[cfg(unix)]
pub(crate) fn disarm_emergency_reset() {
    EMERGENCY_RESET
        .published
        .store(-1, std::sync::atomic::Ordering::Release);
}

/// The fatal-signal reset_all_sys_modes: once, from any thread, with
/// async-signal-safe calls only (write, tcdrain, fcntl, tcsetattr,
/// setpgid, tcsetpgrp, pthread_sigmask).
#[cfg(unix)]
pub(crate) fn emergency_reset() {
    let slot = EMERGENCY_RESET
        .published
        .swap(-1, std::sync::atomic::Ordering::AcqRel);
    let Ok(slot) = usize::try_from(slot) else {
        return;
    };
    // The published slot is not written while it is published; taking it
    // unpublished makes this the only reset.
    let state = &EMERGENCY_RESET.slots[slot];
    let fd = state.fd.load(Relaxed);
    let old_flags = state.old_flags.load(Relaxed);
    let inherited_pgroup = state.inherited_pgroup.load(Relaxed);
    // SAFETY: the calls are async-signal-safe; FD is the terminal's open
    // descriptor and the buffers are this frame's.
    unsafe {
        // The bytes a stack buffer at a time, read with no allocation.
        let mut chunk = [0u8; 256];
        let length = state.length.load(Relaxed).min(EMERGENCY_RESET_BYTES);
        'write: for part in state.bytes[..length].chunks(chunk.len()) {
            for (byte, slot) in chunk.iter_mut().zip(part) {
                *byte = slot.load(Relaxed);
            }
            let mut rest = &chunk[..part.len()];
            while !rest.is_empty() {
                let written = libc::write(fd, rest.as_ptr().cast(), rest.len());
                if written < 0 {
                    if std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
                        continue;
                    }
                    break 'write;
                }
                rest = &rest[written as usize..];
            }
        }
        // last_os_error reads errno into a value, allocating nothing.
        let interrupted = || std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR);
        while libc::tcdrain(fd) != 0 && interrupted() {}
        libc::fcntl(fd, libc::F_SETFL, old_flags);
        if state.has_old_tty.load(Relaxed) {
            let mut old: libc::termios = std::mem::zeroed();
            state.old_tty.load(&mut old);
            while libc::tcsetattr(fd, libc::TCSADRAIN, &old) != 0 && interrupted() {}
        }
        // widen_foreground_group.
        if inherited_pgroup != 0 && libc::setpgid(0, inherited_pgroup) == 0 {
            let mut blocked: libc::sigset_t = std::mem::zeroed();
            let mut old: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut blocked);
            libc::sigaddset(&mut blocked, libc::SIGTTOU);
            libc::pthread_sigmask(libc::SIG_BLOCK, &blocked, &mut old);
            libc::tcsetpgrp(fd, inherited_pgroup);
            libc::pthread_sigmask(libc::SIG_SETMASK, &old, std::ptr::null_mut());
        }
    }
}

/// The terminal's latest update: what a fatal signal would reset with is
/// published again (its size and `tty-mode-reset-strings' may have
/// changed).
pub(crate) fn refresh_emergency_reset() {
    run_sys_modes_hook(SysModes::Refresh);
}

thread_local! {
    /// The VERASE the last init_sys_modes found, for `tty-erase-char'.
    static TTY_ERASE_CHAR: std::cell::Cell<Option<u8>> = const { std::cell::Cell::new(None) };
}

/// init_sys_modes's terminal VERASE: ERASE becomes `tty-erase-char'.
pub(crate) fn note_tty_erase_char(erase: Option<u8>) {
    TTY_ERASE_CHAR.set(erase);
}

/// sysdep.c:init_all_sys_modes, SIGIO requested with INTERRUPT_INPUT:
/// init_sys_modes sets `tty-erase-char' to nil, then (with a terminal)
/// to the terminal's VERASE.
pub(crate) fn init_all_sys_modes(interp: &mut Interpreter, interrupt_input: bool) {
    TTY_ERASE_CHAR.set(None);
    run_sys_modes_hook(SysModes::Init { interrupt_input });
    let erase = TTY_ERASE_CHAR
        .take()
        .map_or(Value::Nil, |erase| Value::Integer(i64::from(erase)));
    interp.set_c_variable("tty-erase-char", erase);
}

/// A change of the controlling terminal's input modes, as
/// Fset_output_flow_control and Fset_input_meta_mode make one:
/// reset_sys_modes, the new modes, init_sys_modes.  False without a
/// terminal session.
pub(crate) fn change_tty_input_modes(
    interp: &mut Interpreter,
    interrupt_input: bool,
    change: impl FnOnce(&mut TtyInputModes),
) -> bool {
    let Some(mut modes) = TTY_INPUT_MODES.get() else {
        return false;
    };
    let old = modes;
    change(&mut modes);
    if modes != old {
        reset_all_sys_modes();
        TTY_INPUT_MODES.set(Some(modes));
        init_all_sys_modes(interp, interrupt_input);
    }
    true
}

/// Fset_quit_char's store: QUIT kept in range of the terminal's meta mode,
/// between reset_sys_modes and init_sys_modes.
pub(crate) fn set_quit_char(interp: &mut Interpreter, quit: i64, interrupt_input: bool) {
    let mask = if TTY_INPUT_MODES
        .get()
        .is_some_and(|modes| modes.meta_key == 0)
    {
        0o177
    } else {
        0o377
    };
    reset_all_sys_modes();
    QUIT_CHAR.set(quit & mask);
    init_all_sys_modes(interp, interrupt_input);
}

/// get_named_terminal (DEV_TTY): a terminal session on the controlling
/// terminal, whose C-g is SIGINT.
pub(crate) fn dev_tty_terminal() -> bool {
    DEV_TTY.get()
}

/// deliver_interrupt_signal's handler for SIGINT and SIGQUIT: the main
/// thread's next quit check takes it.  Async-signal-safe.
pub(crate) fn note_interrupt_signal() {
    PENDING_INTERRUPTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    crate::lisp::primitives::atimer::note_pending_signal();
}

/// handle_window_change_signal's handler for SIGWINCH: the size is read
/// when do_pending_window_change takes it.  Async-signal-safe.
pub(crate) fn note_window_change_signal() {
    WINDOW_CHANGED.store(true, std::sync::atomic::Ordering::Relaxed);
    crate::lisp::primitives::atimer::note_pending_signal();
}

/// A SIGWINCH not yet taken (handle_window_change_signal's work, which
/// do_pending_window_change does outside the handler).
pub(crate) fn take_window_change_signal() -> bool {
    WINDOW_CHANGED.swap(false, std::sync::atomic::Ordering::Relaxed)
}

/// dispnew.c's frame_garbaged, taken by the redisplay that clears it.
pub(crate) fn take_frame_garbaged() -> bool {
    FRAME_GARBAGED.replace(false)
}

/// frame_garbaged = true: the next redisplay paints the whole frame.
pub(crate) fn set_frame_garbaged() {
    FRAME_GARBAGED.set(true);
}

/// xdisp.c's redisplaying_p.
pub(crate) fn redisplaying_p() -> bool {
    REDISPLAYING_P.get()
}

/// redisplay_internal's `record_unwind_protect_void (unwind_redisplay);
/// redisplaying_p = true;', as the redisplay starts.
pub(crate) fn begin_redisplay(interp: &mut Interpreter) {
    interp.record_unwind(crate::lisp::eval::UnwindAction::Redisplay);
    REDISPLAYING_P.set(true);
}

/// xdisp.c:unwind_redisplay.
pub(crate) fn unwind_redisplay() {
    REDISPLAYING_P.set(false);
}

/// Whether the frame awaits a whole redisplay.
pub(crate) fn frame_garbaged() -> bool {
    FRAME_GARBAGED.get()
}

/// keyboard.c:stuff_buffered_input: STUFFSTRING's bytes and a newline
/// (when it is a string), then what was read ahead, back as the
/// terminal's input for the shell; the keyboard buffer is emptied.
pub(crate) fn stuff_buffered_input(stuffstring: Option<&[u8]>) {
    let mut stuff = Vec::new();
    if let Some(bytes) = stuffstring {
        stuff.extend_from_slice(bytes);
        stuff.push(b'\n');
    }
    run_sys_modes_hook(SysModes::Stuff(stuff));
}

/// keyboard.c:handle_interrupt_signal for a SIGINT or SIGQUIT the main
/// thread takes: with no frame on the controlling terminal, `quit-flag'
/// `kill-emacs' (so the next quit check kills Emacs); otherwise
/// handle_interrupt.  A Lisp thread other than the main one leaves it
/// pending, as deliver_process_signal hands it to the main thread.
pub(crate) fn process_interrupt_signal(interp: &mut Interpreter, env: &mut Env) {
    if !interp.current_thread_is_main() {
        return;
    }
    let signals = PENDING_INTERRUPTS.swap(0, std::sync::atomic::Ordering::Relaxed);
    for _ in 0..signals {
        if !dev_tty_terminal() {
            interp.set_c_variable(
                "quit-flag",
                Value::Symbol(cached_symbol!("kill-emacs").symbol()),
            );
            continue;
        }
        handle_interrupt(interp, env, true);
    }
}

/// Whether a SIGINT awaits the main thread.
pub(crate) fn interrupt_signal_pending() -> bool {
    PENDING_INTERRUPTS.load(std::sync::atomic::Ordering::Relaxed) > 0
}

/// term.c's init_tty: the terminal's hooks, and add_keyboard_wait_descriptor
/// of its input descriptor; None deletes them (delete_terminal).
pub(crate) fn set_keyboard_terminal(terminal: Option<KeyboardTerminal>) {
    KEYBOARD_TERMINAL.with_borrow_mut(|slot| *slot = terminal);
    KEYBOARD_WAITING_THREAD.set(None);
}

/// The descriptors add_keyboard_wait_descriptor gave the select
/// (FOR_READ | KEYBOARD_FD): each terminal's input descriptor.
fn keyboard_descriptors(interp: &Interpreter) -> Vec<i32> {
    let mut fds: Vec<i32> = KEYBOARD_TERMINAL
        .with_borrow(|slot| slot.as_ref().and_then(|t| t.fd))
        .into_iter()
        .collect();
    #[cfg(unix)]
    fds.extend(interp.terminal_input_fds());
    #[cfg(not(unix))]
    let _ = interp;
    fds
}

/// The keyboard descriptors compute_input_wait_mask puts in a select for
/// THREAD: the terminals' input descriptors, unless another thread is
/// waiting on them, marked as THREAD's when MARK.
pub(crate) fn keyboard_wait_descriptors(
    interp: &Interpreter,
    thread: crate::lisp::eval::ThreadRef,
    mark: bool,
) -> Vec<i32> {
    if KEYBOARD_WAITING_THREAD
        .get()
        .is_some_and(|waiter| waiter != thread.identity())
    {
        return Vec::new();
    }
    let fds = keyboard_descriptors(interp);
    if mark && !fds.is_empty() {
        KEYBOARD_WAITING_THREAD.set(Some(thread.identity()));
    }
    fds
}

/// clear_waiting_thread_info for the keyboard descriptor.
pub(crate) fn clear_keyboard_waiting_thread(thread: crate::lisp::eval::ThreadRef) {
    if KEYBOARD_WAITING_THREAD.get() == Some(thread.identity()) {
        KEYBOARD_WAITING_THREAD.set(None);
    }
}

/// process.c's kbd_is_ours: a keyboard descriptor is being monitored by
/// THREAD (false when there is none, as in batch).
pub(crate) fn kbd_is_ours(interp: &Interpreter, thread: crate::lisp::eval::ThreadRef) -> bool {
    !keyboard_descriptors(interp).is_empty()
        && KEYBOARD_WAITING_THREAD.get() == Some(thread.identity())
}

/// keyboard.c:set_waiting_for_input: handle_interrupt may now throw back
/// to read_char, and a C-g it buffered before is thrown at once
/// (quit_throw_to_read_char (0)).  True when the wait ends so.
pub(crate) fn set_waiting_for_input(
    interp: &mut Interpreter,
    env: &mut Env,
) -> Result<bool, LispError> {
    WAITING_FOR_INPUT.set(true);
    if !interp.quit_flag_is_nil() {
        quit_throw_to_read_char(interp, env, false)?;
        return Ok(true);
    }
    Ok(false)
}

/// keyboard.c:clear_waiting_for_input.
pub(crate) fn clear_waiting_for_input() {
    WAITING_FOR_INPUT.set(false);
}

/// keyboard.c's waiting_for_input.
pub(crate) fn waiting_for_input() -> bool {
    WAITING_FOR_INPUT.get()
}

/// quit_throw_to_read_char (0), outside a signal handler.
pub(crate) fn quit_throw_to_read_char_outside_signal(
    interp: &mut Interpreter,
    env: &mut Env,
) -> Result<(), LispError> {
    quit_throw_to_read_char(interp, env, false)
}

/// Whether quit_throw_to_read_char was called since read_char last took
/// it: the read returns quit_char.
pub(crate) fn take_quit_thrown_to_read_char() -> bool {
    QUIT_THROWN_TO_READ_CHAR.replace(false)
}

/// keyboard.c:gobble_input: each terminal's read_socket_hook until it
/// reads nothing.  A tty's tty_read_avail_input stores with
/// kbd_buffer_store_event, no HOLD_QUIT, so its quit character is
/// handle_interrupt's as it is read.  Returns how many events were read.
pub(crate) fn gobble_input(interp: &mut Interpreter, env: &mut Env) -> i32 {
    let mut nread = 0;
    let read_socket_hook = KEYBOARD_TERMINAL.with_borrow(|slot| {
        slot.as_ref()
            .map(|terminal| std::rc::Rc::clone(&terminal.read_socket_hook))
    });
    if let Some(read_socket_hook) = read_socket_hook {
        let nr = loop {
            let nr = read_socket_hook(interp, env);
            if nr <= 0 {
                break nr;
            }
            nread += nr;
        };
        // -2, a non-transient error: the terminal device terminated, and
        // with it the last terminal, so Emacs ends as for SIGHUP
        // (terminate_due_to_signal (SIGHUP, 10)).
        if nr == -2 && super::request_fatal_signal(libc::SIGHUP) {
            crate::lisp::primitives::atimer::note_pending_signal();
        }
    }
    // The secondary terminals' tty_read_avail_input.
    if interp.service_terminal_input(env).unwrap_or(false) {
        nread += 1;
    }
    nread
}

/// keyboard.c:kbd_buffer_store_event (kbd_buffer_store_event_hold with no
/// HOLD_QUIT) for an event a terminal read: whether it goes into the
/// keyboard buffer.  The quit character is not stored but given to
/// handle_interrupt at once; any other input inside `while-no-input' sets
/// `quit-flag' to `throw-on-input'.
pub(crate) fn kbd_buffer_store_event(
    interp: &mut Interpreter,
    env: &mut Env,
    event: Option<&Value>,
) -> bool {
    if let Some(event) = event
        && *event == Value::Integer(quit_char())
    {
        handle_interrupt(interp, env, false);
        return false;
    }
    let throw_on_input = interp.throw_on_input_value();
    if !throw_on_input.is_nil() && !is_ignored_event(interp, event) {
        interp.set_c_variable("quit-flag", throw_on_input);
    }
    true
}

/// keyboard.c:is_ignored_event for a keyboard or mouse event: its kind
/// names no symbol, so it is ignored only when
/// `while-no-input-ignore-events' holds nil.
fn is_ignored_event(interp: &Interpreter, _event: Option<&Value>) -> bool {
    interp
        .symbol_value_key(cached_symbol!("while-no-input-ignore-events"))
        .and_then(|list| list.to_vec().ok())
        .is_some_and(|items| items.iter().any(Value::is_nil))
}

/// keyboard.c's quit_char (`set-quit-char', `set-input-mode''s QUIT),
/// C-g until changed.
pub(crate) fn quit_char() -> i64 {
    QUIT_CHAR.get()
}

/// keyboard.c:readable_events (no flags): the keyboard buffer holds an
/// event: a terminal's, a THREAD_EVENT `thread-signal' stored for the main
/// thread, or a user signal's (store_user_signal_events's, which
/// gobble_input stores).
pub(crate) fn readable_events(interp: &Interpreter) -> bool {
    terminal_buffer_nonempty()
        || special_events_pending(interp)
        || interp.keyboard_input.kbd_queue_has_data
}

/// The terminal's events in the keyboard buffer.
fn terminal_buffer_nonempty() -> bool {
    KEYBOARD_TERMINAL.with_borrow(|slot| slot.as_ref().is_some_and(|t| (t.buffer_nonempty)()))
}

/// The keyboard buffer's events that are no terminal's: a THREAD_EVENT
/// stored for the main thread, or a pending user signal's.
fn special_events_pending(interp: &Interpreter) -> bool {
    !interp.pending_thread_events.is_empty() || super::user_signals_pending()
}

/// keyboard.c:requeued_events_pending_p: an event in
/// `unread-command-events' (CONSP) or a non-nil
/// `unread-post-input-method-events' or `unread-input-method-events'.
pub(crate) fn requeued_events_pending_p(interp: &Interpreter) -> bool {
    unread_command_events_pending(interp)
        || [
            cached_symbol!("unread-post-input-method-events"),
            cached_symbol!("unread-input-method-events"),
        ]
        .into_iter()
        .any(|list| {
            interp
                .symbol_value_key(list)
                .is_some_and(|value| !value.is_nil())
        })
}

/// CONSP (Vunread_command_events): any value but a cons holds no event.
pub(crate) fn unread_command_events_pending(interp: &Interpreter) -> bool {
    interp
        .symbol_value_key(cached_symbol!("unread-command-events"))
        .is_some_and(|events| events.is_cons())
}

/// keyboard.c:get_input_pending: `quit-flag' set or an event in the
/// keyboard buffer, the timers run first with DO_TIMERS_NOW (whether one
/// ran is the second value).  Input read as it arrives (`interrupt_input',
/// SIGIO's) is all there is; otherwise gobble_input reads what is there.
pub(crate) fn get_input_pending(
    interp: &mut Interpreter,
    env: &mut Env,
    do_timers_now: bool,
) -> Result<(bool, bool), LispError> {
    let mut timers_ran = false;
    // First of all, have we already counted some input?  (readable_events
    // with READABLE_EVENTS_DO_TIMERS_NOW runs timer_check first.)
    let mut readable = |interp: &mut Interpreter, env: &mut Env| -> Result<bool, LispError> {
        if !interp.quit_flag_is_nil() {
            return Ok(true);
        }
        if do_timers_now {
            timers_ran |= interp.run_pending_timer_events(env)?;
        }
        Ok(readable_events(interp))
    };
    let mut pending = readable(interp, env)?;
    if !pending && !interp.input_interrupt_mode() {
        gobble_input(interp, env);
        pending = readable(interp, env)?;
    }
    if pending {
        note_redisplay_input_pending();
    }
    Ok((pending, timers_ran))
}

/// keyboard.c:detect_input_pending.
pub(crate) fn detect_input_pending(
    interp: &mut Interpreter,
    env: &mut Env,
) -> Result<bool, LispError> {
    Ok(get_input_pending(interp, env, false)?.0)
}

/// keyboard.c:detect_input_pending_run_timers: the timers run when no
/// input is pending, a redisplay after those that ran with DO_DISPLAY.
pub(crate) fn detect_input_pending_run_timers(
    interp: &mut Interpreter,
    env: &mut Env,
    do_display: bool,
) -> Result<bool, LispError> {
    if get_input_pending(interp, env, false)?.0 {
        return Ok(true);
    }
    let (pending, timers_ran) = get_input_pending(interp, env, true)?;
    if timers_ran && do_display {
        redisplay_preserve_echo_area(interp, env);
    }
    Ok(pending)
}

/// dispnew.c:sit_for: TIMEOUT seconds (an integer or a float, t for a
/// pass that does not wait) or until input is pending, at once nil when
/// input is pending (after the ripe timers) or a keyboard macro executes;
/// READING waits as a read of the keyboard would (READ_KBD -1), after
/// which the selected window's buffer is current again if it was before
/// (timers and process filters may have selected another window);
/// DISPLAY_OPTION 1 redisplays as timers and output arrive, 2 also
/// first.  t when it waited the whole time with no process output read
/// and no input pending.
pub(crate) fn sit_for(
    interp: &mut Interpreter,
    env: &mut Env,
    timeout: Value,
    reading: bool,
    display_option: u8,
) -> Result<bool, LispError> {
    use crate::lisp::primitives::processes::WAIT_READING_MAX;
    let do_display = display_option > 0;
    let selected_window_buffer = |interp: &Interpreter| {
        let window = interp.selected_window_ref().value();
        crate::lisp::primitives::window_buffer_id(interp, &window)
    };
    let curbuf_eq_winbuf = selected_window_buffer(interp) == Some(interp.current_buffer_id());
    swallow_events(interp, env, do_display)?;
    if detect_input_pending_run_timers(interp, env, do_display)?
        || interp
            .symbol_value_key(cached_symbol!("executing-kbd-macro"))
            .is_some_and(|value| value.is_truthy())
    {
        return Ok(false);
    }
    if display_option > 1 {
        redisplay_preserve_echo_area(interp, env);
    }
    let (sec, nsec) = match timeout.kind() {
        Kind::Integer(seconds) => {
            if seconds <= 0 {
                return Ok(true);
            }
            // min (sec, WAIT_READING_MAX): intmax_t's own maximum, so a
            // fixnum is never above it.
            (seconds, 0)
        }
        // integer_to_intmax fails: a bignum beyond intmax_t, a negative
        // one no wait, a positive one the longest.
        Kind::BigInteger(_) => {
            if super::call(interp, "natnump", &[timeout], env)?.is_nil() {
                return Ok(true);
            }
            (WAIT_READING_MAX, 0)
        }
        Kind::Float(seconds) => {
            let seconds = seconds.get();
            // ! (0 < seconds), a NaN included.
            if seconds.partial_cmp(&0.0) != Some(std::cmp::Ordering::Greater) {
                return Ok(true);
            }
            // min (t.tv_sec, WAIT_READING_MAX): that maximum is time_t's
            // own here, so the seconds are taken as they are.
            crate::lisp::primitives::processes::dtotimespec(seconds)
        }
        Kind::T => (0, 0),
        _ => return Err(LispError::WrongTypeArgument("numberp".into(), timeout)),
    };
    gobble_input(interp, env);
    let nbytes = crate::lisp::primitives::processes::wait_reading_process_output(
        interp,
        env,
        crate::lisp::primitives::processes::WaitRequest {
            time_limit: sec,
            nsecs: nsec,
            read_kbd: if reading { -1 } else { 1 },
            do_display,
            wait_proc: None,
            just_wait_proc: 0,
        },
    )?;
    if reading
        && curbuf_eq_winbuf
        && let Some(buffer) = selected_window_buffer(interp)
    {
        // Timers and process filters/sentinels may have changed the
        // selected window (e.g. in response to a connection from
        // emacsclient), in which case we should follow it.
        interp.set_current_buffer_id(buffer)?;
    }
    Ok(!(nbytes > 0 || detect_input_pending(interp, env)?))
}

/// keyboard.c:swallow_events: process_special_events (the selection
/// requests a terminal frame has none of), then get_input_pending with
/// the timers run, a redisplay after those that ran when no input came.
pub(crate) fn swallow_events(
    interp: &mut Interpreter,
    env: &mut Env,
    do_display: bool,
) -> Result<(), LispError> {
    let (pending, timers_ran) = get_input_pending(interp, env, true)?;
    if !pending && timers_ran && do_display {
        redisplay_preserve_echo_area(interp, env);
    }
    Ok(())
}

/// xdisp.c:redisplay_preserve_echo_area: the frontend's redisplay, with
/// the echo area's message kept (none without a frontend: batch).
pub(crate) fn redisplay_preserve_echo_area(interp: &mut Interpreter, env: &mut Env) {
    super::run_tty_frame_redraw(interp, env);
}

/// keyboard.c:handle_interrupt for a quit character a terminal read
/// (IN_SIGNAL_HANDLER false) or SIGINT's (true): request a quit, the
/// third request in a row giving up `inhibit-quit', and make a waiting
/// read_char return the quit character.
pub(crate) fn handle_interrupt(interp: &mut Interpreter, env: &mut Env, in_signal_handler: bool) {
    super::cancel_echoing(interp);
    if !interp.quit_flag_is_nil() && dev_tty_terminal() {
        // A quit not yet taken: the emergency escape.
        emergency_escape(interp, env, in_signal_handler);
    } else {
        // Request quit when it's safe.
        let count = if interp.quit_flag_is_nil() {
            1
        } else {
            FORCE_QUIT_COUNT.get() + 1
        };
        FORCE_QUIT_COUNT.set(count);
        if count == 3 {
            interp.set_c_variable("inhibit-quit", Value::Nil);
        }
        interp.set_c_variable("quit-flag", Value::T);
    }
    // Not while echo_now displays (`echoing'): it throws itself once the
    // echo is shown.
    if WAITING_FOR_INPUT.get() && !interp.keyboard_input.echoing {
        // `quit-flag' is t, so no `kill-emacs' to run.
        let _ = quit_throw_to_read_char(interp, env, in_signal_handler);
    }
}

/// handle_interrupt's emergency escape, for a C-g while `quit-flag' is
/// still set on the controlling terminal: the terminal's modes reset, the
/// job stopped (sys_suspend), and on its return the questions on the
/// standard streams, an auto-save and an abort offered; then the modes
/// again.
fn emergency_escape(interp: &mut Interpreter, env: &mut Env, in_signal_handler: bool) {
    #[cfg(unix)]
    {
        // Don't let a SIGINT interrupt the escape (in GNU's handler SIGINT
        // is already blocked; elsewhere stdout is flushed too).
        // SAFETY: the set is local and initialized by the calls.
        unsafe {
            let mut blocked: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut blocked);
            libc::sigaddset(&mut blocked, libc::SIGINT);
            libc::pthread_sigmask(libc::SIG_BLOCK, &blocked, std::ptr::null_mut());
        }
        if !in_signal_handler {
            let _ = std::io::Write::flush(&mut std::io::stdout());
        }
        reset_all_sys_modes();
        sys_suspend();
        write_stdout("Emacs is resuming after an emergency escape.\n");
        // A collection is never in progress where Lisp checks for quits.
        write_stdout("Auto-save? (y or n) ");
        let mut c = read_stdin();
        if matches!(c, Some(b'y' | b'Y')) {
            let _ =
                crate::lisp::primitives::file_io::do_auto_save(interp, env, Value::T, Value::Nil);
            write_stdout("Auto-save done\n");
        }
        while c.is_some_and(|c| c != b'\n') {
            c = read_stdin();
        }
        write_stdout("Abort (and dump core)? (y or n) ");
        c = read_stdin();
        if matches!(c, Some(b'y' | b'Y')) {
            std::process::abort();
        }
        while c.is_some_and(|c| c != b'\n') {
            c = read_stdin();
        }
        write_stdout("Continuing...\n");
        let interrupt_input = interp.input_interrupt_mode();
        init_all_sys_modes(interp, interrupt_input);
        // pthread_sigmask (SIG_SETMASK, &empty_mask, 0).
        // SAFETY: the set is local and initialized by the call.
        unsafe {
            let mut empty: libc::sigset_t = std::mem::zeroed();
            libc::sigemptyset(&mut empty);
            libc::pthread_sigmask(libc::SIG_SETMASK, &empty, std::ptr::null_mut());
        }
    }
    #[cfg(not(unix))]
    let _ = (interp, env, in_signal_handler);
}

/// sysdep.c:sys_suspend: the job stopped, as a shell's C-z stops it.
pub(crate) fn sys_suspend() {
    #[cfg(unix)]
    // SAFETY: kill has no memory preconditions.
    unsafe {
        libc::kill(0, libc::SIGTSTP);
    }
}

/// keyboard.c's write_stdout: MSG on the standard output, unbuffered.
#[cfg(unix)]
fn write_stdout(msg: &str) {
    // SAFETY: MSG is a live buffer of its length.
    unsafe {
        let _ = libc::write(libc::STDOUT_FILENO, msg.as_ptr().cast(), msg.len());
    }
}

/// keyboard.c's read_stdin: a byte of the standard input, unbuffered;
/// None at its end (where GNU's loops would read EOF without end).
#[cfg(unix)]
fn read_stdin() -> Option<u8> {
    let mut c = 0u8;
    // SAFETY: C is one writable byte.
    (unsafe { libc::read(libc::STDIN_FILENO, (&mut c as *mut u8).cast(), 1) } == 1).then_some(c)
}

/// keyboard.c:quit_throw_to_read_char: outside a signal handler a
/// `quit-flag' of `kill-emacs' kills Emacs; then no more waiting, no input
/// pending, `unread-command-events' emptied, and read_char's setjmp taken.
fn quit_throw_to_read_char(
    interp: &mut Interpreter,
    env: &mut Env,
    from_signal: bool,
) -> Result<(), LispError> {
    if !from_signal
        && interp
            .quit_flag_value()
            .is_key(cached_symbol!("kill-emacs"))
    {
        call(interp, "kill-emacs", &[Value::Nil, Value::Nil], env)?;
    }
    WAITING_FOR_INPUT.set(false);
    interp.set_symbol_value_key(cached_symbol!("unread-command-events"), Value::Nil);
    QUIT_THROWN_TO_READ_CHAR.set(true);
    Ok(())
}

/// What kbd_buffer_get_event's wait for input found.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum KbdWait {
    /// An event in the keyboard buffer, or one in `unread-command-events'.
    Ready,
    /// quit_throw_to_read_char: read_char returns the quit character.
    Quit,
    /// END_TIME passed with no input ("Finished waiting").
    TimedOut,
    /// A special event's binding ran (read_char's goto retry, or its -2
    /// when the binding left another buffer current).
    Special { buffer_changed: bool },
}

/// Set or clear the tty's showing_menu (term.c:read_menu_input).
pub(crate) fn set_tty_showing_menu(showing: bool) {
    TTY_SHOWING_MENU.set(showing);
}

/// read_char's exit: input_was_pending = input_pending, which
/// kbd_buffer_get_event left as readable_events (0).
pub(crate) fn note_input_was_pending(interp: &Interpreter) {
    INPUT_WAS_PENDING.set(readable_events(interp));
}

/// keyboard.c:record_auto_save: prevent another auto save till enough
/// input events come in.
pub(crate) fn record_auto_save(interp: &Interpreter) {
    LAST_AUTO_SAVE.set(num_nonmacro_input_events(interp));
}

fn num_nonmacro_input_events(interp: &Interpreter) -> i64 {
    interp
        .global_binding_value("num-nonmacro-input-events")
        .and_then(|value| value.as_integer().ok())
        .unwrap_or(0)
}

/// read_char's "If redisplay was requested" (COMMANDFLAG >= 0): the
/// events no one sees processed when input is pending, then redisplay
/// unless input is pending and either was pending already or
/// `redisplay-dont-pause' is nil, again while input that arrives during
/// a redisplay is all swallowed.
pub(crate) fn read_char_redisplay(
    interp: &mut Interpreter,
    env: &mut Env,
) -> Result<(), LispError> {
    // If there is pending input, process any events which are not
    // user-visible, such as X selection_request events.
    if detect_input_pending_run_timers(interp, env, false)? {
        // May clear input_pending.
        swallow_events(interp, env, false)?;
    }
    let dont_pause = interp
        .symbol_value_key(cached_symbol!("redisplay-dont-pause"))
        .is_some_and(|value| value.is_truthy());
    let mut input_pending = detect_input_pending(interp, env)?;
    // Redisplay if no pending input.
    while !(input_pending && (INPUT_WAS_PENDING.get() || !dont_pause)) {
        INPUT_WAS_PENDING.set(input_pending);
        REDISPLAY_INPUT_PENDING.set(Some(input_pending));
        if interp.menu.help_echo_showing_p
            && Some(interp.selected_window_ref()) != interp.minibuffer_window()
        {
            redisplay_preserve_echo_area(interp, env);
        } else {
            super::run_tty_frame_redraw(interp, env);
        }
        input_pending = REDISPLAY_INPUT_PENDING.take().unwrap_or(input_pending);
        if !input_pending {
            // Normal case: no input arrived during redisplay.
            break;
        }
        // Input arrived and pre-empted redisplay.  Process any events
        // which are not user-visible.
        swallow_events(interp, env, false)?;
        // If that cleared input_pending, try again to redisplay.
        input_pending = detect_input_pending(interp, env)?;
    }
    Ok(())
}

/// input_pending set by a detection during read_char's redisplay.
pub(crate) fn note_redisplay_input_pending() {
    REDISPLAY_INPUT_PENDING.with(|cell| {
        if cell.get().is_some() {
            cell.set(Some(true));
        }
    });
}

/// read_char's Fdo_auto_save argument: t with `auto-save-no-message'.
pub(crate) fn auto_save_no_message(interp: &Interpreter) -> Value {
    if interp
        .symbol_value_key(cached_symbol!("auto-save-no-message"))
        .is_some_and(|value| value.is_truthy())
    {
        Value::T
    } else {
        Value::Nil
    }
}

/// read_char's "Maybe auto save due to number of keystrokes" test:
/// `auto-save-interval' positive and more than it (and 20) input events
/// since the last auto-save.
pub(crate) fn keystroke_auto_save_due(interp: &Interpreter) -> bool {
    let interval = interp
        .symbol_value_key(cached_symbol!("auto-save-interval"))
        .and_then(|value| value.as_integer().ok())
        .unwrap_or(0);
    interval > 0 && num_nonmacro_input_events(interp) - LAST_AUTO_SAVE.get() > interval.max(20)
}

/// read_char's "Maybe autosave and/or garbage collect due to idleness":
/// with COMMANDFLAG neither 0 nor -2 and input events since the last
/// auto-save, an auto-save once `auto-save-timeout' seconds (scaled up
/// logarithmically for a large buffer) pass without input, then a
/// collection asked for if there is still none.
pub(crate) fn read_char_idle(
    interp: &mut Interpreter,
    env: &mut Env,
    commandflag: i32,
) -> Result<(), LispError> {
    // Slow down auto saves logarithmically in size of current buffer, and
    // garbage collect while we're at it.
    if Some(interp.selected_window_ref()) != interp.minibuffer_window() {
        LAST_NON_MINIBUF_SIZE.set(interp.buffer.borrow().size_total() as i64);
    }
    let mut buffer_size = (LAST_NON_MINIBUF_SIZE.get() >> 8) + 1;
    let mut delay_level: i64 = 0;
    while buffer_size > 64 {
        delay_level += 1;
        buffer_size -= buffer_size >> 2;
    }
    // delay_level is 4 for files under around 50k, 7 at 100k, 9 at 200k,
    // 11 at 300k, and 12 at 500k.  It is 15 at 1 meg.
    delay_level = delay_level.max(4);
    // Auto save if enough time goes by without input.
    let timeout = interp
        .symbol_value_key(cached_symbol!("auto-save-timeout"))
        .and_then(|value| match value.kind() {
            Kind::Integer(seconds) if seconds > 0 => Some(seconds),
            _ => None,
        });
    if commandflag != 0
        && commandflag != -2
        && num_nonmacro_input_events(interp) > LAST_AUTO_SAVE.get()
        && let Some(timeout) = timeout
    {
        const MOST_POSITIVE_FIXNUM: i64 = (1 << 61) - 1;
        let timeout = timeout.min(MOST_POSITIVE_FIXNUM / delay_level * 4);
        let timeout = delay_level * timeout / 4;
        let waited = sit_for(interp, env, Value::Integer(timeout), true, 1)?;
        if waited && !unread_command_events_pending(interp) {
            let no_message = auto_save_no_message(interp);
            crate::lisp::primitives::file_io::do_auto_save(interp, env, no_message, Value::Nil)?;
            super::run_tty_frame_redraw(interp, env);
        }
    }
    // If there is still no input available, ask for GC.
    if !detect_input_pending_run_timers(interp, env, false)? {
        crate::lisp::native_comp::maybe_gc(interp, env)?;
    }
    Ok(())
}

/// keyboard.c:kbd_buffer_get_event's loop "until there is input
/// available": an unread command event or a stored one ends it, a set
/// `quit-flag' is quit_throw_to_read_char, gobble_input reads what SIGIO
/// left, and the wait is wait_reading_process_output with READ_KBD -1
/// (DO_DISPLAY false while a tty menu shows) until END_TIME.
pub(crate) fn kbd_buffer_get_event_wait(
    interp: &mut Interpreter,
    env: &mut Env,
    end_time: Option<std::time::Instant>,
    do_display: bool,
) -> Result<KbdWait, LispError> {
    use crate::lisp::primitives::processes::{
        WAIT_READING_MAX, WaitRequest, wait_reading_process_output,
    };
    loop {
        // Break loop if there's an unread command event.
        if unread_command_events_pending(interp) {
            return Ok(KbdWait::Ready);
        }
        if terminal_buffer_nonempty() {
            return Ok(KbdWait::Ready);
        }
        // The buffer's user signal and thread events: read_char runs the
        // `special-event-map' binding of each and reads on (goto retry); one
        // the map does not bind is the read's, through
        // `unread-command-events'.
        if special_events_pending(interp) {
            // read_char's timer_stop_idle at non_reread, without END_TIME.
            if let Some(super::SpecialEvent::Ran { buffer_changed }) =
                super::run_one_special_event(interp, env, end_time.is_none())?
            {
                return Ok(KbdWait::Special { buffer_changed });
            }
            continue;
        }
        // If the quit flag is set, then read_char will return quit_char,
        // so that counts as "available input."
        if thrown_to_read_char(interp, env)? {
            return Ok(KbdWait::Quit);
        }
        // One way or another, wait until input is available; then, if
        // interrupt handlers have not read it, read it now (USABLE_SIGIO).
        gobble_input(interp, env);
        if terminal_buffer_nonempty() {
            return Ok(KbdWait::Ready);
        }
        if special_events_pending(interp) {
            continue;
        }
        let request = if let Some(end) = end_time {
            let now = std::time::Instant::now();
            if end <= now {
                return Ok(KbdWait::TimedOut);
            }
            let duration = end - now;
            WaitRequest {
                time_limit: i64::try_from(duration.as_secs()).unwrap_or(WAIT_READING_MAX),
                nsecs: i64::from(duration.subsec_nanos()),
                read_kbd: -1,
                do_display: true,
                wait_proc: None,
                just_wait_proc: 0,
            }
        } else {
            // When this TTY is displaying a menu, we must prevent any
            // redisplay, because we modify the frame's glyph matrix behind
            // the back of the display engine.
            let showing_menu = TTY_SHOWING_MENU.get()
                && crate::lisp::primitives::menu::frame_termcap_p(interp.selected_frame_value());
            WaitRequest {
                time_limit: 0,
                nsecs: 0,
                read_kbd: -1,
                do_display: do_display && !showing_menu,
                wait_proc: None,
                just_wait_proc: 0,
            }
        };
        wait_reading_process_output(interp, env, request)?;
        if take_quit_thrown_to_read_char() {
            return Ok(KbdWait::Quit);
        }
        if !interp.input_interrupt_mode() && !readable_events(interp) {
            gobble_input(interp, env);
        }
    }
}

/// read_char's setjmp for kbd_buffer_get_event's test of `quit-flag':
/// whether quit_throw_to_read_char ran, in handle_interrupt during the
/// wait or now (quit_throw_to_read_char (0)) for a set `quit-flag'.
fn thrown_to_read_char(interp: &mut Interpreter, env: &mut Env) -> Result<bool, LispError> {
    if take_quit_thrown_to_read_char() {
        return Ok(true);
    }
    if interp.quit_flag_is_nil() {
        return Ok(false);
    }
    quit_throw_to_read_char(interp, env, false)?;
    Ok(take_quit_thrown_to_read_char())
}

/// The runtime leaves this OS thread (`runtime::release_thread_state'):
/// the frontend's keyboard terminal and sys-modes hook go.
pub(crate) fn release_thread_state() {
    crate::lisp::runtime::release_local(&KEYBOARD_TERMINAL, |cell| {
        if let Ok(mut value) = cell.try_borrow_mut() {
            *value = None;
        }
    });
    crate::lisp::runtime::release_local(&SYS_MODES_HOOK, |cell| {
        if let Ok(mut value) = cell.try_borrow_mut() {
            *value = None;
        }
    });
}
