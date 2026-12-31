# instrument.py SCRATCH_WORKTREE: the review's instrumentation of a scratch copy of f2de64d2 (never the
# round's worktree).  One build, its behaviour chosen at run time by the environment variable RV_MODE, a
# sum of:
#   1    the native arm never declines for a collection (the log's control, one arm)
#   2    the subr arm never declines for a collection
#   4    the byte-code arm never declines for a collection
#   8    each arm compares the active trigger with the heap's of ACTIVE's runtime (the word, the
#        collector's address and both answers) and aborts with "RV-MISMATCH" when they differ
#   16   each arm that finds a collection due by the heap's test prints "RV-DUE arm N" on stderr
#   32   each arm whose ACTIVE is not the record ACTIVE_CALL names prints "RV-RECORD arm N"
#   64   publish_trigger leaves the active trigger word as it was (a stale word after a counter moves)
#   128  a thread switch puts back the trigger word it saved, not the collector's as it stands
#   256  the end of an active call puts back the trigger word saved at its start
#   512  publish_trigger never lowers the active trigger word (a stale higher word after the counter
#        falls, as by a threshold bound or set lower)
# With RV_MODE unset or 0 the arms answer as f2de64d2's.
import sys, re
root = sys.argv[1]
rt = root + '/src/lisp/native_comp/runtime.rs'
s = open(rt).read()
def sub1(old, new, count=1):
    global s
    assert s.count(old) == count, (old, s.count(old))
    s = s.replace(old, new)

# The arms.
sub1('''        || !unsafe { &*interpreter }.plain_bcall_entry()
        || !active_collection_cannot_be_due()
    {
        return None;
    }
    // SAFETY: the frame records the words' address and count, as GNU's''',
     '''        || !unsafe { &*interpreter }.plain_bcall_entry()
        || !rv_arm_cannot_be_due(active, 0)
    {
        return None;
    }
    // SAFETY: the frame records the words' address and count, as GNU's''')
sub1('''    if !unsafe { &*interpreter }.plain_bcall_entry() || !active_collection_cannot_be_due() {''',
     '''    if !unsafe { &*interpreter }.plain_bcall_entry() || !rv_arm_cannot_be_due(active, 1) {''')
sub1('''        || !unsafe { &*active.interpreter.get() }.plain_bcall_entry()
        || !active_collection_cannot_be_due()''',
     '''        || !unsafe { &*active.interpreter.get() }.plain_bcall_entry()
        || !rv_arm_cannot_be_due(active, 2)''')

# The helper, after active_collection_cannot_be_due.
sub1('''pub(crate) fn active_collection_cannot_be_due() -> bool {
    lisp_allocated_bytes() < ACTIVE_GC_TRIGGER.get()
}
''', '''pub(crate) fn active_collection_cannot_be_due() -> bool {
    lisp_allocated_bytes() < ACTIVE_GC_TRIGGER.get()
}

pub(crate) fn rv_mode() -> u32 {
    static MODE: std::sync::OnceLock<u32> = std::sync::OnceLock::new();
    *MODE.get_or_init(|| {
        std::env::var("RV_MODE")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    })
}

#[inline(never)]
fn rv_arm_cannot_be_due(active: &ActiveCall, arm: u32) -> bool {
    let by_active = active_collection_cannot_be_due();
    let mode = rv_mode();
    if mode == 0 {
        return by_active;
    }
    let heap = &unsafe { &*active.runtime }.heap;
    let by_heap = heap.collection_cannot_be_due();
    let trigger = ACTIVE_GC_TRIGGER.get();
    let heap_trigger = heap.gc.trigger_allocated_bytes;
    let same_gc = std::ptr::eq(ACTIVE_GC.get(), &raw const heap.gc);
    let same_record = std::ptr::eq(ACTIVE_CALL.get().cast_const(), std::ptr::from_ref(active));
    if mode & 8 != 0 && (trigger != heap_trigger || !same_gc || by_active != by_heap) {
        eprintln!(
            "RV-MISMATCH arm {arm} trigger {trigger} heap {heap_trigger} same_gc {same_gc} \\
             same_record {same_record} by_active {by_active} by_heap {by_heap} allocated {}",
            lisp_allocated_bytes()
        );
        std::process::abort();
    }
    if mode & 32 != 0 && !same_record {
        eprintln!("RV-RECORD arm {arm}");
    }
    if mode & 16 != 0 && !by_heap {
        eprintln!("RV-DUE arm {arm} trigger {heap_trigger}");
    }
    if mode & (1 << arm) != 0 {
        return true;
    }
    by_active
}
''')

# 64: publish_trigger leaves the word.
sub1('''        if std::ptr::eq(ACTIVE_GC.get(), self) {
            ACTIVE_GC_TRIGGER.set(self.trigger_allocated_bytes);
        }''', '''        if std::ptr::eq(ACTIVE_GC.get(), self)
            && rv_mode() & 64 == 0
            && (rv_mode() & 512 == 0 || self.trigger_allocated_bytes >= ACTIVE_GC_TRIGGER.get())
        {
            ACTIVE_GC_TRIGGER.set(self.trigger_allocated_bytes);
        }''')

# 256: the end of an active call puts back the word saved at its start.
sub1('''struct ActiveCallGuard {
    /// The call's record, whose `previous' is the active call again.
    record: *mut ActiveCall,
    previous_gc: ActiveGc,''', '''struct ActiveCallGuard {
    /// The call's record, whose `previous' is the active call again.
    record: *mut ActiveCall,
    rv_trigger: u64,
    previous_gc: ActiveGc,''')
sub1('''        ACTIVE_CALL.set(unsafe { (*self.record).previous });
        self.previous_gc.restore();''', '''        ACTIVE_CALL.set(unsafe { (*self.record).previous });
        if rv_mode() & 256 != 0 {
            ACTIVE_GC.set(self.previous_gc.0);
            ACTIVE_GC_TRIGGER.set(self.rv_trigger);
        } else {
            self.previous_gc.restore();
        }''')
sub1('''    // SAFETY: HEAP is the runtime's live heap.
    let previous_gc = ActiveGc::replace(unsafe { &raw const (*heap).gc });''', '''    let rv_trigger = ACTIVE_GC_TRIGGER.get();
    // SAFETY: HEAP is the runtime's live heap.
    let previous_gc = ActiveGc::replace(unsafe { &raw const (*heap).gc });''')
sub1('''    let _guard = ActiveCallGuard {
        record,
        previous_gc,''', '''    let _guard = ActiveCallGuard {
        record,
        rv_trigger,
        previous_gc,''')
open(rt, 'w').write(s)

# 128: a thread switch puts back the word it saved.
su = root + '/src/lisp/native_comp/runtime/suspension.rs'
s = open(su).read()
sub1('''struct SuspendedTlsGuard {
    active: *mut ActiveCall,
    gc: ActiveGc,''', '''struct SuspendedTlsGuard {
    active: *mut ActiveCall,
    rv_trigger: u64,
    gc: ActiveGc,''')
sub1('''        ACTIVE_CALL.set(self.active);
        self.gc.restore();''', '''        ACTIVE_CALL.set(self.active);
        if rv_mode() & 128 != 0 {
            ACTIVE_GC.set(self.gc.0);
            ACTIVE_GC_TRIGGER.set(self.rv_trigger);
        } else {
            self.gc.restore();
        }''')
sub1('''            let tls = SuspendedTlsGuard {
                active: ACTIVE_CALL.replace(std::ptr::null_mut()),
                gc: ActiveGc::replace(std::ptr::null()),''', '''            let tls = SuspendedTlsGuard {
                active: ACTIVE_CALL.replace(std::ptr::null_mut()),
                rv_trigger: ACTIVE_GC_TRIGGER.get(),
                gc: ActiveGc::replace(std::ptr::null()),''')
open(su, 'w').write(s)
print('instrumented', root)
