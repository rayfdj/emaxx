//! Native-code ABI shared by generated `.eln` files and the Rust runtime.
//!
//! The order of the live runtime subroutine table is part of the `.eln` ABI:
//! generated code addresses a primitive through its byte offset in that
//! table.  The table is built from Emaxx's native primitive registrations,
//! at the same C/Rust boundary where GNU's `defsubr` builds it.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NativeMaxArgs {
    Fixed(u16),
    Many,
    Unevalled,
}

/// A C primitive is a statically allocated GNU `Lisp_Subr`, not an
/// interned name or a per-interpreter native handle. The prefix is the
/// configured 64-bit `lisp.h` layout, including HAVE_NATIVE_COMP fields.
///
/// The Rust extension stores a string view of the same name bytes and
/// the Rust dispatch metadata. Neither is another mutable Lisp payload.
#[repr(C, align(8))]
pub(crate) struct NativeSubr {
    header: usize,
    pub(crate) function: SubrAddress,
    pub(crate) min_args: u16,
    max_args_word: i16,
    symbol_name: &'static u8,
    intspec: Option<&'static u8>,
    command_modes: usize,
    doc: isize,
    native_comp_u: usize,
    native_c_name: Option<&'static u8>,
    lambda_list: usize,
    native_type: usize,
    pub(crate) name: &'static str,
    index: u32,
    /// The native runtime's kind of this subr (`runtime::DirectSubr') plus
    /// one, 0 until first read.
    pub(crate) kind: std::sync::atomic::AtomicU8,
    facts: std::sync::OnceLock<crate::lisp::primitives::NameFacts>,
    /// `direct_entry's answer once its facts are known.
    direct: DirectPrimitiveWord,
    /// The direct entry of an ordinary subr (no word-level path) that
    /// takes its full arity, as the generated entry passes it: 0 until its
    /// first such call through `invoke_subr'.  A general entry calls the
    /// subr's constant entry (`runtime::call_fixed_subr'); this word is
    /// read by `invoke_subr' alone.
    full_arity_entry: DirectPrimitiveWord,
}

/// One word caching a direct entry: 0 until it is known, 1 when there is
/// none, else the address of the DirectPrimitive.  It is written by
/// `set', from a DirectPrimitive or None, and by nothing else but a test's
/// return of the word to 0 (`NativeSubr::forget_full_arity_entry' and
/// `forget_direct_entry');
/// neither marker is a function's address, so a word past 1 read from it
/// is a DirectPrimitive by construction: the one place its word becomes
/// the function again.
pub(crate) struct DirectPrimitiveWord(std::sync::atomic::AtomicUsize);

impl DirectPrimitiveWord {
    const fn new() -> Self {
        Self(std::sync::atomic::AtomicUsize::new(0))
    }

    /// None until `set'; then what it was set to.
    #[inline(always)]
    fn get(&self) -> Option<Option<crate::lisp::primitives::DirectPrimitive>> {
        match self.0.load(std::sync::atomic::Ordering::Relaxed) {
            0 => None,
            1 => Some(None),
            // SAFETY: a word past 1 was stored by `set' from a
            // DirectPrimitive, the type it is read back as.
            word => Some(Some(unsafe {
                std::mem::transmute::<usize, crate::lisp::primitives::DirectPrimitive>(word)
            })),
        }
    }

    #[inline(always)]
    fn set(&self, direct: Option<crate::lisp::primitives::DirectPrimitive>) {
        let word = direct.map_or(1, |direct| direct as usize);
        debug_assert!(
            word > 1 || direct.is_none(),
            "a function's address is past 1"
        );
        self.0.store(word, std::sync::atomic::Ordering::Relaxed);
    }
}

// lisp.h:struct Lisp_Subr on both supported HAVE_NATIVE_COMP targets.
const _: () = {
    assert!(std::mem::offset_of!(NativeSubr, header) == 0);
    assert!(std::mem::offset_of!(NativeSubr, function) == 8);
    assert!(std::mem::offset_of!(NativeSubr, min_args) == 16);
    assert!(std::mem::offset_of!(NativeSubr, max_args_word) == 18);
    assert!(std::mem::offset_of!(NativeSubr, symbol_name) == 24);
    assert!(std::mem::offset_of!(NativeSubr, intspec) == 32);
    assert!(std::mem::offset_of!(NativeSubr, command_modes) == 40);
    assert!(std::mem::offset_of!(NativeSubr, doc) == 48);
    assert!(std::mem::offset_of!(NativeSubr, native_comp_u) == 56);
    assert!(std::mem::offset_of!(NativeSubr, native_c_name) == 64);
    assert!(std::mem::offset_of!(NativeSubr, lambda_list) == 72);
    assert!(std::mem::offset_of!(NativeSubr, native_type) == 80);
    assert!(std::mem::offset_of!(NativeSubr, name) == 88);
};

/// lisp.h:Lisp_Subr's `function': the address of the subr's code, held as
/// dynlib.c's dynlib_function_ptr (`void (*) (void)'), a nullable
/// function pointer, which is Sync by its type and has the representation
/// the layout above and the .eln ABI read.  Only its address is taken
/// (`get'); call_word_target reads the member a call needs.  With it the
/// table is Sync by its fields' types: the C strings are references to
/// static bytes, the Lisp-valued prefix raw words (nil), and the dispatch
/// metadata atomics and OnceLock.
#[repr(transparent)]
pub(crate) struct SubrAddress(Option<unsafe extern "C" fn()>);

/// The address word read as a function pointer, as GNU's assignment of
/// dynlib_sym's `void *' to the union's member reads it.
union AddressWord {
    address: *const std::ffi::c_void,
    function: Option<unsafe extern "C" fn()>,
}

impl SubrAddress {
    const fn new(address: *const std::ffi::c_void) -> Self {
        // SAFETY: any address is a valid nullable function pointer value
        // (null is None), and this one is never called as this type: only
        // its address is taken back.
        Self(unsafe { AddressWord { address }.function })
    }

    /// The address, as the raw pointer's method of that name gives it to
    /// the generated table's `native_subr_address'.
    #[inline(always)]
    pub(crate) fn cast_mut(&self) -> *mut std::ffi::c_void {
        self.0.map_or(std::ptr::null_mut(), |function| {
            function as *mut std::ffi::c_void
        })
    }

    #[inline(always)]
    pub(crate) fn get(&self) -> *const std::ffi::c_void {
        self.cast_mut().cast_const()
    }
}

/// What a DEFUN's static Lisp_Subr initializer fixes of a subr (lisp.h's
/// DEFUN): its name, its arity, its C function and, here, its place in the
/// table, as constants with no interior mutability.  The generated table
/// writes each subr's name once, here; `native_subr_table' builds the
/// subrs from these, and each generated entry takes its body from its
/// subr's (`entry').
#[derive(Clone, Copy)]
pub(crate) struct SubrDefinition {
    name: &'static std::ffi::CStr,
    min_args: u16,
    max_args: NativeMaxArgs,
    function: *const std::ffi::c_void,
    index: u32,
}

impl SubrDefinition {
    pub(crate) const fn new(
        name: &'static std::ffi::CStr,
        min_args: u16,
        max_args: NativeMaxArgs,
        function: *const std::ffi::c_void,
        index: u32,
    ) -> Self {
        Self {
            name,
            min_args,
            max_args,
            function,
            index,
        }
    }

    /// The subr's body as a constant of its name (`subr_entry'): what
    /// DEFUN stores in the subr's `function' field.
    pub(crate) const fn entry(&self) -> Option<crate::lisp::primitives::DirectPrimitive> {
        match std::str::from_utf8(self.name.to_bytes()) {
            Ok(name) => crate::lisp::primitives::subr_entry(name),
            Err(_) => panic!("GNU subr names must be valid UTF-8"),
        }
    }
}

/// The subrs DEFINITIONS define, in their order: defsubr's table of the
/// DEFUNs' statics.
pub(crate) const fn native_subr_table<const N: usize>(
    definitions: &[SubrDefinition; N],
) -> [NativeSubr; N] {
    let mut table = [const { std::mem::MaybeUninit::<NativeSubr>::uninit() }; N];
    let mut index = 0;
    while index < N {
        let definition = definitions[index];
        table[index] = std::mem::MaybeUninit::new(NativeSubr::new(
            definition.name,
            definition.min_args,
            definition.max_args,
            definition.function,
            definition.index,
        ));
        index += 1;
    }
    // SAFETY: the loop initialized each of the N elements, and an array
    // of MaybeUninit<T> has the layout of the array of T.
    unsafe { std::ptr::read((&raw const table).cast::<[NativeSubr; N]>()) }
}

impl NativeSubr {
    pub(crate) const fn new(
        name: &'static std::ffi::CStr,
        min_args: u16,
        max_args: NativeMaxArgs,
        function: *const std::ffi::c_void,
        index: u32,
    ) -> Self {
        assert!(min_args <= i16::MAX as u16, "GNU subr minimum fits a short");
        if let NativeMaxArgs::Fixed(count) = max_args {
            assert!(count <= i16::MAX as u16, "GNU subr maximum fits a short");
        }
        let name_text = match std::str::from_utf8(name.to_bytes()) {
            Ok(text) => text,
            Err(_) => panic!("GNU subr names must be valid UTF-8"),
        };
        Self {
            header: (1_usize << 62) | (18 << 24),
            function: SubrAddress::new(function),
            min_args,
            max_args_word: match max_args {
                NativeMaxArgs::Fixed(count) => count as i16,
                NativeMaxArgs::Many => -2,
                NativeMaxArgs::Unevalled => -1,
            },
            symbol_name: &name.to_bytes_with_nul()[0],
            intspec: None,
            command_modes: 0,
            doc: 0,
            native_comp_u: 0,
            native_c_name: None,
            lambda_list: 0,
            native_type: 0,
            name: name_text,
            index,
            kind: std::sync::atomic::AtomicU8::new(0),
            facts: std::sync::OnceLock::new(),
            direct: DirectPrimitiveWord::new(),
            full_arity_entry: DirectPrimitiveWord::new(),
        }
    }

    /// `full_arity_entry' for a call of COUNT arguments: only a fixed
    /// subr's whole arity has one.
    #[inline(always)]
    pub(crate) fn full_arity_entry(
        &self,
        count: usize,
    ) -> Option<crate::lisp::primitives::DirectPrimitive> {
        // A MANY or UNEVALLED subr's negative maximum equals no count.
        self.full_arity_entry
            .get()
            .flatten()
            .filter(|_| count as isize == isize::from(self.max_args_word))
    }

    /// Whether the full-arity entry is recorded yet.
    #[cfg(test)]
    pub(crate) fn full_arity_entry_known(&self) -> bool {
        self.full_arity_entry.get().is_some()
    }

    /// The full-arity entry forgotten, the word as it is before the
    /// subr's first call, so that a test makes that call again: the calls
    /// after it record the entry anew.
    #[cfg(test)]
    pub(crate) fn forget_full_arity_entry(&self) {
        self.full_arity_entry
            .0
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the direct entry is resolved yet (`direct_entry').
    #[cfg(test)]
    pub(crate) fn direct_entry_known(&self) -> bool {
        self.direct.get().is_some()
    }

    /// The direct entry forgotten, the word as it is before the subr's
    /// first call, so that a test makes that call again: the next call
    /// through `call' resolves it anew.
    #[cfg(test)]
    pub(crate) fn forget_direct_entry(&self) {
        self.direct.0.store(0, std::sync::atomic::Ordering::Relaxed);
    }

    /// Remember DIRECT, the direct entry admitting COUNT arguments, as the
    /// full-arity entry when COUNT is this subr's whole fixed arity.
    #[inline]
    pub(crate) fn note_full_arity_entry(
        &self,
        count: usize,
        direct: crate::lisp::primitives::DirectPrimitive,
    ) {
        if count as isize == isize::from(self.max_args_word) {
            self.full_arity_entry.set(Some(direct));
        }
    }

    /// MAX_ARGS as the subr records it: a count, UNEVALLED (-1) or MANY
    /// (-2).
    #[inline(always)]
    pub(crate) fn max_args_word(&self) -> i16 {
        self.max_args_word
    }

    pub(crate) fn max_args(&self) -> NativeMaxArgs {
        match self.max_args_word {
            -2 => NativeMaxArgs::Many,
            -1 => NativeMaxArgs::Unevalled,
            count => NativeMaxArgs::Fixed(count as u16),
        }
    }

    pub(crate) fn facts(&'static self) -> &'static crate::lisp::primitives::NameFacts {
        self.facts
            .get_or_init(|| crate::lisp::primitives::compute_name_facts(self.name))
    }

    /// The function `call_with_facts_arity_checked' calls for this subr
    /// straight away (its facts' direct entry, for a builtin that is no
    /// special form), read from one word once the facts are known.
    #[inline(always)]
    pub(crate) fn direct_entry(&'static self) -> Option<crate::lisp::primitives::DirectPrimitive> {
        match self.direct.get() {
            None => self.direct_entry_slow(),
            Some(direct) => direct,
        }
    }

    /// eval.c:funcall_subr for ARGS: the direct entry when their count lies
    /// in the subr's range, read from its own arity words; a count outside
    /// it funcall_subr's error, and any other case through the name's facts
    /// (`call_by_facts').
    #[inline(always)]
    pub(crate) fn call(
        &'static self,
        interp: &mut crate::lisp::eval::Interpreter,
        args: &[crate::lisp::types::Value],
        env: &mut crate::lisp::types::Env,
    ) -> Result<crate::lisp::types::Value, crate::lisp::types::LispError> {
        match self.direct_admitting(args.len()) {
            Some(direct) => direct(interp, args, env),
            None => self.call_by_facts(interp, args, env),
        }
    }

    /// The direct entry when the subr has one and COUNT arguments lie in
    /// its range, read from its own arity words.
    #[inline(always)]
    pub(crate) fn direct_admitting(
        &'static self,
        count: usize,
    ) -> Option<crate::lisp::primitives::DirectPrimitive> {
        let maximum = self.max_args_word;
        self.direct_entry().filter(|_| {
            count >= usize::from(self.min_args) && (maximum < 0 || count <= maximum as usize)
        })
    }

    /// `direct_admitting' without resolving an entry not yet looked up,
    /// which answers None: a call that must not make one.
    #[inline(always)]
    pub(crate) fn resolved_direct_admitting(
        &'static self,
        count: usize,
    ) -> Option<crate::lisp::primitives::DirectPrimitive> {
        let maximum = self.max_args_word;
        self.direct.get().flatten().filter(|_| {
            count >= usize::from(self.min_args) && (maximum < 0 || count <= maximum as usize)
        })
    }

    /// `call' of a subr with no direct entry, or of ARGS outside its range:
    /// a count outside the range of a subr that evaluates its arguments is
    /// funcall_subr's error, which names the subr itself and the count;
    /// any other call goes through the name's facts.  Out of line so that
    /// the direct call's callers keep their registers.
    #[inline(never)]
    fn call_by_facts(
        &'static self,
        interp: &mut crate::lisp::eval::Interpreter,
        args: &[crate::lisp::types::Value],
        env: &mut crate::lisp::types::Env,
    ) -> Result<crate::lisp::types::Value, crate::lisp::types::LispError> {
        let count = args.len();
        let maximum = self.max_args_word;
        if maximum != -1
            && (count < usize::from(self.min_args)
                || usize::try_from(maximum).is_ok_and(|maximum| count > maximum))
        {
            // eval.c:funcall_subr: xsignal2 (Qwrong_number_of_arguments,
            // fun, make_fixnum (numargs)), FUN the subr.
            return Err(crate::lisp::types::LispError::SignalValue(
                crate::lisp::types::Value::list([
                    crate::lisp::types::Value::symbol("wrong-number-of-arguments"),
                    crate::lisp::types::Value::BuiltinFunc(BuiltinRef::from_subr(self)),
                    crate::lisp::types::Value::Integer(
                        i64::try_from(count).expect("a count fits a fixnum"),
                    ),
                ]),
            ));
        }
        crate::lisp::primitives::call_with_facts(interp, self.name, self.facts(), args, env)
    }

    #[cold]
    #[inline(never)]
    fn direct_entry_slow(&'static self) -> Option<crate::lisp::primitives::DirectPrimitive> {
        let direct = self.facts().ordinary_direct();
        self.direct.set(direct);
        direct
    }
}

/// The address of a registered, immutable C primitive. Ordinary calls
/// carry this reference, so resolving a subr never reconstructs its name
/// or consults the native runtime's object-handle maps.
#[derive(Clone, Copy)]
pub struct BuiltinRef(&'static NativeSubr);

impl BuiltinRef {
    pub(crate) fn from_subr(subr: &'static NativeSubr) -> Self {
        Self(subr)
    }

    /// # Safety
    /// ADDRESS names a registered static NativeSubr, for the process lifetime.
    pub(crate) unsafe fn from_raw(address: usize) -> Self {
        Self(unsafe { &*(address as *const NativeSubr) })
    }

    pub(crate) fn identity_ptr(self) -> usize {
        std::ptr::from_ref(self.0) as usize
    }

    pub(crate) fn id(self) -> u32 {
        self.0.index
    }

    pub fn as_str(self) -> &'static str {
        self.0.name
    }

    pub(crate) fn descriptor(self) -> &'static NativeSubr {
        self.0
    }

    pub(crate) fn facts(self) -> &'static crate::lisp::primitives::NameFacts {
        self.0.facts()
    }

    pub(crate) fn arity_value(self) -> crate::lisp::types::Value {
        use crate::lisp::types::Value;
        let maximum = match self.0.max_args() {
            NativeMaxArgs::Fixed(count) => Value::Integer(i64::from(count)),
            NativeMaxArgs::Many => Value::symbol("many"),
            NativeMaxArgs::Unevalled => Value::symbol("unevalled"),
        };
        Value::cons(Value::Integer(i64::from(self.0.min_args)), maximum)
    }
}

impl std::ops::Deref for BuiltinRef {
    type Target = str;

    fn deref(&self) -> &str {
        self.0.name
    }
}

impl std::fmt::Display for BuiltinRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.name.fmt(formatter)
    }
}

impl std::fmt::Debug for BuiltinRef {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("BuiltinRef")
            .field(&self.0.name)
            .finish()
    }
}

impl PartialEq for BuiltinRef {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self.0, other.0)
    }
}

impl Eq for BuiltinRef {}

impl PartialEq<str> for BuiltinRef {
    fn eq(&self, other: &str) -> bool {
        self.0.name == other
    }
}

impl PartialEq<&str> for BuiltinRef {
    fn eq(&self, other: &&str) -> bool {
        self.0.name == *other
    }
}

impl From<&str> for BuiltinRef {
    fn from(name: &str) -> Self {
        find_builtin(name).expect("a builtin value names a registered GNU C subr")
    }
}

impl From<String> for BuiltinRef {
    fn from(name: String) -> Self {
        Self::from(name.as_str())
    }
}

/// The subr named NAME: the first of that name in the table, through an
/// index built on first use (the table is in defsubr order), or one of
/// alloc.c's own watchers.
pub(crate) fn find_builtin(name: &str) -> Option<BuiltinRef> {
    static BY_NAME: std::sync::OnceLock<
        std::collections::HashMap<&'static str, u16, crate::lisp::primitives::FnvBuildHasher>,
    > = std::sync::OnceLock::new();
    let subrs = native_subrs();
    let index = BY_NAME.get_or_init(|| {
        let mut index =
            std::collections::HashMap::with_capacity_and_hasher(subrs.len(), Default::default());
        for (position, subr) in subrs.iter().enumerate() {
            index
                .entry(subr.name)
                .or_insert(u16::try_from(position).expect("the subr table fits a u16"));
        }
        index
    });
    index
        .get(name)
        .map(|&position| BuiltinRef(&subrs[usize::from(position)]))
        .or_else(|| {
            C_VARIABLE_WATCHERS
                .iter()
                .find(|subr| subr.name == name)
                .map(BuiltinRef)
        })
}

/// Checked external-word decoding: validate the allocation start without
/// dereferencing arbitrary pointers or inventing an identity registry.
pub(crate) fn builtin_at_address(address: usize) -> Option<BuiltinRef> {
    let in_table = |subrs: &'static [NativeSubr]| {
        let offset = address.checked_sub(subrs.as_ptr() as usize)?;
        let size = std::mem::size_of::<NativeSubr>();
        if !offset.is_multiple_of(size) {
            return None;
        }
        subrs.get(offset / size).map(BuiltinRef)
    };
    in_table(native_subrs()).or_else(|| in_table(&C_VARIABLE_WATCHERS))
}

pub(crate) fn native_subrs() -> &'static [NativeSubr] {
    &super::generated_native_subrs::NATIVE_SUBRS
}

/// eval.c's Sbacktrace_eval, the subr object `backtrace-eval' holds: its
/// entry in the table, whose address is known when the program is linked.
#[inline(always)]
pub(crate) fn backtrace_eval_subr() -> BuiltinRef {
    use super::generated_native_subrs::{NATIVE_SUBRS, SBACKTRACE_EVAL};
    BuiltinRef(&NATIVE_SUBRS[SBACKTRACE_EVAL])
}

/// alloc.c's watchers of `gc-cons-threshold' and `gc-cons-percentage':
/// subrs syms_of_alloc makes for itself, under no symbol and outside the
/// defsubr table (whose order is the .eln ABI's).  Each bumps
/// consing_until_gc for the store it is told of.
pub(crate) static C_VARIABLE_WATCHERS: [NativeSubr; 2] = [
    NativeSubr::new(
        c"watch_gc_cons_threshold",
        4,
        NativeMaxArgs::Fixed(4),
        watch_gc_cons_threshold_entry as *const std::ffi::c_void,
        u32::MAX - 1,
    ),
    NativeSubr::new(
        c"watch_gc_cons_percentage",
        4,
        NativeMaxArgs::Fixed(4),
        watch_gc_cons_percentage_entry as *const std::ffi::c_void,
        u32::MAX,
    ),
];

extern "C" fn watch_gc_cons_threshold_entry(
    symbol: super::runtime::NativeWord,
    newval: super::runtime::NativeWord,
    operation: super::runtime::NativeWord,
    place: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::invoke_subr_object(&C_VARIABLE_WATCHERS[0], &[symbol, newval, operation, place])
}

extern "C" fn watch_gc_cons_percentage_entry(
    symbol: super::runtime::NativeWord,
    newval: super::runtime::NativeWord,
    operation: super::runtime::NativeWord,
    place: super::runtime::NativeWord,
) -> super::runtime::NativeWord {
    super::runtime::invoke_subr_object(&C_VARIABLE_WATCHERS[1], &[symbol, newval, operation, place])
}

pub(crate) const LISP_CONS_SIZE: usize = 2 * std::mem::size_of::<usize>();

// Layout facts generated code observes about GNU's `sys_jmp_buf`,
// `struct handler`, and `struct thread_state`.  `comp.c` treats the jmp
// buffer as opaque bytes, but its size fixes the handler layout embedded in
// every `.eln`, so each supported target carries values measured from the
// pinned GNU reference build for that target (`sizeof`/`offsetof` against
// its configured `lisp.h` and `thread.h`), never derived by hand.
//
// `struct handler` and `struct thread_state` change with the reference
// build's configuration: for example `HAVE_X_WINDOWS` appends an
// `x_error_handler_depth` field to the handler.  The numbers below therefore
// belong to the same pinned configuration as the generated subroutine table.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const SYS_JMP_BUF_SIZE: usize = 192;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const HANDLER_VALUE_OFFSET: usize = 24;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const HANDLER_NEXT_OFFSET: usize = 32;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const HANDLER_JMP_OFFSET: usize = 60;
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const HANDLER_SIZE: usize = 304;
// The exact trailing pad passed by the pinned Darwin/arm64 comp.o is 408
// bytes: 96 bytes before m_handlerlist + one pointer + 408 = 512.  The total
// is part of libgccjit's type graph even though generated code accesses only
// m_handlerlist, so an approximate opaque tail would change the artifact.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const THREAD_STATE_SIZE: usize = 512;
// puresize.h PURESIZE, which comp.c's PURE_P check compares an object's
// distance from `pure' against: BASE_PURESIZE (3400000 plus the
// configuration's SYSTEM_PURESIZE_EXTRA, 200000 on Darwin/NS) times
// PURESIZE_RATIO 10/6 on 64-bit hosts, times 12/10 only under
// ENABLE_CHECKING.  The immediate lands in every `.eln', so it is measured
// from the pinned reference build's headers like the layout constants.
#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
pub(crate) const PURESIZE: i64 = 6_000_000;

// glibc's x86-64 `jmp_buf` is 200 bytes; the pinned X11/GTK reference build
// defines `HAVE_X_WINDOWS`, so `struct handler` ends with
// `x_error_handler_depth` and pads to 304 bytes, and `struct thread_state`
// is 520 bytes with `m_handlerlist` at 96.
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const SYS_JMP_BUF_SIZE: usize = 200;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const HANDLER_VALUE_OFFSET: usize = 24;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const HANDLER_NEXT_OFFSET: usize = 32;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const HANDLER_JMP_OFFSET: usize = 64;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const HANDLER_SIZE: usize = 304;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const THREAD_STATE_SIZE: usize = 520;
// The pinned Linux reference build has no SYSTEM_PURESIZE_EXTRA and no
// ENABLE_CHECKING: 3400000 * 10 / 6 = 5666666 (measured from its
// puresize.h with its own compiler flags; the Darwin 6000000 produced a
// three-byte `cmp' immediate difference in every Linux `.eln' with a
// PURE_P check, comp-tests.el's `setcar' first).
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(crate) const PURESIZE: i64 = 5_666_666;

#[cfg(not(any(
    all(target_os = "macos", target_arch = "aarch64"),
    all(target_os = "linux", target_arch = "x86_64")
)))]
compile_error!(
    "native compilation needs measured GNU ABI layout constants and a generated subroutine table for this target"
);

// `m_handlerlist` follows the vector header, eight Lisp_Object fields, two
// stack pointers, and the catch-list pointer in GNU's `struct thread_state`
// on every supported 64-bit target.
pub(crate) const THREAD_HANDLERLIST_OFFSET: usize = 96;

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    // The pinned reference build's `(length comp-subr-list)` for each
    // supported target.
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    const PINNED_SUBR_COUNT: usize = 1_445;
    // The pinned Linux oracle (--with-x-toolkit=no, no dbus) registers
    // 1455 subroutines; the gtk3/cairo/dbus build the table first came
    // from had 1467.
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    const PINNED_SUBR_COUNT: usize = 1_455;

    #[test]
    fn generated_native_subr_table_has_the_pinned_gnu_registration_order() {
        let subrs = native_subrs();
        assert_eq!(subrs.len(), PINNED_SUBR_COUNT);
        assert_eq!(subrs[0].name, "json-parse-buffer");
        let add1 = subrs
            .iter()
            .position(|subr| subr.name == "1+")
            .expect("data.c registers 1+");
        assert_eq!(
            subrs
                .last()
                .expect("native subroutine table is nonempty")
                .name,
            "internal-make-lisp-face"
        );
        assert_eq!(subrs[add1].min_args, 1);
        assert_eq!(subrs[add1].max_args(), NativeMaxArgs::Fixed(1));

        let unique = subrs.iter().map(|subr| subr.name).collect::<HashSet<_>>();
        assert_eq!(unique.len(), subrs.len());
    }

    // The generator's index of eval.c's Sbacktrace_eval names that subr's
    // entry: the object the name finds, the one the evaluator's word
    // compare takes for it and no other subr.
    #[test]
    fn the_generated_sbacktrace_eval_is_backtrace_eval_s_entry() {
        let subr = backtrace_eval_subr();
        assert_eq!(subr.as_str(), "backtrace-eval");
        assert!(find_builtin("backtrace-eval") == Some(subr));
        assert!(crate::lisp::eval::is_backtrace_eval(
            crate::lisp::types::Value::BuiltinFunc(subr)
        ));
        let eval = find_builtin("eval").expect("eval.c registers eval");
        assert!(eval != subr);
        assert!(!crate::lisp::eval::is_backtrace_eval(
            crate::lisp::types::Value::BuiltinFunc(eval)
        ));
    }

    /// The subroutines one generated table lists, from its text: each
    /// name with its arity (its minimum and its maximum) and its entry.
    /// An entry is the runtime function the table names, or the wrapper
    /// the file defines for it: that wrapper's signature and body with its
    /// index left out and the formatter's layout removed.
    fn generated_table_entries(
        file: &str,
    ) -> std::collections::HashMap<String, (u16, String, String)> {
        let path = format!("{}/src/lisp/native_comp/{file}", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(&path).expect("read a generated subr table");
        let compact = |text: &str| {
            text.split_whitespace()
                .collect::<String>()
                .replace(",)", ")")
        };

        let mut wrappers = std::collections::HashMap::new();
        let wrapper = regex::Regex::new(
            r#"(?s)((?:unsafe )?extern "C" fn) native_subr_(\d{4,})\((.*?)\) -> super::runtime::NativeWord \{(.*?)\n\}"#,
        )
        .expect("compile the wrapper pattern");
        for capture in wrapper.captures_iter(&text) {
            let index = capture[2].parse::<usize>().expect("a wrapper's index");
            let parameters = compact(&capture[3]);
            let body = compact(&capture[4])
                .replace(&format!("({index},"), "(INDEX,")
                .replace(&format!("[{index}]"), "[INDEX]");
            let previous = wrappers.insert(
                index,
                (
                    parameters.trim_end_matches(',').to_owned(),
                    format!("{} {body}", &capture[1]),
                ),
            );
            assert!(previous.is_none(), "{file} defines wrapper {index} once");
        }

        let mut entries = std::collections::HashMap::new();
        let entry = regex::Regex::new(
            r#"SubrDefinition::new\(\s*c"([^"]*)",\s*(\d+),\s*NativeMaxArgs::(Many|Unevalled|Fixed\(\d+\)),\s*(\S+) as \*const std::ffi::c_void,\s*(\d+),?\s*\)"#,
        )
        .expect("compile the entry pattern");
        let word = "super::runtime::NativeWord";
        let mut wrapped = 0;
        for (position, capture) in entry.captures_iter(&text).enumerate() {
            let (name, max_args, target) = (&capture[1], &capture[3], &capture[4]);
            let min_args = capture[2].parse::<u16>().expect("a minimum");
            assert_eq!(capture[5].parse::<usize>().ok(), Some(position), "{name}");
            let shape = if target.starts_with("super::runtime::") {
                target.to_owned()
            } else {
                assert_eq!(target, format!("native_subr_{position:04}"), "{name}");
                let (parameters, body) = wrappers
                    .get(&position)
                    .unwrap_or_else(|| panic!("{file} defines {name}'s wrapper"));
                // As many parameters as the subroutine has arguments.
                let expected = match max_args {
                    "Many" => format!("nargs:isize,args:*const{word}"),
                    "Unevalled" => format!("args:{word}"),
                    fixed => {
                        let count = fixed["Fixed(".len()..fixed.len() - 1]
                            .parse::<usize>()
                            .expect("a fixed arity");
                        (0..count)
                            .map(|argument| format!("arg_{argument}:{word}"))
                            .collect::<Vec<_>>()
                            .join(",")
                    }
                };
                assert_eq!(*parameters, expected, "{file}: {name}'s wrapper");
                wrapped += 1;
                body.clone()
            };
            let previous = entries.insert(name.to_owned(), (min_args, max_args.to_owned(), shape));
            assert!(previous.is_none(), "{file} lists {name} once");
        }
        assert_eq!(wrapped, wrappers.len(), "{file}: a wrapper for each use");
        assert!(
            text.contains(&format!("[SubrDefinition; {}]", entries.len())),
            "{file} declares as many entries as it lists"
        );
        entries
    }

    /// Each subr's entry as a constant of its name (`subr_entry', the
    /// generated entries' constant, lisp.h's DEFUN static) is the body its
    /// facts resolve at run time (`NameFacts::ordinary_direct', the
    /// `direct' word's), the same function or none for both.
    #[test]
    fn each_subr_s_constant_entry_is_the_one_its_facts_resolve() {
        let mut entries = 0;
        let mut none = Vec::new();
        for subr in native_subrs() {
            let constant = crate::lisp::primitives::subr_entry(subr.name);
            match (constant, subr.facts().ordinary_direct()) {
                (Some(constant), Some(resolved)) => {
                    assert!(
                        std::ptr::fn_addr_eq(constant, resolved),
                        "{}: the constant entry is another function than its facts'",
                        subr.name
                    );
                    entries += 1;
                }
                (None, None) => none.push(subr.name),
                (constant, resolved) => panic!(
                    "{}: a constant entry {}, one its facts resolve {}",
                    subr.name,
                    constant.is_some(),
                    resolved.is_some()
                ),
            }
        }
        // UNEVALLED subrs (special forms) and fileio.c's operations, whose
        // handler search precedes the body, have none.
        for name in ["if", "setq", "quote", "file-name-directory", "write-region"] {
            assert!(none.contains(&name), "{name}");
        }
        for name in [
            "symbol-name",
            "delq",
            "assoc",
            "char-table-p",
            "logand",
            "1+",
        ] {
            assert!(!none.contains(&name), "{name}");
        }
        // The pinned Linux table: 21 special forms, 45 file-name
        // operations and `frame-windows-min-size' have none.
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        assert_eq!((entries, none.len()), (1_388, 67));
    }

    // Only one table is compiled into a build, and nothing regenerates the
    // other from its reference tree, so their texts are compared: the
    // generator's choice of an entry is by name, the same for both.
    #[test]
    fn generated_native_subr_tables_give_a_shared_name_the_same_entry() {
        let linux = generated_table_entries("generated_native_subrs_x86_64_unknown_linux_gnu.rs");
        let darwin = generated_table_entries("generated_native_subrs_aarch64_apple_darwin.rs");
        let mut shared = 0;
        for (name, entry) in &linux {
            if let Some(other) = darwin.get(name) {
                assert_eq!(entry, other, "{name}");
                shared += 1;
            }
        }
        // The names the two pinned builds have in common.
        assert_eq!((linux.len(), darwin.len(), shared), (1_455, 1_445, 1_412));
    }

    const GENERATED_TABLES: [&str; 2] = [
        "generated_native_subrs_x86_64_unknown_linux_gnu.rs",
        "generated_native_subrs_aarch64_apple_darwin.rs",
    ];

    /// The subrs native code's calls answer on paths of their own (the
    /// word-level ones of data.c, fns.c, eval.c and alloc.c, the
    /// comparison and arithmetic drivers, the mapping, member and
    /// variable entries): each is listed once in each table, with an entry
    /// of its own, the runtime's function for it or a wrapper passing its
    /// arguments to one, never the general entry (`call_fixed_subr',
    /// `call_many_subr') nor the subr's own path out of line
    /// (`invoke_subr', `invoke_subr_many').
    #[test]
    fn each_subr_with_a_path_of_its_own_has_an_entry_of_its_own() {
        const OWN_PATHS: [&str; 46] = [
            "funcall",
            "<",
            ">",
            "<=",
            ">=",
            "=",
            "+",
            "-",
            "cons",
            "eq",
            "null",
            "consp",
            "atom",
            "bare-symbol-p",
            "symbolp",
            "stringp",
            "car",
            "car-safe",
            "cdr",
            "cdr-safe",
            "listp",
            "nlistp",
            "identity",
            "list",
            "type-of",
            "symbol-value",
            "assq",
            "memq",
            "get",
            "apply",
            "mapcar",
            "maphash",
            "nreverse",
            "length",
            "plist-member",
            "make-closure",
            "symbol-function",
            "fboundp",
            "min",
            "max",
            "boundp",
            "default-boundp",
            "default-value",
            "local-variable-p",
            "set-default",
            "member",
        ];
        let general = [
            "call_fixed_subr(",
            "call_many_subr(",
            "invoke_subr(",
            "invoke_subr_many(",
        ];
        for file in GENERATED_TABLES {
            let entries = generated_table_entries(file);
            for name in OWN_PATHS {
                let (_, _, shape) = entries
                    .get(name)
                    .unwrap_or_else(|| panic!("{file} lists {name}"));
                assert!(
                    shape.contains("super::runtime::")
                        && !general.iter().any(|call| shape.contains(call)),
                    "{file}: {name} has the entry {shape}"
                );
            }
        }
        let distinct = OWN_PATHS.iter().collect::<std::collections::BTreeSet<_>>();
        assert_eq!(distinct.len(), OWN_PATHS.len());
    }

    /// Each general entry of both tables calls its own subr's body as a
    /// constant: a fixed one `call_fixed_subr' of its index, the constant
    /// its definition gives (`SubrDefinition::entry') and every one of its
    /// parameters in order, a MANY one `call_many_subr' of its index, its
    /// definition's minimum, that constant, the count and the vector.  No
    /// general entry reaches `invoke_subr' but through the helper, for a
    /// subr whose constant is none.
    #[test]
    fn each_general_entry_calls_its_own_subr_s_constant() {
        let constant = "constENTRY:Option<DirectPrimitive>=SUBR_DEFINITIONS[INDEX].entry();";
        let mut counts = Vec::new();
        for file in GENERATED_TABLES {
            let (mut fixed, mut many) = (0, 0);
            for (name, (min_args, max_args, shape)) in generated_table_entries(file) {
                if shape.contains("call_fixed_subr(") {
                    let count = max_args
                        .strip_prefix("Fixed(")
                        .and_then(|count| count.strip_suffix(')'))
                        .and_then(|count| count.parse::<usize>().ok())
                        .unwrap_or_else(|| panic!("{file}: {name} is of fixed arity"));
                    let parameters = (0..count)
                        .map(|argument| format!("arg_{argument}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    let call = format!(
                        "extern \"C\" fn {constant}super::runtime::call_fixed_subr(INDEX,ENTRY,[{parameters}"
                    );
                    assert!(
                        shape == format!("{call}])") || shape == format!("{call},])"),
                        "{file}: {name}'s entry {shape}"
                    );
                    fixed += 1;
                } else if shape.contains("call_many_subr(") {
                    assert_eq!(
                        (max_args.as_str(), shape.as_str()),
                        (
                            "Many",
                            format!(
                                "unsafe extern \"C\" fn {constant}unsafe{{super::runtime::call_many_subr(INDEX,{min_args},ENTRY,nargs,args)}}"
                            )
                            .as_str()
                        ),
                        "{file}: {name}'s entry"
                    );
                    many += 1;
                }
            }
            counts.push((fixed, many));
        }
        // Linux's 1,291 general fixed and 53 MANY entries, Darwin's 1,281
        // and 53.
        assert_eq!(counts, [(1_291, 53), (1_281, 53)]);
    }

    /// Each subr, of the defsubr table and alloc.c's two watchers, carries
    /// the body DEFUN fixes for its name (`subr_entry'), the one
    /// `direct_entry' gives: the same function, or none for both.  Past
    /// the table the link table has no entry.
    #[test]
    fn each_subr_carries_the_constant_entry_of_its_name() {
        let (mut entries, mut none) = (0, 0);
        for subr in native_subrs().iter().chain(C_VARIABLE_WATCHERS.iter()) {
            match (
                crate::lisp::primitives::subr_entry(subr.name),
                subr.direct_entry(),
            ) {
                (Some(constant), Some(carried)) => {
                    assert!(std::ptr::fn_addr_eq(constant, carried), "{}", subr.name);
                    entries += 1;
                }
                (None, None) => none += 1,
                (constant, carried) => panic!(
                    "{}: its name's entry {}, the one it carries {}",
                    subr.name,
                    constant.is_some(),
                    carried.is_some()
                ),
            }
        }
        // The pinned Linux table's 1,388 entries and 67 subrs with none
        // (the agreement test above), and the two watchers' bodies.
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        assert_eq!((entries, none), (1_390, 67));
        assert!(
            super::super::generated_native_subrs::native_subr_address(native_subrs().len())
                .is_null()
        );
    }
}
