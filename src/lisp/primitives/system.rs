use super::*;
use crate::lisp::types::Kind;

pub(crate) fn json_parse_options(args: &[Value]) -> Result<JsonParseOptions, LispError> {
    crate::lisp::json::parse_args(args, true)
}

pub(crate) fn json_serialize_options(args: &[Value]) -> Result<(Value, Value), LispError> {
    let conf = crate::lisp::json::parse_args(args, false)?;
    Ok((conf.null_object, conf.false_object))
}

pub(crate) fn current_group_id() -> Result<u32, LispError> {
    #[cfg(unix)]
    {
        // SAFETY: getegid has no preconditions and does not dereference memory.
        Ok(unsafe { libc::getegid() } as u32)
    }
    #[cfg(not(unix))]
    {
        let output = Command::new("id")
            .arg("-g")
            .output()
            .map_err(|error| LispError::Signal(error.to_string()))?;
        if !output.status.success() {
            return Err(LispError::Signal("Failed to determine current gid".into()));
        }
        let value = String::from_utf8_lossy(&output.stdout);
        value
            .trim()
            .parse::<u32>()
            .map_err(|error| LispError::Signal(error.to_string()))
    }
}

pub(crate) fn current_user_id() -> Result<u32, LispError> {
    #[cfg(unix)]
    {
        // SAFETY: geteuid has no preconditions and does not dereference memory.
        Ok(unsafe { libc::geteuid() } as u32)
    }
    #[cfg(not(unix))]
    {
        let output = Command::new("id")
            .arg("-u")
            .output()
            .map_err(|error| LispError::Signal(error.to_string()))?;
        if !output.status.success() {
            return Err(LispError::Signal("Failed to determine current uid".into()));
        }
        let value = String::from_utf8_lossy(&output.stdout);
        value
            .trim()
            .parse::<u32>()
            .map_err(|error| LispError::Signal(error.to_string()))
    }
}

pub(crate) fn current_real_group_id() -> Result<u32, LispError> {
    #[cfg(unix)]
    {
        // SAFETY: getgid has no preconditions and does not dereference memory.
        Ok(unsafe { libc::getgid() } as u32)
    }
    #[cfg(not(unix))]
    {
        current_group_id()
    }
}

pub(crate) fn current_real_user_id() -> Result<u32, LispError> {
    #[cfg(unix)]
    {
        // SAFETY: getuid has no preconditions and does not dereference memory.
        Ok(unsafe { libc::getuid() } as u32)
    }
    #[cfg(not(unix))]
    {
        current_user_id()
    }
}

#[cfg(unix)]
#[derive(Clone, Copy)]
enum UserAccountQuery<'a> {
    Uid(u32),
    Name(&'a std::ffi::CStr),
}

#[cfg(unix)]
struct UserAccount {
    login: String,
    full_name: Option<String>,
    /// fileio.c:user_homedir: the passwd home directory when absolute.
    home: Option<String>,
}

#[cfg(unix)]
fn user_account(query: UserAccountQuery<'_>) -> Option<UserAccount> {
    let mut scratch_len = 16 * 1024;
    loop {
        let mut passwd = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut result = std::ptr::null_mut();
        let mut scratch = vec![0_i8; scratch_len];
        // getpwuid_r/getpwnam_r use caller-owned storage, so concurrent
        // interpreters cannot invalidate the returned account fields while
        // this lookup copies them.
        // SAFETY: every pointer refers to appropriately sized caller-owned
        // storage for the duration of the reentrant libc call.
        let status = unsafe {
            match query {
                UserAccountQuery::Uid(uid) => libc::getpwuid_r(
                    uid as libc::uid_t,
                    passwd.as_mut_ptr(),
                    scratch.as_mut_ptr(),
                    scratch.len(),
                    &mut result,
                ),
                UserAccountQuery::Name(name) => libc::getpwnam_r(
                    name.as_ptr(),
                    passwd.as_mut_ptr(),
                    scratch.as_mut_ptr(),
                    scratch.len(),
                    &mut result,
                ),
            }
        };
        if status == 0 {
            if result.is_null() {
                return None;
            }
            // SAFETY: a successful lookup initialized RESULT and its strings
            // point into SCRATCH until this iteration ends.
            let account = unsafe { &*result };
            if account.pw_name.is_null() {
                return None;
            }
            // SAFETY: libc passwd string fields are NUL-terminated when
            // present, and the backing storage remains alive in this scope.
            let login = unsafe { std::ffi::CStr::from_ptr(account.pw_name) }
                .to_string_lossy()
                .into_owned();
            let full_name = if account.pw_gecos.is_null() {
                None
            } else {
                // GNU ignores the comma-separated non-name GECOS fields.
                let raw = unsafe { std::ffi::CStr::from_ptr(account.pw_gecos) }.to_string_lossy();
                let mut full = raw.split(',').next().unwrap_or_default().to_string();
                // Systems configured with AMPERSAND_FULL_NAME substitute the
                // login at the first ampersand and capitalize its first byte.
                if let Some(index) = full.find('&') {
                    let mut expanded_login = login.clone();
                    if let Some(first) = expanded_login.get_mut(..1) {
                        first.make_ascii_uppercase();
                    }
                    full.replace_range(index..=index, &expanded_login);
                }
                Some(full)
            };
            let home = if account.pw_dir.is_null() {
                None
            } else {
                // SAFETY: as above, a NUL-terminated field in SCRATCH.
                Some(
                    unsafe { std::ffi::CStr::from_ptr(account.pw_dir) }
                        .to_string_lossy()
                        .into_owned(),
                )
                .filter(|directory| directory.starts_with('/'))
            };
            return Some(UserAccount {
                login,
                full_name,
                home,
            });
        }
        if status != libc::ERANGE || scratch_len >= 1024 * 1024 {
            return None;
        }
        scratch_len *= 2;
    }
}

#[cfg(unix)]
pub(crate) fn user_name_from_uid(uid: u32) -> Option<String> {
    user_account(UserAccountQuery::Uid(uid)).map(|account| account.login)
}

#[cfg(not(unix))]
pub(crate) fn user_name_from_uid(uid: u32) -> Option<String> {
    (current_user_id().ok() == Some(uid))
        .then(current_user_login_name)
        .flatten()
}

#[cfg(unix)]
pub(crate) fn user_full_name_from_uid(uid: u32) -> Option<String> {
    user_account(UserAccountQuery::Uid(uid)).and_then(|account| account.full_name)
}

#[cfg(unix)]
pub(crate) fn user_full_name_from_login(login: &str) -> Option<String> {
    let login = std::ffi::CString::new(login).ok()?;
    user_account(UserAccountQuery::Name(&login)).and_then(|account| account.full_name)
}

#[cfg(not(unix))]
pub(crate) fn user_full_name_from_uid(_uid: u32) -> Option<String> {
    None
}

#[cfg(not(unix))]
pub(crate) fn user_full_name_from_login(login: &str) -> Option<String> {
    (current_user_login_name().as_deref() == Some(login))
        .then(|| std::env::var("NAME").unwrap_or_else(|_| login.to_string()))
}

/// data.c's cons_to_unsigned, CONS_TO_INTEGER's unsigned case: an integer,
/// an integral float, or the obsolete (HIGH MIDDLE . LOW) / (HIGH . LOW)
/// cons forms, none above MAX.
pub(crate) fn cons_to_unsigned(value: &Value, max: u64) -> Result<u64, LispError> {
    // integer_to_uintmax, and FIXNATP for the cons parts.
    fn uintmax(value: &Value) -> Option<u64> {
        match value.kind() {
            Kind::Integer(value) => u64::try_from(value).ok(),
            Kind::BigInteger(value) => value.to_u64(),
            _ => None,
        }
    }
    fn fixnat(value: &Value) -> Option<u64> {
        match value.kind() {
            Kind::Integer(value) => u64::try_from(value).ok(),
            _ => None,
        }
    }

    let decoded = match value.kind() {
        Kind::Float(float) => {
            let d = float.get();
            // `d < 1.0 + max' in double, then `val = d; valid = val == d'.
            (d >= 0.0 && d < 1.0 + max as f64)
                .then_some(d as u64)
                .filter(|val| *val as f64 == d)
        }
        _ => (|| {
            let Some((high, rest)) = value.cons_values() else {
                return uintmax(value);
            };
            let top = uintmax(&high)?;
            if top <= u64::MAX >> 24 >> 16
                && let Some((middle, low)) = rest.cons_values()
                && let Some(middle) = fixnat(&middle).filter(|part| *part < 1 << 24)
                && let Some(low) = fixnat(&low).filter(|part| *part < 1 << 16)
            {
                return Some(top << 24 << 16 | middle << 16 | low);
            }
            if top > u64::MAX >> 16 {
                return None;
            }
            let low = rest.cons_values().map_or(rest, |(car, _)| car);
            fixnat(&low)
                .filter(|part| *part < 1 << 16)
                .map(|low| top << 16 | low)
        })(),
    };
    decoded.filter(|val| *val <= max).ok_or_else(|| {
        LispError::Signal("Not an in-range integer, integral float, or cons of integers".into())
    })
}

/// data.c's cons_to_signed, CONS_TO_INTEGER's signed case: an integer,
/// an integral float, or the obsolete (HIGH MIDDLE . LOW) / (HIGH . LOW)
/// cons forms, from MIN to MAX.
pub(crate) fn cons_to_signed(value: &Value, min: i64, max: i64) -> Result<i64, LispError> {
    // integer_to_intmax, and FIXNATP for the cons parts.
    fn intmax(value: &Value) -> Option<i64> {
        match value.kind() {
            Kind::Integer(value) => Some(value),
            Kind::BigInteger(value) => value.to_i64(),
            _ => None,
        }
    }
    fn fixnat(value: &Value) -> Option<i64> {
        match value.kind() {
            Kind::Integer(value) if value >= 0 => Some(value),
            _ => None,
        }
    }

    let decoded = match value.kind() {
        Kind::Float(float) => {
            let d = float.get();
            // `d >= min && d < 1.0 + max' in double, then `val = d;
            // valid = val == d'.
            (d >= min as f64 && d < 1.0 + max as f64)
                .then_some(d as i64)
                .filter(|val| *val as f64 == d)
        }
        _ => (|| {
            let Some((high, rest)) = value.cons_values() else {
                return intmax(value);
            };
            let top = intmax(&high)?;
            if (i64::MIN >> 24 >> 16..=i64::MAX >> 24 >> 16).contains(&top)
                && let Some((middle, low)) = rest.cons_values()
                && let Some(middle) = fixnat(&middle).filter(|part| *part < 1 << 24)
                && let Some(low) = fixnat(&low).filter(|part| *part < 1 << 16)
            {
                return Some(top << 24 << 16 | middle << 16 | low);
            }
            if !(i64::MIN >> 16..=i64::MAX >> 16).contains(&top) {
                return None;
            }
            let low = rest.cons_values().map_or(rest, |(car, _)| car);
            fixnat(&low)
                .filter(|part| *part < 1 << 16)
                .map(|low| top << 16 | low)
        })(),
    };
    decoded
        .filter(|val| (min..=max).contains(val))
        .ok_or_else(|| {
            LispError::Signal("Not an in-range integer, integral float, or cons of integers".into())
        })
}

/// fileio.c's ACL calls through libacl, which GNU's build links
/// (`-lacl', USE_ACL and HAVE_ACL_SET_FILE), loaded when first needed; a
/// host without the library answers as a build without USE_ACL does.
#[cfg(target_os = "linux")]
pub mod acl {
    use std::ffi::{CStr, c_char, c_int, c_uint, c_void};
    use std::marker::PhantomData;
    use std::sync::OnceLock;

    /// <sys/acl.h>'s ACL_TYPE_ACCESS, which GNU also takes as
    /// ACL_TYPE_EXTENDED where the host has none.
    pub(crate) const ACL_TYPE_ACCESS: c_uint = 0x8000;

    pub(crate) type Acl = *mut c_void;

    pub type AclGetFile = unsafe extern "C" fn(*const c_char, c_uint) -> Acl;
    type AclToText = unsafe extern "C" fn(Acl, *mut isize) -> *mut c_char;
    type AclFromText = unsafe extern "C" fn(*const c_char) -> Acl;
    type AclSetFile = unsafe extern "C" fn(*const c_char, c_uint, Acl) -> c_int;
    pub type AclFree = unsafe extern "C" fn(*mut c_void) -> c_int;

    /// A function a library exports: its name, paired once, where it is
    /// declared, with the type its header gives it, so that the address
    /// `dynlib_func' finds for the name is taken as that type and no
    /// other.
    pub struct Export<F> {
        name: &'static CStr,
        function: PhantomData<F>,
    }

    impl<F> Export<F> {
        /// # Safety
        /// The library's header declares NAME a function of type F.
        const unsafe fn declared(name: &'static CStr) -> Self {
            Self {
                name,
                function: PhantomData,
            }
        }
    }

    // SAFETY of each: <sys/acl.h> declares the name with the type.
    pub const ACL_GET_FILE: Export<AclGetFile> = unsafe { Export::declared(c"acl_get_file") };
    const ACL_TO_TEXT: Export<AclToText> = unsafe { Export::declared(c"acl_to_text") };
    const ACL_FROM_TEXT: Export<AclFromText> = unsafe { Export::declared(c"acl_from_text") };
    const ACL_SET_FILE: Export<AclSetFile> = unsafe { Export::declared(c"acl_set_file") };
    pub const ACL_FREE: Export<AclFree> = unsafe { Export::declared(c"acl_free") };

    /// dynlib.c:dynlib_func: the function HANDLE exports as EXPORT's
    /// name, of the type EXPORT pairs with it; None when HANDLE has no
    /// such symbol.  The type is the export's, never the caller's:
    ///
    /// ```no_run
    /// use emaxx::lisp::acl::{ACL_FREE, AclFree, dynlib_func};
    /// // SAFETY: the null handle is RTLD_DEFAULT, the global scope.
    /// let free: Option<AclFree> = unsafe { dynlib_func(std::ptr::null_mut(), &ACL_FREE) };
    /// ```
    ///
    /// so a function of another type is not taken from it:
    ///
    /// ```compile_fail,E0308
    /// use emaxx::lisp::acl::{ACL_GET_FILE, AclFree, dynlib_func};
    /// let free: Option<AclFree> = unsafe { dynlib_func(std::ptr::null_mut(), &ACL_GET_FILE) };
    /// ```
    ///
    /// # Safety
    /// HANDLE is dlopen's and stays open while the function is used, or
    /// RTLD_DEFAULT.
    pub unsafe fn dynlib_func<F: Copy>(handle: *mut c_void, export: &Export<F>) -> Option<F> {
        // F is the address's own size, as a function pointer is.
        const { assert!(std::mem::size_of::<F>() == std::mem::size_of::<*mut c_void>()) };
        // SAFETY: a NUL-terminated name; the caller's handle.
        let address = unsafe { libc::dlsym(handle, export.name.as_ptr()) };
        // SAFETY: a found address of EXPORT's name, which its header
        // declares a function of type F (`Export::declared').
        (!address.is_null())
            .then(|| unsafe { std::mem::transmute_copy::<*mut c_void, F>(&address) })
    }

    pub(crate) struct Libacl {
        pub(crate) get_file: AclGetFile,
        pub(crate) to_text: AclToText,
        pub(crate) from_text: AclFromText,
        pub(crate) set_file: AclSetFile,
        pub(crate) free: AclFree,
    }

    pub(crate) fn libacl() -> Option<&'static Libacl> {
        static LIBACL: OnceLock<Option<Libacl>> = OnceLock::new();
        LIBACL
            .get_or_init(|| {
                // SAFETY: dlopen takes a NUL-terminated name, and the
                // handle is never closed, so the functions stay mapped.
                unsafe {
                    let handle =
                        libc::dlopen(c"libacl.so.1".as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL);
                    if handle.is_null() {
                        return None;
                    }
                    Some(Libacl {
                        get_file: dynlib_func(handle, &ACL_GET_FILE)?,
                        to_text: dynlib_func(handle, &ACL_TO_TEXT)?,
                        from_text: dynlib_func(handle, &ACL_FROM_TEXT)?,
                        set_file: dynlib_func(handle, &ACL_SET_FILE)?,
                        free: dynlib_func(handle, &ACL_FREE)?,
                    })
                }
            })
            .as_ref()
    }

    /// libattr's attr_copy_fd and attr_copy_action, which GNU's build
    /// links for gnulib's qcopy_acl (QCOPY_ACL_LIB, USE_XATTR).
    type AttrCopyAction = unsafe extern "C" fn(*const c_char, *mut c_void) -> c_int;
    type AttrCopyFd = unsafe extern "C" fn(
        *const c_char,
        c_int,
        *const c_char,
        c_int,
        Option<AttrCopyAction>,
        *mut c_void,
    ) -> c_int;

    // SAFETY of each: <attr/libattr.h> declares the name with the type.
    const ATTR_COPY_FD: Export<AttrCopyFd> = unsafe { Export::declared(c"attr_copy_fd") };
    const ATTR_COPY_ACTION: Export<AttrCopyAction> =
        unsafe { Export::declared(c"attr_copy_action") };

    struct Libattr {
        copy_fd: AttrCopyFd,
        copy_action: AttrCopyAction,
    }

    fn libattr() -> Option<&'static Libattr> {
        static LIBATTR: OnceLock<Option<Libattr>> = OnceLock::new();
        LIBATTR
            .get_or_init(|| {
                // SAFETY: as for libacl: a NUL-terminated name, a handle
                // never closed.
                unsafe {
                    let handle =
                        libc::dlopen(c"libattr.so.1".as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL);
                    if handle.is_null() {
                        return None;
                    }
                    Some(Libattr {
                        copy_fd: dynlib_func(handle, &ATTR_COPY_FD)?,
                        copy_action: dynlib_func(handle, &ATTR_COPY_ACTION)?,
                    })
                }
            })
            .as_ref()
    }

    /// <attr/libattr.h>'s ATTR_ACTION_PERMISSIONS.
    const ATTR_ACTION_PERMISSIONS: c_int = 2;

    /// qcopy-acl.c's is_attr_permissions: the attributes /etc/xattr.conf
    /// marks `permissions' (the POSIX and NFSv4 ACLs).
    unsafe extern "C" fn is_attr_permissions(name: *const c_char, ctx: *mut c_void) -> c_int {
        match libattr() {
            // SAFETY: NAME is the attribute name attr_copy_fd passes.
            Some(libattr) => {
                c_int::from(unsafe { (libattr.copy_action)(name, ctx) } == ATTR_ACTION_PERMISSIONS)
            }
            None => 0,
        }
    }

    /// gnulib's qcopy_acl with USE_XATTR: DEST_DESC's mode set to MODE,
    /// then SOURCE_DESC's permission attributes copied onto it; -1 with
    /// errno set when either fails.
    pub(crate) fn qcopy_acl(
        src_name: &CStr,
        source_desc: c_int,
        dst_name: &CStr,
        dest_desc: c_int,
        mode: libc::mode_t,
    ) -> c_int {
        // SAFETY: fchmod and attr_copy_fd on the caller's open descriptors,
        // with the NUL-terminated names attr_copy_fd only reports.
        unsafe {
            let ret = libc::fchmod(dest_desc, mode);
            if ret != 0 {
                return ret;
            }
            match libattr() {
                Some(libattr) => (libattr.copy_fd)(
                    src_name.as_ptr(),
                    source_desc,
                    dst_name.as_ptr(),
                    dest_desc,
                    Some(is_attr_permissions),
                    std::ptr::null_mut(),
                ),
                None => 0,
            }
        }
    }

    /// gnulib's acl_errno_valid: whether ERRNUM is an error rather than
    /// a file system or host without ACLs.
    pub(crate) fn acl_errno_valid(errnum: i32) -> bool {
        !matches!(
            errnum,
            libc::EBUSY | libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP
        )
    }
}

/// CONS_TO_INTEGER of a uid_t or gid_t: the user and group primitives.
pub(crate) fn legacy_unsigned_id(value: &Value) -> Result<u32, LispError> {
    cons_to_unsigned(value, u64::from(u32::MAX)).map(|id| id as u32)
}

#[cfg(unix)]
pub(crate) fn group_name_from_gid(gid: i64) -> Result<Option<String>, LispError> {
    let Ok(gid) = libc::gid_t::try_from(gid) else {
        return Ok(None);
    };
    let mut scratch_len = 16 * 1024;
    loop {
        let mut group = std::mem::MaybeUninit::<libc::group>::uninit();
        let mut result = std::ptr::null_mut();
        let mut scratch = vec![0_i8; scratch_len];
        // SAFETY: all pointers refer to appropriately sized caller-owned
        // storage for the duration of this reentrant libc lookup.
        let status = unsafe {
            libc::getgrgid_r(
                gid,
                group.as_mut_ptr(),
                scratch.as_mut_ptr(),
                scratch.len(),
                &mut result,
            )
        };
        if status == 0 {
            if result.is_null() {
                return Ok(None);
            }
            // SAFETY: successful getgrgid_r initialized GROUP, whose name
            // points into SCRATCH until this iteration returns.
            let name = unsafe { std::ffi::CStr::from_ptr((*group.as_ptr()).gr_name) };
            return Ok(Some(name.to_string_lossy().into_owned()));
        }
        if status != libc::ERANGE || scratch_len >= 1024 * 1024 {
            return Ok(None);
        }
        scratch_len *= 2;
    }
}

#[cfg(not(unix))]
pub(crate) fn group_name_from_gid(_gid: i64) -> Result<Option<String>, LispError> {
    Ok(None)
}

pub(crate) fn default_directory() -> String {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    path_to_directory_string(&cwd)
}

/// buffer.c:init_buffer's directory: the working directory's bytes and a
/// slash, kept unibyte until startup knows how to decode them.
pub(crate) fn default_directory_bytes() -> Vec<u8> {
    use std::os::unix::ffi::OsStringExt;
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let mut bytes = normalize_path(&cwd).into_os_string().into_vec();
    if bytes.last() != Some(&b'/') {
        bytes.push(b'/');
    }
    bytes
}

/// Return GNU Emacs's `system-type' spelling for a Rust target OS.
///
/// GNU derives this value in configure.ac rather than exposing the platform's
/// raw name. Keep that translation here so native startup values and compact
/// file-less fallbacks cannot acquire independent platform policies.
pub(crate) fn gnu_system_type_for_target(target_os: &str) -> &str {
    match target_os {
        "macos" | "ios" => "darwin",
        "linux" => "gnu/linux",
        "freebsd" | "netbsd" | "openbsd" | "dragonfly" => "berkeley-unix",
        "windows" => "windows-nt",
        "solaris" | "illumos" => "usg-unix-v",
        "hurd" => "gnu",
        other => other,
    }
}

pub(crate) fn gnu_system_type() -> &'static str {
    gnu_system_type_for_target(std::env::consts::OS)
}

#[cfg(test)]
pub(crate) fn gnu_default_makefile_mode_for_system_type(system_type: &str) -> &'static str {
    match system_type {
        "darwin" | "berkeley-unix" => "makefile-bsdmake-mode",
        _ => "makefile-gmake-mode",
    }
}

#[cfg(test)]
pub(crate) fn gnu_default_makefile_mode() -> &'static str {
    gnu_default_makefile_mode_for_system_type(gnu_system_type())
}

/// GNU `fileio.c:2648 file_name_case_insensitive_err'.  Negative means the
/// filesystem is case-INsensitive, 0 means case-sensitive, and a positive
/// value means the question could not be answered for this path (the caller
/// retries on the parent).
///
/// macOS is the only platform that exposes `_PC_CASE_SENSITIVE', so that is
/// the runtime test here; GNU's fallthrough for platforms with neither flag
/// returns 0, i.e. case-sensitive, which is also what this returns when
/// `pathconf' reports EINVAL.
pub(crate) fn file_name_case_insensitive_err(path: &str) -> i32 {
    #[cfg(target_os = "macos")]
    {
        let Ok(encoded) = std::ffi::CString::new(path) else {
            return 0;
        };
        // SAFETY: `encoded' is a NUL-terminated C string that outlives the
        // call, and _PC_CASE_SENSITIVE is a valid pathconf name on macOS.
        let result = unsafe {
            *libc::__error() = 0;
            libc::pathconf(encoded.as_ptr(), libc::_PC_CASE_SENSITIVE)
        };
        if result >= 0 {
            // fileio.c:2676 `return - (res == 0)': a filesystem that reports
            // "not case-sensitive" is the case-INsensitive one.
            return if result == 0 { -1 } else { 0 };
        }
        let errno = unsafe { *libc::__error() };
        if errno != libc::EINVAL {
            return 1;
        }
        0
    }
    #[cfg(not(target_os = "macos"))]
    {
        let _ = path;
        0
    }
}

/// editfns.c:136-141 reads `struct utsname' from the `uname' SYSCALL.  Going
/// through the `uname(1)' BINARY instead would fork once per interpreter and
/// would answer nil under a hostile or empty PATH, where GNU always answers a
/// string.  Cached because the value cannot change within a process.
pub(crate) fn uname_field(field: UnameField) -> Option<String> {
    static FIELDS: std::sync::OnceLock<Option<(String, String)>> = std::sync::OnceLock::new();
    let cached = FIELDS.get_or_init(|| {
        // SAFETY: `utsname' is written entirely by the kernel and is only read
        // back through CStr on NUL-terminated fields.
        unsafe {
            let mut uts: libc::utsname = std::mem::zeroed();
            if libc::uname(&mut uts) != 0 {
                return None;
            }
            let read = |raw: &[libc::c_char]| {
                std::ffi::CStr::from_ptr(raw.as_ptr())
                    .to_string_lossy()
                    .into_owned()
            };
            Some((read(&uts.release), read(&uts.machine)))
        }
    });
    cached.as_ref().map(|(release, _machine)| match field {
        UnameField::Release => release.clone(),
    })
}

#[derive(Clone, Copy)]
pub(crate) enum UnameField {
    Release,
}

/// The configured GNU checkout as a canonical directory string, or None
/// when PATH under it is missing.  Finding 102: GNU's Vdata_directory,
/// Vdoc_directory and Vinstallation_directory are fixed when the binary is
/// built (epaths.h), so like `source-directory' they name the checkout this
/// image reconstructs and must never be derived from a harness variable
/// such as EMACS_TEST_DIRECTORY.
fn gnu_checkout_directory(relative: &str) -> Option<String> {
    let path = crate::compat::configured_gnu_source_root().join(relative);
    if !fs::is_directory(&path) {
        return None;
    }
    crate::compat::canonicalize_path(&path)
        .ok()
        .map(|path| path_to_directory_string(&path))
}

/// GNU's Vdata_directory (= Vdoc_directory): the checkout's etc/ for an
/// uninstalled build.  Its DOC database is what `Snarf-documentation' and
/// `help-C-file-name' read in GNU.
pub(crate) fn compat_data_directory() -> Option<String> {
    gnu_checkout_directory("etc")
}

/// GNU's Vinstallation_directory: for an uninstalled build, the build
/// tree's root -- the directory holding src/ and lisp/ (the oracle answers
/// its checkout root). The configured checkout plays that role here.
pub(crate) fn compat_installation_directory() -> Option<String> {
    let root = crate::compat::configured_gnu_source_root();
    if !(fs::is_directory(root.join("src")) && fs::is_directory(root.join("lisp"))) {
        return None;
    }
    gnu_checkout_directory(".")
}

pub(crate) fn current_invocation_name() -> Option<String> {
    current_invocation_path()
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

pub(crate) fn current_invocation_directory() -> Option<String> {
    current_invocation_path()
        .parent()
        .map(path_to_directory_string)
}

pub(crate) fn current_invocation_path() -> PathBuf {
    std::env::current_exe().unwrap_or_else(|_| PathBuf::from("emaxx"))
}

pub(crate) fn command_line_args_value() -> Value {
    let invocation = current_invocation_path().display().to_string();
    let mut args = std::env::args_os()
        .map(|value| Value::String(SharedText::new(value.to_string_lossy().into_owned())))
        .collect::<Vec<_>>();
    if let Some(first) = args.first_mut() {
        *first = Value::String(SharedText::new(invocation));
    } else {
        args.push(Value::String(SharedText::new(invocation)));
    }
    Value::list(args)
}

pub(crate) fn emacs_pid_value() -> i64 {
    i64::from(std::process::id())
}

#[cfg(any(test, not(target_os = "linux")))]
fn process_inventory(processes: sysinfo::ProcessesToUpdate<'_>) -> sysinfo::System {
    let mut system = sysinfo::System::new();
    system.refresh_processes_specifics(
        processes,
        true,
        sysinfo::ProcessRefreshKind::everything().without_tasks(),
    );
    system
}

/// sysdep.c:list_system_processes with procfs: the names in /proc that
/// match "[0-9]+", each through `string-to-number', in the directory's
/// order (directory_files_internal with NOSORT, its reversed list then
/// reversed).  Reading every process's files to list them, as the
/// inventory below does, made a listing cost as much as asking every
/// process for its attributes.
#[cfg(target_os = "linux")]
pub(crate) fn list_system_processes_value(interp: &Interpreter) -> Result<Value, LispError> {
    let directory = "/proc";
    let entries = fs::read_dir(directory)
        .map_err(|error| file_operation_error(interp, "Opening directory", &error, directory))?;
    let mut pids = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|error| {
            file_operation_error(interp, "Reading directory", &error, directory)
        })?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.bytes().any(|byte| byte.is_ascii_digit()) {
            pids.push(parse_string_to_number_value(&name, None)?);
        }
    }
    Ok(Value::list(pids))
}

/// sysdep.c:list_system_processes without procfs: the system's process
/// ids, which name no file and report no file error.
#[cfg(not(target_os = "linux"))]
pub(crate) fn list_system_processes_value(_interp: &Interpreter) -> Result<Value, LispError> {
    #[cfg(target_os = "macos")]
    if !darwin_process_inventory_available() {
        return Ok(Value::Nil);
    }
    let system = process_inventory(sysinfo::ProcessesToUpdate::All);
    let mut pids = system
        .processes()
        .keys()
        .map(|pid| i64::from(pid.as_u32()))
        .collect::<Vec<_>>();
    pids.sort_unstable();
    Ok(Value::list(pids.into_iter().map(Value::Integer)))
}

#[cfg(target_os = "macos")]
fn darwin_process_inventory_available() -> bool {
    let mut mib = [libc::CTL_KERN, libc::KERN_PROC, libc::KERN_PROC_ALL];
    let mut len = 0;
    // SAFETY: this is GNU Emacs's read-only KERN_PROC_ALL size probe.  The
    // kernel writes only `len`; both data pointers are null.
    unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as libc::c_uint,
            std::ptr::null_mut(),
            &mut len,
            std::ptr::null_mut(),
            0,
        ) == 0
            && len > 0
    }
}

#[cfg(not(target_os = "linux"))]
fn old_style_process_time(ticks: u64, ticks_per_second: u64) -> Value {
    let exact = exact_time_value(BigInt::from(ticks), BigInt::from(ticks_per_second))
        .expect("positive process time resolution");
    exact_time_to_old_style(&exact).expect("process times fit GNU's old-style time representation")
}

#[cfg(not(target_os = "linux"))]
fn process_state_code(status: sysinfo::ProcessStatus) -> &'static str {
    use sysinfo::ProcessStatus;

    match status {
        ProcessStatus::Idle => "I",
        ProcessStatus::Run => "R",
        ProcessStatus::Sleep | ProcessStatus::Suspended => "S",
        ProcessStatus::Stop | ProcessStatus::Tracing => "T",
        ProcessStatus::Zombie => "Z",
        ProcessStatus::Dead => "X",
        ProcessStatus::Wakekill | ProcessStatus::Waking => "W",
        ProcessStatus::Parked => "P",
        ProcessStatus::LockBlocked | ProcessStatus::UninterruptibleDiskSleep => "D",
        ProcessStatus::Unknown(_) => "?",
    }
}

/// An exact rational time (NUMER / DENOM seconds) in GNU's old-style list
/// form, which is what `time-convert' with a nil FORM yields under the
/// default `current-time-list'.
#[cfg(target_os = "linux")]
fn old_style_rational_time(numer: i128, denom: u64) -> Value {
    let exact = exact_time_value(BigInt::from(numer), BigInt::from(denom))
        .expect("positive process time resolution");
    exact_time_to_old_style(&exact).expect("process times fit GNU's old-style time representation")
}

/// sysdep.c procfs_ttyname: map a `tty_nr' device number to a name through
/// /proc/tty/drivers, appending the minor number to the driver's node name
/// exactly as the C does; an unmatched device yields "".
#[cfg(target_os = "linux")]
fn procfs_ttyname(rdev: u64) -> String {
    let major = (rdev >> 8) & 0xfff;
    let minor = (rdev & 0xff) | ((rdev & 0xfff0_0000) >> 12);
    let Ok(drivers) = fs::read_to_string("/proc/tty/drivers") else {
        return String::new();
    };
    for line in drivers.lines() {
        let mut fields = line.split_whitespace();
        let (Some(_), Some(node), Some(driver_major), Some(range)) =
            (fields.next(), fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if driver_major.parse::<u64>().ok() != Some(major) {
            continue;
        }
        let (begin, end) = match range.split_once('-') {
            Some((begin, end)) => (begin.parse::<u64>().ok(), end.parse::<u64>().ok()),
            None => (range.parse::<u64>().ok(), range.parse::<u64>().ok()),
        };
        let (Some(begin), Some(end)) = (begin, end) else {
            continue;
        };
        if (begin..=end).contains(&minor) {
            return format!("{node}{minor}");
        }
    }
    String::new()
}

/// sysdep.c procfs_get_total_memory: MemTotal in kB, defaulting to 2 GiB.
#[cfg(target_os = "linux")]
fn procfs_total_memory_kb() -> u128 {
    fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| {
            text.lines().find_map(|line| {
                line.strip_prefix("MemTotal:")
                    .and_then(|rest| rest.split_whitespace().next())
                    .and_then(|value| value.parse::<u128>().ok())
            })
        })
        .unwrap_or(2 * 1024 * 1024)
}

/// sysdep.c get_up_time: /proc/uptime's first number as (TICKS, HZ) where HZ
/// is the power of ten matching its printed fraction digits.
#[cfg(target_os = "linux")]
fn procfs_uptime() -> Option<(u128, u64)> {
    let text = fs::read_to_string("/proc/uptime").ok()?;
    let first = text.split_whitespace().next()?;
    let (seconds, fraction) = first.split_once('.').unwrap_or((first, ""));
    let seconds = seconds.parse::<u128>().ok()?;
    let hz = 10_u64.pow(fraction.len() as u32);
    let fraction = if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u128>().ok()?
    };
    Some((seconds * u128::from(hz) + fraction, hz))
}

/// sysdep.c system_process_attributes for GNU/Linux: every attribute comes
/// from /proc/PID (the directory's owner, `stat', `cmdline'), the CPU times
/// are jiffies over `sysconf (_SC_CLK_TCK)', and `start'/`etime'/`pcpu'
/// derive from /proc/uptime the way the C computes them.  The C conses each
/// attribute onto the front of the list, so the public order is the reverse
/// of the order assembled here.
#[cfg(target_os = "linux")]
pub(crate) fn process_attributes_value(pid: i64) -> Value {
    use std::os::unix::fs::MetadataExt;

    let Ok(pid) = libc::pid_t::try_from(pid) else {
        return Value::Nil;
    };
    let procfn = format!("/proc/{pid}");
    let Ok(metadata) = fs::metadata(&procfn) else {
        return Value::Nil;
    };
    let mut attributes = Vec::new();
    let mut push = |name: &str, value: Value| {
        attributes.push(Value::cons(Value::symbol(name), value));
    };

    let uid = metadata.uid();
    push("euid", Value::Integer(i64::from(uid)));
    if let Some(user) = user_name_from_uid(uid) {
        push("user", Value::String(SharedText::new(user)));
    }
    let gid = metadata.gid();
    push("egid", Value::Integer(i64::from(gid)));
    if let Ok(Some(group)) = group_name_from_gid(i64::from(gid)) {
        push("group", Value::String(SharedText::new(group)));
    }

    // The C reads at most 1024 bytes of /proc/PID/stat.
    let stat = fs::read(format!("{procfn}/stat"))
        .map(|bytes| bytes.into_iter().take(1024).collect::<Vec<u8>>())
        .unwrap_or_default();
    let mut comm = "???".to_string();
    if !stat.is_empty() {
        let open = stat.iter().position(|byte| *byte == b'(');
        let close = stat.iter().rposition(|byte| *byte == b')');
        let mut after_close = None;
        if let Some(open) = open
            && let Some(close) = close
            && open < close
        {
            comm = String::from_utf8_lossy(&stat[open + 1..close]).into_owned();
            after_close = Some(close + 1);
        }
        push("comm", Value::String(SharedText::new(comm.clone())));

        // state ppid pgrp sess tty tpgid flags minflt cminflt majflt cmajflt
        // utime stime cutime cstime priority nice thcount itrealvalue start
        // vsize rss
        let fields = after_close
            .map(|start| String::from_utf8_lossy(&stat[start..]).into_owned())
            .unwrap_or_default();
        let fields = fields.split_whitespace().collect::<Vec<_>>();
        let parsed = (fields.len() >= 22).then(|| {
            let signed = |index: usize| fields[index].parse::<i64>().ok();
            let unsigned = |index: usize| fields[index].parse::<u64>().ok();
            Some((
                fields[0].chars().next()?,
                signed(1)?,
                signed(2)?,
                signed(3)?,
                signed(4)?,
                signed(5)?,
                unsigned(7)?,
                unsigned(8)?,
                unsigned(9)?,
                unsigned(10)?,
                unsigned(11)?,
                unsigned(12)?,
                unsigned(13)?,
                unsigned(14)?,
                signed(15)?,
                signed(16)?,
                signed(17)?,
                unsigned(19)?,
                unsigned(20)?,
                signed(21)?,
            ))
        });
        if let Some(Some((
            state,
            ppid,
            pgrp,
            sess,
            tty,
            tpgid,
            minflt,
            cminflt,
            majflt,
            cmajflt,
            utime,
            stime,
            cutime,
            cstime,
            priority,
            niceness,
            thcount,
            start,
            vsize,
            rss,
        ))) = parsed
        {
            push("state", Value::String(SharedText::new(state.to_string())));
            push("ppid", Value::Integer(ppid));
            push("pgrp", Value::Integer(pgrp));
            push("sess", Value::Integer(sess));
            push(
                "ttname",
                Value::String(SharedText::new(procfs_ttyname(
                    u64::try_from(tty).unwrap_or(0),
                ))),
            );
            push("tpgid", Value::Integer(tpgid));
            push("minflt", Value::Integer(minflt as i64));
            push("majflt", Value::Integer(majflt as i64));
            push("cminflt", Value::Integer(cminflt as i64));
            push("cmajflt", Value::Integer(cmajflt as i64));

            // SAFETY: sysconf takes a plain integer selector.
            let clocks_per_sec = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
            if clocks_per_sec > 0 {
                let hz = clocks_per_sec as u64;
                let jiffies = |ticks: u64| old_style_rational_time(i128::from(ticks), hz);
                push("utime", jiffies(utime));
                push("stime", jiffies(stime));
                push("time", jiffies(stime + utime));
                push("cutime", jiffies(cutime));
                push("cstime", jiffies(cstime));
                push("ctime", jiffies(cstime + cutime));

                if let Some((up_ticks, up_hz)) = procfs_uptime() {
                    // now is truncated to whole HZ ticks (time-convert nil HZ),
                    // boot = now - uptime, start = boot + STARTTIME jiffies,
                    // etime = uptime - STARTTIME jiffies; all exact rationals.
                    let now_ns = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|elapsed| elapsed.as_nanos())
                        .unwrap_or(0);
                    let now_ticks = (now_ns * u128::from(hz)) / 1_000_000_000;
                    let common = {
                        let a = u128::from(hz);
                        let b = u128::from(up_hz);
                        let mut x = a;
                        let mut y = b;
                        while y != 0 {
                            let r = x % y;
                            x = y;
                            y = r;
                        }
                        a / x * b
                    };
                    let per_hz = (common / u128::from(hz)) as i128;
                    let per_up = (common / u128::from(up_hz)) as i128;
                    let boot = now_ticks as i128 * per_hz - up_ticks as i128 * per_up;
                    let tstart = i128::from(start) * per_hz;
                    let denom = common as u64;
                    push("start", old_style_rational_time(boot + tstart, denom));
                    let etime = up_ticks as i128 * per_up - tstart;
                    push("etime", old_style_rational_time(etime, denom));
                    let etime_seconds = etime as f64 / common as f64;
                    let pcpu = 100.0 * (stime + utime) as f64 / (hz as f64 * etime_seconds);
                    push("pcpu", Value::float(pcpu));
                }
            }

            push("pri", Value::Integer(priority));
            push("nice", Value::Integer(niceness));
            push("thcount", Value::Integer(thcount));
            push("vsize", Value::Integer((vsize / 1024) as i64));
            push("rss", Value::Integer(4 * rss));
            let pmem = (4.0 * 100.0 * rss as f64 / procfs_total_memory_kb() as f64).min(100.0);
            push("pmem", Value::float(pmem));
        }
    }

    // args: the NUL separators become plain spaces, whitespace and
    // backslashes inside an argument get a backslash (c_isspace, so vertical
    // tab counts), an empty command line reads "[COMM]".
    if let Ok(mut cmdline) = fs::read(format!("{procfn}/cmdline")) {
        while cmdline.last() == Some(&0) {
            cmdline.pop();
        }
        let args = if cmdline.is_empty() {
            format!("[{comm}]")
        } else {
            let mut escaped = Vec::with_capacity(cmdline.len() * 2);
            for byte in cmdline {
                if matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r' | b'\\') {
                    escaped.push(b'\\');
                }
                escaped.push(if byte == 0 { b' ' } else { byte });
            }
            String::from_utf8_lossy(&escaped).into_owned()
        };
        push("args", Value::String(SharedText::new(args)));
    }

    attributes.reverse();
    Value::list(attributes)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn process_attributes_value(pid: i64) -> Value {
    let Ok(pid) = u32::try_from(pid) else {
        return Value::Nil;
    };
    let pid = sysinfo::Pid::from_u32(pid);
    // `process-attributes' asks about one PID.  Refreshing every process here
    // made Proced's normal list-then-attribute traversal accidentally
    // quadratic in the host process count.  Keep each answer fresh, as GNU
    // does, while asking sysinfo to materialize only the requested process.
    let system = process_inventory(sysinfo::ProcessesToUpdate::Some(&[pid]));
    let Some(process) = system.process(pid) else {
        return Value::Nil;
    };
    let mut attributes = Vec::new();
    let mut push = |name: &str, value: Value| {
        attributes.push(Value::cons(Value::symbol(name), value));
    };

    #[cfg(unix)]
    {
        if let Some(uid) = process.effective_user_id().or_else(|| process.user_id()) {
            let uid = **uid;
            push("euid", Value::Integer(i64::from(uid)));
            if let Some(user) = user_name_from_uid(uid) {
                push("user", Value::String(user.into()));
            }
        }
        if let Some(gid) = process.effective_group_id().or_else(|| process.group_id()) {
            push("egid", Value::Integer(i64::from(*gid)));
            if let Ok(Some(group)) = group_name_from_gid(i64::from(*gid)) {
                push("group", Value::String(group.into()));
            }
        }
    }

    push(
        "comm",
        Value::String(process.name().to_string_lossy().into_owned().into()),
    );
    push(
        "state",
        Value::String(process_state_code(process.status()).into()),
    );
    if let Some(parent) = process.parent() {
        push("ppid", Value::Integer(i64::from(parent.as_u32())));
    }
    #[cfg(unix)]
    {
        let raw_pid = pid.as_u32() as libc::pid_t;
        // SAFETY: getpgid and getsid accept an integer process id and do not
        // dereference caller-owned memory.
        let process_group = unsafe { libc::getpgid(raw_pid) };
        if process_group >= 0 {
            push("pgrp", Value::Integer(i64::from(process_group)));
        }
        // SAFETY: same contract as getpgid above.
        let session = unsafe { libc::getsid(raw_pid) };
        if session >= 0 {
            push("sess", Value::Integer(i64::from(session)));
        }
    }
    if let Some(tasks) = process.tasks() {
        push("thcount", Value::Integer(tasks.len() as i64));
    }
    push("start", old_style_process_time(process.start_time(), 1));
    push(
        "vsize",
        Value::Integer((process.virtual_memory() / 1024) as i64),
    );
    push("rss", Value::Integer((process.memory() / 1024) as i64));
    push("etime", old_style_process_time(process.run_time(), 1));
    let accumulated_millis = process.accumulated_cpu_time();
    push("time", old_style_process_time(accumulated_millis, 1_000));
    let command = process
        .cmd()
        .iter()
        .map(|argument| argument.to_string_lossy())
        .collect::<Vec<_>>()
        .join(" ");
    if !command.is_empty() {
        push("args", Value::String(command.into()));
    }
    Value::list(attributes)
}

#[cfg(test)]
mod process_inventory_tests {
    use super::*;

    #[test]
    fn one_pid_refresh_does_not_materialize_the_full_process_table() {
        let pid = sysinfo::Pid::from_u32(std::process::id());
        let system = process_inventory(sysinfo::ProcessesToUpdate::Some(&[pid]));

        assert!(
            system.process(pid).is_some(),
            "current process is inspectable"
        );
        assert_eq!(
            system.processes().len(),
            1,
            "single-PID refresh must not become an all-process snapshot"
        );
    }

    #[test]
    fn rust_targets_map_to_gnu_system_types_and_makefile_policy() {
        for (target, expected) in [
            ("macos", "darwin"),
            ("linux", "gnu/linux"),
            ("freebsd", "berkeley-unix"),
            ("netbsd", "berkeley-unix"),
            ("openbsd", "berkeley-unix"),
            ("dragonfly", "berkeley-unix"),
            ("windows", "windows-nt"),
            ("solaris", "usg-unix-v"),
            ("hurd", "gnu"),
            ("android", "android"),
        ] {
            assert_eq!(gnu_system_type_for_target(target), expected, "{target}");
        }
        for (system_type, expected) in [
            ("darwin", "makefile-bsdmake-mode"),
            ("berkeley-unix", "makefile-bsdmake-mode"),
            ("gnu/linux", "makefile-gmake-mode"),
            ("windows-nt", "makefile-gmake-mode"),
            ("android", "makefile-gmake-mode"),
        ] {
            assert_eq!(
                gnu_default_makefile_mode_for_system_type(system_type),
                expected,
                "{system_type}"
            );
        }
    }
}

pub(crate) fn expand_file_name(path: &str, base: Option<&str>) -> String {
    let home = std::env::var("HOME").ok();
    expand_file_name_with_home(path, base, home.as_deref())
}

/// fileio.c:Fexpand_file_name on POSIX for host text, its handlers and
/// the buffer's `default-directory' settled: `expand_file_name_core' of
/// PATH, BASE (expanded first when not absolute and not PATH itself) and
/// HOME, the text kept as it is when that returns it unchanged.
fn expand_file_name_with_home(path: &str, base: Option<&str>, home: Option<&str>) -> String {
    let nm = path.as_bytes();
    let tilde = tilde_prefix(
        nm,
        || {
            // get_homedir: HOME, else the passwd entry's directory, else "";
            // a relative one spliced onto the directory Emacs started in
            // (emacs_wd, the process's working directory here).
            match home
                .map(str::to_string)
                .or_else(current_user_home_directory)
            {
                None => Vec::new(),
                Some(home) if home.starts_with('/') => home.into_bytes(),
                Some(home) => (default_directory() + &home).into_bytes(),
            }
        },
        |user| {
            std::str::from_utf8(user)
                .ok()
                .and_then(user_home_directory)
                .map(String::into_bytes)
        },
    );
    let expanded = expand_file_name_core(nm, tilde, || {
        let base = base.map(str::to_string).unwrap_or_else(default_directory);
        // A DEFAULT-DIRECTORY that is not absolute is expanded first.
        if base.starts_with('/') || base == path {
            base.into_bytes()
        } else {
            expand_file_name_with_home(&base, None, home).into_bytes()
        }
    });
    match expanded {
        None => path.to_string(),
        Some(bytes) => String::from_utf8(bytes)
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned()),
    }
}

/// What a leading `~' of NM stands for in Fexpand_file_name: `~' alone
/// or before a slash is HOME (get_homedir), `~USER' a known USER's home
/// (user_homedir); the directory's bytes and how many bytes of NM it
/// replaces.  None for no `~' or an unknown user, which stays as it is.
fn tilde_prefix(
    nm: &[u8],
    home: impl FnOnce() -> Vec<u8>,
    user_home: impl FnOnce(&[u8]) -> Option<Vec<u8>>,
) -> Option<(Vec<u8>, usize)> {
    if nm.first() != Some(&b'~') {
        return None;
    }
    let user_end = nm[1..]
        .iter()
        .position(|&byte| byte == b'/')
        .map_or(nm.len(), |at| at + 1);
    if user_end == 1 {
        return Some((home(), 1));
    }
    user_home(&nm[1..user_end]).map(|dir| (dir, user_end))
}

/// The expansion proper of fileio.c:Fexpand_file_name on POSIX, on the
/// bytes of NM: None when NM is absolute with no `/.', `/..' or repeated
/// slash (a leading `//' aside), which Fexpand_file_name returns as it
/// is.  Else NM with TILDE's directory for its `~' prefix, or under
/// DEFAULT (the expanded DEFAULT-DIRECTORY, asked for only then) when it
/// is relative, canonicalized as the C loop does: `/.' dropped,
/// `/foo/..' dropped (a leading `/..', the superroot, kept), repeated
/// slashes collapsed but a leading `//'.
fn expand_file_name_core(
    nm: &[u8],
    tilde: Option<(Vec<u8>, usize)>,
    default: impl FnOnce() -> Vec<u8>,
) -> Option<Vec<u8>> {
    let sep = |at: usize| nm.get(at) == Some(&b'/');
    let end = |at: usize| at >= nm.len();
    if sep(0) {
        let lose = (0..nm.len()).any(|p| {
            sep(p)
                && ((nm.get(p + 1) == Some(&b'.')
                    && (sep(p + 2)
                        || end(p + 2)
                        || (nm.get(p + 2) == Some(&b'.') && (sep(p + 3) || end(p + 3)))))
                    || (sep(p + 1) && (p != 0 || sep(p + 2))))
        });
        if !lose {
            return None;
        }
    }
    let (newdir, rest) = match tilde {
        Some((dir, consumed)) => (Some(dir), &nm[consumed..]),
        None => (None, nm),
    };
    let newdir = newdir.or_else(|| (rest.first() != Some(&b'/')).then(default));
    let mut target = Vec::with_capacity(rest.len() + newdir.as_ref().map_or(0, Vec::len) + 2);
    if let Some(newdir) = &newdir {
        // Any slash at newdir's end ignored, unless it is just "/" or "//".
        let mut length = newdir.len();
        while length > 1 && newdir[length - 1] == b'/' && !(length == 2 && newdir[0] == b'/') {
            length -= 1;
        }
        let newdir = &newdir[..length];
        if rest.is_empty() || rest[0] == b'/' {
            target.extend_from_slice(newdir);
        } else if newdir.is_empty() {
            // file_name_as_directory of "".
            target.extend_from_slice(b"./");
        } else {
            target.extend_from_slice(newdir);
            if newdir.last() != Some(&b'/') {
                target.push(b'/');
            }
        }
    }
    target.extend_from_slice(rest);
    // The C loop stops at a NUL, which a DEFAULT-DIRECTORY argument may
    // hold (only NAME and the buffer's directory are checked for one).
    if let Some(nul) = target.iter().position(|&byte| byte == 0) {
        target.truncate(nul);
    }
    Some(canonicalize_expanded_file_name(&target))
}

/// The canonicalization loop of Fexpand_file_name on POSIX.
fn canonicalize_expanded_file_name(p: &[u8]) -> Vec<u8> {
    let mut o: Vec<u8> = Vec::with_capacity(p.len());
    let sep = |at: usize| p.get(at) == Some(&b'/');
    let end = |at: usize| at >= p.len();
    let mut i = 0;
    while i < p.len() {
        if p[i] != b'/' {
            o.push(p[i]);
            i += 1;
        } else if p.get(i + 1) == Some(&b'.') && (sep(i + 2) || end(i + 2)) {
            // "/." as the whole name keeps its "/"; otherwise it goes.
            if o.is_empty() && end(i + 2) {
                o.push(b'/');
            }
            i += 2;
        } else if p.get(i + 1) == Some(&b'.')
            && p.get(i + 2) == Some(&b'.')
            && !o.is_empty()
            && (sep(i + 3) || end(i + 3))
        {
            while let Some(byte) = o.pop() {
                if byte == b'/' {
                    break;
                }
            }
            // The initial "/" is kept only when this is the whole name.
            if o.is_empty() && p.first() == Some(&b'/') && end(i + 3) {
                o.push(b'/');
            }
            i += 3;
        } else if sep(i + 1) && (i != 0 || sep(i + 2)) {
            // Repeated slashes collapse, a leading "//" aside.
            i += 1;
        } else {
            o.push(p[i]);
            i += 1;
        }
    }
    o
}

/// get_homedir's fallback: the passwd entry of the user running Emacs.
fn current_user_home_directory() -> Option<String> {
    #[cfg(unix)]
    {
        user_account(UserAccountQuery::Uid(unsafe { libc::getuid() }))
            .and_then(|account| account.home)
    }
    #[cfg(not(unix))]
    {
        None
    }
}

/// The string bytes of VALUE and whether they are multibyte.
fn lisp_string_bytes(value: &Value) -> Option<(Vec<u8>, bool)> {
    match value.kind() {
        Kind::StringObject(state) => {
            let state = state.borrow();
            Some((state.bytes().to_vec(), state.is_multibyte()))
        }
        _ => None,
    }
}

/// CHECK_STRING_NULL_BYTES: a file name may hold no NUL.
fn check_string_null_bytes(value: &Value, bytes: &[u8]) -> Result<(), LispError> {
    if bytes.contains(&0) {
        Err(LispError::WrongTypeArgument("filenamep".into(), *value))
    } else {
        Ok(())
    }
}

/// Fexpand_file_name's call3 of a file name HANDLER: its string, else
/// the handler is invalid.
fn call_expand_file_name_handler(
    interp: &mut Interpreter,
    env: &mut Env,
    handler: Value,
    name: Value,
    default_directory: Value,
) -> Result<Value, LispError> {
    // call3 (handler, ...): Ffuncall, which loads an autoloaded handler.
    let (function, original_name) = match handler.kind() {
        Kind::Symbol(symbol) => (interp.lookup_function_symbol(&symbol, env)?, Some(symbol)),
        other => (other.value(), None),
    };
    let handled = interp.call_function_value_named_by(
        function,
        original_name,
        &[expand_file_name_operation(), name, default_directory],
        env,
    )?;
    if handled.is_string() {
        Ok(handled)
    } else {
        Err(crate::lisp::primitives::values::doprnt_error(
            interp,
            "Invalid handler in `file-name-handler-alist'",
            &[],
        ))
    }
}

/// Ffind_file_name_handler of a Lisp string for `expand-file-name'.
fn expand_file_name_handler(
    interp: &mut Interpreter,
    env: &mut Env,
    name: &Value,
) -> Result<Option<Value>, LispError> {
    let text = string_text(name)?;
    find_file_name_handler(interp, env, &text, expand_file_name_operation())
}

/// get_homedir: HOME from `process-environment', else the passwd entry of
/// LOGNAME or USER, else of the uid, else ""; a relative one is put after
/// the directory Emacs started in.
fn get_homedir_bytes(interp: &Interpreter) -> Vec<u8> {
    let egetenv = |variable: &[u8]| {
        crate::lisp::primitives::getenv_internal(interp, variable, &Value::Nil)
            .ok()
            .flatten()
    };
    let home = egetenv(b"HOME").or_else(|| {
        let by_name = [b"LOGNAME".as_slice(), b"USER".as_slice()]
            .into_iter()
            .find_map(|variable| {
                let user = egetenv(variable)?;
                let user = std::ffi::CString::new(user).ok()?;
                user_account(UserAccountQuery::Name(&user))
            });
        by_name
            .or_else(|| user_account(UserAccountQuery::Uid(unsafe { libc::getuid() })))
            .and_then(|account| account.home)
            .map(String::into_bytes)
    });
    match home {
        None => Vec::new(),
        Some(home) if home.first() == Some(&b'/') => home,
        Some(home) => {
            let mut absolute = default_directory_bytes();
            absolute.extend_from_slice(&home);
            absolute
        }
    }
}

/// fileio.c:Fexpand_file_name: NAME's handler, else DEFAULT-DIRECTORY
/// settled (the buffer's `default-directory' for nil, made absolute
/// against `invocation-directory' or the root; "/" for no string; its
/// handler; itself expanded when relative unless it is NAME itself), the
/// two made of one multibyteness as GNU makes them, and
/// `expand_file_name_core' of NAME's bytes: an absolute NAME it keeps is
/// returned itself, the result's handler consulted again.  `~' is
/// get_homedir's, DECODE_FILE'd for a multibyte NAME, which a multibyte
/// home makes multibyte; `~USER' is user_homedir's, DECODE_FILE'd for a
/// multibyte NAME.
pub(crate) fn fexpand_file_name(
    interp: &mut Interpreter,
    env: &mut Env,
    name: Value,
    default_directory: Value,
) -> Result<Value, LispError> {
    let Some((name_bytes, _)) = lisp_string_bytes(&name) else {
        return Err(LispError::WrongTypeArgument("stringp".into(), name));
    };
    check_string_null_bytes(&name, &name_bytes)?;
    if let Some(handler) = expand_file_name_handler(interp, env, &name)? {
        return call_expand_file_name_handler(interp, env, handler, name, default_directory);
    }
    let root = || Value::string("/");
    let mut default_directory = default_directory;
    if default_directory.is_nil() {
        let dir = interp
            .symbol_value_key(cached_symbol!("default-directory"))
            .unwrap_or(Value::Nil);
        if let Some((dir_bytes, _)) = lisp_string_bytes(&dir) {
            if dir_bytes.first() == Some(&b'/') {
                check_string_null_bytes(&dir, &dir_bytes)?;
                default_directory = dir;
            } else {
                let absdir = interp
                    .symbol_value_key(cached_symbol!("invocation-directory"))
                    .filter(|value| {
                        lisp_string_bytes(value)
                            .is_some_and(|(bytes, _)| bytes.first() == Some(&b'/'))
                    })
                    .unwrap_or_else(root);
                default_directory = fexpand_file_name(interp, env, dir, absdir)?;
            }
        }
    }
    if !default_directory.is_string() {
        default_directory = root();
    }
    if let Some(handler) = expand_file_name_handler(interp, env, &default_directory)? {
        return call_expand_file_name_handler(interp, env, handler, name, default_directory);
    }
    // The EQ test avoids infinite recursion.
    if default_directory.word() != name.word()
        && lisp_string_bytes(&default_directory)
            .is_some_and(|(bytes, _)| bytes.first() != Some(&b'/'))
    {
        default_directory = fexpand_file_name(interp, env, default_directory, Value::Nil)?;
        if let Some(handler) = expand_file_name_handler(interp, env, &default_directory)? {
            return call_expand_file_name_handler(interp, env, handler, name, default_directory);
        }
    }
    let (nm, mut multibyte) = lisp_string_bytes(&name).expect("checked string");
    let (mut defdir, defdir_multibyte) =
        lisp_string_bytes(&default_directory).expect("a settled string");
    let mut name = name;
    // Of a multibyte and a unibyte string, a pure-ASCII one takes the
    // other's multibyteness, its bytes kept; when both are non-ASCII the
    // multibyte one becomes its bytes, unibyte.  GNU's scan for a
    // non-ASCII byte stops at a NUL.
    let ascii = |bytes: &[u8]| {
        bytes
            .iter()
            .find(|&&byte| byte == 0 || !byte.is_ascii())
            .is_none_or(|&byte| byte == 0)
    };
    if multibyte && !defdir_multibyte {
        if nm.is_ascii() || !ascii(&defdir) {
            name = crate::lisp::primitives::bytes_to_unibyte_value(&nm);
            multibyte = false;
        } else {
            default_directory = make_specified_string(defdir.clone(), true)
                .map_err(|error| LispError::Signal(error.to_string()))?;
        }
    } else if !multibyte && defdir_multibyte {
        if nm.is_ascii() {
            name = make_specified_string(nm.clone(), true)
                .map_err(|error| LispError::Signal(error.to_string()))?;
            multibyte = true;
        } else {
            default_directory = crate::lisp::primitives::bytes_to_unibyte_value(&defdir);
        }
    }
    let tilde = if nm.first() == Some(&b'~') {
        let mut home_multibyte = false;
        let tilde = tilde_prefix(
            &nm,
            || {
                let home = get_homedir_bytes(interp);
                // build_string: multibyte when the bytes are valid
                // multibyte text that is not all ASCII.
                let tem = make_string(home.clone()).ok();
                let tem_multibyte = tem
                    .as_ref()
                    .and_then(lisp_string_bytes)
                    .is_some_and(|(_, multibyte)| multibyte);
                if multibyte && !tem_multibyte {
                    decode_file_name(interp, &home)
                        .ok()
                        .and_then(|decoded| lisp_string_bytes(&decoded))
                        .map_or(home, |(bytes, _)| bytes)
                } else {
                    home_multibyte = !multibyte && tem_multibyte;
                    home
                }
            },
            |user| {
                // user_homedir: getpwnam's directory, unless it is relative.
                let user = std::ffi::CString::new(user).ok()?;
                let home = user_account(UserAccountQuery::Name(&user))?
                    .home
                    .filter(|home| home.starts_with('/'))?
                    .into_bytes();
                Some(if multibyte {
                    decode_file_name(interp, &home)
                        .ok()
                        .and_then(|decoded| lisp_string_bytes(&decoded))
                        .map_or(home, |(bytes, _)| bytes)
                } else {
                    home
                })
            },
        );
        if home_multibyte {
            multibyte = true;
        }
        tilde
    } else {
        None
    };
    let Some(target) = expand_file_name_core(&nm, tilde, || std::mem::take(&mut defdir)) else {
        return Ok(name);
    };
    let result = make_specified_string(target, multibyte)
        .map_err(|error| LispError::Signal(error.to_string()))?;
    // "/foo/../user@host:/bar" expanded is a name a handler takes.
    if let Some(handler) = expand_file_name_handler(interp, env, &result)? {
        return call_expand_file_name_handler(interp, env, handler, result, default_directory);
    }
    Ok(result)
}

pub(crate) fn expand_file_name_runtime(
    interp: &mut Interpreter,
    env: &mut Env,
    path: &str,
    base: Option<&str>,
) -> Result<String, LispError> {
    validate_file_name(path)?;
    if let Some(base) = base {
        validate_file_name(base)?;
    }
    // Fexpand_file_name substitutes the current buffer's `default-directory'
    // for a nil DEFAULT-DIRECTORY before anything else.  Callers that pass
    // None must therefore resolve a relative NAME against that Lisp value,
    // never against the process working directory.
    let current_directory;
    let base = match base {
        Some(base) => Some(base),
        None => {
            current_directory = interp
                .symbol_value_key(cached_symbol!("default-directory"))
                .and_then(|value| string_like(&value).map(|string| string.text));
            current_directory.as_deref()
        }
    };
    // GNU resolves an explicitly relative DEFAULT-DIRECTORY against the
    // buffer's default-directory before it chooses a file-name handler.  In
    // particular, `("..", "./")' must retain a remote current directory.
    let mut resolved_base = base.map(str::to_string);
    if let Some(relative_base) = base.filter(|base| !file_name_absolute_p(base))
        && let Some(default_directory) = interp
            .symbol_value_key(cached_symbol!("default-directory"))
            .and_then(|value| string_like(&value).map(|string| string.text))
        && default_directory != relative_base
    {
        resolved_base = Some(expand_file_name_runtime(
            interp,
            env,
            relative_base,
            Some(&default_directory),
        )?);
    }
    let base = resolved_base.as_deref();
    let handler = if let Some(handler) =
        find_file_name_handler(interp, env, path, expand_file_name_operation())?
    {
        Some(handler)
    } else if let Some(base) = base {
        find_file_name_handler(interp, env, base, expand_file_name_operation())?
    } else {
        None
    };
    if let Some(handler) = handler {
        let handled = call_expand_file_name_handler(
            interp,
            env,
            handler,
            Value::String(SharedText::new(path.to_string())),
            base.map(|value| Value::String(SharedText::new(value.to_string())))
                .unwrap_or(Value::Nil),
        )?;
        return string_text(&handled);
    }
    Ok(expand_file_name_in_env(interp, path, base))
}

/// The canonical name files.el records in `buffer-file-truename', for
/// the tests' expectations.
///
/// Visiting APIs keep the spelling requested by Lisp in `buffer-file-name',
/// while this companion value resolves host aliases such as macOS's
/// `/var' -> `/private/var' symlink.  If the final component does not exist,
/// retain the expanded name, matching `file-truename' at our current host
/// abstraction boundary.
#[cfg(test)]
pub(crate) fn canonical_file_name(interp: &Interpreter, path: &str) -> Result<String, LispError> {
    let preserve_directory_syntax = path.ends_with(std::path::MAIN_SEPARATOR);
    let mut candidate = normalize_path(&host_file_name(interp, path)?);
    // The resolved host name, DECODE_FILE'd back to its text.
    let render = |candidate: &Path| -> Result<String, LispError> {
        let (text, _) = decode_host_file_name_text(interp, candidate.as_os_str())?;
        Ok(if preserve_directory_syntax {
            file_name_as_directory(&text)
        } else {
            text
        })
    };

    // `std::fs::canonicalize' gives up as soon as the final target is
    // missing.  GNU file-truename instead resolves every existing symlinked
    // prefix and then preserves the unresolved suffix.  Iterate rather than
    // recurse so long chains and cycles have a fixed, explicit hop bound.
    for _ in 0..64 {
        let components = candidate
            .components()
            .map(|component| component.as_os_str().to_owned())
            .collect::<Vec<_>>();
        let mut prefix = PathBuf::new();
        let mut replacement = None;
        for (index, component) in components.iter().enumerate() {
            prefix.push(component);
            let Ok(metadata) = fs::symlink_metadata(&prefix) else {
                continue;
            };
            if !metadata.file_type().is_symlink() {
                continue;
            }
            let Ok(target) = fs::read_link(&prefix) else {
                continue;
            };
            let mut resolved = if target.is_absolute() {
                target
            } else {
                prefix
                    .parent()
                    .map(|parent| parent.join(&target))
                    .unwrap_or(target)
            };
            resolved.extend(components.iter().skip(index + 1));
            replacement = Some(normalize_path(&resolved));
            break;
        }
        let Some(resolved) = replacement else {
            return render(&candidate);
        };
        candidate = resolved;
    }

    render(&candidate)
}

/// process.c:remove_slash_colon: NAME without the "/:" that quotes it,
/// for the names callproc.c and process.c hand to the system.
pub(crate) fn remove_slash_colon(name: &str) -> String {
    name.strip_prefix("/:").unwrap_or(name).to_string()
}

pub(crate) fn expand_file_name_in_env(
    interp: &Interpreter,
    path: &str,
    base: Option<&str>,
) -> String {
    // fileio.c reads the home directory only for a `~' (get_homedir in
    // the `~' branch); reading `process-environment' for every expansion
    // walked and copied the whole list (45 us an `expand-file-name').
    let needs_home = path.starts_with('~') || base.is_some_and(|base| base.starts_with('~'));
    let home = if needs_home {
        lisp_environment_string(interp, "HOME")
    } else {
        None
    };
    expand_file_name_with_home(path, base, home.as_deref())
}

pub(crate) fn lisp_environment_string(interp: &Interpreter, variable: &str) -> Option<String> {
    // egetenv: getenv_internal's bytes, read back as make_string reads them.
    let value = getenv_internal(interp, variable.as_bytes(), &Value::Nil)
        .ok()
        .flatten()?;
    make_string(value)
        .ok()
        .and_then(|value| string_like(&value).map(|string| string.text))
}

/// fileio.c:search_embedded_absfilename: where an absolute file name
/// starts after a slash in the bytes NM (`//', `/~/', or `/~USER/' for a
/// known USER), the earliest; None when none does.
fn search_embedded_absfilename(nm: &[u8]) -> Option<usize> {
    (1..nm.len()).find(|&p| nm[p - 1] == b'/' && file_name_absolute_p_bytes(&nm[p..]))
}

/// fileio.c:file_name_absolute_p over a name's bytes, read as the C
/// string they are: `/', `~' alone or before a slash, or `~USER' for a
/// USER with an absolute home directory (user_homedir).
fn file_name_absolute_p_bytes(name: &[u8]) -> bool {
    match name.first() {
        Some(b'/') => true,
        Some(b'~') => {
            let rest = &name[1..];
            let length = rest
                .iter()
                .position(|byte| matches!(byte, 0 | b'/'))
                .unwrap_or(rest.len());
            matches!(rest.first(), None | Some(0 | b'/'))
                || std::str::from_utf8(&rest[..length])
                    .ok()
                    .and_then(user_home_directory)
                    .is_some_and(|home| home.starts_with('/'))
        }
        _ => false,
    }
}

/// fileio.c:Fsubstitute_in_file_name past its handler lookup (the
/// dispatcher's): FILENAME from the slash of an embedded absolute name
/// on, substituted afresh, handler included; else what Lisp
/// `substitute-env-in-file-name' makes of it when that is defined, cut
/// again at an embedded absolute name, and FILENAME itself when nothing
/// changed.
pub(crate) fn substitute_in_file_name(
    interp: &mut Interpreter,
    env: &mut Env,
    filename: Value,
) -> Result<Value, LispError> {
    let Kind::StringObject(state) = filename.kind() else {
        return Err(wrong_type_argument("stringp", filename));
    };
    let (nm, multibyte) = {
        let state = state.borrow();
        (state.bytes().to_vec(), state.is_multibyte())
    };
    if let Some(p) = search_embedded_absfilename(&nm) {
        let name = super::make_specified_string(nm[p..].to_vec(), multibyte)
            .map_err(|error| LispError::Signal(error.to_string()))?;
        return super::call(interp, "substitute-in-file-name", &[name], env);
    }
    let mut filename = filename;
    let substitute = crate::lisp::types::SymbolName::from("substitute-env-in-file-name");
    if interp
        .raw_function_binding_symbol(&substitute, env)
        .is_some_and(|binding| !binding.is_nil())
    {
        let tmp = interp.call_function_value(
            Value::symbol("substitute-env-in-file-name"),
            None,
            &[filename],
            env,
        )?;
        if tmp.eq_value(filename) {
            return Ok(filename);
        }
        filename = tmp;
    } else {
        return Ok(filename);
    }
    let Kind::StringObject(state) = filename.kind() else {
        return Err(wrong_type_argument("stringp", filename));
    };
    let xnm = state.borrow().bytes().to_vec();
    let mut start = 0;
    while let Some(p) = search_embedded_absfilename(&xnm[start..]) {
        start += p;
    }
    if start == 0 {
        return Ok(filename);
    }
    super::make_specified_string(xnm[start..].to_vec(), multibyte)
        .map_err(|error| LispError::Signal(error.to_string()))
}

/// fileio.c:user_homedir: the absolute home directory of the passwd
/// entry NAME, or None for an unknown user or a relative directory.
pub(crate) fn user_home_directory(name: &str) -> Option<String> {
    if name.is_empty() {
        return None;
    }
    #[cfg(unix)]
    {
        std::ffi::CString::new(name)
            .ok()
            .and_then(|name| user_account(UserAccountQuery::Name(&name)))
            .and_then(|account| account.home)
    }
    #[cfg(not(unix))]
    {
        current_user_login_name()
            .filter(|login| login == name)
            .and_then(|_| std::env::var("HOME").ok())
    }
}

pub(crate) fn current_user_login_name() -> Option<String> {
    let configured = std::env::var("LOGNAME")
        .ok()
        .filter(|value| !value.is_empty())
        .or_else(|| std::env::var("USER").ok().filter(|value| !value.is_empty()));
    #[cfg(unix)]
    {
        configured.or_else(|| current_user_id().ok().and_then(user_name_from_uid))
    }
    #[cfg(not(unix))]
    {
        configured.or_else(|| {
            std::env::var("USERNAME")
                .ok()
                .filter(|value| !value.is_empty())
        })
    }
}

pub(crate) fn current_real_user_login_name() -> Option<String> {
    #[cfg(unix)]
    {
        current_real_user_id().ok().and_then(user_name_from_uid)
    }
    #[cfg(not(unix))]
    {
        current_user_login_name()
    }
}

pub(crate) fn system_name_value() -> String {
    // GNU resolves the host identity in-process with gethostname (or the
    // platform equivalent); it consults no environment variable.  `sysinfo`
    // provides that same boundary without spawning `hostname` on every
    // Lisp call.  The HOSTNAME/COMPUTERNAME overrides that used to sit in
    // front of it were identity dress-up (finding 65's class) and are gone.
    sysinfo::System::host_name().unwrap_or_else(|| "localhost".into())
}

pub(crate) fn current_user_full_name() -> Option<String> {
    // editfns.c consults $NAME then the passwd entry; the private
    // EMAXX_USER_FULL_NAME knob ahead of it was identity dress-up
    // (finding 65's class) and is gone.
    std::env::var("NAME")
        .ok()
        .filter(|value| !value.is_empty())
        .or_else(|| {
            current_user_login_name()
                .as_deref()
                .and_then(user_full_name_from_login)
        })
        .or_else(|| current_user_id().ok().and_then(user_full_name_from_uid))
}

pub(crate) fn emacs_version_value() -> String {
    // The GNU release Emaxx mirrors.  GNU reports two components ("30.2");
    // the crate version cannot be the source, since Cargo's semver demands
    // three ("30.2.0") and the difference is Lisp-visible in
    // `emacs-version'.  This was also an env knob (EMAXX_EMACS_VERSION)
    // that let a caller change the runtime's reported identity; a
    // measured subject's identity is not configurable, so the knob is
    // gone (finding 65).
    "30.2".to_string()
}

pub(crate) fn system_configuration() -> String {
    // emacs.c: EMACS_CONFIGURATION, the host triple recorded when the
    // build was configured -- computed by build.rs at build time, never at
    // run time, so it keeps its kernel release after the host updates.  No
    // env override: a runtime's reported identity is not configurable
    // (finding 65 removed the version knob; this one went with it).
    env!("EMAXX_SYSTEM_CONFIGURATION").to_string()
}

pub(crate) fn file_name_directory(path: &str) -> Option<String> {
    path.rfind('/').map(|index| path[..=index].to_string())
}

pub(crate) fn file_name_nondirectory(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_string()
}

pub(crate) fn file_name_as_directory(path: &str) -> String {
    if path.is_empty() {
        "./".into()
    } else if path.ends_with('/') {
        path.to_string()
    } else {
        format!("{path}/")
    }
}

pub(crate) fn directory_file_name(path: &str) -> String {
    if path.is_empty() {
        return String::new();
    }
    if path.chars().all(|ch| ch == '/') {
        return if path.len() == 2 {
            "//".into()
        } else {
            "/".into()
        };
    }
    path.trim_end_matches('/').to_string()
}

pub(crate) fn directory_name_p(path: &str) -> bool {
    path.ends_with('/')
}

pub(crate) fn file_name_absolute_p(path: &str) -> bool {
    if path.starts_with('/') {
        return true;
    }
    if path == "~" || path.starts_with("~/") {
        return true;
    }
    if let Some(rest) = path.strip_prefix('~') {
        // fileio.c:file_name_absolute_p: `~user' is absolute when that
        // user has a home directory.
        let user = rest.split('/').next().unwrap_or_default();
        return user_home_directory(user).is_some();
    }
    false
}

/// lisp.h:CHECK_STRING_NULL_BYTES on a file name: no system takes a NUL
/// in one.
pub(crate) fn validate_file_name(path: &str) -> Result<(), LispError> {
    if path.contains('\0') {
        Err(LispError::WrongTypeArgument(
            "filenamep".into(),
            Value::String(SharedText::from_host_str(path)),
        ))
    } else {
        Ok(())
    }
}

/// The coding system file names are converted with:
/// `file-name-coding-system', else `default-file-name-coding-system'
/// (coding.c:encode_file_name_1 and decode_file_name), checked as
/// code_convert_string checks it.
fn file_name_coding(
    interp: &Interpreter,
) -> Result<Option<crate::lisp::types::SymbolName>, LispError> {
    for variable in [
        cached_symbol!("file-name-coding-system"),
        cached_symbol!("default-file-name-coding-system"),
    ] {
        if let Some(coding) = interp
            .symbol_value_key(variable)
            .filter(|value| !value.is_nil())
        {
            return super::checked_coding_name(interp, &coding);
        }
    }
    Ok(None)
}

/// coding.c:encode_file_name, ENCODE_FILE: the bytes the host gets for
/// NAME, a file name in its text view.  A unibyte name (ASCII and raw
/// bytes) passes as its bytes; a multibyte one is encoded with
/// `file_name_coding', or with neither variable set is its internal
/// representation.  A NUL in the result is a `filenamep' error, the
/// datum the encoded name.
pub(crate) fn encode_file_name(interp: &Interpreter, name: &str) -> Result<Vec<u8>, LispError> {
    let bytes = if name.is_ascii() {
        name.as_bytes().to_vec()
    } else if name
        .chars()
        .all(|ch| ch.is_ascii() || is_raw_byte_regex_char(ch))
    {
        name.chars()
            .map(|ch| raw_byte_from_regex_char(ch).unwrap_or(ch as u8))
            .collect()
    } else {
        match file_name_coding(interp)? {
            None => internal_multibyte_name_bytes(name),
            Some(coding)
                if coding.is(cached_symbol!("utf-8"))
                    || coding.is(cached_symbol!("utf-8-unix")) =>
            {
                super::encode_internal_multibyte_bytes(name)?
            }
            Some(coding) => super::encode_text_bytes(
                interp,
                &StringLike {
                    text: name.to_string(),
                    props: None,
                    multibyte: true,
                    extended_chars: Vec::new(),
                },
                &coding,
                false,
                false,
                &[],
            )?,
        }
    };
    if bytes.contains(&0) {
        return Err(LispError::WrongTypeArgument(
            "filenamep".into(),
            super::bytes_to_unibyte_value(&bytes),
        ));
    }
    Ok(bytes)
}

/// NAME's internal multibyte representation: UTF-8, a raw byte as its
/// two-byte C0/C1 form (character.h CHAR_STRING of a byte8 char).
fn internal_multibyte_name_bytes(name: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(name.len());
    for ch in name.chars() {
        if let Some(byte) = raw_byte_from_regex_char(ch) {
            bytes.extend([0xC0 | ((byte >> 6) & 1), 0x80 | (byte & 0x3F)]);
        } else {
            let mut encoded = [0u8; 4];
            bytes.extend_from_slice(ch.encode_utf8(&mut encoded).as_bytes());
        }
    }
    bytes
}

/// ENCODE_FILE of NAME as a host path.
pub(crate) fn host_file_name(interp: &Interpreter, name: &str) -> Result<PathBuf, LispError> {
    use std::os::unix::ffi::OsStringExt;
    Ok(PathBuf::from(std::ffi::OsString::from_vec(
        encode_file_name(interp, name)?,
    )))
}

/// coding.c:decode_file_name, DECODE_FILE: the Lisp file name for the
/// host's BYTES.  Without a coding system the bytes as a unibyte string;
/// ASCII bytes stay unibyte (code_convert_string's ASCII shortcut);
/// anything else decoded into a multibyte string, an invalid byte a raw
/// byte.
pub(crate) fn decode_file_name(interp: &Interpreter, bytes: &[u8]) -> Result<Value, LispError> {
    let Some(coding) = file_name_coding(interp)? else {
        return Ok(super::bytes_to_unibyte_value(bytes));
    };
    let unix = coding.with_name_bytes(|name| name.ends_with(b"-unix"));
    if bytes.is_ascii()
        && super::coding_system_is_ascii_compatible(interp, &coding)
        && (unix || !bytes.contains(&b'\r'))
    {
        return Ok(super::bytes_to_unibyte_value(bytes));
    }
    if coding.is(cached_symbol!("utf-8-unix"))
        || (coding.is(cached_symbol!("utf-8")) && !bytes.contains(&b'\r'))
    {
        return Ok(make_shared_string_value_with_multibyte(
            super::decode_utf8_bytes(bytes),
            None,
            true,
        ));
    }
    // decode_coding_object: a charset decoder's runs keep their
    // `charset' property.
    let mut decoded =
        super::decode_coding_object(interp, super::DecodeSource::Bytes(bytes), &coding, None)?
            .decoded;
    let props = super::decoded_annotation_props(&mut decoded);
    Ok(make_shared_string_value_with_extended_chars(
        decoded.text,
        props,
        true,
        decoded.extended,
    ))
}

/// DECODE_FILE of a host NAME as its text and whether it is multibyte.
pub(crate) fn decode_host_file_name_text(
    interp: &Interpreter,
    name: &std::ffi::OsStr,
) -> Result<(String, bool), LispError> {
    use std::os::unix::ffi::OsStrExt;
    let value = decode_file_name(interp, name.as_bytes())?;
    let string = string_like(&value).expect("a decoded file name is a string");
    Ok((string.text, string.multibyte))
}

/// DECODE_FILE of a host path.
pub(crate) fn decode_host_file_name(interp: &Interpreter, path: &Path) -> Result<Value, LispError> {
    use std::os::unix::ffi::OsStrExt;
    decode_file_name(interp, path.as_os_str().as_bytes())
}

/// `file_name_coding' after CHECK_CODING_SYSTEM's Fcheck_coding_system
/// has evaluated the coding system's pending `coding-system-define-form'
/// (an autoloaded coding system), as code_convert_string's check does.
fn loaded_file_name_coding(
    interp: &mut Interpreter,
    env: &mut Env,
) -> Result<Option<crate::lisp::types::SymbolName>, LispError> {
    for variable in [
        cached_symbol!("file-name-coding-system"),
        cached_symbol!("default-file-name-coding-system"),
    ] {
        if let Some(coding) = interp
            .symbol_value_key(variable)
            .filter(|value| !value.is_nil())
        {
            super::load_coding_system(interp, &coding, env)?;
            return super::checked_coding_name(interp, &coding);
        }
    }
    Ok(None)
}

/// coding.c:encode_file_name, ENCODE_FILE of the Lisp string NAME: NAME
/// itself when it is unibyte or no file-name coding system is set, else
/// convert_string_nocopy's encoding of it, which code_convert_string's
/// ASCII fast path leaves NAME itself.  A NUL in the result is
/// CHECK_STRING_NULL_BYTES's `filenamep' error on the encoded string.
pub(crate) fn encode_file_value(
    interp: &mut Interpreter,
    env: &mut Env,
    name: Value,
) -> Result<Value, LispError> {
    let multibyte =
        matches!(name.kind(), Kind::StringObject(state) if state.borrow().is_multibyte());
    let coding = if multibyte {
        loaded_file_name_coding(interp, env)?
    } else {
        None
    };
    let encoded = match coding {
        Some(coding) => {
            super::encode_coding_value_recording(interp, &name, Some(coding), true, false, env)?
        }
        None => name,
    };
    if let Kind::StringObject(state) = encoded.kind()
        && state.borrow().bytes().contains(&0)
    {
        return Err(LispError::WrongTypeArgument("filenamep".into(), encoded));
    }
    Ok(encoded)
}

/// coding.c:decode_file_name, DECODE_FILE of the Lisp string NAME: NAME
/// itself without a file-name coding system, else convert_string_nocopy's
/// decoding of it (NAME itself again under the ASCII fast path).
pub(crate) fn decode_file_value(
    interp: &mut Interpreter,
    env: &mut Env,
    name: Value,
) -> Result<Value, LispError> {
    match loaded_file_name_coding(interp, env)? {
        Some(coding) => super::decode_coding_text_recording(
            interp,
            &name,
            Some(coding),
            true,
            false,
            None,
            false,
            env,
        ),
        None => Ok(name),
    }
}

/// process.c:remove_slash_colon of the Lisp string NAME: without the "/:"
/// that quotes it, a new string of NAME's multibyteness and without its
/// properties (make_specified_string), else NAME itself.
pub(crate) fn remove_slash_colon_value(
    interp: &mut Interpreter,
    name: Value,
) -> Result<Value, LispError> {
    let Kind::StringObject(state) = name.kind() else {
        return Ok(name);
    };
    let (rest, multibyte) = {
        let state = state.borrow();
        match state.bytes() {
            [b'/', b':', rest @ ..] => (rest.to_vec(), state.is_multibyte()),
            _ => return Ok(name),
        }
    };
    super::make_specified_string(rest, multibyte)
        .map_err(|error| super::string_storage_error(interp, error))
}

/// SSDATA (NAME), a name ENCODE_FILE gave, as the host path C passes.
pub(crate) fn encoded_host_path(name: &Value) -> PathBuf {
    use std::os::unix::ffi::OsStringExt;
    PathBuf::from(std::ffi::OsString::from_vec(super::sdata_c_string(name)))
}

/// Qexpand_file_name.
fn expand_file_name_operation() -> Value {
    cached_symbol!("expand-file-name").with(|symbol| Value::Symbol(*symbol))
}

pub(crate) fn find_file_name_handler(
    interp: &mut Interpreter,
    env: &mut Env,
    file: &str,
    operation: Value,
) -> Result<Option<Value>, LispError> {
    // fileio.c:Ffind_file_name_handler: the handler of the entry of
    // `file-name-handler-alist' whose regexp matches latest in FILE (with
    // fast_string_match, which folds no case), among the entries whose
    // `operations' property, when the handler is a symbol, lists
    // OPERATION; a handler `inhibit-file-name-handlers' names is passed
    // over while OPERATION is `inhibit-file-name-operation'.
    let inhibited_operation = interp
        .symbol_value_key(cached_symbol!("inhibit-file-name-operation"))
        .unwrap_or(Value::Nil);
    let inhibited = if values_eq_in_env(interp, &inhibited_operation, &operation, env) {
        interp
            .symbol_value_key(cached_symbol!("inhibit-file-name-handlers"))
            .unwrap_or(Value::Nil)
    } else {
        Value::Nil
    };
    let mut chain = interp
        .symbol_value_key(cached_symbol!("file-name-handler-alist"))
        .unwrap_or(Value::Nil);
    let operations_property = cached_symbol!("operations").with(|symbol| Value::Symbol(*symbol));
    let mut pos = None;
    let mut result = Value::Nil;
    while let Kind::Cons(cell) = chain.kind() {
        let elt = cell.car.get();
        if let Kind::Cons(entry) = elt.kind() {
            let string = entry.car.get();
            let handler = entry.cdr.get();
            let operations = if handler.is_symbol()
                || (symbols_with_pos_enabled(interp, env)
                    && symbol_with_pos_parts(interp, &handler).is_some())
            {
                super::dispatch::misc::direct_get(interp, &[handler, operations_property], env)?
            } else {
                Value::Nil
            };
            if string.is_string()
                && let Some(match_pos) =
                    search::fast_text_match(interp, env, &string, file, &[], true, None, false)?
                && pos.is_none_or(|pos| match_pos > pos)
                && (operations.is_nil()
                    || super::dispatch::lists::direct_memq(interp, &[operation, operations], env)?
                        .is_truthy())
            {
                // GNU rereads the handler after matching and tests
                // inhibition with identity-based Fmemq. Neither list
                // is validated before this short-circuit reaches it.
                let handler = entry.cdr.get();
                if super::dispatch::lists::direct_memq(interp, &[handler, inhibited], env)?.is_nil()
                {
                    result = handler;
                    pos = Some(match_pos);
                }
            }
        }
        interp.maybe_quit(env)?;
        chain = cell.cdr.get();
    }
    // A selected nil handler can set the best match position, but the
    // caller must still take its ordinary no-handler path, as NILP does.
    Ok(Some(result).filter(Value::is_truthy))
}

#[derive(Clone, Copy)]
enum DefaultDirectorySource {
    Never,
    RelativeArgument,
    Always,
}

#[derive(Clone, Copy)]
enum BufferFileSource {
    Current,
}

/// One authoritative description of the file-name arguments and implicit
/// paths exposed by a primitive to Lisp file-name handlers.
#[derive(Clone, Copy)]
pub(crate) struct FileNameHandlerOperation {
    string_indices: &'static [usize],
    default_directory: DefaultDirectorySource,
    buffer_file: Option<BufferFileSource>,
}

impl FileNameHandlerOperation {
    const fn new(
        string_indices: &'static [usize],
        default_directory: DefaultDirectorySource,
    ) -> Self {
        Self {
            string_indices,
            default_directory,
            buffer_file: None,
        }
    }

    const fn with_buffer_file(mut self, buffer_file: BufferFileSource) -> Self {
        self.buffer_file = Some(buffer_file);
        self
    }
}

/// Give Lisp file-name handlers the same choke point that GNU's individual
/// file primitives provide.  Each operation occurs exactly once here, so its
/// advertisement, file arguments, and implicit path sources cannot drift.
/// A table of constants, so that a subr's entry, which an operation's
/// handler search precedes, is a constant of its name (`subr_entry').
const FILE_NAME_HANDLER_OPERATIONS: &[(&[&str], FileNameHandlerOperation)] = {
    use DefaultDirectorySource::{Always, Never, RelativeArgument};
    &[
        (
            &[
                "add-name-to-file",
                "copy-directory",
                "copy-file",
                "file-equal-p",
                "file-in-directory-p",
                "file-name-all-completions",
                "file-name-completion",
                "file-newer-than-file-p",
                "rename-file",
            ],
            FileNameHandlerOperation::new(&[0, 1], RelativeArgument),
        ),
        // The symlink target is stored data, not a file to access.  GNU's
        // Fmake_symbolic_link consults handlers only for LINKNAME; when that
        // handler runs it still receives TARGET unchanged as an argument.
        (
            &["make-symbolic-link"],
            FileNameHandlerOperation::new(&[1], RelativeArgument),
        ),
        (
            &["write-region"],
            FileNameHandlerOperation::new(&[2, 5], RelativeArgument),
        ),
        (
            &["start-file-process"],
            FileNameHandlerOperation::new(&[2], Always),
        ),
        (
            &["process-file"],
            FileNameHandlerOperation::new(&[0], Always),
        ),
        (
            &[
                "abbreviate-file-name",
                "byte-compiler-base-file-name",
                "directory-file-name",
                "file-name-as-directory",
                "file-name-directory",
                "file-name-nondirectory",
                "file-name-sans-versions",
                "file-remote-p",
                "substitute-in-file-name",
                "unhandled-file-name-directory",
            ],
            FileNameHandlerOperation::new(&[0], Never),
        ),
        (
            &[
                "access-file",
                "delete-directory",
                "delete-file",
                "diff-latest-backup-file",
                "directory-files",
                "directory-files-and-attributes",
                "dired-compress-file",
                "dired-uncache",
                "file-accessible-directory-p",
                "file-acl",
                "file-attributes",
                "file-directory-p",
                "file-executable-p",
                "file-exists-p",
                "file-local-copy",
                "file-modes",
                "file-name-case-insensitive-p",
                "file-ownership-preserved-p",
                "file-readable-p",
                "file-regular-p",
                "file-selinux-context",
                "file-symlink-p",
                "file-system-info",
                "file-truename",
                "file-writable-p",
                "find-backup-file-name",
                "get-file-buffer",
                "insert-directory",
                "insert-file-contents",
                "make-directory",
                "make-nearby-temp-file",
                "make-temp-file",
                "set-file-acl",
                "set-file-modes",
                "set-file-selinux-context",
                "set-file-times",
                "vc-registered",
            ],
            FileNameHandlerOperation::new(&[0], RelativeArgument),
        ),
        // filelock.c's Flock_file, Funlock_file and Ffile_locked_p search
        // FILE as given; their bodies expand it.
        (
            &["file-locked-p", "lock-file", "unlock-file"],
            FileNameHandlerOperation::new(&[0], Never),
        ),
        (
            &[
                "list-system-processes",
                "memory-info",
                "process-attributes",
                "shell-command",
                "temporary-file-directory",
            ],
            FileNameHandlerOperation::new(&[], Always),
        ),
        (
            &["make-auto-save-file-name"],
            FileNameHandlerOperation::new(&[], Always).with_buffer_file(BufferFileSource::Current),
        ),
        // Their preambles search the buffer's visited file name.
        (
            &["set-visited-file-modtime", "verify-visited-file-modtime"],
            FileNameHandlerOperation::new(&[], Never),
        ),
    ]
};

/// OPERATION's entry in FILE_NAME_HANDLER_OPERATIONS: the arguments and
/// implicit paths its handler search reads, or None for a primitive that
/// searches none.  A constant of the name where a body's search needs it
/// (`define_file_name_operations').
pub(crate) const fn file_name_handler_operation(
    operation: &str,
) -> Option<FileNameHandlerOperation> {
    let mut group = 0;
    while group < FILE_NAME_HANDLER_OPERATIONS.len() {
        let (names, specification) = FILE_NAME_HANDLER_OPERATIONS[group];
        let mut index = 0;
        while index < names.len() {
            if super::dispatch::same_name(names[index], operation) {
                return Some(specification);
            }
            index += 1;
        }
        group += 1;
    }
    None
}

/// Define each file-name operation's DEFUN: the C primitives that call
/// find_file_name_handler themselves (fileio.c's Ffile_exists_p,
/// Fcopy_file and the rest, dired.c's, buffer.c's Fget_file_buffer,
/// filelock.c's, process.c's and alloc.c's Fmemory_info).  Each is its
/// handler search at the point its C function makes it
/// (`dispatch_file_name_handler': what the function checks and expands
/// first, the names it searches in its order, the handler's call and
/// what the function does with its value), then, when no handler takes
/// the operation, the rest of its body, its module's arm (the first
/// module's lifted arm, as `subr_entry' finds every other subr's), on
/// the names the search expanded.  Each is its subr's constant entry,
/// found by name when the table's constants are evaluated
/// (`file_name_operation_entry'), as the other subrs' bodies are.
macro_rules! define_file_name_operations {
    ($($function:ident => $name:literal;)+) => {
        /// The file-name operations' DEFUNs.
        pub(crate) mod file_name_operations {
            use super::*;
            $(
                // Out of line, a function of its own as each DEFUN is
                // (`special_forms').
                #[doc = concat!("The DEFUN of `", $name, "': its handler search, then its body.")]
                #[inline(never)]
                pub(crate) fn $function(
                    interp: &mut Interpreter,
                    args: &[Value],
                    env: &mut Env,
                ) -> Result<Value, LispError> {
                    const SPECIFICATION: FileNameHandlerOperation =
                        match file_name_handler_operation($name) {
                            Some(specification) => specification,
                            None => panic!("a file-name operation has a handler specification"),
                        };
                    const BODY: DirectPrimitive = match super::super::dispatch::lifted_entry($name) {
                        Some(body) => body,
                        None => panic!("a file-name operation has a module's arm"),
                    };
                    file_name_operation(interp, env, $name, SPECIFICATION, BODY, args)
                }
            )+
        }

        /// The DEFUN of the file-name operation NAME, as a constant of its
        /// name: what its subr's `function' field holds.
        pub(crate) const fn file_name_operation_entry(name: &str) -> Option<DirectPrimitive> {
            $(
                if super::dispatch::same_name(name, $name) {
                    return Some(file_name_operations::$function);
                }
            )+
            None
        }
    };
}

define_file_name_operations! {
    add_name_to_file => "add-name-to-file";
    copy_file => "copy-file";
    file_name_all_completions => "file-name-all-completions";
    file_name_completion => "file-name-completion";
    file_newer_than_file_p => "file-newer-than-file-p";
    rename_file => "rename-file";
    make_symbolic_link => "make-symbolic-link";
    write_region => "write-region";
    directory_file_name => "directory-file-name";
    file_name_as_directory => "file-name-as-directory";
    file_name_directory => "file-name-directory";
    file_name_nondirectory => "file-name-nondirectory";
    substitute_in_file_name => "substitute-in-file-name";
    unhandled_file_name_directory => "unhandled-file-name-directory";
    access_file => "access-file";
    directory_files => "directory-files";
    directory_files_and_attributes => "directory-files-and-attributes";
    file_accessible_directory_p => "file-accessible-directory-p";
    file_acl => "file-acl";
    file_attributes => "file-attributes";
    file_directory_p => "file-directory-p";
    file_executable_p => "file-executable-p";
    file_exists_p => "file-exists-p";
    file_modes => "file-modes";
    file_name_case_insensitive_p => "file-name-case-insensitive-p";
    file_readable_p => "file-readable-p";
    file_regular_p => "file-regular-p";
    file_selinux_context => "file-selinux-context";
    file_symlink_p => "file-symlink-p";
    file_system_info => "file-system-info";
    file_writable_p => "file-writable-p";
    get_file_buffer => "get-file-buffer";
    insert_file_contents => "insert-file-contents";
    set_file_acl => "set-file-acl";
    set_file_modes => "set-file-modes";
    set_file_selinux_context => "set-file-selinux-context";
    set_file_times => "set-file-times";
    file_locked_p => "file-locked-p";
    lock_file => "lock-file";
    unlock_file => "unlock-file";
    list_system_processes => "list-system-processes";
    memory_info => "memory-info";
    process_attributes => "process-attributes";
    set_visited_file_modtime => "set-visited-file-modtime";
    verify_visited_file_modtime => "verify-visited-file-modtime";
}

/// A file-name operation's DEFUN (`define_file_name_operations'): the
/// handler search of OPERATION, whose SPECIFICATION names the arguments
/// and implicit paths it reads, and the handler's value when one takes
/// the operation; else BODY, the rest of the C function, on the names
/// the search expanded, or on ARGS for an operation that searches its
/// names as given.
#[inline(always)]
fn file_name_operation(
    interp: &mut Interpreter,
    env: &mut Env,
    operation: &str,
    specification: FileNameHandlerOperation,
    body: DirectPrimitive,
    args: &[Value],
) -> Result<Value, LispError> {
    match dispatch_file_name_handler(interp, env, operation, specification, args)? {
        FileNameDispatch::Handled(result) => Ok(result),
        // fileio.c's copy family runs its body on the names it expanded
        // for the handler search (Fexpand_file_name and expand_cp_target
        // go through handlers), not on the raw arguments; a handler that
        // rewrites names during expansion and then declines the
        // operation must see its rewrite honored.
        FileNameDispatch::Native(Some(expanded)) => body(interp, &expanded, env),
        FileNameDispatch::Native(None) => body(interp, args, env),
    }
}

/// CHECK_STRING.
fn check_string(value: Value) -> Result<Value, LispError> {
    if value.is_string() {
        Ok(value)
    } else {
        Err(LispError::WrongTypeArgument("stringp".into(), value))
    }
}

/// Fexpand_file_name (NAME, Qnil).
fn expand_file_name_nil(
    interp: &mut Interpreter,
    env: &mut Env,
    name: Value,
) -> Result<Value, LispError> {
    fexpand_file_name(interp, env, name, Value::Nil)
}

/// fileio.c expand_and_dir_to_file: the expanded name without its final
/// slash, which Fdirectory_file_name removes (a handler's name cannot be
/// cut short lexically).
pub(crate) fn expand_and_dir_to_file(
    interp: &mut Interpreter,
    env: &mut Env,
    filename: Value,
) -> Result<Value, LispError> {
    let absname = expand_file_name_nil(interp, env, filename)?;
    if let Kind::StringObject(state) = absname.kind() {
        let ends_in_slash = {
            let state = state.borrow();
            state.len() > 1 && state.bytes().last() == Some(&b'/')
        };
        if ends_in_slash {
            return super::call(interp, "directory-file-name", &[absname], env);
        }
    }
    Ok(absname)
}

/// fileio.c expand_cp_target: a directory-name NEWNAME resolves to
/// NEWNAME/(file-name-nondirectory FILE); anything else expands plainly.
fn expand_cp_target(
    interp: &mut Interpreter,
    env: &mut Env,
    file: Value,
    newname: Value,
) -> Result<Value, LispError> {
    // Fdirectory_name_p.
    let Some((bytes, _)) = lisp_string_bytes(&newname) else {
        return Err(LispError::WrongTypeArgument("stringp".into(), newname));
    };
    if bytes.last() == Some(&b'/') {
        let nondirectory = super::call(interp, "file-name-nondirectory", &[file], env)?;
        fexpand_file_name(interp, env, nondirectory, newname)
    } else {
        expand_file_name_nil(interp, env, newname)
    }
}

/// The number of arguments OPERATION declares when the caller gave
/// GIVEN, fewer: a C primitive calls its handler with every argument it
/// declares, the optional ones left out nil.
fn declared_arguments(operation: &str, given: usize) -> usize {
    super::generated_builtin_arities::generated_builtin_arity(operation)
        .and_then(|(_, maximum)| usize::try_from(maximum).ok())
        .filter(|maximum| given < *maximum)
        .unwrap_or(given)
}

/// ARGS with the nils of the optional arguments the caller left out.
fn with_omitted_arguments(operation: &str, args: &[Value]) -> Vec<Value> {
    let mut args = args.to_vec();
    args.resize(declared_arguments(operation, args.len()), Value::Nil);
    args
}

/// The most words `FileArgs' holds: write-region's seven arguments and
/// the operation's symbol its handler is called with before them.
const FILE_ARGS: usize = 8;

/// A file primitive's arguments and the names it expands, as the C
/// primitive keeps them: its parameters and locals (FILE, NEWNAME,
/// ABSNAME1, VISIT_FILE) and call8's argument array, stack words the
/// collector's scan of the stack reads while the next name's expansion,
/// the operation's handler or its own body runs Lisp.  The primitives
/// that expand their names take at most `FILE_ARGS' less one arguments
/// (their arity is checked before they run).
#[derive(Clone, Copy)]
pub(crate) struct FileArgs {
    words: [Value; FILE_ARGS],
    len: usize,
}

impl FileArgs {
    fn new() -> Self {
        Self {
            words: [Value::Nil; FILE_ARGS],
            len: 0,
        }
    }

    fn from_slice(values: &[Value]) -> Self {
        let mut args = Self::new();
        args.words[..values.len()].copy_from_slice(values);
        args.len = values.len();
        args
    }

    fn push(&mut self, value: Value) {
        self.words[self.len] = value;
        self.len += 1;
    }

    /// LEN words, those past the old length nil.
    fn resize(&mut self, len: usize) {
        self.words[self.len.min(len)..len].fill(Value::Nil);
        self.len = len;
    }

    /// The words with the nils of the optional arguments the caller left
    /// out (`with_omitted_arguments').
    fn with_omitted(mut self, operation: &str) -> Self {
        self.resize(declared_arguments(operation, self.len));
        self
    }
}

impl std::ops::Deref for FileArgs {
    type Target = [Value];

    fn deref(&self) -> &[Value] {
        &self.words[..self.len]
    }
}

impl std::ops::DerefMut for FileArgs {
    fn deref_mut(&mut self) -> &mut [Value] {
        &mut self.words[..self.len]
    }
}

/// What a C file primitive does with its file names before it calls
/// Ffind_file_name_handler: the arguments its handler receives, those its
/// own body then runs on, and the names searched for a handler, in order.
struct FilePreamble {
    handler_args: FileArgs,
    native_args: FileArgs,
    lookups: FileArgs,
    /// Fwrite_region's VISIT_FILE, the name a handled visit records.
    visit_file: Option<Value>,
}

impl FilePreamble {
    fn new(operation: &str, args: FileArgs, lookups: &[Value]) -> Self {
        Self {
            handler_args: args.with_omitted(operation),
            native_args: args,
            lookups: FileArgs::from_slice(lookups),
            visit_file: None,
        }
    }
}

/// The fileio.c, dired.c and buffer.c bodies up to their handler lookup.
/// Each expands its names (through `expand-file-name' handlers) before it
/// searches for a handler of its own operation, and both the handler and
/// the native body then see the expanded names; Break is the primitive's
/// value, settled before any handler lookup.  None for an operation whose
/// lookup takes its names as they are.
fn file_primitive_preamble(
    interp: &mut Interpreter,
    env: &mut Env,
    operation: &str,
    args: &[Value],
) -> Result<Option<std::ops::ControlFlow<Value, FilePreamble>>, LispError> {
    let mut args = FileArgs::from_slice(args);
    let preamble = match operation {
        "directory-files"
        | "directory-files-and-attributes"
        | "file-accessible-directory-p"
        | "file-executable-p"
        | "file-exists-p"
        | "file-name-case-insensitive-p"
        | "file-readable-p"
        | "file-symlink-p"
        | "file-system-info"
        | "file-writable-p"
        | "get-file-buffer"
        | "insert-file-contents" => {
            args[0] = expand_file_name_nil(interp, env, args[0])?;
            FilePreamble::new(operation, args, &[args[0]])
        }
        // Faccess_file: CHECK_STRING of STRING after the expansion, and
        // its error names FILENAME as given, which the body receives
        // after the two arguments.
        "access-file" => {
            let filename = check_string(args[0])?;
            let absname = expand_file_name_nil(interp, env, filename)?;
            let string = check_string(args[1])?;
            FilePreamble {
                handler_args: FileArgs::from_slice(&[absname, string]),
                native_args: FileArgs::from_slice(&[absname, string, filename]),
                lookups: FileArgs::from_slice(&[absname]),
                visit_file: None,
            }
        }
        // Ffile_attributes expands under internal_condition_case_2 with
        // Qt: a name expand-file-name refuses, or turns into a non-string,
        // has no attributes; and a nil ID-FORMAT is not passed on.
        "file-attributes" => {
            let handlers =
                interp.push_internal_condition_case(crate::lisp::eval::InternalHandlers::All);
            let expanded = expand_file_name_nil(interp, env, args[0]);
            interp.pop_handler_bindings(handlers);
            match expanded {
                Ok(filename) if filename.is_string() => args[0] = filename,
                Ok(_) => return Ok(Some(std::ops::ControlFlow::Break(Value::Nil))),
                Err(error)
                    if matches!(
                        error.kind(),
                        crate::lisp::types::LispErrorKind::Throw(_, _)
                            | crate::lisp::types::LispErrorKind::Terminate(_)
                    ) =>
                {
                    return Err(error);
                }
                Err(_) => return Ok(Some(std::ops::ControlFlow::Break(Value::Nil))),
            }
            let id_format = args.get(1).copied().unwrap_or(Value::Nil);
            let handler_args = if id_format.is_nil() {
                FileArgs::from_slice(&[args[0]])
            } else {
                FileArgs::from_slice(&[args[0], id_format])
            };
            FilePreamble {
                handler_args,
                lookups: FileArgs::from_slice(&[args[0]]),
                native_args: args,
                visit_file: None,
            }
        }
        "file-acl"
        | "file-directory-p"
        | "file-modes"
        | "file-regular-p"
        | "file-selinux-context" => {
            args[0] = expand_and_dir_to_file(interp, env, args[0])?;
            FilePreamble::new(operation, args, &[args[0]])
        }
        "file-newer-than-file-p" => {
            check_string(args[0])?;
            check_string(args[1])?;
            args[0] = expand_and_dir_to_file(interp, env, args[0])?;
            args[1] = expand_and_dir_to_file(interp, env, args[1])?;
            FilePreamble::new(operation, args, &[args[0], args[1]])
        }
        // Expanded against BVAR (current_buffer, directory), after the
        // checks that come first: Fset_file_modes' CHECK_FIXNUM (MODE),
        // Fset_file_times' lisp_time_argument (TIMESTAMP).
        "set-file-acl" | "set-file-modes" | "set-file-selinux-context" | "set-file-times" => {
            if operation == "set-file-modes" && !matches!(args[1].kind(), Kind::Integer(_)) {
                return Err(LispError::WrongTypeArgument("fixnump".into(), args[1]));
            }
            if operation == "set-file-times"
                && let Some(timestamp) = args.get(1).filter(|timestamp| timestamp.is_truthy())
            {
                super::file_io::file_modtime_from_value(interp, timestamp)?;
            }
            let directory = interp
                .symbol_value_key(cached_symbol!("default-directory"))
                .unwrap_or(Value::Nil);
            args[0] = fexpand_file_name(interp, env, args[0], directory)?;
            FilePreamble::new(operation, args, &[args[0]])
        }
        // DIRECTORY expanded and searched, then FILE as it is.
        "file-name-all-completions" | "file-name-completion" => {
            args[1] = expand_file_name_nil(interp, env, args[1])?;
            FilePreamble::new(operation, args, &[args[1], args[0]])
        }
        // Fcopy_file and Fadd_name_to_file expand FILE and run
        // expand_cp_target; Frename_file feeds it (directory-file-name
        // FILE).  Both names are searched.
        "add-name-to-file" | "copy-file" | "rename-file" => {
            args[0] = expand_file_name_nil(interp, env, args[0])?;
            let basename_source = if operation == "rename-file" {
                super::call(interp, "directory-file-name", &[args[0]], env)?
            } else {
                args[0]
            };
            args[1] = expand_cp_target(interp, env, basename_source, args[1])?;
            FilePreamble::new(operation, args, &[args[0], args[1]])
        }
        // Fmake_symbolic_link keeps TARGET as given, so that links to
        // relative names stay possible; only an interactive call (a fixnum
        // OK-IF-ALREADY-EXISTS) expands a leading `~' or drops a `/:'
        // quote.  Only LINKNAME is searched.
        "make-symbolic-link" => {
            let mut target = check_string(args[0])?;
            if matches!(args.get(2).map(|flag| flag.kind()), Some(Kind::Integer(_))) {
                let bytes = lisp_string_bytes(&target).map(|(bytes, _)| bytes);
                match bytes.as_deref() {
                    Some([b'~', ..]) => target = expand_file_name_nil(interp, env, target)?,
                    Some([b'/', b':', ..]) => {
                        target = super::call(
                            interp,
                            "substring-no-properties",
                            &[target, Value::Integer(2)],
                            env,
                        )?;
                    }
                    _ => {}
                }
            }
            args[0] = target;
            args[1] = expand_cp_target(interp, env, target, args[1])?;
            FilePreamble::new(operation, args, &[args[1]])
        }
        // Fwrite_region up to its lookup: the visiting check, the region,
        // FILENAME expanded, the MUSTBENEW query, VISIT_FILE and the
        // default LOCKNAME; FILENAME is searched, then VISIT as given.
        // The body, past the query, runs as for a nil non-`excl'
        // MUSTBENEW.
        "write-region" => {
            args.resize(7);
            let visit = args[4];
            let visiting = matches!(visit.kind(), Kind::T) || visit.is_string();
            if visiting && interp.buffer_base_id(interp.current_buffer_id()).is_some() {
                return Err(LispError::Signal(
                    "Cannot do file visiting in an indirect buffer".into(),
                ));
            }
            if !args[0].is_nil() && !args[0].is_string() {
                super::file_io::validate_write_region(interp, args[0], args[1])?;
            }
            args[2] = expand_file_name_nil(interp, env, args[2])?;
            let mut native_args = args;
            let mustbenew = args[6];
            if mustbenew.is_truthy() && !mustbenew.is_key(cached_symbol!("excl")) {
                let filename = string_text(&args[2])?;
                super::file_io::barf_or_query_if_file_exists(
                    interp,
                    env,
                    &filename,
                    false,
                    "overwrite",
                    true,
                    true,
                )?;
                native_args[6] = Value::Nil;
            }
            let visit_file = if visit.is_string() {
                expand_file_name_nil(interp, env, visit)?
            } else {
                args[2]
            };
            if args[5].is_nil() {
                args[5] = visit_file;
                native_args[5] = visit_file;
            }
            let mut lookups = FileArgs::from_slice(&[args[2]]);
            if visit.is_string() {
                lookups.push(visit);
            }
            FilePreamble {
                handler_args: args,
                native_args,
                lookups,
                visit_file: Some(visit_file),
            }
        }
        // Fverify_visited_file_modtime searches the buffer's file name as
        // it is, once the buffer has one and a known modtime.
        "verify-visited-file-modtime" => {
            let buffer = interp.decode_buffer(args.first())?;
            let file = {
                let buffer = buffer.borrow();
                buffer.file_name_text().filter(|_| {
                    buffer.visited_file_modtime().stamp != crate::buffer::ModtimeStamp::Unknown
                })
            };
            match file {
                Some(file) => FilePreamble::new(operation, args, &[Value::string(&file)]),
                None => FilePreamble::new(operation, args, &[]),
            }
        }
        // Fset_visited_file_modtime without TIME-FLAG, in a buffer that is
        // not indirect, expands the buffer's file name and searches it;
        // the body receives that name after TIME-FLAG.
        "set-visited-file-modtime" => {
            let time_flag = args.first().copied().unwrap_or(Value::Nil);
            if time_flag.is_truthy() || interp.buffer_base_id(interp.current_buffer_id()).is_some()
            {
                FilePreamble::new(operation, args, &[])
            } else {
                let file = interp
                    .symbol_value_key(cached_symbol!("buffer-file-name"))
                    .unwrap_or(Value::Nil);
                let filename = expand_file_name_nil(interp, env, file)?;
                FilePreamble {
                    handler_args: FileArgs::from_slice(&[Value::Nil]),
                    native_args: FileArgs::from_slice(&[Value::Nil, filename]),
                    lookups: FileArgs::from_slice(&[filename]),
                    visit_file: None,
                }
            }
        }
        _ => return Ok(None),
    };
    Ok(Some(std::ops::ControlFlow::Continue(preamble)))
}

/// Outcome of the file-name-handler choke point: either a handler produced
/// the operation's value, or the native primitive must run -- on the
/// arguments its preamble expanded, for a primitive that expands its names
/// before the handler lookup.
pub(crate) enum FileNameDispatch {
    Handled(Value),
    Native(Option<FileArgs>),
}

pub(crate) fn dispatch_file_name_handler(
    interp: &mut Interpreter,
    env: &mut Env,
    operation: &str,
    specification: FileNameHandlerOperation,
    args: &[Value],
) -> Result<FileNameDispatch, LispError> {
    // Finsert_file_contents checks the buffer before it looks for a
    // handler.
    let empty_undo_list_p = if operation == "insert-file-contents" {
        super::file_io::insert_file_contents_prologue(interp, env, args)?
    } else {
        false
    };
    let preamble = match file_primitive_preamble(interp, env, operation, args)? {
        Some(std::ops::ControlFlow::Break(value)) => return Ok(FileNameDispatch::Handled(value)),
        Some(std::ops::ControlFlow::Continue(preamble)) => Some(preamble),
        None => None,
    };
    // The names without a preamble are the caller's arguments and the
    // variables' values; Ffind_file_name_handler runs no Lisp between
    // them.
    let candidates = match &preamble {
        Some(preamble) => preamble.lookups.to_vec(),
        None => file_name_handler_candidates(interp, specification, args),
    };

    for candidate in candidates {
        // Ffind_file_name_handler: CHECK_STRING.
        let file = string_like(&candidate)
            .map(|string| string.text)
            .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), candidate))?;
        let Some(handler) = find_file_name_handler(interp, env, &file, Value::symbol(operation))?
        else {
            continue;
        };
        let (function, original_name) = match handler.kind() {
            Kind::Symbol(symbol) => {
                let function = interp.lookup_function_symbol(&symbol, env)?;
                (function, Some(symbol))
            }
            function => (function.value(), None),
        };
        let result = match &preamble {
            // callN (handler, operation, ...) of the expanded names.
            Some(preamble) => {
                let mut handler_args = FileArgs::new();
                handler_args.push(Value::Symbol(operation.into()));
                for arg in preamble.handler_args.iter() {
                    handler_args.push(*arg);
                }
                interp.call_function_value_named_by(function, original_name, &handler_args, env)?
            }
            None => {
                let handler_args = std::iter::once(Value::Symbol(operation.into()))
                    .chain(with_omitted_arguments(operation, args))
                    .collect::<Vec<_>>();
                interp.call_function_value_named_by(function, original_name, &handler_args, env)?
            }
        };
        // The arguments the handler was given: insert-file-contents and
        // write-region, which read them below, have a preamble.
        let args: &[Value] = match &preamble {
            Some(preamble) => &preamble.handler_args,
            None => args,
        };
        let result = match operation {
            // Funhandled_file_name_directory and Ffile_name_directory
            // accept only a string from the handler; every other value
            // means there is no usable directory.
            "file-name-directory" | "unhandled-file-name-directory"
                if string_like(&result).is_none() =>
            {
                Value::Nil
            }
            // The other name transformers require a string.
            "directory-file-name"
            | "file-name-as-directory"
            | "file-name-nondirectory"
            | "substitute-in-file-name"
                if string_like(&result).is_none() =>
            {
                return Err(crate::lisp::primitives::values::doprnt_error(
                    interp,
                    "Invalid handler in `file-name-handler-alist'",
                    &[],
                ));
            }
            // Fget_file_buffer: only a buffer.
            "get-file-buffer" if !matches!(result.kind(), Kind::Buffer(_)) => Value::Nil,
            // Ffile_system_info: a list or nothing.
            "file-system-info" if !result.is_nil() && result.cons_values().is_none() => {
                return Err(crate::lisp::primitives::values::doprnt_error(
                    interp,
                    "Invalid handler in `file-name-handler-alist'",
                    &[],
                ));
            }
            _ => result,
        };
        if operation == "insert-file-contents" {
            // The count in the handler's value when it is one, then the
            // visit's record: an undo list emptied for an empty one, the
            // buffer saved at its size.
            let room = {
                let buffer = interp.buffer.borrow();
                buffer.point_max().saturating_sub(buffer.point())
            };
            let inserted = result
                .cons_values()
                .and_then(|(_, rest)| rest.cons_values())
                .and_then(|(count, _)| match count.kind() {
                    Kind::Integer(count) if count >= 0 && count as usize <= room => {
                        Some(count as usize)
                    }
                    _ => None,
                })
                .unwrap_or(0);
            if args.get(1).is_some_and(Value::is_truthy) {
                if empty_undo_list_p {
                    interp.buffer.borrow_mut().set_undo_list(Value::Nil);
                }
                super::file_io::record_insert_visit_saved(interp);
            }
            finish_insert_file_contents(interp, env, inserted, &args[1..], empty_undo_list_p)?;
        }
        if let Some(visit_file) = preamble.as_ref().and_then(|preamble| preamble.visit_file)
            && (matches!(args[4].kind(), Kind::T) || args[4].is_string())
        {
            // Fwrite_region keeps the VISIT postconditions even when a
            // handler writes the bytes: jka-compr's updates the visited
            // modtime and relies on this boundary to record VISIT_FILE
            // and mark the buffer saved.
            interp.buffer.borrow_mut().set_file_name(visit_file);
            super::file_io::record_visit_saved(interp);
        }
        return Ok(FileNameDispatch::Handled(result));
    }
    Ok(FileNameDispatch::Native(
        preamble.map(|preamble| preamble.native_args),
    ))
}

/// The names an operation without a preamble is searched by: its file
/// arguments as given, then the implicit default directory and visited
/// file its specification names.
fn file_name_handler_candidates(
    interp: &mut Interpreter,
    specification: FileNameHandlerOperation,
    args: &[Value],
) -> Vec<Value> {
    let mut candidates = specification
        .string_indices
        .iter()
        .filter_map(|index| args.get(*index).copied())
        .filter(|arg| string_like(arg).is_some())
        .collect::<Vec<_>>();
    let uses_implicit_default_directory = match specification.default_directory {
        DefaultDirectorySource::Never => false,
        DefaultDirectorySource::RelativeArgument => candidates
            .iter()
            .any(|file| string_like(file).is_some_and(|file| !file_name_absolute_p(&file.text))),
        DefaultDirectorySource::Always => true,
    };
    if uses_implicit_default_directory
        && let Some(directory) = interp.symbol_value_key(cached_symbol!("default-directory"))
        && string_like(&directory).is_some()
    {
        candidates.push(directory);
    }
    if let Some(buffer_file) = specification.buffer_file {
        let buffer_id = match buffer_file {
            BufferFileSource::Current => interp.current_buffer_id(),
        };
        if let Some(file) = interp
            .get_buffer_by_id(buffer_id)
            .map(|buffer| buffer.file_name())
            .filter(|file| !file.is_nil())
        {
            candidates.push(file);
        }
    }
    candidates
}

/// dired.c's open_directory and read_dirent loop: DIRECTORY's entry
/// names in the order the system returns them, "." and ".." among them.
/// An error names the step that failed ("Opening directory" or "Reading
/// directory").
pub(crate) fn read_directory_names(
    directory: &Path,
) -> Result<Vec<std::ffi::OsString>, (&'static str, std::io::Error)> {
    read_directory_entries(directory)
        .map(|entries| entries.into_iter().map(|(name, _)| name).collect())
}

/// `read_directory_names' with each entry's dirent_type (d_type).
pub(crate) fn read_directory_entries(
    directory: &Path,
) -> Result<Vec<(std::ffi::OsString, u8)>, (&'static str, std::io::Error)> {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    let path = std::ffi::CString::new(directory.as_os_str().as_bytes()).map_err(|_| {
        (
            "Opening directory",
            std::io::Error::from_raw_os_error(libc::EINVAL),
        )
    })?;
    // SAFETY: PATH is a NUL-terminated string for the call's duration.
    let stream = unsafe { libc::opendir(path.as_ptr()) };
    if stream.is_null() {
        return Err(("Opening directory", std::io::Error::last_os_error()));
    }
    let mut names = Vec::new();
    let result = loop {
        // readdir signals an error only through errno; clear it first.
        // SAFETY: errno is this thread's own.
        unsafe {
            #[cfg(target_os = "linux")]
            {
                *libc::__errno_location() = 0;
            }
            #[cfg(target_os = "macos")]
            {
                *libc::__error() = 0;
            }
        }
        // SAFETY: STREAM is the open stream from opendir above.
        let entry = unsafe { libc::readdir(stream) };
        if entry.is_null() {
            let error = std::io::Error::last_os_error();
            break if error.raw_os_error().unwrap_or(0) == 0 {
                Ok(())
            } else {
                Err(("Reading directory", error))
            };
        }
        // SAFETY: ENTRY points at the dirent readdir returned, whose
        // d_name is NUL-terminated and stays valid until the next call.
        let (name, kind) = unsafe {
            (
                std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()),
                (*entry).d_type,
            )
        };
        names.push((std::ffi::OsString::from_vec(name.to_bytes().to_vec()), kind));
    };
    // SAFETY: STREAM is open and closed exactly once.
    unsafe { libc::closedir(stream) };
    result.map(|()| names)
}

/// dired.c:directory_files_internal over DIRECTORY, a name its caller
/// expanded: DIRECTORY's `directory-file-name' opened (an error names
/// that), each name read DECODE_FILE'd and matched, up to COUNT matches
/// kept in the order read, and a FULL name DIRECTORY's text and the
/// name's (concatenated bytes, so without the name's text properties),
/// multibyte when either is.  With ATTRS, the ID-FORMAT of
/// `directory-files-and-attributes': each entry is (NAME . ATTRIBUTES),
/// file_attributes of the name in the directory read, and a name whose
/// attributes are nil (gone since it was read) is left out.
#[allow(clippy::too_many_arguments)]
pub(crate) fn directory_files(
    interp: &mut Interpreter,
    directory: Value,
    full: bool,
    matcher: Option<&Value>,
    nosort: bool,
    count: Option<usize>,
    attrs: Option<Value>,
    env: &mut Env,
) -> Result<Value, LispError> {
    use std::os::unix::ffi::OsStrExt;
    if let Some(matcher) = matcher
        && !matcher.is_string()
    {
        return Err(LispError::WrongTypeArgument("stringp".into(), *matcher));
    }
    let dirfilename = super::call(interp, "directory-file-name", &[directory], env)?;
    let host_directory = host_file_name(interp, &string_text(&dirfilename)?)?;
    let directory_text = string_text(&directory)?;
    let names = read_directory_names(&host_directory).map_err(|(step, error)| {
        let file = if step == "Opening directory" {
            dirfilename
        } else {
            directory
        };
        super::file_io::report_file_errno(interp, step, file, &error)
    })?;
    let prefix = file_name_as_directory(&directory_text);
    let directory_multibyte = prefix
        .chars()
        .any(|ch| !is_raw_byte_regex_char(ch) && (ch as u32) > 0x7f);
    // dired.c: fast_string_match_internal, case-sensitive off Windows.
    let mut match_env = env.clone();
    let mut entries = Vec::new();
    // dired.c conses each entry onto LIST, a frame word, across the next
    // names' decoding and matching (a post-read conversion's Lisp): the
    // entries made so far are roots.
    let mut kept = crate::lisp::alloc::RootedVec::new();
    for host_name in names {
        if count.is_some_and(|count| entries.len() >= count) {
            break;
        }
        let name = decode_file_name(interp, host_name.as_bytes())?;
        let text = string_text(&name)?;
        if let Some(matcher) = matcher
            && search::fast_text_match(
                interp,
                &mut match_env,
                matcher,
                &text,
                &[],
                true,
                None,
                false,
            )?
            .is_none()
        {
            continue;
        }
        let attributes = match attrs {
            Some(id_format) => {
                let attributes = super::dispatch::file_attributes(
                    interp,
                    env,
                    &host_directory.join(&host_name),
                    name,
                    id_format,
                )?;
                if attributes.is_nil() {
                    continue;
                }
                Some(attributes)
            }
            None => None,
        };
        let finalname = if full {
            let multibyte =
                directory_multibyte || string_like(&name).is_some_and(|string| string.multibyte);
            make_shared_string_value_with_multibyte(format!("{prefix}{text}"), None, multibyte)
        } else {
            name
        };
        let entry = match attributes {
            Some(attributes) => Value::cons(finalname, attributes),
            None => finalname,
        };
        kept.push(entry);
        entries.push((text, entry));
    }
    // The list is consed up in reading order, so NOSORT gives it last
    // read first; otherwise it is sorted with string-lessp, or with
    // file-attributes-lessp (string-lessp of the names) for ATTRS.
    if nosort {
        entries.reverse();
    } else {
        entries.sort_by(|left, right| left.0.cmp(&right.0));
    }
    Ok(Value::list(entries.into_iter().map(|(_, entry)| entry)))
}

pub(crate) fn default_charset_plist(
    name: &(impl crate::lisp::eval::coding::CharsetRef + ?Sized),
    interp: &Interpreter,
) -> Option<Value> {
    let canonical = interp.charset_canonical_name(name)?;
    if canonical.is(cached_symbol!("ascii")) {
        Some(Value::list([
            Value::Symbol(":short-name".into()),
            Value::String(SharedText::from_host_str("ASCII")),
        ]))
    } else if canonical.is(cached_symbol!("unicode")) {
        Some(Value::list([
            Value::Symbol(":short-name".into()),
            Value::String(SharedText::from_host_str("Unicode")),
        ]))
    } else if canonical.is(cached_symbol!("eight-bit")) {
        Some(Value::list([
            Value::Symbol(":short-name".into()),
            Value::String(SharedText::from_host_str("Eight-bit")),
        ]))
    } else {
        None
    }
}

/// charset.c find_charsets_in_text: the charset CHAR_CHARSET picks for
/// each character (a raw byte is `eight-bit'), listed in charset id
/// order as Ffind_charset_region conses them.
/// charset.c:find_charsets_in_text over CODES, the characters of a text
/// (a unibyte text's bytes): the charsets they belong to, in charset id
/// order.  A multibyte text of ASCII alone (as many characters as bytes)
/// is `ascii' without a look at TABLE; otherwise each character goes
/// through TABLE (translate_char) first, a unibyte one then counting as
/// `ascii' or `eight-bit'.
pub(crate) fn find_charsets_in_text(
    interp: &Interpreter,
    codes: &[u32],
    multibyte: bool,
    table: &Value,
) -> Vec<Value> {
    let mut names: Vec<crate::lisp::types::SymbolName> = Vec::new();
    let mut note = |name: crate::lisp::types::SymbolName| {
        if !names.contains(&name) {
            names.push(name);
        }
    };
    let all_ascii = codes.iter().all(|&c| c < 0x80);
    if multibyte && all_ascii {
        note(cached_symbol!("ascii").symbol());
    } else if !multibyte {
        for &c in codes {
            let c = translate_char(interp, table, c);
            note(if c < 0x80 {
                cached_symbol!("ascii").symbol()
            } else {
                cached_symbol!("eight-bit").symbol()
            });
        }
    } else {
        for &c in codes {
            let c = translate_char(interp, table, c);
            note(char_charset(interp, c).0);
        }
    }
    names.sort_by_key(|name| interp.charset_id(name).unwrap_or(i64::MAX));
    names.into_iter().map(Value::Symbol).collect()
}

pub(crate) fn normalize_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    if normalized.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        normalized
    }
}

pub(crate) fn path_to_directory_string(path: &Path) -> String {
    let mut rendered = normalize_path(path).display().to_string();
    if !rendered.ends_with(std::path::MAIN_SEPARATOR) {
        rendered.push(std::path::MAIN_SEPARATOR);
    }
    rendered
}

/// fileio.c:file_accessible_directory_p on POSIX: check DIR/./ with
/// faccessat(F_OK, AT_EACCESS). Search permission, not read permission,
/// permits opening children. This internal path does not invoke Lisp handlers.
pub(crate) fn accessible_directory(path: &[u8]) -> std::io::Result<()> {
    let mut candidate = Vec::with_capacity(path.len() + 4);
    candidate.extend_from_slice(path);
    if let Some(last) = path.last() {
        candidate.extend_from_slice(if *last == b'/' { b"./" } else { b"/./" });
    }
    candidate.push(0);
    // The internal C API passes SSDATA to the system call. Its first NUL
    // terminates the pathname; public callers validate filenames separately.
    if let Some(end) = candidate.iter().position(|byte| *byte == 0) {
        candidate.truncate(end + 1);
    }
    let candidate = std::ffi::CString::from_vec_with_nul(candidate)
        .map_err(|_| std::io::Error::from_raw_os_error(libc::EINVAL))?;
    // SAFETY: candidate owns a valid NUL-terminated path throughout this
    // synchronous OS call. No GNU runtime code is called or linked.
    let status = unsafe {
        libc::faccessat(
            libc::AT_FDCWD,
            candidate.as_ptr(),
            libc::F_OK,
            libc::AT_EACCESS,
        )
    };
    if status == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// fileio.c:Ffile_writable_p past its handler, for the expanded PATH:
/// file_access_p with W_OK, and for a file that does not exist, with
/// W_OK | X_OK on its directory, where it would be created.
pub(crate) fn file_writable_p(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let access = |name: &[u8], mode: libc::c_int| {
            let Ok(name) = std::ffi::CString::new(name) else {
                return Err(libc::EINVAL);
            };
            // SAFETY: `name' is a valid NUL-terminated string for the call.
            let status =
                unsafe { libc::faccessat(libc::AT_FDCWD, name.as_ptr(), mode, libc::AT_EACCESS) };
            if status == 0 {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error().raw_os_error().unwrap_or(0))
            }
        };
        let path = path.as_os_str().as_bytes();
        match access(path, libc::W_OK) {
            Ok(()) => true,
            Err(libc::ENOENT) => {
                let directory = path
                    .iter()
                    .rposition(|byte| *byte == b'/')
                    .map_or(&b"./"[..], |slash| &path[..=slash]);
                access(directory, libc::W_OK | libc::X_OK).is_ok()
            }
            Err(_) => false,
        }
    }
    #[cfg(not(unix))]
    {
        // w32: a file whose read-only attribute is clear, or a missing
        // file in an existing directory.
        match fs::metadata(path) {
            Ok(metadata) => !metadata.permissions().readonly(),
            Err(_) => path.parent().is_some_and(Path::is_dir),
        }
    }
}

/// emacs.c's `emacs_copyright': the C constant behind `emacs-copyright'
/// and the `--version' report of a process without a dumped state.
pub(crate) const EMACS_COPYRIGHT: &str = "Copyright (C) 2025 Free Software Foundation, Inc.";

/// emacs.c's `build_details': false after `--no-build-details', when
/// sysdep.c's init_system_name leaves `system-name' nil so that a
/// build is deterministic (version.el then records no build time).
static BUILD_DETAILS: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

pub fn set_build_details(enabled: bool) {
    BUILD_DETAILS.store(enabled, std::sync::atomic::Ordering::Relaxed);
}

/// sysdep.c:init_system_name's value: the host name, or nil when the
/// process was started with `--no-build-details'.
pub(crate) fn system_name_lisp_value() -> Value {
    if BUILD_DETAILS.load(std::sync::atomic::Ordering::Relaxed) {
        Value::String(SharedText::new(system_name_value()))
    } else {
        Value::Nil
    }
}

/// emacs.c's daemon state: `daemon_type' (1 foreground, 2 background,
/// negated once `daemon-initialized' ran), `daemon_name' and the
/// background daemon's synchronization pipe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DaemonState {
    pub background: bool,
    pub name: Option<String>,
    /// The writing end of `daemon_pipe' in the background child.
    pub pipe_writer: Option<i32>,
}

struct DaemonCell {
    state: DaemonState,
    initialized: bool,
}

static DAEMON: std::sync::Mutex<Option<DaemonCell>> = std::sync::Mutex::new(None);

pub fn set_daemon_state(state: DaemonState) {
    let mut cell = DAEMON
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *cell = Some(DaemonCell {
        state,
        initialized: false,
    });
}

/// emacs.c:Fdaemonp.
pub(crate) fn daemonp_value() -> Value {
    let cell = DAEMON
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    match cell.as_ref() {
        Some(DaemonCell { state, .. }) => match &state.name {
            Some(name) => Value::string(name),
            None => Value::T,
        },
        None => Value::Nil,
    }
}

/// emacs.c:Fdaemon_initialized after its Lisp-visible checks: a
/// background daemon discards its standard descriptors and tells the
/// waiting parent, through the pipe, that it can exit.  Returns false
/// when the daemon was already initialized, and an I/O error as Err.
pub(crate) fn daemon_initialized() -> Result<bool, ()> {
    let mut cell = DAEMON
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let Some(daemon) = cell.as_mut() else {
        return Ok(false);
    };
    if daemon.initialized {
        return Ok(false);
    }
    let mut err = false;
    #[cfg(unix)]
    if daemon.state.background {
        // SAFETY: descriptor operations on the process's own standard
        // descriptors and the pipe this process created before forking.
        unsafe {
            let nfd = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR, 0);
            err |= nfd < 0;
            err |= libc::dup2(nfd, libc::STDIN_FILENO) < 0;
            err |= libc::dup2(nfd, libc::STDOUT_FILENO) < 0;
            err |= libc::dup2(nfd, libc::STDERR_FILENO) < 0;
            err |= libc::close(nfd) != 0;
            if let Some(writer) = daemon.state.pipe_writer.take() {
                err |= libc::write(writer, b"\n".as_ptr().cast(), 1) < 0;
                err |= libc::close(writer) != 0;
            }
        }
    }
    daemon.initialized = true;
    if err { Err(()) } else { Ok(true) }
}
