//! GNU Emacs 30.2 bytecode decoding and validation.
//!
//! Ports the opcode set and operand encodings of GNU `src/bytecode.c`
//! (`BYTE_CODES`, `exec_byte_code`) so genuine `.elc` byte-code-function
//! objects can be decoded, validated, and executed.
//! Whole-program decoding remains available for diagnostics. Execution
//! fetches instructions from the original string at its current byte cursor.

pub(crate) mod verify;
pub mod vm;

use super::types::{Kind, Value, VectorRef};

/// Why a byte-code object or its opcode stream was rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ByteCodeError {
    /// Execution reached the end of the actual code string.
    EndOfCode { offset: usize },
    /// A byte value GNU 30.2 leaves undefined (its exec loop signals
    /// "Invalid byte opcode"), at this offset in the code string.
    UnknownOpcode { offset: usize, byte: u8 },
    /// The code string ended inside an instruction's operand bytes.
    TruncatedOperand { offset: usize, byte: u8 },
    /// A constants-vector reference is out of range.
    ConstantOutOfRange {
        offset: usize,
        index: usize,
        constants_len: usize,
    },
    /// A diagnostic jump destination lies outside the code string.
    #[cfg(test)]
    JumpOutOfRange {
        offset: usize,
        target: usize,
        code_len: usize,
    },
    /// A jump destination lands inside another instruction; the GNU
    /// compiler only ever emits instruction-boundary targets, so this
    /// indicates corruption.
    #[cfg(test)]
    JumpIntoInstruction { offset: usize, target: usize },
    /// The object's slots do not form a genuine GNU byte-code function
    /// (wrong types or too few slots).
    MalformedObject(String),
    /// The code string is multibyte, which `make-byte-code` rejects.
    NonUnibyteCode { char_index: usize },
}

impl std::fmt::Display for ByteCodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ByteCodeError::EndOfCode { .. } => {
                write!(f, "byte code ran off the end of its program")
            }
            ByteCodeError::UnknownOpcode { offset, byte } => {
                write!(f, "invalid byte opcode: op={byte}, ptr={offset}")
            }
            ByteCodeError::TruncatedOperand { offset, byte } => {
                write!(f, "truncated operand for opcode {byte} at {offset}")
            }
            ByteCodeError::ConstantOutOfRange {
                offset,
                index,
                constants_len,
            } => write!(
                f,
                "constant index {index} out of range (vector length {constants_len}) at {offset}"
            ),
            #[cfg(test)]
            ByteCodeError::JumpOutOfRange {
                offset,
                target,
                code_len,
            } => write!(
                f,
                "jump target {target} out of range (code length {code_len}) at {offset}"
            ),
            #[cfg(test)]
            ByteCodeError::JumpIntoInstruction { offset, target } => {
                write!(
                    f,
                    "jump target {target} not an instruction boundary at {offset}"
                )
            }
            ByteCodeError::MalformedObject(detail) => {
                write!(f, "malformed byte-code object: {detail}")
            }
            ByteCodeError::NonUnibyteCode { char_index } => {
                write!(f, "byte-code string is not unibyte at char {char_index}")
            }
        }
    }
}

/// A decoded instruction: the semantic operation with its operand
/// resolved from immediate bits or trailing bytes.  Families that GNU
/// spreads over eight opcode values (`Bvarref`..`Bvarref7`) collapse to
/// one variant carrying the resolved operand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    /// Push the stack slot OPERAND below the top (Bstack_ref1..7).
    StackRef(u16),
    /// Push the dynamic value of constants[OPERAND] (Bvarref family).
    VarRef(u16),
    /// Set the dynamic value of constants[OPERAND] from popped TOS.
    VarSet(u16),
    /// Dynamically bind constants[OPERAND] to popped TOS.
    VarBind(u16),
    /// Call with OPERAND argument values (function below them on stack).
    Call(u16),
    /// Unbind OPERAND special bindings.
    Unbind(u16),
    /// Pop one handler (Bpophandler).
    PopHandler,
    /// Push a condition-case handler jumping to TARGET on signal.
    PushConditionCase {
        target: u16,
    },
    /// Push a catch handler jumping to TARGET on throw.
    PushCatch {
        target: u16,
    },
    Nth,
    Symbolp,
    Consp,
    Stringp,
    Listp,
    Eq,
    Memq,
    Not,
    Car,
    Cdr,
    Cons,
    List1,
    List2,
    List3,
    List4,
    Length,
    Aref,
    Aset,
    SymbolValue,
    SymbolFunction,
    Set,
    Fset,
    Get,
    Substring,
    Concat2,
    Concat3,
    Concat4,
    Sub1,
    Add1,
    Eqlsign,
    Gtr,
    Lss,
    Leq,
    Geq,
    Diff,
    Negate,
    Plus,
    Max,
    Min,
    Mult,
    Point,
    /// Bsave_current_buffer_OBSOLETE (executes identically in GNU 30).
    SaveCurrentBufferObsolete,
    GotoChar,
    Insert,
    PointMax,
    PointMin,
    CharAfter,
    FollowingChar,
    PrecedingChar,
    CurrentColumn,
    IndentTo,
    Eolp,
    Eobp,
    Bolp,
    Bobp,
    CurrentBuffer,
    SetBuffer,
    SaveCurrentBuffer,
    /// Binteractive_p (obsolete since 24.1 but still executed).
    InteractiveP,
    ForwardChar,
    ForwardWord,
    SkipCharsForward,
    SkipCharsBackward,
    ForwardLine,
    CharSyntax,
    BufferSubstring,
    DeleteRegion,
    NarrowToRegion,
    Widen,
    EndOfLine,
    /// Push constants[OPERAND] (Bconstant2, two-byte index).
    Constant2(u16),
    Goto {
        target: u16,
    },
    GotoIfNil {
        target: u16,
    },
    GotoIfNonNil {
        target: u16,
    },
    GotoIfNilElsePop {
        target: u16,
    },
    GotoIfNonNilElsePop {
        target: u16,
    },
    Return,
    Discard,
    Dup,
    SaveExcursion,
    /// Bsave_window_excursion (obsolete since 24.1 but still executed).
    SaveWindowExcursion,
    SaveRestriction,
    /// Bcatch (obsolete since 25 but still executed).
    Catch,
    UnwindProtect,
    /// Bcondition_case (obsolete since 25 but still executed).
    ConditionCase,
    /// Btemp_output_buffer_setup (obsolete since 24.1).
    TempOutputBufferSetup,
    /// Btemp_output_buffer_show (obsolete since 24.1).
    TempOutputBufferShow,
    SetMarker,
    MatchBeginning,
    MatchEnd,
    Upcase,
    Downcase,
    StringEqlsign,
    StringLss,
    Equal,
    Nthcdr,
    Elt,
    Member,
    Assq,
    Nreverse,
    Setcar,
    Setcdr,
    CarSafe,
    CdrSafe,
    Nconc,
    Quo,
    Rem,
    Numberp,
    Integerp,
    /// Pop OPERAND-1 extra values and push (list OPERAND-values) (BlistN).
    ListN(u8),
    /// Concat of OPERAND values (BconcatN).
    ConcatN(u8),
    /// Insert of OPERAND values (BinsertN).
    InsertN(u8),
    /// Store popped TOS into the slot OPERAND below the (new) top.
    StackSet(u16),
    /// Discard OPERAND values; when PRESERVE_TOS, keep TOS on top of the
    /// remaining stack (BdiscardN with bit 0x80).
    DiscardN {
        count: u8,
        preserve_tos: bool,
    },
    /// Jump via the hash-table jump table on TOS (Bswitch).
    Switch,
    /// Push constants[OPERAND] (Bconstant, index packed in the opcode).
    Constant(u16),
}

/// A decoded instruction and where it sits in the code string.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Instr {
    /// Byte offset of the opcode within the code string.
    pub offset: usize,
    /// Total encoded length (opcode plus operand bytes).
    pub len: usize,
    pub op: Op,
}

// GNU bytecode.c opcode values (octal, as in BYTE_CODES).
const B_STACK_REF: u8 = 0o000;
const B_VARREF: u8 = 0o010;
const B_VARSET: u8 = 0o020;
const B_VARBIND: u8 = 0o030;
const B_CALL: u8 = 0o040;
const B_UNBIND: u8 = 0o050;
const B_POPHANDLER: u8 = 0o060;
const B_PUSHCONDITIONCASE: u8 = 0o061;
const B_PUSHCATCH: u8 = 0o062;
const B_NTH: u8 = 0o070;
const B_CONSTANT2: u8 = 0o201;
const B_GOTO: u8 = 0o202;
const B_RETURN: u8 = 0o207;
const B_LISTN: u8 = 0o257;
const B_CONCATN: u8 = 0o260;
const B_INSERTN: u8 = 0o261;
const B_STACK_SET: u8 = 0o262;
const B_STACK_SET2: u8 = 0o263;
const B_DISCARDN: u8 = 0o266;
const B_SWITCH: u8 = 0o267;
const B_CONSTANT: u8 = 0o300;

/// Operand reader over the code string (GNU's FETCH/FETCH2), carrying
/// the instruction context so truncation errors are precise.
struct OperandReader<'a> {
    code: &'a [u8],
    cursor: usize,
    offset: usize,
    byte: u8,
}

impl OperandReader<'_> {
    fn fetch(&mut self) -> Result<u16, ByteCodeError> {
        let value = *self
            .code
            .get(self.cursor)
            .ok_or(ByteCodeError::TruncatedOperand {
                offset: self.offset,
                byte: self.byte,
            })?;
        self.cursor += 1;
        Ok(value as u16)
    }

    fn fetch2(&mut self) -> Result<u16, ByteCodeError> {
        let low = self.fetch()?;
        let high = self.fetch()?;
        Ok(low | (high << 8))
    }

    /// The six operand-in-opcode families share one layout: +0..+5 pack
    /// the operand into the opcode, +6 takes one trailing byte, +7 two.
    fn family_operand(&mut self, base: u8) -> Result<u16, ByteCodeError> {
        match self.byte - base {
            immediate @ 0..=5 => Ok(immediate as u16),
            6 => self.fetch(),
            _ => self.fetch2(),
        }
    }
}

/// The op of an opcode with no operand at all, for `decode_instr' and
/// the table `operandless_op' reads: evaluated at compile time.
const fn plain_op(byte: u8) -> Option<Op> {
    match byte {
        B_POPHANDLER => Some(Op::PopHandler),
        B_NTH => Some(Op::Nth),
        0o071 => Some(Op::Symbolp),
        0o072 => Some(Op::Consp),
        0o073 => Some(Op::Stringp),
        0o074 => Some(Op::Listp),
        0o075 => Some(Op::Eq),
        0o076 => Some(Op::Memq),
        0o077 => Some(Op::Not),
        0o100 => Some(Op::Car),
        0o101 => Some(Op::Cdr),
        0o102 => Some(Op::Cons),
        0o103 => Some(Op::List1),
        0o104 => Some(Op::List2),
        0o105 => Some(Op::List3),
        0o106 => Some(Op::List4),
        0o107 => Some(Op::Length),
        0o110 => Some(Op::Aref),
        0o111 => Some(Op::Aset),
        0o112 => Some(Op::SymbolValue),
        0o113 => Some(Op::SymbolFunction),
        0o114 => Some(Op::Set),
        0o115 => Some(Op::Fset),
        0o116 => Some(Op::Get),
        0o117 => Some(Op::Substring),
        0o120 => Some(Op::Concat2),
        0o121 => Some(Op::Concat3),
        0o122 => Some(Op::Concat4),
        0o123 => Some(Op::Sub1),
        0o124 => Some(Op::Add1),
        0o125 => Some(Op::Eqlsign),
        0o126 => Some(Op::Gtr),
        0o127 => Some(Op::Lss),
        0o130 => Some(Op::Leq),
        0o131 => Some(Op::Geq),
        0o132 => Some(Op::Diff),
        0o133 => Some(Op::Negate),
        0o134 => Some(Op::Plus),
        0o135 => Some(Op::Max),
        0o136 => Some(Op::Min),
        0o137 => Some(Op::Mult),
        0o140 => Some(Op::Point),
        0o141 => Some(Op::SaveCurrentBufferObsolete),
        0o142 => Some(Op::GotoChar),
        0o143 => Some(Op::Insert),
        0o144 => Some(Op::PointMax),
        0o145 => Some(Op::PointMin),
        0o146 => Some(Op::CharAfter),
        0o147 => Some(Op::FollowingChar),
        0o150 => Some(Op::PrecedingChar),
        0o151 => Some(Op::CurrentColumn),
        0o152 => Some(Op::IndentTo),
        0o154 => Some(Op::Eolp),
        0o155 => Some(Op::Eobp),
        0o156 => Some(Op::Bolp),
        0o157 => Some(Op::Bobp),
        0o160 => Some(Op::CurrentBuffer),
        0o161 => Some(Op::SetBuffer),
        0o162 => Some(Op::SaveCurrentBuffer),
        0o164 => Some(Op::InteractiveP),
        0o165 => Some(Op::ForwardChar),
        0o166 => Some(Op::ForwardWord),
        0o167 => Some(Op::SkipCharsForward),
        0o170 => Some(Op::SkipCharsBackward),
        0o171 => Some(Op::ForwardLine),
        0o172 => Some(Op::CharSyntax),
        0o173 => Some(Op::BufferSubstring),
        0o174 => Some(Op::DeleteRegion),
        0o175 => Some(Op::NarrowToRegion),
        0o176 => Some(Op::Widen),
        0o177 => Some(Op::EndOfLine),
        B_RETURN => Some(Op::Return),
        0o210 => Some(Op::Discard),
        0o211 => Some(Op::Dup),
        0o212 => Some(Op::SaveExcursion),
        0o213 => Some(Op::SaveWindowExcursion),
        0o214 => Some(Op::SaveRestriction),
        0o215 => Some(Op::Catch),
        0o216 => Some(Op::UnwindProtect),
        0o217 => Some(Op::ConditionCase),
        0o220 => Some(Op::TempOutputBufferSetup),
        0o221 => Some(Op::TempOutputBufferShow),
        0o223 => Some(Op::SetMarker),
        0o224 => Some(Op::MatchBeginning),
        0o225 => Some(Op::MatchEnd),
        0o226 => Some(Op::Upcase),
        0o227 => Some(Op::Downcase),
        0o230 => Some(Op::StringEqlsign),
        0o231 => Some(Op::StringLss),
        0o232 => Some(Op::Equal),
        0o233 => Some(Op::Nthcdr),
        0o234 => Some(Op::Elt),
        0o235 => Some(Op::Member),
        0o236 => Some(Op::Assq),
        0o237 => Some(Op::Nreverse),
        0o240 => Some(Op::Setcar),
        0o241 => Some(Op::Setcdr),
        0o242 => Some(Op::CarSafe),
        0o243 => Some(Op::CdrSafe),
        0o244 => Some(Op::Nconc),
        0o245 => Some(Op::Quo),
        0o246 => Some(Op::Rem),
        0o247 => Some(Op::Numberp),
        0o250 => Some(Op::Integerp),
        B_SWITCH => Some(Op::Switch),
        _ => None,
    }
}

/// Decode one instruction starting at `offset`.  `code` is the whole
/// string so jump validation can happen later against full bounds.
fn decode_instr(code: &[u8], offset: usize) -> Result<Instr, ByteCodeError> {
    let byte = *code
        .get(offset)
        .ok_or(ByteCodeError::EndOfCode { offset })?;
    let mut reader = OperandReader {
        code,
        cursor: offset + 1,
        offset,
        byte,
    };

    let op = match byte {
        // Bstack_ref+0 is deliberately unimplemented in GNU (its slot is
        // the CASE_ABORT arm): the compiler emits Bdup instead.
        B_STACK_REF => return Err(ByteCodeError::UnknownOpcode { offset, byte }),
        0o001..=0o007 => Op::StackRef(reader.family_operand(B_STACK_REF)?),
        0o010..=0o017 => Op::VarRef(reader.family_operand(B_VARREF)?),
        0o020..=0o027 => Op::VarSet(reader.family_operand(B_VARSET)?),
        0o030..=0o037 => Op::VarBind(reader.family_operand(B_VARBIND)?),
        0o040..=0o047 => Op::Call(reader.family_operand(B_CALL)?),
        0o050..=0o057 => Op::Unbind(reader.family_operand(B_UNBIND)?),
        B_PUSHCONDITIONCASE => Op::PushConditionCase {
            target: reader.fetch2()?,
        },
        B_PUSHCATCH => Op::PushCatch {
            target: reader.fetch2()?,
        },
        B_CONSTANT2 => Op::Constant2(reader.fetch2()?),
        B_GOTO => Op::Goto {
            target: reader.fetch2()?,
        },
        0o203 => Op::GotoIfNil {
            target: reader.fetch2()?,
        },
        0o204 => Op::GotoIfNonNil {
            target: reader.fetch2()?,
        },
        0o205 => Op::GotoIfNilElsePop {
            target: reader.fetch2()?,
        },
        0o206 => Op::GotoIfNonNilElsePop {
            target: reader.fetch2()?,
        },
        B_LISTN => Op::ListN(reader.fetch()? as u8),
        B_CONCATN => Op::ConcatN(reader.fetch()? as u8),
        B_INSERTN => Op::InsertN(reader.fetch()? as u8),
        B_STACK_SET => Op::StackSet(reader.fetch()?),
        B_STACK_SET2 => Op::StackSet(reader.fetch2()?),
        B_DISCARDN => {
            let raw = reader.fetch()? as u8;
            Op::DiscardN {
                count: raw & 0x7F,
                preserve_tos: raw & 0x80 != 0,
            }
        }
        B_CONSTANT.. => Op::Constant((byte - B_CONSTANT) as u16),
        // Undefined byte values: 0o063-0o067, 0o153, 0o163, 0o200,
        // 0o222, 0o251-0o256, 0o264, 0o265, 0o270-0o277.  GNU's exec
        // loop signals "Invalid byte opcode" for all of them.
        // Every opcode with no operand: the table `operandless_op' reads.
        _ => match plain_op(byte) {
            Some(op) => op,
            None => return Err(ByteCodeError::UnknownOpcode { offset, byte }),
        },
    };
    Ok(Instr {
        offset,
        len: reader.cursor - offset,
        op,
    })
}

/// Decode and validate a whole opcode stream against its constants
/// vector: every opcode known, no truncated operands, constant indices
/// in range, jump targets at instruction boundaries within the code.
#[cfg(test)]
pub fn decode_program(code: &[u8], constants_len: usize) -> Result<Vec<Instr>, ByteCodeError> {
    let mut instrs = Vec::new();
    let mut offset = 0;
    while offset < code.len() {
        let instr = decode_instr(code, offset)?;
        offset += instr.len;
        instrs.push(instr);
    }

    let boundaries: std::collections::HashSet<usize> =
        instrs.iter().map(|instr| instr.offset).collect();
    let check_jump = |offset: usize, target: u16| -> Result<(), ByteCodeError> {
        let target = target as usize;
        if target >= code.len() {
            return Err(ByteCodeError::JumpOutOfRange {
                offset,
                target,
                code_len: code.len(),
            });
        }
        if !boundaries.contains(&target) {
            return Err(ByteCodeError::JumpIntoInstruction { offset, target });
        }
        Ok(())
    };
    let check_constant = |offset: usize, index: u16| -> Result<(), ByteCodeError> {
        let index = index as usize;
        if index >= constants_len {
            return Err(ByteCodeError::ConstantOutOfRange {
                offset,
                index,
                constants_len,
            });
        }
        Ok(())
    };

    for instr in &instrs {
        match instr.op {
            Op::VarRef(index) | Op::VarSet(index) | Op::VarBind(index) => {
                check_constant(instr.offset, index)?;
            }
            Op::Constant(index) | Op::Constant2(index) => check_constant(instr.offset, index)?,
            Op::Goto { target }
            | Op::GotoIfNil { target }
            | Op::GotoIfNonNil { target }
            | Op::GotoIfNilElsePop { target }
            | Op::GotoIfNonNilElsePop { target }
            | Op::PushCatch { target }
            | Op::PushConditionCase { target } => check_jump(instr.offset, target)?,
            _ => {}
        }
    }
    Ok(instrs)
}

/// The argument contract of a byte-code function.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum ArgSpec {
    /// Lexical-binding packed integer: bits 0..6 = minimum arguments,
    /// bit 7 = &rest present, bits 8..14 = maximum non-rest arguments
    /// (exec_byte_code's ARGS_TEMPLATE).
    Packed {
        mandatory: u8,
        nonrest: u8,
        rest: bool,
    },
    /// Old-style dynamic-binding argument list; arguments are
    /// dynamically bound by the VM prologue rather than pushed.
    Legacy(Value),
}

/// exec_byte_code's reading of an ARGS_TEMPLATE fixnum in range.
#[inline(always)]
fn packed_template(template: i64) -> ArgSpec {
    ArgSpec::Packed {
        mandatory: (template & 0x7F) as u8,
        nonrest: ((template >> 8) & 0x7F) as u8,
        rest: template & 0x80 != 0,
    }
}

impl ArgSpec {
    fn from_value(value: &Value) -> Result<ArgSpec, ByteCodeError> {
        match value.kind() {
            Kind::Integer(packed) => {
                if !(0..=0x7FFF).contains(&packed) {
                    return Err(ByteCodeError::MalformedObject(format!(
                        "argument template {packed} out of range"
                    )));
                }
                Ok(ArgSpec::Packed {
                    mandatory: (packed & 0x7F) as u8,
                    nonrest: ((packed >> 8) & 0x7F) as u8,
                    rest: packed & 0x80 != 0,
                })
            }
            Kind::Nil | Kind::Cons(_) => Ok(ArgSpec::Legacy(*value)),
            other => Err(ByteCodeError::MalformedObject(format!(
                "argument spec must be an integer or list, got {}",
                other.value().type_name()
            ))),
        }
    }
}

/// The original canonical code string, fetched directly at each instruction.
#[derive(Clone, Copy, Debug)]
pub struct CodeBytes {
    original: Value,
}

impl CodeBytes {
    fn new(original: Value) -> Result<Self, ByteCodeError> {
        let Kind::StringObject(state) = original.kind() else {
            return Err(ByteCodeError::MalformedObject(
                "code slot is not a string".into(),
            ));
        };
        if state.borrow().is_multibyte() {
            return Err(ByteCodeError::NonUnibyteCode { char_index: 0 });
        }
        Ok(Self { original })
    }

    pub(crate) fn original(&self) -> Value {
        self.original
    }

    /// The code string itself: `new' and `for_call' make a CodeBytes only
    /// from a string object.
    #[inline(always)]
    pub(crate) fn string(&self) -> crate::lisp::alloc::StringObjectRef {
        match self.original.kind() {
            Kind::StringObject(string) => string,
            // SAFETY: every constructor checked the kind (see above).
            _ => unsafe { std::hint::unreachable_unchecked() },
        }
    }

    /// BODY must not invoke Lisp, collect, or mutate the code string.
    /// The borrow ends before callbacks and frame changes.
    #[inline]
    pub(crate) fn with_bytes<R>(&self, body: impl FnOnce(&[u8]) -> R) -> R {
        let Kind::StringObject(state) = self.original.kind() else {
            unreachable!("validated code string")
        };
        body(state.borrow().bytes())
    }

    /// Whether the verifier's results for the string are those of its
    /// bytes (see `verify').
    #[inline(always)]
    pub(crate) fn is_current(&self) -> bool {
        self.string().code_state() == crate::lisp::alloc::CodeState::Current
    }

    /// `data' and `is_current', with one read of the code string.
    #[inline(always)]
    pub(crate) fn data_and_current(&self) -> (*const u8, bool) {
        let string = self.string();
        (
            string.data(),
            string.code_state() == crate::lisp::alloc::CodeState::Current,
        )
    }

    /// The bytes as a pointer, SDATA as exec_byte_code keeps it in
    /// `bytestr_data': valid until Lisp runs, a collection starts or a
    /// string is stored into, after which the dispatch loop fetches it
    /// again (a collection's compaction may have moved the bytes).
    #[inline(always)]
    pub(crate) fn data(&self) -> *const u8 {
        self.string().data()
    }

    /// `data', fetched again after a call that changed no code string
    /// (`code_changes' as before it) while the bytes were current and
    /// verified: still those bytes, maybe moved by a collection's
    /// compaction.
    ///
    /// # Safety
    /// The bytes were current before the call.
    #[inline(always)]
    pub(crate) unsafe fn data_unchanged(&self) -> *const u8 {
        debug_assert!(self.is_current(), "the bytes are those verified");
        // SAFETY: the caller's contract.
        unsafe { self.string().code_data_unchanged() }
    }
}

/// Entry fields read from the shared closure. The VM uses this same value;
/// there is no second activation representation or retained decoded program.
#[derive(Clone, Debug)]
pub struct ByteCodeObject {
    pub argspec: ArgSpec,
    pub code: CodeBytes,
    /// The original CLOSURE_CONSTANTS object, not a snapshot of its slots.
    pub constants: VectorRef,
    pub stack_depth: usize,
    /// The verifier's result for this code, once a frame runs it.
    pub(crate) verified: Option<&'static verify::VerifiedCode>,
}

/// The op of an opcode byte that is a whole instruction (no operand
/// bytes, no constant index to check), or None: `decode_instr's answer
/// for that byte alone, found once for all 256.
#[inline]
fn operandless_op(byte: u8) -> Option<Op> {
    OPERANDLESS_OPS[usize::from(byte)]
}

/// `operandless_op's answers, built at compile time: the opcodes with no
/// operand, and the stack-ref, call and unbind families' members whose
/// operand is in the opcode (a variable family's index names a constant
/// to check, and stays out).
static OPERANDLESS_OPS: [Option<Op>; 256] = {
    let mut table = [None; 256];
    let mut index = 0;
    while index < 256 {
        let byte = index as u8;
        table[index] = match byte {
            0o001..=0o005 => Some(Op::StackRef((byte - B_STACK_REF) as u16)),
            0o040..=0o045 => Some(Op::Call((byte - B_CALL) as u16)),
            0o050..=0o055 => Some(Op::Unbind((byte - B_UNBIND) as u16)),
            _ => plain_op(byte),
        };
        index += 1;
    }
    table
};

/// Decode only the instruction about to execute. Bounds checks protect Rust
/// indexing; no instruction inventory or offset table survives a callback.
#[inline]
fn fetch_instruction(
    code: &[u8],
    offset: usize,
    constants_len: usize,
) -> Result<Instr, ByteCodeError> {
    let instr = decode_instr(code, offset)?;
    if let Op::VarRef(index)
    | Op::VarSet(index)
    | Op::VarBind(index)
    | Op::Constant(index)
    | Op::Constant2(index) = instr.op
    {
        check_constant_index(offset, index, constants_len)?;
    }
    // bytecode.c only uses a branch or handler destination when control
    // transfers there. An untaken branch must not inspect it. The next
    // decode bounds-checks the actual PC before reading any bytes, so even
    // an invalid taken branch cannot perform an out-of-bounds Rust access.
    Ok(instr)
}

/// `fetch_instruction' for the variable families and Bunbind, whose
/// operand is in the opcode (+0..+5), the next byte (+6) or the next two
/// (+7), read without the general decoder's match; None for any other
/// opcode, a truncated operand or a constant out of range, which the
/// general decoder reports.
#[inline(always)]
fn fetch_family_instruction(code: &[u8], offset: usize, constants_len: usize) -> Option<Instr> {
    let byte = *code.get(offset)?;
    let (operand, len) = match byte & 7 {
        6 => (u16::from(*code.get(offset + 1)?), 2),
        7 => (
            u16::from(*code.get(offset + 1)?) | (u16::from(*code.get(offset + 2)?) << 8),
            3,
        ),
        immediate => (u16::from(immediate), 1),
    };
    let op = match byte >> 3 {
        1 => Op::VarRef(operand),
        2 => Op::VarSet(operand),
        3 => Op::VarBind(operand),
        5 => {
            return Some(Instr {
                offset,
                len,
                op: Op::Unbind(operand),
            });
        }
        _ => return None,
    };
    (usize::from(operand) < constants_len).then_some(Instr { offset, len, op })
}

/// Shared by direct byte dispatch and the interpreter fallback. A constant
/// access checks its actual index when executed; dead code stays unread.
#[inline]
fn check_constant_index(
    offset: usize,
    index: u16,
    constants_len: usize,
) -> Result<(), ByteCodeError> {
    if usize::from(index) >= constants_len {
        return Err(ByteCodeError::ConstantOutOfRange {
            offset,
            index: usize::from(index),
            constants_len,
        });
    }
    Ok(())
}

/// Whether record slots look like a GENUINE GNU byte-code function
/// (argspec, opcode string, constants vector, stack depth) rather than
/// Emaxx's byte-compile facade (an executable lambda in slot 0).
#[cfg(test)]
pub fn slots_are_genuine_bytecode(slots: &[Value]) -> bool {
    slots.len() >= 4
        && matches!(
            slots[0].kind(),
            Kind::Integer(_) | Kind::Nil | Kind::Cons(_)
        )
        && slots[1].is_string()
        && matches!(slots[2].kind(), Kind::Vector(_))
        && matches!(slots[3].kind(), Kind::Integer(_))
}

impl ByteCodeObject {
    /// Parse and validate a genuine byte-code function from record
    /// slots ([argspec, code, constants, depth, doc?, interactive?]).
    /// Returns `Ok(None)` for Emaxx facade objects, which are executed
    /// through their embedded lambda instead.
    #[cfg(test)]
    pub fn from_slots(slots: &[Value]) -> Result<Option<ByteCodeObject>, ByteCodeError> {
        let object = Self::from_fields(slots.len(), |index| slots.get(index).copied())?;
        if let Some(object) = &object {
            // This public diagnostic parser retains its whole-program
            // validation contract. Ordinary closure entry skips that pass.
            object
                .code
                .with_bytes(|code| decode_program(code, object.constants.len()))?;
        }
        Ok(object)
    }

    pub(crate) fn from_closure(
        closure: crate::lisp::types::ClosureRef,
    ) -> Result<Option<Self>, ByteCodeError> {
        Self::from_fields(closure.public_len(), |index| closure.get(index))
    }

    /// bytecode.c's Bcall test before `goto setup_frame', and setup_frame's
    /// reads of the closure: a fixnum argument template, the code string,
    /// the constants vector and the depth. None for any closure that is
    /// not such a byte-code function (or whose fields `from_closure'
    /// rejects), which the caller then calls through funcall.
    #[inline(always)]
    pub(crate) fn for_call(closure: crate::lisp::types::ClosureRef) -> Option<Self> {
        Self::for_entry(closure, |arguments| {
            arguments
                .fixnum()
                .filter(|template| (0..=0x7FFF).contains(template))
                .map(packed_template)
        })
    }

    /// `for_call' as funcall_lambda reads the closure: a dynamic-binding
    /// function's formal argument list (nil or a cons), which funcall_lambda
    /// binds itself before exec_byte_code runs the code with no arguments,
    /// as well as a template.
    #[inline]
    pub(crate) fn for_funcall(closure: crate::lisp::types::ClosureRef) -> Option<Self> {
        Self::for_entry(closure, |arguments| match arguments.fixnum() {
            Some(template) => (0..=0x7FFF)
                .contains(&template)
                .then(|| packed_template(template)),
            None => {
                (arguments.is_nil() || arguments.is_cons()).then_some(ArgSpec::Legacy(arguments))
            }
        })
    }

    /// The fields `for_call' and `for_funcall' read, with the argument
    /// contract ARGSPEC makes of the first.
    #[inline(always)]
    fn for_entry(
        closure: crate::lisp::types::ClosureRef,
        argspec: impl FnOnce(Value) -> Option<ArgSpec>,
    ) -> Option<Self> {
        if closure.public_len() < 4 {
            return None;
        }
        // SAFETY: the closure has at least four slots.
        let (arguments, code, constants, depth) = unsafe {
            (
                closure.get_unchecked(0),
                closure.get_unchecked(1),
                closure.get_unchecked(2),
                closure.get_unchecked(3),
            )
        };
        let argspec = argspec(arguments)?;
        let Kind::StringObject(string) = code.kind() else {
            return None;
        };
        let Kind::Vector(constants) = constants.kind() else {
            return None;
        };
        let depth = depth.fixnum().filter(|depth| *depth >= 0)?;
        // Verified code is unibyte: any change to the string retires its
        // results.
        if string.code_state() != crate::lisp::alloc::CodeState::Current
            && string.borrow().is_multibyte()
        {
            return None;
        }
        Some(ByteCodeObject {
            argspec,
            code: CodeBytes { original: code },
            constants,
            stack_depth: depth as usize,
            verified: None,
        })
    }

    fn from_fields(
        len: usize,
        field: impl Fn(usize) -> Option<Value>,
    ) -> Result<Option<Self>, ByteCodeError> {
        if len < 4 {
            return Ok(None);
        }
        // bytecode.c:setup_frame reads the closure's actual fields once.
        // No callback runs here, so retain those words through validation
        // instead of reloading and reclassifying the same slots.
        let (Some(arguments), Some(code), Some(constants), Some(depth)) =
            (field(0), field(1), field(2), field(3))
        else {
            return Ok(None);
        };
        if !matches!(
            arguments.kind(),
            Kind::Integer(_) | Kind::Nil | Kind::Cons(_)
        ) || !code.is_string()
        {
            return Ok(None);
        }
        let (Kind::Vector(constants), Kind::Integer(depth)) = (constants.kind(), depth.kind())
        else {
            return Ok(None);
        };
        let argspec = ArgSpec::from_value(&arguments)?;
        let code = CodeBytes::new(code)?;
        if depth < 0 {
            return Err(ByteCodeError::MalformedObject(format!(
                "negative stack depth {depth}"
            )));
        }
        Ok(Some(ByteCodeObject {
            argspec,
            code,
            constants,
            stack_depth: depth as usize,
            verified: None,
        }))
    }
}

/// How an `.elc` payload should be treated by the loader.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ElcKind {
    /// No ELC header: ordinary Lisp source.
    PlainLisp,
    /// Emaxx's own textual compiled stub (`;ELC` + newline, no
    /// version byte): readable macro-expanded Lisp.
    EmaxxStub,
    /// GNU `byte-compile-insert-header` versioned header
    /// (`;ELC<0x1e>`); the forms may still be ordinary readable Lisp
    /// (headered plain files) or contain genuine `#[...]` bytecode —
    /// distinguishing those requires reading the forms.
    GnuVersioned,
}

/// Classify raw `.elc` file bytes by header alone.
#[cfg(test)]
pub fn classify_elc_header(bytes: &[u8]) -> ElcKind {
    if bytes.starts_with(b";ELC\x1e") {
        ElcKind::GnuVersioned
    } else if bytes.starts_with(b";ELC") {
        ElcKind::EmaxxStub
    } else {
        ElcKind::PlainLisp
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn the_operandless_table_is_the_decoders_answer_for_each_byte() {
        // The one-byte instructions decode_instr decodes alone, without a
        // constant index to check.
        for byte in 0..=255u8 {
            let expected = decode_instr(&[byte], 0)
                .ok()
                .filter(|instr| {
                    instr.len == 1
                        && !matches!(
                            instr.op,
                            Op::VarRef(_)
                                | Op::VarSet(_)
                                | Op::VarBind(_)
                                | Op::Constant(_)
                                | Op::Constant2(_)
                        )
                })
                .map(|instr| instr.op);
            assert_eq!(operandless_op(byte), expected, "opcode {byte:#o}");
        }
    }

    #[test]
    fn the_family_decoder_answers_as_fetch_instruction() {
        // Every opcode with each operand width, and constant vectors on
        // both sides of the operand: the fast decoder gives the general
        // decoder's instruction or leaves the opcode to it.
        for byte in 0..=255u8 {
            for tail in [&[][..], &[3][..], &[0x34, 0x12][..]] {
                let mut code = vec![byte];
                code.extend_from_slice(tail);
                for constants_len in [0, 3, 4, 0x1235] {
                    let general = fetch_instruction(&code, 0, constants_len).ok();
                    match fetch_family_instruction(&code, 0, constants_len) {
                        Some(instr) => assert_eq!(Some(instr), general, "{code:?} {constants_len}"),
                        None => assert!(
                            general.is_none()
                                || !matches!(
                                    general.map(|instr| instr.op),
                                    Some(
                                        Op::VarRef(_)
                                            | Op::VarSet(_)
                                            | Op::VarBind(_)
                                            | Op::Unbind(_)
                                    )
                                ),
                            "{code:?} {constants_len}"
                        ),
                    }
                }
            }
        }
    }

    #[test]
    fn decodes_operand_in_opcode_families() {
        // varref3; constant0; return
        let code = [0o013, 0o300, 0o207];
        let instrs = decode_program(&code, 4).unwrap();
        assert_eq!(
            instrs.iter().map(|instr| instr.op).collect::<Vec<_>>(),
            vec![Op::VarRef(3), Op::Constant(0), Op::Return]
        );
        assert_eq!(instrs[1].offset, 1);
        assert_eq!(instrs[2].offset, 2);
    }

    #[test]
    fn decodes_one_and_two_byte_operands() {
        // varref6 200; varref7 0x0102; return
        let code = [0o016, 200, 0o017, 0x02, 0x01, 0o207];
        let instrs = decode_program(&code, 300).unwrap();
        assert_eq!(instrs[0].op, Op::VarRef(200));
        assert_eq!(instrs[0].len, 2);
        assert_eq!(instrs[1].op, Op::VarRef(0x0102));
        assert_eq!(instrs[1].len, 3);
    }

    #[test]
    fn rejects_undefined_opcodes() {
        for byte in [
            0o000u8, 0o063, 0o067, 0o153, 0o163, 0o200, 0o222, 0o251, 0o256, 0o264, 0o265, 0o270,
            0o277,
        ] {
            let err = decode_program(&[byte], 0).unwrap_err();
            assert_eq!(
                err,
                ByteCodeError::UnknownOpcode { offset: 0, byte },
                "byte {byte:o}"
            );
        }
    }

    #[test]
    fn rejects_truncated_operands() {
        // goto needs two operand bytes; only one present.
        let err = decode_program(&[0o202, 0x00], 0).unwrap_err();
        assert_eq!(
            err,
            ByteCodeError::TruncatedOperand {
                offset: 0,
                byte: 0o202
            }
        );
    }

    #[test]
    fn rejects_constant_out_of_range() {
        // constant2 index 7 with a 3-entry vector.
        let err = decode_program(&[0o201, 7, 0, 0o207], 3).unwrap_err();
        assert_eq!(
            err,
            ByteCodeError::ConstantOutOfRange {
                offset: 0,
                index: 7,
                constants_len: 3
            }
        );
    }

    #[test]
    fn rejects_jump_out_of_range_and_mid_instruction() {
        // goto 99 in a 4-byte program.
        let err = decode_program(&[0o202, 99, 0, 0o207], 0).unwrap_err();
        assert!(matches!(
            err,
            ByteCodeError::JumpOutOfRange { target: 99, .. }
        ));
        // goto 1 targets its own operand byte.
        let err = decode_program(&[0o202, 1, 0, 0o207], 0).unwrap_err();
        assert!(matches!(
            err,
            ByteCodeError::JumpIntoInstruction { target: 1, .. }
        ));
        // goto 3 (the return) is a valid boundary.
        decode_program(&[0o202, 3, 0, 0o207], 0).unwrap();
    }

    #[test]
    fn decodes_discardn_preserve_tos_flag() {
        let instrs = decode_program(&[0o266, 0x83, 0o207], 0).unwrap();
        assert_eq!(
            instrs[0].op,
            Op::DiscardN {
                count: 3,
                preserve_tos: true
            }
        );
        let instrs = decode_program(&[0o266, 0x03, 0o207], 0).unwrap();
        assert_eq!(
            instrs[0].op,
            Op::DiscardN {
                count: 3,
                preserve_tos: false
            }
        );
    }

    #[test]
    fn decodes_handler_targets() {
        // pushcatch -> offset 4 (the return); pophandler; return
        let code = [0o062, 4, 0, 0o060, 0o207];
        let instrs = decode_program(&code, 0).unwrap();
        assert_eq!(instrs[0].op, Op::PushCatch { target: 4 });
        assert_eq!(instrs[1].op, Op::PopHandler);
    }

    #[test]
    fn argspec_unpacks_gnu_template() {
        // (a b &optional c &rest d) = mandatory 2, nonrest 3, rest.
        let spec = ArgSpec::from_value(&Value::Integer(0x0382)).unwrap();
        assert_eq!(
            spec,
            ArgSpec::Packed {
                mandatory: 2,
                nonrest: 3,
                rest: true
            }
        );
    }

    #[test]
    fn classifies_elc_headers() {
        assert_eq!(
            classify_elc_header(b";ELC\x1e\x17\x00\x00\x00"),
            ElcKind::GnuVersioned
        );
        assert_eq!(classify_elc_header(b";ELC\n(progn)"), ElcKind::EmaxxStub);
        assert_eq!(
            classify_elc_header(b";; plain -*- lexical-binding: t -*-"),
            ElcKind::PlainLisp
        );
    }

    /// Genuine `.elc` produced by the pinned GNU Emacs 30.2 oracle from
    /// trivial source (arithmetic, branch, condition-case, while loop,
    /// &rest) — every embedded `#[...]` object must decode cleanly.
    const ORACLE_ELC: &str = include_str!("bytecode/fixture-oracle-30.2.elc");

    /// The forms of the compiled file ELC, read as `load' reads one: by
    /// the interpreter's reader, `#@N' lazy docs skipped by byte count,
    /// `#$' the file being loaded, each `#[...]' built as it closes.
    pub(crate) fn read_fixture_forms(
        interp: &mut crate::lisp::eval::Interpreter,
        elc: &str,
    ) -> crate::lisp::alloc::RootedVec<Value> {
        let mut env = crate::lisp::types::Env::new();
        let mut offset = 0;
        let mut forms = crate::lisp::alloc::RootedVec::new();
        while let Some(form) = crate::lisp::read_next_load_input_form(
            interp,
            crate::lisp::LoadInput::File(elc.as_bytes()),
            &mut offset,
            &mut env,
        )
        .unwrap()
        {
            forms.push(form);
        }
        forms
    }

    fn collect_byte_code_slot_lists(value: &Value, found: &mut Vec<Vec<Value>>) {
        if let Kind::Closure(closure) = value.kind() {
            if closure.is_bytecode() {
                found.push(closure.slots().collect());
            }
            return;
        }
        let Ok(items) = value.to_vec() else { return };
        for item in items {
            collect_byte_code_slot_lists(&item, found);
        }
    }

    /// Second fixture set: buffer ops, save-excursion, unwind-protect,
    /// catch/throw, dynamic binding, and a Bswitch jump table.
    pub(crate) const ORACLE_ELC2: &str = include_str!("bytecode/fixture-oracle2-30.2.elc");

    /// Parse an oracle fixture into named byte-code objects
    /// ((defalias 'NAME #[...]) pairs), shared with the VM tests.
    pub(crate) fn named_objects(
        interp: &mut crate::lisp::eval::Interpreter,
        elc: &str,
    ) -> std::collections::HashMap<String, ByteCodeObject> {
        let forms = read_fixture_forms(interp, elc);
        let mut objects = std::collections::HashMap::new();
        for form in &forms {
            let Ok(items) = form.to_vec() else { continue };
            let kinds = crate::lisp::types::kinds(&items);
            let [Kind::Symbol(head), name_form, object_form] = kinds.as_slice() else {
                continue;
            };
            if !head.is(cached_symbol!("defalias")) {
                continue;
            }
            let Ok(name_items) = name_form.value().to_vec() else {
                continue;
            };
            let name_kinds = crate::lisp::types::kinds(&name_items);
            let [Kind::Symbol(quote), Kind::Symbol(name)] = name_kinds.as_slice() else {
                continue;
            };
            if !quote.is(cached_symbol!("quote")) {
                continue;
            }
            let mut slot_lists = Vec::new();
            collect_byte_code_slot_lists(&object_form.value(), &mut slot_lists);
            if let Some(slots) = slot_lists.first()
                && let Ok(Some(object)) = ByteCodeObject::from_slots(slots)
            {
                objects.insert(name.name_text(), object);
            }
        }
        objects
    }

    pub(crate) fn fixture_objects(
        interp: &mut crate::lisp::eval::Interpreter,
    ) -> std::collections::HashMap<String, ByteCodeObject> {
        named_objects(interp, ORACLE_ELC)
    }

    /// Third fixture: dynamic-binding (legacy list argspec) bytecode.
    pub(crate) const ORACLE_ELC3: &str = include_str!("bytecode/fixture-oracle3-30.2.elc");

    #[test]
    fn loader_executes_genuine_elc_without_sibling_source() {
        // End to end: a genuine GNU `.elc` with NO sibling `.el` loads
        // through load_file_strict, its defaliases resolve to byte-code
        // records, and calls execute on the VM.
        let dir =
            std::env::temp_dir().join(format!("emaxx-bytecode-loader-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let elc = dir.join("fixture-src2.elc");
        std::fs::write(&elc, ORACLE_ELC2).unwrap();
        let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
        super::super::load_file_strict(&mut interp, &elc).unwrap();
        let mut env = super::super::types::Env::new();
        let value = interp
            .eval(&Value::list([Value::symbol("emaxx-fx2-buffer")]), &mut env)
            .unwrap();
        assert_eq!(format!("{value}"), "(6 \"hello\" 12)");
        let value = interp
            .eval(
                &Value::list([
                    Value::symbol("emaxx-fx2-switch"),
                    Value::list([Value::symbol("quote"), Value::symbol("gamma")]),
                ]),
                &mut env,
            )
            .unwrap();
        assert_eq!(format!("{value}"), "3");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oracle_elc_fixture_decodes_cleanly() {
        assert_eq!(
            classify_elc_header(ORACLE_ELC.as_bytes()),
            ElcKind::GnuVersioned
        );
        // Read as the loader reads a compiled file: `#@N` lazy docs
        // skipped by byte count, `#$` the file being loaded.
        let mut interp = crate::lisp::eval::Interpreter::new();
        let forms = read_fixture_forms(&mut interp, ORACLE_ELC);
        let mut slot_lists = Vec::new();
        for form in &forms {
            collect_byte_code_slot_lists(form, &mut slot_lists);
        }
        assert_eq!(slot_lists.len(), 5, "five compiled fixture functions");
        for slots in &slot_lists {
            let object = ByteCodeObject::from_slots(slots)
                .expect("oracle bytecode must validate")
                .expect("oracle objects are genuine bytecode");
            assert!(matches!(object.argspec, ArgSpec::Packed { .. }));
            assert!(object.stack_depth > 0);
            let instrs = object
                .code
                .with_bytes(|code| decode_program(code, object.constants.len()))
                .unwrap();
            assert!(matches!(
                instrs.last().map(|instr| instr.op),
                Some(Op::Return)
            ));
        }
        // The &rest fixture must carry the rest flag.
        let rest_specs: Vec<bool> = slot_lists
            .iter()
            .filter_map(|slots| match ArgSpec::from_value(&slots[0]) {
                Ok(ArgSpec::Packed { rest, .. }) => Some(rest),
                _ => None,
            })
            .collect();
        assert!(rest_specs.contains(&true));
    }

    #[test]
    fn from_slots_ignores_emaxx_facade_objects() {
        // Emaxx facade: slot 0 is an executable lambda, not an argspec.
        let slots = [
            Value::lambda(Vec::new(), Vec::new(), Value::Nil),
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ];
        assert!(ByteCodeObject::from_slots(&slots).unwrap().is_none());
    }

    #[test]
    fn from_slots_parses_genuine_object() {
        // #[257 "\211\207" [] 3] — identity: dup; return... using
        // real GNU compiler output shape: argspec 257 = 1 mandatory, 1 max.
        // alloc.c:Fmake_byte_code requires actual unibyte storage. Rust's
        // U+0089/U+0087 text instead constructs a multibyte Lisp string.
        let mut slots = [
            Value::Integer(257),
            Value::StringObject(crate::lisp::types::StringObjectRef::from_unibyte(vec![
                0o211, 0o207,
            ])),
            Value::vector([]),
            Value::Integer(3),
        ];
        let object = ByteCodeObject::from_slots(&slots).unwrap().unwrap();
        assert_eq!(
            object.argspec,
            ArgSpec::Packed {
                mandatory: 1,
                nonrest: 1,
                rest: false
            }
        );
        object
            .code
            .with_bytes(|code| assert_eq!(code, &[0o211, 0o207]));
        assert_eq!(object.stack_depth, 3);
        slots[1] = Value::String(crate::lisp::types::SharedText::from_host_str(
            "\u{89}\u{87}",
        ));
        assert_eq!(
            ByteCodeObject::from_slots(&slots).unwrap_err(),
            ByteCodeError::NonUnibyteCode { char_index: 0 }
        );
    }

    #[test]
    fn bytecode_shape_checks_do_not_read_or_copy_payloads() {
        let code = crate::lisp::primitives::make_shared_string_value_with_multibyte(
            "\u{87}".repeat(4096),
            None,
            false,
        );
        let constants = Value::vector(std::iter::repeat_n(Value::Integer(1), 4096));
        let Kind::StringObject(string) = code.kind() else {
            panic!("mutable code string")
        };
        let Kind::Vector(vector) = constants.kind() else {
            panic!("constant vector")
        };
        // STRINGP and VECTORP inspect tags. The string is mutably borrowed
        // and the constants contain themselves: neither payload needs to
        // be inspected to classify a bytecode object.
        vector.set(0, constants);
        let _code_payload = string.borrow_mut();
        assert!(slots_are_genuine_bytecode(&[
            Value::Integer(0),
            code,
            constants,
            Value::Integer(1),
        ]));
    }

    #[test]
    fn from_slots_rejects_corrupt_code() {
        // Genuine shape but with an undefined opcode byte.
        let slots = [
            Value::Integer(0),
            Value::String(crate::lisp::types::SharedText::from_host_str("\u{53}")), // 0o123 is Sub1 — fine; use 0o153
            Value::vector([]),
            Value::Integer(2),
        ];
        assert!(ByteCodeObject::from_slots(&slots).unwrap().is_some());
        let slots = [
            Value::Integer(0),
            Value::String(crate::lisp::types::SharedText::from_host_str("\u{6B}")), // 0o153: undefined in GNU 30.2
            Value::vector([]),
            Value::Integer(2),
        ];
        assert_eq!(
            ByteCodeObject::from_slots(&slots).unwrap_err(),
            ByteCodeError::UnknownOpcode {
                offset: 0,
                byte: 0o153
            }
        );
    }
}
