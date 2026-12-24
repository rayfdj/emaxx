# A primitive called from native-compiled Lisp (D4): inventory and staged plan

Written on 23 November 2026 before round 374, from a reading of the tree at
round 371. Paths beginning `/home/user/` are those of the container it was
written in: `R/` is this repository and `G/` GNU Emacs 30.2's `src/`. Line
numbers are of that tree, and the expected counts are estimates made by
reading; HANDOVER.md records what each stage measured. Stages S0 and S1 are
round 374.

Read-only work: nothing was built, no cargo ran, and this is the only file written. Besides reading, I ran the prebuilt Emaxx (`target/prof-r371`) under callgrind on four byte-compiled loops (eight short runs, the profile streamed through a pipe, nothing saved) to attribute the three outliers, and re-read two profiles already in the scratchpad (`d17/ns-*.out`, `d4/bc.out`).

Paths: `R/` = `/home/user/emaxx-draft/`, `G/` = `/home/user/emacs-mirror/emacs/src/`, `rt` = `R/src/lisp/native_comp/runtime.rs`, `abi` = `R/src/lisp/native_comp/abi.rs`, `gen` = `R/src/lisp/native_comp/generated_native_subrs_x86_64_unknown_linux_gnu.rs`, `tool` = `R/tools/generate_native_subrs.rs`. Line numbers are of HEAD f30f05ee. Counts are instructions in the plain release build; "per call" excludes the loop (51 in Emaxx, 50 in GNU). Numbers marked "est." are my estimates from reading, to be replaced by the probe's.

## 0. The short version

- GNU's freloc entry for a subr is the address of the subr's C function (`G/comp.c:864-865`, `G/lisp.h:3471-3477`). Emaxx's is a generated shell that passes an index to one shared function, which finds the subr, its cached Rust entry, the interpreter and the handler state, and calls a body written for a by-name dispatcher.
- Of the 64 instructions `bufferp` costs, 40 are the shell and `invoke_subr`, and about 14 of the body's 24 are the slice, `need_args` and `Result` conventions. Only about 10 are the test GNU makes in 12.
- Three things cannot be removed from a general entry in this codebase: the thread-local read that finds the interpreter (3), the handler-list comparison (5) and the `Result` test (3). With the argument slice, the call and the frame that puts the floor at 20 to 23 instructions plus the body. A subr whose body needs none of the three (a type predicate) can cost what GNU's does.
- Proposal: the subr's `function` word names an `extern "C"` function of the subr's own arity in one of four shapes: (a) word entry, the predicate itself; (b) context entry, the interpreter read without handler sync or `Result`; (c) fixed entry, the general path inlined in the wrapper with every static fact folded; (d) MANY entry, the same over the caller's own vector. The generator chooses the shape from name lists kept inside the span the anti-cheat inventory already scans.
- Eleven stages (S0 to S10), each behaviour-neutral. Expected counts are in section 3.1.

## 1. Inventory

### 1.1 GNU

| Piece | Where | Note |
|---|---|---|
| DEFUN: a static `Lisp_Subr` whose `.function.aN` is the C function of N parameters | `G/lisp.h:3471-3477`, union at `2195-2211` | static data; nothing is learned at run time |
| freloc table: `subr->function.a0` for every subr in `Vcomp_subr_list` order | `G/comp.c:864-865` (trampolines replace an entry at `4591`) | native code calls through the table, no arity check |
| `Fbufferp`, `Fvectorp`, `Fkeywordp`, `Frecordp`, `Fsymbol_with_pos_p` | `G/data.c:478, 393, 380, 402, 359` | 8 to 14 instructions each |
| interpreter state | C globals (`current_thread`, `current_buffer`, `Vinternal_interpreter_environment`) | one load each |
| handler pop in native code: `current_thread->m_handlerlist = ...->next` emitted inline | `G/comp.c:2371-2408` | no call into the runtime |
| a signal: `xsignal` to `signal_or_quit` to `unwind_to_catch` to `longjmp`, from inside the subr | `G/eval.c:1839, 1323` | the subr never returns an error |

### 1.2 The Emaxx path for `bufferp` (64 per call against 12)

| # | Piece | Where | Instr. | What it is for |
|---|---|---|---|---|
| 1 | `native_subr_1333(arg_0)`: stores the word, passes index and slice | `gen:17798-17800`, emitted at `tool:179-190` | 8 | the freloc entry; exists because the entry is not the subr |
| 2a | `native_subrs().get(index)` and index to address | `rt:2675-2677` | 2 + 2 | the shell passed a number, not the subr |
| 2b | `full_arity_entry(len)`: load the cached word, test, compare `len` with `max_args_word` | `abi:126-140` | 3 + 3 | the Rust entry is learned at the first call (`rt:2758`, `abi:145-154`, from `abi:224-238`, from `abi:255-262`, from `R/src/lisp/primitives/dispatch.rs:191-193, 299-360`) |
| 2c | `ACTIVE_CALL.get()`, null test | `rt:2776-2779` (record at `669-675`, thread-local at `709`) | 3 | finds the interpreter, the environment and the runtime |
| 2d | `handlers_in_sync()`: `runtime.top_handler == runtime.thread.handler()` | `rt:2782`, `2252-2254` | 5 | see 1.3 |
| 2e | interpreter and environment pointers; `live_values` (free) | `rt:2786-2789`, `3182-3185` | 2 | the body's explicit parameters |
| 2f | indirect call | `rt:2787` | 1 | |
| 2g | `Result` test, `value.word()`; the error arm calls `remember_active_helper_error` | `rt:2790-2792`, `2818-2821` | 4 | see 1.3 |
| 2h | frame, return | | 3 | |
| 3 | the lifted arm: prologue, `need_args`, `args[0].kind()`, t or nil, `Ok` in two registers | arm `R/src/lisp/primitives/dispatch/predicates.rs:496-503`; lifted by `R/src/lisp/mod.rs:225-242`; `need_args` at `R/src/lisp/primitives/interactive.rs:2649-2654` | 24 | the arm's body, verbatim, as a function |

The existing profile confirms the split: `invoke_subr` 32.0, `native_subr_1333` 8.0, `predicates::LIFTED_PRIMITIVES::lifted` 24.0; GNU `Fbufferp` 12.0 (`d17/ns-e-*.out`, `ns-g-*.out`).

### 1.3 What exists only because of how Emaxx is built

1. **The interpreter is a parameter, not a global.** Every primitive takes `&mut Interpreter` and `&mut Env` (`DirectPrimitive`, `dispatch.rs:82-83`). A C-ABI callee has only its Lisp arguments, so it recovers both from `ACTIVE_CALL`, a pointer to a record in the frame that started the native call (`rt:838-870`; a nested call installs its own, `rt:1955-1967`): `interpreter`, `environment` (a `Cell`, rewritten by nested calls), `runtime`. The load is one `fs:`-relative instruction on Linux, the same cost as GNU's read of `current_thread`. The null test (2) guards a call with no active native call.
2. **The handler stack has a Rust half.** Native code pops a handler by writing `m_handlerlist` itself. Emaxx keeps, per handler, a `HandlerEntry` in `runtime.handlers` (`rt:1318`) and a registration in the interpreter (catch tag or condition-case, `rt:5373-5377`). After an inline pop these are stale until `sync_handlers` (`rt:2241-2247`, `2257-2293`) pops them. That must happen before anything that can signal, throw, allocate (a stale entry is a root GNU does not have, comment at `rt:2931-2937`) or run Lisp. The runtime cannot see the pop, so every general entry compares the two list heads. GNU has no counterpart: `handlerlist` is the only handler stack.
3. **An error is a value until the ABI boundary.** A body returns `Err(LispError)` (a boxed error; the `Result` is two words in registers, `R/src/lisp/types.rs:3675-3679`). The C-ABI function turns it into GNU's control flow in `remember_helper_error` (`rt:5293-5311`): `sync_handlers`, `signal_or_quit` (handler-bind, debugger), then `prepare_nonlocal_exit` (`rt:2345-2438`) searches the native handlers of this call, unbinds to the chosen one and returns its jmp buffer, or with no match stores the error in the call's frame (`remember_error`, `rt:2295-2304`) and returns the call's escape buffer; `jump_nonlocal` (`rt:5282-5291`) longjmps. So Emaxx also leaves by longjmp, but from the wrapper, after the body returned. What a wrapper must do: test the `Result`; on `Err` call the cold `remember_active_helper_error` and hold nothing with a destructor or a `RefCell` borrow across it (the jump skips Rust frames); return 0 only if no escape buffer is installed.
4. **`need_args` runs again** because the lifted function is the arm's body unchanged, and the arm was written for `call(interp, name, args, env)`, which anyone may enter with any count. Every caller of the pointer (`call_with_facts`, `dispatch.rs:431-451`; the VM; `invoke_direct_subr`) has already checked the count against the descriptor. It costs 2 or 3 instructions and keeps the bounds checks of `args[i]` away. GNU's function has exactly its parameters.
5. **Facts are learned lazily.** `NativeSubr` carries `kind`, `facts`, `direct` and `full_arity_entry` (`abi:36-49`), each empty until first use. GNU's subr is complete at link time.

### 1.4 Entry shapes in the generated table today (Linux: 1,455 subrs)

| Shape | Count | Emitted at | Path |
|---|---|---|---|
| `function` names a `direct_native_*` in the runtime | 36 (32 fixed, 4 MANY) | `tool:200-240` | the function itself; slow cases call `invoke_subr` through `slow_unary_subr` or `subr_index` (`rt:3187-3203`) |
| `cons` | 1 | `tool:147-153` | `invoke_cons` (`rt:5218-5220`) |
| `<` `>` `<=` `>=` `=` | 5 | `tool:154-171` | `invoke_numeric_comparison` (`rt:5192-5213`): two fixnums at once, else `invoke_subr_many` |
| fixed arity, general | 1,334 | `tool:179-190` | `invoke_subr(index, &[..])` |
| MANY, general | 58 | `tool:173-175` | `invoke_subr_many` (`rt:5222-5254`), then `invoke_subr` |
| UNEVALLED | 21 | `tool:176-178` | `invoke_subr(index, &[args])`; native code does not call these |

Arity of the fixed subrs: 0: 153, 1: 598, 2: 328, 3: 162, 4: 69, 5: 33, 6: 13, 7: 10, 8: 1. The Darwin table (1,445 subrs) has the same 36 targets and shapes.

### 1.5 `DirectSubr` kinds

`DirectSubr` (`rt:2476-2524`) names 46 subrs by `of_name` (`2527-2577`); a subr's kind is a byte of its descriptor, learned at its first `invoke_subr` (`2596-2612`, `2698-2705`). `invoke_subr` tries `full_arity_entry` first; that word is only ever written for kind `Other` (`rt:2758`), so a subr with a kind always goes on to `invoke_kind_subr` (`2710-2725`): `invoke_context_free_kind` (`2627-2672`), then `invoke_variable_subr` (`2843-2890`), then `invoke_word_level_subr` (`2959-3153`), which takes the active call, syncs the handlers (`entered_subr`, `2939-2954`) and runs a cascade of tests on the kind before the subr's own entry (`3158-3174`).

Of the 46, 33 have a direct target or a wrapper of their own and reach the cascade only from a slow path. The 13 that still arrive through a general wrapper on every call are `+`, `-`, `min`, `max`, `apply`, `mapcar`, `maphash`, `member`, `boundp`, `default-boundp`, `default-value`, `local-variable-p`, `set-default`. That is why `+` costs 119 per call (`=`, with its own wrapper, 31) and `mapcar` (3.4% of calls) passes about 60 instructions of dispatch before `invoke_native_mapcar`.

### 1.6 `keywordp`, `assoc`, `delq`

Per-call self cost of the bodies, measured this session (byte-compiled loop, argument `'foo` and `(1 2 3)` as in the probes, 100,000 against 300,000 iterations):

| subr | lifted arm | callees | body in all | GNU, whole subr |
|---|---|---|---|---|
| `vectorp` | 16 | | 16 | 8 |
| `keywordp` | 34 | `SymbolName::is_keyword` 60 | 94 | 14 |
| `assoc` | 17 | `direct_assoc_family` 51, `direct_assq_family` 104 | 172 | 117 |
| `delq` | 7 | `delete_from_list` 118 | 125 | 101 |

- **`keywordp` (+122)**: 40 are the general path. The other 80 are the body. `is_keyword` (`R/src/lisp/types.rs:714-722`) asks `is_private_obarray_symbol(self.as_str())`, which is `str::contains` with a `&str` pattern (`types.rs:2570-2572`): the general substring searcher over the symbol's text on every call, then the name string through its `RefCell` for the first byte. The arm (`predicates.rs:125-141`) also reads `symbols-with-pos-enabled` and builds the positioned-symbol `Option` before the cheap test (34 against 16 for `vectorp`).
- **`assoc` (+103)**: about 45 are the general path with three arguments. The walk itself is at parity (`direct_assq_family` 104; GNU's 117 covers `Fassoc` and `Fassq`). The rest is two layers in front of it: the arm (`lists.rs:729-733`: range check, `args.get(2)`, a three-word array) 17, and `direct_assoc_family` (`lists.rs:2133-2172`) 51 for what GNU does in about 13: it saves the registers of its own loop, decodes the key's whole `kind` for `eq_comparable_value` (`2122-2127`), builds a two-word array and calls on.
- **`delq` (+69)**: about 44 are the general path. `delete_from_list` (`collections.rs:207-244`) is 118 against `Fdelq`'s 101: `values_eq_in_env` per element, an `Option<Value>` for `prev`, the `Result` of `set_cdr`.

### 1.7 Frequency

`d4/bc.out` (byte-compiling `subr-x.el`): 74,621 calls of general or semi-general wrappers over 237 subrs. `cons` 30.9% (already under GNU), `nth` 13.7% (a general call when the index is not a constant: wrapper, `invoke_subr`, `direct_nth` at `lists.rs:1918-1926`), `=` 5.6%, `+` 5.6%, `purecopy` 3.7%, `mapcar` 3.4%, `internal-set-lisp-face-attribute` 3.1%, `>=` 2.6%, `<` 2.4%, `symbol-with-pos-p` 2.3%, `delq` 2.0%, `max` 1.5%, `vectorp` 1.5%, `keywordp` 1.4%, `recordp` 1.3%, `string-match` 1.0%, `apply` 0.9%, `bare-symbol` 0.8%, `eval`, `put`, `assoc`, `make-hash-table`, `point` 0.7%. At the costs above the excess is 2 to 2.5M of the run's 353M instructions.

## 2. Target design

### 2.1 Principle

As DEFUN does, a subr's `function` word is the address of an `extern "C"` function with the subr's own parameters whose body is the primitive. One body serves both ABIs: the dispatch arm and the C-ABI function call the same Rust function, so they cannot drift. Everything a wrapper can know statically (which subr, its arity, its entry) is a constant in the wrapper, and nothing is looked up at run time that GNU has in a static initializer.

### 2.2 Four shapes and the budget of each

| Shape | For | The entry is | Budget | Why not less |
|---|---|---|---|---|
| (a) word entry | a subr whose answer is a function of its argument words and the objects they name | the predicate: `extern "C" fn(word) -> word`, no active call, no sync, no `Result` | GNU's own count, 8 to 14 | nothing of Emaxx's is left; where Emaxx's predicate has an extra case (`recordp`'s reader form) it costs that case |
| (b) context entry | a subr that reads interpreter state and, on the taken path, neither signals, allocates nor runs Lisp | thread-local load 1, null test 2, interpreter pointer 1, the read; a second path (a signal, a rare case) passes on to the general entry | 4 + the read | the interpreter is not a global. The read itself is dearer than GNU's while the buffer is behind a `RefCell` (D13's work, not D4's) |
| (c) fixed entry | every other fixed-arity subr | in the wrapper: thread-local 3, handler comparison 5, interpreter and environment 2, argument array N + 2, direct call 1, `Result` test 3, frame and return 3 | about 20 + the lifted body (23 while the entry is read from the subr's word) | the three items of section 0. The body still pays its prologue, `need_args` and `Ok` unless link-time optimization inlines it into the wrapper, where all three fold and the cost becomes about 8 + the test itself |
| (d) MANY entry | MANY subrs | as (c) over the caller's own vector: no array, a count test against the minimum (2), a null test only when the minimum is 0 | about 22 + body | as (c) |

`bufferp` under each: (a) about 10, (c) 23 + 24 = 47 today's body, about 16 if inlined.

The handler comparison could leave (c) and (d) only by moving `sync_handlers` to the consumers of handler state (throw and signal search, handler push, collection, thread switch). That is a change to the interpreter's handler model with its own risks. I list it as an open question (4.2), not a stage.

### 2.3 Where the body lives

- **(a) and (b): generated code names a runtime function by path.** This is the existing mechanism (`tool:200-240`; `rt:3219-3778`). New entries are `direct_native_*` functions in `rt`, placed in the band between `fn slow_unary_subr` and `fn native_subr_address`. Each calls a `pub(crate)` function that the dispatch arm also calls. For a predicate the shared function is the arm's present expression moved into a function, not a new reading of GNU's macro: Emaxx's `recordp` also accepts `record_literal_items`, `atom` excludes vector-like conses, and so on.
- **An entry with a second path** (a signal, a rare case) needs its subr. Today's entries find it through a `static OnceLock<usize>` and a name comparison (`rt:3196-3217`). New ones should not add statics: the generator emits `native_subr_NNNN(a0) { super::runtime::direct_native_x(NNNN, a0) }` and the runtime function is `#[inline(always)]`, so the wrapper is the entry and the index is a constant.
- **(c) and (d): the wrapper calls one `#[inline(always)]` helper** with its index and its arguments as an array, `call_fixed_subr::<N>(INDEX, [a0, ..])`. With `INDEX` and `N` constant the bounds test, the address computation and the arity comparison fold. The body pointer comes first from the subr's existing `full_arity_entry` word (S6: no new state, the same conditions as `invoke_subr`'s first branch), later from a compile-time constant (S8).
- **Static entries (S8).** `facts().ordinary_direct()` is a pure function of the name and of constant tables, so it can be a `const fn subr_entry(name) -> Option<DirectPrimitive>`: the hand list of `dispatch.rs:87-169` as a table, the file-name-handler operations (`R/src/lisp/primitives/system.rs:2447`, whose constructor is already `const`) as a table, and the modules' `LIFTED_PRIMITIVES` in module order. The wrapper holds `const ENTRY` and calls it directly, as GNU's freloc call reaches `Fname`; `NativeSubr::new` can take the same constant, and the lazy `direct` and `full_arity_entry` words go. This is the DEFUN-faithful end state and removes state instead of adding it.
- **Rejected: a table filled at startup.** It is a registry GNU does not have (rule 5 of `R/docs/round-audit.md`; R4 of the round audit), and the lazy words already are one.
- **Rejected: the lifted macro emitting typed entries.** `macro_rules` cannot make a function name from a string literal, the arity is not in the arm, and any new function carrying an arm's body would need the lint allowances the present `lifted` functions carry (`R/src/lisp/mod.rs:232, 251, 271, 290, 310, 329`), which may not be added. The plan does not touch those macro arms at all.

### 2.4 What the generator must learn

1. Selection functions for the new shapes, all placed between `fn direct_native_target` and `fn read_min_arg_constants`, because `R/src/anti_cheat.rs:782-792` scans exactly that span for primitive names. The `cons` and comparison selections in `main` (`tool:147-171`) should move there too, before S10 removes `DirectSubr::of_name`, which is what keeps those names in the inventory today.
2. Two emission forms beside the present ones: the indexed inline entry (2.3) and the `call_fixed_subr` / `call_many_subr` wrappers. An assertion of the expected arity for each selected name, as `tool:148` and `tool:163-166` have.
3. **A re-emit mode**, `generate_native_subrs --reemit EXISTING OUTPUT`: read the names, arities and the three ABI constants from an existing generated file and emit with the current rules. There is no Darwin oracle here, and earlier rounds edited the Darwin table by hand (a8830051 changed 15 lines in each file). S6 changes about 1,300 wrappers. Re-emitting the Linux file must reproduce it byte for byte after `rustfmt`, which ties the mode to CI's full regeneration (`R/.github/workflows/frozen-run.yml:142-151`).
4. Output stays deterministic and `rustfmt`-stable, since CI compares bytes.

### 2.5 Shape (a) from GNU's source

Subrs of the pinned table whose C body reads only its arguments and the objects they name (bodies read in `G/`; a script listed the DEFUNs that call only `lisp.h` predicates, and I read the multi-line ones by hand):

- **Tag and header only**: `null`, `consp`, `atom`, `listp`, `nlistp`, `bare-symbol-p`, `symbol-with-pos-p`, `stringp`, `vectorp`, `recordp`, `char-table-p`, `vector-or-char-table-p`, `bool-vector-p`, `arrayp`, `sequencep`, `bufferp`, `markerp`, `user-ptrp`, `subrp`, `closurep`, `module-function-p`, `integerp`, `integer-or-marker-p`, `numberp`, `number-or-marker-p`, `floatp`, `threadp`, `mutexp`, `condition-variable-p`, `hash-table-p`, `overlayp`, `windowp`, `processp`, `obarrayp`, `window-configuration-p`, `characterp`, `char-or-string-p`, `identity`, `car-safe`, `cdr-safe`, `remove-pos-from-symbol`, `max-char`.
- **One more word of the object**: `multibyte-string-p`, `native-comp-function-p`, `byte-code-function-p`, `interpreted-function-p`, `natnump`, `category-table-p`, `syntax-table-p`, `case-table-p`, `buffer-live-p`, `window-live-p`, `framep`, `frame-live-p`.
- **Word-level with a signalling path**: `car`, `cdr`, `bare-symbol`, `symbol-with-pos-pos`.
- **Word-level but reading the C variable `symbols_with_pos_enabled`** (through SYMBOLP, EQ or CHECK_SYMBOL): `eq`, `symbolp`, `keywordp`, `function-equal`, `fboundp`, `symbol-function`, `symbol-plist`, `symbol-name`, `special-variable-p`. Only a vectorlike argument can make the flag matter, so the entry answers every other tag from the word and reads the flag for that one, as `direct_native_symbolp` does (`rt:3238-3249`).

In Emaxx today:

- **Already entries (16)**: `null`, `consp`, `atom`, `listp`, `nlistp`, `bare-symbol-p`, `stringp`, `identity`, `car-safe`, `cdr-safe`, `car`, `cdr`, `symbolp`, `eq`, `fboundp`, `symbol-function`.
- **Arm is a function of the value alone (33, S1 and S2)**: `symbol-with-pos-p`, `vectorp`, `recordp`, `bufferp`, `markerp`, `subrp`, `closurep`, `byte-code-function-p`, `interpreted-function-p`, `floatp`, `integerp`, `numberp`, `natnump`, `integer-or-marker-p`, `number-or-marker-p`, `char-or-string-p`, `arrayp`, `sequencep`, `char-table-p`, `vector-or-char-table-p`, `bool-vector-p`, `multibyte-string-p`, `native-comp-function-p`, `characterp`, `hash-table-p`, `overlayp`, `windowp`, `framep`, `buffer-live-p`, `syntax-table-p`, `category-table-p`, `case-table-p`, `max-char`. (A script checked that these arms name neither `interp` nor `env`; `integerp` and `numberp` delegate to `direct_*` functions that ignore both. Each is to be re-read when it is moved.)
- **Word-level in fact, the arm passes an unused interpreter or needs a second path (S3)**: `bare-symbol`, `symbol-with-pos-pos`, `remove-pos-from-symbol`, `keywordp`.
- **Not word-level in Emaxx yet**: `user-ptrp`, `module-function-p`, `threadp`, `mutexp`, `condition-variable-p`, `processp`, `obarrayp`, `window-configuration-p`, `window-live-p`, `frame-live-p` resolve a host record through the interpreter. They are shape (b) now and become (a) when those objects are pseudovectors (the D3 line of work).
- **Left on the general entry**: `symbol-plist`, `symbol-name`, `special-variable-p`, `function-equal` (rare; S6 serves them).

### 2.6 Shape (b) from GNU's source

No argument, cannot signal: `point`, `point-min`, `point-max`, `gap-position`, `gap-size`, `following-char`, `preceding-char`, `bolp`, `eolp`, `bobp`, `eobp`, `current-buffer`, `mark-marker`, `current-case-table`, `standard-case-table`, `category-table`, `current-local-map`, `current-global-map`, `selected-window`, `selected-frame`, `minibuffer-depth`, `recursion-depth`, `byteorder`. With an argument and a common path that neither signals nor runs Lisp: `purecopy` (`purify-flag` nil returns the argument, `G/alloc.c:5981-5994`), `char-after` and `char-before` of nil or a fixnum, the host-record predicates of 2.5.

First set for S4, by frequency and because Emaxx already has infallible readers for them: `purecopy`, `point`, `point-min`, `point-max`, `following-char`, `preceding-char`, `bolp`, `eolp`, `bobp`, `eobp`, `current-buffer`, `selected-window`, `selected-frame`.

## 3. Stages

Each stage is behaviour-neutral, is validated by the usual recipe (plain build, clippy, gate, integration, round audit against its parent, one reviewer), and is measured with `tools/perf/cg-table.py` on the probes of S0. Line estimates are hand-written lines; generated lines are counted apart. Every stage that changes the generator regenerates both tables (Darwin through `--reemit`) and extends the anti-cheat inventory where it adds a name.

### 3.1 Expected counts (per iteration, plain release; loop 51; all est. until measured)

| Probe | Now | After | Expected | GNU |
|---|---|---|---|---|
| `native-subr` (`bufferp` and `<`) | 126.1 | S1 | 73 | 73.0 |
| `vectorp` | 109 | S1 | 62 | 58 |
| `symbol-with-pos-p` | 109 | S1 | 61 | 58 |
| `recordp` | 104 | S1 | 64 | 58 |
| `bare-symbol` | 110 | S3 | 61 | 60 |
| `keywordp` | 186 | S3 | 68 | 64 |
| `nth`, variable index (new) | measure in S0 (about 140) | S3 | 72 | measure |
| `point` | 110 | S4 | 69 | 57 |
| `+` | 170 | S5 | 84 | 151 |
| `max` | 164 | S5 | 84 | 185 |
| `symbol-name` (new, a small general body) | measure (about 105) | S6, then S8 | 88, then 70 to 85 | measure (about 58) |
| `delq` | 220 | S6, then S9 | 203, then 185 | 151 |
| `assoc` | 270 | S6, then S9 | 253, then 171 | 167 |
| a general MANY subr (new, for example `logand` or `concat`) | measure | S7 | 27 fewer | measure |
| guards: `cons` 93, `=` 82, `>=` 83, `nth` constant index 58 | | every stage | unchanged | 405, 140, 81, 57 |

### S0. Probes, the agreement harness, the re-emit mode (no runtime change)

- **Files**: `R/tools/perf/probes/` (the fifteen `ns-*.el` of the scratchpad's `d4/probes` under committed names, and three new: `nth` with a variable index, `symbol-name`, one general MANY subr); `rt` tests; `tool`; a test beside `abi`'s (`abi:535-572`).
- **What moves**: nothing at run time.
  1. `assert_string_type_predicates` (`rt:7149-7197`) already compares `primitives::call` with the link-table target for five predicates on one value. Generalize it to `assert_entry_agrees(name, args)` (equal words on `Ok`, equal condition data on `Err`) and add `sample_objects`: one live value of every `Kind` (`types.rs:1797-1846`) and the boundary cases inside a kind: nil, t, fixnums (0, -1, both extremes, `#x3FFFFF`, `#x400000`), bignums of both signs, a float and NaN, unibyte, multibyte and empty strings, an interned symbol, a keyword, an uninterned symbol named `:k`, a private-obarray symbol, a positioned symbol and a positioned keyword, a cons, a dotted pair, empty and non-empty vectors, a record, a bool-vector, a plain char-table and a syntax, category and case table, a hash table, a live and a killed buffer, a marker in a buffer and one in none, an overlay, a live and a deleted window, a frame, a terminal, a builtin subr and a special form, a byte-code and an interpreted closure, a finalizer, a process, thread, mutex and condition variable, an obarray, a window configuration, and a reader form if one can be built.
  2. `word_level_entries_agree_with_their_primitives`: for every name of a list in the test, every sample (every pair for two-argument subrs), with `symbols-with-pos-enabled` nil and then t. It also asserts that each predicate answers t for some sample and nil for some sample, and that the test's list equals the names the generator selects (read from `tool`'s text, as the anti-cheat does). In S0 the list is the 16 existing word entries.
  3. `--reemit` (2.4), and a text test that the two generated tables give each shared name the same target and wrapper shape and that each fixed wrapper has as many parameters as its `Fixed(n)`.
- **Risks**: none at run time. The re-emit must be a fixed point on the Linux file.
- **Expected**: all counts unchanged; baselines of the three new probes recorded. About 350 lines.

### S1. Word entries I: `data.c` type predicates

- **Names (17)**: `symbol-with-pos-p`, `vectorp`, `recordp`, `bufferp`, `markerp`, `subrp`, `closurep`, `byte-code-function-p`, `interpreted-function-p`, `floatp`, `integerp`, `numberp`, `natnump`, `integer-or-marker-p`, `number-or-marker-p`, `char-or-string-p`, `arrayp`.
- **Files**: `R/src/lisp/primitives/dispatch/predicates.rs` (each arm's expression becomes a `pub(crate) fn name(value: &Value) -> bool`, the arm calls it); `rt` (one `direct_native_*` per name, three lines each or one local `macro_rules`); `tool` (17 lines in `direct_native_target`); both generated tables (17 table lines each, 17 wrappers gone); `R/src/anti_cheat.rs` (17 `NativeCFastPathContract` entries, owner `data.c:Fname`, contract test the S0 test); the S0 test's list.
- **Risks**:
  - *Calling the body without the general path's checks.* Sound only if the body uses neither interpreter nor environment, cannot fail and cannot allocate. The compiler enforces the first (the shared function takes only `&Value`), its `bool` return the second; the third is by reading. Then no handler sync is needed: nothing in the body can observe the handler state or collect, and the next general call syncs.
  - *A different predicate.* Avoided by moving the arm's expression, not rewriting it; the agreement test covers every kind.
  - *The argument word.* The header of a vectorlike argument is read, as the arm does through `kind()`; native code passes live words. `kind()`'s unknown-tag arm is `unreachable_unchecked` in release (`types.rs:1784-1790`) on both paths alike.
  - *GC*: the body makes no call, so there is no collection point and nothing to root.
  - *Threads*: no state is read.
- **Tests**: the S0 test over the 17 names; the existing `native_string_type_predicates_*` tests keep passing through the new targets.
- **Expected**: see 3.1. About 400 lines.

### S2. Word entries II: the rest of the pure predicates

- **Names (16)**: `sequencep`, `char-table-p`, `vector-or-char-table-p`, `bool-vector-p`, `multibyte-string-p`, `native-comp-function-p`, `characterp` (two parameters, the second ignored, as `Fcharacterp`), `hash-table-p`, `overlayp`, `windowp`, `framep`, `buffer-live-p`, `syntax-table-p`, `category-table-p`, `case-table-p`, `max-char`.
- **Files**: the arms' modules (`collections.rs`, `strings.rs`, `buffer_meta.rs`, `misc_keymaps.rs`, `overlays.rs`, `display.rs`, `frames.rs`, `buffer_edit.rs`, `predicates.rs`), then as S1. Owners are in `data.c`, `fns.c`, `buffer.c`, `window.c`, `frame.c`, `syntax.c`, `category.c`, `casetab.c`, `character.c`.
- **Risks**: as S1. `buffer-live-p`, `framep` and the three table predicates read one more word of the object; confirm for each that Emaxx reads it from the object and not from interpreter state. Any that does not is left for S4.
- **Expected**: none of the listed probes moves (only `framep`, 0.2%, is in the profile's top 45). The stage completes the class and may be deferred. About 350 lines.

### S3. Word entries with a second path: `bare-symbol`, `symbol-with-pos-pos`, `remove-pos-from-symbol`, `keywordp`, `nth`

- **What moves**:
  - `remove-pos-from-symbol`: pure, as S1.
  - `bare-symbol`, `symbol-with-pos-pos`: the word path for a bare or positioned symbol; anything else passes to `invoke_other_subr_slow(subr, &[word])`, whose arm signals. Emitted as indexed inline entries (2.3), so no static and no name search.
  - `keywordp`, in two commits. First the body: `is_keyword` tests the private-obarray marker with the byte scan `is_visible_symbol_name` already uses (`types.rs:2577-2584`) in place of the `&str` substring search, and the arm tests the bare symbol before it reads the flag. Then the entry: any tag but vectorlike is answered from the word; a vectorlike one takes the active call, reads `symbols_with_positions_enabled` and tests the positioned symbol's symbol.
  - `nth` (13.7% of calls): `fns.c:Fnth` is `Fcar (Fnthcdr (n, list))`. The entry takes a fixnum N up to `Fnthcdr`'s small-count bound, steps N conses, and returns the car of a cons or nil for nil; a non-fixnum or larger N, a non-list tail and a non-list result pass to the general entry, which signals with GNU's datum.
- **Files**: `types.rs`, `predicates.rs`, `lists.rs`, `rt`, `tool` (a second selection function for indexed entries, inside the scanned span), tables, `anti_cheat.rs` (5 entries), tests.
- **Risks**:
  - *`symbols-with-pos-enabled`*: `bare-symbol`, `symbol-with-pos-pos` and `remove-pos-from-symbol` ignore it by GNU's definition; `keywordp` must not. The S0 test runs under both settings with a positioned keyword in the sample.
  - *A signal inside a word-level body*: there is none. The second path is the general entry, which syncs the handlers and converts the error. The word path must be exactly the non-signalling cases.
  - *`nth`'s error data*: `CHECK_LIST_END (tail, list)` reports the list and `Fcar` reports the tail. The entry constructs neither, so they cannot diverge.
  - *`is_keyword` has ten other callers' worth of semantics behind it*: the scan must find exactly what the substring search found (one marker character).
- **Tests**: the S0 test for the four symbol subrs; for `nth` a table of N in {-1, 0, 1, 2, 127, 128, a bignum, a float, nil} against nil, a proper list, a dotted list and a non-list; an `is_keyword` test over interned, uninterned, private-obarray and positioned names.
- **Expected**: see 3.1. About 450 lines.

### S4. Context entries

- **Names (13)**: `purecopy`, `point`, `point-min`, `point-max`, `following-char`, `preceding-char`, `bolp`, `eolp`, `bobp`, `eobp`, `current-buffer`, `selected-window`, `selected-frame`.
- **What moves**: each reader becomes a `pub(crate) fn(&Interpreter) -> Value` that the present arm or `direct_*` function wraps in `Ok` (`buffer_edit.rs:3838-3862, 3892-3941`, `display.rs:8432-8440`, `buffer_meta.rs:231`, `display.rs:7539`). The entry is `with_active(|active| reader(&*active.interpreter).word())`, as `direct_native_functionp` is (`rt:3262-3272`). `purecopy` is an indexed entry: `purify-flag` nil returns the word, anything else passes to the general entry (`R/src/lisp/primitives/purecopy.rs:274-288`).
- **Risks**:
  - *No handler sync*: right only if the reader cannot signal, allocate or run Lisp. A fixnum result does not allocate, but `Value::Integer` makes a bignum past the fixnum range: use a reader whose result is a fixnum by construction or keep the range test and pass the rare case on.
  - *Borrows*: the readers take `interp.buffer.borrow()`, as today's bodies do under the same active call. Take a shared reference to the interpreter, not `&mut`.
  - *Threads*: the active call is read on each call and nothing is kept.
- **Tests**: `context_entries_agree_with_their_primitives`: each entry against `primitives::call` at point-min, mid-buffer and point-max, in a narrowed, an empty and a multibyte buffer, after `set-buffer`, and with a stale handler (a native handler popped but not yet synced) to show the answer does not depend on the sync.
- **Expected**: `point` 69. About 350 lines.

### S5. The thirteen kinds still on general wrappers get entries of their own

- **What moves**: `+` and `-` (and `min`, `max`) through `invoke_fixnum_arithmetic(index, op, nargs, args)`, the twin of `invoke_numeric_comparison`: two fixnums whose result is a fixnum at once, else `invoke_subr_many`. `mapcar`, `maphash`, `apply`, `member`, `boundp`, `default-boundp`, `default-value`, `local-variable-p`, `set-default` as `direct_native_*` calling the functions `invoke_word_level_subr` and `invoke_variable_subr` call today (`invoke_native_mapcar` `rt:4314`, `native_memq` `rt:5142`, `native_variable_subr` `rt:2900`), in the same order, with the same sync. The generator's selections for these, for `cons` and for the comparisons move into the scanned span.
- **Risks**:
  - *Order relative to the sync*: today `+` on two fixnums syncs first (`entered_subr`) and the new entry would not. Nothing can observe the difference (no allocation, signal or Lisp between), and the comparisons and the plain-variable path already work this way (`rt:2835-2841`). A failed sync (an internal error) would be reported at the next general call instead; state this in the round's record.
  - *Each entry must keep its kind's present guards* (for example `member` only for a fixnum or bare-symbol element, `local-variable-p` only with a nil or absent buffer).
- **Tests**: the existing contract tests named in `anti_cheat.rs:393-666` already cover these subrs through the link table; add overflow to a bignum, a float operand, one and three arguments for the arithmetic entry.
- **Expected**: `+` and `max` 84; `mapcar`, `member`, `boundp` about 45 fewer per call. About 400 lines.

### S6. The fixed-arity entry in the wrapper

- **What moves**: `rt` gains `#[inline(always)] pub(crate) fn call_fixed_subr<const N: usize>(index: usize, arguments: [NativeWord; N]) -> NativeWord`: the subr at a constant index, its `full_arity_entry` word (a new accessor without the arity comparison, with a `debug_assert` that N is the subr's maximum), then exactly `invoke_direct_subr`'s body (`rt:2771-2793`); a zero word goes to `invoke_subr(index, &arguments)` and stale handlers to `invoke_other_subr_slow`, both out of line. The generator emits `super::runtime::call_fixed_subr(INDEX, [arg_0, ..])` for every general fixed wrapper.
- **Files**: `rt` (about 50), `abi` (about 12), `tool` (about 15), tests (about 100); generated: about 1,330 wrappers in each table.
- **Risks**:
  - *Neutrality*: the fast conditions are a subset of `invoke_subr`'s first branch, and every other case calls `invoke_subr` as today. The dropped tests are true by construction (index in range, N equal to the maximum), and the S0 text test checks the second on both tables.
  - *GC of words held only in registers*: unchanged. The array is in the wrapper's frame, inside the range the collector scans, and collections under an active call enter through the register-spilling trampoline (`rt:640-655`, `1027`, `5672`).
  - *Subrs with no Rust entry* (special shapes, file-name-handler operations) pay three instructions more than today before the same path. S8 removes that.
  - *The error path*: the helper returns `remember_active_helper_error(error)` and holds nothing droppable across it.
  - *Code size*: about 70 bytes more per wrapper, under 100 KB.
- **Tests**: `fixed_entries_answer_as_invoke_subr`: about thirty subrs across arities 0 to 8 through the link table against `primitives::call`, with a wrong-type error, a throw caught by a native catch, a call made after an inline handler pop, the first call of a subr (empty word) and a collection inside the body.
- **Expected**: 17 fewer on every general fixed call (`delq` 203, `assoc` 253, `symbol-name` about 88).

### S7. The MANY entry in the wrapper

- **What moves**: `call_many_subr(INDEX, MIN, nargs, args)`, inline: a count of at least MIN (which also rejects a negative one), a non-null vector when MIN is 0 and the count is not, the subr's resolved `direct` word, then as S6 with the caller's vector as the slice; every other case goes to `invoke_subr_many`.
- **Risks**: `invoke_subr_many`'s treatment of a negative count for `list` (`rt:5227-5235`) stays on the out-of-line path; `list` has its own entry. The vector is the native caller's, live and scanned.
- **Tests**: counts at the minimum, above it, zero with a null vector, and negative, through the link table against `primitives::call`.
- **Expected**: about 27 fewer on general MANY calls. About 150 lines; 58 wrappers in each table.

### S8. Static entries (gated by a prototype)

- **Gate**: build S6 with five hand-chosen wrappers given a constant entry and measure. Go on only if the probes show the direct call and inlining worth it (I expect 3 fewer where the body stays out of line and 15 to 25 fewer where it inlines).
- **What moves**: `const fn subr_entry(name)` in `dispatch.rs` (2.3); `direct_primitive` and `file_name_handler_operation` read tables; the wrapper holds `const ENTRY: Option<DirectPrimitive> = subr_entry("name")` and passes it to the helper, where a `None` folds to the general call.
- **Risks**:
  - *A different answer from the run-time facts*: the facts pick the first module whose `handles` matches, including guarded arms; the constant picks the first table that has the name. A test over all 1,455 subrs asserts the two agree, compared with `std::ptr::fn_addr_eq`.
  - *Inlining is the optimizer's choice*: the expected counts are not guaranteed. Measure plain and PGO.
  - *Compile time*: about 1,400 constant evaluations over about 1,500 table entries each. Measure; compare lengths before bytes.
  - *Arguments in registers once a body is inlined*: as S6's note; callee-saved registers are spilled before a scan and no caller-saved register holds a value across a call.
- **Expected**: `symbol-name` 70 to 85. About 300 lines.

### S9. `delq` and `assoc`

- `assoc`: an indexed entry. A nil TESTFN and a fixnum or bare-symbol key is `Fassq`: sync, then `native_assq` (`rt:4913`), as `direct_native_assq` does. Everything else takes the general entry. Expected 171.
- `delq`: trim `delete_from_list` (one flag read for the walk when the element is not vectorlike, `prev` as a word). Expected about 185. A word-level `Fdelq` would reach about 160 but needs a second implementation of `Fsetcdr`'s checks; I would not do it unless the profile asks.
- **Tests**: the S0 harness over keys of every kind and alists with non-cons elements, dotted and circular tails; `delq` on shared structure with identity of the retained cells checked.
- About 200 lines.

### S10. Retire the cascade and the lazy words (cleanup, no count change)

After S5 no wrapper reaches `invoke_kind_subr`. Slow paths call `invoke_other_subr_slow` with their subr; `DirectSubr`, `invoke_kind_subr`, `invoke_word_level_subr` and the `kind` byte go; with S8, `direct` and `full_arity_entry` go too. Mind the anchors and the assertion balance (4.1). Mostly deletions.

## 4. Traps and open questions

### 4.1 Audit and anti-cheat tooling the change touches

1. **The exact fast-path inventory** (`R/src/anti_cheat.rs:682-1036`, run in the gate and at the start of every compat-harness run). It collects every string literal that names an available GNU C primitive from three spans of `rt` and one of `tool`, and requires the set to equal `EXACT_NATIVE_C_FAST_PATHS` (`391-667`). So:
   - every name added to the generator's selection needs a contract entry: an `owner` of the form `file.c:Fname` that exists in `../emacs/src/file.c`, and a `contract_test` whose `fn` is in `rt` itself (the check greps `rt`'s text, so the tests cannot move to a submodule without changing the check);
   - the spans are found by text: `fn invoke_context_free_subr`, `pub(crate) fn invoke_subr`, `fn slow_unary_subr`, `fn native_subr_address`, `enum DirectFuncallTarget` in `rt`, and `fn direct_native_target`, `fn read_min_arg_constants` in `tool`. Do not rename them, do not add a function whose name begins `pub(crate) fn invoke_subr` above line 2674, and keep new helpers that contain no name literals in the band between `fn slow_unary_subr` and `fn native_subr_address`;
   - S10 removes `of_name`, the only place some names appear (`cons`, the comparisons, the thirteen of 1.5). They must already be in the generator's scanned span (S5) or the inventory and the scan disagree.
2. **The native-dispatch scan** (`anti_cheat.rs:360-381`) matches `call(<one argument>, "<name>"` in runtime files and requires the name to be a GNU C primitive. Helper names such as `call_fixed_subr` do not match; do not add a helper called plain `call` that takes a name.
3. **CI compares bytes**: `frozen-run.yml:142-151` regenerates the Linux table from the oracle build, formats it and `cmp`s it with the committed file. The committed table is the generator's output, never a hand edit. Nothing regenerates the Darwin table in CI; hence `--reemit` and the S0 text test. Adding a re-emit check to the workflow is an R6 item.
4. **Round audit, hard findings** (`R/tools/round_audit.py`):
   - H5: any added line with `#[allow(` or `#[expect(`, in any `.rs` under `src`, `tools` or `tests`. A moved or re-indented line counts as added. So leave the six `#[allow(...)]` lines of `dispatch_table!` and the one at `rt:1326` where they are, and write the new code to pass clippy as it is: no `F`-prefixed function names (`non_snake_case`), keep `NativeWord` in `extern "C"` signatures, pass arguments to Rust-ABI helpers as an array (`too_many_arguments` ignores `extern "C"` functions but not the helper), compare function pointers with `std::ptr::fn_addr_eq`.
   - H6: assertions and `#[test]` functions removed may not exceed those added, `debug_assert` included. S10 deletes `direct_subr_kinds_follow_the_abi_table_names` and others; pair it with the tests of the stage or do S10 together with S8.
   - H2 and H3: `rt` is runtime code for the audit, its test module included. No ERT test name and no `*-tests.el` file name in added lines, comments included.
5. **Round audit, review findings** to expect and explain in the round's record: R6 for every change to `anti_cheat.rs` or a workflow; R4 for any new `static`, `OnceLock` or thread-local (the plan adds none; the indexed entries exist to avoid them); R3 for the words "fallback", "stub", "special case", "workaround", "hack" in added runtime lines, comments included (the existing comments say "takes the subr's own path"); R2 for `let _ =` and `.ok();`; R5 for the word "oracle".
6. **Manifests**: the GNU primitive, arity and DEFSYM manifests are untouched. The subr table's order and arities do not change in any stage; only targets and wrapper bodies do.

### 4.2 Open questions

1. **Handler sync at the consumers.** Would save 5 on every general call. It needs an inventory of every reader of the interpreter's catch and condition-case registrations and of the handler roots. Worth a design of its own only if generic calls still matter after S8.
2. **`Result` in bodies that cannot fail.** A typed infallible entry would save the test and the `Ok`, but the arms cannot say so without a macro change that H5 blocks. Shapes (a) and (b) are the hand-picked answer; S8's inlining the mechanical one.
3. **How far S2 and S4 should go.** The lists of 2.5 and 2.6 are complete for GNU; the profile justifies only a handful. I would do S1, S3, S4's first set, S5 and S6, measure, and decide S2 and the rest of S4 then.
4. **Host-record predicates** (`threadp`, `processp`, `mutexp`, `obarrayp`, ...): word-level in GNU, interpreter lookups here. They follow the representation work, not D4.
5. **`point` stays at about 69 against 57** until the current buffer's fields are read as GNU reads them (D13, A3.6).
6. **Trampolines.** GNU replaces a freloc entry when a primitive is redefined (`G/comp.c:4591`). A direct entry bypasses the function cell exactly as GNU's direct call does; confirm that Emaxx's trampoline installation writes the same link-table slot the new entries occupy (it does for the 36 existing ones, by construction of `runtime_link_table`, `rt:5749-5771`).
7. **Darwin.** No stage is measured there. Thread-local access on macOS goes through a resolver call, so shapes (b) to (d) cost more than on Linux; (a) does not.
8. **Counts against time.** The probes count instructions. S6 trades one shared indirect call site for one per wrapper, which should predict better; check time on a quiet host for `nth` and `+`, the two that dominate.
9. **What I did not verify.** The estimates in 3.1 (no build was made); that each reader of S4 is free of allocation in every state; that the arms of S2 read the object and not the interpreter for the "one more word" predicates; the `nth` baseline; GNU's counts for the new probes.

## Critical files for implementation

- `/home/user/emaxx-draft/src/lisp/native_comp/runtime.rs`
- `/home/user/emaxx-draft/tools/generate_native_subrs.rs`
- `/home/user/emaxx-draft/src/lisp/native_comp/abi.rs`
- `/home/user/emaxx-draft/src/anti_cheat.rs`
- `/home/user/emaxx-draft/src/lisp/primitives/dispatch/predicates.rs`

## 5. After S10: the per-call excesses left

Written on 23 December 2026 in round 460, after stages S0 to S10
(rounds 374, 377, 454 to 459), from measurement rather than reading.
Every native probe of `tools/perf/probes` was run under callgrind on
GNU's binary (`ulimit -v 3000000`, `timeout 60`) and on round 459's
release (1049dc3b), in the minimal environment (`env -i HOME=/root
PATH=/usr/bin:/bin LANG=C.UTF-8`), at 100,000 and 300,000 iterations, a
unit being the difference over 200,000; the callgrind files were kept
with `--dump-instr=yes` and split by function and by instruction, GNU's
instructions mapped to `file:line` through its debug information. Paths
in this section are the repository's own; `rt` is
`src/lisp/native_comp/runtime.rs` and `G/` GNU's `src/`, line numbers of
fcdb5636 and of emacs-mirror 636f166c. Counts are instructions; "a call"
excludes the loop (Emaxx 51.1: the `<` driver 27 and the loop 24; GNU
50.0: `Flss` 26 and the loop 24). Expected counts marked "est." are
estimates by reading, to be replaced by each stage's measurement.

### 5.1 Every native probe

Excess a call = (Emaxx - 51.1) - (GNU - 50.0).

| Probe | Emaxx | GNU | Excess | Where the excess is (5.2) |
|---|---|---|---|---|
| `maphash` (10 entries) | 3494.2 | 3188.0 | +305.1 | Ffuncall's dispatch in front of the byte-code arm, about 37 an entry; the pending-error test 6 an entry; the byte-code arm 15 under GNU's |
| `window` (3 accessors) | 243.2 | 144.0 | +98.1 | `window-buffer` +49 (entry 14, arguments and frame about 14, the buffer id's path 27), `window-frame` +47 (entry 14, arguments about 7, the frame decoded and encoded again about 23), `window-top-child` +2 |
| `apply` | 628.2 | 545.0 | +82.1 | the apply entry +96 (Ffuncall's dispatch inline 42, the argument buffer 42 against SAFE_ALLOCA's 26, `apply_padded_count` 48 against 22), list length +18; the byte-code arm 23 under GNU's |
| `quo` (`/`) | 232.1 | 158.0 | +73.0 | MANY entry 22; `normalize_integer_value` 20 (GNU's make_int is inline); `check_number_coerce_marker` +14; `arith_driver` +13; the arm +4 |
| `funcall` | 384.1 | 316.0 | +67.0 | `direct_native_funcall`, 70, a layer GNU has not; the byte-code arm 3 under GNU's |
| `funcall-subr` | 250.1 | 209.0 | +40.0 | `symbol-plist` through its general entry +25; the subr arm +15 |
| `delq` | 185.2 | 151.0 | +33.1 | entry 15; the walk +18 (a cell 16 against 12, the quit check) |
| `keywordp` | 93.1 | 64.0 | +28.0 | the body: `kind`'s nil/t/unbound arms and tag set 11, `is_keyword` out of line 4, the name's kind 4, the string's size tests 7 |
| `symbol-name` | 86.2 | 58.0 | +27.1 | entry 14; the body +13 (frame, slice, nil/t/unbound arms) |
| `purecopy` | 85.1 | 57.0 | +27.0 | the context read of `purify-flag`: the active call taken for the slow path 4, the key slot 5, the cell test and Option 10, frame |
| `assoc` | 193.1 | 167.0 | +25.0 | entry 16; Fassoc +7; Fassq +2 |
| `plist` (`symbol-plist`) | 84.1 | 58.0 | +25.0 | entry 14; the body +11 (a frame for its cold path, nil/t/unbound arms) |
| `local-variable-p` | 92.2 | 78.0 | +13.1 | the variable entry (below) and the optional buffer |
| `point` | 70.1 | 57.0 | +12.0 | the context floor 3, the buffer state's RefCell borrow test 3, the fixnum range test 4, frame 2 |
| `vectorp` | 71.1 | 58.0 | +12.0 | `is_vector_value` out of line and its tag set test |
| `boundp` | 84.1 | 73.0 | +10.0 | the variable entry: spills and frame 5, ACTIVE_CALL before the plain path 3, the lispsym cells excluded 3, the Option 3 |
| `default-value` | 85.2 | 76.0 | +8.1 | as `boundp` |
| `member` | 167.1 | 160.0 | +6.0 | entry 14 against Fmember's 22; `native_memq` 99 against Fmemq 85 |
| `default-boundp` | 84.1 | 77.0 | +6.0 | as `boundp` |
| `current-buffer` | 60.2 | 56.0 | +3.1 | the context floor (5.3) |
| `bare-symbol` | 64.1 | 60.0 | +3.0 | the unbound marker excluded |
| `char-table-p` | 61.2 | 58.0 | +2.1 | general entry, body inlined: ACTIVE_CALL's load and test |
| `logand` | 150.1 | 147.0 | +2.0 | MANY entry, body cheaper |
| `subr` (`bufferp` and `<`) | 76.1 | 73.0 | +2.0 | |
| `geq` | 83.2 | 81.0 | +1.1 | the comparison driver 27 against Fgeq 26: its count and vector test 4 more than Fgeq's own check, the fixnum tags and the answer 1 more each, against GNU's `endbr64` and three register saves and restores against one (5 fewer; 5.6) |
| `base`, `nth`, `recordp`, `symbol-with-pos-p` | 51.1, 58.1, 59.1, 59.1 | 50.0, 57.0, 58.0, 58.0 | 0.0 | |
| `funcall-native` | 205.2 | 207.0 | -2.9 | |
| `nth-var`, `eqlsign`, `plus`, `minus`, `set-default`, `min`, `max` | 82.1, 82.1, 86.2, 86.1, 84.1, 83.2, 83.2 | 101.0, 140.0, 151.0, 152.0, 150.0, 182.0, 185.0 | -20 to -103 | |
| `concat`, `cons`, `mapcar` (8 elements) | 924.6, 88.0, 5100.4 | 1080.3, 401.1, 5777.7 | -157, -314, -678 | |

The collector costs 0.06 a unit in every probe (`collect_active`) and
is in no excess. `char-table-p`'s probe is round 457's, committed by
round 460.

### 5.2 Where the excess is, piece by piece

**The general entry** (`call_fixed_subr`, `rt:3029`; `invoke_direct_subr`,
`rt:3002`). For one argument 14: `push`; the argument stored for the
slice; ACTIVE_CALL's `fs:` load, `test`, `je` to the abort; the
interpreter pointer; the slice's pointer and length; `call`; the
`Result`'s tag `test` and `jne`; the value moved; `pop`; `ret`. One more
a word (`delq` 15, `assoc` 16). The MANY entry (`call_many_subr`,
`rt:3059`) 22: the count against the minimum and the vector's null test
7, the rest as the fixed one. GNU's is 0: native code calls the C
function through its freloc slot. These are the cost of calling the
body out of line: where the body inlines into the entry
(`window-top-child`, `native_subr_0306`, 27 against 25: `push`,
ACTIVE_CALL's three, the body's tests, `xor`, `pop`, `ret`;
`char-table-p` +2.1) the slice, the call, the `Result` test and the
frame fold and only ACTIVE_CALL's load and test are left.

**Ffuncall's path.** GNU (`G/eval.c`): Ffuncall 3067-3101, 61 (prologue
8, maybe_quit 5, the depth 7, record_in_backtrace 21, maybe_gc 2,
debug_on_next_call 2, the exit 10, epilogue 6); funcall_general
3031-3065, 47 (the symbol's function once 13, SUBRP 9, CLOSUREP 3,
prologue and epilogue 18); funcall_subr 3136-3192, 39; funcall_lambda
3232-, 40; exec_byte_code 112 for the probes' one-argument callee. Emaxx:

- `native-funcall`: `direct_native_funcall` (`rt:3995`) 70, then
  `invoke_plain_bytecode_funcall` (`rt:4566`) 150 and `run_verified`
  107. The byte-code arm, 257, costs GNU's whole Ffuncall,
  funcall_general, funcall_lambda and exec_byte_code (260); it contains
  pieces GNU has not (the per-thread verified-program lookup,
  `cached_entry_program` in `src/lisp/bytecode/verify.rs:332`, 16; the
  check that the activation left the backtrace as found, 7), paid for by
  `run_verified`'s cheaper loop. The excess is the layer in front:
  `direct_native_funcall`'s frame 16, the count and vector test 7,
  ACTIVE_CALL 3, the function's symbol test and cell 8, the native arm's
  and the subr arm's header tests 15 (both tried before the byte-code
  arm), the call 5 and the `Option<Result>` handed back and tested 7;
  the byte-code arm then reads the cell and tests the header again (24).
  GNU dispatches once, after one read of the cell (funcall_general).
- `native-funcall-subr`: `direct_native_funcall` with the subr arm
  inlined 151 and `call_word_target` 11, against Ffuncall,
  funcall_general and funcall_subr 147: +15. The subr's function word is
  its generated entry, so `symbol-plist`'s general entry and body (31
  against Fsymbol_plist's 6) are paid here too: +25.
- `native-maphash`, an entry: the maphash entry (`native_subr_1226`,
  with `native_funcall_in_subr` inlined, `rt:4861`, `rt:5192`) 81.0
  against Fmaphash's 35.5 (`G/fns.c:5967-5983`: DOHASH_SAFE's walk 24.6,
  call2 8.1). The slot walk about 22; the call about 37 against call2's
  8 (the cell, the native and subr arms' tests, the `Option<Result>`);
  `native_call_has_pending_error` after each call 6 (`rt:5373`: the
  error is a value until the entry, where GNU's longjmp leaves from
  inside call2). The byte-code arm 263 against 278. Net +30.5.
- `native-apply`: the apply entry (`direct_native_apply`, `rt:4034`, with
  `invoke_native_apply`, `rt:4775`) 217, `native_proper_list_length`
  (`rt:5383`) 77 and memcpy 11, against Fapply (`G/eval.c:2700-2770`)
  121, list_length (`G/fns.c:118`) 59, memcpy 18 and 2: +105. The
  entry's 217 by instruction: frame 16; the count and vector test 6 and
  two moves; ACTIVE_CALL 3; the list length's call and its result 10
  (GNU 2713, 8); the counts 16 (2715-2725, about 12);
  `apply_padded_count` 48, the function read through
  `lookup_function_symbol` with the environment and tested as a subr and
  as a native function (GNU's 2728-2737, 22: the symbol's function once,
  SUBRP and the arity); the argument buffer 42 (`NativeWords::take` and
  `release`, `rt:4941`: eight words zeroed 5, the count against eight 3,
  `note_call_push` 7 and the root range pushed onto its vector 11
  (`rt:2084`, 2208), the `NativeWords` built 5, the release 11), against
  SAFE_ALLOCA_LISP's 20 and SAFE_FREE's 6 (2751, 2767), GNU's buffer
  being an alloca that mark_memory's scan of the stack finds; the store's
  range assertion 3 and memcpy's call 4 (2755, 6); the spread 16 (2759-2762,
  16); Ffuncall's dispatch inline 35, the call 5 and the `Option` 7
  (GNU's call of Ffuncall 4, its dispatch in funcall_general); 4 more.
  The list length's overflow test and `quit_check_clear` a step: +18.
  The byte-code arm 264 against 287.

**The window accessors** (`G/window.c`: decode_live_window 236,
decode_valid_window 259, Fwindow_frame 339, Fwindow_buffer 642,
Fwindow_top_child 685; the arms at `src/lisp/primitives/dispatch/display.rs`
7659, 7888, 7915; the entries `native_subr_0306`, 0309 and 0317).
`window-top-child` inlines: 27 against 25 (Fwindow_top_child, 14 of them
decode_valid_window's, window.c 263-266, inlined). `window-frame` 63 against 16 (Fwindow_frame, 13
of them decode_valid_window's): the general entry 14, its body (`lifted` at
0x8d5fa0) 49: the slice and the optional argument about 7, the window's
tests as decode_valid_window's, then `WindowRef::frame`
(`src/lisp/primitives/window.rs:302-312`) decodes w->frame's kind into a
FrameRef (tag set, header, PVEC_FRAME) and `Value::Frame` encodes it
again, about 23 (0x8d6025-0x8d6070), where GNU returns the field.
`window-buffer` 72 against 23 (Fwindow_buffer, 11 of them
decode_any_window's, 250-253): the entry 14, its body (`lifted` at 0x8d46e0) 43 and
`live_buffer_id` (`window.rs:967`) 15: the arguments and the frame about
14, the window's tests, and the id's path 27. The selected window of a
batch session holds its buffer's id, a fixnum (`make_leaf_window`,
`window.rs:1098`, "until wset_buffer first stores a buffer"), so
`live_buffer_id` takes its fixnum arm and `has_buffer_id`, and the arm
maps the id back to the object (`buffer_value`); a window holding a
buffer object is also tested for liveness and sent through its id. GNU:
`WINDOW_LEAF_P (w) ? w->contents : Qnil`, a BUFFERP test of the field.
GNU's make_window (`G/window.c:4413-4455`) stores no buffer;
make_frame (`G/frame.c:1072`) calls set_window_buffer, whose wset_buffer
(4129; defined at 296-303) stores the buffer object in w->contents.

**The bodies.** `quo`: the arm 30 against Fquo (`G/data.c:3315`) 26;
`arith_driver` 68 against 55 (3215); `check_number_coerce_marker` 18 a
call against 11 (2682); `normalize_integer_value` 20, out of line with
four registers saved, against make_int inline in arith_driver.
`delq` (`G/fns.c:2075`): 116 against 98, a cell 16 against 12 (lisp_eq
tests the vectorlike tag twice where EQ reads symbols_with_pos_enabled)
and the quit check 6 against 5 (round 458). `assoc` (2000): Fassoc 36
against 29, Fassq 86 against 84. `member` (1899, 1914): `native_memq`
(`rt:5845`) 99 against Fmemq 85. `keywordp` (`G/data.c:380`):
`direct_native_keywordp` 24 and `is_keyword` (`src/lisp/types.rs:511`) 16
against 12. `symbol-name` (818): `direct_symbol_name`
(`src/lisp/primitives/dispatch/misc_keymaps.rs:1605`) 19 against 6, its
`kind` match giving nil, t and the unbound marker arms of their own
although all three are lispsym cells with a name. `symbol-plist` (810):
`checked_symbol_identity` (`src/lisp/primitives/interactive.rs:1096`) 17
against 6. `vectorp` (393): `direct_native_vectorp` (`rt:3454`) 8 calling
`is_vector_value` (`interactive.rs:955`) 10, against 6. `bare-symbol`
(832): 11 against 8, the test that excludes the unbound marker, which
GNU's SYMBOLP admits.

**The context reads.** `current-buffer` (`G/buffer.c:2282`): 8 against
5, the floor (5.3). `point` (`G/editfns.c:188`): 18 against 6, the floor
3, the buffer state's `RefCell` borrow test 3, the fixnum range test 4
where XSETFASTINT has none (PT is a fixnum by construction), frame 2.
`purecopy` (`G/alloc.c:5981`): 32 against 5. `direct_native_purecopy`
(`rt:3677`) takes the active call (4) though only a redirected variable
needs the interpreter; `purify_flag`
(`src/lisp/primitives/purecopy.rs:270`) finds the symbol through
ACTIVE_KEYS's key slot (5: the symbol is no static, LISPSYM holding 3
cells), then the cell's plain test and the `Option` (10); GNU compares
one global, Vpurify_flag. The variable entries (`native_variable_entry`,
`rt:3138`): `boundp` 31 against Fboundp (`G/data.c:714`) 21,
`default-boundp` 31 against 25 (1973), `default-value` 32 against 24
(1986), `local-variable-p` 38 against 25 (2383): the arguments spilled
and a three-register frame 7 against 2, the symbol test that excludes
the lispsym cells (`< 0x80`) 3, ACTIVE_CALL read before the plain path,
which does not use it, 3, the `Option` of `plain_variable_value`
materialized and tested 3; the cell's state tests 8 against GNU's
redirect switch and Qunbound compare 8.

**State learned at run time.** NativeSubr's `facts` (`src/lisp/native_comp/abi.rs:225`,
round 459), and 16 `OnceLock<usize>` subr indexes in `rt` (`rt:3288-3300`,
three local `FUNCALL_SUBR_INDEX`, `rt:4891`, 5207, 5702), each a name
search of the table at its first use (`subr_index`, `rt:3279`). GNU's
subr is static data, and C code names the static (Sfuncall, Scar).

**What GNU does not do at all**: the general entry's ACTIVE_CALL read,
slice and `Result` test (every probe on a general entry);
`direct_native_funcall`'s second dispatch and the byte-code arm's second
decode (`funcall`, `apply`, `maphash`); the pending-error test after each
call made inside a subr (`maphash`, `mapcar`); the argument buffer's
zeroing and root registration (`apply`, `mapcar`); `apply_padded_count`'s
second test of the function, as a native one; the verified-program
lookup on every byte-code call; the window's buffer id and its lookups;
`window-frame`'s decode and encode of a field it could return; `point`'s
fixnum range test; the `RefCell` borrow test of a buffer read; the key
slot through which C code finds a DEFSYM; the nil, t and unbound arms
of `kind` in `symbol-name`, `symbol-plist`, `keywordp` and the variable
entries; the name searches behind `facts` and the 16 indexes.

### 5.3 Floors: what GNU's form cannot remove in this codebase

- **A context entry: 3.** `current-buffer` shows it: ACTIVE_CALL's load
  (1, as GNU's load of current_thread), its null test and branch (2),
  and one more load, the record's interpreter pointer (1), against
  GNU's `endbr64` (1). The interpreter is a parameter of every body, not
  a global (1.3 item 1), and the null test turns a call with no active
  call into an abort instead of undefined behaviour; native code is
  entered only under an active call, but nothing in the type system says
  so.
- **A word entry: 0 to 3.** Emaxx's tag scheme gives the predicates
  GNU's count or one to three more (`bare-symbol`'s unbound marker 3,
  `subr` 2).
- **The general entry is not a floor.** Its 13 + N (22 MANY) are the
  cost of calling a `DirectPrimitive` body (`fn(&mut Interpreter,
  &[Value], &mut Env) -> Result<Value, LispError>`) out of line: the
  argument slice (N + 2), the call (2), the `Result` test and move (3)
  and the frame that aligns the call (2), besides ACTIVE_CALL's load and
  test (3) and the interpreter pointer (1). When the body is in line in
  its entry (`window-top-child`, `char-table-p`) the slice, the call, the
  `Result` test and the frame fold and what is left is ACTIVE_CALL's
  load, test and branch (3), the interpreter pointer (1) when the body
  uses it, and, for a MANY subr, the count and vector test (6). That is
  the floor of a subr on its general entry; S15 and S17 put the bodies
  of `quo`, `logand`, `delq` and `assoc` in line to reach it.
- **Ffuncall from native code: 9.** The MANY count and vector test as
  measured (`test`, `setg`, `test`, `setne`, `test`, `je`: 6) and
  ACTIVE_CALL (3); every other instruction of today's layer is a second
  dispatch GNU does not make. The byte-code arm adds the
  verified-program lookup (15), which is A2.3's (5.5).

### 5.4 Stages

Each stage is behaviour-neutral and is validated and measured as S0 to
S10 were; 4.1 applies to every one (the anti-cheat inventory and its
contract entries for every name an entry of its own adds, the scanned
spans, `--reemit` of the Darwin table, H5, H6, R3 to R6). Expected
counts are a probe's count an iteration. The stages keep the numbers
they were first written with; by the excess they remove (est., summed
over the probes) the order is S11 (about 540), S12 (97), S13 (94), S16
(74), S15 (73), S14 (55), S17 (47), S18 (13), S19 (none).

#### S11. Ffuncall from native code dispatches once

- **Names**: `funcall` (`direct_native_funcall`), and every Ffuncall a
  native entry makes: `apply`'s (`invoke_native_apply`), `maphash`'s,
  `mapcar`'s and `plist-member`'s (`native_funcall_in_subr`).
- **GNU's form**: Ffuncall (`G/eval.c:3067-3101`) makes its tests and
  records the frame, then funcall_general (3031-3065) reads the symbol's
  function once and dispatches once: SUBRP (a native function among
  them) to funcall_subr, CLOSUREP to funcall_lambda, which receives the
  function found.
- **What moves**: `plain_native_funcall` (`rt:4400`) decodes the callee
  once (the symbol's cell, then the object's header type once) and
  enters the one arm that type selects, passing what it found: the
  byte-code arm (`invoke_plain_bytecode_funcall`, out of line as
  exec_byte_code is below Ffuncall) no longer reads the cell or tests the
  header again, and answers the word or None when it declines, its error
  remembered inside it, in place of the `Option<Result>` the layer
  converts and tests again. Each arm keeps its
  entry tests (`plain_bcall_entry`, `collection_cannot_be_due`), its frame
  and its exit, in today's order, so a declined call still leaves nothing
  changed for `invoke_native_funcall`. `direct_native_funcall` keeps the
  count and vector test.
- **Files**: `rt` (the five functions named and `invoke_native_apply`).
- **Risks and traps**: a symbol whose cell holds a symbol (an alias) or
  is void, a macro, an autoload, an interpreted closure and a dynamic
  native function must still decline to the full path exactly where they
  do today (funcall_general's indirect_function and error cases); the
  frame's contents (`backtrace-frames` under each caller) must not
  change; the byte-code arm stays out of line, as its comment requires,
  so that the native and subr arms keep their registers (round 459
  measured a body inlined into mapcar's loop 3.8 dearer an element); a
  thread switch inside the
  callee: the activation's pointers are re-derived after the call
  (S-DERIVED), as now; `debug-on-next-call` and a frame marked for
  debug-on-exit keep their paths.
- **Tests**: round 459's cli_parity guard (its `funcall`, `apply`,
  `maphash`, `mapcar` and `plist-member` rows); a guard first of native
  `funcall` and `apply` of a symbol whose function is native, a subr, byte
  code, an interpreted closure, an alias, an autoload, a macro and void,
  with `debug-on-next-call`, and of `backtrace-frames` read inside each
  callee, natively compiled, byte-compiled and interpreted, against GNU,
  plain and under EMAXX_GC_VERIFY=1.
- **Expected** (est.): by today's instructions (`native-funcall`), the
  byte-code arm loses its cell read 8, its closure test 21 and the
  `Option` tag 1, and the layer's native and subr tests (21) and its
  `Option<Result>` (7) become one dispatch of about 12 and a return of
  2: 44 fewer. `funcall` 384.1 to about 340 (GNU 316: left over GNU's,
  the count and vector test 6, ACTIVE_CALL 3 and the byte-code arm's
  verified-program lookup 15, the rest of the chain 1 under GNU's);
  `maphash` 3494.2 to about 3,050 (GNU 3,188: the same 44 an entry, the
  byte-code arm already under GNU's); `apply` 628.2 to about 582;
  `funcall-subr` 250.1 to about 241; `funcall-native` and `mapcar` not
  above today's.

#### S12. `symbol-name`, `symbol-plist` and `keywordp` as word entries

- **GNU's form**: `G/data.c:818` Fsymbol_name (CHECK_SYMBOL, then
  SYMBOL_NAME), 810 Fsymbol_plist (CHECK_SYMBOL, then u.s.plist), 380
  Fkeywordp (SYMBOLP, `SREF (SYMBOL_NAME (object), 0) == ':'`,
  SYMBOL_INTERNED_IN_INITIAL_OBARRAY_P). 2.5 lists all three among the
  word-level subrs that read symbols_with_pos_enabled.
- **What moves**: `symbol-name` and `symbol-plist` become indexed
  entries as `bare-symbol`'s is (`rt:3548`): a word with the symbol tag
  (nil and t are lispsym cells with a name and a plist, so they take the
  same path) answers from its cell; any other word, a symbol with
  position included, takes the subr's own path, which reads the flag and
  signals as today. `keywordp`'s entry tests the tag alone, reads the
  name as a string's first byte inline, then the interned test as now.
- **Files**: `rt`, `tools/generate_native_subrs.rs` (the selection, inside
  the scanned span), both tables, `src/anti_cheat.rs` (data.c:Fsymbol_name,
  data.c:Fsymbol_plist), `src/lisp/types.rs` (`is_keyword`'s first-byte
  read, shared with its other callers), tests.
- **Risks and traps**: the unbound marker (0x60) is a symbol to GNU but
  not to `kind`; the entries exclude it as `bare-symbol`'s does unless a
  reading shows no path can pass it. SREF of an empty name reads GNU's
  terminating NUL; keep the length test unless every symbol name has
  one. `is_keyword` has other callers; its answer may not change.
- **Tests**: the S0 agreement harness over `sample_objects` for the three
  names, both settings of `symbols-with-pos-enabled`; a cli_parity guard
  of the three on nil, t, keywords, an uninterned `:k`, a symbol of
  another obarray, positioned symbols and non-symbols, natively
  compiled, byte-compiled and interpreted, against GNU.
- **Expected** (est.): `symbol-name` 86.2 to about 61 (GNU 58);
  `plist` 84.1 to about 61 (58); `keywordp` 93.1 to about 67 (64);
  `funcall-subr` 23 lower again.

#### S13. The window accessors in window.c's form

- **GNU's form**: Fwindow_frame returns `decode_valid_window
  (window)->frame`; Fwindow_buffer returns `w->contents` when it is a
  buffer, else nil, after decode_any_window; set_window_buffer stores
  the buffer object in w->contents (make_window stores none).
- **What moves**: first, the window's contents hold the buffer object
  where GNU stores it. GNU's make_window (`G/window.c:4413-4455`) stores
  no buffer (the contents stay nil); make_frame (`G/frame.c:1072`) calls
  set_window_buffer, whose wset_buffer (`G/window.c:4129`, defined at
  296-303) stores the buffer object. Emaxx's `make_leaf_window` stores
  the buffer's id (`src/lisp/primitives/window.rs:1098`,
  `Value::Integer(buffer_id)`); the stage stores the buffer object
  there, as set_window_buffer's wset_buffer does, and `live_buffer_id`'s
  fixnum arm goes with its last writer. No plan schedules this today:
  `docs/plans/d13-buffers.md:74` lists window `contents` among the
  holders that are "already objects", which this window's is not.
  Then `window-frame` returns the window's frame word without decoding
  it, and `window-buffer` returns the contents when they are a buffer,
  without the liveness test and the id. Both become entries of their
  own: a window word answers from its fields, nil reads the selected
  window as `current-buffer` reads the current buffer (shape (b)),
  anything else takes the subr's own path, which signals. Without the
  store the fixnum arm stays, about 20 (est.) over GNU's.
- **Files**: `src/lisp/primitives/dispatch/display.rs` (two arms),
  `src/lisp/primitives/window.rs` (a reader of the frame word, the
  contents' store), `rt`, the generator, both tables, `src/anti_cheat.rs`
  (window.c:Fwindow_frame, window.c:Fwindow_buffer), tests.
- **Risks and traps**: a window showing a killed buffer: GNU answers the
  buffer and Emaxx's liveness test nil; dropping the test is neutral only
  if no window can hold a dead buffer (replace_buffer_in_windows runs
  before a kill), which the guard must show; every reader of the
  contents as an id (`live_buffer_id`'s fixnum arm and its callers), each
  of which must take the object; the window counts wset_buffer keeps
  (adjust_window_count) around the new store; deleted windows (contents
  nil); `window-frame` of a window whose frame field is not a frame
  (`WindowRef::frame`, `window.rs:302-312`, answers nil for it, a dump's
  dead window; GNU returns the field as it is), which the word must
  answer as today.
- **Tests**: a cli_parity guard of the three accessors on the selected
  window, a split's internal and leaf windows, a deleted window, a
  minibuffer window, nil, a non-window, a window whose frame field is
  not a frame, the first window of a batch session before and after
  `set-window-buffer`, and after `kill-buffer` of the shown buffer, from
  each mode, against GNU.
- **Expected** (est.): `window` 243.2 to about 150 (GNU 144; the three
  accessors about 27, 19 and 22 against 25, 16 and 23), about 170
  without the store.

#### S14. The context reads

- **Names**: `purecopy`, `point`, `boundp`, `default-boundp`,
  `default-value`, `local-variable-p` (and `set-default`, already under
  GNU's).
- **GNU's form**: Fpurecopy compares Vpurify_flag; Fpoint is
  `XSETFASTINT (temp, PT)`; Fboundp, Fdefault_boundp, Fdefault_value and
  Flocal_variable_p switch on the symbol's redirect and read the plain
  value with no other state.
- **What moves**: `direct_native_purecopy` reads the variable's cell
  first and takes the active call only for a redirected variable.
  `direct_native_point` makes PT's fixnum without the range test (PT is
  at most Z, and a buffer is at most BUF_BYTES_MAX, which a fixnum
  holds; confirm Emaxx's bound). `native_variable_entry` reads the plain
  cell before `with_active`, tests the symbol by its tag, nil and t
  included, and does not materialize `plain_variable_value`'s `Option`.
- **Files**: `rt`, `src/lisp/primitives/purecopy.rs`,
  `src/lisp/eval/bindings.rs` (if the plain read moves), tests.
- **Risks and traps**: the plain path must read only the cell (a reading
  of `plain_variable_value` and `store_plain_variable`); nil and t
  answer as GNU's (`boundp` t, `local-variable-p` nil, `default-value`
  themselves); the variable's key slot (ACTIVE_KEYS) is the active
  editor's, so no table is held across a call; a buffer larger than a
  fixnum is impossible only if Emaxx bounds it as GNU does.
- **Tests**: round 459's variable rows (plain, void, buffer-local,
  let-bound, aliased, forwarded, constant, watched) with nil, t and a
  keyword added; `purecopy` with `purify-flag` nil, t, a hash table,
  let-bound and buffer-local; `point` at both ends of a narrowed and a
  multibyte buffer; each natively compiled against GNU.
- **Expected** (est.): `purecopy` 85.1 to about 68 (GNU 57; the key
  slot 6 and the cell's plain test 4 stay until A3.6's lispsym); `point` 70.1 to
  about 64 (57; the floor and the `RefCell` test, A3.6); `boundp` 84.1 to
  about 75 (73); `default-boundp` to about 78 (77); `default-value` to
  about 77 (76); `local-variable-p` 92.2 to about 81 (78).

#### S15. Fquo's body at arith_driver's count, and `/` and `logand` in line in their entries

- **GNU's form**: `G/data.c:3315` Fquo scans its arguments for a float
  and calls arith_driver (3215), which calls check_number_coerce_marker
  (2682) for each argument and ends in make_int (lisp.h), inline;
  Flogand (3459) is its own C function. Native code calls each through
  its freloc slot with nothing between.
- **What moves**: (1) the body: `check_number_coerce_marker` tests the
  tags as GNU's does before anything else; `normalize_integer_value`'s
  fixnum case is inline in `arith_driver` (make_int), its bignum case out
  of line. (2) The body in line in the entry, as `window-top-child`'s and
  `char-table-p`'s already are: the generated entries of `/` and
  `logand` reach their arm's function in line (a shared function the
  arm and the entry both call, inlined in the entry), so the general
  entry's slice, call, `Result` test and frame fold, and with them the
  arm's slice and its second check (the 4 of 5.1); `arith_driver` stays
  out of line, as Fquo calls it. Left over GNU's: the MANY count and
  vector test 6, ACTIVE_CALL's load, test and branch 3, the interpreter
  pointer 1.
- **Cost**: a second copy of each arm's function, in its entry (text
  size, measured by the stage); a body copied into its entry is not a
  new table, cache or dispatch.
- **Files**: `src/lisp/primitives/dispatch/numeric.rs`,
  `src/lisp/primitives/numeric_time.rs`, `rt`, the generator, both
  tables, `src/anti_cheat.rs` (data.c:Fquo, data.c:Flogand).
- **Risks and traps**: the other callers of both functions (`*`, `%`,
  `mod`, the comparisons' slow path); overflow into a bignum, a float
  operand, a marker, division by zero (`arith-error`),
  `most-negative-fixnum` divided by -1; an error in line leaves through
  `remember_active_helper_error` as the general entry's does, holding
  nothing droppable; whether rustc keeps the copy in line (the round 459
  measurement of `invoke_native_mapcar` shows it may not without being
  told).
- **Tests**: those cases for `/`, `*` and `logand` with no, one, two and
  three arguments, natively compiled, byte-compiled and interpreted,
  against GNU.
- **Expected** (est.): `quo` 232.1 to about 169 (GNU 158: the count test
  6, ACTIVE_CALL 3 and the interpreter pointer 1; about 181 with the body
  alone); `logand` 150.1 to about 138 (GNU 147). Not proposed: a
  two-fixnum driver for `/` and `*` as `+`'s (S5), which would go under
  GNU but is a path Fquo has not.

#### S16. Fapply's own work

- **GNU's form**: `G/eval.c:2700-2770`: list_length (`G/fns.c:118`); the
  function read once from the symbol's cell and, for a SUBRP, its arity
  (2728-2737); a SAFE_ALLOCA_LISP buffer (2751) copied into and spread
  into; Ffuncall; SAFE_FREE (2767).
- **What moves**: `native_proper_list_length` walks as list_length does
  (FOR_EACH_TAIL's quit check alone, no overflow test a step: 18 fewer);
  `apply_padded_count` reads the function's cell once and tests SUBRP and
  the arity as 2728-2737 do (48 to about 22); `NativeWords::take`
  neither zeroes the eight inline words before they are written (5) nor
  registers them as an ephemeral root range (`note_call_push` 7, the
  push 11 and the release's pop 7), if the collector's conservative scan
  of the native stack covers the helper's frame (it scans from the spill
  array to the stack base, as mark_one_thread does); if a path leaves
  the frame unscanned, the registration stays and the stage says so. The
  count against eight (3), the `NativeWords` built (5) and the release's
  test of the specpdl case (3) stay, against SAFE_ALLOCA_LISP's and
  SAFE_FREE's 26.
- **Files**: `rt`.
- **Risks and traps**: a collection inside the callee while the words
  are live (EMAXX_GC_VERIFY=1); the specpdl case for more than eight
  words is unchanged; a circular or dotted spread list;
  `apply_padded_count` reads the function through
  `lookup_function_symbol` with the environment, where GNU reads the
  cell: the stage must show they answer alike for every function native
  code can pass, or keep the lookup and say what it costs.
- **Tests**: `apply` of 0 to 12 spread arguments, of a subr with
  optional arguments (the padding), a function that collects and one
  that reads its frame, an improper and a circular list, against GNU.
- **Expected** (est.): about 74 fewer: `apply` to about 508 after S11
  (GNU 545; under GNU because `run_verified`'s three-argument loop is 25
  under exec_byte_code's).

#### S17. The walks: `delq`, `member`, `assoc`, and `delq` and `assoc` in line in their entries

- **GNU's form**: EQ (`G/lisp.h:1354-1360`) is BASE_EQ of each argument
  after `symbols_with_pos_enabled && SYMBOL_WITH_POS_P (x)` has replaced
  a symbol with position by its symbol: the flag is tested first, and
  Fdelq's, Fmemq's and Fassq's loops read it each cell (`cmpb` of
  `globals` before the compare in Fmemq's). Fdelq (`G/fns.c:2075`) is
  one C function; Fassoc (2000) answers an eq-comparable key with no
  TESTFN by a tail jump to Fassq.
- **What moves**: (1) the cell test in GNU's order, the flag first, in
  `delq`, `native_memq` and Fassq's walk. Emaxx's `lisp_eq`
  (`src/lisp/primitives/values.rs:398-403`) compares the words first,
  then tests both for the vectorlike tag, then the flag. The two orders
  give every answer alike (with the flag clear both are BASE_EQ; with it
  set, equal words are EQ either way and unequal words are EQ only
  through a symbol with position, which both test). Emaxx's is cheaper
  on a matching cell (one compare) and dearer on a mismatching one (two
  tag tests against one flag test: `delq`'s cell 16 against 12); a walk's
  cells mostly mismatch, so the stage takes GNU's order. (2) `delq`'s
  body and Fassoc's layer in line in their entries, as S15's are (round
  458 made both functions of their own so that the arm would inline into
  the entry; each keeps that function for the arm and gets a copy in its
  entry); Fassq stays out of line, as Fassoc calls it. `member`'s entry
  is its own already.
- **Cost**: as S15's (a copy of each body in its entry, text size
  measured).
- **Files**: `src/lisp/primitives/values.rs`,
  `src/lisp/primitives/dispatch/collections.rs`,
  `src/lisp/primitives/dispatch/lists.rs`, `rt`, the generator, both
  tables, `src/anti_cheat.rs` (fns.c:Fdelq, fns.c:Fassoc).
- **Risks and traps**: symbols with position under both settings of the
  flag; `lisp_eq`'s other callers, whose matching cases get one test
  more; the quit checks stay where FOR_EACH_TAIL puts them; `delq`
  unlinks as it walks, so its entry must not hand a signalling case to
  the general entry after a partial unlink (in line, the body signals as
  today).
- **Tests**: round 458's guard and review rows.
- **Expected** (est.): `delq` 185.2 to about 162 (GNU 151: ACTIVE_CALL 3,
  the interpreter pointer 1 and `delq`'s fixed part 6 over Fdelq's, 58
  against 52); `assoc` 193.1 to about 176 (GNU 167: ACTIVE_CALL 3, the
  interpreter pointer 1, Fassoc's unbound-marker test 2 and Fassq's +2,
  its fixed part 8 and the tortoise's 6 against cells 12 fewer);
  `member` 167.1 to about 160 (GNU 160).

#### S18. `vectorp` and `bare-symbol`

- **What moves**: `vectorp`'s predicate inline in its entry (the arm's
  expression, 2.3); `bare-symbol`'s unbound test dropped only if no path
  can pass the marker; the positioned path of the `symbol-name`,
  `symbol-plist` and `keywordp` entries (round 462) without its tests of
  states no constructor makes (the position a fixnum, the sym's symbol
  tag and the unbound marker, where GNU has `eassume (BARE_SYMBOL_P
  (sym))`), together with the body's (`symbol_with_pos_words`), only if
  no path makes them (round 462's re-check, R1).
- **Expected** (est.): `vectorp` 71.1 to about 61 (58); `bare-symbol`
  64.1 to 61 or unchanged; `symbol-name-pos` and `plist-pos` 84.1 to
  about 74 (71).

#### S19. `facts` and the run-time subr indexes (no probe moves)

- **What GNU has in its place**: `function`, the DEFUN's C function, for
  every subr: the 21 special forms (UNEVALLED, taking the argument list),
  the 45 file-name operations (each calls find_file_name_handler itself,
  as `G/fileio.c` Fexpand_file_name does) and `frame-windows-min-size`.
  Emaxx has no body for those 67 (`ENTRY_NNNN` none), and the readers of
  `facts` (`abi.rs:298`, 336; `src/lisp/eval/core.rs` 550, 687, 846, 1216,
  1439, 1441, 2476, 2575) take the module by name, the handler search
  and the special form's arm from it.
- **What removing it takes, inventing nothing**: a body for each of the
  67, as its DEFUN has one: each special form's evaluator arm as a
  function; each file-name operation as its handler search followed by
  its module's arm, in the order its C function makes them;
  `frame-windows-min-size`'s. Each is its subr's constant entry, as the
  1,388 are. A file-name operation's and `frame-windows-min-size`'s body
  is a `DirectPrimitive`. A special form's takes the argument list
  unevaluated, as GNU's `aUNEVALLED` member of the `function` union
  does (`G/lisp.h:2195-2211`): its constant is an `UnevalledPrimitive`,
  `fn(&mut Interpreter, Value, &mut Env) -> Result<Value, LispError>`,
  and NativeSubr's entry field holds either as GNU's union does, a Rust
  `union` of the two function types read under the test GNU makes,
  `max_args == UNEVALLED` (an enum would add a tag GNU does not store,
  its variant being given by `max_args` already). The readers then take the constant or GNU's fields
  (`min_args`, `max_args`), and `facts` and the subrs' use of
  `DispatchModule::for_name` go. No table and no static. The 16
  `OnceLock<usize>` indexes become constants the generator emits for
  each name, as the indexed entries receive theirs.
- **Risks and traps**: each file-name operation's handler search at the
  point its C function makes it (some check their argument first); a
  special form through `funcall` or `apply` (`invalid-function`); H6
  (no test removed without its replacement); compile time (67 more
  constants, round 459's limit on constant evaluation).
- **Tests**: every file-name operation with a recording handler and
  without, from each mode; special forms through `eval`, `funcall` and
  `apply`; against GNU.
- **Expected**: no probe moves; a NativeSubr learns nothing at run time.

### 5.5 Other milestone items

- **A3.6** (the buffers plan's fields and ids, the symbols' lispsym):
  the buffer state's `RefCell` test in `point` (3) and every buffer read;
  `purify-flag`'s key slot (6), since a DEFSYM is a heap symbol found
  through ACTIVE_KEYS where GNU's is a lispsym static. D4 leaves both as
  the bounds of 5.6 state them. The window's buffer id is A3.6's kind of
  work too, but no plan schedules it (`docs/plans/d13-buffers.md:74`
  counts window contents as objects already), so S13 does it: D4 needs
  it.
- **A2.3 and A4.2** (mechanisms and roots GNU has not): the per-thread
  verified-program lookup on every byte-code call (15) and the ephemeral
  root range of `apply`'s and `mapcar`'s argument buffer. D4 does not need
  the first (the byte-code arm already costs GNU's; 5.6 bounds `funcall`
  and `apply` with it); S16 removes the second where the stack scan
  covers it.
- **A3.5 and A5.3** (direct paths; redundant decoding, lookups, frame
  construction, temporary allocations, argument copying and bookkeeping
  where GNU does less): S11 (the callee decoded twice), S12, S13, S14
  (the `Option` materialized, ACTIVE_CALL read before a plain path that
  does not use it), S15, S16 (the argument buffer zeroed and registered,
  the function looked up again) and S17 are instances; nothing in D4
  waits on them.
- **D13** (done) and **D17** (done): no piece of D4's excess is theirs.

### 5.6 The closing condition (proposed)

D4 is done when, measured as 5.1 was (GNU's binary and the head in one
session, the minimal environment, 100,000 and 300,000 iterations, the
loops subtracted), each probe's excess a call over GNU is within its
bound, with 0.5 allowed for the loops and the runs (`current-buffer`
measures +3.1 for an entry whose own count is GNU's and 3). Each bound
is the sum of the instructions named, which GNU's form does not
execute and which no stage of 5.4 removes; instructions by which a
path is under GNU's are not netted against a bound.

| Bound | Probes | The instructions |
|---|---|---|
| +3 | `subr`, `vectorp`, `recordp`, `symbol-with-pos-p`, `bare-symbol`, `keywordp`, `symbol-name`, `plist`, `nth` | an entry of its own on a word: Emaxx's tag forms, at most the unbound marker's `cmp`, `setne`, `test` (3) that GNU's SYMBOLP does not make |
| +3 | `current-buffer`, `boundp`, `default-boundp`, `default-value`, `local-variable-p` | an entry of its own on the interpreter's state, the context floor of 5.3: ACTIVE_CALL's null `test` and `je` (2) and the record's interpreter pointer (1), against GNU's one load of current_thread; S14 takes the variable entries' plain path without the active call |
| +3 | `char-table-p` | general entry, body inlined: ACTIVE_CALL's load, `test` and `je` (3) |
| +1 | `geq` | the comparison driver (27) against Fgeq (26): its count and vector test (`cmp`, `sete`, `test`, `setne`, `test`, `je`: 6 against Fgeq's `cmp`, `jne`: +4), the two fixnums tested together (8 against 7) and the answer by `cmovl` (6 against 5), less GNU's `endbr64` and three register saves and restores against one (-5); the same one the loops credit to `<` (27 against Flss 26) |
| +6 | `point` | the context entry's 3 and the buffer state's `RefCell` borrow test (`movabs`, `cmp`, `jae`: 3), until A3.6 |
| +10 | `purecopy` | the key slot of a heap DEFSYM (ACTIVE_KEYS's `fs:` load, `test`, `je`, the slot's load, `test`, `je`: 6) and the cell's plain test (`mov`, `and`, `cmp`, `jne`: 4), until A3.6 |
| +9 | `window` (three calls) | entries of their own, the window's contents as GNU's (S13): ACTIVE_CALL's load, `test` and `je` (3) an accessor |
| +10 | `quo` | in line in its entry (S15): the MANY count and vector test (6), ACTIVE_CALL's 3, the interpreter pointer (1) |
| +0 | `logand` | in line in its entry (S15): the same 10, against a body 20 under Flogand's |
| +10 | `delq` | in line in its entry (S17): ACTIVE_CALL's 3, the interpreter pointer (1), `delq`'s fixed part over Fdelq's (6: 58 against 52) |
| +8 | `assoc` | Fassoc's layer in line in its entry (S17): ACTIVE_CALL's 3, the interpreter pointer (1), Fassoc's unbound-marker test (2), Fassq's +2 (its fixed part 8 and the tortoise's 6 against cells 12 fewer) |
| +0 | `member` | `native_memq`'s fixed part over Fmemq's (7) against its entry's 8 under Fmember's |
| +24 | `funcall`, `apply` | after S11 and S16: the MANY count and vector test as measured (6), ACTIVE_CALL's 3, the byte-code arm's verified-program lookup (15, A2.3; +9 once A2.3 removes it) |
| +12 | `funcall-subr` | after S11 and S12: the count test (6), ACTIVE_CALL's 3, `symbol-plist`'s entry's unbound-marker test (3) |
| +0 | `maphash` (an entry), `mapcar`, `funcall-native`, `cons`, `concat`, `plus`, `minus`, `min`, `max`, `eqlsign`, `nth-var`, `set-default` | at or under GNU today, `maphash` after S11 |

and no probe is dearer than at 1049dc3b. `window-top-child`, round
321's second example, is the third of `window`'s accessors (+2 today).
`facts` and the run-time indexes (S19) are not counted: no probe sees
them, but a subr that learns nothing at run time is GNU's static
Lisp_Subr, and the landing side may make S19 part of the condition. The
landing side decides.

### 5.7 The closing condition, as decided (round 460)

The landing side decided the condition after the review of 5.6
(docs: the round's review, its re-check at d9fa43cf). 5.6's rows are
not adopted: they net some pieces and not others, and some name as
floors instructions GNU's form does not execute (the MANY count and
vector test, the fixed parts of `delq`, Fassq and Fassoc) without a
reason no stage removes them. One rule covers every probe instead.

D4 is done when, measured as 5.1 was (GNU's binary and the head in one
session, the minimal environment, 100,000 and 300,000 iterations, the
loops subtracted), each native probe of 5.1, and each probe a stage of
5.4 adds, costs an iteration at most GNU's count plus 3 for each call
its loop makes from native code into a subr (the `window` probe's
three calls: 9), with 0.5 allowed for the loops and the runs, and no
probe is dearer than at 1049dc3b.

- The excess is compared as 5.1 measures it, the probe's whole count
  against GNU's: a path cheaper than GNU's in one piece may pay for a
  dearer piece of the same call.
- The 3 is the context floor of 5.3, ACTIVE_CALL's null test and branch
  and the interpreter pointer against GNU's load of current_thread, the
  cost of the decision of 1.3 item 1 (the interpreter a parameter of
  every body). A subr that reads no interpreter state is held to the
  same 3, which leaves room for Emaxx's tag forms and no more.
- Two exceptions wait on other items and are removed with them: until
  A3.6, `point` +6 and `purecopy` +10 (the buffer state's `RefCell`
  test and the heap DEFSYM's key slot, 5.6); until A2.3 removes the
  verified-program lookup from the byte-code arm, `funcall` and
  `apply` 15 more (their probes call a byte-code function).
- A stage that finds an instruction it cannot remove without inventing
  something reports it instruction by instruction with GNU's lines; the
  landing side then records it as a deviation of the codebase, by name,
  not as a wider bound.
- S19 (`facts` and the run-time subr indexes) is A2.3's, a mechanism
  GNU does not have, and stays a stage of this plan; no probe sees it,
  so D4's condition does not count it.

Today (5.1) the probes above the bound are `maphash`, `window`,
`apply`, `quo`, `funcall`, `funcall-subr`, `delq`, `keywordp`,
`symbol-name`, `purecopy`, `plist`, `assoc`, `local-variable-p`,
`point`, `vectorp`, `boundp`, `default-value`, `member` and
`default-boundp`; S11 to S18 are the work that brings each within it.
