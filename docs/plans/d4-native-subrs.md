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
| `concat`, `cons`, `mapcar` (10 elements) | 924.6, 88.0, 5100.4 | 1080.3, 401.1, 5777.7 | -157, -314, -678 | |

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
  `purify-flag`'s key slot (6): the variable's symbol is found through
  ACTIVE_KEYS where GNU's Fpurecopy reads the C variable Vpurify_flag
  (a DEFVAR_LISP, alloc.c 8218; GNU has no DEFSYM of the name, as round
  481's design of the mirrors plan found, which leaves this slot with
  the other C variables' until their forwarded form). D4 leaves both as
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
| +10 | `purecopy` | the key slot of the variable's symbol, a DEFVAR_LISP's and no DEFSYM (ACTIVE_KEYS's `fs:` load, `test`, `je`, the slot's load, `test`, `je`: 6) and the cell's plain test (`mov`, `and`, `cmp`, `jne`: 4), until A3.6 |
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

### 5.8 After S19: the six probes above the bound

Written on 26 December 2026 in round 470, after S11 to S19 (rounds 461
to 469), from measurement.  The six native probes above 5.7's bound and
the loop were run under callgrind on GNU's binary (`ulimit -v 3000000`,
`timeout 60`) and on round 469's release (f66e5014's, `bin/b470a`) in
one session, the minimal environment, 100,000 and 300,000 iterations, a
unit the difference over 200,000, `--dump-instr=yes`; each side's
instructions of one iteration were listed by function and by
instruction and every one put in exactly one group of GNU's source
operations, the groups summing to each side's whole.  Paths and lines
are those of 5.1 (`rt` is `src/lisp/native_comp/runtime.rs`, `G/` GNU's
`src/`), Emaxx's of bf6822fe.  Each piece below is a run of
instructions one side executes and the other does not, signed (Emaxx's
over GNU's), and the pieces of a probe sum to its excess within the
0.5.  The figures, listings and the scratch builds are in the round's
log (m2/r470-log.md in the notes).

| Probe | Base | GNU | Excess | Bound | Over |
|---|---|---|---|---|---|
| `quo` | 175.1 | 158.0 | +16.0 | 3.5 | +12.5 |
| `funcall` | 351.1 | 316.0 | +34.0 | 18.5 (A2.3's 15) | +15.5 |
| `funcall-subr` | 217.2 | 209.0 | +7.1 | 3.5 | +3.6 |
| `delq` | 176.1 | 151.0 | +24.0 | 3.5 | +20.5 |
| `member` | 167.2 | 160.0 | +6.1 | 3.5 | +2.6 |
| `point` | 70.2 | 57.0 | +12.1 | 6.5 (A3.6's 3) | +5.6 |

The loop is 51.1 against 50.0 as in 5.1.  `funcall` and `funcall-subr`
are 1.0 and 1.1 above round 468's table: round 469's binary executes
one more alignment no-op on each path (run_verified's Return path, the
subr arm), every real instruction unchanged (round 468's release
measured again in the same session: 350.1 and 216.1).

Classes: (a) removable by doing what GNU's C does, a stage below;
(b) not removable without inventing something, a proposed deviation by
name; (c) another milestone item's.  "Credit" is a piece by which
Emaxx's path is under GNU's, which 5.7 nets; "bound" is the 3 of 5.7.
Instructions LLVM chooses for code whose form is GNU's are (b) only
when a form that is GNU's was built and shown ("shown"); a piece of one
instruction left untried is "(b), unshown" and is kept out of the
proposed deviations and the "(b) left" sums.  The review's fix pass
built bin/s470c and bin/s470d for this (the round's log, "Fix pass").

#### `quo`: +16.0 (entry 19, `quo` 30, arith_driver 70, against Fquo 26, check_number_coerce_marker 11 twice, arith_driver 55)

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| Q1 the entry's count test | `test; jle` (`direct_native_quo`, `rt:3126`) | none (Fquo reads `args[0]`, `G/data.c:3323`) | +2 | (b), recorded (round 465): "`/`'s entry tests its count" |
| Q2 ACTIVE_CALL | `mov %fs; test; je` (`invoke_direct_subr`, `rt:3020-3023`) | none | +3 | bound |
| Q3 the interpreter | the record's pointer and the shell's state, two loads (`rt:3028`; `Interpreter`, `src/lisp/eval.rs:7504`) | none (Fquo reads no thread state) | +2 | (b), new: "the interpreter of a body whose DEFUN reads no thread state" |
| Q4 `quo` called from the entry | `push; pop`, four argument moves, `call`, the entry's `ret`, the `Result`'s `mov; mov; test; jne` (`rt:3133`, `invoke_direct_subr`'s match) | none (native code calls Fquo itself) | +12 | (a) S23, which removes 6 of Q4 and Q5 together (measured); (b) the 6 left (Q4') |
| Q5 `quo`'s test of no argument | `test; je` (`numeric.rs:240`) | none | +2 | (a) S23 |
| Q6 the frames and GNU's out-of-line checks | `quo`'s three pushes and pops (6) | Fquo's `endbr64`, four pushes, `sub`, `add`, four pops and two saves (13); each check called out of line, `call`, `sub`, `mov`, `add`, `ret` (5, twice) and Fquo's copy of the first's value (1) (`G/data.c:3322-3323`, 2683-2688, 3231) | -18 | credit |
| Q7 the tag tests' form | FIXNUMP as `mov; and; cmp; jcc` in `quo`, in the check in arith_driver and at arith_driver's first value (`numeric.rs:145`, `numeric_time.rs:415`) | `lea; and; jcc` (`G/lisp.h:1304`) | +3 | (b), shown: lisp.h's subtract-and-mask form (`G/lisp.h:385-388`, 396-399) compiles to the same `and; cmp` under rustc 1.100.0 (the review's check, scratch r470rev/tag) |
| Q8 executed padding | two `nopl` in `quo` (the float scan's loop head, before the tail jump) | none | +2 | (b), unshown (two pads of 1); they move with the binary (S23's build executes three elsewhere) |
| Q9 argument shuffle for the tail call | four moves | three (`G/data.c:3346`) | +1 | (b), unshown (1) |
| Q10 arith_driver's registers | the code byte's `movzbl` and spill, VAL copied to ACCUM, the interpreter spilled, two hoisted constants (the marker header, and make_int's bound in a slot: `movabs; lea; mov`) (`numeric.rs:138-150`) | the code kept in `%r12d` | +6 | (b): the interpreter's spill is 1.3 item 1's (1); the other 5 shown: GNU's form, check_number_coerce_marker out of line as data.c's (2682), takes the marker constant out of arith_driver but costs more (bin/s470c: native-quo 175.1 to 192.1, the check 13 a call against GNU's 11 and its calls) |
| Q11 the rotated loop's jumps | `jmp` into the loop, `jmp` back to the step | falls through | +2 | (b), shown: data.c's own form, ACCUM set to XFIXNUM_RAW (val) before the FIXNUMP test (3223-3226), keeps both jumps and executes one pad more (bin/s470d: native-quo 176.1, arith_driver 71) |
| Q12 the division's 64-to-32-bit bypass | `mov; or; shr; je` before `div` (`numeric.rs:186`) | `cqto; idiv` (`G/data.c:3253`) | +4 | (b), the x86 backend's tuning of the generic target (`idivq-to-divl`); no source form of a 64-bit division avoids it (round 465), only a target flag |
| Q13 the switch on CODE | `mov` from the slot, `jmp *table` | the bound test, the PIC table's `lea; mov; movslq; add; notrack jmp` (`G/data.c:3242`) | -5 | credit |
| Q14 INTEGERP after the check | `mov; and; cmp; jne` | `lea; mov; mov; and; je` (`G/lisp.h:3057`) | -1 | credit |
| Q15 the `Result` of arith_driver | `xor %eax,%eax` (Ok), the `jmp` to the epilogue | GNU's `mov %rdx,%rax` | +1 | (b): the `Ok` tag is 1.3 item 3's (1); the `jmp` (1) unshown, against GCC's move (-1) |

Sum: 2 + 3 + 2 + 12 + 2 - 18 + 3 + 2 + 1 + 6 + 2 + 4 - 5 - 1 + 1 =
+16.  Q15 is `xor` +1, `jmp` +1, GNU's move -1.

Q4' (after S23): S23's build calls arith_driver from the entry, where
Fquo tail-calls it, and tests its `Result` there: `mov; mov; jmp; test;
jne` (5) and the entry's `ret` against Fquo's tail `jmp` (1).  The
`Result` is 1.3 item 3's (an error is a value until the ABI boundary;
GNU's arith_driver leaves by longjmp from inside): a deviation by name,
"the `Result` of a body called from its entry" (6 for `quo`; every own
and general entry that calls a body pays it).

#### `funcall`: +34.0 (direct_native_funcall 57, invoke_plain_bytecode_funcall 129, run_verified 108, against Ffuncall 61, funcall_general 47, funcall_lambda 40, exec_byte_code 112)

The plain path (S11): `direct_native_funcall` (`rt:4390`), its dispatch
`plain_native_funcall` (`rt:4847`) and the byte-code arm
`invoke_plain_bytecode_funcall` (`rt:5048`), out of line, which calls
`funcall_closure_in_place` (`src/lisp/bytecode/vm.rs:4531`) and so
run_verified.

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| F1 frames | `direct_native_funcall`'s and the arm's prologues, epilogues and argument moves (34) | Ffuncall's (14), funcall_general's (20) and funcall_lambda's (16) | -16 | credit |
| F2 the count test | `test; jle` (`rt:4394`) | none (`G/eval.c:3086` reads `args[0]`) | +2 | (b), recorded (round 461): "`funcall`'s count test" |
| F3 the context | ACTIVE_CALL's `mov %fs; test; je`; in the arm the record's pointer and the state, the pointer again and the environment for the machine's call, the pointer and the state after it (9) (`rt:4399`, 5050-5076) | current_thread, four loads (`G/eval.c:3078`, `G/lisp.h:3811-3812`, `G/eval.c:3095`) | +5 | bound 3; (a) S22 the pointer and the state reloaded after the call, 2 (bin/s470c) |
| F4 quit, depth and debug-on-next-call | one gate for all three, `mov; cmp; jge` (`src/lisp/eval/core.rs:2788`), PENDING_SIGNALS (2789), the depth's increment, store and decrement (`src/lisp/eval/variables.rs:3396`, 3413) (9) | maybe_quit (5, `G/lisp.h:3945`), the depth's test and decrement (7, `G/eval.c:3078`, 3095), debug_on_next_call (2, 3090) | -5 | credit |
| F5 the Edebug test | `mov; test; je` of `edebug-entered`'s cell (`edebug_may_be_entered`, `src/lisp/eval/symbol_cells.rs:338`, from `core.rs:2790`) | none | +3 | (c) A2.3: the evaluator's environment captured for the debugger (`capture_current_backtrace_context`, `variables.rs:3197-3235`), where GNU's debugger reads the lexical environment from the specpdl; not covered by 5.7 |
| F6 maybe_gc | the activation's runtime, its heap, LISP_ALLOCATED_BYTES, `cmp; jae` (`NativeHeap::collection_cannot_be_due`, `rt:7320`, from `rt:5057`) (5) | `cmpq consing_until_gc; js` (`G/lisp.h:5928`) (2) | +3 | (a) S26 for 2: the existing `active_collection_cannot_be_due` (`rt:873`, ACTIVE_GC_TRIGGER, which Rust's Ffuncall reads, `core.rs:2806`), measured 5 to 3 (bin/s470c); (c) A4.3 the 1 left: the count and the trigger two words (`mov; cmp %fs:; jae`) where alloc.c's consing_until_gc is one countdown; not covered |
| F7 the record | 18 (`variables.rs:3395-3404`) | record_in_backtrace's 19 (`G/lisp.h:3807-3815`) | -1 | credit |
| F8 the dispatch | the symbol's test and cell, VECTORLIKEP, the header, CLOSUREP (20) and one executed `nopl` (`rt:4851-4880`) | funcall_general's (`G/eval.c:3035-3044`) and `args[0]` (3093) (27) | -6 | credit -7; (b), unshown, the pad +1 |
| F9 the arm's call | five argument registers (ACTIVE, the function, the closure found, the arguments, the count), the `Option`'s `mov $1` and `test; jne`, the word moved twice, a `jmp` (12) (`rt:4400-4405`, 4880-4886) | two moves and `call` (`G/eval.c:3093`), funcall_general's tail `jmp` (3055) (4) | +8 | (b), shown (S24's result, round 476: forms A and R built, each dearer), recorded by name as a trade, "the native arms' decline kept": the `Option` +3 and the function passed for the record the arm makes +1; (b) ACTIVE passed +1 (1.3 item 1); (b), shown, the word's two moves +2 (S22's form, bin/s470c, keeps both); (b), unshown, the arguments' `lea` +1 and the `jmp` +1; credit: GNU's tail jump -1 |
| F10 the closure's tests | `is_bytecode`: the closure's size and its code's tag (7) (`rt:5050-5056`) | funcall_lambda's CONSP, CLOSUREP again and FIXNUMP of the arglist (17) (`G/eval.c:3236`, 3245, 3251) | -10 | credit |
| F11 the arity | the verified program's count mask, `mov; mov; shr; cmp; ja; test; je` (7) (`vm.rs:4541`) | `AREF (fun, CLOSURE_ARGLIST)`, `sar` (2) (`G/eval.c:3247`, 3252) | +5 | (c) A2.3, with F12 (the same precomputed program makes run_verified's argument handling 28 under exec_byte_code's, R); not covered |
| F12 the verified-program lookup | 15 (`cached_entry_program`, `src/lisp/bytecode/verify.rs:332`) | none | +15 | (c) A2.3, covered by 5.7's 15 |
| F13 the machine's call | the specpdl index and the backtrace's length loaded and spilled for the return's test (5, `vm.rs:4723-4724`), the `Left` record's address (2, 4848), six argument moves with the closure tagged again and the state loaded (8), `call`, the `Result`'s `cmp; jne` and the word moved (3), one `nopl` (`rt:5067-5072`) | funcall_lambda's four moves and tail `jmp` (5) (`G/eval.c:3252`) | +15 | (a) S22 3 of the saves (bin/s470c: the backtrace's length becomes `lea 0x1(%rbp)`, the specpdl index stays in a register); (b) the 2 saves left: `run_unfinished` (`vm.rs:4859`) finishes an activation that did not return to the lengths saved, where GNU's longjmp restores the catch's (1.3 item 3); (b) the `Result` 3 and `Left` 2 (1.3 item 3); (b), shown, two more argument moves 2 (S22's form keeps them); (b), unshown, the re-tag 1, the state 1, the pad 1 |
| F14 the return's test | the specpdl index and the backtrace's length compared with the saved ones, `cmp; jne` twice with their loads (8) (`vm.rs:4853`) | none | +8 | (a) S22 the reloads of the saved slots, 2 (bin/s470c: 8 to 6); (b) the 6 left, new by name, "the byte-code arm tests what the activation left": GNU's form trusts the code, and a lexical program that returns with a binding left crashes GNU (below, S22); the readers that rest on the test (`variables.rs:3425-3429`, 3445-3449, 3457-3459; `vm.rs:4808`) keep it |
| F15 the `Result` and the record's test joined | `xor; jmp; test; jne` (`rt:5076-5079`, `if let Ok(..) && leave_innermost_funcall(..)`) | none | +4 | (b) 1.3 item 3, shown: the `Result` tested again, `xor; test; je` (3), which s470c's build of Ffuncall's form (S22) keeps after `RecordedCall`; (b), unshown, the `jmp` (1), a pad in s470c |
| F16 the exit | the backtrace, the record's index against its length `cmp; jae` (`variables.rs:3430`), the mark's `testb; jne`, the length's store (6) | specpdl's base, `testb; jne`, `subq` (4) (`G/eval.c:3096-3098`) | +2 | (a) S22: the backtrace's load and the index test, 3, go when the arm ends the call as Rust's Ffuncall does (bin/s470c), 1 under GNU's after it |
| F17 the frame's owns-nothing test | `lea; add; cmpq; je` (4) (`leave_returned_funcall`, `variables.rs:3455`) | none | +4 | (c) A2.3: a backtrace frame can own a copy of its arguments (`variables.rs:3491-3494`), where GNU's record points at them; not covered |
| F18 layout | two `jmp` (the arm's exits) | | +2 | (b), shown: S22's form (bin/s470c) keeps both |
| R1 the machine's frame and state | run_verified's prologue and epilogue (15) and the state (1) (`vm.rs:2150`) | exec_byte_code's frame with GCC's stack protector (24) and current_thread's six loads (`G/bytecode.c:471-499`, 884, 1777-1781) | -14 | credit |
| R2 the arguments | the program's count table `cmp; ja; jmp *`, the one argument's copy, the optional test (9) (7e430d-7e4331) | the args template's decode, the mandatory and rest tests, the copy loop (37) (`G/bytecode.c:523-536`) | -28 | credit, A2.3's: the verified program's precomputed entry (`verify.rs:193-197`) |
| R3 the frame record and the stack | the program's `Option` test and the interpreter's spill (3, 7e4121-29); the `Left` argument and the activation's record for `run_unfinished` (7, 7e4116, 7e4501-1d); the activation's Rust frame built from the program (13 loads and stores, 7e412f-7e417c, and `cmpq $0,0xbb0; jne`, 2); the environment spilled (1); the stack's capacity test against its fixed size (6, 7e42bc-d5); the frame's words on the stack and in the state (14, 7e42d7-7e4309, 7e44e9-fa) (46) | the bc_frame's four stores, the stack's test against its end, the code and the constants read (25) (`G/bytecode.c:475-516`) | +21 | (c) A2.3 the `Option` test 3 and the verified machine's frame against GNU's bc_frame, 11 (36 against 25); (b) 1.3 item 3 the record for `run_unfinished` and `Left` 7; not covered |
| R4 the dispatch | the code's data, a hoisted constant, the pc, the stack top `lea; add`, the opcode, the interpreter reloaded, `jmp *` (13) (7e4525-7e4570) | `G/bytecode.c:606`, 1763 (10) | +3 | (b), unshown (3; no form tried) |
| R5 Return | the value popped, the state reloaded and the entry frame's base compared (6, 7e834c-68); the handler mark against the state's (3, 7eced3-e8: `bc_handlers.len() != handlers_base`, `vm.rs:2829-2840`); the caller's top and base restored from the frame's words (6) and `test; je` (2); `xor` and the store, the `Option`'s `mov $1`, `jmp` and the value's move (5) (7ecf6d-80, 7ece6f) (22) | saved_top's test, bc->fp restored, TOP (9) (`G/bytecode.c:884-885`, 1777-1780) | +13 | (b), deviation 4, the handler test 3: a handler the frame pushed and never popped, what the activation left (F14's kind, not 1.3 item 2); (b) 1.3 item 3 the `Option` tag 1; (c) A2.3 the verified machine's frame words restored and its base test against bc->fp, 7; (b), unshown, the `jmp` and the move 2; not covered |
| R6 padding | two executed pads | one (`xchg`, 24287e) | +1 | (b), unshown |

Sum: -16 + 2 + 5 - 5 + 3 + 3 - 1 - 6 + 8 - 10 + 5 + 15 + 15 + 8 + 4 + 2
+ 4 + 2 - 4 = +34, R1 to R6 being -14 - 28 + 21 + 3 + 13 + 1 = -4.

#### `funcall-subr`: +7.1 (direct_native_funcall 142 with the subr arm in line, call_word_target 11, `symbol-plist`'s entry 7, against Ffuncall 61, funcall_general 47, funcall_subr 39, Fsymbol_plist 6)

The subr arm is `invoke_plain_builtin_funcall` (`rt:4969`), in line in
`direct_native_funcall`; it calls `call_word_target` (`rt:208`).  Shared
pieces are as `funcall`'s.

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| S1 frames | `direct_native_funcall`'s (18), call_word_target's `sub; add` and its move (3) | Ffuncall's (14), funcall_general's (21), funcall_subr's with GCC's stack protector (18) | -32 | credit |
| S2 the count test | as F2 | | +2 | (b), recorded |
| S3 the context | ACTIVE_CALL's three, the record's pointer, its spill and the state; after the subr the pointer reloaded and the state (8) (`rt:4978`, 4986, 5011-5025) | current_thread, four loads | +4 | bound 3; (b) the pointer's spill across the subr, S-DERIVED's (`rt:775-790`: "a register for the loaded pointer across the callee, where none is free"), +1 |
| S4 quit, depth and debug-on-next-call | as F4 (9) | 14 | -5 | credit |
| S5 the Edebug test | as F5 | | +3 | (c) A2.3, not covered |
| S6 `backtrace-eval` | `cmp $Sbacktrace_eval; je` and a `nopl` (`rt:4985`) | none | +3 | (c) A2.3 for the test (2): `backtrace-eval`'s caller's environment captured for it, S5's mechanism; (b) padding 1 |
| S7 maybe_gc | as F6 | | +3 | (a) S26 for 2 real instructions, but no saving is counted: in bin/s470c two executed `nopl` arrive and the path stays 142; (c) A4.3 the 1 left, not covered |
| S8 the record | 20 (with the arguments' and the count's `lea`s and the length's spill) | 19 | +1 | (b), unshown (1) |
| S9 the dispatch | 25 and a `nop`: LLVM tests the closure's header before the subr's (3), `subr_is_allocated`'s `shl; je` for NATIVE_COMP_FUNCTION_DYNP (`rt:4862-4865`) | 27 (`G/eval.c:3035-3040`) | -1 | credit -2; (b), unshown, the pad +1 |
| S10 the arity | UNEVALLED's `cmp; je`; MANY or above eight by `cmp; setl; cmp; setne; and`; the count against the minimum and against the maximum `cmp; seta; test; jne`; the maximum and the MANY flag spilled; after the record MANY again (`cmpb; je`) and the count against the maximum again (`cmp; jne`); call_word_target's convention `test; je` and its table's `cmp; ja; jmp *` (26) and two executed nops (`rt:4973-4985`, 4996-5009) | the minimum `movswq; cmp; jg`, the maximum `movzwl; movswq; cmp; jg; cmp $8; jg`, `cmp; jl`, the switch's bound and PIC table (18) (`G/eval.c:3139-3156`) | +10 | (a) S21, est. 8 fewer: funcall_subr's tests once, after the record, and the switch on the maximum with no convention word; (b) padding 2 |
| S11 the call | the target, four argument registers (the convention's `xor`, the arguments reloaded), `call`, a `jmp`, the word moved; call_word_target's first word and tail `jmp` (10) | Ffuncall's two moves and `call`, funcall_subr's function, `a[0]` and tail `jmp` (6) (`G/eval.c:3093`, 3159-3161) | +4 | (a) S21: the convention word and the target passed to call_word_target, which S21's switch replaces, +2; (b), unshown, the arguments reloaded +1 and the `jmp` +1 |
| S12 the exit | the backtrace; `.last()`'s length and empty test; the record's address `mov; shl`; the mark's `testb; jne`; the `Result`'s `xor` and `test; jne`; truncate's compare of the length with the depth plus one; the owns-nothing `cmpq; je`; the length's store from its slot (17) and a `nop` (`variables.rs:3530-3533`, 3409-3413, 3490-3504; `rt:5011-5029`) | specpdl's base, `testb; jne`, `subq` (4) (`G/eval.c:3096-3098`) | +14 | (a) S21, est. 4 fewer: the `Result` 3 and `.last()`'s length and empty test 3 go when the record is read at the depth saved, as specpdl_ref_to_ptr (count), its index test (2) kept; (b), shown, the address 2, which pairs with GNU's offset computed at the record (in S8's 19); (b), shown, truncate's compare 2: the tolerance of frames left above (S21's risks); (c) A2.3 the owns-nothing test 2 (as F17); (b), unshown, the store from the slot 1 and the pad 1 |
| S13 `symbol-plist`'s entry | the tag `mov; and; jne`, the unbound marker `cmp $0x60; je`, the plist, `ret` (7) (`direct_native_symbol_plist`, `rt:3660`) | `endbr64`, `test; je`, lispsym's `lea`, the plist, `ret` (6) (`G/data.c:813-815`) | +1 | (b) the unbound test 2, new by name, as round 468's "bare-symbol's entry keeps the unbound test": the subr refuses the marker, which `backtrace--locals` can hand Lisp, where GNU's BARE_SYMBOL_P takes it; (b), shown, the tag's form +1 (Q7's check); credit: `endbr64` and `lea` -2 |

Sum: -32 + 2 + 4 - 5 + 3 + 3 + 3 + 1 - 1 + 10 + 4 + 14 + 1 = +7.

#### `delq`: +24.0 (direct_native_delq 122, against Fdelq 98)

`direct_native_delq` (`rt:4518`) with `delq_body`
(`src/lisp/primitives/dispatch/collections.rs:223`) in line; three
mismatching cells, two tortoise steps, one quit check and regrow, the
list's end.  The listing is round 467's final one instruction for
instruction, and its account (round 467's log, 17d) is this one.

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| D1 frame | six pushes, `sub`, `add`, six pops, `ret` | the same and `endbr64` (`G/fns.c:2086`) | -1 | credit |
| D2 ACTIVE_CALL | `mov %fs; test; je` and an executed `nopw` (`rt:4519`, `with_active`) | none | +4 | bound 3; (b), unshown, the pad 1 |
| D3 the setup | the interpreter's pointer loaded and spilled (2), the environment loaded and spilled (2), PREV and the count in three instructions against two (+1) (`collections.rs:223-235`) | LIST kept a third time (-1) (`G/fns.c:2087-2089`) | +4 | (b): the interpreter for the flag's read and the environment for maybe_quit are 1.3 item 1's parameters (4); register assignment +1 and GNU's copy -1 |
| D4 the cells | after the words' compare, ELT's tag and the car's tag tested for a symbol with position (`cmpl $5; je; mov; and; cmp; jne`, 6 a cell) (`lisp_eq`, `src/lisp/primitives/values.rs:402`) | the flag `cmpb symbols_with_pos_enabled; je` (2 a cell) (`G/lisp.h:1356`) | +12 | (b), recorded (round 467): "lisp_eq tests the tags before the flag"; the tag tests' `mov; and; cmp` form shown as Q7's; GNU's order reads its flag as one byte of `globals`, Emaxx's flag is three dependent loads behind the interpreter (1.3 item 1), and GNU's order was measured dearer on every cell (round 467's aea0267c and 90625f91) |
| D5 the quit check | the interpreter's pointer reloaded from its slot (+1) | `cmpq Vquit_flag` reads a global (`G/lisp.h:3945`) | +1 | (b), recorded (round 467): "direct_native_delq keeps the interpreter in a stack slot" |
| D6 the regrow | q loaded, doubled and stored, the count copied before `sar` (+2) | `shlq $1` in the slot | +2 | (b), shown: lisp.h 5911's chained form written as `q = max; n = max >> USHRT_WIDTH` (bin/s470c) gives the same code instruction for instruction |
| D7 the exit | a `jmp` to the epilogue and an executed `nopl` | `mov; test; jne` | +2 | (b), unshown (a `jmp` 1 and a pad 1) |

Sum: -1 + 4 + 4 + 12 + 1 + 2 + 2 = +24.  The cells' speculated
`mov 0x10(%rsp); mov (%rax)` (round 467's +1 a cell against the base)
pair with GCC's `lea` and ELT's move here and are no excess over GNU's.

#### `member`: +6.1 (`member`'s entry 14, native_memq 99, against Fmember 22, Fmemq 85)

`direct_native_member` (`rt:4109`) and `native_memq` (`rt:6340`); two
mismatching cells, a match, one quit check and regrow.  Round 467's
listing and account (its log, section 12) instruction for instruction.

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| M1 the entry | ACTIVE_CALL's three, eq_comparable_value's tag test, the call (14) | Fmember's `endbr64`, six pushes made before its tag test and undone for the tail jump to Fmemq (22) (`G/fns.c:1899-1912`) | -8 | bound 3 within it; credit |
| M2 frame | | `endbr64` (`G/fns.c:1914`) | -1 | credit |
| M3 the setup | the active record spilled (1), LIST moved (1), a hoisted constant spilled (+1), the Brent power and the count in slots (+1) | one more move for the tortoise (-1) | +3 | (a) S20 (measured: it removes 6 here, the record, LIST, the constant and the Brent words kept in registers, so that the setup ends 3 under GNU's) |
| M4 the cells | the words first, then the flag's read only on a mismatch (`native_eq_word`, `rt:6039`) | the flag first on every cell | -3 | credit (recorded, round 467: "native_eq_word compares the words before the flag"); S20 removes 2 more (one load fewer a mismatching cell, the record in `%rdi`) |
| M5 the steps, consp tests and regrow | the consp test as `mov; and; cmp` (+1 twice), q loaded, doubled and stored (+2), the count through a register (+1), the `jmp` back (+1), two executed `nopl` | `lea; test; jne`, `add %r8,%r8` | +8 | (a) S20 the regrow's 3 (measured); (b), shown, the consp form 2 (Q7's check); (b), unshown, the `jmp` 1 and the two pads 2 |
| M6 the quit check | `runtime_maybe_quit` (`rt:7031`) in line: ACTIVE_CALL read again (`mov %fs; test; je`), the interpreter and the environment loaded, the state, the element's tag kept across it (`mov` twice), the count `decq` (15) | `cmpq Vquit_flag; je; movzbl pending_signals; test; je; sub; test; jg` (8) (`G/lisp.h:3945`, 5905-5914) | +7 | (a) S20: Fmemq's maybe_quit on the record native_memq holds, as `delq_body`'s reads the interpreter it holds (D5); measured 7 (bin/s470b) |

Sum: -8 - 1 + 3 - 3 + 8 + 7 = +6.  S20 (bin/s470b; the insdiff of
native_memq, the base against it) removes 19: the setup 6, the cells'
flag read 2, the quit check 7, the regrow 3 and the exit's move 1; the
walk is then 80 against Fmemq's 85 and the probe 11.9 under GNU's.

#### `point`: +12.1 (direct_native_point 18, against Fpoint 6)

`direct_native_point` (`rt:3955`), `native_context_entry` (`rt:3950`)
and `point` (`src/lisp/primitives/dispatch/buffer_edit.rs:3838`).

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| P1 the context | ACTIVE_CALL's `test; je`, the record's pointer and the state (ACTIVE_CALL's load pairs with current_thread's) | `endbr64` (`G/editfns.c:192`) | +3 | bound |
| P2 the buffer state's borrow test | `movabs; cmp; jae` of the RefCell's flag | none | +3 | (c) A3.6, covered by 5.7's +3 |
| P3 make_int's range test | `movabs; add; shr $0x3e; jne` (`Value::Integer`) | XSETFASTINT, none (`G/editfns.c:194`, `G/lisp.h:1341`, 1226) | +4 | (a) S25 |
| P4 the frame | `push %rax; pop %rcx` | none | +2 | (c) A3.6: the borrow test's panic call (P2) and make_int's bignum call (P3) are not tail calls; after S25 the panic call alone keeps it, and it goes with A3.6's RefCell test; not covered by 5.7's +3 as written (5.6's three instructions) |

Sum: 3 + 3 + 4 + 2 = +12.

#### The (a) pieces as stages

Each stage is behaviour-neutral but S21, which records the frame
before an arity error signals, as funcall_subr does, where the arm now
declines to the full path, and S25 at its bound, which signals
buffer_overflow's error where a text now grows past BUF_BYTES_MAX (no
allocation reaches it); each is validated and measured as S11 to S19
were; 4.1 applies.  By the excess they remove (summed over the
probes; "measured" is a scratch build of bf6822fe with the stage's
change alone or with one other in another probe's code, not
committed): S20 (19, measured), S21 (14, est.), S22 (8, measured), S23
(6, measured), S24 (4, est.; none removed, round 476, a trade
recorded by name), S25 (4, measured; removed, round 477), S26 (2,
measured, `funcall` only).  No stage adds a
static, cache, table, tag or fast path.

##### S20. Fmemq's maybe_quit on the record it holds (`member`: M3, M4, M5, M6 and the exit's move)

- **GNU's form**: FOR_EACH_TAIL's maybe_quit in Fmemq
  (`G/lisp.h:5905-5914`, 3942-3946) reads Vquit_flag and
  pending_signals in line and calls probably_quit only when one is set.
- **What moves**: `native_memq` (`rt:6340`) runs the quit check as
  `delq_body`'s walk does (`collections.rs:244`): the interpreter's
  maybe_quit through the `active` record the walk already holds, its
  error remembered through that record, where it now calls
  `runtime_maybe_quit` (`rt:7031`), the link table's helper for native
  code, which finds the record again through ACTIVE_CALL.  The other
  walks that hold the record and call the helper (`rt:5903`, 6132,
  6243) are read for the same change and measured.
- **Files**: `rt`.
- **Risks**: a quit or a pending signal at the check (the debugger runs
  Lisp, which may switch threads: the record's pointers are read again
  after it, S-DERIVED); the error's path, `remember_helper_error` with
  the held record, as the helper's; `inhibit-quit`.
- **Tests**: round 467's guard (72abb3b2) and its rows of a quit pending
  at the call (lists of 3 and 100, one under `inhibit-quit`) and of a
  TESTFN setting `quit-flag`; rows for each other walk changed; against
  GNU, plain and under EMAXX_GC_VERIFY=1.
- **Expected**: `member` 167.2 to 148.1 (measured, bin/s470b; 11.9 under
  GNU's 160.0).

##### S21. The subr arm in funcall_subr's form (`funcall-subr`: S10, S11, S12)

- **GNU's form**: Ffuncall records the frame (`G/eval.c:3086`) before
  funcall_general reaches funcall_subr (3136-3192), which tests the count
  against min_args and max_args once (3139-3147), switches on max_args
  to `subr->function.aN` (3156-3176) or calls `aMANY` (3183-3184), and
  signals wrong-number-of-arguments or invalid-function from inside the
  frame (3187-3193); Ffuncall then reads its record at `count` for
  debug-on-exit and pops it (3096-3098).
- **What moves**: `invoke_plain_builtin_funcall` (`rt:4969`) tests the
  count once, after `enter_plain_native_funcall`, as funcall_subr does,
  and signals the arity errors from the frame where it now declines
  before the record and tests the count again after it; the call
  switches on the maximum to the fixed target, with no convention word,
  as funcall_subr's switch; the exit reads the record at the depth the
  record was made at, as specpdl_ref_to_ptr (count), its index test
  kept, and pops it by `truncate_backtrace_frames` as today (not
  `leave_innermost_funcall`, whose debug assertion, `variables.rs:3425-
  3429`, would then be made of every subr's return: today's exit
  tolerates frames left above the record, which `truncate_backtrace_frames`
  drops, `variables.rs:3485-3504`, a frame a signalling byte op leaves
  among them), and returns the word with no `Result` when the record is
  not marked,
  the debugger's path out of line as Ffuncall's call_debugger.  The
  native arm (`invoke_plain_native_funcall`, `rt:4911`) shares the exit
  and takes the same.
- **Files**: `rt`; `src/lisp/eval/variables.rs` (only if the record's
  read at an index needs a reader of its own).
- **Risks**: the frames `backtrace-frames` and the debugger see at an
  arity error (GNU's frame is recorded when it signals); special forms
  (invalid-function) and `backtrace-eval` (its exclusion stays, S6);
  MANY subrs and those of more than eight; a marked record (debug on
  exit); frames left above the record at the subr's return, which the
  exit keeps tolerating as today (above); every other declined case
  unchanged.  Not behaviour-neutral by design at an arity error: the
  frame is recorded when it signals, as GNU's; the guard shows GNU's
  frames.
- **Tests**: round 461's guard (50b4a574); a guard first of wrong counts
  to subrs of each shape (fixed with optionals, MANY, above eight) and to
  special forms from native `funcall`, of a subr that runs byte code which
  signals and is caught inside the subr, with `debug-on-error` and the
  frames at the signal, and of `backtrace-debug` marking the frame;
  against GNU, plain and under EMAXX_GC_VERIFY=1.
- **Expected** (est.): `funcall-subr` 217.2 to about 203 (S10 8, S11 2
  and S12 4 fewer: the `Result` 3 and `.last()`'s length and empty test
  3 against the index test 2; the address and truncate's compare stay,
  less what the error's path costs in registers);
  `funcall-native` not above 201.

##### S22. The byte-code arm ends the call as Rust's Ffuncall does (`funcall`: F3's 2, F13's 3, F14's 2, F16)

- **GNU's form**: Ffuncall reads its record at `count` as soon as
  funcall_general returns, for debug-on-exit, and pops it
  (`G/eval.c:3093-3098`): no join of results, no test of the record's
  index.
- **What moves**: `invoke_plain_bytecode_funcall` (`rt:5048`) calls
  `funcall_closure_recorded` (`vm.rs:4556`) with the depth its record was
  made at, the path Rust's Ffuncall takes: the call is ended inside
  `run_entered_then`'s returned arm by `RecordedCall`
  (`vm.rs:4800-4825`), whose `leave_returned_funcall` reads the record
  unchecked, where the arm now joins the two `Result`s
  (`rt:5076-5079`) and calls `leave_innermost_funcall`'s checked read.
  Nothing is added.  What it removes (the insdiff of bin/s470c's arm
  against the base's): F13's saves 3, F14's reloads 2, F16's 3 and F3's
  reload after the call 2, less an environment spill and an executed
  pad: 8.  F15's `xor; test; je` stays.
- **With F14**: `RecordedCall`'s unchecked read rests on
  `run_entered_then`'s compare (its SAFETY comment, `vm.rs:4808`), which
  stays (F14, (b)); the two go together.
- **Files**: `rt`.
- **Risks**: a marked record (debug on exit) and the exit debugger's
  error; a call whose program does not take its count
  (`funcall_closure_otherwise`, `leave_recorded_call`); the frames at a
  signal from the callee.
- **Tests**: round 461's guard (50b4a574), with `backtrace-debug`
  marking a native caller's frame, against GNU, plain and under
  EMAXX_GC_VERIFY=1; and a row of a lexical byte-code function that
  returns with a binding left (`make-byte-code` of the bytes 192 25 194
  135 and the constants `[2 zz-v r]`, the compiler emitting none) from
  native `funcall`, `funcall`, `apply` and `mapcar`, which expects no
  value: GNU crashes on it (`G/bytecode.c:882-915`, 1773-1777;
  `G/eval.c:3251-3252`, 3098), so the row asserts only that Emaxx
  neither aborts nor trips a debug assertion and that the call
  returns.
- **Expected**: `funcall` 351.1 to about 343 (bin/s470c with S26:
  341.1; the arm 129 to 119, of which S26's 2).

Withdrawn: the return's test (F14) as a stage.  GNU's Breturn at the
entry frame goes to `exit` (`G/bytecode.c:882-915`), which restores
`bc->fp` and returns TOP (1773-1777) with no unbind, funcall_lambda's
call of a lexical program is a tail call (`G/eval.c:3251-3252`), and
Ffuncall then reads the record at `count` and drops the specpdl's top
entry (3096-3098), which for such a program is the binding, unrestored,
leaving the call's record above.  In this session GNU crashes on it
(`make-byte-code` of `192 25 194 135`, constants `[2 zz-v r]`: a
`varbind` with no `unbind`; scratch r470/fix lb3.el and lb4.el: "free():
invalid pointer", or an abort) where the base answers `r` with the
binding undone (`finish_returned`).  GNU has no answer to match, and
the readers that rest on the compare would not stay sound without it
(the debug assertions of `leave_innermost_funcall` and
`leave_returned_funcall`, `variables.rs:3425-3429`, 3445-3449, which
the gate profile checks, and the SAFETY comments of
`variables.rs:3457-3459` and `vm.rs:4808`).  S22's row for such a
program asserts only that Emaxx neither aborts nor trips an assertion
and that the call returns; it expects no value, GNU's being a crash.

##### S23. `quo` in line in its entry (`quo`: Q4, Q5)

- **GNU's form**: native code calls Fquo through its freloc slot
  (`G/comp.c`), Fquo's own body with nothing between; Fquo tail-calls
  arith_driver (`G/data.c:3346`).
- **What moves**: `#[inline(always)]` on `quo` (`numeric.rs:239`), as
  `delq_body` has it (round 467): its body in line in
  `direct_native_quo`, where LLVM calls it, and its test of no argument
  folded under the entry's count test.  Round 465 refused the hint
  because it broke abi.rs's
  `each_subr_carries_the_constant_entry_of_its_name` on the gate profile
  (for `zlib-available-p`); at bf6822fe, after S19's union, the hint
  alone passes abi.rs's eight tests on the gate profile (scratch,
  `cargo test --profile gate --lib native_comp::abi`).
- **Files**: `src/lisp/primitives/dispatch/numeric.rs`.
- **Risks**: abi.rs on the gate profile at landing (its codegen units
  move with any change); text size; the arm's own call of `quo`.
- **Tests**: round 465's guard (238ead58) and rows, plain and under
  EMAXX_GC_VERIFY=1; abi.rs on the gate profile.
- **Expected**: `quo` 175.1 to 169.1 (measured, bin/s470a: the entry 43
  against 19 and 30); left: Q4' and the (b) pieces.

##### S24. One Ffuncall path for native code (`funcall`: F9's 4)

- **GNU's form**: Ffuncall (`G/eval.c:3067-3101`) takes every case where
  it meets it (maybe_quit's probably_quit, the depth's signal, maybe_gc's
  collection, do_debug_on_call, funcall_general's indirect_function,
  autoload and errors, 3035-3064), and records the frame once, before
  funcall_general; no case leaves for another implementation of
  Ffuncall.
- **What moves**: the plain arms stop declining after their entry: the
  cases they hand to `invoke_native_funcall` (`rt:5134`) with nothing
  changed are taken where Ffuncall takes them, the record made once in
  `direct_native_funcall` before the dispatch, so that the byte-code
  arm's `Option` (3) and the function passed for its record (1) go.  The
  subr arm, in line, has neither (funcall-subr's pieces hold none S24
  removes).
- **Files**: `rt`.
- **Risks**: large: S11's structure revisited (S11 kept the decline so
  that a declined call leaves nothing changed for the full path); the
  full path's work (`begin_funcall`, the evaluator's funcall_lambda for
  an interpreted closure, the debugger) under the native entry;
  S-DERIVED across every call that runs Lisp; a collection inside the
  entry.  A design round before any code; a case the native entry
  cannot take as Ffuncall does without a mechanism of its own makes the
  4 a deviation by name.
- **Tests**: S11's guards and S21's and S22's.
- **Expected** (est.): `funcall` 4 fewer.  **Result** (round 476): none
  fewer; the 4 are recorded by name, a trade, "the native arms'
  decline kept" (S24's result, below).

###### S24's design (round 475)

Written on 27 December 2026 in round 475, from reading 261990ea (`rt`
lines are its own; the base release bin/b475a, eac8d1c7's, runs the
same `rt`) and b475a's listings of `direct_native_funcall` and
`invoke_plain_bytecode_funcall`; GNU's lines are 636f166c's.  One
measurement: probes.sh's `native-funcall` on b475a, 380.1 a unit
(direct_native_funcall 58, the byte-code arm 121, run_verified 143),
round 473's path.

**The inventory.**  A grep of every `None` and every call of
`invoke_native_funcall` in `rt:4436-5535` finds six returns of None by
which the plain path hands a call to the full path with nothing
changed (`rt:4939`, 4970, 5005, 5096, 5102, 5225), the three calls that
take them (Ffuncall's entry, `rt:4449`; Fapply, `rt:5452`; the subrs
that call Ffuncall, `rt:5532`), and three returns of None by which the
full path hands a call on: `rt:5291` and 5306, which no call takes (the
count is at least one; `decode_live` is `Ok` always, `rt:7701-7703`),
and 5313, debug-on-next-call, which goes from Ffuncall's entry and
from the subrs to funcall's own subr, Rust's Ffuncall (`rt:4450-4452`,
5533), and from Fapply through `invoke_native_apply`'s None to
`apply`'s own subr entry (`rt:4491-4492`, `invoke_subr_entry`
`rt:3382`), Rust's Fapply, which spreads the list again and calls
Rust's Ffuncall.  The six returns carry twenty
conditions:

| | Condition (`rt`) | GNU (`G/eval.c`) |
|---|---|---|
| C1 | the cell holds a symbol, an alias (4939) | 3035-3037 indirect_function, then the same dispatch |
| C2 | the cell is void, or the function is nil or t (4939) | 3047-3048 void-function, inside the frame |
| C3 | a list `(lambda ...)` (4939) | 3054-3055 funcall_lambda (3236-3244, 3337) |
| C4 | a list `(autoload ...)` (4939) | 3056-3061 Fautoload_do_load, then again from 3035 |
| C5 | any other word that is not vectorlike: a list of another car (a macro), a number, a string (4939) | 3049-3053, 3062-3063 invalid-function, inside the frame |
| C6 | a vectorlike neither PVEC_SUBR nor PVEC_CLOSURE: a module function; a symbol with position; a vector, a record (4970) | a module function: 3043-3044 funcall_lambda (3261-3262, funcall_module); a symbol with position while `symbols-with-pos-enabled` is non-nil: SYMBOLP (`G/lisp.h:1114-1118`) and XSYMBOL's bare symbol (1158-1166) make 3035-3037 read that symbol's cell and the call is made; with it nil, and for the rest, 3049-3050 invalid-function |
| C7 | a dynamic native function (5005) | 3039, 3042 funcall_lambda (3265-3269, its binding, 3343) |
| C8 | a native function of fixed maximum 7 or 8, past the register counts' six (5005; `native_functions.rs:191-203`) | 3148-3176 funcall_subr's switch, a7 and a8 |
| C9 | a native function given a count outside its arity (5005) | 3187-3193 wrong-number-of-arguments, inside the frame |
| C10 | a native function with no target, an image's before its relocation (5005) | none: no Lisp runs before the loader sets it (`loader.rs:1834`) |
| C11 | quit-flag set (the gate) or a signal pending, PENDING_SIGNALS (5005, 5102, 5225; `core.rs:2788-2789`) | 3076 maybe_quit, probably_quit before the record |
| C12 | the depth at max-lisp-eval-depth (the gate) | 3078-3084, the signal before the record |
| C13 | the depth past the C stack's safe depth (the gate) | none: an overflow is handle_sigsegv's (`G/sysdep.c:1926`) |
| C14 | debug-on-next-call (the gate) | 3090-3091 do_debug_on_call, after the record and maybe_gc |
| C15 | a termination pending (the gate) | none (Emaxx's EmacsTermination) |
| C16 | the dev profiler, EMAXX_PROFILE (the gate) | none |
| C17 | Edebug may be entered (`core.rs:2790`) | none: A2.3's capture (F5) |
| C18 | a collection due (5005, 5102, 5225) | 3088 maybe_gc, after the record |
| C19 | `backtrace-eval` (5096) | 3156-3176 funcall_subr's switch, as any subr |
| C20 | an interpreted closure (5225) | 3245-3259 funcall_lambda, its binding, 3350 Fprogn |

The gate is `call_depth_gate` (`core.rs:2828-2841`).  Not a hand-on
to the full path: `funcall`'s count test (`rt:4440`, recorded in round
461) sends a call of no word to funcall's own subr; it stays.

**Each case on one path** (form A, GNU's order).  In
`direct_native_funcall`, after the count test and ACTIVE_CALL: (1) the
gate, `plain_bcall_entry` and the collection test, read only and once,
where each arm reads them now (`rt:5001-5003`, 5099-5100, 5221-5223);
(2) when it holds, the record in line (`enter_plain_native_funcall`,
`variables.rs:3395-3405`: the depth's increment and the frame, 3078 and
3086); when it fails, the cold entry, out of line, made of
`invoke_native_funcall`'s entry (`rt:5316-5337`), which answers
`Option<usize>`: the record's index, or None with the error remembered,
for which `direct_native_funcall` answers 0 (an index can be 0, a
backtrace starting empty, `eval.rs:8582`; the `Option` is tested only on
the cold route, after the cold call, as GNU's signal never returns to
Ffuncall); (3) funcall_general in line after the record:
`plain_native_funcall`'s cell read and header tests (`rt:4930-4972`), a
native function, a C subr or a closure to its arm, given the record's
index, every other word to the cold general, out of line, made of
`invoke_native_funcall`'s dispatch and exit (`rt:5338-5404`), given what
the dispatch read and the index; (4) the exit: the native and subr arms'
`leave_plain_native_funcall` (`rt:5035-5047`), the byte-code arm's S22
exit (`funcall_closure_recorded`), the cold general's own
(`rt:5375-5404`).  The arms test nothing on the way in and record
nothing; none answers None.  Fapply's and the subrs' calls
(`rt:5451-5452`, 5531-5534) are the same path, their fallbacks to the
full path, to funcall's subr and, for Fapply, to `apply`'s own subr
entry gone (Fapply's own None, for a list that is not proper or a
dynamic native function's padding, stays: below, outside S24).

- C11, C12, C13: the cold entry's begin_funcall (`core.rs:1896-1907`):
  maybe_quit, the depth's increment and test, the C stack's test,
  before the record, as Ffuncall's 3076-3084.  A quit's signal or
  throw, its debugger, excessive-lisp-nesting (signal_or_quit at the
  depth reached, then the depth back) or the overflow's exit leave no
  frame and the depth as it was; the error is remembered and the entry
  answers 0, as `rt:5316-5319` does now.
- C14, C17, C18: the cold entry after begin_funcall: the record, the
  capture (`rt:5330`, C17, A2.3's), maybe_gc's collection through the
  trampoline (`rt:5335-5337`, C18: Ffuncall's 3088, inside the frame),
  then `debug_on_call_entry` (`core.rs:1769-1800`, C14: the flag
  cleared, the frame marked, the debugger with `(lambda)`, 3090-3091
  and 331-336).  The debugger's signal or throw is settled by
  signal_or_quit with the frame on the backtrace, then the frame's and
  the depth's pop, then the error remembered and 0.  C14 no longer goes
  on (`rt:5312-5314`) to Rust's Ffuncall through funcall's subr
  (`rt:4450-4452`, 5533) or, from Fapply, to Rust's Fapply through
  `apply`'s own subr entry (`rt:4491-4492`); round 461's dnc-apply rows
  check that route.
- C15, C16: the cold entry, then the in-line dispatch: the full path
  tests neither for a native function, a subr or byte code, and
  funcall_body tests both for the rest (`core.rs:2207-2221`), which the
  cold general reaches as now.
- C1 to C6, C20, and the native arm's C7 to C10: the cold general, after
  the record, maybe_gc and do_debug_on_call, given what the dispatch
  read (FUN: the cell's content, or the function itself) and the
  record's index.  It reads the original function, which GNU's signals
  and the autoload's load name (original_fun), from the record at the
  index (the frame holds it), so no register carries it.  It reads no
  cell again: nothing runs between the dispatch's read and the cold
  general, and funcall_general reads the cell once (3036); the full
  path's second read (`rt:5338-5344`) goes.  Then funcall_general's rest
  on FUN, with the full path's pieces (`rt:5338-5374`): a non-nil symbol
  (C1, and C6's symbol with position while `symbols-with-pos-enabled` is
  non-nil, by its bare symbol) walked from there, indirect_function's
  walk (3037, `direct_funcall_target`'s walk started from FUN), what it
  finds taken as below; nil, void-function with the original function
  (3047-3048), not the symbol the walk started from (the evaluator's
  walk names that one, `bindings.rs:884-886`, 904-906, so started from
  FUN it would answer `(void-function b)` for `a` aliased to a void `b`
  where GNU answers `(void-function a)`; the cold general signals with
  the original function itself); a subr, byte code, or a native
  function of C8, C9 or C10,
  `target.invoke` (C8's call, C9's signal); a dynamic native function
  (C7), an interpreted closure (C20), a lambda list (C3) or a module
  function (C6), funcall_body given FUN, as funcall_lambda is given
  `fun` (3044, 3055); an autoload (C4), funcall_body given the original
  function, whose evaluator loads it and reads the cell again, GNU's own
  retry (3058-3060); anything else (C5, C6's other vectorlikes),
  invalid-function with the original function (3049-3053, 3062-3063).
  The full path makes C2's and C5's signals through funcall_body's
  evaluator now; the cold general makes them itself, in GNU's words, and
  the guard's rows of their frames at the signal check them.  A signal
  is settled by signal_or_quit where it is raised, the frame recorded
  (handler-bind and the debugger see it, as GNU's signal_or_quit runs
  before unwind_to_catch pops it), and one that reaches the cold general
  unsettled is settled there, the box marking a settled one
  (`rt:5377-5378`, 5391); a throw passes; then the pop, the depth, the
  error remembered and 0 (`rt:5394-5404`).
- C19: no case.  The full path captures no context for
  `backtrace-eval` (`rt:5330` passes no name, and
  `capture_current_backtrace_context` answers at once unless Edebug is
  entered, `variables.rs:3228-3233`), and the arm declines whenever
  Edebug may be entered, so both routes run it with no context captured
  (`backtrace_frame_context`'s fallback, `variables.rs:3762-3776`): the
  exclusion (`rt:5095-5097`) is dead, and the subr arm takes
  `backtrace-eval` as funcall_subr does.
- C10: no Lisp call reaches it; the cold general takes it as now.
- A collection inside the entry: only in the cold entry, after the
  record, through the trampoline, which spills the callee-saved
  registers so that the conservative scan sees the words the native
  frames hold (`rt:760-781`); the record holds the function and the
  arguments' address (the caller's array, on the scanned stack); the
  dispatch reads the cell after it, in GNU's order (3088, then 3035),
  so nothing read from the cell is held across it.
- S-DERIVED: every call that runs Lisp (a quit's debugger, the
  collection's hooks, do_debug_on_call's debugger, the callee, the cold
  general's funcall_body) is followed by references made again from
  ACTIVE's pointers, one for each statement, as `invoke_native_funcall`
  makes them now.

No case needs a mechanism GNU lacks: each is taken after the one record
by functions that exist (begin_funcall, the capture, the trampoline,
do_debug_on_call, `direct_funcall_target`, `target.invoke`,
funcall_body, signal_or_quit).  C13, C15, C16 and C17 are Emaxx's
existing mechanisms, taken where the full path takes them now.  No
static, cache, table, thread-local, tag or fast path is added, and no
deviation is named for a mechanism.

**What goes and what comes**, by b475a's listing of `funcall`'s path
(direct_native_funcall 58, the arm 121, run_verified as 5.8's R1-R6):

| Piece | Where (b475a) | On `funcall` |
|---|---|---|
| the `Option`: the arm's `mov $0x1,%eax`, the caller's `test $0x1,%al; je` | bbe93d; ba5f4c-ba5f4e | -3 |
| the function passed for the arm's record, `mov %r15,%rsi` (C20's call of the cold general passes the closure, the arm's FUN, and the index; the original function is read from the record) | ba5f3a | -1 |
| the `jmp` after the `je` (round 472's) | ba5f50 | -1 |
| the record's index passed in the function's place | | +1 |
| the index moved to a callee-saved register across run_verified, where the arm's record loads the length into one (`mov (%rax),%rbp`) | bbe45d | +1 |
| the frame's offset made again for the exit's reads (`mov %rbp,%r15; shl $0x5,%r15`, now the record's, in direct_native_funcall) | bbe477-bbe47a | +2 |
| the entry tests (less `is_bytecode`) and the record, from the arm to direct_native_funcall before the dispatch | bbe3e6-bbe44a, bbe44c-bbe49f | 0 |
| `is_bytecode`, now the branch to C20's cold call | bbe3d1-bbe3e4 | 0 |
| off the path: the full path's call and funcall's subr's for a count of one or more (ba5f84-ba5fad), `invoke_native_funcall`'s None (`rt:5312-5314`), the native and subr arms' own copies of the tests and the record, `backtrace-eval`'s test; and, coming, the cold entry and the cold general, made of `invoke_native_funcall` | | 0 |

By reading, `funcall` -1.  The index is the price of S22's exit inside
the out-of-line arm (`RecordedCall` reads the record at the index,
resting on `run_entered_then`'s compare), which the plan's estimate
left out: the arm making the index from the backtrace's length costs 5,
and the exit moved back to direct_native_funcall undoes S22 (F13's
saves and F16's index test, 6).  The call cannot become a tail call,
which would take the return's join with it: direct_native_funcall is
`extern "C"` under panic=unwind, and its listing holds the
abort-on-unwind landing pad (ba63e0, panic_cannot_unwind), so the arm's
call is an invoke.  The nearest built form, round 473's form E (the
arm's tests decided before its call, no `Option`, the record kept in
the arm), read -4 and measured +0.9 (the tests' padding in the
dispatch, the word moved to `%r12` and back).

| Probe (base) | By reading | Range |
|---|---|---|
| `funcall` (342.2, h473d; `native-funcall` 380.1) | -1 | -2 to +4 |
| `funcall-subr` (191.1) | -2: `backtrace-eval`'s `cmp; je` (ba5f52-ba5f59) | -4 to 0 (judgment) |
| `funcall-native` (188.1) | 0 | -2 to +2 (judgment) |
| `apply` of byte code (553.1) | -1 (the arm's pieces as `funcall`'s, Fapply's dispatch in line) | -2 to +4 |
| `mapcar` of byte code (4,656.9; ten calls a unit) | -10 a unit | -20 to +75 |
| `maphash` of byte code (3,076.1; ten calls a unit) | -20 a unit: as `mapcar`, and round 472's `jmp` past the subr arm's tests, which come before the dispatch, may go | -30 to +30 |
| `native-mapcar-nat`, `native-maphash-nat`, `native-apply-nat` (3,048.4, 1,396.1, 424.1) | 0 | -10 to +30 a unit: the stage's risk, the in-line Ffuncall in mapcar1, Fmaphash and Fapply's entry changing shape (one copy of the tests and the record before the dispatch, in place of one in each in-line arm) |
| every other native probe | 0 | within 0.5 |

The readings count each moved instruction on each probe's path in
b475a's listings and in the per-element pieces of rounds 472 and 473.
A range is the reading, down by 1 a call, and up by the departure from
its reading of the nearest form built on the same path (round 473):
on `funcall`'s and `apply`'s byte-code path form E, which read -4 and
measured +0.9 on `funcall` (+4.9) and +1.0 on `apply`; in mapcar1 and
Fmaphash form E again, which read about -4 a call and measured +4.5
and +1.0 an element over its head (about +8.5 and +5 an element,
mapcar1's from a third in-line copy of the tests that form A does not
make, so that end is the method's bound, not an expectation); on the
natively compiled callees forms C, D and E's measured changes (+30.1,
+10.0, -9.9 a unit).  No built form moved the in-line subr and native
arms' tests or record, so `funcall-subr`'s and `funcall-native`'s
ranges are judgment, 2 either way.  Outside the ranges: the record
shared before the dispatch is the native arm's, with the spills its
exit after a C call needs (ba5e96 `mov %esi,0x2c(%rsp)`, ba5eb2
`mov %r8,0x8(%rsp)`, ba5ee4 `mov %rdx,0x20(%rsp)`, ba5f02
`mov %rcx,0x70(%rsp)`), which LLVM may place at the shared record and
so on the byte-code path too, up to 4 more there.  S24 may not lower
`funcall`.

**The stage.**  One stage, one round, its commits in this order: the
guard (a Test commit); form A in one commit (the arms' contract changes
for the three callers at once); `backtrace-eval`'s dead exclusion in its
own commit, measured apart (`funcall-subr`); between the two,
`backtrace-eval` goes to the cold general, as the full path takes it
now.  Form A, GNU's order, is S24's form: it lands if it meets the
condition and costs no more than form R on any probe.  Beside it the
round builds form R only to measure it, not committed: the tests once
before the dispatch, each arm keeping its record (the function passed, its own
index), no arm declining (C7 to C10 and C20 taken after the arm's record
by the cold general, C1 to C6 by the cold general with its own record):
by reading `funcall` -4 (the `Option` and the `jmp`), no index passed,
but not GNU's order (Ffuncall records before funcall_general).  If form
A fails the condition, or costs more than form R, the round reports both
forms' listings and figures and lands nothing of them; the choice is the
landing side's. Form R could then land only as a trade the landing side
decides, its order a deviation named by 5.9's rules (such as "the record
after funcall_general's dispatch"), never as the stage's default; if
nothing lands, the 4 are recorded under 5.8's name 7 ("LLVM's code of
GNU's form, shown") with form A's listing, and `funcall`'s final code is
S26's.  Files: `rt` (`direct_native_funcall`, `plain_native_funcall`,
the three arms, `invoke_native_funcall` made into the cold entry and the
cold general, `invoke_native_apply`, `native_funcall_in_subr`);
`src/lisp/eval/core.rs` only if begin_funcall needs a form that leaves
the depth's increment to the record.  Risks: the in-line Ffuncall's
layout in mapcar1, Fmaphash and Fapply (the three natively compiled
callees); C14's new path (the frames and the debugger's arguments,
do_debug_on_call's mark, its debugger signalling or throwing); the
depth's balance on every error path (no change before the record, the
pop after it); the record's growth (`write_backtrace_frame`'s, at
capacity) before the dispatch; S-DERIVED after each cold call; the
native arm's spills placed at the shared record (above).  The stage also
corrects what form A makes false: `leave_marked_native_funcall`'s
comment (`rt:5050-5051`, "the plain arms decline while
debug-on-next-call is set"), `plain_bcall_entry`'s (`core.rs:2779-2780`)
and the subr arm's on `backtrace-eval` (`rt:5085-5087`); C14's frame
becomes the native shape every other native call records, where
`funcall_unnamed` records a borrowed one (`core.rs:1692`); and its entry
records that S6 leaves 5.8's (c) list and 5.9's A2.3 list.  It measures
every native probe of 5.1 and 5.8, probes.sh with its three natively
compiled callees, and startup, for form A, form R and the base in one
session, and `funcall`'s path piece by piece against 5.8's table.  S26
then changes one collection test where it now changes three.

**The guard.**  Rows that pin a case against GNU already:

| Cases | Rows |
|---|---|
| C1 to C5 (aliases, void, nil, a lambda list, an autoload, a macro), C7, C14, C20 | round 461's 50b4a574: native `funcall`, `apply`, `mapcar`, `maphash` and `plist-member` of a native function (fixed, MANY, dynamic), a subr, `if`, byte code, an interpreted closure, aliases of each and of an alias, an autoload, a macro, void, the objects, a lambda list and nil, the frames read inside each callee, each with debug-on-next-call (the debugger's arguments at the call and the exit); an error is printed as `(caught ...)`, with no frames |
| C20's signal and throw | round 459's 9823a6a8 (`native_byte_compiled_and_interpreted_calls_take_each_subr_s_own_path`): interpreted closures that signal, throw, collect and read the frames, by native `apply` and `mapcar` |
| C9, the special forms | round 472's 030abae8: wrong counts to subrs of each shape, to native functions of two, of `&rest` and of nine arguments, and to special forms, the frames at the signal, `backtrace-debug`'s marks, 500 rounds under max-lisp-eval-depth 200 |
| the byte-code arm's ends | round 473's e0284a38: returns, signals, throws, marks, optional and `&rest` arguments, wrong counts, dynamic binding, 500 rounds; the row of a function that leaves a binding (Emaxx alone) |
| the count | round 461's 7807f563 and 341fc7c0 |

Missing, to be the stage's guard (against GNU, plain and under
EMAXX_GC_VERIFY=1, from native `funcall`, `apply` and `mapcar`): C8,
native functions of seven and eight fixed arguments, each count; C6, a
vector, a record and a symbol with position as the function, the last
with `symbols-with-pos-enabled` nil and t (invalid-function, or the
bare symbol's function called), the frames at the signal; C2, C3, C5,
C20, `handler-bind`'s frames at the signal for void (a symbol, t, an
alias to a void symbol, whose data is the alias, GNU's original_fun),
invalid-function (a number, a string, a list whose car is no symbol, a
malformed lambda list) and an interpreted closure that signals, throws,
is given a wrong count and marks its frame with `backtrace-debug`, and
a dynamic native function given a wrong count (the error's data GNU's
`fun`), the cases whose record moves from `rt:5328` to the in-line
record; C11, `quit-flag` set
under `inhibit-quit` before a native funcall made with `inhibit-quit`
nil (the quit, and no frame of the callee at `debug-on-quit`'s
debugger), and `throw-on-input`'s throw; C12, a recursion through
native `funcall` to max-lisp-eval-depth (excessive-lisp-nesting, a
`handler-bind` handler's frames, the depth after); C18,
`gc-cons-threshold` small, so that maybe_gc collects at native funcalls
of a native function, a subr, byte code and an interpreted closure,
`post-gc-hook` reading `backtrace-frames` (GNU's frame recorded before
maybe_gc); C14, the debugger at the call signalling and throwing; C19,
native `funcall` of `backtrace-eval` at frames 0 and 1 and with a base,
over dynamic and interpreted lexical bindings (S21's guard has only its
wrong count); C17, the same rows with `edebug-entered` t, edebug
loaded.  C13, C15 and C16 have no row against GNU (an overflow, a
termination, the dev profiler) and C10 no call; their paths are the
full path's code, unchanged.

**S11's reasons.**  S11 kept the decline so that a declined call
leaves nothing changed for the full path, whose own begin_funcall and
record would otherwise count the call twice.  That holds only while a
second entry exists; form A has one.  The gate reads only, so the cold
entry is taken before anything changes, and the cold general is
entered after the one record and makes none.  S11's other conditions
are met: funcall_general's indirect_function and error cases reach the
same code with the same frame and depth; the frame written is the same
(`enter_plain_native_funcall` and `push_native_backtrace_frame` write
one shape, `variables.rs:3132-3139`, 3395-3405); the byte-code arm
stays out of line; S-DERIVED as above; a marked frame keeps its exits.
One is not kept as it was: debug-on-next-call leaves Rust's Ffuncall
for do_debug_on_call at GNU's 3090, which round 461's rows and the new
C14 rows check.  Round 472's "the subr arm's exit tests its record's
index" stays: a C-ABI subr runs between the record and the exit, with
no compare for an unchecked read to rest on, so form A's exit keeps it.

**Outside S24** (found by the round and its review; not S24's work).
Fapply's own None (a list that is not proper, `rt:5417`; a dynamic
native function's padding, `rt:5426-5433`) still sends native `apply`
to Rust's Fapply and Ffuncall (`rt:4491-4492`): a second Fapply, which
S24 keeps.  The context captured for `backtrace-eval` depends on the
entry: Rust's unnamed Ffuncall captures none (`core.rs:1693`), the
named entries and Bcall do (`core.rs:709`, 865, 1439, 2063;
`vm.rs:681`).

###### S24's result (round 476)

Written on 27 December 2026 in round 476, from both forms built on the
guard's commit f65d068d and measured against the base (bin/b476a,
eac8d1c7's release) and GNU's binary in one session, the minimal
environment, 100,000 and 300,000 iterations (the round's log,
m2/r476-log.md in the notes; form A bin/h476a, its diff
scratch/r476/formA-final.diff; form R bin/s476r, formR.diff; neither
committed).

**The forms.**  Form A is the design's, GNU's order: the gate,
`plain_bcall_entry` and the collection test read once, the record made
in line before the dispatch, in `direct_native_funcall` and in the
in-line Ffuncall of mapcar1, Fmaphash and Fapply's entry; the cold entry
and the cold general made of `invoke_native_funcall`; the arms given the
record's index, none answering None.  Form R, built only to measure:
the tests once before the dispatch, each arm keeping its record (the
function passed, its own index), none declining, the record after
funcall_general's dispatch.  Both take every case after one record; on
form A the 39 native cli_parity tests, the guard's three among them,
print GNU's answers, plain and under EMAXX_GC_VERIFY=1.

**The figures** (a unit; the native probes by run.sh's callgrind runs,
the last three rows by probes.sh):

| Probe | Base | Form A | Form R | GNU |
|---|---|---|---|---|
| `funcall` | 342.2 | 349.1 (+6.9) | 349.1 (+6.9) | 316.0 |
| `funcall-subr` | 191.2 | 191.2 (0) | 192.1 (+0.9) | 209.0 |
| `funcall-native` | 188.1 | 180.1 (-8.0) | 181.2 (-6.9) | 207.0 |
| `apply` | 553.2 | 556.1 (+2.9) | 556.1 (+2.9) | 545.0 |
| `mapcar` | 4,657.1 | 4,749.7 (+92.6) | 4,742.0 (+84.9) | 5,777.7 |
| `maphash` | 3,076.1 | 3,136.1 (+60.0) | 3,126.1 (+50.0) | 3,188.0 |
| `native-mapcar-nat` | 3,048.6 | 2,990.9 (-57.7) | 2,993.9 (-54.7) | |
| `native-maphash-nat` | 1,396.2 | 1,326.1 (-70.1) | 1,336.2 (-60.0) | |
| `native-apply-nat` | 424.1 | 415.2 (-8.9) | 416.1 (-8.0) | |

Every other native probe is within 0.1 of the base on both forms.
probes.sh: `native-funcall` +7.1 and +7.0, `native-apply` +7.0 and
+6.9, `lex-rec` +8.2 and +5.2, `replace-match` +11.2 and +3.9,
`native-mapcar` -29.4 and -26.8, `callint-p` -14.0 and -9.9, `callint`
-1,034.5 and -912.4, the rest within 2 (no fn.py was run: neither form
lands).

**Why each costs what it costs** (a call, by function).  In both forms
the entry's tests leave the out-of-line byte-code arm for the caller's
in-line Ffuncall before the dispatch, and in form A the record goes with
them.  The arm runs less: 121 to 94 in form A (the tests, the record and
the `Option`), to 109 in form R (the tests and the `Option`).  The
caller runs more than the arm saves: `direct_native_funcall` 58 to 92
(A) and 77 (R), Fapply's entry 177 to 207 and 192, mapcar1 89.6 to
125.9 and 110.1, Fmaphash 69.2 to 102.2 and 86.2.  The tests hoisted
before the dispatch keep ACTIVE and the shell's pointer live into the
native and subr arms' calls, whose exits need them, so LLVM spills them
at the shared site, where the byte-code path runs them too (the risk
the design named outside its ranges); in form A the index is spilled
for the arm's call and the arm, given it, spills it again and makes the
frame's offset and index + 1 anew for `run_entered_then`'s compare and
the exit.  `funcall`'s path, form A against the base, instruction by
instruction (acct/h476a-dnf.txt and h476a-arm.txt against b476a's): the
`Option`, its `jmp` and the join -3; the shell's pointer and ACTIVE
spilled at the shared record and a jump-erratum pad +2; the record's
index spilled +1; the dispatch -1 (SUBRP tested before CLOSUREP,
3039-3044, against the base's pad and spill); the arm's four argument
moves, the index spilled and index + 1 made, reloaded and the frame's
offset made again, +7 against the design's +4; +7 in all, measured
+6.9.  Form R passes no index and measures the same: what costs is the
tests and their spills before the dispatch, not the record's place.
The native arm, in line in `direct_native_funcall`, loses its own copy
of the tests (129 to 121 and 122); the subr arm's path does not move
(121, 122).

**The result.**  Neither form meets 5.7's condition (`funcall` and
`apply` more than 2 over the base, `mapcar` and `maphash` far over it),
and form A is dearer than form R on `mapcar` and `maphash`; neither
lands.  Form A is cheaper on other probes (`funcall-native` 8.0, the
three native callees 57.7, 70.1 and 8.9, `native-mapcar` 29.4), so
keeping the base's form is a trade, the landing side's (round 476's
review): `funcall`, the probe above 5.7's bound, would go 6.9 further
above it, and `apply`, `mapcar` and `maphash` of byte code 2.9, 92.6
and 60.0 above the base.  S24's 4 are not removed: the byte-code arm's
`Option` (3, its `mov $0x1,%eax` and the caller's `test $0x1,%al; je`)
and the function passed for its record (1, `mov %r15,%rsi`) stay.  They
are the base's own structure, not LLVM's code of GNU's form, so they are
recorded by name as that trade, "the native arms' decline kept" (4),
shown by GNU's form (form A) and the form nearest it (form R), each built
and measured.  `funcall`'s final code is S26's.

##### S25. A buffer bounded as GNU bounds it, and the positions made by make_fixnum (`point`: P3)

- **GNU's form**: Fpoint's XSETFASTINT (`G/editfns.c:194`;
  `G/lisp.h:1341`, 1226) has no range test because a buffer holds at
  most BUF_BYTES_MAX bytes (`G/buffer.h:199`), which make_gap_larger
  tests whenever a gap grows (`G/insdel.c:458-469`, buffer_overflow
  452-455) and fileio.c (4239, 4265, 4839) and editfns.c (1493) test
  before a growth whose size is known first.
- **What moves**: the growths of a buffer's text that round 466 found
  untested (`GapText::insert_with`'s make_gap and its fallible form
  `try_make_gap`, `src/buffer/gap.rs`; `BufferText::from_str` and
  `replace_chars`, `src/buffer.rs`) test BUF_BYTES_MAX as
  make_gap_larger does and signal buffer_overflow's error; then `point`,
  `point-min` and `point-max` (`buffer_edit.rs:3838-3850`) make their
  fixnum as make_fixnum does, with make_fixed_natnum's eassert as a
  debug assertion.  It replaces round 466's deviation "the position
  readers' fixnum range test".
- **Files**: `src/buffer/gap.rs`, `src/buffer.rs`,
  `src/lisp/primitives/dispatch/buffer_edit.rs`, `src/lisp/types.rs`
  (make_fixnum, if no constructor without the range test exists).
- **Risks**: every growth found (round 466's search repeated); the
  error's text and symbol as buffer_overflow's; the assertion on the
  gate profile.
- **Tests**: a library test of each growth at the bound (the size's
  test, not an allocation); round 466's guard (c4cf1489).
- **Expected**: `point` 70.2 to 67.1 (measured, bin/s470a: the four
  instructions go and an executed padding `nop` comes before `ret`).
  **Result** (round 477): 70.2 to 67.1, as expected (S25's result,
  below).

###### S25's result (round 477)

Written on 27 December 2026 in round 477, from the head dbb15ad2's
release (bin/h477c) measured against the base (bin/b477a, 63ef49c3's
release) and GNU's binary in one session, the minimal environment,
100,000 and 300,000 iterations (the round's log, m2/r477-log.md in the
notes).

**The change.**  Every growth of a buffer's text tests BUF_BYTES_MAX as
make_gap_larger does (`G/insdel.c:458-474`) and answers
buffer_overflow's error (452-455): `make_gap_in`, every insertion's and
replacement's make_gap; `try_make_gap`, the reservation before an
insertion (its failed allocation still memory_full's); and
`GapText::from_str`, a new buffer's text with its string inserted
(037f27c6, the guard a8061e6a, edac80dd, d8861fdf, 59213dd7, dbb15ad2).
make_gap's floor of (Z - BEG) / 64 (`G/insdel.c:589`), passed to
make_gap_larger with the insertion's need, is not taken: the gap grows
by the need alone, as before the round, so the test is on the need,
which differs from GNU's only for a text within a sixty-fourth of
BUF_BYTES_MAX.
`point`, `point-min` and `point-max` make their fixnum by XSETFASTINT,
`Value::make_fixed_natnum` with make_fixed_natnum's eassert as a
`debug_assert!` (caae41e5), which withdraws round 466's deviation "the
position readers' fixnum range test", as 5.9 decided.  caae41e5's
message cites Fpoint_max's XSETFASTINT as `G/editfns.c:901`; the line
is 902 (Fpoint's 194, Fpoint_min's 883).  Commits are not amended, so
the message stands with that line.

**`point`.**  70.2 to 67.1 against GNU's 57.0, the loop 51.1 against
50.0: the excess +12.1 to +9.0.  The head's `direct_native_point`
executes 15 instructions where Fpoint executes 6 (`endbr64`,
current_thread's load, the buffer's, PT's, `lea 0x2(,%rax,4)`, `ret`;
`G/editfns.c:192-196`): `push %rax`; ACTIVE_CALL's load, `test`, `je`;
the record's two loads and the buffer state's; the RefCell flag's
`movabs`, `cmp`, `jae`; PT's load; `lea 0x2(,%rax,4)`; `pop %rcx`;
`nop`; `ret`.
P3, make_int's `movabs; add; shr $0x3e; jne`, is gone.  `point-min` and
`point-max` are the same path at BEGV and ZV.  The 9 left:

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| P1 the context | ACTIVE_CALL's `test; je` and the record's pointer (ACTIVE_CALL's load pairs with current_thread's) | `endbr64` (`G/editfns.c:192`) | +3 | 5.7's bound |
| P2 the buffer state's borrow test | `movabs; cmp; jae` of the RefCell's flag | none | +3 | (c) A3.6, 5.7's exception |
| P4 the frame | `push %rax; pop %rcx`, kept by P2's panic call alone now that make_int's bignum call is gone | none | +2 | (c) A3.6, counted with A3.6's exception (5.9: `point` +8 until A3.6) |
| the executed padding | a `nop` before the `ret`, which would end at a 32-byte boundary (`.cargo/config.toml`'s `-x86-branches-within-32B-boundaries` and `-x86-align-branch=...+ret`) | none | +1 | "the jump-erratum padding" (5.9) |

Sum: 3 + 3 + 2 + 1 = +9, the measured +9.0.  5.7's bound for `point`
is 3 and 0.5 with A3.6's exception (6.5); with 5.9's count of P4 under
that exception (8.5) and the padding under its name, the one deviation
of the codebase by that name (5.9), `point`'s +9.0 meets 5.7.  No GNU
form removes the padding: it is the assembler's alignment of the `ret`
under the erratum options, Fpoint's form (make_fixed_natnum's single
`lea`) is what the source now is, and only dropping the options for the
whole program removes it (5.9).

**replace-match.**  caae41e5, with every growth and insertion answering
`Result<usize, BufferError>`, made replace-match 98.5 a unit dearer
than the base: `GapText::insert` left `BufferText::insert` (+124.0 out
of line, -60.0 in line) once `GapText::from_str` became its second
caller (edac80dd), and each caller tests the error after the call.  The
forms built on caae41e5 and measured by function (fn.py,
replace-match 2,000 and 6,000, PAD min, against the base, a unit; the
log's scratch builds bin/f477a to bin/f477j):

| Form | replace-match |
|---|---|
| 1, GNU's void insertions: `Result<(), BufferError>`, the callers reading point after the call (insert_1_both, insert_from_string_1, replace_range and make_gap return void) | +97.0 |
| 2, a growth's own error of one byte, `BufferOverflow` (buffer_overflow's; the reservation keeps `BufferError` for memory_full), at the gap only | +98.1 |
| 2, carried through `BufferText` and every `Buffer` function whose only error is the growth's | +85.2 |
| the same, `#[inline]` on `GapText::insert`; on `insert_with` too | +94.9; +95.0 |
| the same, `#[inline(always)]` on both | +35.1 |
| 2 with insert_1_both's test of GAP_SIZE before make_gap (`G/insdel.c:902-903`, 1027-1028, 1502-1503), which takes `make_gap_in`'s call that does nothing (about 20 instructions an insertion) off every insertion | +35.7 |
| the same, `#[inline]` on both | +44.5 |
| the same, `#[inline(always)]` on both, `BufferText::insert` the base's size and count | -16.5 |

The last was landed: d8861fdf (form 2) and 59213dd7 (the test of the
gap's size and the two hints, each with a comment giving its reason,
the base placement).  dbb15ad2 then made `GapText::from_str` copy its
string once, sized by make_gap_larger, where edac80dd's insertion
zero-filled a grown vector under the string (startup's part of the
round).  With `GapText::from_str` no longer an insertion,
`GapText::insert` has the one caller it had at the base and LLVM puts
it in line by itself: the release without the two hints has the same
.text byte for byte, so the hints were removed at the round's end.

**The cost** (the head against the base, one session).  Every native
probe within 0.2 of the base but `point`.  probes.sh, a unit:
`replace-match` 30,110.0 to 30,095.0; `callint` +559.0, `callint-p`
+9.6, `mapcar-bc` +6.4, `lex-rec` +4.0, the rest within 0.2.  By
function (fn.py, PAD min and 1000): `callint` +476.9 and +1,764.1, all
of it the obarray walk (`StandardBuckets::lookup`,
`find_interned_in_buckets` and `text_key` rising together, 1.2 and 1.8
times the base's, in code the round does not touch; round 466 found
the same, which names miss the symbol-name address cache moving with
the binary), while the round's insertion path is cheaper
(`make_gap_in` -80.0, `insert_inserted` +31.3,
`insert_current_buffer_with` +16.0, `insert_text_and_signal` -8.0,
`try_reserve_insertion` +4.0 at PAD min) and `point`'s three readers
-42.0; `callint-p` +9.5 and +9.9, glibc's memcmp +8.0 (the same calls
from `find_interned`, dearer a call) and the conservative scan's
`live_small_vector_holding` +1.6; `mapcar-bc` -9.9 and +4.2, hashbrown's
randomly seeded maps and the image's load; `lex-rec` +6.0 and -1.4,
`live_small_vector_holding` +6.5 and +0.7.  Startup, four runs each:
111,468,167 to 111,463,494 on average.  Text size 10,090,280 to
10,090,440 bytes.

##### S26. maybe_gc's test through the existing trigger (`funcall`: F6; `funcall-subr`: S7)

- **GNU's form**: maybe_gc compares one global, `consing_until_gc < 0`
  (`G/lisp.h:5926-5929`).
- **What moves**: the three plain arms (`rt:4911`, 4969, 5048) test
  `active_collection_cannot_be_due` (`rt:873`: LISP_ALLOCATED_BYTES
  against ACTIVE_GC_TRIGGER, the active call's trigger, which Rust's
  Ffuncall reads, `core.rs:2806`), where they read the activation's
  runtime and its heap (`NativeHeap::collection_cannot_be_due`,
  `rt:7320`).  No static, thread-local or cache is added: the function
  and its thread-local exist.
- **Files**: `rt`.
- **Risks**: the trigger is the active call's collector's
  (`ACTIVE_GC`); a call whose runtime is lent or nested must read the
  same trigger as its heap (the stage shows they agree, or keeps the
  heap's read for that case); collections stressed (the trigger 0 sends
  the test its full way).
- **Tests**: a collection due at the call (a small `gc-cons-threshold`)
  from native `funcall` of a subr, a native function and byte code,
  under EMAXX_GC_VERIFY=1, against GNU's answers.
- **Expected**: 2 real instructions fewer in each arm (measured,
  bin/s470c: the read 5 to 3); `funcall` 2 fewer; no saving is counted
  for `funcall-subr`, whose measured path stayed 142 (217.1), two
  executed `nopl` arriving where the two went.

#### The (b) pieces: proposed deviations by name

A piece is (b) "shown" when a form that is GNU's was built and gave
no fewer instructions, or when the plan's own decisions (1.3, S-DERIVED)
are its reason; "unshown" when no form was tried, which this round
allows only for a piece of one instruction (and R4, 3, named as such).
Unshown pieces are in no deviation below and no "(b) left" sum.

Recorded already, standing: "`/`'s entry tests its count" (Q1, 2);
"`funcall`'s count test" (F2, S2, 2); "lisp_eq tests the tags before the
flag" (D4, 12); "direct_native_delq keeps the interpreter in a stack
slot" (D5, 1); "native_eq_word compares the words before the flag" (M4,
a credit).  "`quo` out of line in the entry of `/`" (round 465) is
replaced by S23 and Q4'; "the position readers' fixnum range test"
(round 466) is replaced by S25.  New:

1. "the `Result` of a body called from its entry" (1.3 item 3: an error
   is a value until the ABI boundary, where GNU's callee leaves by
   longjmp from inside): Q4' after S23 (6), Q15's `Ok` (1), F13's
   `Result`, `Left` and the 2 saved lengths left after S22 (7), F15's
   `Result` tested again (3), R3's record for
   `run_unfinished` (7), R5's `Option` tag (1).
2. "the interpreter of a body whose DEFUN reads no thread state": the
   record's pointer and the shell's state loaded for `quo` (Q3, 2),
   beyond the 3 that stand for current_thread's load (5.7), and the
   interpreter spilled in arith_driver (Q10, 1); the environment loaded
   where GNU's maybe_quit reads globals (D3 4 with the interpreter's).
3. "S-DERIVED's pointer across a call": the record's interpreter
   pointer spilled across the callee (S3 1).
4. "the byte-code arm tests what the activation left": F14's 6 left
   after S22 (GNU trusts the program and crashes on one that leaves a
   binding, S22's note) and R5's handler test, 3 (`vm.rs:2829-2840`: a
   handler the frame pushed and never popped must not outlive it,
   where GNU's would keep a jmp_buf into the dead frame).
5. "symbol-plist's entry keeps the unbound test" (S13, 2), as
   `bare-symbol`'s (round 468).
6. "the division's 64-to-32-bit bypass" (Q12, 4): the x86 backend's
   tuning of the generic target (`idivq-to-divl`); no source form of a
   64-bit division avoids it (round 465).  `.cargo/config.toml` already
   passes x86 backend options, so a flag is possible, but it would
   change every 64-bit division of the program, which is past D4.
7. "LLVM's code of GNU's form, shown": `quo` Q7 3 (the tag check), Q10's
   5 (GNU's out-of-line check dearer), Q11 as its row says; `funcall`
   F9's moves 2, F13's moves 2, F18 2 (S22's form keeps them);
   `funcall-subr` S13's tag 1; `delq` D4's tag tests (in its 12), D6 2
   (lisp.h's form gives the same code); `member` M5's consp form 2.

#### The (c) pieces

- A2.3, covered by 5.7's 15: the verified-program lookup (F12, 15).
- A2.3, not covered: the Edebug test (F5, S5, 3) and `backtrace-eval`'s
  exclusion (S6, 2), the evaluator's environment captured for the
  debugger; the frame's owns-nothing test (F17 4, S12 2), a backtrace
  frame owning a copy of its arguments; the verified program's count
  mask (F11, 5); the verified machine's frame (R3 14, R5 7).  R2's
  credit (28) is the same program's.
- A4.3, not covered: maybe_gc's 1 left after S26 (F6, S7), the count
  and the trigger two words where consing_until_gc is one.
- A3.6, covered by 5.7's +3: `point`'s borrow test (P2, 3).  Not
  covered: `point`'s frame (P4, 2), which the borrow test's panic call
  keeps after S25 and which goes with that test; the landing side may
  count it with A3.6's exception (`point` +8 until A3.6) or record it.

#### After S20 onward

| Probe | After | GNU | Excess after | Bound | Over | (b) shown | (b) unshown | (c) | Meets 5.7 once the shown (b) is recorded |
|---|---|---|---|---|---|---|---|---|---|
| `quo` | 169.1 (S23, measured) | 158.0 | +10.0 | 3.5 | +6.5 | Q1 2, Q3 2, Q4' 6, Q10 6, Q12 4, Q7 3, Q11 2, Q15 1 (26) | Q8, Q9, Q15's `jmp` (4) | none | yes |
| `funcall` | about 340 (S22 8 and S26 2 measured; S24 none, round 476) | 316.0 | about +23 | 18.5 | about +4.5 | F2 2, F13 9, F14 6, F15 3, F9's 7, F18 2, R3 7, R5 4 (40) | F8, F9's 2, F13's 3, F15's `jmp`, R4 3, R5 2, R6 1 | F12 15 covered; F5 3, F11 5, F17 4, R3 14, R5 7, F6's 1 not covered | yes |
| `funcall-subr` | about 203 (S21 14 est.; S26 none counted) | 209.0 | about -7 | 3.5 | none | | | | within |
| `delq` | 176.1 | 151.0 | +24.0 | 3.5 | +20.5 | D4 12, D5 1, D3 4, D6 2 (19) | D2's pad, D7 (3) | none | only if D7's `jmp` and the two pads are recorded |
| `member` | 148.1 (S20, measured) | 160.0 | -13.0 | 3.5 | none | | | | within |
| `point` | 67.1 (S25, measured) | 57.0 | +9.0 | 6.5 | +2.5 | | the pad (1) | P2 covered; P4 2 not covered | only if P4 is counted with A3.6's exception or recorded, and the pad recorded |

`funcall` with A2.3's credit gone: A2.3, removing the verified program,
takes F12 (15) and F11 (5) and gives back R2's credit (28): about 340 +
28 - 20 = 348, an excess of about 31 against a bound of 3.5 once the 15
goes with the lookup.  5.7's 15 does not cover that; it is within the
bound only if A2.3 also takes the verified machine's frame (R3 14, R5
7) and its other pieces (F5 3, F17 4), and the shown (b) is recorded.

"About" marks an estimate by reading the listings; the rest was
measured on the scratch builds (bin/s470a to bin/s470d).  The landing
side decides the stages, the names and the (c) items' exceptions.

### 5.9 After S19, as decided (round 470)

The landing side decided 5.8 after its review and two re-checks (the
round's review, m2/r470-review.md in the notes).

- **The stages.**  S20 to S26 are D4's remaining work, in that order,
  each a round as S11 to S19 were, with a guard committed before the
  change, one review and the cost condition.  S21 and S25 change an
  answer to GNU's (S21 the frame recorded before an arity error, S25
  buffer_overflow's error past BUF_BYTES_MAX); each carries tests that
  compare it with GNU's.  S22's row for a function that leaves a
  binding asserts no value (GNU crashes there): only that Emaxx returns
  without an abort or an assertion.
- **The deviations.**  The seven names of 5.8 are adopted.  Each is
  recorded by name, with its instructions against GNU's lines, in the
  entry of the stage that leaves its probe's final code, from that
  stage's own listing, since the stages move them; the names recorded
  before stand, and round 465's and round 466's are withdrawn when S23
  and S25 land.  None widens a bound.
- **The unshown pieces.**  A stage whose probe still executes an
  unshown piece shows it (a form that is GNU's built and measured) or
  removes it.  The executed alignment padding of the jump-erratum
  options (.cargo/config.toml, which passes them for their measured
  gain on the dense branches of the evaluator and the byte-code loop)
  is one deviation of the codebase by name, "the jump-erratum padding":
  a probe's padding is not removed by any source form without dropping
  the options for the whole program.
- **`point`'s frame** (P4, 2) is the borrow test's: the panic call that
  test makes keeps it.  It counts with A3.6's exception, `point` +8
  until A3.6, and goes with the test.
- **A2.3.**  `funcall` meets 5.7 after S22, S24 and S26 with R2's credit
  netted.  A2.3, which removes the verified program and with it that
  credit, must take the verified machine's frame (R3, R5), the Edebug
  and `backtrace-eval` tests (F5, S5, S6), the frame's owns-nothing test
  (F17, S12) and the count mask (F11) with it, so that no probe is
  dearer than 5.7 allows; A2.3's plan carries that condition.
- **Closing.**  D4 is done when S20 to S26 have landed, every native
  probe of 5.1 and 5.8 meets 5.7 with the deviations recorded by name,
  and no unshown piece is left on a probe's path.

### 5.10 Closing (round 480)

Written on 31 December 2026 in round 480 and corrected after its review.
`delq`'s and `window-nil`'s forms were measured on 0c273f67's release
(bin/v480a; bin/h480d is the same executable, built before the commit)
against the base's code and GNU's binary. The table is the head's after
the fix pass, 18a58514's release (bin/t480a), against GNU's binary. All
in the minimal environment, 100,000 and 300,000 iterations, a unit the
difference over 200,000 (the round's log, m2/r480-log.md in the notes;
the loop 51.1 against 50.0). The fix pass's releases are built in one
tree: a release's crate hash is its build tree's path and it moves where
functions stand, so the base's code built in two worktrees differed by
14,657 instructions of startup and 290.9 a unit of `callint`.

**What 5.9 asked.**  That S20 to S26 have landed, that every native
probe of 5.1 and 5.8 meet 5.7 with the deviations recorded by name,
and that no unshown piece be left on a probe's path.  S20 to S23, S25
and S26 landed (rounds 471 to 474, 477 and 479) and S24 was decided a
trade (round 476).  Round 479's closing measure found 38 of 43 native
probes within the bound, `funcall`, `quo` and `point` over it by what
their recorded names cover, and two things missing: `delq`'s D7 still
executed its unshown `jmp`, and `window-nil`, round 463's probe, which
5.7 counts ("each probe a stage of 5.4 adds"), was 9.5 over its bound
with no account in this plan.  This section supplies both and is the
record.

**`delq`'s D7.**  The entry ended its answer `test; je; mov
0x8(%rsp),%rax; jmp` over circular_list's block and the block that
remembers an error, to the one return block (`add`, six pops, `ret`),
where Fdelq's answer runs `mov; test; jne` into its return
(`G/fns.c:2102-2103`): CHECK_LIST_END's wrong_type_argument and
FOR_EACH_TAIL's circular_list do not return, and GCC lays both out of
the path.  With the body in line the entry has one long return block,
which LLVM does not copy (it copies `direct_native_assoc`'s `mov; pop;
ret` into both exits) and laid after the error's block;
`direct_native_nconc` and the subr's arm's own function
`collections::delq` ended the same way.  The forms built on the base's
tree, one release each (the log, section 2):

| Form | The answer's exit | `delq` |
|---|---|---|
| base | `test; je; mov; jmp` | 176.1 |
| A, CHECK_LIST_END's error arm marked as the path not taken (`std::hint::cold_path`) | the wrong-type block moves to the function's end; `test; jne; mov; jmp`, the return block still after the error's | 176.1 |
| A3, circular_list's arm marked too: Fdelq's two own signals | `test; jne; mov` and the return block in line | 175.1 |
| A2, A3 and the two `?` (Fsetcdr's and maybe_quit's errors) written out and marked | A3's code, byte for byte | 175.1 |
| C, the entry's zero made inside `remember_active_helper_error` (an opaque answer, as `window_buffer_wrong_type` has) | the error's block is the `call` alone; the answer still `mov; jmp` | 176.1 |
| D, the body out of line, the entry in `direct_native_assoc`'s shape | the entry's answer falls through; the call and `delq`'s own frame are paid | 185.1 |

A3 landed (e0956893; its guard d23b0bd0, Fdelq's signals with a quit
pending, GNU's 20 rows): two marks in `delq_body`, no answer changed,
and the arm's function loses its own exit `jmp` with the entry.  D7
is now `test; jne; mov` against `mov; test; jne`, and its pad (a
`nopl` before the `test; jne`, which would cross a 32-byte boundary),
+1, "the jump-erratum padding".  The entry executes 121 instructions
against Fdelq's 98.

**`window-nil`** (`tools/perf/probes/native-window-nil.el`:
`window-buffer`, `window-frame` and `window-top-child` of nil, the
selected window).  At the base the three entries executed 23, 12 and
25 instructions against Fwindow_buffer's 17, Fwindow_frame's 7 and
Fwindow_top_child's 17 (`G/window.c:642`, 339, 685, each with
decode_any_window or decode_valid_window in line, 246-270), +19:

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| W1 the context | ACTIVE_CALL's load, `test` and `je`, the record's interpreter pointer and the shell's state, in each entry (15) | `endbr64` and XWINDOW's `lea` of selected_window, in each (6) | +9 | bound, 3 a call |
| W2 the selected window | `test; jne` (`je` in `window-top-child`) of the word read from the state, in each entry (6) (`native_selected_window`, `rt:3793`) | none: `XWINDOW (selected_window)` (`G/window.c:251`, 264) | +6 | (c) D44's, accepted and kept, recorded by name (round 463): "the selected window's Option test" |
| W3 the contents' tag test | `mov; and; cmp; jne` in `window-buffer` and `window-top-child` (8) (`Value::vectorlike_header`) | `lea; and; jne` (6) (`G/lisp.h:396-400`) | +2 | (a), removed this round (below) |
| W4 the size word | `mov -0x5(%rdx),%rsi; and %rcx,%rsi` in `window-buffer` (2) | `and -0x5(%rax),%rdx` (1) (`G/lisp.h:1832`) | +1 | (b), shown (below) |
| W5 the join | none: W2's branch is the jump | `jmp` to the join in Fwindow_buffer (1) | -1 | credit |
| W6 padding | a `nop` and an `xchg` in `window-top-child` | none | +2 | "the jump-erratum padding"; gone at the head |

Sum: 9 + 6 + 2 + 1 - 1 + 2 = +19.  Round 463 netted "two hoisted
`movabs`" against two instructions of GNU's.  Each is a constant
Fwindow_buffer and Fwindow_top_child load on this path too (the
header's mask, c4f0f, and PVEC_WINDOW's code, c5ebc), LLVM's at the
entry's head and GCC's inside the header test, and LLVM makes the
second constant of each test from the first (`add`, `lea`) where GCC
loads a second `movabs`: no excess either way, and on no path does an
entry load a constant GNU's does not.  What is over in
`window-buffer` is W4, which pairs with W5.

W3 was not 5.8's deviation 7.  That deviation rests on the check of
round 470's review (a function of its own in which nothing else uses
the difference, where LLVM folds TAGGEDP's subtraction into the
masked compare).  Here the difference is the header's address, read
at once, as `cons_ref`'s is a cons's, and `vectorlike_header` compares
the masked tag and then subtracts.  Written as lisp.h writes it
(TAGGEDP's subtraction, the difference XUNTAG's address,
`G/lisp.h:787-788`), LLVM's test is GNU's `lea; test; jne`.  Two forms
were built:

- The form in `vectorlike_header` itself, every reader on it
  (bin/f480w), and the same with `is_bignum` and `marker_ref` keeping
  the compare (bin/h480a; without that `quo` is 5.0 dearer,
  arith_driver 70 to 74 and the entry 40 to 41).  Twelve native probes
  are cheaper (`maphash` 3,066.1 to 3,026.1, `mapcar` 4,634.7 to
  4,623.7, `window` 148.1 to 140.2, `funcall-native` 187.1 to 182.1,
  `window-nil` 141.1 to 137.2, `funcall-subr` 189.1 to 186.1, `apply`
  551.1 to 548.2, `funcall` 340.1 to 338.1, `assoc` 168.1 to 166.1,
  `symbol-name` and `plist` by 1.0) and none dearer; of the other
  probes `upcase-unibyte` is 55.8 cheaper, `killall` 18.6 and startup
  27,570 instructions, and three are dearer, each in a function of the
  binary at both paddings of the environment: `string-match` 2,564.6 to
  2,583.6 (re_match_2_internal 1,106 to 1,125: its two tag tests 7
  cheaper, and spills, moves and executed pads of its own code 26
  dearer), `mapcar-bc` 33,496.5 to 33,596.9 (run_verified 12,400 to
  12,500, one executed `nopl` an element and nothing else) and
  `apply-11` 1,256.6 to 1,258.6 (run_verified 151 to 153, that `nopl`
  and an `xchg`); 123 functions change size. It is a trade of probes
  against probes and was not landed whole (committed as a02843a6 before
  the other probes were measured, and taken back by eb70c7bf); the fix
  pass below takes it reader by reader.
- The form for this test alone (0c273f67, landed): a second accessor
  as lisp.h writes it, `Value::untag_vectorlike`, read by
  `WindowRef::from_value` (WINDOWP) and `Value::buffer_ref` (BUFFERP,
  whose one reader is WINDOW_LEAF_P's test); `vectorlike_header` and
  its other readers are unchanged.  `window` 148.1 to 140.2 and
  `window-nil` 141.2 to 137.1, every other native probe within 0.15;
  the other probes within 2 of the base but `lex-rec` +5.3, all of it
  the collector's conservative scan by function
  (live_small_vector_holding +3.7 and +8.7 at the two paddings, its code
  the same instructions before and after), and `callint` 553.8 cheaper.
  The review found the scan's reason: the function is called as often
  (309 times in a run of 2,000), and 243 of the calls are mark_memory's
  second try of a stack word, the word plus lispsym's address; lispsym
  stands 0x440 lower in this release, so each of those sums asks about
  another address of the dump's vector blocks, and the walk from the
  block's start passes 16.4 vectors a call for 14.8. It is where one
  static stands in valgrind's layout of the address space (outside it 74
  of 76 calls ask the same address), and the walk is one GNU does not
  make: its mark_maybe_pointer returns on symbol_only before
  live_small_vector_holding (`G/alloc.c:5245-5248`), recorded in
  HANDOVER as found outside the round.

W4 is LLVM's code of that form, GNU's exactly (`VectorTag::typep` is
PSEUDOVECTOR_TYPEP's masked compare): it keeps the mask in its
register to make PVEC_BUFFER's code from it and reads the size word
into another.

At the head the three entries execute 22, 12 and 22: +15 = 9 (W1) + 6
(W2) + 1 (W4) - 1 (W5).

**The other readers of the compare (the fix pass).** The review found
the compare's form, with the address made apart, executed on nine more
native probes: `plain_native_funcall`'s VECTORLIKEP in `funcall`,
`funcall-subr`, `funcall-native`, `mapcar` and `maphash`
(`direct_native_funcall` ran `mov; and; nopl; cmp; jne` and an `add`
where lisp.h's form gives `add; test; je`), Fapply's dispatch and
`apply_padded_count` in `apply`, `symbol_with_pos_ref` in `assoc`,
`symbol-name` and `plist`, and `is_bignum` and `marker_ref` in `quo`. By
W3's reasoning each was an unshown piece, and `funcall` is over its
bound. Built reader by reader in one tree, each against the reviewed
head (bin/q480a):

| Form | On lisp.h's form | Native probes | The other probes |
|---|---|---|---|
| T1 (bin/t480a; landed, 18a58514) | W3's two and `plain_native_funcall`, `apply_padded_count` | `funcall` 340.1 to 337.1, `funcall-native` 187.2 to 182.1, `funcall-subr` 189.2 to 187.2, `apply` 551.1 to 547.2, `mapcar` 4,634.7 to 4,613.7, `maphash` 3,066.1 to 3,016.1; the other 37 within 0.15 | none dearer by 1; the natively compiled callees 17.0 to 21.0 cheaper, `callint` 585.4 |
| T2 (bin/t480b) | T1's and `symbol_with_pos_ref` | against T1: `assoc` 2.0, `plist`, `symbol-name` and `funcall-subr` 1.0 cheaper; `mapcar` 9.9, `maphash` 10.0, `funcall` and `apply` 1.0 dearer | against T1: `mapcar-bc` 104.6 dearer (run_verified's executed pad an element) and `apply-11` 2.0; `killall` 18.3 cheaper |
| every reader (bin/f480w) | all six | `quo` 5.0 dearer (arith_driver 70 to 74, the entry 40 to 41) | not measured |
| the cons test (bin/t480d) | T1's, and `native_consp` written as TAGGEDP | none moves | within 1 |

T1 landed: no probe is dearer. `funcall`'s F8 is 18 instructions against
GNU's 27 and its pad is gone, the probe +20 where it was +23. The others
keep the compare by these builds and are recorded by name:
"SYMBOL_WITH_POS_P's compare", 2 in `assoc` and 1 in `symbol-name` and
in `plist`, lisp.h's form cheaper there and dearer on five probes (T2);
"BIGNUMP's and MARKERP's compare" in `quo`, lisp.h's form 5 dearer
(f480w). `native_consp` is "LLVM's code of GNU's form, shown": written
as TAGGEDP, LLVM's code is the compare's in every function but
`native_plist_get` and `direct_native_car_safe` (3 bytes longer, 1
shorter), and no probe moves (t480d). `ascii_slot`, the sixth reader, is
on no native probe's path and was not built apart; by the difference
between bin/h480a and T2, `upcase-unibyte`'s 55.8 and `string-match`'s
19.0 are its.

**The table.**  Excess = (head - 51.1) - (GNU - 50.0).  The bound is
5.7's: 3 a call from native code into a subr and 0.5 (`window` and
`window-nil` three calls, 9.5; `funcall` and `apply` with A2.3's 15,
18.5; `point` with A3.6's exception and its frame, 5.9's +8, 8.5;
`purecopy` with A3.6's +10, read as `point`'s is, 10.5).

| Probe | Head | GNU | Excess | Bound | Over | What accounts for it, by name |
|---|---|---|---|---|---|---|
| `delq` | 175.1 | 151.0 | +23.0 | 3.5 | 19.5 | credit -1 (D1); the bound 3 (D2); "lisp_eq tests the tags before the flag" 12 (D4); "the interpreter of a body whose DEFUN reads no thread state" 4 (D3, whose register assignment +1 and GNU's copy -1 cancel); "direct_native_delq keeps the interpreter in a stack slot" 1 (D5); "LLVM's code of GNU's form, shown" 2 (D6); "the jump-erratum padding" 2 (D2's `nopw`, D7's `nopl`) |
| `window-nil` | 137.1 | 121.0 | +15.0 | 9.5 | 5.5 | the bound 9 (W1); "the selected window's Option test" 6 (W2, D44's); "LLVM's code of GNU's form, shown" 1 (W4); credit -1 (W5) |
| `quo` | 166.1 | 158.0 | +7.0 | 3.5 | 3.5 | round 474's record, unchanged: credits -25; the bound 3; "`/`'s entry tests its count" 2, "the interpreter of a body whose DEFUN reads no thread state" 3, "the `Result` of a body called from its entry" 7, "the division's 64-to-32-bit bypass" 4; "LLVM's code of GNU's form, shown" 11; "the jump-erratum padding" 2 |
| `funcall` | 337.1 | 316.0 | +19.9 | 18.5 | 1.4 | round 479's record (its log, section 8) with F8 as the fix pass left it, 20 by instruction: credits -85; the bound 3; A2.3's lookup 15, covered by 5.7; "the native arms' decline kept" 4; by name, shown, 47 ("`funcall`'s count test", "the `Result` of a body called from its entry", "the byte-code arm tests what the activation left", "LLVM's code of GNU's form, shown"); "the jump-erratum padding" 2; (c) not covered 34 (A2.3's F5, F11, F17, R3 and R5, 33, and A4.3's 1) |
| `point` | 67.1 | 57.0 | +9.0 | 8.5 | 0.5 | round 477's record, unchanged: the bound 3 (P1); A3.6's exception 3 (P2) and the frame 2 (P4, 5.9); "the jump-erratum padding" 1 |

The other 38 are within the bound: `purecopy` +9.0 (bound 10.5) and
`apply` +1.0 (18.5); `current-buffer`, `bare-symbol`, `symbol-name-pos`
and `plist-pos` +3.0; `char-table-p` and `keywordp` +2.0 and `subr`
+1.9; `symbol-name`, `plist` and `geq` +1.0; `recordp`, `nth`,
`vectorp`, `symbol-with-pos-p`, `assoc` and the loop 0.0; `window` -5.0,
`boundp` -6.0, `local-variable-p` -7.0, `default-value` -8.0,
`default-boundp` -10.0, `member` -14.0, `nth-var` -20.0, `funcall-subr`
-23.0, `funcall-native` -26.0, `logand` -36.0, `eqlsign` -59.0, `plus`
-66.0, `minus` -67.0, `set-default` -68.1, `min` -100.0, `max` -103.0,
`concat` -157.2, `maphash` -173.0, `cons` -314.2, `mapcar` -1,165.1. No
probe is dearer than at 1049dc3b beyond the runs' 0.1.

No unshown piece is left on a native probe's path: D7's `jmp` is
removed; `window-nil`'s pieces are classed above; the compare's form of
VECTORLIKEP is removed from native Ffuncall and Fapply, and where it
stays (`assoc`, `symbol-name`, `plist`, `quo`) lisp.h's form was built
and the compare is recorded by name with the build's figures; the cons
test is shown; `point` had none (round 477).

**The exceptions that stay conditions of other items.**  They are not
D4's work.  The first three are removed with their items; the fourth
is a deviation the milestones accepted and keep:

- A3.6: `point`'s borrow test (P2, 3) and the frame its panic call
  keeps (P4, 2), `point` +8 until A3.6 (5.9); `purecopy`'s key slot of
  a heap DEFSYM and its cell's plain test, +10 (5.7).
- A2.3: the verified-program lookup, 15, in `funcall` and `apply`
  (5.7), with 5.9's condition: A2.3, removing the verified program and
  R2's credit with it, must take the verified machine's frame (R3,
  R5), the Edebug and `backtrace-eval` tests (F5, S5, S6), the frame's
  owns-nothing test (F17, S12) and the count mask (F11) with it.
- A4.3: maybe_gc's 1 left after S26 (F6, S7), the count and the
  trigger two words where consing_until_gc is one.
- D44, accepted and closed as documented (docs/milestones.md:
  "Interpreter state behind Option costs a test and branch per field
  access (kept)"; no item removes it): "the selected window's Option
  test", 2 in each of the three window entries on nil (W2).  The field
  is the interpreter's
  `selected_window: Option<WindowRef>` (`src/lisp/eval.rs:7857`); it is
  `None` from the interpreter's construction until
  `init_window_once_for_pdumper` has made the first frame
  (`src/lisp/eval/terminal.rs:1131-1139`, 1224), a state GNU has too
  (`G/window.c:8519-8545`) and reads untested; 136 sites read it
  (`selected_window()` 18, `selected_window_ref()` 80,
  `selected_window_value()` 31, the field itself 7) and three writers
  pass a frame's own `Option`.

**What does not hold.**

- 5.1 called `mapcar`'s probe "(8 elements)"; its list has ten
  (corrected there).
- 5.8's deviation 7 lists the tag tests' form as shown by round 470's
  check for every probe. The check covers a test whose difference
  nothing else uses (Q7's FIXNUMP); it does not cover VECTORLIKEP where
  the difference is the header's address, read at once, where GNU's form
  gives LLVM `lea; test` (W3 and the fix pass's readers, removed or
  recorded by name above). `native_consp` (`rt:6157`, M5's "consp form",
  2 in `member`, a probe 14 under GNU's) the check does cover: built as
  TAGGEDP (bin/t480d), LLVM's code is the compare's and no probe moves.
- 5.9's "S20 to S26 have landed": S24 did not land. Round 476 built its
  two forms, landed neither and recorded its 4 by name ("the native
  arms' decline kept"), which `funcall`'s account carries; the closing
  below takes S24 as decided by that record.
- Round 463's account of `window-nil` netted "two hoisted `movabs`";
  neither is an excess (above).

**The closing.** S20 to S23, S25 and S26 have landed and S24 is decided
by its record. Of the 43 native probes 38 are within 5.7's bound and
five are over it by deviations recorded by name, to the instruction:
`delq` 19.5, `window-nil` 5.5, `quo` 3.5, `funcall` 1.4 and `point` 0.5.
No unshown piece is left on a probe's path. 5.9's condition is met with
one reading stated, that S24 counts as decided and not as landed, and D4
is closed on this record (round 480).
