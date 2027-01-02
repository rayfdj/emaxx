# Mirrors, registries and the image (A2.3, A3.3, A3.4, A3.6, A3.8, A4.1, A4.2, A4.3, B19): inventory and staged plan

Written on 24 November 2026 before round 385, from a reading of the tree at
round 381 and callgrind runs on its release build. Paths beginning
`/home/user/` and `/tmp/` are those of the container it was written in; line
numbers are of that tree, and the expected counts are estimates. HANDOVER.md
records what each stage measured. Stages R0, R1 and R2 are round 385.

Read-only planning, 24 November 2026. Source read: `/home/user/emaxx-draft` at
`e26e60b6` (round 381); line numbers are that tree's. GNU source:
`/home/user/emacs-mirror/emacs/src` (30.2). Nothing was built and no cargo
command ran. Measurements use the prebuilt editors: GNU
`/home/user/emacs-mirror/emacs/src/emacs` and Emaxx
`/home/user/emaxx/target/prof-r381/release/emaxx` (round 381's release
build), under callgrind, one run at a time. Probes, outputs and the helper
are in the scratch directory
`the scratch directory mirrors/`
(`probes/`, `batch1.txt`, `batch2.txt`, `bin/cgd.sh`, `cg-*-startup.out`).
Every count marked "expected" is an estimate until a stage measures it.

## 0. Scope and the short version

**What the existing plans already cover (not re-planned here):**

| Plan | Covers (of this group's items) |
|---|---|
| `docs/plans/d3-windows.md` (done) | the window registry, window ids, `WindowRef`; windows are window.h's struct |
| `docs/plans/d14-symbols.md` (S0-S2 done) | the symbol host text (`SymbolText`, 16 bytes a cell), `AddressNames` (S8), the `mapatoms` name filter, the 48-byte cell and a dump without key texts (S7), comparisons with literals, `PropertyKey for &str` |
| `docs/plans/d13-buffers.md` (S0-S2 done) | `inactive_buffers`, `buffer_list`, `ALL_BUFFERS`, buffer ids, `buffer_locals`/`LoadedBindings` by id, the case/syntax/category tables by id, `RefCell<Buffer>`, buffer text, killed-buffer state, the buffer census and B19's buffer counters (S10), per-buffer variables (S11), the two `BUFFER_SLOT` variables |
| `/home/user/emaxx-work/m2/thread-plan.md` | `LIVE_STATES` and `registered_gc_view`, `HOST_SYMBOLS`/`ProcessTable`, `NATIVE_EXECUTION_LOCK` (A2.3's "synchronization layer"), thread-local roots, the allocator frontier statics, the image template |
| `docs/plans/d4-native-subrs.md`, `d9-bytecode-frames.md`, `m2/d17-plan.md` | the call paths; the byte-code verifier and its entry caches (`CACHE`, `VERIFIED`, `CLOSURES`, `CODE_CHANGES`, `VECTOR_SWEEPS`), kept by d17 as a named deviation (Rust soundness of unverified byte code) |

**What is left, and what this plan stages (R0-R18):**

1. **Forwarded C variables kept twice.** Ten variables the evaluator reads
   (`quit-flag`, `inhibit-quit`, `load-path`, `max-lisp-eval-depth` ...) live
   in the symbol cell *and* in an evaluator field kept in step on every
   store; the fourteen KBOARD variables live in the cell and in a hash map on
   the terminal. GNU keeps one copy: the C variable, which the symbol
   forwards to. `(setq inhibit-quit nil)` costs 932.6 instructions a loop
   iteration against GNU's 248.0 (`(setq print-length nil)`: 120.6);
   `(setq last-command nil)` 1,003.6 against 257.0. (R1, R2.)
2. **Host pseudovector records.** Thirteen object kinds (process, thread,
   mutex, condition variable, private obarray, window configuration, font,
   module function, user pointer, three tree-sitter kinds, SQLite) are a
   generic `RecordState { id, owner, type_tag, slots: Vec }` found by id
   through a registry, with eleven side tables keyed by that id, a sweep
   purge pass and a census by formula. GNU has one struct per kind. Lisp
   sees it in `memory-use-counts`: `make-mutex` conses 6 vector cells (GNU
   9), `make-thread` 6 (GNU 64), `obarray-make` 6 (GNU 2),
   `current-window-configuration` 60 (GNU 121). A lock and unlock of a mutex
   costs 1,726.6 with fifty other mutexes alive (GNU 709.0): the side tables
   are scanned linearly. (R6-R10.)
3. **`nil` and `t` are two things each**: the ABI words 0 and 48, and an
   allocated cell elsewhere that a per-editor table maps them to.
   `(get nil 'foo)` costs 521.6 against GNU's 388.0, where `get` of any other
   symbol costs 220.6 against 338.0. (R13.)
4. **Identity caches, dead machinery and replacement Lisp**: a snapshot of
   the obarray for `mapatoms` (Lisp-visible: GNU's `mapatoms` sees a symbol
   its callback interns, Emaxx's does not), a copy of each case-folding
   table's ASCII part revalidated by a global char-table store count, a
   charset attribute cache with its own epoch, a Rust registry of ERT tests
   fed by intercepting every `put` (`put` 564.6 against 399.0), a native
   timer model only tests feed, reader placeholder objects, a dead function
   binding generation, a dead cons-mutation snapshot. (R3, R4, R5, R11, R12.)
5. **The charset and coding-system tables** are host vectors and maps where
   GNU keeps Lisp hash tables of attribute vectors, plus synthetic "books"
   that charge `hash_table_allocated_bytes` for the Lisp tables that do not
   exist. `encode-char` 733.6 against 493.0, `char-charset` 634.6 against
   535.0, `coding-system-get` 806.6 against 708.0. (R11, R12.)
6. **Accounting.** The cons block's 8-byte weak-reference serial (A3.3) is
   read by no runtime code, only by tests and assertion messages, and costs
   a third of each cons block (1,344 conses a block against GNU's 2,030).
   `garbage-collect` reports every free count as 0 (hard-coded); live bytes
   use GNU's symbol and string sizes while the cells are 64 and 48 bytes;
   `intervals-consed` counts make_interval call sites of a structure that
   allocates no intervals. (R14, R15, R18.)
7. **The image** (A4.1). Today 14,176 of 18,001 symbols, every cons, string
   and vector are mapped in place, so the milestone's note is partly
   stale. What is still rebuilt at each load: 3,825 symbol records with
   their fields installed one by one (all forwarded, built-in, uninterned
   or private symbols), 5,901 native subrs, 485 hash tables, 24 host
   records, 134 floats, the buffers, markers and overlays, and 52 root
   groups converted from Lisp lists back into host tables. Marks of mapped
   objects are written into the mapped pages (GNU: a separate dump bitset),
   and a first collection dirties 2.3 MB of them (private dirty 19,080 →
   21,360 kB; GNU 17,744 → 17,744). `Loader::load` is 63.6M instructions; GNU's
   whole non-native pdumper_load is about 29M. (R16, R17.)

**Headline counts** (uncovered by any plan; §1 lists each with file:line):
22 registries and id- or name-keyed side tables, 6 mirrors, 5 identity
caches (one a necessary deviation), 2 agreement checks, 9 conversion
layers and mutation notifications, 3 replacement-Lisp mechanisms, and 12
groups of comments judged as migration adapters (7 removed by this plan,
2 shared with d13/d14, 1 left to d13, 2 not adapters). Covered elsewhere:
11 registries, 2 mirrors, 4 identity caches.

## 1. Inventory

### 1.1 Method

`grep` of runtime code (`src/` less binaries, `tests.rs`, `tests/`, the
compat runtime tests) for maps and sets in struct fields and statics (103
declarations, scratch `maps.txt`), for `_id`/`record_id`/`find_*` lookups,
for "cache", "epoch", "generation", "mirror", "shadow", "registry",
"adapter", "bridge", "legacy", "compat", "until", "for now", and a read of
`InterpreterState` (eval.rs:6686-7263), the allocator, the loader and the
census. Costs are callgrind instructions a loop iteration of a
byte-compiled loop at 100,000 and 300,000 iterations (the difference over
200,000), `cg-table.py`'s method; the empty loop costs 116.0 in GNU and
71.6 in Emaxx (`base.el`). Lisp-visible differences were probed in both
editors with the same file.

### 1.2 Registries and side tables keyed by an object's id, address or name

| # | Where | What it keys | GNU keeps instead | Lisp-visible? (probe) | Cost on an ordinary path | Plan |
|---|---|---|---|---|---|---|
| G1 | `RecordRegistry` eval/record_registry.rs:21-104 (BTreeMap id → record, 32-slot recent cache); `records` eval.rs:6983; `next_record_id` 7027; `record_owner` 6985, `next_record_owner` eval.rs:1389 | the 13 host record kinds (`RecordKind` eval.rs:1275) by a u64 id | nothing: a Lisp_Object is the struct's pointer (`XPROCESS (p)->name`) | indirectly, through G4-G11 | `find_record` 42 sites, `record_value` 68, `record_ref` 14 | none |
| G2 | `RecordIdsByType` eval.rs:4027, field 6989 | record ids by type name (obarray census) | nothing | no | small | none |
| G3 | `FREED_RECORDS` alloc/vectors.rs (thread-plan P4), `purge_freed_records_in_live_states` eval.rs:1425 | ids the sweep freed, purged from G1 and the side tables after every collection | nothing (a dead pseudovector is just freed) | no | every collection: a pass over each live state's registry and tables | none |
| G4 | `process_states: Vec<ProcessState>` eval.rs:7235 (`ProcessState.record_id` 3570), `find_process_state` threads.rs:441 (151 uses) | process fields by record id, linear | struct Lisp_Process, 360 bytes (gdb) | counts: GNU's process object is 45 words | `process-name`: 392.6 (GNU 371.0); with 21 processes alive, of the last made: **525.6** (GNU 371.0) | none |
| G5 | `thread_states` eval.rs:7219 (`ThreadState` eval.rs:2043), `find_thread_state` threads.rs:414 | thread fields by record id, linear; also scanned for every thread record the mark phase traces (eval.rs:5044) | struct thread_state, 520 bytes | `make-thread` conses 6 vector cells (GNU 64; counts2.el) | `thread-name` 381.6 (GNU 366.0) | none |
| G6 | `mutex_states` 7224 (`MutexState` 2061), `find_mutex_state_mut` threads.rs:426 | by record id, linear | struct Lisp_Mutex, 80 bytes | `make-mutex` 6 cells (GNU 9) | lock + unlock 726.6 (GNU 709.0); **1,726.6 with 50 other mutexes** (GNU 709.0) | none |
| G7 | `condition_variables` 7225 (`ConditionVariableState` 2069, holds `mutex_id: u64`) | by record id | struct Lisp_CondVar, 72 bytes | `make-condition-variable` 12 cells (GNU 17 with its mutex) | rare | none |
| G8 | `sqlite_handles: Vec<(u64, SqliteHandleState)>` 7017 | by record id | struct Lisp_Sqlite | census counts 0 for the kind (`gnu_vector_slots`, eval.rs:1314-1318) | rare | none |
| G9 | `treesit_queries`, `treesit_parsers`, `treesit_nodes` 7019-7023 | by record id | struct Lisp_TS_Parser/Node/Query | census 0 | rare | none |
| G10 | `ModuleState.functions: HashMap<u64, ModuleFunction>`, `.pointers: HashMap<u64, UserPointer>` modules/mod.rs:41-42 | module functions and user pointers by record id | struct Lisp_Module_Function (72), Lisp_User_Ptr (24) | counts | each module call: a map lookup | none |
| G11 | `fd_thread_locks: HashMap<i32, u64>` eval.rs:6716 | descriptor → thread record id | `fd_callback_info[fd].thread`, a thread pointer | no | process I/O waits | none |
| G12 | `standard_obarray_id: u64` eval.rs:6826 and private obarrays as `RecordKind::Obarray` records | the obarray objects by id | struct Lisp_Obarray, 24 bytes | `obarray-make` 6 cells (GNU 2) | private intern 3,662 (GNU 2,421; d14's probe, part of it this lookup) | d14 covers the obarray id in the host text only |
| G13 | `TerminalState.keyboard: HashMap<SymbolName, Value>` eval/terminal.rs:31 | the KBOARD variables by symbol | struct kboard's KVAR fields (200 bytes) | no | see M2 | none |
| G14 | `builtin_doc_offsets: HashMap<String, i64>` eval.rs:7188 | DOC offsets by subr name text | `Lisp_Subr.doc` | no | `documentation` of a subr | none |
| G15-G17 | `charset_id_index` 6893, `charset_alias_index` 6895, `coding_system_hash` 6957 (+ `charset_ids`, `charset_aliases`, `charset_plists`, `charset_defs`, `charset_supplementary`, `charset_unified`, `iso_charsets` Vecs/sets 6889-6942) | charsets and coding systems by symbol | `Vcharset_hash_table` and `Vcoding_system_hash_table`, Lisp hash tables of attribute vectors; `charset_table`, a C array | `define-charset`/`define-coding-system` counts; probe pending (R11/R12 S0) | `char-charset` 634.6 (GNU 535.0), `encode-char` 733.6 (493.0), `coding-system-get` 806.6 (708.0), `coding-system-p` 413.6 (431.0) | none |
| G18-G19 | `CompositionIndex.by_hash` eval.rs:3888, `GstringCache.by_hash` 3903 | compositions and glyph-strings by `equal` hash | `composition_hash_table`, `gstring_hash_table`: Lisp hash tables | not measured | composition paths only | none |
| G20 | `IdentityHasher` types.rs:37 ("bridge indexing") | the hasher of G10-G19's maps | nothing | — | — | goes with them |
| G21 | `RecordIdsByType`'s sibling `record_kind_code` image codes pdumper/context.rs:156 | records by kind code in the image | GNU dumps each PVEC by its own dumper | — | — | goes with G1 |
| G22 | `Kind::Record` vs `Kind::LispRecord` (types.rs:1943-1948, decode 2240-2248, `record_has_inline_slots` generic_records.rs:119) | a PVEC_RECORD's header decides which | one PVEC_RECORD | no | every decode of a record: one more header test | none |

**Covered elsewhere:** buffers (d13: 9), `LIVE_STATES` and `HOST_SYMBOLS`
(thread plan: 2). **GNU's own, kept:** `BLOCKS` alloc.rs:129-148 (alloc.c's
mem tree), `HEAP_ROOTS` alloc.rs:735 (SAFE_ALLOCA_LISP regions),
`lface_id_to_name` (xfaces.c's), `frame_states` (Vframe_list), `terminals`
(terminal_list), `composition_states` (composition_table, an append-only C
array in GNU too), `fontset_table` (a Lisp vector), `STRING_CHAR_BYTE_CACHE`
(fns.c's), `SEARCHBUFS` (search.c's).

### 1.3 Mirrors and shadow copies of state GNU keeps once

| # | Where | Duplicates | GNU keeps | Lisp-visible? | Cost | Plan |
|---|---|---|---|---|---|---|
| M1 | `FORWARDED_EVAL_CELLS` eval/variables.rs:11-22: `quit_flag`, `inhibit_quit`, `throw_on_input`, `overriding_plist_environment`, `load_path`, `max_lisp_eval_depth`, `debug_on_next_call`, the symbols-with-pos flag, `undo_inhibit_record_point`, the orderly-shutdown flag (fields eval.rs:6701-6726, `load_path` 7211); kept in step by `update_forwarded_eval_cell` variables.rs:1589 (a scan of the ten keys), `refresh_forwarded_eval_cells` 1678, the store slow path `set_global_binding_resolved` 1837-1878 (`STORE_EFFECT` bit, alloc/symbols.rs:222-264) | the symbol's value cell, which holds the same value | the C variable (`Vquit_flag` ...); the symbol is SYMBOL_FORWARDED to it (Lisp_Objfwd/Intfwd/Boolfwd) | no (probed `max-lisp-eval-depth` after `makunbound` + `setq`: both `(excessive-lisp-nesting 11)`) | **setq inhibit-quit 932.6 (GNU 248.0)**, setq print-length 120.6; **let inhibit-quit 1,312.6 (GNU 630.0)**, let print-length 249.6 | none (d13 S4 *adds* `case-fold-search` and `parse-sexp-lookup-properties` to it: trap T9) |
| M2 | KBOARD variables: `KBOARD_FORWARD` alloc/symbols.rs:220 + G13's map; `set_terminal_keyboard_value`/`terminal_keyboard_value` eval/terminal.rs:1300-1330; `is_keyboard_variable` types/symbols.rs:1435 and terminal.rs:1272; the 14 names types/symbols.rs:1449 | the cell's value and the map's | struct kboard's field, the symbol SYMBOL_FORWARDED with a Lisp_Kboard_Objfwd | no | **setq last-command 1,003.6 (GNU 257.0)**; `last-command`, `real-last-command`, `prefix-arg` and their kin are set each command | none |
| M3 | `ert_tests: Vec<ErtTestDefinition>` eval.rs:7089, filled by `ert_set_test` eval/ert.rs:29-62, which `put` calls for every `ert--test` property (dispatch/buffer_edit.rs:1675-1684); dumped (dump_roots.rs:813, root `ErtTests`); read by `discovered_tests` for the embedder's report (batch.rs:205) | the `ert--test` plist entry (name, body, tags, expected result, file copied out) | the plist alone (ert.el owns the registry) | the plist is GNU's; the copy outlives `ert-make-test-unbound`, which is `cl-remprop` (ert.el:159-162) and never reaches `put` (retention, §1.9) | **put 564.6 (GNU 399.0)**: `bare_symbol_name` (dispatch/misc.rs:237) allocates a Rust String of every property name to compare it with "ert--test" | none |
| M4 | nil and t: the words 0 and 48 (types.rs:1973-1975) and the cells `Symbols.builtins` types/symbols.rs:970, reached through `builtin_boolean` (types/symbols.rs:1274; 59 runtime sites), `note_builtin_boolean` 1249, `BUILTIN_NIL`/`BUILTIN_T` state bits alloc/symbols.rs:207-208, `Value::Symbol`'s test types.rs:2015-2019, `mark_names`' special case types/symbols.rs:1466-1480 | one symbol, two identities | `lispsym[0]` and `lispsym[1]`: the words are offsets from lispsym, so word 0 *is* nil's cell | not by these reads (D128, in milestone M3, is the evaluator's handling of them) | **get nil 521.6 (GNU 388.0)** where get of another symbol is 220.6 (338.0); symbol-plist nil 384.6 (354.0); symbol-name nil 103.6 like any symbol | none (the progress map, docs/runtime-representation-progress.md:1750, names it a migration adapter) |
| M5 | GC trigger state per native runtime: `NativeGcState` native_comp/runtime.rs:6045 inside each `NativeRuntime.heap` (one per editor's `NativeCompilerState`, native_comp/state.rs:15, and the loader's registered runtime), with `ACTIVE_GC`/`ACTIVE_GC_TRIGGER` TLS copies runtime.rs:712-716, the process total `LISP_ALLOCATED_BYTES` 950 | consing_until_gc and gc_threshold, selected by context (`with_current_runtime` 969, the interpreter fallback 1050) | one `consing_until_gc`, one `gc_threshold` (alloc.c) | no: under equal settings 2M conses collect 40 times in both, 200k strings 16 times in both (lisp-visible.el) | maybe_gc: a TLS load and compare (cheap) | thread plan touches `ACTIVE_NATIVE_HEAP` only |
| M6 | `HostTableBooks` alloc/vectors/hash_tables.rs:583-620 in `charset_table_books` eval.rs:6897 and `coding_table_books` 6960 | the size, count and `hash_table_allocated_bytes` share of two Lisp hash tables that do not exist | the tables themselves | the allocated-bytes total | charset/alias definitions | none |

**Covered elsewhere:** the buffer's liveness and base copies (d13, done),
the symbol host text beside the Lisp name (d14).

### 1.4 Identity caches

| # | Where | Keyed by | GNU | Lisp-visible? | Cost | Plan |
|---|---|---|---|---|---|---|
| I1 | `known_symbols_cache` eval.rs:6815, `obarray_epoch` 6817, `known_symbols_shared` eval/bindings.rs:1043-1070; users completion.rs:99, 732, dispatch/misc.rs:1661 (`mapatoms`) | (symbol count, removal epoch) | map_obarray walks the buckets live (lread.c) | **yes**: a callback that interns 200 symbols during `mapatoms` sees them in GNU (`seen-new=t`), not in Emaxx (`nil`) (lisp-visible.el) | a Vec of every symbol rebuilt after any removal | d14 covers only the name filter inside it |
| I2 | `CANON_CACHE` primitives/search.rs:96, `canon_for` 329-357 (an Rc copy of a canonicalization table's ASCII part) | table address and the global char-table store count | RE_TRANSLATE reads the char-table (CHAR_TABLE_REF_ASCII for ASCII) | no | `canon_for` 36 a case-folding `looking-at` (d13 §3's measurement) | d13 names it "a char-table item", unplanned |
| I3 | `charset_table: RefCell<HashMap<SymbolName, Rc<CharsetInfo>>>` eval.rs:6934 with `charset_epoch` 6933 | charset name, emptied on any charset change | `charset_table[id]`, filled at definition (CHARSET_FROM_ID) | no | part of G15's costs | none |
| I4 | `handler_search_memo` eval.rs:7262 (`HandlerSearch` 7275) | error box and condition addresses, handler generation, epoch | signal_or_quit searches once and longjmps | no | a signal through 20 frames 11,322.4 (GNU 7,248.3) | none: **necessary deviation** (§2.6) |
| I5 | `RecordRegistry.recent` record_registry.rs:21-24 | id modulo 32 | none | no | every `find_record` | goes with G1 |

**Covered elsewhere:** `AddressNames` (d14 S8); the verifier's `CACHE`,
`VERIFIED`, `CLOSURES` (d17, kept with its constraint). **GNU's own:**
`STRING_CHAR_BYTE_CACHE`, `SEARCHBUFS` (whose entries now carry the
syntax table's identity as GNU's, search.rs:22-35).

### 1.5 Agreement and consistency checks

| # | Where | Checks | GNU | Plan |
|---|---|---|---|---|
| A1 | `ConsMutationSnapshot` types.rs:72-175 ("temporary derived-cache validation for keymap and syntax views") | words of weakly held conses still equal a snapshot | none | none. **Dead in runtime code**: its only users are tests (types.rs:5005-5088, native_comp/runtime.rs tests); the module-wide `#![allow(dead_code)]` hides it |
| A2 | `ImageCells` alloc.rs:247-330 (`note_marked` on every first mark of an image cell, `unchanged`, `set_live`) | the image cells marked this epoch equal those the last reading sweep left, to skip reading image blocks | sweeps never visit the dump; marks are in a dump bitset | none |

The checked build's heap verifier (`VERIFY` alloc.rs:2114) is a debugging
aid outside ordinary paths and stays.

### 1.6 Conversion layers and mutation notifications

| # | Where | Converts or notifies | GNU | Lisp-visible? | Cost | Plan |
|---|---|---|---|---|---|---|
| C1 | nil/t word ↔ cell (M4) | 59 sites | none | no | M4 | none |
| C2 | `ReaderForm` placeholders: `Kind::ReaderForm` (42 sites, 19 files), `literal_object` reader.rs:956, `materialize_read_object_literals` eval/macros.rs:181 (22 sites), `intern_symbols_in_value` eval/variables.rs:1115 | a reader without a context builds placeholder objects that a second pass makes into the real ones and interns | read0 builds and interns as it reads | no: every production reader has a context (print.rs:1049, 1330, loading.rs:1113, mod.rs:918); only the embedder's `--eval` (batch.rs:216-237) and tests read without one | none on ordinary paths | none |
| C3 | `Kind::Record`/`Kind::LispRecord` (G22) | — | — | — | — | — |
| C4 | `CHAR_TABLE_STORES` alloc/vectors/char_tables.rs:11-32, raised at char_tables.rs:86, 168, 229, 698 and vectors.rs:932 | every char-table store, for I2 and `translate_stamp` (search.rs:614-620) | `clear_regexp_cache` on `modify-syntax-entry` only (syntax.c:1278) | no | 3 instructions a char-table store | none |
| C5 | `charset_epoch` (I3) | any charset change | none | no | — | none |
| C6 | `obarray_epoch`, `note_obarray_removal` bindings.rs:1076 (I1) | any removal | none | via I1 | — | none |
| C7 | the `put` interception (M3) | a property store notifies the ERT mirror | none | no | M3 | none |
| C8 | `function_binding_generation` eval.rs:7070, bumped at bindings.rs:1106 | **written, never read**: what it invalidated is gone | none | no | one add a function-cell store | none |
| C9 | the 52 root groups: host tables written as Lisp lists (eval/dump_roots.rs) and rebuilt by `install_root_group` at every load (2.19M instructions at startup) | charsets, coding systems, compositions, fontsets, ERT tests, the native timers, the detached variables, the buffer alist ... | staticpro'd Lisp objects are mapped; C arrays like charset_table are dumped as data (pdumper.c dump_charset_table) | no | each startup | partly d13 (buffer alist) |

`string_text()` (184 runtime sites, 44 files) copies a Lisp string into a
Rust `String`, and the raw-byte sentinel adapters (reader.rs:1712,
coding.rs:313, print/output.rs:338) convert raw bytes to U+E080..E0FF.
These are transient copies, not a second mutable payload; buffer text is
d13's (S5); the hot string cases are d13 §3's "strings side of A3.6"
(`StringText::new` 64 in `string-match`). Not staged here; listed for A3.6.

**Covered elsewhere:** `CODE_CHANGES` and `VECTOR_SWEEPS` (d17), the
buffers' edit serials (d13).

### 1.7 Replacement Lisp

| # | Where | Replaces | Reached by | Plan |
|---|---|---|---|---|
| L1 | the ERT registry (M3) and the Rust runner `run_ert_tests_with_selector` eval/ert.rs:109 (cfg(test)) | ert.el's test registry | production: the embedder report; tests | none |
| L2 | native timers: `pending_timers: Vec<ScheduledTimer>` eval.rs:7239 (`ScheduledTimer` 3855), `run_pending_native_timers` threads.rs:4802, dumped as root `TimerList` (dump_roots.rs:842, 1373) | timer.el's `timer-list` | **only tests**: the one producer, `schedule_timer_after` threads.rs:3751, is cfg(test); production timers are timer.el's | none |
| L3 | the embedder's batch actions `run_batch_actions` batch.rs:180-250 (`--eval` read without context, an intern walk, materialize) | startup.el's command-line-1 for `-l`, `--eval`, `-f` | the library entry `run_batch`/`run_batch_with_actions` (tests, the compat helper); the `emaxx` binary uses startup.el (`run_batch_through_normal_top_level`, batch.rs:162) | none |

### 1.8 Comments that say adapter, bridge, legacy, compat, until, for now

Judged one by one (`until` has 400 hits; a sample of 60 are descriptions
of GNU's own timing, "until the next collection" and the like, and are
not adapters):

| Comment | Judgement | Removed by |
|---|---|---|
| types/symbols.rs:1433 "the existing terminal forwarding adapter ... until keyboard bindings use an allocated Lisp_Fwd redirect" | adapter (M2) | R2 |
| alloc/symbols.rs:15-17, 199-201 ("remaining host name and localized/forwarded adapters"; `C_SLOT` "a migration adapter") | adapter: host name (d14 S7), forwarded (R1, R2), localized per-buffer (d13 S11) | R1/R2, d14, d13 |
| eval/symbol_cells.rs:7, 456, 471-473, 751 (localized value and enumeration adapters) | adapter | d13 S11, R1 |
| eval/bindings.rs:400 "the remaining native slot adapter" | adapter (C slots) | R1 |
| alloc/vectors/generic_records.rs:119-121, eval.rs:5036 "the remaining host pseudovector adapter" | adapter (G1) | R6-R10 |
| pdumper/context.rs:3030 "the remaining dedicated-slot adapter" | adapter | R1, R17 |
| pdumper/image.rs:272 "legacy mutable-string wire type" | image-format leftover | the first stage that changes the format (R4a) |
| native_comp/runtime.rs:17781 "the remaining host adapter" (a test's overlapping record ids) | adapter (G1) | R10 |
| eval.rs:7240 "source-loaded callbacks stand in for GNU's byte-compiled Lisp": `deferred_defsubst_unbindings` 7244, `defer_unloaded_defsubst` bindings.rs:1326-1362 (macros.rs:429; begun at interactive.rs:2033) | adapter with a Lisp-visible effect: while a timer runs, `defalias NAME nil` of a defsubst during `unload-feature` is deferred until the timer returns | R5 |
| reader.rs:1712, coding.rs:313, print/output.rs:338 (raw-byte sentinels, host-text consumers) | text-representation adapters | d13 S5 (buffers); strings unplanned (§1.6) |
| completion.rs:80-163 "legacy vector obarray", bytecode.rs:602 `ArgSpec::Legacy`, system.rs:496 `legacy_unsigned_id` | **not adapters**: GNU's own legacy forms | — |
| tty.rs:10 "deliberately minimal for now", processes.rs:3233, eval/ert.rs:179 | not runtime-representation adapters | — |

### 1.9 The collector: what is traced twice, what is retained only because a registry or mirror holds it

No object is marked twice: every mark is the epoch word or bit
(`MarkBit` types.rs:213, the block bitmaps), so a second visit returns at
the test. What is *walked* twice or for nothing:

- `buffer_locals` is iterated twice in `mark_static_roots_into`
  (eval.rs:5689-5693 the symbols, 5718-5722 the values). The symbols are
  interned and already marked through the obarray. d13 S11 removes the map.
- Every thread record traced scans `thread_states` (eval.rs:5044:
  `find_thread_state`, linear): quadratic in the number of threads. R6.
- nil and t are marked through `mark_names`' special path
  (types/symbols.rs:1466-1480) for each symbol table (the host one and the
  active editor's). R13.
- After every sweep, `purge_freed_records_in_live_states` (eval.rs:1425)
  walks each live state's registry and side tables (G3). R10.
- An image cell first marked raises `ImageCells.marked` (A2); the sweep
  compares counts to decide whether to read image blocks. R16.

Retained only by a mirror or registry:

- **M3**: the body, tags and file of a test that `ert-make-test-unbound`
  (or a later `put` of nil) removed stay in `ert_tests`, rooted
  (eval.rs:5912) and dumped. GNU frees them with the plist entry. R5.
- **L2**: nothing in production (the list is always empty there), but the
  roots, the dump slot and the copy code exist for it. R4.
- The side tables G4-G7 hold Lisp values by id. Processes and live threads
  are GNU roots too (Vprocess_alist, all_threads), so no extra retention;
  mutexes' and condition variables' names are purged with their records
  (eval.rs:5274-5282). No retention beyond GNU's, but one more pass.
- `known_symbols_cache` (I1) holds symbol words it does not root; it is
  never used across a removal (the epoch), so it neither retains nor
  dangles, but it keeps a Vec of every symbol name alive between walks.
- `detached_forwarded_variables` (eval.rs:6765) roots the C side of a
  `makunbound` DEFVAR, which GNU's staticpro of the C variable also
  retains. Not extra.

### 1.10 The dumper and the loader

**GNU after load** (pdumper.c, pdumper.h): the file is mapped private
(`dump_mmap_contiguous`); `dump_do_all_dump_reloc_for_phase` adjusts each
pointer word in place (597,762 relocations, 21.9M instructions self, at
this host's startup); emacs relocations copy the dumped contents of the
builtin symbols into `lispsym` and set the staticpro'd C variables;
`thaw_hash_tables` (1.2M) rebuilds each hash table's index in place;
RELOC_NATIVE_SUBR and RELOC_NATIVE_COMP_UNIT fix native code
(dlopen/dlsym). A dumped object is recognised by `pdumper_object_p`, an
address-range test (pdumper.h:162). Its mark is a bit in
`dump_private.mark_bits`, one per DUMP_ALIGNMENT word of the hot region
(`pdumper_set_marked_impl`, pdumper.c:5274), swapped and cleared at each
collection (`pdumper_clear_marks_impl` 5287); cold objects (string data,
bool vectors) count as always marked (alloc.c:4262-4271). The sweeps
iterate the heap's own blocks only, so a dumped object is never swept,
freed or counted in `total_bytes_of_live_objects`; dead dumped objects
stay. GNU's own startup collects once (`garbage_collect` 52.6M, of which
marking dumped char-tables is most); `pdumper_marked_p_impl` and
`pdumper_set_marked_impl` are 8.3M of it.

**Emaxx after load** (`Loader::load` pdumper/load.rs:819-1366,
`install_image` eval/image_install.rs:47-115):

| Object | Today | Startup cost (callgrind, inclusive) |
|---|---|---|
| conses | mapped: the image's cons blocks are heap blocks where they lie (`adopt_cons_blocks` 1454), fields relocated in place (`relocate_conses` 1836) | 13.2M |
| strings | mapped string blocks and data (`adopt_string_blocks` 1495); `check_character_count` validates each (7,356 calls) | 1.4M validation |
| vectors, closures, Lisp records, char tables, bool vectors | mapped in vector blocks (`adopt_vectors` 1580, `relocate_vectors` 1636) | 10.0M |
| symbols | **14,176 mapped** (`adopt_symbol_blocks` 1697, filed into the obarray one by one: `file_image` 2.4M); **3,825 rebuilt** from records (`symbol_of_record` 2077: `intern_image`, `make_symbol`, `make_private`) because `mapped_symbol_state` (context.rs:134) and `image_state` (alloc/symbols.rs:707-723) exclude built-in, nil/t, C_SLOT, INT_FORWARD, KBOARD_FORWARD, STORE_EFFECT, BUFFER_SLOT, STORE_CONVERTS, trapped-write, uninterned and private symbols; each record's fields installed by `install_symbol` (image_install.rs:250) | 1.4M + 0.6M, and a SipHash set of 35,664 symbol hashes in `pdumper_load` 5.2M |
| native subrs | **5,901 rebuilt** (`NativeFunctionRef::blank`, `set_arity`/`set_fields`/`set_image_names`), their names read as C strings (`image_c_string` 2.8M) | 4.3M |
| native compilation units | 87 rebuilt (`NativeUnitRef::new`) and reopened by `load_dumped_code` (20.9M, the dlopen work GNU also does) | — |
| hash tables | **485 rebuilt**: `make_hash_table_value` then 9,809 `insert`s with `standard_hash_code` | 2.0M (GNU's thaw 1.2M) |
| host records | 24 rebuilt (`install_record` with `vec![Nil; n]` slots, then filled) | small |
| buffers, markers, overlays | rebuilt (`BufferRef::for_restore`, `load_buffer`, 4/12/4) | small; d13 |
| floats, bignums, the empty string, the zero vector | rebuilt in phase 1 (134 floats) | small |
| frames, terminals, windows | dead objects made anew (GNU nils them too) | — |
| root groups | 52 reinstalled from their Lisp values (`install_root_group`) | 2.2M |
| block registry | `register_image_blocks` inserts every mapped block into BTreeMaps | 2.0M |
| marks | in each object or block: cons and vector block bitmaps at the block's start, symbol and string cells' mark words, all inside the mapped pages | private dirty 19,080 → 21,360 kB at the first collection (GNU 17,744 → 17,744; rss.el) |

`Loader::load` totals 63.6M; with `pdumper_load`'s own 3.1M, the SipHash
set 5.2M and the install, the non-native load is about 73M against GNU's
about 29M (dump_do_dump_relocation's pointer work, pdumper_load's self
3.7M, thaw 1.2M). Emaxx's whole `-Q --batch` startup is still lower,
129.8M against 152.2M, because GNU collects once at startup.

### 1.11 Allocation accounting

**GNU's seven counters** (alloc.c), raised at: `make_interval`
(intervals_consed, alloc.c:1513), `allocate_string` (strings_consed,
1913), `allocate_string_data` (string_chars_consed += nbytes, 2597),
`make_float` (2769), `Fcons` (2894), `allocate_vectorlike`
(vector_cells_consed += len, the words after the header, 3642),
`Fmake_symbol` (3987) and `syms_of_alloc`'s `symbols_consed +=
ARRAYELTS (lispsym)` (8207); DEFVAR_INT, restored from the dump.

**Emaxx's** (alloc/counters.rs): the same seven words, raised at
`allocate_float` alloc.rs:600, `allocate_cons` 1807, `allocate_symbol`
alloc/symbols.rs:899, `allocate_string` alloc/strings.rs:457-458,
`allocate_vectorlike` alloc/vectors.rs:601, and `note_intervals`
counters.rs:54 at the points intervals.c would call make_interval
(intervals.rs:629, 752, 769, 1019, 2263, print.rs:498). The symbols forward
to the words (`forward_to_counter`); the loader stores the image's values
(pdumper/mod.rs:458-468).

**What the probes show** (counts.el, counts2.el; deltas of one call, GNU /
Emaxx, the order conses floats vector-cells symbols string-chars
intervals strings, the probe's own 7 conses included in both): equal for
cons, float, vector, record, strings (unibyte and multibyte), symbol,
propertized string, bool vector, hash table, marker, overlay, closure,
char table, finalizer, intern, format, keymap, puthash, make-byte-code,
match-data, vconcat. Different:

| Allocation | GNU | Emaxx | Cause | Plan |
|---|---|---|---|---|
| get-buffer-create | (9 0 128 0 12 0 2) | (7 0 45 0 12 0 2) | buffer layout | d13 S10 |
| insert into a temp buffer | (19 0 133 ...) | (8 0 50 ...) | buffer | d13 |
| bignum | 2 cells | 4 | `LispBignum(BigInt)`: num-bigint's Vec (3 words) and sign | §2.6, R15 |
| make-mutex | 9 | 6 | host record | R6 |
| make-condition-variable | 17 | 12 | host record | R6 |
| make-thread | 64 | 6 | host record | R6 |
| obarray-make | 2 | 6 | host record | R8 |
| current-window-configuration | (15 0 121 ...) | (11 0 60 ...) | host record and saved windows | R8 |

**Not counted, or counted by model:** `intervals-consed` counts make_interval
*events* of a gap sequence that allocates no interval objects
(counters.rs:15-20, intervals.rs:50-80): the count equals GNU's on the
probes but is not an allocation count (B19). Host storage behind Lisp
objects is not in any counter, as GNU's xmalloc'd storage is not:
`RecordState.slots` and the side-table states (G4-G11), `RefCell<Buffer>`
(d13), `FrameState`, `TerminalState` and the KBOARD map, the charset and
coding host tables, BigInt limbs (GNU's mpz limbs are not counted either).

**The census** (`garbage-collect`'s report, dispatch/misc_keymaps.rs:1653-1720):
every free count is the literal 0 (GNU: `(conses 16 1936 11311)` after a
collection that freed 100,000 conses; Emaxx `(conses 16 1761 0)`; free.el),
though the sweeps compute `FREE_CONSES` (alloc.rs:351) and the others.
Sizes printed are GNU's: symbols 48 (the cell is 64, alloc/symbols.rs:813),
strings 32 (the cell is 48: `SharedStringState` 32 plus `borrows` 8, the mark
word 4 and four flag bytes, alloc/strings.rs:28-39). Host record kinds are
counted by `gnu_vector_slots` (eval.rs:1292-1320, used at
alloc/vectors.rs:1439 and 1590): GNU's size, not the object's, and 0 for
fonts, tree-sitter kinds and SQLite. `total_bytes_of_live_objects`
(eval.rs:5098) uses GNU's 48 and 32; its doc comment (5094-5096) says
"symbol and string headers at this allocator's actual cell sizes", which
the code does not do.

**The cons block** (alloc.rs:60-72, 1346-1430): 32,760 usable bytes hold
1,344 conses: each 16-byte cons, an 8-byte serial slot (`serials`), and
three bits (`allocated`, `marked`, `serial_given`). GNU's block holds 2,030
(one mark bit a cons, CONS_BLOCK_SIZE alloc.c:2784). The serial exists for
`WeakConsRef` (alloc.rs:1671-1700), whose users are `ConsMutationSnapshot`
(A1, dead in runtime code), `allocated_serial` (alloc.rs:1968, cfg(test)),
the checked build's verifier messages (alloc.rs:2137-2149, 2225) and 39
test sites (eval_01.rs 6, types.rs 15, native_comp/runtime.rs tests 18). No
runtime path reads it. The `allocated` bit is read by `mem_find_cons`
(conservative scanning) and checked native-word decoding; GNU marks a free
cons by its car (`dead_object ()`), not by a bit.

**Collection counts under equal settings** match on the probes (40 and 16
collections). The locked suite's cons-allocation difference (GNU 0,
Emaxx 3 collections a sample) is HANDOVER's: GNU's heap keeps the previous
sample's two million conses through a stale stack word, so its threshold
(gc-cons-percentage 1.0) is past the sample; from equal heaps the two
collect alike.

## 2. Target design (for what no other plan covers)

### 2.1 Forwarded variables: one copy, GNU's redirect

A symbol whose value C owns is SYMBOL_FORWARDED with a forward descriptor,
as lisp.h's `union Lisp_Fwd`: `Objfwd` (a `Cell<Value>` field of the
interpreter state: Vquit_flag, Vinhibit_quit, Vthrow_on_input,
Voverriding_plist_environment, Vload_path), `Intfwd` (an i64 field:
max_lisp_eval_depth; alloc.c's counters already are), `Boolfwd` (a bool
field: debug_on_next_call, symbols_with_pos_enabled, undo_inhibit_record_point,
attempt_orderly_shutdown), `Kboard_Objfwd` (an offset into the current
kboard), `Buffer_Objfwd` (d13 S11). The symbol's payload holds the
descriptor (the payload union already holds `counter: &'static AtomicI64`
for Intfwd, alloc/symbols.rs:279-286). Reads are `do_symval_forwarding`,
stores `store_symval_forwarding` (with the store's own C side effect, such
as the call-depth gate Emaxx keeps, done by the store of that field and
nowhere else). C code reads the field. `set_buffer_internal_2`'s loop over
the new buffer's local bindings that have a forward (buffer.c) replaces
`refresh_forwarded_eval_cells_after_switch` for exactly those bindings.
`makunbound` makes the symbol plain and leaves the field (data.c
set_internal), so `detached_forwarded_variables` is needed only for the
DEFVARs that still have no field of their own.

The KBOARD's fourteen Lisp variables are a `Kboard` struct of
`Cell<Value>` fields in keyboard.h's order, owned by the terminal object
(GNU's `t->kboard`), and `current_kboard` is the selected frame's
terminal's.

**Deviation kept:** the descriptor points into the boxed `InterpreterState`
(its address is stable; eval.rs registers it by that address) rather than a
C global, because Emaxx's editor state is one object, not a set of
globals. A test editor's copy re-points its forwards (trap T6). Cost: a
read or store through the descriptor is a load of the payload and one of
the field, what GNU's `*XOBJFWD (valcontents)->objvar` does; today a
forwarded variable without the mirror already stores at 120.6 a loop
iteration (`setq print-length`) against GNU's 248.0, and R1 measures the
ten.

### 2.2 nil and t at lispsym

Builtin symbols live in a static array `LISPSYM` (globals.h's lispsym):
first nil, t and unbound, at offsets 0, 48 and 96 once d14 S7 makes the
cell 48 bytes. Every symbol's word is its cell's offset from `LISPSYM`
(lisp.h's `make_lisp_symbol`/`XSYMBOL`), so word 0 is nil's cell, as
GNU's. A heap symbol's word is its address minus `LISPSYM`'s, a link-time
constant: one subtraction to make a word and one addition to read a cell,
which GNU pays too. Then `builtin_boolean` is the constant cell,
`Value::Symbol` has no test, the image refers to nil and t by offset
(GNU's emacs relocation) and the `NilCells`/`TCells` root slots go.
Later (R17) every DEFSYM can be a `LISPSYM` entry, dumped by index.

**Native code is unaffected**: comp.c emits nil as the immediate word and
every other symbol through a relocation (comp.c:1790-1802, `emit_NILP`
1806), never XSYMBOL, so GNU's `.eln` files keep working; the loader writes
the new words into `d_reloc`. Emaxx's own backend (native_comp/backend.rs)
must emit the same.

### 2.3 Host records: one pseudovector per kind, its fields inline

As d3 did for windows: each kind becomes its own vectorlike tag with its
GNU struct's layout (sizes from gdb: thread_state 520, Lisp_Mutex 80,
Lisp_CondVar 72, Lisp_Process 360, Lisp_Obarray 24, save_window_data 112,
Lisp_Module_Function 72, Lisp_User_Ptr 24, struct font 216, and treesit.h's
and sqlite's), its Lisp words traced as mark_vectorlike traces them, the
side-table state as its fields, the holders keeping the object. The id,
`RecordState`, `RecordKind`, `RecordRegistry`, `FREED_RECORDS`, the purge,
`RecordIdsByType`, `gnu_vector_slots` and `Kind::Record` go.
`thread_states` becomes all_threads (the threads linked through their
objects). The census counts each object's actual words, which are then
GNU's.

**Deviations kept**, each owned by the object and freed by
`cleanup_vector` (alloc.c's `cleanup_vector` frees a font's driver data and
a module function's finalizer the same way): a process's
`std::process::Child`, pty and TLS handles; a thread's corosensei stack and
continuation; SQLite and tree-sitter library handles. Rust owns OS
resources through these types and cannot keep them as raw C fields without
re-implementing their drop. Each is one pointer word in the C part of the
struct, so the struct keeps GNU's size; where a Rust type is larger than
GNU's C fields, the excess goes behind that pointer, not into the object.
Cost: one indirection on the paths that use the OS handle (process I/O,
thread switches), none on the Lisp-field accessors the probes measure;
measured by R6b and R7b.

### 2.4 Charsets and coding systems as GNU keeps them

`Vcharset_hash_table` and `Vcoding_system_hash_table` are Lisp hash tables
(an alias is another key to the same attribute vector, as
`Fdefine_charset_alias` does); a charset's attributes are a Lisp vector in
CHARSET_ATTR_* order (its plist is CHARSET_ATTR_PLIST of it) and a coding
system's spec is GNU's `[attrs aliases eol-type]`; `charset_table` is a
Vec of plain `Charset` structs indexed by id (the C array), filled by
`define-charset-internal`; the ordered lists are Lisp lists with
`charset_ordered_list_tick`; names that GNU keeps as symbols (Vsjis_coding_system,
Vbig5_coding_system, coding categories' ids, a terminal's coding) are
symbols or ids, not Strings. `HostTableBooks` goes: the tables count
themselves. Nothing here needs a deviation.

### 2.5 The image: mapped objects as pdumper's

The mapped region is one address range (`ImageBytes`); a mark of an object
in it sets a bit in a side bitset of the region's words
(`pdumper_set_marked`), cleared at each collection; mapped blocks leave the
sweeps' lists (they stay in `BLOCKS.all` for `mem_find`) and are never
freed. Objects the loader still builds keep their image-region blocks
until R17 maps them: forwarded and built-in symbols (their forward
descriptors become emacs relocations, as GNU's `dump_field_emacs_ptr` of a
Lisp_Fwd), hash tables (mapped and thawed in place), native subrs (mapped
Lisp_Subr objects with RELOC_NATIVE_SUBR fixups only), floats.

**Deviation kept:** objects rebuilt because they own host storage
(buffers until d13 ends, host records until R6-R10 end) are swept in their
image-region blocks as now.

### 2.6 Accounting

- The cons block drops the serial: two bitmaps (mark and allocated), about 2,016
  conses a block. **Deviation kept:** the allocated bit (1 bit a cons),
  because Emaxx's free cell's first word is the free-list link where GNU's
  car is `dead_object ()`; adopting GNU's marker is a later option that
  reaches 2,030. Cost: 14 conses a block (0.7% more blocks), and no new work
  on an ordinary path (Fcons already sets the allocated bit).
- `garbage-collect` reports the sweeps' free counts.
- The census prints each kind's actual object size where Emaxx's layout is
  GNU's, and a separate, non-Lisp physical record (the perf harness's)
  states every remaining difference: the symbol cell's 16 bytes of host
  text until d14 S7; the string cell's 16 bytes (`borrows`, which Rust's
  aliasing rules need while a borrow of the bytes is live; the mark epoch
  word; four flags), bignum's 2 extra words (num-bigint's `Vec`), the
  allocated bitmap, image bytes.
- `intervals-consed` becomes an allocation count only when intervals are
  objects (R18, a decision).
- **Necessary deviation kept, I4:** the handler-search memo, because an
  error propagates as a Rust `Result` frame by frame (a longjmp over Rust
  frames with destructors is unsound), so the search GNU makes once is
  asked again at each frame; the memo makes the repeats O(1). Measured
  (`handler-deep.el`, a `signal` caught by a `condition-case` 20
  byte-compiled frames up): 11,322.4 instructions against GNU's 7,248.3,
  and 2,542.4 against 1,328.3 at depth 0, so about 440 a frame unwound
  against GNU's 296; the call's own excess is about 42 a level (lex-rec),
  and the rest is the frame-by-frame return of the error, of which the
  memo is the cheap part. Kept; the per-frame unwinding is d9/d17's
  call-path subject.

## 3. Stages

Ordered by value: what ordinary paths pay or Lisp sees first, then what
only retention, tracing or the image pays. Each stage builds and passes on
its own, is behaviour-neutral unless it names the change with GNU's
answer, and is under about 600 hand-written lines (mechanical conversions
grouped in their own commits). Every stage runs the round's usual gate
(the grouped gate, cli_parity, clippy `-D warnings`, rustfmt, the round
audit) and the call guards of `cg-table.py` (lex-rec, dyn-rec, mapc-bc,
interp-ignore, windows) with the stage's own probes.

**Common tests** each stage adds where it touches objects:
survival (the object reachable only through the changed structure
survives `(garbage-collect)` and `EMAXX_GC_STRESS`), reclamation (an
unreachable one is reclaimed, witnessed by a weak-key hash table entry
vanishing after `garbage-collect`, which GNU answers the same), and the
image (a dump with a variable holding it, then a load, answers as GNU's:
GNU refuses to dump a mutex, condition variable, user pointer, module
function, SQLite or tree-sitter object, window configuration
(pdumper.c:3111-3125: "unsupported object type"), nils processes and
terminals (3088-3090), and keeps only the main thread (3104)).

### R0. Guard tests and probes (tests only, about 450 lines)

- **Probes** into `tools/perf/probes/` (not built or tested): `put`,
  `getnil`, `setq-iq`, `let-iq`, `setq-lastcmd`, `mutex`, `mutex50`,
  `procname`, `procname20`, `charcharset`, `encodechar`, `codingget`,
  `handler-deep`, `handler-shallow` (from the scratch `probes/`), and the counts in the
  `cg-table.py` docstring.
- **Oracle tests** (GNU 30.2's answers recorded, as d14's S0):
  - T1 the ten evaluator variables and the fourteen KBOARD variables:
    `setq`, `let`, a buffer-local binding in another buffer and a switch,
    `kill-local-variable`, `makunbound` then `setq` then the C effect
    (nesting depth, a `load` search, `last-command` after a command), a
    variable watcher, a thread's binding, a dump and load.
  - T2 nil and t: `get`, `put`, `symbol-plist`, `symbol-function`,
    `fboundp`, `boundp`, `intern "nil"`, `unintern` of nil then a new nil
    symbol, printing, keymap keys, a dump of a plist on nil.
  - T3 the host kinds: `memory-use-counts` deltas of each constructor
    (GNU: mutex 9, condition variable 17, thread 64, obarray 2, window
    configuration 121, pipe process), `type-of`, printing, `eq` after a
    round trip through a hash table, the image refusals above.
  - T4 `mapatoms` and `all-completions` while the callback interns.
  - T5 `garbage-collect`'s shape: nine entries, each count non-negative,
    the free columns present.
  - T6 an ERT test defined, made unbound, collected: the weak table
    witness answers as GNU's.
- **Effect:** none. **Closes:** nothing.

### R1. The evaluator's ten C variables as forwarded fields (about 450 lines)

- **Files:** alloc/symbols.rs (payload: `Objfwd`/`Boolfwd` beside the
  existing `Intfwd`; state bits); eval/variables.rs (`FORWARDED_EVAL_CELLS`
  :11, `is_forwarded_eval_cell` :27, `update_forwarded_eval_cell` :1589,
  `forwarded_eval_cell_value` :1642, `refresh_forwarded_eval_cells*`
  :1678-1710, `set_global_binding_resolved` :1837, the
  `STORE_EFFECT_VARIABLES` list alloc/symbols.rs:251); eval/bindings.rs
  (specbind/unbind of a forwarded symbol); eval.rs (the fields keep their
  names; the call-depth gate refreshes from the stores of its three);
  dump_roots.rs and image_install.rs (the `QuitFlag`, `InhibitQuit`,
  `ThrowOnInput` root slots stay: they are GNU's staticpro'd C variables);
  pdumper context and load (the forward is a kind code, re-pointed at load).
- **Moves:** the value of each of the ten lives in its field only. A read
  of the symbol goes through the forward; a store writes the field. The
  `STORE_EFFECT` bit remains only for `text-conversion-style` (d13's).
- **Risks:** a binding in a buffer of one of these (GNU makes a BLV with
  the forward; Emaxx's `LocalCells` has its own copy): keep the
  swap-in-on-switch for those bindings only (T1 covers it); threads (a
  thread switch saves and restores specbind'd values: the forwarded store
  path must be the one used); the image template's copier (trap T6).
- **Tests:** T1; a variable watcher on `inhibit-quit`; survival of the
  values in the fields across a collection (`load-path` held only there).
- **Expected:** setq-iq 932.6 → about 125, let-iq 1,312.6 → about 260;
  guards ±3. **Lisp-visible:** none expected (T1 is the check).
- **Closes:** M1 with its store notification (`update_forwarded_eval_cell`),
  the adapter at eval/bindings.rs:400 for these ten. Part of A2.3, A3.4, A3.8.

### R2. The KBOARD variables in a kboard (about 400 lines)

- **Files:** eval/terminal.rs (`TerminalState.keyboard` :31 → a `Kboard`
  of 14 `Cell<Value>`; `terminal_keyboard_value`/`set_terminal_keyboard_value`
  :1300-1330; `is_keyboard_variable` :1272), types/symbols.rs (:1433-1464),
  alloc/symbols.rs (`KBOARD_FORWARD` :220 becomes the `Kboard_Objfwd`
  redirect), eval/variables.rs (:827, :1556, :1793, :2610), the terminal's
  `visit_lisp_values` (types.rs:1170-1186).
- **Moves:** the values from the map to the fields; `current_kboard` is
  the selected frame's terminal's.
- **Risks:** a second terminal (tty frames) must keep its own kboard, as
  GNU's; a `let` of a KBOARD variable (GNU's SPECPDL_LET on a
  Kboard_Objfwd) must restore into the kboard current at unbind, as
  specbind does.
- **Tests:** T1's KBOARD part; two terminals with different
  `last-command` (the existing multi-frame terminal tests); a dump.
- **Expected:** setq-lastcmd 1,003.6 → about 130 (about 870 fewer for
  each store of a KBOARD variable through its symbol). **Lisp-visible:**
  none.
- **Closes:** M2, G13, the adapter at types/symbols.rs:1433. A3.8 (that
  adapter), A2.3, A3.4.

### R3. The canonicalization tables read in place; no char-table store count (about 150 lines)

- **Files:** primitives/search.rs (`Canon`, `canon_for` :329, `CANON_CACHE`
  :96, `translate_stamp` :614), the regex backend's users of the stamp
  (regex_emacs), alloc/vectors/char_tables.rs (`CHAR_TABLE_STORES` :19 and
  its five raise sites), alloc/vectors.rs:932.
- **Moves:** RE_TRANSLATE reads the canon table: ASCII through its
  `ascii` sub-char-table (chartab.c's char_table_ascii /
  CHAR_TABLE_REF_ASCII), the rest by `char_table_ref`. The test
  `native_char_table_stores_invalidate_warm_regexp_syntax_caches`
  (native_comp/runtime.rs:15579) keeps its assertion (a search after a
  table store sees the store), now true by construction.
- **Risks:** whatever else reads the stamp (grep at the stage); a table
  replaced by `set-case-table` mid-search (the matcher holds the table, as
  GNU's).
- **Expected:** a failing case-folding `looking-at` about −30 (d13's
  probe), every char-table `aset` −3. **Lisp-visible:** none.
- **Closes:** I2, C4. Part of A3.4.

### R4. Dead and test-only machinery out of the runtime (two commits)

- **R4a (about 350 lines):** `function_binding_generation` (eval.rs:7070,
  bindings.rs:1106, dump_roots.rs:395); `ConsMutationSnapshot`
  (types.rs:72-175) moved into the test module that uses it; the native
  timers (`pending_timers`, `ScheduledTimer`, `run_pending_native_timers`,
  the `TimerList` root slot, `schedule_timer_after`): their tests schedule
  through timer.el's `run-at-time`; the orphan doc comments in
  `InterpreterState` (eval.rs:6775 "Variable aliases keyed by alias
  name", 6818-6823 tombstones, 6849 "Per-frame old selected window", 6990
  "Record mark bits ...", 7041 "Next generated symbol ID", 7071
  "Immutable lambda code ..."), and the
  image's "legacy mutable-string wire type" (image.rs:272). The image
  format changes (one root slot fewer).
- **R4b (about 500 lines, mostly deletions):** every reader gets a
  context: the embedder's `--eval` (batch.rs:216-237) reads as
  `read-from-string` does and evaluates as startup.el's command-line-1;
  `intern_symbols_in_value` goes; then `ReaderForm`, `VectorTag::ReaderForm`,
  `Kind::ReaderForm` (42 sites), `materialize_read_object_literals`
  (22 sites) and the reader's placeholder path. Tests that used a
  context-free `Reader::new` use the interpreter's reader.
- **Risks:** R4a's timer tests must keep their assertions (H6); the
  anti-cheat thread visitor scan looks for the text `Kind::ReaderForm(form) =>`
  in eval.rs (anti_cheat.rs:1731) and must be re-anchored in R4b (trap T2).
- **Expected:** no count changes. **Lisp-visible:** none.
- **Closes:** A1, C2, C8, L2, L3's reader half. A3.8 (ReaderForm), A2.3.

### R5. `put` without the ERT mirror; the deferred defsubst adapter (about 300 lines)

- **Files:** dispatch/buffer_edit.rs:1669-1690 (`put` is plist_put of the
  bare symbol; no name String), eval/ert.rs (`ert_set_test` goes; the
  cfg(test) runner reads the plist), eval.rs (`ert_tests`), batch.rs:205 and
  src/compat.rs (`discovered_tests` walks the obarray for `ert--test`
  records when the report is made, in the order the report has now),
  dump_roots.rs (`ErtTests` root slot), eval/bindings.rs:1322-1362,
  eval/macros.rs:429, primitives/interactive.rs:2033.
- **Moves:** the test list comes from GNU's own state at report time.
  The defsubst deferral goes if its probe agrees with GNU: inside a timer
  callback, `unload-feature` of a feature with a defsubst, then
  `(fboundp 'that-defsubst)` in the same callback (GNU: nil). Find the
  upstream test that motivated it (`git log -S deferred_defsubst`) and run
  it; if it then fails, keep the adapter and record why.
- **Risks:** the report is test-selection and reporting infrastructure
  (round audit R6, the frozen run's inventory): the discovered list must
  stay identical on all 519 frozen files (run the inventory comparison).
- **Tests:** T6; the report of a file whose tests are redefined.
- **Expected:** put 564.6 → about 355. **Lisp-visible:** none for the
  ERT part; the defsubst probe's answer becomes GNU's (name it in the
  round's record).
- **Closes:** M3, C7, L1, the adapter at eval.rs:7240. A2.3, A3.8, A4.2.

### R6. Threads, mutexes and condition variables as thread.h's objects (two commits)

- **R6a (mechanical, about 600 lines):** `ThreadRef`, `MutexRef`,
  `CondVarRef` handles over the records (d3's round-369 pattern); the 28
  `find_thread_state`, 5 mutex and 3 condition-variable uses and the
  record-id parameters of threads.rs through them. No behaviour change.
- **R6b (about 550 lines):** tags for PVEC_THREAD, PVEC_MUTEX, PVEC_CONDVAR
  with thread.h's layouts (520, 80, 72 bytes, asserted by offsets from
  gdb); `ThreadState` (eval.rs:2043), `MutexState` (2061),
  `ConditionVariableState` (2069) become their fields; the continuation
  and stack behind one pointer; all_threads instead of `thread_states`;
  `fd_thread_locks` holds thread objects; the mark phase traces the
  object's Lisp words (eval.rs:5040-5050's lookup goes).
- **Risks:** finding 84 and the suspended native activations (the thread
  plan's stage 6 and stage 5 touch the same objects: land after them or
  coordinate); a thread's object outliving its OS-level stack; the
  anti-cheat gate parses `struct ThreadState {` and
  `if record.kind == RecordKind::Thread` (anti_cheat.rs:1721-1735): update
  it to the object's visitor in the same commit (trap T2).
- **Tests:** T3's thread part; `native_thread_continuations`; the upstream
  thread-tests selection; survival of a joined thread's result; a mutex
  and condition variable reclaimed when unreachable; a dump refused as
  GNU's.
- **Expected:** mutex 726.6 → about 700, mutex50 1,726.6 → about 700,
  thread-name 381.6 → about 365. **Lisp-visible:** vector-cells-consed of
  `make-mutex` 6 → 9, `make-condition-variable` 12 → 17, `make-thread`
  6 → 64 (GNU's, counts2.el), and the census's vector-slots of each.
- **Closes:** G5, G6, G7, G11. Part of A2.3, A3.6, A4.3, B19.

### R7. Processes as struct Lisp_Process (two commits)

- **R7a (mechanical, about 600 lines):** a `ProcessRef` handle; the 151
  `find_process_state` uses (threads.rs) and processes.rs through it.
- **R7b (about 550 lines):** PVEC_PROCESS with process.h's Lisp fields in
  GNU's order and its C fields (360 bytes); `ProcessState` (eval.rs:3569)
  into the object; the OS handles behind one pointer; Vprocess_alist holds
  the objects; `ProcessState.buffer_id` becomes the buffer object (d13
  S7's holder list names it: whichever lands second converts it).
- **Risks:** the reaper thread (threads.rs:395-410) must not touch the
  object; sentinels during a sweep; `delete-process` while a filter runs.
- **Tests:** process tests of the frozen inventory's process files; a
  process reclaimed after deletion and loss of its last reference; a dump
  nils it as GNU's.
- **Expected:** procname 392.6 → about 375, procname20 525.6 → about 375,
  process-buffer 399.6 → about 375. **Lisp-visible:** a process's
  vector-cells-consed and census become GNU's (probe in R7b).
- **Closes:** G4. Part of A2.3, A3.6, A4.3.

### R8. Obarrays and window configurations (about 550 lines)

- PVEC_OBARRAY (struct Lisp_Obarray, 24 bytes) for private obarrays and
  for Vobarray, replacing `RecordKind::Obarray` and `standard_obarray_id`
  (eval.rs:6826); a private symbol's pending text (d14) names the
  obarray object's address until d14 S7 removes the text.
- PVEC_WINDOW_CONFIGURATION: struct save_window_data (112 bytes) and its
  saved-window vector, replacing the record and `WindowConfigurationSnapshot`.
- **Expected:** priv-intern (d14's probe, 3,662) lower by the record
  lookup; `obarray-make` 6 → 2 cells and `current-window-configuration`
  60 → 121 (GNU's). **Lisp-visible:** those counts.
- **Tests:** d14's private-obarray fixture; `set-window-configuration`
  after the windows it saved were deleted; reclamation of an obarray and
  of its symbols.
- **Closes:** G12, the obarray part of G2. Part of A3.6, A4.3, B19.

### R9. Fonts, module functions, user pointers, tree-sitter, SQLite (two commits, about 550 lines each)

- PVEC_FONT (font.h's three sizes), PVEC_MODULE_FUNCTION and PVEC_USER_PTR
  (lisp.h), the tree-sitter kinds (treesit.h), PVEC_SQLITE. `ModuleState.functions`
  and `.pointers` (modules/mod.rs:41-42) go; a user pointer's finalizer
  runs from `cleanup_vector` as alloc.c's does.
- **Risks:** module assertion mode's retired handles
  (modules/mod.rs:46-52) must still tell an expired handle from a new
  object; a module's finalizer that calls back into Emacs during a sweep
  (GNU forbids it; keep Emaxx's existing deferral).
- **Tests:** `emacs-module-tests` selections; a user pointer's finalizer
  run once after reclamation; SQLite and tree-sitter files of the frozen
  inventory.
- **Lisp-visible:** these kinds' counts and census (0 today for fonts,
  tree-sitter and SQLite).
- **Closes:** G8, G9, G10. Part of A3.6 (native handles), A4.3.

### R10. The record registry removed (about 450 lines, mostly deletions)

- `RecordRegistry` (record_registry.rs) and its test (balanced by R6-R9's
  added tests: H6), `RecordState`/`RecordKind` (eval.rs:1275-1460), the
  ids and owner, `RecordIdsByType`, `FREED_RECORDS`, `take_freed_records`,
  `purge_freed_records_in_live_states` (eval.rs:1425), `Kind::Record`,
  `record_has_inline_slots`, `gnu_vector_slots` (vectors.rs:1439, 1590),
  the image's record codes (context.rs:156-172, load.rs:986-1010), the
  overlapping-id test control (native_comp/runtime.rs:17781).
- **Expected:** a record's decode −2; each collection without the purge
  pass. **Lisp-visible:** none beyond R6-R9's.
- **Closes:** G1, G2, G3, G21, G22, I5, the host pseudovector adapter. A2.3
  (registries), A3.8, A4.2, A4.3's census by formula.

### R11. Charsets as charset.c keeps them (two commits, about 550 lines each)

- **R11a:** `charset_table` as a Vec of `Charset` structs indexed by id,
  filled by `define-charset-internal`; the `CharsetInfo` cache and
  `charset_epoch` (eval.rs:6933-6940) go; `charset_supplementary` and
  `charset_unified` become flags of the struct.
- **R11b:** Vcharset_hash_table a Lisp hash table of attribute vectors
  (aliases as keys), the plists and definitions in those vectors; the
  index maps, `charset_ids`, `charset_aliases`, `charset_plists`,
  `charset_defs` and `charset_table_books` go; the root groups
  `Charsets`, `CharsetAliases`, `CharsetList` ... become the staticpro'd
  objects they are in GNU.
- **R11 S0 probes:** `(eq (charset-plist 'ascii) (charset-plist 'ascii))`,
  `charset-plist` after `set-charset-plist`, vector-cells-consed of a
  `define-charset`.
- **Expected:** charcharset 634.6 → about 520, encodechar 733.6 → about
  490; startup's `install_root_group` (2.2M) smaller. **Lisp-visible:** the
  probes' answers become GNU's if they differ today (record them in S0).
- **Closes:** G15, G16, I3, C5, half of M6. A2.3, A3.4, A4.3.

### R12. Coding systems as coding.c keeps them (two commits, about 550 lines each)

- Vcoding_system_hash_table a Lisp hash table of GNU's spec vectors,
  `coding_attrs` as CODING_ID_ATTRS vectors, the category representatives
  as ids, `sjis_coding_system` and `big5_coding_system` (eval.rs:6919) and
  the terminal's codings as symbols; `coding_system_hash` (6957) and
  `coding_table_books` (6960) go.
- **Expected:** codingget 806.6 → about 700. **Lisp-visible:** probe in its
  S0 (`coding-system-plist` identity, `define-coding-system-internal`'s
  counts).
- **Closes:** G17, the other half of M6. A2.3, A3.4, A4.3.

### R13. nil and t at lispsym (after d14 S7; about 500 hand lines and a mechanical commit)

- **Files:** types.rs (`Value::Nil/T/Unbound` :1973, `Value::Symbol` :2015,
  `symbol_of_cell` :2024, `kind` :2186-2203, `symbol_name_by_tag` :2265),
  alloc/symbols.rs (`BUILTIN_NIL/T`, `builtin_boolean`, `mark_builtin_boolean`
  :311-320, `SymbolRef` from and to words), types/symbols.rs (`builtins`
  :970, `note_builtin_boolean` :1249, `builtin_boolean` :1274,
  `mark_names` :1466), alloc.rs (`mem_find` of a symbol-tagged word adds
  the base), the 59 `builtin_boolean` sites (mechanical commit),
  pdumper (`NilCells`/`TCells`, `load_builtin_cells`), native_comp/loader.rs
  (relocation words, :1326), the native backend's constants.
- **Moves:** `LISPSYM` static with nil, t and unbound; symbol words become
  offsets from it.
- **Risks:** the conservative scan must add the base before `mem_find`;
  several editors in one test process share nil's and t's plists and
  function cells (T2 records it; the thread plan makes one runtime a
  process); every `from_word`/`word` of a symbol in the native runtime
  (runtime.rs:6403-6412 already treats 0 and 48 specially).
- **Expected:** getnil 521.6 → about 225, plistnil 384.6 → about 300; each
  symbol dereference +1 (measure lex-rec, dyn-rec, get, interp-ignore; GNU
  pays the same add). **Lisp-visible:** none (D128 stays M3's).
- **Closes:** M4, C1, the two nil/t migration adapters of the progress map
  (docs/runtime-representation-progress.md:1750). A3.6, A2.3.

### R14. Cons blocks without the weak-reference serial (about 300 lines and the test conversions)

- **Files:** alloc.rs (`ConsMetadata.serials`/`serial_given` :1384-1396,
  `SERIAL` :361, `ConsMark::serial`/`given_serial` :1535-1560,
  `WeakConsRef` :1671-1700, `downgrade` :1622, `allocated_serial` :1968,
  `CELLS_PER_BLOCK` :71, the verifier's messages :2137-2149, :2225),
  types.rs (`WeakConsSlot` :1530, `ConsSlot::downgrade` :1516), the 39
  test sites.
- **Moves:** tests witness reclamation through GNU-observable means (a
  weak-key or weak-value hash table entry, a finalizer, the census) and
  survival through a strong reference; hidden-address checks that need
  "still this allocation" allocate the witness alone in a new block
  (`abandon_allocation_frontiers` is test-reachable) so a reused address
  cannot be another cons.
- **Risks:** H6 (keep every assertion; convert, do not delete); the image's
  cons blocks change layout (the fingerprint is the executable's SHA-256,
  so old images are refused; pdumper/tests.rs round trips rebuild theirs);
  the native runtime's checked decoding keeps the allocated bit.
- **Expected:** about 2,016 conses a block (from 1,344); `conses` and
  `conses-nogc` −1 to −3 a cons (fewer block refills); 2,016,296 live
  conses (the suite's sample) take 16 MB less. **Lisp-visible:** none.
- **Closes:** A3.3 (the serial; the allocated bit named and accounted in
  R15), A1's last users.

### R15. Honest census and live bytes (about 250 lines)

- `garbage-collect`'s free columns from the sweeps' counts
  (dispatch/misc_keymaps.rs:1653-1720; `FREE_CONSES`, `FREE_SYMBOLS`,
  `FREE_FLOATS`, the string and vector free counts, intervals).
- The physical record: the perf harness prints, per kind, the census
  count × GNU's size, × the actual cell size, the block metadata (cons
  allocated bitmap, float bitmaps, vector block marks), image bytes and
  host storage it can measure. Not a Lisp variable.
- `total_bytes_of_live_objects`' doc comment (eval.rs:5094-5096) says what
  the code does; the decision on which sizes `garbage-collect` prints for
  symbols and strings (open question Q2) is recorded.
- **Lisp-visible:** free counts as GNU reports them (free.el: GNU
  `(conses 16 1936 11311)`, Emaxx `(conses 16 1761 0)` today).
- **Tests:** T5; the report's free columns equal the sweeps' own counts
  (a library test reading `FREE_CONSES` and its siblings); after a
  collection that frees 100,000 conses the free count is positive in both
  editors (GNU releases a block only once it is wholly free and more than
  a block's worth is free, alloc.c's sweep_conses).
- **Closes:** A4.3 (free counts, live-byte formula), A3.3's accounting half.

### R16. Mapped image objects marked in a dump bitset; never swept (about 450 lines)

- **Files:** alloc.rs (`ImageCells` :247-330, `IMAGE_STRINGS/SYMBOLS/VECTORS`,
  the sweeps' image-block branches, `BLOCKS.mapped` :141), the mark paths
  (`MarkBit::mark` types.rs:217, the cons, float and vector bitmap marks),
  pdumper/load.rs (the region's range and bitset).
- **Moves:** `pdumper_object_p` is a range test on the mapped region; a
  mapped object's mark is a bit in the side bitset (one per 8-byte word),
  cleared at each collection; mapped blocks are not on the sweep lists.
- **Risks:** an object rebuilt in an image-region block that is *not*
  mapped keeps its in-object mark (two cases until R17); `mem_find` must
  still find mapped cells; the bitset is new process state (round audit
  R4: name it pdumper's `dump_private.mark_bits`).
- **Tests:** an object in the image made unreachable stays (GNU never
  frees the dump) and the census does not count it; an image object made
  to point at a fresh heap object keeps it alive across collections (the
  heap object is reached through the mapped object's fields);
  `EMAXX_GC_STRESS` over a loaded image.
- **Expected:** first-collection private dirty 21,360 → about 19,100 kB;
  explicit-gc about −1.6% (HANDOVER's image-block checks).
  **Lisp-visible:** none.
- **Closes:** A2, A4.1's marking, A4.2 (image sweeps).

### R17. What the loader still rebuilds (R17a in eight stages, the seventh restaged as B1 to B7; R17b done)

**Census at round 446** (17684a13; the release image of 18,001
symbols; a tally in the dumper's dump_symbol and the loader's object
kinds, scratch only; startup by callgrind of `-Q --batch --eval nil`).
14,167 symbols are mapped and 3,834 written as records.  Every record
but 167 private-obarray and 4 uninterned symbols is refused for BUILTIN
(alloc/symbols.rs's `image_state`, called by context.rs's
`mapped_symbol_state`); no symbol that is not BUILTIN is refused for a
C variable's bits or a watcher.  By bits: 2,651 BUILTIN alone, 243
BUILTIN keywords, 658 C variables whose value is the cell (C_SLOT), 60
DEFVAR_PER_BUFFER, 16 watched C variables, 14 KBOARD_FORWARD, 19
FORWARD (7 counters, 6 Obj, 4 Bool, 1 Int, 1 StaticBool), 2
STORE_EFFECT or STORE_CONVERTS alone.  Of the 3,663 BUILTIN records,
**2,016 do not exist before the load**: BUILTIN only because the
dumping process (`Interpreter::new`) runs define_static_symbols, which
`Interpreter::for_image` skips, so the loader makes each from its
record; **1,647 exist before the load**, made by for_image's
construction (the cached keys and every name of
gnu_c_forwarded_variables among them) and held by its host state.
Other objects the loader rebuilds: 24 obarrays, 87 native compilation
units, 4 buffers, 12 markers, 4 overlays, 19 interval trees, 51 root
groups.  The load: pdumper_load 86.31M (GNU's 53.29M), 20.76M of it
native code's; the symbols' part beyond the relocation GNU also does
is about 11.6M: file_image 2.40M (14,167 calls), restore_dumped_order
6.80M (a SipHash set 5.24M), symbol_of_record 0.92M and install_symbol
1.31M (3,834 each).  `Interpreter::construct` for an image costs
6.53M, at least 3.3M of it making symbols and state the image then
overrides.

**The decision (option A, GNU's structure).**  A dumped Emacs makes
nothing the dump provides: emacs.c's `if (!initialized)` blocks
(1967-2019, the *_once; 2033; 2181; 2313-2530, every syms_of_*) are
skipped, pdumper_load asserts `!initialized` (pdumper.c:5650), every
symbol and its forward come from the dump, lispsym's entries are
copied in (RELOC_EMACS_COPY_FROM_DUMP), and the process resources are
made after the load by the init_* functions (emacs.c:2025-2031,
2218-2238, 2534-2567) and the hooks pdumper_load runs
(pdumper_do_now_and_after_load: eval.c:217, frame.c:6294,
fringe.c:1799, keyboard.c:13897, minibuf.c:2274, search.c:3522,
timefns.c:2084, coding.c:12301; after the late load window.c:8507).
So images load into a process made by `Interpreter::for_image` only,
as GNU loads only into a fresh process; for_image makes, before the
load, nothing the image provides; the records shrink to lispsym's nil
and t.  The keys stay per-editor slots (SymbolKey), filled at first
use from the loaded obarray; making them lispsym cells (§2.2's "can")
is not done.  (Round 478 decided otherwise for the keys that are
GNU's DEFSYMs, after round 453's measurement: "R17a7 under option B"
below.)  Construct (eval.rs 8214-9984) is split as emacs.c is:
the parts GNU runs under `if (!initialized)` run in `new` only, and
what GNU's hooks and init_* make after the load is made after it in
image mode.  Each stage lands green on its own; its tests come first.

- **R17a1. One kind of loading process; BUILTIN is what exists before
  the load** (about 350 hand lines and a mechanical commit).  Scope:
  the library's image loads (74 load sites in src, most in
  pdumper/tests.rs) whose target is `Interpreter::new()` load into
  `for_image()` (mechanical commit); no displacement rule is added.
  Construct ends with its common part, then the builtin mark, then
  `if !image` the parts the image provides that `new` alone runs:
  define_static_symbols (now 9950) and the oracle's printed defaults
  (now 9106), with gnu_non_special_startup_globals' unmarking, which
  must follow define_static_symbols' marking, moved after it.  BUILTIN
  in the dumping process is then exactly what for_image makes.  GNU:
  emacs.c:1967, 2313; pdumper.c:5650.  Tests first (guards): a dump by
  `new` loaded into for_image answers as GNU's for a DEFSUBR symbol
  (`car`: its subr, a plist put before the dump, eq with a dumped
  list's), a DEFSYM-only name (`comm`), and a name the printed
  defaults intern; the image maps `car` (DUMP.contains).  Saving:
  about 0.8M (symbol_of_record and install_symbol of 2,016 records,
  less their file_image).  Criterion: the dumper's tally on the
  release image shows 1,818 records (1,647 + 167 + 4) and no record's
  symbol is made at the load (symbol_of_record's intern_name finds
  each); no load site targets `Interpreter::new()`.
- **R17a2. Uninterned, private-obarray and watched symbols mapped**
  (about 350).  Scope: `image_state` admits an uninterned symbol and
  TRAPPED_WRITE (a header bit; the watchers are in the plist);
  `mapped_symbol_state` tests the initial obarray's membership only for
  SYMBOL_INTERNED_IN_INITIAL_OBARRAY; the mapped header carries
  `interned`; a private symbol's `next` is dumped as a raw pointer and
  relocated; adopt_symbol_blocks files only the initial obarray's
  cells; a private obarray's buckets are dumped (dump_obarray_buckets)
  and taken where they lie, never freed (a grown obarray allocates new
  buckets).  No construct change.  GNU: dump_symbol (pdumper.c 2449,
  `interned` and `next`), dump_obarray 2775, dump_obarray_buckets
  2752.  Tests first (guards): a private obarray with several symbols
  in one bucket (intern-soft, unintern from it, mapatoms) after a load;
  an uninterned symbol's value, function, plist, alias and watcher;
  a watched ordinary symbol.  The library tests that count an
  uninterned symbol among the records or sweep a rebuilt uninterned
  symbol (pdumper/tests.rs 1052, 3953-4040 at round 446) are converted,
  their assertions kept in the new representation.  Saving about 0.1M
  and 23 obarrays not rebuilt.  Criterion: 1,647 records, all of
  SYMBOL_INTERNED_IN_INITIAL_OBARRAY; the loader's census of rebuilt
  obarrays 24 -> 1.
- **R17a3. Native compilation units mapped** (about 250).  Scope: a
  unit is one of the image's vectors, its fields relocated in place,
  and RELOC_NATIVE_COMP_UNIT updates it where it lies (its file, handle
  and lambda_gc_guard_h), where the loader makes a NativeUnitRef and
  sets its fields.  No construct change.  GNU: dump_native_comp_unit,
  dump_do_dump_relocation's RELOC_NATIVE_COMP_UNIT (pdumper.c 5394).
  Tests first (guards): the native unit tests of the image
  (native_comp_identity, a dumped unit's subrs and its file after a
  load and a second dump).  Saving small (87 units); structural.
  Criterion: the loader's census shows no Record objects rebuilt (87
  -> 0); `NativeUnitRef::new` is not called by the loader.
- **R17a4. The syms_of_* variables are not made in image mode** (about
  450 and a mechanical move).  Scope: the construct parts GNU runs under
  `if (!initialized)` that define variables and tables move into the
  `new`-only part: the startup globals of SymbolCells::from_bindings
  (now 8306-8600), the C charsets and coding systems (8613-8660,
  init_charset_once, init_coding_once, syms_of_coding; the image
  provides their tables as root groups), builtin_symbol_properties and
  the special marks (8692-8711), syms_of_alloc's watchers (8713-8724),
  the define_special_variable series, keymaps and char tables made for
  variables (8725-9100, 9125-9890), not mark_forwarded_variables
  (R17a5).  What the load itself reads before the image's values are in
  (the `obarray` and `main-thread` variables, the standard syntax
  table's objects) is listed and kept, each with its reason.  Since
  R17a1, temacs runs the syms_of_* steps after construct's init steps
  (init_editfns, the constants' set_constant, native_comp's runtime),
  where GNU runs the emacs.c:2313 block before init_editfns (2539) and
  font.c:5933-5954 binds each table before make_symbol_constant; the
  stage restores GNU's order, each table bound before it is made
  constant.  GNU: emacs.c:1967-2019, 2313-2530.  Tests first: the r446
  dump tests (symbols of every kind, interning) and guards for a
  DEFVAR_LISP's, a keymap variable's and a char-table variable's value
  and identity after a load (eq with a dumped list's).  Saving: the
  construction's variable parts (define_special_variable alone 0.92M)
  and the records of the names only they make.  Criterion: the records
  are the keys, the names of gnu_c_forwarded_variables and the names the
  process resources intern (the tally lists each record's origin; none
  is another); construct for an image under 3.5M at startup.
- **R17a5. Forwards as relocated words; the C variables not made in
  image mode** (about 500).  Scope: the dumper writes a FORWARD
  symbol's payload as a relocated word, GNU's dump_field_emacs_ptr
  (RELOC_DUMP_TO_EMACS_PTR_RAW): an Obj, Int or Bool forward as its
  field's offset in the editor's CVariableCells, relocated against the
  loading editor's block; a Counter or StaticBool as an offset from
  lispsym (the process's statics, GNU's emacs_basis); a KBOARD_FORWARD
  the editor's current_kboard cell, its offset in the header bits as
  now.  The variables' values come by emacs relocations
  (dump_fwd_int, dump_fwd_bool, dump_fwd_obj: RELOC_EMACS_IMMEDIATE,
  RELOC_EMACS_DUMP_LV), and the root slots that carry them today
  (QuitFlag to InhibitChangingMatchData) are retired.  `image_state`
  admits C_SLOT, NATIVE_BUFFER_SLOT, BUFFER_SLOT, STORE_EFFECT,
  STORE_CONVERTS, FORWARD and KBOARD_FORWARD; mark_forwarded_variables,
  connect_forwarded_eval_cells (variables.rs 1665) and
  connect_kboard_variables (terminal.rs 1342) run in `new` only.  GNU:
  defvar_int, defvar_bool, defvar_lisp (lread.c 5496-5533), dump_fwd
  (pdumper.c 2276-2382), dump_do_emacs_relocation 5536.  Tests first:
  a C variable of each forward kind set before a dump and read by C
  after the load (the r446 test), max-lisp-eval-depth's limit,
  quit-flag, a counter (cons-cells-consed) and a variable made local
  in a buffer; a variable detached by makunbound before the dump
  (round 385's fix).  Saving: about 0.5M of records (769 C variables)
  and mark_forwarded_variables' interning and set_c_slot (0.13M).
  Criterion: the records are the keys and the names the process
  resources intern; the root slot list holds no C variable's value.
- **R17a6. The process resources made after the load** (about 550).
  Scope: in image mode construct makes the editor's state without the
  initial terminal, frame, windows and kboard (now 8227-8296 and
  9892-9943), and the load's after-hooks make them as GNU's do: the
  initial frame, its terminal and windows by make_initial_frame
  (window.c 8510-8545, a late-load hook), the kboard by allocate_kboard
  (keyboard.c 13910-13937, which replaces round 446's
  init_kboard_after_load), the minibuffer list and frame list reset
  (minibuf.c 2280, frame.c 6298), the first buffers' directories
  (init_buffer, buffer.c 4886, now in init_after_pdump_load).  The
  fields set after the load enter T2's lists in the same commit.
  Tests first: the frame's parameters (`minibuffer`), its windows and
  their buffers, terminal-local variables on the initial terminal,
  local-function-key-map's parent, window-system, after a load against
  GNU.  Saving: none at the load (the same work moves); it removes
  the last host holders of symbols made before the load.  Criterion:
  the records are the keys alone; for_image's construction makes no
  frame, terminal or kboard (a test asserts the editor has none before
  the load).
- **R17a7. The keys filled at first use; records only nil and t**
  (about 400).  Scope: intern_all_keys and the builtin mark run in
  `new` only, no key is used before the load in image mode (the
  remaining uses in construct's common part move after the load), the
  key slots fill at first use from the loaded obarray; the BUILTIN
  state bit, symbol_of_record's intern and install_symbol are deleted
  (a record is nil's or t's copied cells, as now).  GNU: lispsym's
  copy (pdumper.c 1510, 5544); every other symbol mapped.  Tests first:
  a key's symbol after a load is the dumped one (eq with a dumped list's
  `car`, `lambda`, a keyword), a key the dump uninterned stays
  uninterned with its slot naming the dumped cell, two editors in one
  process each with their own keys.  Saving: the keys' interning at
  construction (0.58M), the records' lookups and installs of 1,647
  symbols (about 1M), the builtin mark's walk (0.87M).  Criterion:
  the image's symbol records are nil's and t's two copied cells and
  nothing else; `git grep -n mark_builtin src` finds nothing; the
  obarray of a for_image editor holds only nil and t at the load.
  **Held and superseded.**  Round 453 built this staging (wip/r453,
  4c138ebc) and its criterion held, but it made every key a mapped
  cell marked through the dump's bitset, where GNU's DEFSYM symbols
  are lispsym's cells marked by their own bit: 0.60M instructions a
  collection more.  The staging that replaces it follows.

#### R17a7 under option B (round 481's design)

Round 453 built R17a7 as the item above states it; round 478 decided
option B of its log: each DEFSYM symbol a `LISPSYM` entry, the image
naming it by index, its cell copied in at the load
(RELOC_EMACS_COPY_FROM_DUMP), marked by its gcmarkbit and counted by
sweep_symbols as ARRAYELTS (lispsym).  This is the design and its
stages (B1 to B7), written at da5f274c.  The counts are greps and
scripts over that tree and GNU's (the round's log names each); the
marks and the switches are counted by scratch builds.  Two points
were put to the landing side and are decided: S1, which obarray
owners hold lispsym's symbols (only an editor), and S2, the list on
macOS (a table a target).  The review of the design found twelve
points (F1 to F12 of its record, the round's log); they are applied
here, and §12 lists what the design and the review found outside
it.

**1. The inventory (da5f274c).**

*The keys.*  KEY_NAMES (types/symbols.rs 179-1353) lists 1,130 names;
a key is `SymbolKey (usize)` (1849), its index in the list.
`SymbolKey::new` (1903) is a const fn, a linear search of the names,
made at compile time where its name is a literal.  18 lines of src
name it: 14 with a literal, the body of the macro `cached_symbol!`
(lisp/mod.rs 24-31), KEYBOARD_VARIABLES' constant loop (2018), and
two that search at run time: primitives/completion.rs 1448 and 1467
call it in a loop over MINIBUF_SAVE_VARIABLES (1433-1439) at each
minibuffer entry and exit, four slot names and one DEFSYM
(`overriding-local-map`).  With the macro's there are 2,813 literal
sites in src, 2,649 outside tests, over 1,095 names ("outside
tests" is by file name here and below: not a file named tests.rs
nor under a directory named tests; a `#[cfg(test)]` module of
another file counts as outside).  3 more names are keys through
KEYBOARD_VARIABLES (2018, 2029) alone and 32 names have no site
(`exit-minibuffer`, `record`, `run-hooks`: interned by
intern_all_keys and never read), 17 of them among the 371.

- *Made and filled.*  A key is a slot of the selected editor:
  `keys: [Cell<Option<SymbolName>>; 1130]` of `Symbols` (1359), read
  through the thread-local ACTIVE_KEYS (1464; KeySlots 1456), which
  set_active_keys (1472) stores at every store into ACTIVE and
  `Drop for Symbols` (1581) clears.  A slot is filled at first use
  (`intern` 1946, `get` 1914: Fintern of the name in the current
  obarray), or all at once by intern_all_keys (2003), which construct
  calls in both kinds of process (eval.rs 8607).
- *Read.*  `with` (1923: the slot, else `intern`), `symbol` (1991),
  `held` (1936), `position_in` (1956, with `all_held` 1978 and
  `position_in_cold` 1985), `name` (1996).  Outside tests: `symbol`
  on a literal key 223 sites, `with` on a literal key 83 and on a
  key parameter 16, `SymbolName::is` (types.rs 426) 179,
  `Value::is_key` (types.rs 3029) 220, `position_in` 8 over constant
  arrays (buffer.rs 1399, coding.rs 123, variables.rs 53, faces.rs
  143, 168 and 1112, gnutls.rs 1326 and 2697), `name` 2, `held` 1.
  The readers of a variable through its key take most sites:
  symbol_value_key (bindings.rs 167) 592, set_symbol_value_key
  (bindings.rs 1054) 172, set_global_binding_key (variables.rs 1916)
  61.
- *Marked.*  mark_names (2046): the obarray's bucket heads, then
  every filled slot not yet marked (2058-2065: GNU's Qfoo stays a
  root after unintern), then the editor's saved contents of
  lispsym's cells (2069).
- *The builtin mark.*  After intern_all_keys, construct sets BUILTIN
  (alloc/symbols.rs 96) on every symbol of the obarray (eval.rs
  8608-8610; mark_builtin 910, is_builtin 914); image_state (927)
  gives None for a BUILTIN symbol, which the dumper then writes as a
  record.
- *Dumped and loaded.*  mapped_symbol_state (pdumper/context.rs 162)
  and dump_symbol's record path (1653-1710): 1,130 records in the
  release image (round 452), all keys.  The loader's symbol_of_record
  (pdumper/load.rs 2498) interns each record's name, which finds the
  key the process made before the load; its refile of a mapped symbol
  whose name a builtin holds is load.rs 2147; install_symbol
  (eval/image_install.rs 343) sets the record's cell.  nil's and t's
  cells: dump_builtin_symbol_cells (context.rs 1122: flags, function
  and plist), load_builtin_cells (load.rs 2844, under
  EmacsRelocKind::CopyFromDump 1256), install_lispsym_cells
  (image_install.rs 38).  The test copier shares lispsym's cells and
  copies the BUILTIN bit (eval.rs 4867, 4911).

*The 371 keys GNU has no DEFSYM for* (the round's classify.py over
GNU's src/*.[chm]):

| What the name is in GNU | Count | Examples | Emaxx reads the key for |
|---|---|---|---|
| DEFVAR_LISP | 224 | `after-load-alist` (lread.c 5923), `after-init-time` (emacs.c 3697), `auto-composition-function` (composite.c 2234) | the variable: its symbol's cell is the C variable (C_SLOT) |
| DEFVAR_BOOL | 55 | `auto-save-no-message` (keyboard.c 13275), `backtrace-on-error-noninteractive` (eval.c 4435), `coding-system-require-warning` (coding.c 12185) | the same |
| DEFVAR_PER_BUFFER | 26 | `abbrev-mode` (buffer.c 5225), `bidi-display-reordering` (5290), `auto-fill-function` (5391) | the buffer's slot by its symbol |
| DEFVAR_INT | 21 | `auto-save-interval` (keyboard.c 13270), `gcs-done` (alloc.c 8268), `executing-kbd-macro-index` (macros.c 435) | the variable |
| DEFVAR_KBOARD | 13 | `last-command` (keyboard.c 13211), `input-decode-map` (13614), `defining-kbd-macro` (macros.c 426) | the kboard's field by its symbol |
| a DEFUN's name | 5 | `run-hooks` (eval.c 2780; held in Vrun_hooks, 4481), `defalias` (data.c 993), `format-message` (editfns.c 3382) | a call by name, a form's head |
| intern_c_string at syms_of_* | 5 | `mouse-1` to `mouse-5` (keymap.c 3439-3443, Vmouse_events) | the event's symbol |
| a Lisp name GNU's C never names | 22 | `command-line-args-left`, `global-map`, `read-key` | Rust doing what GNU's Lisp does (batch.rs 784, eval.rs 10101), and tests |

339 of the 371 are C variables whose C code reads the variable
(Vfoo, BVAR, KVAR) and never the symbol; 768 of the keys' 2,649
sites outside tests name one of the 371 over 341 names (429 of them
symbol_value_key, 133 set_symbol_value_key, 44
set_global_binding_key), and 1,881 name one of the 759 over 743
names.

*The 976 GNU entries that are not keys.*  930 are symbols of the
base's `-Q` image: define_static_symbols (eval.rs 10050-10083)
interns the entries of generated_gnu_c_defsyms.rs (2,064 entries, the
DEFSYMs of src/*.c of every platform, checked against a fresh
regeneration by anti_cheat.rs 1525-1545) whose files a rule takes for
compiled.  4 are not interned in GNU either (`unbound`, lread.c 5004;
eval.c 4474, editfns.c 4848 and print.c 3023 unintern theirs).  42
GNU interns and the base does not (`xinput2`, `:hinting`, `expose`,
`true-color`: `(intern-soft "xinput2")` is the symbol in GNU and nil
in the base).  In Rust outside tests, 398 of the 976 are named by a
literal a call takes, at about 1,300 sites: `Value::symbol ("foo")`
309, `Value::Symbol ("foo".into ())` 92, SymbolName::intern_str 8, the
error constructors that carry a predicate's or a condition's name as
text (`LispError::WrongTypeArgument`, `wrong_type_argument` and
their like) about 480, the rest other calls; 16 more by tests alone;
562 no Rust code names.  (275 of the 759 keys are also named so:
`Value::symbol` 413, `Value::Symbol` 157, intern_str 12.)

**2. GNU's structure** (/home/user/emacs/src).

- *lisp.h.*  A symbol's word is its cell's offset from lispsym (the
  tag scheme, 486): XBARE_SYMBOL adds lispsym (1149-1155),
  make_lisp_symbol_internal subtracts it (1170-1179), and
  builtin_lisp_symbol (INDEX) is `&lispsym[index]` so made
  (1190-1193), a constant: LISPSYM_INITIALLY (Qfoo) is iQfoo times
  the cell's size (915-916).  c_symbol_p is the range test against
  lispsym (1196-1207).  DEFSYM itself is empty (2412): make-docfile
  writes globals.h's `lispsym[1735]` (1387), the iQfoo indices (from
  1392; nil 0, t 1, unbound 2, error 3, lambda 4, then the C names in
  strcmp order) and defsym_name[] (6355).
- *lread.c.*  init_obarray_once (5449-5474) makes Vobarray with 2^15
  buckets and calls define_symbol for every entry in index order
  (5455-5456); define_symbol (4996-5010) makes the name
  (make_pure_c_string), init_symbol, and interns all but Qunbound
  (5002-5004); intern_sym (4910-4936) sets `interned` and pushes the
  symbol at its bucket's head (`next` the old head, 4930-4931), so
  lispsym's cells, defined first, end their chains among themselves
  until grow_obarray (5300) files every symbol again.  Funintern
  (5090) unlinks any symbol and sets SYMBOL_UNINTERNED (5141); Qfoo
  still names the cell.
- *alloc.c.*  visit_static_gc_roots marks every entry at every
  collection (6381-6385, GC_ROOT_C_SYMBOL; mark_object_root_visitor
  6392).  symbol_marked_p and set_symbol_marked (4335-4349) ask
  pdumper_object_p first, a range test lispsym's cells fail, then use
  the cell's gcmarkbit; the mark of a symbol (7390-7395) skips the
  allocation check for a c_symbol_p (7240).  sweep_symbols starts
  num_used at ARRAYELTS (lispsym) (7767), clears the 1,735 gcmarkbits
  (7771-7772) and never frees an entry (its loop is over
  symbol_block alone); symbols_consed starts with them (8207).
  mark_memory tries each stack word as it is and plus lispsym
  (5307-5319); mark_maybe_pointer (5136) of a word naming a lispsym
  cell finds no mem_node (5180: the array is the binary's) and marks
  nothing, the root loop having marked it; live_symbol_holding
  (4957-4998) and live_symbol_p (5001) are of symbol blocks alone;
  valid_lisp_object_p takes a c_symbol_p word whose offset is a
  multiple of the cell's size (5589-5590).
- *pdumper.c.*  A reference to a lispsym symbol is self-representing
  (dump_builtin_symbol_p 726-729, dump_object_self_representing_p
  736-739): dump_field_lv copies the word with no relocation
  (1789-1796; the fixup's branch 3999-4008), and a raw pointer to one
  (a symbol's `next`, an alias) is RELOC_DUMP_TO_EMACS_PTR_RAW
  (4010-4013; applied at 5377).  Every entry is a root the dump
  enqueues (dump_root_visitor 1702-1716) and an object in Emacs
  (dump_object_emacs_ptr 936-937), so dump_object defers it to the
  copied queue (3180-3202) and dump_drain_copied_objects (3392-3432)
  dumps it by dump_symbol (2449; `interned` 2488, the name 2491,
  `next` 2514) with no object start (3407-3412) and one
  dump_emacs_reloc_copy_from_dump of the cell (3430; 1510-1528),
  adjacent ones merged.  At the load the dump's relocations run first
  (dump_do_all_dump_reloc_for_phase, 5766), so the cell's name,
  value, function, plist and `next` words are relocated in the
  dump's copy; then dump_do_all_emacs_relocations (5767) copies the
  cells into lispsym (RELOC_EMACS_COPY_FROM_DUMP, 5544-5549).  The
  obarray's bucket words are Lisp words written by dump_field_lv
  (dump_obarray_buckets 2752-2772; dump_obarray 2775): a bucket
  whose head is a lispsym symbol holds its word.
- *comp.c.*  Native code names nil as the immediate iQnil and every
  other object, a DEFSYM symbol too, through d_reloc (emit_lisp_obj_rval
  1790-1802; emit_NILP 1806), whose words load_comp_unit copies from
  the unit's data vector, read at the load (5415-5417): the symbol's
  word comes from the reader's intern, and is the same in every
  process for a lispsym entry.

**3. The target.**

*lispsym's contents and order: GNU's list exactly*, 1,735 entries,
each index GNU's iQfoo.  A subset has no GNU index (make-docfile
sorts the whole set), and Lisp sees the index and the membership:

- `sxhash-eq` of a symbol hashes its word (fns.c 4760-4764), and a
  lispsym word is the same in every process: GNU answers `(0 15 60
  45 5634 17690)` for nil, t, `lambda`, `error`, `car` and
  `zero-width`; the base answers 0, 15 and four numbers made of
  addresses.
- Every entry but Qunbound is interned by init_obarray_once: the 42
  names of §1 come with the list.
- Every entry is a root and never freed: an uninterned DEFSYM held
  only by a weak table stays in GNU and is removed in Emaxx (round
  448's found line: 31 entries against 28).
- Every entry is counted by sweep_symbols: after `-Q --batch`,
  `(garbage-collect)`'s symbols line is `(symbols 48 1736 0)` in GNU
  and `(symbols 48 1134 4)` in the base.  The used count is GNU's
  from B6, when no key is a heap record; the base's 4 free cells are
  not this plan's.  symbols-consed starts with the 1,735, as alloc.c
  8207; it stays below GNU's for another reason (found outside).

The list is a table in Emaxx's source, generated as the native subrs'
tables are, one a target (native_comp/mod.rs 14-19): a file of
`LISPSYM_NAMES` in globals.h's order, checked by a gate test that
regenerates it (the manifest's pattern, anti_cheat.rs 1525-1545).
GNU's tree is read by the generator and by that test, never at build
or run time.  define_static_symbols' rule over the manifest (eval.rs
10050-10083) is replaced by the table.

**S2, decided: (i), one table a target, each index the iQfoo of that
target's oracle build.**  The index and the membership are Lisp's
(above), so each target takes its own oracle's.  Considered and not
taken: (ii) the Linux table on every target, which would give macOS
X names GNU's NS build lacks, miss its NS names, and other indices;
(iii) a list derived from the manifest by define_static_symbols'
rule and make-docfile's sort, which is 42 names short of the Linux
oracle's today.

*How a table is made*: by GNU's own rule, `make-docfile -d $(srcdir)
-g $(doc_obj)` (src/Makefile.in 714-716), doc_obj being the
configured build's `$(base_obj) $(NS_OBJC_OBJ)` (465-486).
make-docfile reads the sources, not the objects: for a name ending
in `o` it opens the `.c` file and, failing that, the `.m` file
(lib-src/make-docfile.c 788-815), and it does not preprocess, so a
DEFSYM under #ifdef is an entry.

*Linux.*  The 93 objects of /home/user/emacs/src/Makefile's doc_obj.
`/home/user/emacs/lib-src/make-docfile -d /home/user/emacs/src -g`
over them reproduces /home/user/emacs/src/globals.h byte for byte
(349,277 bytes, defsym_name[] with it): 1,735 entries.  The method
is exact.

*Darwin.*  The table cannot wait for a Mac: B1's compile-time checks
need it wherever the crate builds (CI's macos-build job runs cargo
check and clippy on macos-15, .github/workflows/frozen-run.yml
43-73).  The same command over the Darwin oracle's 86 objects gives
1,661 entries: 1,628 are Linux's too, 33 are Darwin's alone
(`frame-title-format`, `icon-title-format`, `ns-in-echo-area`,
`retained`, `write`, ...) and 107 are Linux's alone.  The 86 are
base_obj's unconditional objects and, for the recorded configuration
(docs/oracle-build-contract.md, "Darwin build": `--with-ns
--with-modules --without-dbus` and the rest; features `KQUEUE NS`,
no X11, CAIRO or HARFBUZZ):

| Variable (Makefile.in) | Darwin's value | configure.ac |
|---|---|---|
| NS_OBJC_OBJ (324) | nsterm.o nsfns.o nsmenu.o nsselect.o nsimage.o macfont.o | 3010 under HAVE_NS (2933); ns_fontfile=macfont.o 2872 (darwin with src/macuvs.h); nsxwidget.o (4490) is xwidgets' |
| NS_OBJ (322) | empty | 2981 |
| NOTIFY_OBJ (197) | kqueue.o | 4154 or 4160 |
| WINDOW_SYSTEM_OBJ (315) | fontset.o fringe.o image.o | 7568; textconv.o is x11's and Android's (7570-7573) |
| FONT_OBJ (353) | empty | 7196; xfont.o and ftfont.o are X's (7197-7209), hbfont.o HarfBuzz's (7222-7224) |
| XMENU_OBJ (222), XOBJ (225) | empty | 7194-7195; set under HAVE_X_WINDOWS (7197-7201) |
| XGSELOBJ (228) | empty | 6391; xgselect.o only where HAVE_NS is no (6408-6410) |
| MODULES_OBJ (280), DYNLIB_OBJ (382) | emacs-module.o, dynlib.o | 5051, 5299 |
| CM_OBJ (356) | cm.o | 2702 |
| GTK_OBJ (191), PGTK_OBJ (336), DBUS_OBJ (180), XWIDGETS_OBJ (183), UNEXEC_OBJ (389), W32_OBJ (330), HAIKU_OBJ (391), ANDROID_OBJ (396), CYGWIN_OBJ (312), MSDOS_OBJ (318), MSDOS_X_OBJ (320), sheap.o under HYBRID_MALLOC (309) | empty | 3760, 3900, 3914, 4457, 2241, 3067, 3187, 2696, 7359, none, none, 3341 |

Two checks agree with the list: it is the doc_obj of the Darwin
oracle rebuild's own src/Makefile (retained in
docs/handover/2026-09-30-shared-reader-draft/gnu-macos-rebuild-20261001.tar.gz
as gnu/src/Makefile), and every one of the Darwin native-subr
table's 1,445 names is a DEFUN of a file of the list, none of a file
outside it alone (the Linux table's 1,455 against the Linux list the
same).  **Evidence limit:** the Darwin table is derived on Linux
from the pinned source and that configuration; it is unconfirmed
until the regeneration test runs on a Mac that holds the Darwin
oracle build and its globals.h.  B1 states the limit and HANDOVER
records it when B1 lands.

*The keys whose kind differs by target.*  Of the 1,130 keys, 744 are
entries of both tables and 369 of neither; 17 are entries of one:

- 15 of Linux's alone.  14 are inotify.c's aspects (`access`,
  `all-events`, `close`, `close-nowrite`, `close-write`,
  `delete-self`, `dont-follow`, `modify`, `move`, `move-self`,
  `moved-from`, `moved-to`, `onlydir`, `unmount`), each with one
  site, all in inotify_mask_from_flags (eval/threads.rs 5921-5975),
  which is compiled for Linux alone already, as GNU's inotify.c is.
  The fifteenth is `tool-bar-style` (xsettings.c's DEFSYM; a
  DEFVAR_LISP of xdisp.c 37820 on both), with one site compiled for
  both targets (dispatch/display.rs 7269, xsettings.c's
  tool-bar-get-system-style).
- 2 of Darwin's alone: `frame-title-format` and `icon-title-format`
  (nsfns.m's DEFSYMs; DEFVAR_LISPs of xdisp.c 37663 and 37671 on
  both), each with one site, in a test compiled for both targets
  (eval/tests/eval_01.rs 7434, 7437).

So Linux has 759 DEFSYM keys and 371 slots, Darwin 746 and 384, of
which the 14 inotify names have no Darwin site.  B1 gives the rule.

*The 371 keys without a DEFSYM* stay per-editor slots filled at
first use from the obarray (candidate (a)); no lispsym entry GNU
lacks is designed.  By class: the 339 C variables' GNU form is the
read of the forwarded C variable (§2.1), which no stage of any plan
owns beyond the 24 of R1 and R2 (§1.8's C_SLOT row; the d4 plan's
`purecopy` leaves purify-flag's slot "until A3.6"): 768 sites, each
needing its variable's field and forward; it stays A3.8's and is not
taken here.  The 5 DEFUN names, `mouse-1` to `mouse-5` and the 22
Lisp names have no symbol constant in GNU either (GNU calls Ffoo,
holds Vrun_hooks and Vmouse_events, or has the code in Lisp); their
slots are what an `intern` at each use would be, cached an editor.
After B6 these symbols are mapped and marked through the dump's
bitset, as GNU marks the same dumped symbols.

*The 976 other entries* become lispsym's cells with the list.  The
Rust sites that intern an entry's name at use (`Value::symbol
("foo")`, `Value::Symbol ("foo".into ())`, SymbolName::intern_str:
409 sites of the 976 and 582 of the 759 keys on Linux, 991; 988 of
them name an entry of both tables) become keys in B7's commit, GNU's
Qfoo where each is an oblookup today; the error constructors that
carry a name as text (about 480 and 250 sites) stay: LispError holds
the name as text until the signal is made, which this plan leaves.

*The marks of a `-Q` collection by class* (a scratch build of
da5f274c with a counter in mark_object, one `(garbage-collect)`):

| Symbols | Marks | Already marked | Marked today | Under B |
|---|---|---|---|---|
| the 759 | 46,375 | 45,616 | gcmarkbit (heap records) | gcmarkbit (lispsym) |
| the 371 | 3,098 | 2,727 | gcmarkbit (heap records) | bitset, after B6 |
| the 976 (930 exist) | 11,610 | 10,682 | bitset | gcmarkbit (lispsym) |
| all others | 124,013 | 108,068 | bitset | bitset |

Round 453's 49,479 key marks are 46,375 of DEFSYM symbols, which B
returns to the cell's bit, and 3,098 of symbols GNU also marks
through its bitset.

**4. The key's word.**

`SymbolKey` becomes GNU's iQfoo: `SymbolKey (u16)`, the name's index
in its target's LISPSYM_NAMES, found by `SymbolKey::new` at compile
time (a name that is not an entry of that table does not compile).
Its word is the index times the cell's 48 bytes (LISPSYM_INITIALLY),
its symbol
`&LISPSYM.cells[index]` (builtin_lisp_symbol, alloc/symbols.rs
1269), both constants; `name` is the table's.  Deleted with the 759
slots: `with` (its 99 sites read `symbol`), `held`, `intern`, `get`,
`all_held`, `position_in_cold`, intern_all_keys, and the keys' part
of mark_names; `position_in` is a chain of compares with constants.

The 371 keep today's mechanism under a name of their own (`SlotKey`
and the macro `cached_symbol!`, kept for them): the name list (371), the
editor's slots, ACTIVE_KEYS, `with`, `held`, `symbol`, `intern`,
`get`.  The 86 parameters, fields and constant arrays typed
SymbolKey outside types/symbols.rs are generic over the two kinds or
given one (an array of both is split), so no path tests a key's
kind at run time.

What a key read costs (the base release's disassembly, which has
2,376 loads of ACTIVE_KEYS: 1,466 before a DEFSYM's slot, 740 before
another key's, 170 with the slot's index in a register;
scratch/r481/kr counts the reads a unit by callgrind):

| Path | Probes | Base | Under B |
|---|---|---|---|
| funcall_interpreted_lambda's BASE_EQ (next, Qand_rest) and (next, Qand_optional) (eval/core.rs 2653-2660) | lex-rec, dyn-rec: 15 pairs a unit | 9 each: ACTIVE_KEYS's `fs:` load, test, je, the slot's load, test, je, sub of lispsym's base, cmp, jump | 2 each: cmp with the constant, jump; 210 a unit less |
| a DEFSYM variable's read (`buffer-undo-list`, `inhibit-quit`, `category`) | killall 71, replace-match 61, callint 1,529 a unit | 6 before the cell: the `fs:` load, test, je, the slot's load, test, je | 0: the cell's address is a constant; 426, 366 and 9,174 a unit less |
| a variable without a DEFSYM (`purify-flag`, `text-conversion-style`) | native `purecopy` 1; killall 126, callint 1,953 a unit | 6 | 6 |

function_head (eval/core.rs 2931) pays 8 a key today and would pay 2;
no probe calls it.

**5. Several editors in one process.**

GNU has one runtime a process.  Emaxx's recorded deviation (T6;
alloc/symbols.rs 1088-1107) is that lispsym's contents follow the
active editor: follow_active_editor (types/symbols.rs 1515) compares
the cells' owner at every store into ACTIVE, and
switch_lispsym_contents (1526) saves the holder's flags, state,
value, function and plist (LispsymContents::save, alloc/symbols.rs
1220) and installs the new editor's (1229) or temacs's
(start_lispsym_contents 1252); the name, `interned` and `next` are
the process's, which works because nil and t are filed in every
obarray so that each ends its chain (types/obarray.rs 219-229,
239-246; define_lispsym, types/symbols.rs 1396).

With 1,735 cells that rule cannot hold (2^15 buckets hold several
entries in one chain, as GNU's do), and more of a cell is an
editor's own:

- `interned`: an editor may unintern a DEFSYM (GNU itself uninterns
  three), another not.
- `next`: each editor's initial obarray has its own chains, which
  differ once an obarray grows or a symbol is uninterned.
- the name: a load copies the cell whole, its name word relocated to
  the image's string, and every load maps its own image (alloc/dump.rs
  14-21: DUMP is a list of regions, one a load); an editor made by
  `new` has the strings its define_symbol made.
- the mark bit stays the process's: it is clear outside a
  collection and no switch happens inside one.

So the contents become the whole cell: LispsymContents is 1,735
whole cells, save and install copy 83,280 bytes each, and
LispsymContents::mark (1239) marks the saved names and `next` words
too.  Its costs, all outside a process of one editor: a switch is
two copies, 166,660 instructions as callgrind counts glibc's copy
(83,330 a copy, measured; a switch is 49 today); an inactive editor
holds 83,280 bytes; a collection marks 8,675 saved words for each
inactive editor (mark_names).

*Who takes the cells* (part of the recorded deviation, T6; no state
is added).  Today every store into ACTIVE follows (set_active_keys,
types/symbols.rs 1472-1482): the stores are EditorSymbolScope::enter
(1793) and its Drop (1803), SymbolOwner::enter (1628) and select
(1638), and release_thread_state (2091), which stores none; the
lender's path follows again for the owner ACTIVE holds
(follow_active_editor_after_lending, 1549).  With S1 (b) an owner
takes the cells in two cases only:

- *Its editor's construction claims them*: an explicit call where
  `new` and a process made for an image select their owner (eval.rs
  8359) and where the test copier makes the clone's (7080).  The
  live holder's contents are saved into the holder, the cells are
  reset to the binary's when a holder held them, and the owner is
  set.
- *A store into ACTIVE of an owner that holds saved contents
  installs them*, saving the holder's.

`Symbols.lispsym` (1369), the Option that exists, says an owner has
contents to install.  An editor's owner is always the cells' owner
(`LispSym::owner`, alloc/symbols.rs 1114) or holds Some, since it
leaves the cells only by a save; a bare owner (a scope's, the
host's, a test's fresh one) never claims, so it is never the cells'
owner and always holds None, and no store of it into ACTIVE, a
scope's Drop restoring one among them, touches the cells.
`Drop for Symbols` (1573-1590) is unchanged: the cells' owner dying
resets them and leaves no owner.  The lender's follow is the second
case for the owner ACTIVE holds.  While a bare owner is ACTIVE the
cells hold the last editor's contents, or the binary's.  The code
supports the rule as it stands: both facts it reads exist, and the
one addition is the claim's call at the two constructions.

*Whose obarray is walked.*  Once `next`, `interned` and the name are
contents, an owner's obarray is walked only while its contents are
installed.  A bare owner's obarray holds no lispsym cell, so its
walks need nothing, and the ACTIVE editor's are met by the second
case.  The walks of an owner that is not ACTIVE (a grep of
symbol_owner (), names (), find_initial_name and mark_names):

- deep_clone_image (eval.rs 7072) enters the clone's scope (7085)
  and then walks the template's names (7094-7098), and the copier's
  copy_symbol returns a lispsym cell as it is (4866-4868).  The
  template's owner is selected for the walk; the copier copies each
  lispsym cell's contents (name, value, function, plist, `next`)
  through its map; the clone claims the cells after the walk and
  installs the copies (kept_lispsym, 7419, becomes those contents).
- A dying editor looks its forwarded variables up in its own obarray
  (`Drop for InterpreterState`, eval.rs 7655-7675;
  disconnect_forwarded_eval_cells, eval/variables.rs 161-180).  When
  another's contents are installed it installs its own for the
  lookup, and the cells follow ACTIVE's owner again after it, as the
  lender's path does.
- A collection marks every live editor's table (mark_names,
  types/symbols.rs 2046).  The bucket heads are the table's own; a
  chain that reaches a lispsym cell goes on, in the trace, through
  the installed `next` (eval.rs 5874), and the inactive editor's own
  continuation is the `next` its saved contents hold, which
  LispsymContents::mark marks: every symbol of an inactive obarray
  is reached from a bucket head or from a saved `next`, through the
  saved contents and not through the cells.
- The tests that read an editor's owner by its handle
  (eval/variables.rs 5257, 5435) read the editor they selected,
  whose contents are the installed ones.

*The switches, counted* (a scratch copy of da5f274c that logs each
switch, each owner made and dropped with what it holds, and each table
a collection marks; the round's log has the patch). A batch process,
the dumping one too, makes three owners (the entry's scope, the
editor's, and the host's at the first collection) and switches twice,
with no contents to save or install either time; the entry's scope is
dropped holding nil and t alone, and the host holds no more.
cli_parity's children do the same (960 processes in its 328 tests; one
makes a second editor and switches four times), none saving or
installing. In the library (the first 845 of its 3,923 tests in name
order, two test threads, where the run was stopped) 1,242 owners are
made and the cells switch 1,257 times: 886 times to an editor made
when none or a dead one held them (nothing saved or installed today;
under B the dead one's reset, one copy), 355 times saving a live
editor's (two copies), 16 times installing saved ones. The most on one
test's thread is 61, a test that makes 61 editors in turn; 205 are on
threads the tests start. Of 143,335 marks of an owner's table by a
collection, 3,200 are of an editor with saved contents (8,675 words
more each under B). Under B that is about 1,600 copies of the cells,
133M instructions over those tests: nothing a test's time shows.

**S1, decided: (b), only an editor holds lispsym's symbols.**  Today
every owner files nil and t.  A batch start makes three owners: the
entry's scope (batch.rs 94, EditorSymbolScope::enter,
types/symbols.rs 1791), the editor's (eval.rs 8359) and, at the first
collection, the host's (types/symbols.rs 1420, 2078); it switches
twice and resets the cells once.  With 1,735 entries the options
were:

- (a) *Every owner defines the list* (init_obarray_once in
  `Symbols::default`).  A batch start then runs it twice beyond
  GNU's (the scope's and the host's: 1,735 names, oblookups and
  intern_syms each), copies the cells at each of its switches
  (83,330 a copy) and must install the host's contents whenever the
  host obarray is read with no editor selected.  Not taken: it adds
  work to every start that GNU lacks.
- (b) *Only an editor holds them.*  Taken: a process of one editor
  then pays nothing GNU does not.  `Symbols::default` defines
  nothing: an owner that is not an editor's (the entry's scope, the
  host) is an empty obarray, as GNU's process is before
  init_obarray_once or pdumper_load, and never owns the cells.
  `new`'s construct runs init_obarray_once (emacs.c 1971); a process
  made for an image takes the load's copy; the test copier copies
  the template's contents.  A process of one editor pays one
  comparison and one store of the owner at its construction: the
  cells are the binary's until init_obarray_once or the load fills
  them, and no copy, reset or save runs.
- (c) *One editor a process*, GNU's: no swap, no owner.  Not taken
  here: it is the runtime-ownership plan's subject (T6), and it is
  where this leads.

*What (b) changes for a thread that holds no editor.*  Fintern of
"nil", "t" or a DEFSYM's name in a bare obarray makes that obarray's
own symbol, where today nil and t are lispsym's in every obarray;
and a key read there is lispsym's cell as the last editor left it or
as the binary has it, unnamed and void.  No production path is in
that state: the six entries that make a scope (batch.rs 94, 165,
471, 500; lisp/mod.rs 1271; tty.rs 574) construct their editor next,
and in round 481's runs every one of cli_parity's 960 child
processes, and the dumping process, dropped its scope holding nil
and t alone with no slot filled, and none had a host obarray above
those two names.  Tests are in that state: in the library's first
845 tests, six tests of eval/symbol_cells.rs
(a_cells_native_word_is_cleared_by_every_data_c_write_transition,
a_symbol_and_its_name_address_one_cell,
alias_enumeration_follows_one_target_through_retargeting_and_compaction,
alias_payload_replaces_the_value_and_traces_only_its_current_target,
compact_fields_preserve_nil_values_void_defaults_and_image_replacement,
function_enumeration_survives_redefinition_voiding_and_compaction)
intern 3 to 17 names in a fresh owner (fresh_cells, 394-397, which
counts on nil and t being its two names, 392), and tests that select
no owner intern 37 names in the host obarray: 34 between two
collections of lisp::alloc::root_buffer_tests' first test (alloc.rs
1608; by it or by the test beside it on the other test thread), and
one each while a test of lisp::bytecode::tests, of
lisp::bytecode::vm::phase_c_tests and of lisp::bytecode::vm::tests
ran (the log shows when the host's count rose, not which test
interned; B2's run names each).  src has 14
EditorSymbolScope::enter sites, 8 of them in tests (types.rs 4929
reads nil's name under one).  Each such test is converted in B2 to
make an editor, every assertion kept; the 3,078 library tests the
round did not reach are counted by B2's run the same way.

**6. The image.**

- *A reference* to a lispsym symbol is its word, the index times 48,
  with no relocation: self_representing_word (pdumper/context.rs 132)
  answers for every c_symbol what it answers for nil, t and unbound
  today (pdumper.c 726-739, 1789-1796).  A raw pointer to a lispsym
  cell (a mapped symbol's `next`, an alias) is
  RELOC_DUMP_TO_EMACS_PTR_RAW against lispsym (pdumper.c 4010-4013),
  the relocation a forward's word has since R17a5.
- *The cells.*  in_emacs_image (context.rs 628) is true of a
  c_symbol (dump_object_emacs_ptr, pdumper.c 936-937); the root walk
  enqueues every entry (dump_root_visitor 1702-1716); dump_object
  defers each to the copied queue (context.rs 1241-1253);
  sort_copied_objects (2592) orders them by offset;
  drain_copied_objects (2603) writes each as a whole cell in the
  discardable section, by the field code dump_symbol_cell (1727) has
  for a mapped cell (name, value or alias or forward, function,
  plist, `next`, the header's bits with `interned`), with no object
  start, DUMPED_CELL and the gcmarkbit clear; one copy relocation
  (EmacsRelocKind::CopyFromDump, image.rs 521, to
  EmacsTarget::Lispsym) covers the 83,280 bytes, adjacent copies
  merged as GNU merges them.
- *The load.*  The dump's relocations of the block's words run with
  the other dump relocations, before the Emacs ones (pdumper.c
  5766-5767); the copy (load.rs 1256) is then a memcpy into
  LISPSYM's cells, 83,330 instructions, GNU's own.
  dump_builtin_symbol_cells (context.rs 1122), load_builtin_cells
  (load.rs 2844) and install_lispsym_cells (image_install.rs 38) are
  deleted.
- *The obarray's chains.*  Until R17a8 the loader files the image's
  symbols and restore_dumped_order (types/symbols.rs 1738) rebuilds
  the dumped chains; lispsym's cells are filed in their dumped
  places like any symbol, and the rule that files them first
  (1746-1759; obarray.rs 219-229, 239-246) is deleted.  R17a8's text
  holds but for "nil and t ending their chains as now": see its
  item below.
- *The fingerprint* (T3) is the executable's SHA-256 and the table is
  in the executable; every stage from B2 changes the format.
- *What the loader no longer does* (B6): symbol records
  (symbol_of_record, load.rs 2498; the refile, 2147; install_symbol,
  image_install.rs 343), the BUILTIN bit and mark_builtin
  (alloc/symbols.rs 96, 910-930).
- *Before the load* a process made for an image has lispsym's cells
  as the binary has them (nil, t and unbound as lispsym_cells, 1151,
  makes them; the rest unnamed, uninterned and void), an empty
  initial obarray, without nil and t, and no slot filled.  `new`
  runs init_obarray_once first (emacs.c 1971): define_symbol of the
  1,735 in index order, then GNU's stores for nil and t (lread.c
  5460-5468).

**7. The collector.**

- *The roots.*  mark_lispsym_roots (alloc/symbols.rs 1282) becomes
  visit_static_gc_roots' loop over the 1,735: nil's, t's and
  unbound's cells by their fields as now (their words are immediates
  to the mark, R13), each other entry by the mark of its symbol.
  GNU's visit_static_gc_roots is 18,542 instructions a collection
  for its 2,619 visits and mark_object_root_visitor 20.0 a call,
  about 47,000 for the 1,735 (callgrind, 52.9M a collection); the
  trace of each cell is work Emaxx's collection does today when the
  obarray's chain reaches the symbol, so the loop adds its calls
  alone, about 26,000 (15 a call).
- *The mark of a lispsym cell* is SymbolRef::mark (1341): the bits'
  load, the DUMPED_CELL test, the gcmarkbit's test and set, 2
  instructions for a symbol already marked and 4 for a new one,
  where GNU's is pdumper_object_p's range test and the bit.  The
  base pays the same for the 759 (heap records), 4c138ebc 14
  through the bitset; for the 976 the base pays 14.  The names of
  the 1,130 keys are the image's strings under B, marked through
  the bitset where the base's are the records' heap strings, marked
  by their own bit: 1,130 marks at about 12 more, 13,600 a
  collection, as GNU's dumped names are marked.
- *sweep_symbols* (1526) starts num_used at 1,735 and clears the
  1,735 bits (alloc.c 7767-7772; about 5,000 instructions; GNU's
  whole sweep_symbols is 12,230 a collection).  The used count
  `(garbage-collect)` reports is 1,735 and the heap symbols alive:
  at B4 the slot keys' records are among those (2,090 for the
  round's form: 1,735, 354 and 1), and from B6 it is GNU's (1736 for
  that form).  symbols-consed starts with the 1,735 (alloc.c 8207),
  which no allocate_symbol tallies.  The live total after `-Q --batch` is
  about 466,267 bytes (4c138ebc's 383,131 and 1,732 cells; the
  base's 490,770 counts the keys' records and their heap names,
  which GNU's dumped strings are not), so the threshold a batch run
  settles at is about 932,500, against the base's 981,540 and
  4c138ebc's 800,000.
- *The conservative scan.*  A stack word naming a lispsym cell finds
  no block in either try of maybe_values (alloc.rs 3249-3259) and
  marks nothing, as GNU's mem_find finds no node (alloc.c 5180);
  the roots have marked the cell.  live_symbol_holding is unchanged.
- *EMAXX_GC_VERIFY* scans the cons blocks (alloc.rs 2812) and is
  unchanged; the tests' every_mark_bit_clear (alloc/symbols.rs
  1639) covers lispsym's bits.

**8. Native code and byte code.**  Byte code names a symbol through
its constants vector, a Lisp word; nothing changes.  Native code
names nil as the immediate 0 and every other symbol through d_reloc
(comp.c 1790-1802), which the loader fills with each object's word
(native_comp/loader.rs 539 fill_relocations, 878; the backend reads
it back, backend.rs 946): a lispsym entry's word is its index times
48 with no code change, and GNU's `.eln` files load as they are.
The one change is the checked decoding of a word native code hands
back, decode_word (native_comp/runtime.rs 7714-7755): it takes 0, 48
and 96 before the tag test (7715-7723) and asks mem_find for every
other symbol word (7742-7752), which finds no block for a lispsym
cell; it takes a lispsym word as alloc.c's valid_lisp_object_p does
(5589-5590): below 1,735 times 48 and a multiple of 48.  The tests
of the three words (runtime.rs 16162-16164, 18808) stay.

**9. What of wip/r453 is kept** (as new commits on a stage's branch;
no cherry-pick, no rebase).

- dd880fa9, the five tests: kept.  The cli_parity guard on `car`,
  `lambda`, `:test` and `integer` and the two fault tests on
  `window-configuration` and `overlay` name DEFSYMs: they come first
  in B4, where those keys' slots hold lispsym's cells and the fault
  tests pass.  The library criterion test comes first in B4 in the
  form "a process made for an image holds no name of lispsym in its
  obarray before the load", and B6 tightens it to the empty obarray
  (not "only nil and t"); the two-editors test comes first in B6,
  with rows on slot keys (`last-command`, `after-load-alist`).
- 64f907bd, construct for an image interns nothing before the load:
  dropped but for one move and two sites.  The four names its part A
  found interned before the load (`eq`, `syntax-table`, `wall`,
  `obarray`) are all DEFSYMs.  `syntax-table` is read through its key
  (eval/bootstrap.rs 79), which from B4 names its cell and interns
  nothing.  `eq` and `wall` are interned by name: standard_descriptor
  (alloc/vectors/hash_tables.rs 813-819) makes its test's name by
  `Value::symbol`, for Vcharset_hash_table and
  Vcoding_system_hash_table in construct's common part (eval.rs
  8462, 8483) and for the loader (load.rs 1962), and the time zone
  rule is `Value::Symbol ("wall".into ())` (eval.rs 8370,
  image_install.rs 326) whenever TZ is unset.  With an obarray that
  holds no lispsym name before the load each would make a heap
  symbol the load then refuses or doubles, so B4 makes the two
  sites GNU's: the descriptor names Qeq, Qeql and Qequal by their
  keys (fns.c's hashtest_eq, hashtest_eql and hashtest_equal hold
  them) and the rule reads Qwall's key.  An object made before the
  load that holds a key's symbol holds the cell the load fills, so
  the standard syntax table, the two descriptors and the time zone
  rule stay where round 452 recorded them (made before the load
  until d13's S6-S11 and their own plans), their fields stay as they
  are, and the log's killall finding does not arise:
  Vstandard_syntax_table gets no Option, so
  reset_buffer_syntax_table makes no test GNU's
  reset_buffer_local_variables lacks (the test cost killall 2 a
  unit).  The move, in B4: `obarray`'s binding made in `new` alone,
  so that a process made for an image writes no lispsym cell before
  the load copies them.
- 4c138ebc, records only nil's and t's cells: its deletions are kept
  in B6 (the BUILTIN bit, the record path of dump_symbol,
  symbol_of_record, Phase 5, install_symbol, the refile, the
  func-arity shortcut, core.rs's subr_name on the keys), now for the
  371 alone; its dump_key_slots, `SymbolKey::of_name` and Funintern's
  fill of an empty slot are kept for the slots that are left (a slot
  naming a symbol the obarray no longer holds under the key's name is
  written as a relocation of the slot); a DEFSYM needs none of the
  three, its cell being the key.  load_empty_string, unfile_symbols
  and the fix of a forwarded mapped kboard variable's value word are
  kept as they are.

**10. The stages.**  Each lands green alone, its tests first (a test
that shows a fault in its own commit before the fix); each measures
every probe against the base as the common condition asks, the ones
named being those the stage is expected to move.  A criterion is
counted or grepped.  GNU's answers are of the oracle binary, run in
this round.

- **B1. The tables, and the keys split in two** (about 300 hand
  lines, the two generated tables, and a mechanical commit of 882
  sites).  Scope: the generated LISPSYM_NAMES tables of §3, one a
  target, selected as native_comp/mod.rs 14-19 selects the native
  subrs' (Linux 1,735 entries, Darwin 1,661), with the generator
  (GNU's make-docfile over the target's object list, §3) and the
  regeneration test.  KEY_NAMES (types/symbols.rs 179-1353) is split
  into two lists, both kept: the DEFSYM keys (729 names of both
  tables once the 15 without a site leave, and under `cfg` Linux's
  15 and Darwin's 2), each checked at compile time to be an entry
  of its target's table, and the slot keys (354 on Linux once the
  17 without a site leave), each checked not to be one.  The list of
  DEFSYM keys stays through B4, their slots being filled and marked
  from it as today; B5 deletes it.  So B1 interns no name it does
  not intern today, and both kinds are still slots.  `SlotKey` and
  its macro for the slots, whose 882 sites (768 outside tests, 114
  in them) are renamed in the mechanical commit; the 86 places typed
  SymbolKey given their kind (§4); the 32 names without a site leave
  the lists.  primitives/completion.rs 1448 and 1467, which make a
  key at run time from MINIBUF_SAVE_VARIABLES' strings (1433-1439),
  take five constants: the four slot keys in one array and
  `overriding-local-map`, the DEFSYM, apart.  *A name's kind is its
  target's.*  The DEFSYM keys' macro checks at compile time that its
  name is in the list of DEFSYM keys, and so an entry of the target's
  table; the slots' macro that its name is in the slot list, and so
  not an entry: each site is checked against the table of the target
  it is compiled for.  GNU's own form is that the file naming Qfoo
  is compiled only where foo is a DEFSYM, and 14 of the 17 keys of
  §3 have it already: inotify_mask_from_flags (eval/threads.rs
  5921-5975) is under `cfg(target_os = "linux")` and its 14 sites
  need no change (their names are no slot keys on Darwin, having no
  site there).  The three sites compiled for both targets take the
  arm their target's GNU has, chosen by `cfg` at the site, the
  readers being generic over the two kinds: dispatch/display.rs 7269
  (`tool-bar-style`: the DEFSYM key on Linux, the slot key on macOS)
  and eval/tests/eval_01.rs 7434 and 7437 (`frame-title-format`,
  `icon-title-format`: slot keys on Linux, DEFSYM keys on macOS);
  the lists' entries for them carry the same `cfg`.  Nothing beyond
  `cfg` is needed, and no site tests a key's kind at run time.  GNU:
  globals.h 1387, 1392, 6355; src/Makefile.in 465-486, 714-716;
  lib-src/make-docfile.c 625-655, 788-815.  Tests first: the tables'
  regeneration test (on Linux against /home/user/emacs/src/globals.h,
  exact today; the Darwin table against the Darwin oracle's
  globals.h where a Mac holds that build); a cli_parity guard that
  `intern-soft` of each of the 32 names finds it [GNU's `-Q` and the
  base's hold all 32; a name only the key list interned would be
  lost].  Measure: no function of the binary rises (fn.py on
  lex-rec, killall and callint in two environments: the keys' code
  is the same and its symbols' names are not).  Criterion: the
  compile-time checks hold on both targets (cargo check for
  x86_64-unknown-linux-gnu, and for aarch64-apple-darwin in CI's
  macos-build job); the two macros' sites sum to 2,813; the Linux
  table equals defsym_name[] of the oracle's globals.h.  **Evidence
  limit, to state in the stage's record and in HANDOVER:** the
  Darwin table is derived on Linux (§3) and unconfirmed until its
  regeneration test runs on a Mac holding the Darwin oracle build.
  *As built (round 482).*  The slots' macro keeps the name every site
  had, `cached_symbol!` (884 sites: 852 on lines the round leaves as
  they were, 25 on lines its hand commits rewrote, 7 new), and the
  DEFSYM keys' sites are the ones renamed, to `symbol_key!` (1,929);
  `SlotKey::new` has 5 sites and `SymbolKey::new` 7, each in a
  constant (outside one the search is made at run time and a wrong
  name is not caught by the build: the review's F3).  The design
  renamed the slots' sites instead; one slot key's name, print.c
  2870's DEFVAR_BOOL `print-integers-as-characters`, is also the name
  of an ERT test, and the round audit stops a round whose added lines
  name one (H2), so its two lines must stay as they were: the site in
  primitives/print.rs, and its line in the list.  No DEFSYM key's name
  is an ERT test's.  For the same reason the slot list stays where
  KEY_NAMES was, in KEY_NAMES' order, and the DEFSYM keys' list is a
  file of its own (types/defsym_key_names.rs), which B5 deletes.  A
  later stage that rewrites that site or that line meets the same
  finding.  *What a Lisp program sees of B1*, where the design said
  nothing (the review's F1 and F5): the 32 names off the lists are no
  longer interned before the editor's construction marks its symbols,
  so they are mapped symbols of the image and not heap records.  After
  `-Q --batch`, `(garbage-collect)` answers (symbols 48 1103 15) and
  (strings 32 1716 367) where the base answered (symbols 48 1135 4)
  and (strings 32 1748 420); GNU answers (symbols 48 1737 0), which is
  B6's criterion.  `mapatoms` visits the same 17,833 names with 13
  pairs of one bucket in the other order, the keys being interned in
  the lists' new order.  *Where the two kinds meet in one test* (the
  review's F2 and F4): an array of keys of both kinds became two, and
  a search of the second after a miss in the first costs position_in's
  all_held call again; is_forwarded_eval_cell takes its array by the
  name, layout_neutral_property searches its 21 in one pass and in the
  old order, the DEFSYM keys on either side of the three slot keys
  (`is_among`), and update_forwarded_eval_cell walks the six DEFSYM
  keys first, so `quit-flag` is found seventh where it was first
  (callint 176 instructions a unit more, startup 4,455 fewer): a trade
  kept.
- **B2. Only an editor holds lispsym's symbols; its contents are the
  whole cell** (about 450; three entries still).  Scope:
  `Symbols::default` files nothing (define_lispsym, types/symbols.rs
  1396, goes); `new`'s construct runs init_obarray_once after it
  selects its owner (eval.rs 8359): define_symbol of nil and t in
  index order, Qunbound uninterned, then lread.c 5460-5468's stores.
  LispsymContents (alloc/symbols.rs 1215) is the whole cell but the
  mark bit; save, install and mark carry the name, `interned` and
  `next`.  §5's rule of who takes the cells, with no state added:
  the construction's claim at eval.rs 8359 and in the test copier
  (7080), and a store into ACTIVE installing only for an owner that
  holds saved contents (follow_active_editor, types/symbols.rs
  1515); a claim with no live holder stores the owner and nothing
  else, the cells being the binary's or a dead owner's reset (`Drop
  for Symbols`, 1573).  §5's rule of walks: the copier's walk of
  the template before the clone claims, its copy of a lispsym cell's
  contents through its map (kept_lispsym, image_install.rs 50-60;
  eval.rs 4866, 7419), the dying editor's lookup with its contents
  installed (eval.rs 7672), mark_names through the saved contents.
  The rule that a lispsym cell ends its chain goes (obarray.rs
  219-229, 239-246; types/symbols.rs 1746-1759): intern_sym pushes
  nil and t like any symbol.  *A step that ends at B3:* a process
  made for an image has an empty obarray until its load, and the
  image's record of nil and t carries their flags, function and
  plist alone until B3 (context.rs 1122-1147; load.rs 2844-2866), so
  at B2 the load, where it reads that record, names the two cells
  and files each one the record holds interned, by the define_symbol
  `new`'s init_obarray_once runs for them.  B3 deletes the step when
  the copy brings the cells whole.  GNU: lread.c 4910-4936,
  4996-5010, 5449-5474; emacs.c 1971.  Tests first: two editors in
  one process (library), one putting a property and a function on
  nil and t and uninterning t (`(unintern "t" obarray)` answers t in
  GNU and `(intern-soft "t")` then nil): after switches each way and
  a collection each reads its own plist, function and `interned`,
  and what the other's cells hold is alive (a weak table's witness);
  a bare scope entered and left inside an editor leaves the editor's
  contents in the cells (library); a guard, a session that uninterns
  t, dumped and loaded by each binary: `(list (intern-soft "t") (eq
  (intern "t") (eq 1 1)) (symbol-name (eq 1 1)))` [GNU and the base:
  (t nil "t"), the name interned anew by the load's own reading];
  after a load `(list (symbol-name nil) (eq (intern "nil") nil)
  (eq (intern "t") t))` [GNU and the base: ("nil" t t)]; the tests
  of §5 that hold no editor (the six of eval/symbol_cells.rs, the
  tests that intern in the host obarray, the test scopes) converted
  to make an editor, every assertion kept, with whatever the stage's
  own run of the library finds past the 845 tests round 481 reached.
  Measure: startup (the entry's switch and the reset leave it), one
  collection, lex-rec.  Criterion: `git grep -n define_lispsym src`
  finds nothing; and a counter the stage remakes as a scratch patch
  on its own base (round 481's inv/apply_switch.py is against
  da5f274c's types/symbols.rs, which B1 rewrites): it logs each
  claim, each install, each owner dropped with its obarray's count
  and each table a collection marks, and shows one claim and no save
  or install in `emaxx -Q --batch --eval nil`, and no owner but an
  editor's holding a name in cli_parity's children and in the whole
  library.  The stage says how long that run took: round 481's
  reached 845 of the library's 3,923 tests in about 45 minutes at
  two test threads with cli_parity beside it, and cli_parity's 328
  took 28 minutes.
  *As built (round 483).*  Where this text and §5 are not what was
  built.  (1) *The test copier's clone claims before its copy*, not
  after the walk and the copy: deep_clone_image selects the template and
  takes its names (the one walk of its obarray, with its contents
  installed), then the clone claims, and the copier copies lispsym's
  cells from the template's saved contents and files them first, before
  any other symbol, as init_obarray_once defines them first in `new`.
  Claiming after the copy left every clone, by the rule's two facts, a
  bare owner of about 3,655 names for the whole copy, with no nil or t
  in its obarray (the counter's first run).  (2) *A lispsym cell's
  `next` is not copied through the map*: the clone's obarray is filled
  by intern_sym in the order of the walk, so its chains are its own, and
  its lispsym cells are filed by intern_sym too; a copied `next` would
  name the wrong neighbour.  (A clone's mapatoms order was never its
  template's: the base's copier filled it the same way.)  (3) *The
  image's record of nil and t is read from the cell*, by its index,
  where the dumper found a symbol by the name: after `(unintern "t"
  obarray)` the base dumped the function and plist of whatever symbol
  "t" then named.  GNU dumps the cells themselves (pdumper.c 3392-3432),
  and a cli_parity test holds a dump and a load to its answer, `(t nil
  "t" car 7 t)`, where the base answered `(t nil "t" nil nil t)`.  The
  three by-name readers the dumper alone used are the tests' now.  *What
  the step that ends at B3 left in the code*: define_symbol takes
  whether to intern, its caller making lread.c 5004's test, since the
  load's step (define_loaded_symbol) files a cell by the record's
  `interned`; when B3 deletes the step the test goes back into
  define_symbol.  Qunbound is named "unbound" in an editor that ran
  init_obarray_once and is unnamed in one made for an image until B3
  copies the cell.  SymbolOwner::for_new_editor is the construction's
  first step (a fresh owner selected, the claim, and init_obarray_once
  where no image will be loaded), which the fixture of
  eval/symbol_cells.rs's eight tests calls in place of a whole editor,
  those tests asserting the table's counts with nil and t as its two
  names.  *The criterion's three exceptions.*  66 tests were converted,
  55 by one line; three keep a bare owner that holds a name, the host
  obarray being their subject: types::ownership_tests'
  host_symbols_move_with_the_runtime and types::tests'
  symbol_ids_resolve_across_serialized_host_threads (two threads find
  one symbol of the host's; with an editor each would find its own) and
  runtime::tests' a_thread_without_the_runtime_waits_at_its_first_intern
  (an editor made first would take the runtime before the intern the
  test watches).  Each files one probe name that is no entry of lispsym,
  and they go when the host obarray does (T6).  The counter over the
  whole library and cli_parity found no other bare owner holding a name.
  *The image's format* has no new layout and nothing is bumped: a load
  checks the executable's fingerprint, and each of the base and the head
  refuses the other's image.  *What a Lisp program sees of B2* beyond
  the tests above (the review's F2): after `-Q --batch`,
  `strings-consed` is one more and `string-chars-consed` seven (the name
  "unbound" the dumping process's define_symbol makes), and
  `(garbage-collect)` answers (strings 32 1719 408) and (string-bytes 1
  48174) where the base answered (strings 32 1721 406) and (string-bytes
  1 48178), nil's and t's names being made at the load; a grown
  obarray's chains are GNU's, nil and t filed like any symbol.  No Lisp
  form reads Qt's `interned` rightly in the base or the head (with
  print-gensym an uninterned Qt prints `t`, GNU's `#:t`; found outside),
  so the library's test reads the cell.  *Cost.*  A batch start makes
  one claim and saves, installs and resets nothing; its two stores of an
  owner that is not the cells' each call install_saved_lispsym, which
  finds nothing saved and returns (78 instructions, where the base's two
  switches took 98), so "one comparison and one store of the owner"
  above is short by those two calls.  Startup is 490,021 instructions
  lower, 535,724 of them pdumper_load's, the dumped order being restored
  in one pass with no list of lispsym's cells sorted and filed first.
  *The guard of `next`* (the review's F1): no editor of a library test
  had a symbol after nil or t in a chain until a test grew an obarray
  past 32,768 names; types::ownership_tests has that test now (an
  inactive editor's chain past nil and t, read after another editor's
  collections), and B4's 1,735 cells make the case common.  *The
  criterion's run*: the library under the counter took 2 h 7 min in 27
  processes of 150 tests one after another; one process of all its tests
  slows as its heap grows and was stopped at 1,315 tests after 2 h 10
  min.
- **B3. lispsym's cells are dumped whole and copied in** (about
  400; three entries still).  Scope: §6's reference, cells and load
  for nil, t and unbound: in_emacs_image true of a c_symbol
  (pdumper/context.rs 628), the cells through the copied queue into
  the discardable section by dump_symbol_cell's field code, one
  CopyFromDump relocation; the loader's copy a memcpy after the
  dump's relocations.  Deleted: dump_builtin_symbol_cells
  (context.rs 1122), load_builtin_cells (load.rs 2844),
  install_lispsym_cells (image_install.rs 38), LoadedSymbol's use
  for them, and B2's step that names and files nil and t at the
  load (the copy brings their names, `interned` and `next`).
  self_representing_word (context.rs 132) and the loader's reading
  of a symbol's immediate word go by c_symbol_p's rule, not three
  constants.  GNU: pdumper.c 726-739, 936-937, 1510-1528, 1702-1716,
  3180-3202, 3392-3432, 5544-5549, 5766-5767.  Tests first (a guard:
  GNU and the base agree): a session evaluates `(put nil 'p 1)`,
  `(put t 'q 2)` and `(fset t 'car)`; after its dump and load by
  each binary, `(list (get nil 'p) (get t 'q) (symbol-function t)
  (symbol-name nil) (symbol-name t))` [GNU: (1 2 car "nil" "t"); in
  the `-Q` image (nil nil nil "nil" "t")]; B2's two guards on t and
  nil after a load; a library test that nil's and t's names after a
  load are strings of the image and that the loader made no
  BuiltinSymbolCells object.  Measure: startup and pdumper_load by
  function (the three cells' copy is 144 bytes).  Criterion: `git
  grep -n` of load_builtin_cells, install_lispsym_cells and
  dump_builtin_symbol_cells in src finds nothing; the image's copy
  relocation of lispsym is one, of 144 bytes.
  *As built (round 484).*  Where this text and §6 are not what was
  built.  (1) *The copy does not bring `next`, and the loader files the
  copied cells.*  By dump_symbol_cell's field code, which §6 asks for, a
  cell of the initial obarray has `next` 0 in an image: the buckets'
  heads are the loader's until R17a8, so a dumped `next` would be
  reached from nothing.  The loader files each copied cell whose header
  says interned by SymbolName::file_image, the call it makes for every
  mapped symbol, and restore_dumped_order then puts nil and t in their
  dumped places as at B2.  Without the filing an image of explicit
  roots, which has no obarray record, would leave a process with no nil
  or t in its obarray.  What went is B2's step whole
  (define_loaded_symbol: the name made at the load, init_symbol, the
  stores of lread.c 5460-5468), and define_symbol makes lread.c 5004's
  test itself again.  R17a8 deletes file_image for both kinds of cell.
  (2) *The copy relocation carries a length*, the payload's high half
  (GNU keeps type and length in the first word; here the kind word's
  upper half names a C variable's basis), the copies are the first
  entries of the Emacs relocation table, and the loader refuses one that
  is not of whole cells of lispsym in the discardable section, or that
  follows another kind's.  The library's test asserts LISPSYM_SIZE
  cells' bytes, so B4 changes no test for the 83,280.  (3) *The loader's
  rule for a lispsym word* (alloc::lispsym_word_p) is c_symbol_p's range
  and a multiple of a cell's size (alloc.c 5589-5590): this loader makes
  a symbol of an image's word, so a word inside a cell must be refused,
  which GNU's loader, reading no word, never asks; nil's word is read
  before the test, for cost alone (nine instructions a word).  A raw
  pointer to a lispsym cell is read by the tag (`Value::tagged_symbol`),
  and symbol_ptr_target is kept out of relocate_symbols
  (`#[inline(never)]`): inlined there it lengthened two of that loop's
  paths by an instruction and put startup 16,541 above the base.  (4)
  *The copied drain's assertion takes an object seen, on whatever queue*
  (the review's F1): a float that a lispsym cell names is on the cold
  queue when the copied drain writes the cell, seen and not dumped, and
  the first build aborted a dump after `(fset t 1.5)`.  GNU's eassert
  there (pdumper.c 1345-1347) is of state > DUMP_OBJECT_NOT_SEEN, which
  such a float fails in a build with checking; the release never runs it
  and dumps.  A cli_parity test holds a dump and a load to GNU's `(1.5
  2.5)`.  (5) *The load's copy is GNU's memcpy* (the review's F2): the
  four unused bytes of SymbolCell's first word are declared a Cell
  (`unused`, zero in every cell), so that every byte of a cell is
  interior-mutable and one copy of the block's bytes is sound; the
  gcmarkbit comes with it from the dump, where it is clear.  Three cells
  cost 82 instructions of copy_from_dump's own and one memcpy; at 1,738
  the memcpy reads 83,467 by callgrind's count (a `rep movsb` a byte),
  §6's figure.  copy_lispsym_contents stays for B2's save, install and
  reset.  (6) *Two tests of the base were restated*, each reading what
  B3 changed the form of: the closures' round trip reads lispsym after
  the load where it read LoadedImage::builtin_cells, and the queue
  order's test counts three strings and LISPSYM_SIZE, an image holding
  lispsym's names.  *What B4 meets first in this code.*
  dump_symbol_cell calls field_lv of a forwarded symbol's value and then
  writes the forward into the same word with a relocation of its own; no
  cell an image holds forwards to a heap object today, and of B4's
  entries `gc-cons-percentage` and `polling-period` hold floats in the
  `-Q` image: settle it before B4's first dump (GNU's dump_symbol writes
  a forward by dump_field_fixup_later alone, pdumper.c 2506-2507).  A
  raw pointer to Qunbound's cell is read by the rule and has no test,
  nothing reaching it today; an alias of one of B4's entries is the
  first such pointer past nil and t, and the library's test of aliases
  of nil and t through a dump and a load is the form to extend.
  Qunbound is named "unbound" after a load now.  *The image's format*: a
  lispsym symbol's word is 0, 48 or 96 (they were 0, 16 and 8); object
  type 19 is gone; three whole cells stand at the end of the discardable
  section; lispsym's names are strings of the image.  Nothing is bumped:
  each of the base and the head refuses the other's image by the
  fingerprint.  *What a Lisp program sees of B3*: nothing; the counters,
  mapatoms' count and `(garbage-collect)`'s counts are the base's.
  *Cost.*  Startup is 3,421 instructions lower by function: Loader::load
  16,665 lower, pdumper_load 4,026 and Loader::value_at 3,531 higher by
  the compiler's register allocation and alignment padding in code the
  stage did not change in kind, and the loop over the image's obarray
  record one padding no-op a symbol longer than the stage's first build
  had it (17,832); startup stands below the base in every run.
- **B4. The 1,735 entries, with the collector** (about 450; the
  Darwin table's 1,661 there).  Scope: LISPSYM_SIZE
  (alloc/symbols.rs 1118) is the table's length and the static's
  cells are init_symbol's (lispsym_cells, 1151); init_obarray_once
  defines the table's entries in index order, the three names GNU
  uninterns uninterned where syms_of_eval, syms_of_editfns and
  syms_of_print do it; `obarray`'s binding is made in `new` alone
  (§9); mark_lispsym_roots marks entries 3 and up as symbols and
  sweep_symbols clears the bits and counts the entries (§7);
  symbols_consed starts with them (alloc.c 8207); decode_word takes
  a lispsym word (§8); the copied block and the copier's contents
  grow with the size, their code being B2's and B3's.  *The names
  construct interns before a load* (§9): standard_descriptor
  (alloc/vectors/hash_tables.rs 813-819) names Qeq, Qeql and Qequal
  by their keys, and the time zone rule (eval.rs 8370,
  image_install.rs 326) reads Qwall's key.  *The manifest goes:*
  define_static_symbols' loop (eval.rs 10050-10083, the loop at
  10074) is the one reader of GNU_C_DEFSYMS (a grep of src, tests,
  tools, compat and .github finds no other; docs/handover's records
  and docs/oracle-build-contract.md 130 name the file as history),
  so with the loop go src/lisp/primitives/generated_gnu_c_defsyms.rs,
  compat/generate_gnu_c_defsym_manifest.el and the gate
  gnu_c_defsym_manifest_matches_fresh_regeneration (anti_cheat.rs
  1509-1545, registered at 3643, run at 3788).  B1's regeneration
  test of the table stands where the gate stood and is stricter
  (GNU's own make-docfile output for the configured build, not a
  scan of every platform's sources); the stage's record states the
  gate's removal, as T1 asks.  *A key is still a slot*, and one
  change keeps it right: the slot of a DEFSYM key is filled with its
  lispsym cell, found by the name's index (`get`, types/symbols.rs
  1914; the index is a compile-time search of the table), not by
  Fintern, so that a key used before a load, or after its name was
  uninterned, names the cell GNU's Qfoo names; B5 deletes the slot.
  The slot keys are filled by Fintern as before and are still
  records in the image, so `(garbage-collect)`'s used count at B4 is
  the entries, those records and the heap symbols alive (§7), and no
  test of B4 expects a count.  GNU: lisp.h 1190-1207; lread.c
  5455-5456; alloc.c 5589-5590, 6381-6385, 7767-7772, 8207; fns.c's
  hashtest_eq, hashtest_eql, hashtest_equal.  Tests first, GNU's
  answers in brackets (Linux's; a row whose answer is the table's is
  per target): round 453's criterion test in the form "a process
  made for an image holds no name of lispsym in its obarray before
  the load" (library; with TZ unset, so that the time zone rule is
  the symbol); `(list (sxhash-eq 'lambda) (sxhash-eq 'error)
  (sxhash-eq 'car) (sxhash-eq 'comm))` [(60 45 5634 4152), in `-Q`
  and after a dump and a load; the base answers addresses];
  `(intern-soft "xinput2")` and three more of the 42 [the symbols;
  the base nil]; a weak-key table whose only key is `ctime`,
  uninterned after the puthash, counted after a collection [1; the
  base 0]; `(put 'lambda 'r481 7)` before a dump, read after the
  load [7], with round 453's guard (the dumped list's `car`,
  `lambda`, `:test` and `integer`: [(t t t t t t 7 42 t equal t t t
  1 dumped)]) and its fault test (a session that uninterns
  `window-configuration` and `overlay`: [(t nil
  "window-configuration" t nil t nil nil)]); a guard, `(list
  (unintern 'overlay obarray) (intern-soft "overlay") (eq (intern
  "overlay") (type-of (make-overlay 1 1))) (type-of (make-overlay 1
  1)))` [(t nil nil overlay)]; two editors in one process with
  different plists, values and functions on `lambda`, `overlay`
  uninterned in one, each its own after switches and a collection
  (library).  Each new test plain and under EMAXX_GC_VERIFY=1.
  Measure: startup; one collection (gc.el); gcs-done at the probes'
  counts (the threshold); every probe by unit.py, and by fn.py in
  two environments where one rises (the static's place moves the
  stack scan).  Criterion: LISPSYM_SIZE is the table's length, 1,735
  on Linux; the image's symbol records are the slot keys alone (354
  at most on Linux); `git grep -n` of GNU_C_DEFSYMS and
  generated_gnu_c_defsyms finds nothing; no static or thread-local
  is keyed by a symbol's address (expected: none; round 481's grep
  of the statics and thread-locals whose types name a symbol found
  the allocator's frontier, LISPSYM, the counters and ACTIVE's three
  alone, and the review found none).
- **B5. A key is its index** (about 300, most of it deletions; no
  answer changes).  Scope: `SymbolKey` is §4's index: its word and
  its symbol are constants; the list of DEFSYM keys that B1 kept,
  their slots and B4's fill of them, `with` (99 sites read
  `symbol`), `held`, `intern`, `get`, `all_held`, `position_in_cold`
  and their part of mark_names and intern_all_keys are deleted for
  that kind; `SymbolKey::new` searches the target's table;
  `position_in` compares with constants.  The slot kind is
  untouched.  GNU: lisp.h 915-916 (LISPSYM_INITIALLY), 1190-1193.
  Tests first: none new (B4's rows and round 453's guards run
  through the keys and must not move); the library tests that read a
  key's slot (types/symbols.rs's tests, from 2101) converted where
  the slot is a DEFSYM key's, each assertion kept.  Measure: lex-rec
  and dyn-rec (210 lower each, computed), killall, replace-match,
  callint, callint-p and upcase-unibyte by unit.py, every other
  probe by the common condition; the mark of an editor's table
  (mark_names walks the slot keys' slots where it walked 1,130).
  Criterion: no function of `SymbolKey` reads ACTIVE_KEYS or a slot
  (a grep of its impl in types/symbols.rs: the thread-local is named
  by `SlotKey`'s functions and set_active_keys alone); `git grep -n`
  of all_held and position_in_cold in src finds nothing.
- **B6. The slot keys filled at first use; no symbol record** (about
  400, round 453's work on the slots that are left).  Scope: the
  slots' intern_all_keys and the builtin mark (eval.rs 8607-8610)
  are deleted; the BUILTIN bit, mark_builtin, is_builtin
  (alloc/symbols.rs 96, 910-916), the record path of dump_symbol
  (context.rs 1659-1710), symbol_of_record (load.rs 2498), the
  refile (2147) and install_symbol (image_install.rs 343) are
  deleted; image_state maps every symbol that is no lispsym entry; a
  slot naming a symbol the obarray does not hold under the key's
  name is written as a relocation of the slot (§9).  GNU: pdumper.c
  2449 (every symbol that is no lispsym entry is dumped where it
  lies), 1702-1716.  Tests first: `(nth 2 (assq 'symbols
  (garbage-collect)))` after `-Q --batch`, the used count alone [GNU:
  1737 for `--eval "(princ (nth 2 (assq 'symbols
  (garbage-collect))))"`, the base 1135; the round's other form
  answered 1736 and 1134]; the free count beside it is not asserted:
  the base has 4 free cells where GNU has none, its start making and
  dropping four symbols, which is not this plan's (found outside),
  so it stays 4.  Round 453's library tests, B4's criterion test
  tightened to an empty obarray at the load; a slot key
  (`last-command`, `after-load-alist`) after a load is the dumped
  list's symbol; one the dumping session uninterned stays uninterned
  with its slot naming the dumped cell; two editors each with their
  own slot keys.  Measure: startup (round 453: 2.42M below its
  base); construct for an image; one collection (the slot keys'
  3,098 marks go to the bitset, about 37,000 more, GNU's form);
  gcs-done at the probes' counts.  Criterion (R17a7's): the image
  holds no symbol record and its copied cells are lispsym's 1,735;
  `git grep -n` of mark_builtin, is_builtin (), symbol_of_record and
  intern_all_keys in src finds nothing; the obarray of a process
  made for an image is empty at the load.
- **B7. The sites that intern a lispsym name at use read the key**
  (mechanical, about 990 sites).  Scope: `Value::symbol ("foo")`,
  `Value::Symbol ("foo".into ())` and SymbolName::intern_str ("foo")
  whose literal is an entry of both targets' tables (988 sites; 6
  more name an entry of one table alone, 3 each, and keep their
  intern).  A site where GNU's C itself interns at use keeps its
  intern: GNU's C interns by literal 8 names that are entries of
  both tables (`circle`, `float-output-format`,
  `print-escape-multibyte`, `print-escape-nonascii`,
  `print-unreadable-function`, `set_internal`, `string-replace`,
  `up`), and one of the 988 sites names one, `up`, whose C interns
  are w32.c's (9637, 9721), compiled on neither target; so none of
  the 988 is expected to stay, and the stage checks each site's GNU
  line as it converts it.  Tests first, a fault row: `(let ((before
  (x-parse-geometry "80x24+10+20"))) (unintern "top" obarray) (let
  ((after (x-parse-geometry "80x24+10+20"))) (list (eq (car (rassq
  20 after)) (intern "top")) (eq (car (rassq 20 after)) (car (rassq
  20 before))))))` [GNU: (nil t), Qtop still the cell; the base (t
  nil), dispatch/frames.rs 712 interning a new `top`].  A path
  through such a site is cheaper by an oblookup.  Criterion: the
  stage's script (round 481's pattern, three calls with a literal
  that is an entry of both tables) over src, less the generated
  files, anti_cheat.rs, files named tests.rs and directories named
  tests or ending in _tests, finds no site outside a `#[cfg(test)]`
  item but those it lists as kept, each with its GNU line.

*Risks.*  The static of 83,280 bytes stands in the binary's data and
every symbol's word is an offset from it: where it stands moves the
conservative scan's second try of a word (round 480: lex-rec by
live_small_vector_holding's walk), so a probe near the limit is
settled by fn.py.  A static keyed by a symbol's address sees one
address for a DEFSYM in every editor of a process, as it does for
nil and t today: B4 lists them (grep) with the stage.  The test
copier and the image template (deep_clone_image, eval.rs 7072) copy
1,735 cells' contents (B2's code).  The anti-cheat lists (T2) gain
and lose the fields each stage adds or removes.  The Darwin table
is derived and unconfirmed until a Mac's regeneration test (S2), so
what B4 makes Lisp-visible on macOS rests on it.

*Lisp-visible* (each a test row above).  B4: `sxhash-eq` of a DEFSYM
symbol is GNU's number; the 42 names are interned; an uninterned
DEFSYM held only by a weak table stays.  B6: `(garbage-collect)`'s
used count of symbols is GNU's.  B7: a symbol C names stays the
cell after its name is uninterned.

**11. The estimates** (instructions).  Each figure says whether it
was measured or computed.  The base is bin/u480a, round 480's code,
whose paths here are round 452's (one collection 27,772,920 against
round 453's base 27,788,139; the key and image files changed by 126
lines since).  B's column is computed throughout, from this round's
counts (the marks by class, the key reads a unit) and the
disassembly's instructions a read or a mark; no build of B exists.

| | Base | 4c138ebc | B after B6 (all computed) |
|---|---|---|---|
| startup, `-Q --batch --eval nil` | 111,476,234 (measured, this round) | 2,415,693 lower (measured, round 453, against bin/r452b) | about 2.4M lower: 4c138ebc's measured savings, the cells' copy 83,330 more (measured for a copy of that size; GNU's own), the 759's first-use interns less |
| one collection (gc.el) | 27,772,920 (measured, this round) | 639,725 higher (measured, round 453) | about 57,000 lower: the 976's 11,610 marks (counted) at 12 less each, the 371's 3,098 (counted) at 12 more, the 1,130 key names' marks (round 453 counted 1,128) at 12 more, the root loop and the bits' clearing about 31,000 more (estimated from GNU's measured loop), mark_names' 759 slots less |
| live total after `-Q --batch` | 490,770 (measured, round 453, bin/r452b) | 383,131 (measured, round 453) | about 466,267: 4c138ebc's and 1,732 cells |
| threshold a batch run settles at | 981,540 (measured, round 453) | 800,000 (measured, round 453) | about 932,500: collections 5% oftener than the base's where 4c138ebc's are 23% |
| lex-rec, dyn-rec | 43,579.2, 28,608.8 (measured, this round) | lex-rec one collection more in its window (measured, round 453) | 210 lower each: 30 key reads a unit (counted), 9 instructions to 2 (read from the disassembly) |
| killall | 33,748.2 (measured, this round) | +3.9 (measured, round 453: the Option, not taken) | about 426 lower: 71 reads (counted) at 6 |
| replace-match | 37,578.0 (measured, this round) | one collection more (measured, round 453) | about 366 lower: 61 reads (counted) at 6 |
| callint | 1,087,872.9 (measured, this round) | one collection fewer (measured, round 453) | about 9,200 lower: 1,529 reads (counted) at 6, and part of 606 reads through position_in |
| callint-p | 8,838.4 (measured, this round) | +144.6 (measured, round 453: the mark) | about 36 lower: 6 reads (counted) at 6, and the collection's share |
| upcase-unibyte | 6,014.1 (measured, this round) | two collections more (measured, round 453) | 18 lower: 3 reads (counted) at 6 |
| string-match, native `purecopy`, interp-ignore, apply-11, mapcar-bc | 2,564.6, 67.1, 3,641.2, 1,256.7, 33,482.2 (measured, this round) | string-match -2.0, interp-ignore +12.8 (the mark), apply-11 +0.1, mapcar-bc one collection more (measured, round 453) | unchanged: no DEFSYM key read (counted) |

This round's probe figures are single runs of the base at half of
probes.sh's counts (scratch/r481/kr), taken to count key reads, and
are not a probe table; each stage measures its own, base against
head.

**12. Found outside the design** (round 481's design and its review),
one line each, with the stage that fixes it or "outside".

- 42 DEFSYM names the Linux oracle interns are not interned: B4.
- `sxhash-eq` of a DEFSYM symbol is an address where GNU's is the
  index's number: B4.
- An uninterned DEFSYM held only by a weak table is freed where GNU
  keeps it (round 448's line): B4.
- After `(unintern "t" obarray)` in one editor of a process, t's
  `interned` is the process's: B2.
- hash_tables.rs 813-819 interns the test's name at every standard
  descriptor made, the loader's among them: B4.
- completion.rs 1448 and 1467 search KEY_NAMES at run time at each
  minibuffer entry and exit: B1.
- 32 key names have no site and are interned at every start: B1.
- The used count of symbols after `-Q --batch` is 1,134 where GNU's
  is 1,736: B6.
- The selected editor's obarray is marked twice a collection (its
  interpreter's mark_roots and mark_scope_roots' ACTIVE): outside.
- symbols-consed is about 285 below GNU's once the entries are
  counted (18,333 against 18,002 today), and GNU's `-Q` obarray holds
  18,156 symbols where the base's holds 17,833, 42 of the 323 being
  lispsym's: outside.
- After `-Q --batch` the base has 4 free symbol cells where GNU has
  none (its start makes and drops four symbols): outside.
- gcs-done after `-Q --batch` and one `(garbage-collect)` is 2 in
  GNU and 1 in the base: outside.
- eval/coding.rs 253-254 and primitives/fontset.rs 510 intern "nil"
  and "t" by name where GNU's C says Qnil and Qt: outside (B2's run
  shows whether either is reached with no editor).
- is_keyboard_variable (types/symbols.rs 2013) is test-only, so
  three names are keys for a test's function alone: outside.
- A process whose image does not load constructs its `new` editor
  while the one made for the image still lives (batch.rs 665-667):
  outside; B2's claim saves and resets there, as for any second
  editor.
- The C_SLOT variables' GNU form, the forwarded C variable (§2.1),
  is owned by no stage of any plan (339 keys, 768 sites): outside
  (A3.8).
- docs/plans/d4-native-subrs.md called `purify-flag` a DEFSYM in two
  places (5.5 and 5.9's table); GNU has the DEFVAR_LISP and no
  Qpurify_flag: corrected there in round 481.
- The Darwin table is derived and unconfirmed until a Mac's
  regeneration test (§3): an evidence limit of B1.

- **R17a8. The initial obarray dumped and mapped; A4.1's symbols**
  (about 450; rewritten in round 481 to follow B1 to B7).  Scope: the
  initial obarray is an ordinary PVEC_OBARRAY whose 2^15 bucket words
  are dumped (dump_obarray_buckets) and lie in the image.  A bucket
  whose head is a lispsym symbol holds its word, which needs no
  relocation; any other head's word is relocated.  A mapped symbol's
  `next` is a relocated raw pointer, into the dump or, for a lispsym
  cell, into Emacs (RELOC_DUMP_TO_EMACS_PTR_RAW); a lispsym cell's
  `next` is relocated in the dump's copy of the cell, which B3's
  copy then brings in.  The load takes the buckets, files no symbol,
  and grow_obarray allocates new buckets (dumped ones are never
  freed); StandardBuckets' copy of the buckets, file_image and
  restore_dumped_order are deleted.  With several editors in one
  process each has its own buckets, the chains through lispsym's
  cells being each editor's contents (B2).  GNU: dump_obarray 2775,
  dump_obarray_buckets 2752, pdumper.c 1789-1796 and 4010-4013,
  lread.c's init_obarray_once (not run after a load).  Tests first:
  the r446 interning test, mapatoms order after a load equal to the
  dumped session's (a DEFSYM and a later symbol of one bucket among
  them), intern of a new name after a load growing the obarray,
  unintern of a dumped name and of a DEFSYM.  Saving: about 8M
  (file_image 2.40M and restore_dumped_order 6.80M, less about
  31,000 bucket and `next` relocations).  Criterion, A4.1 for
  symbols: the image holds no symbol record and its copied cells are
  lispsym's (B6); `git grep -n `file_image\|restore_dumped_order'
  src' finds nothing; the initial obarray's object in the image
  holds its bucket words; for_image makes no symbol the image
  provides.  The other records A4.1 names close with their own
  plans: the buffers, markers and overlays with d13 (S6-S11), the
  interval trees with R18's decision, the 51 root groups with C9's
  conversions of their host tables.

- **Risks.**  Host tables that hold a symbol by identity, made before
  the load today, each to be made after it or from the image: the key
  slots (SymbolKey), the forwards into CVariableCells, the kboard and
  the counters, the initial frame's parameter alist, the first
  buffers' local bindings (LocalCells), the coding system names
  (record_coding_system_name), the fontset table, the native face
  variables (initialize_native_face_variables), lface_id_to_name,
  detached_forwarded_variables, SymbolCells' edebug_entered, the
  where-is cache.  Several editors in one process (T6): an editor made
  beside a loaded one, and the image template's clones
  (deep_clone_image), must keep their own keys and forwards.  The
  anti-cheat field lists (T2): every field set after the load in image
  mode enters ROOTS_RESET_AFTER_LOAD, TRANSIENT_ROOTS or
  FIELDS_NOT_CARRIED, and every retired root slot (R17a5) leaves them,
  in the same commit; the dump format changes in each stage (T3).
- **R17b, hash tables, native subrs, floats: done (round 410).** Hash
  tables mapped and thawed in place (`hash_table_thaw`), native subrs
  mapped as Lisp_Subr objects with RELOC_NATIVE_SUBR fixups, floats in
  the cold section's float blocks, an image string's count kept as
  dumped; Loader::load 62.27M -> 53.45M.
- **Lisp-visible:** none, but where a stage's tests find the base
  differing from GNU (round 446: a kboard variable after a load).
- **Found, not staged:** Emaxx's makunbound of a kboard variable keeps
  it forwarded where data.c's set_internal makes it SYMBOL_PLAINVAL
  (1785); after -Q, function-key-map's printed entries differ from
  GNU's in order or contents.
- **Closes:** A4.1 ("image symbols and other records are still
  rebuilt") with d13's buffers, R18 and C9 for the converted groups.

### R18. Intervals as GNU's INTERVAL objects (decision; several rounds)

- intervals.c's balanced tree of 56-byte `struct interval` in interval
  blocks, marked by `mark_interval_tree` and swept by `sweep_intervals`,
  in place of the gap sequence (intervals.rs:50-80); `intervals-consed`
  raised by allocation; the census counts objects.
- **Decision first:** no Rust constraint forces the sequence (it is a
  performance choice), so A2.3 does not admit it as a deviation; B19 asks
  for real counters. If the owner keeps the sequence, record it as an
  explicit deviation with its measured advantage and keep `intervals-consed`
  documented as a count of make_interval events.
- **Closes:** B19's seventh counter, A3.6's text properties.

### Stage summary

| Stage | Hand lines | Expected | Lisp-visible change (GNU probe) | Items |
|---|---|---|---|---|
| R0 | 450 (tests) | — | — | — |
| R1 | 450 | setq-iq 932.6 → ~125, let-iq 1,312.6 → ~260 | none | A2.3, A3.4, A3.8 |
| R2 | 400 | setq-lastcmd 1,003.6 → ~130 | none | A2.3, A3.4, A3.8 |
| R3 | 150 | case-fold looking-at −30 | none | A3.4 |
| R4a/b | 350 + 500 | — | none | A2.3, A3.8 |
| R5 | 300 | put 564.6 → ~355 | defsubst deferral (probe) | A2.3, A3.8, A4.2 |
| R6a/b | 600 mech + 550 | mutex50 1,726.6 → ~700 | counts: mutex 9, condvar 17, thread 64 | A2.3, A3.6, A4.3, B19 |
| R7a/b | 600 mech + 550 | procname20 525.6 → ~375 | process counts | A2.3, A3.6, A4.3 |
| R8 | 550 | priv-intern lower | obarray 2, winconf 121 | A3.6, A4.3, B19 |
| R9 | 2 × 550 | — | counts of fonts, modules, tree-sitter, SQLite | A3.6, A4.3 |
| R10 | 450 | record decode −2 | none | A2.3, A3.8, A4.2, A4.3 |
| R11a/b | 2 × 550 | encodechar 733.6 → ~490 | probes in S0 | A2.3, A3.4, A4.3 |
| R12 | 2 × 550 | codingget 806.6 → ~700 | probes in S0 | A2.3, A3.4, A4.3 |
| R13 | 500 + mech | getnil 521.6 → ~225 | none | A2.3, A3.6 |
| R14 | 300 + tests | conses −1..−3, 16 MB on 2M conses | none | A3.3 |
| R15 | 250 | — | free counts | A3.3, A4.3 |
| R16 | 450 | dirty −2.3 MB, explicit-gc −1.6% | none | A4.1, A4.2 |
| R17a1-a8 | 350 + mech, 350, 250, 450 + mech, 500, 550, B1-B7 (300 + mech, 450, 400, 450, 300, 400, mech), 450 | pdumper_load 86.3M → about 75.5M, construct for an image 6.5M → about 2M | a kboard variable after a load (GNU's since round 446); B4: `sxhash-eq` of a DEFSYM, 42 names interned, a weak table's uninterned DEFSYM; B6: the used count of symbols; B7: a C-named symbol after `unintern` | A4.1 |
| R17b | done (round 410) | Loader::load 62.3M → 53.5M | a dumped float in a weak table | A4.1 |
| R18 | decision | — | — | B19, A3.6 |

**When the items close** (with the other plans): A2.3 after R1-R13 with
d14's S8 and the thread plan's stage 6; A3.4 after R1-R3, R11, R12 and
d13; A3.6 after R6-R9, R13, d14 S7 and d13 (strings' 16 bytes stay a
named deviation, §2.6); A3.8 after R1, R2, R4, R5, R10, d14 S7 and d13
S11 (the last adapters); A4.1 after R16 and R17 (and d13 for buffers);
A4.2 after R5, R10, R16; A3.3 after R14 and R15; A4.3 after R6-R12 and
R15 with d13 S10; B19 after R6, R8 and R18's decision with d13 S10, in
the final run.

## 4. Traps and open questions

**T1. The round audit (tools/round_audit.py).** H6 counts `#[test]`
functions and assertions removed against added: R4, R10 and R14 delete
tests of removed machinery (`record_registry.rs`'s test, the weak-cons
tests, the native timer tests); each must convert, not drop, its
assertions, and the stage must add at least as many. H5 forbids any new
`#[allow]`, `#[expect]` or `cfg_attr(..., allow)`: code a stage leaves used
only by tests is gated `#[cfg(test)]`; the module-wide `#![allow(dead_code)]`
of types.rs and buffer.rs already hides dead runtime code (A1 was found
that way), so each stage checks its removals with a scratch build without
that allowance (not committed). R4 (new state) fires for R16's bitset and
R2's kboard: name their GNU counterparts in the record. R6 (reporting
infrastructure) fires for R5 (src/compat.rs, batch.rs's report) and for
any change to the anti-cheat file.

**T2. The anti-cheat gates (src/anti_cheat.rs).**
`interpreter_value_fields_are_gc_roots_or_documented` (1608) scans
`InterpreterState`'s fields whose types mention `Value`, `SymbolCells`,
`LocalCells` or `BufferLocalBindings` and requires each in the root-marking
functions or its documented list; it also parses `struct ThreadState {`
and the text from `if record.kind == RecordKind::Thread` to
`Kind::ReaderForm(form) =>` in eval.rs (1721-1735) and panics if they are
missing: R4b and R6b must move that check to the new visitor in the same
commit. `interpreter_roots_are_dumped_or_documented` (1753) requires every
`self.field` the marking reads to be dumped or in `ROOTS_RESET_AFTER_LOAD`/
`TRANSIENT_ROOTS`; `interpreter_fields_are_carried_or_documented` (1823)
requires every field to be dumped or in `FIELDS_NOT_CARRIED`: each removed
field leaves those lists in the same commit (a stale entry is not caught),
each new field enters them. The census formulas are tests in
primitives/tests.rs (`garbage_collect_reports_the_live_census` 20416,
`native_pseudovector_census_matches_gnu_word_layout` 26068 and their
neighbours): R6-R10 change counts toward GNU's and must state each changed
expectation old and new, as round 378 did.

**T3. The dump format and fingerprint.** The fingerprint is the
executable's SHA-256 (pdumper/image.rs:32-70), so any build refuses an old
image; no `.pdmp` is committed. Formats change in R4a (a root slot), R5
(ErtTests), R10 (record codes), R13 (nil/t), R14 (cons blocks), R16-R17;
pdumper/tests.rs builds its images in the test. The image template of the
test support (thread plan P9) is rebuilt per process.

**T4. Native code and modules that hold handles.** GNU's `.eln` files
are loaded as they are: nil is the immediate 0, every other constant comes
from `d_reloc` (comp.c:1790-1802), so only the words the loader writes
change (R13); `symbols_with_pos_enabled` is read through a relocated
pointer (comp.c:1570), so R1's Boolfwd must keep that address stable.
Native subrs and units already have GNU's layouts (native_functions.rs:12,
native_units.rs:13). Modules see only `emacs_value` boxes
(modules/mod.rs:44); R9 moves user pointers and module functions into
objects without changing the ABI, but a user pointer's finalizer now runs
from the sweep's `cleanup_vector`, which must not call into the runtime.

**T5. No lint suppression** (goal §8, round audit H5): see T1. R6's and
R7's Rust-owned handles must not need `#[allow(clippy::vec_box)]` beyond
the existing ones.

**T6. Several editors in one process.** Tests build many interpreters
(the thread plan's subject). R1's forwards point into one editor's state:
the test copier (eval.rs:4053-4120, cfg(test)) must re-point them. R13's
`LISPSYM` makes nil's and t's plists and function cells process-wide, as
GNU's are; T2 shows whether any test relied on per-editor nil plists.

**T7. Process-heavy and thread-heavy validation.** R6 and R7 change the
objects the reaper thread, the sentinels and the suspended native stacks
touch; run the process, thread and network files of the frozen
inventory and `native_thread_continuations`, not only the library tests.

**T8. The ERT report** (R5) is what the frozen comparison reads: the
discovered-test lists of all 519 files must be identical before and after.

**T9. d13's S4 extends the evaluator mirror** (it adds `case-fold-search`
and `parse-sexp-lookup-properties` to `FORWARDED_EVAL_CELLS`). Land R1
first and make S4 use the forwarded fields, or the mirror grows.

**T10. R11/R12 touch coding.rs (4,714 lines) and the charset loader:**
the coding systems are defined at startup by mule-conf.el and the image;
every change runs the coding, charset and file-I/O files of the frozen
inventory.

**Open questions.**
- **Q1 (R18):** GNU's interval objects, or the sequence as a documented
  deviation. The owner's decision; B19 depends on it.
- **Q2 (R15):** which sizes `garbage-collect` prints while a cell is
  larger than GNU's struct: GNU's (Lisp sees GNU's numbers, the physical
  record states the rest) or the actual (Lisp sees the difference). Today
  it prints GNU's; the plan keeps that and adds the physical record.
- **Q3 (§2.6):** whether to replace the cons `allocated` bitmap by GNU's
  `dead_object ()` car (2,030 conses a block; the free list then links
  through the cdr).
- **Q4:** the string cell's 16 extra bytes: `borrows` is Rust's aliasing
  guard while a borrow of the bytes lives; the mark word and flags could
  share one word (40 bytes). No stage here; A3.6 lists it.
- **Q5 (R5):** the defsubst deferral's origin and whether its upstream test
  still needs it with the native-compiled image.
- **Q6:** frames (`FrameValue`'s `RefCell<FrameState>`, types.rs:1083) and
  terminals keep Rust structs inside their objects with no registry or
  mirror (FrameState holds objects, not ids); their layouts differ from
  GNU's, which the census shows. Not in this group's items; recorded for
  A3.6's review.

## Appendix: probes and raw numbers

Scratch: `the scratch directory mirrors/`.

- `bin/cgd.sh PROBE N1 N2`: callgrind of both editors at two counts, the
  difference an iteration.
- `batch1.txt`, `batch2.txt` (100,000:300,000, GNU / Emaxx, an
  iteration of the byte-compiled loop, its 116.0 / 71.6 included): base
  116.0/71.6; put 399.0/564.6; get 338.0/220.6; getnil 388.0/521.6;
  plistnil 354.0/384.6; setq-iq 248.0/932.6; setq-pl 248.0/120.6; let-iq
  630.0/1,312.6; let-pl 630.0/249.6; setq-lastcmd 257.0/1,003.6; mutex
  709.0/726.6; mutex50 709.0/1,726.6; threadname 366.0/381.6; procbuf
  371.0/399.6; procname 371.0/392.6; procname20 (the last of 21)
  371.0/525.6; charsetp 428.0/407.6; charcharset 535.0/634.6; codingp
  431.0/413.6; codingget 708.0/806.6; encodechar 493.0/733.6; symname-nil
  and symname-sym 176.0/103.6; let-cfs 1,291.0/974.6. handler-deep 7,248.3/11,322.4 and
  handler-shallow 1,328.3/2,542.4 (20,000:60,000).
- `probes/counts.el`, `counts2.el`: `memory-use-counts` deltas (§1.11).
- `probes/free.el`: `garbage-collect` after freeing 100,000 conses.
- `probes/rss.el`: VmRSS and Private_Dirty around two collections.
- `probes/lisp-visible.el`: `mapatoms` while interning, collections
  under equal settings, `makunbound` of `max-lisp-eval-depth`.
- `cg-emaxx-startup.out`, `cg-gnu-startup.out`: `-Q --batch -l empty.el`,
  129,778,726 and 152,161,966 instructions.
