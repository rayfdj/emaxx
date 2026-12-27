use super::*;
use crate::lisp::types::Kind;

fn replacement_case_action(interp: &Interpreter, matched: &str) -> Option<CaseAction> {
    let case_symbols_as_words = case_symbols_as_words_enabled(interp);
    let mut previous_is_word = false;
    let mut some_multiletter_word = false;
    let mut some_lowercase = false;
    let mut some_uppercase = false;
    let mut some_nonuppercase_initial = false;

    for character in matched.chars() {
        let code = character as u32;
        let (lowercase, uppercase) = current_case_classes(interp, code);
        if lowercase {
            some_lowercase = true;
            if previous_is_word {
                some_multiletter_word = true;
            } else {
                some_nonuppercase_initial = true;
            }
        } else if uppercase {
            some_uppercase = true;
            if previous_is_word {
                some_multiletter_word = true;
            }
        } else if !previous_is_word {
            // This mirrors search.c's treatment of a caseless character at a
            // word boundary: it cannot establish a capitalized word.
            some_nonuppercase_initial = true;
        }
        previous_is_word = case_word_char(interp, character, case_symbols_as_words);
    }

    if !some_lowercase && some_multiletter_word {
        Some(CaseAction::Up)
    } else if !some_nonuppercase_initial && some_multiletter_word {
        Some(CaseAction::UpcaseInitials)
    } else if !some_nonuppercase_initial && some_uppercase {
        Some(CaseAction::Up)
    } else {
        None
    }
}

fn invalid_backslash(interp: &Interpreter) -> LispError {
    crate::lisp::primitives::values::doprnt_error(
        interp,
        "Invalid use of `\\' in replacement text",
        &[],
    )
}

/// search.c Freplace_match.
fn replace_match(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut Env,
) -> Result<Value, LispError> {
    let newtext = args[0];
    let Kind::StringObject(newtext_ref) = newtext.kind() else {
        return Err(LispError::WrongTypeArgument("stringp".into(), newtext));
    };
    let fixedcase = args.get(1).is_some_and(Value::is_truthy);
    let string = args.get(3).copied().filter(|value| !value.is_nil());
    let subexp = args.get(4).copied().filter(|value| !value.is_nil());
    let source = match string {
        Some(string) => match string.kind() {
            Kind::StringObject(source) => Some(source),
            _ => return Err(LispError::WrongTypeArgument("stringp".into(), string)),
        },
        None => None,
    };
    // Most replacement texts have no backslash directive: the fast path.
    let literal =
        args.get(2).is_some_and(Value::is_truthy) || !newtext_ref.borrow().bytes().contains(&b'\\');
    // search_regs.num_regs: a `\\N' or SUBEXP below it names a register
    // whether or not the regexp had the group.
    let num_regs = interp.search_regs_num_regs;
    let Some(regs) = interp.last_match_data.clone().filter(|_| num_regs > 0) else {
        return Err(crate::lisp::primitives::values::doprnt_error(
            interp,
            "`replace-match' called before any match found",
            &[],
        ));
    };
    let sub = match subexp {
        None => 0,
        Some(value) => {
            let n = match value.kind() {
                Kind::Integer(n) => Some(n),
                Kind::BigInteger(_) => None,
                _ => return Err(LispError::WrongTypeArgument("integerp".into(), value)),
            };
            match n {
                Some(n) if (0..num_regs as i64).contains(&n) => n as usize,
                _ => {
                    return Err(LispError::SignalValue(Value::list([
                        Value::symbol("args-out-of-range"),
                        value,
                        Value::Integer(0),
                        Value::Integer(num_regs as i64 - 1),
                    ])));
                }
            }
        }
    };
    let group = |index: usize| regs.get(index).copied().flatten();
    let in_bounds = |(start, end): (usize, usize)| match source {
        None => {
            let buffer = interp.buffer.borrow();
            buffer.point_min() <= start && end <= buffer.point_max()
        }
        Some(source) => end <= source.borrow().len(),
    };
    let (sub_start, sub_end) = match group(sub) {
        Some(range) if in_bounds(range) => range,
        Some((start, end)) => {
            return Err(LispError::SignalValue(Value::list([
                Value::symbol("args-out-of-range"),
                Value::Integer(start as i64),
                Value::Integer(end as i64),
            ])));
        }
        None => {
            return Err(LispError::SignalValue(Value::list([
                Value::symbol("error"),
                Value::string("replace-match subexpression does not exist"),
                subexp.unwrap_or(Value::Nil),
            ])));
        }
    };
    // How to casify, from the matched text.
    let case_action = if fixedcase {
        None
    } else {
        let matched = match source {
            Some(source) => regexp::slice_string_chars(&source.borrow().text(), sub_start, sub_end),
            None => interp
                .buffer
                .borrow()
                .buffer_substring(sub_start, sub_end)
                .map_err(|error| LispError::Signal(error.to_string()))?,
        };
        replacement_case_action(interp, &matched)
    };

    if let Some(source) = source {
        let substring = |object: &crate::lisp::types::StringObjectRef,
                         from: usize,
                         to: usize|
         -> Result<Value, LispError> {
            Ok(Value::StringObject(
                object.borrow().substring(from, to, true)?,
            ))
        };
        let source_len = source.borrow().len();
        let before = substring(&source, 0, sub_start)?;
        let after = substring(&source, sub_end, source_len)?;
        let mut newtext = newtext;
        if !literal {
            // Substitute parts of the match into NEWTEXT, piece by piece
            // with their properties, as concat3 accumulates them.
            let codes = string_like(&newtext)
                .expect("newtext is a string")
                .character_codes();
            let mut pieces = Vec::new();
            let mut lastpos = 0;
            let mut pos = 0;
            while pos < codes.len() {
                let c = codes[pos];
                pos += 1;
                let mut substitution = None;
                let mut delbackslash = false;
                if c == i64::from(b'\\') {
                    let Some(&c) = codes.get(pos) else {
                        return Err(invalid_backslash(interp));
                    };
                    pos += 1;
                    match u8::try_from(c).map(char::from) {
                        Ok('&') => substitution = Some((sub_start, sub_end)),
                        Ok(digit @ '1'..='9') => {
                            let index = digit as usize - '0' as usize;
                            substitution = Some(if index < num_regs {
                                group(index).unwrap_or((0, 0))
                            } else {
                                (0, 0)
                            });
                        }
                        Ok('\\') => delbackslash = true,
                        Ok('?') => {}
                        _ => return Err(invalid_backslash(interp)),
                    }
                }
                if let Some((start, end)) = substitution {
                    if pos - 2 != lastpos {
                        pieces.push(substring(&newtext_ref, lastpos, pos - 2)?);
                    }
                    pieces.push(substring(&source, start, end)?);
                    lastpos = pos;
                } else if delbackslash {
                    pieces.push(substring(&newtext_ref, lastpos, pos - 1)?);
                    lastpos = pos;
                }
            }
            if pos != lastpos {
                pieces.push(substring(&newtext_ref, lastpos, pos)?);
            }
            newtext = super::call(interp, "concat", &pieces, env)?;
        }
        if let Some(action) = case_action {
            newtext = casify_value(interp, &newtext, action, env)?;
        }
        return super::call(interp, "concat", &[before, newtext, after], env);
    }

    // The replacement text, in the buffer's multibyteness when NEWTEXT's
    // directives rebuild it (and then without properties).
    let buf_multibyte = interp.current_buffer().multibyte();
    let newtext_parts = string_like(&newtext).expect("newtext is a string");
    // Whether NEWTEXT itself is inserted, its intervals grafted as
    // replace_range finds them after the hooks; a substituted text is a
    // new string with none.
    let (text, extended, newtext_inserted) = if literal {
        (newtext_parts.text, newtext_parts.extended_chars, true)
    } else {
        let str_multibyte = newtext_parts.multibyte;
        let codes = newtext_parts.character_codes();
        let to_buffer = |c: u32, after_backslash: bool| -> u32 {
            if str_multibyte {
                if !buf_multibyte && !(after_backslash && c < 0x80) {
                    // CHAR_TO_BYTE8.
                    if (RAW_BYTE8_BASE + 0x80..=RAW_BYTE8_BASE + 0xFF).contains(&c) {
                        c - RAW_BYTE8_BASE
                    } else {
                        c & 0xFF
                    }
                } else {
                    c
                }
            } else if buf_multibyte && c >= 0x80 {
                // make_char_multibyte.
                RAW_BYTE8_BASE + c
            } else {
                c
            }
        };
        let mut substed = Vec::with_capacity(codes.len());
        let mut really_changed = false;
        let mut pos = 0;
        while pos < codes.len() {
            let c = to_buffer(codes[pos] as u32, false);
            pos += 1;
            if c != u32::from(b'\\') {
                // CHAR_STRING's bytes: in a unibyte buffer a non-ASCII
                // character adds its multibyte form's bytes.
                if buf_multibyte || c < 0x80 {
                    substed.push(c);
                } else {
                    let (bytes, len) = crate::lisp::types::string_data::encode_character(c)?;
                    substed.extend(bytes[..len].iter().map(|&byte| u32::from(byte)));
                }
                continue;
            }
            really_changed = true;
            let Some(&next) = codes.get(pos) else {
                return Err(invalid_backslash(interp));
            };
            pos += 1;
            let c = to_buffer(next as u32, true);
            let index = match char::from_u32(c) {
                Some('&') => Some(sub),
                Some(digit @ '1'..='9') if (digit as usize - '0' as usize) < num_regs => {
                    let index = digit as usize - '0' as usize;
                    group(index).is_some().then_some(index)
                }
                Some('\\') => {
                    substed.push(c);
                    None
                }
                _ => return Err(invalid_backslash(interp)),
            };
            if let Some((start, end)) = index.and_then(group) {
                substed.extend(buffer_region_codes(interp, start, end));
            }
        }
        if really_changed {
            let (text, extended) = text_from_codes(&substed, buf_multibyte);
            (text, extended, false)
        } else {
            (newtext_parts.text, newtext_parts.extended_chars, true)
        }
    };
    let inschars = text.chars().count();
    let newpoint = sub_start + inschars;
    // replace_range (prepare, no inherit, markers, adjusting the match
    // data, its own change hooks inhibited); the case conversion follows,
    // a change of its own, then the replacement's signal_after_change.
    let length = sub_end - sub_start;
    modify_current_buffer(
        interp,
        sub_start,
        sub_end,
        true,
        env,
        |interp, from, env| {
            let to = (from + length).min(interp.current_buffer().zv()).max(from);
            // replace_range's make_buffer_string_both of the old text.
            crate::lisp::primitives::textprop::update_deleted_text_properties(
                interp, from, to, false, env,
            )?;
            let to = to.min(interp.current_buffer().zv()).max(from);
            // insdel.c:replace_range grafts the new text's intervals as
            // string_intervals (NEW) reads them after the hooks, without
            // inheritance; no Lisp runs while they are read.
            let newtext_state = newtext_inserted.then(|| newtext_ref.borrow());
            let source = match newtext_state
                .as_ref()
                .and_then(|state| state.props.intervals())
            {
                Some(intervals) => crate::buffer::InsertedProperties::Intervals {
                    source: intervals,
                    inherit: false,
                },
                None => crate::buffer::InsertedProperties::PLAIN,
            };
            let from = interp.replace_range_current_buffer(from, to, &text, &extended, source)?;
            drop(newtext_state);
            if let Some(match_data) = interp.last_match_data.as_mut() {
                regexp::update_search_regs(match_data, from, to, from + inschars);
            }
            if let Some(action) = case_action {
                let start = interp
                    .last_match_data
                    .as_ref()
                    .and_then(|match_data| match_data.get(sub).copied().flatten())
                    .map_or(from, |(start, _)| start);
                casify_buffer_region(interp, start, newpoint, action, env)?;
            }
            if interp.search_regs_num_regs != num_regs {
                return Err(LispError::Signal(
                    "Match data clobbered by buffer modification hooks".into(),
                ));
            }
            let point = {
                let buffer = interp.buffer.borrow();
                newpoint.clamp(buffer.point_min(), buffer.point_max())
            };
            interp.buffer.borrow_mut().goto_char(point);
            Ok((
                Some(AfterChange::new(sub_start, length, inschars).composing(
                    sub_start,
                    newpoint,
                    CHECK_BORDER,
                )),
                (),
            ))
        },
    )?;
    Ok(Value::Nil)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct BufferReplacementHunk {
    old_start: usize,
    old_end: usize,
    new_start: usize,
    new_end: usize,
}

fn replacement_hunks_from_matches(
    old_len: usize,
    new_len: usize,
    matches: &[(usize, usize)],
) -> Vec<BufferReplacementHunk> {
    let mut hunks = Vec::new();
    let (mut old_cursor, mut new_cursor) = (0, 0);
    for &(old_index, new_index) in matches {
        if old_cursor != old_index || new_cursor != new_index {
            hunks.push(BufferReplacementHunk {
                old_start: old_cursor,
                old_end: old_index,
                new_start: new_cursor,
                new_end: new_index,
            });
        }
        old_cursor = old_index + 1;
        new_cursor = new_index + 1;
    }
    if old_cursor != old_len || new_cursor != new_len {
        hunks.push(BufferReplacementHunk {
            old_start: old_cursor,
            old_end: old_len,
            new_start: new_cursor,
            new_end: new_len,
        });
    }
    hunks
}

fn heuristic_replacement_hunks(old: &[char], new: &[char]) -> Vec<BufferReplacementHunk> {
    let mut prefix = 0;
    while prefix < old.len() && prefix < new.len() && old[prefix] == new[prefix] {
        prefix += 1;
    }
    let mut suffix = 0;
    while suffix < old.len().saturating_sub(prefix)
        && suffix < new.len().saturating_sub(prefix)
        && old[old.len() - 1 - suffix] == new[new.len() - 1 - suffix]
    {
        suffix += 1;
    }
    if prefix == old.len() && prefix == new.len() {
        Vec::new()
    } else {
        vec![BufferReplacementHunk {
            old_start: prefix,
            old_end: old.len() - suffix,
            new_start: prefix,
            new_end: new.len() - suffix,
        }]
    }
}

/// Compute a bounded longest-common-subsequence edit plan.  The matrix is
/// deliberately capped by MAX-COSTS: beyond that limit we retain the common
/// head and tail and use one coarse middle replacement, matching GNU's
/// contract that MAX-COSTS may reduce diff quality without making the call
/// fail.  A time-limit breach is distinct and makes the caller report nil.
fn non_destructive_replacement_hunks(
    old: &[char],
    new: &[char],
    max_costs: usize,
    deadline: Option<Instant>,
) -> Option<Vec<BufferReplacementHunk>> {
    let timed_out = || deadline.is_some_and(|limit| Instant::now() >= limit);
    if timed_out() {
        return None;
    }
    let cells = old.len().checked_add(1).and_then(|rows| {
        new.len()
            .checked_add(1)
            .and_then(|columns| rows.checked_mul(columns))
    });
    if cells.is_none_or(|cells| cells > max_costs) {
        return Some(heuristic_replacement_hunks(old, new));
    }

    let columns = new.len() + 1;
    let mut lengths = vec![0_u32; cells.unwrap_or(0)];
    for old_index in (0..old.len()).rev() {
        if timed_out() {
            return None;
        }
        for new_index in (0..new.len()).rev() {
            let slot = old_index * columns + new_index;
            lengths[slot] = if old[old_index] == new[new_index] {
                lengths[(old_index + 1) * columns + new_index + 1] + 1
            } else {
                lengths[(old_index + 1) * columns + new_index]
                    .max(lengths[old_index * columns + new_index + 1])
            };
        }
    }

    let mut matches = Vec::new();
    let (mut old_index, mut new_index) = (0, 0);
    while old_index < old.len() && new_index < new.len() {
        if old[old_index] == new[new_index]
            && lengths[old_index * columns + new_index]
                == lengths[(old_index + 1) * columns + new_index + 1] + 1
        {
            matches.push((old_index, new_index));
            old_index += 1;
            new_index += 1;
        } else if lengths[(old_index + 1) * columns + new_index]
            >= lengths[old_index * columns + new_index + 1]
        {
            // Prefer deleting from the target on ties.  Besides making the
            // result deterministic, this retains the same earlier source
            // match GNU's diff does for ambiguous one-character matches.
            old_index += 1;
        } else {
            new_index += 1;
        }
    }
    Some(replacement_hunks_from_matches(
        old.len(),
        new.len(),
        &matches,
    ))
}

fn apply_buffer_replacement_hunks(
    interp: &mut Interpreter,
    env: &mut crate::lisp::types::Env,
    target_start: usize,
    target_end: usize,
    source_chars: &[char],
    source_props: Option<&crate::intervals::Intervals>,
    hunks: &[BufferReplacementHunk],
) -> Result<(), LispError> {
    if hunks.is_empty() {
        return Ok(());
    }
    let old_len = target_end - target_start;
    let new_len = source_chars.len();
    // editfns.c:Freplace_buffer_contents announces one change of the whole
    // region and applies the differences with the hooks inhibited.
    modify_current_buffer(
        interp,
        target_start,
        target_end,
        false,
        env,
        |interp, _, env| {
            // GNU records the excursion before applying its diff.  A marker, rather
            // than a numeric point, is essential here: if a matching character near
            // point survives, point must continue to follow that character.
            let saved_point = interp.current_buffer().pt();
            let saved_point_marker = match interp.make_marker().kind() {
                Kind::Marker(id) => id,
                _ => unreachable!("make_marker returns a marker"),
            };
            interp.set_marker(
                saved_point_marker,
                Some(saved_point),
                Some(interp.current_buffer_id()),
            )?;

            let restore_hooks =
                interp.bind_special_dynamic("inhibit-modification-hooks", Value::T, env)?;
            // The saved point is a marker held here, in no Lisp object, across
            // the edits: a root while they run.
            let held: &[Value] = &[Value::Marker(saved_point_marker)];
            let edit_result: Result<(), LispError> =
                interp.with_lisp_stack_roots(&held, |interp| {
                    for hunk in hunks.iter().rev() {
                        let from = target_start + hunk.old_start;
                        let to = target_start + hunk.old_end;
                        if from < to {
                            // del_range_2's make_buffer_string_both.
                            crate::lisp::primitives::textprop::update_deleted_text_properties(
                                interp, from, to, false, env,
                            )?;
                            interp
                                .delete_region_current_buffer_unreturned(from, to)
                                .map_err(|error| LispError::Signal(error.to_string()))?;
                        }
                        if hunk.new_start < hunk.new_end {
                            let inserted: String =
                                source_chars[hunk.new_start..hunk.new_end].iter().collect();
                            let inserted_len = hunk.new_end - hunk.new_start;
                            interp.buffer.borrow_mut().goto_char(from);
                            // Finsert_buffer_substring of the source's text:
                            // copy_intervals of it, grafted without
                            // inheritance.
                            let copy = source_props.and_then(|intervals| {
                                intervals.copy(hunk.new_start, inserted_len).ok().flatten()
                            });
                            let props = match &copy {
                                Some(source) => crate::buffer::InsertedProperties::Intervals {
                                    source,
                                    inherit: false,
                                },
                                None => crate::buffer::InsertedProperties::PLAIN,
                            };
                            interp.insert_current_buffer_with(&inserted, props, false)?;
                        }
                    }
                    Ok(())
                });
            let restore_result =
                interp.restore_special_binding_carrying(restore_hooks, &edit_result, env);
            let restored_point = interp
                .marker_position(saved_point_marker)
                .unwrap_or(saved_point)
                .clamp(interp.current_buffer().begv(), interp.current_buffer().zv());
            interp.buffer.borrow_mut().goto_char(restored_point);
            let _ = interp.set_marker(saved_point_marker, None, None);
            edit_result?;
            restore_result?;
            Ok((
                Some(AfterChange::new(target_start, old_len, new_len).composing(
                    target_start,
                    target_start + new_len,
                    CHECK_INSIDE,
                )),
                (),
            ))
        },
    )
}

define_dispatch!(
    pub(super) fn call(
        interp: &mut Interpreter,
        name: &str,
        args: &[Value],
        env: &mut crate::lisp::types::Env,
    ) -> Result<Value, LispError> {
        match name {
            "match-beginning" | "match-end" => match_bound_named(interp, name, args, env),
            "match-data" => {
                if args.len() > 3 {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                if args.get(2).is_some_and(Value::is_truthy)
                    && let Some(reuse) = args.get(1)
                {
                    let mut tail = *reuse;
                    while let Kind::Cons(cell) = tail.kind() {
                        let marker_id = match cell.car.get().kind() {
                            Kind::Marker(marker_id) => Some(marker_id),
                            _ => None,
                        };
                        if let Some(marker_id) = marker_id {
                            interp.set_marker(marker_id, None, None)?;
                            cell.car.set(Value::Nil);
                        }
                        tail = cell.cdr.get();
                    }
                }
                let use_integers = args.first().is_some_and(Value::is_truthy);
                let source_buffer_id = if use_integers {
                    None
                } else {
                    interp.last_thing_searched.map(|buffer| buffer.id)
                };
                let mut items = Vec::new();
                let match_data = interp.last_match_data.clone().unwrap_or_default();
                let live_register_count = match_data
                    .iter()
                    .rposition(Option::is_some)
                    .map_or(0, |index| index + 1);
                for entry in match_data.into_iter().take(live_register_count) {
                    match entry {
                        Some((start, end)) => {
                            if let Some(buffer_id) = source_buffer_id {
                                let start_marker = interp.make_marker();
                                let Kind::Marker(start_id) = start_marker.kind() else {
                                    unreachable!("make_marker always returns a marker")
                                };
                                let end_marker = interp.make_marker();
                                let Kind::Marker(end_id) = end_marker.kind() else {
                                    unreachable!("make_marker always returns a marker")
                                };
                                interp.set_marker(start_id, Some(start), Some(buffer_id))?;
                                interp.set_marker(end_id, Some(end), Some(buffer_id))?;
                                items.push(start_marker);
                                items.push(end_marker);
                            } else {
                                items.push(Value::Integer(start as i64));
                                items.push(Value::Integer(end as i64));
                            }
                        }
                        None => {
                            items.push(Value::Nil);
                            items.push(Value::Nil);
                        }
                    }
                }
                // search.c:Fmatch_data: with INTEGERS the buffer searched
                // last, live or killed, ends the list.
                if use_integers && let Some(buffer) = interp.last_thing_searched {
                    items.push(Value::Buffer(buffer));
                }
                let Some(reuse) = args
                    .get(1)
                    .filter(|value| matches!(value.kind(), Kind::Cons(_)))
                else {
                    return Ok(Value::list(items));
                };
                let mut tail = *reuse;
                let mut previous = None;
                let mut item_index = 0usize;
                while let Kind::Cons(cell) = tail.kind() {
                    cell.car
                        .set(items.get(item_index).cloned().unwrap_or(Value::Nil));
                    item_index += 1;
                    previous = Some(Value::Cons(cell));
                    tail = cell.cdr.get();
                }
                if item_index < items.len()
                    && let Some(previous) = previous
                {
                    previous.set_cdr(Value::list(items.into_iter().skip(item_index)))?;
                }
                Ok(*reuse)
            }
            "set-match-data" => {
                need_arg_range(name, args, 1, 2)?;
                if interp.running_asynch_code {
                    crate::lisp::primitives::save_search_regs(interp);
                }
                if args[0].is_nil() {
                    // GNU clears every allocated search register but keeps
                    // the register state established.  `match-data' still
                    // returns nil, while `match-beginning'/'match-end' return
                    // nil rather than reporting that no search ever ran
                    // (unless none ever did: no registers are allocated).
                    interp.last_match_data = (interp.search_regs_num_regs > 0).then(|| vec![None]);
                    interp.last_thing_searched = None;
                    return Ok(Value::Nil);
                }
                let items = args[0].to_vec()?;
                // The registers grown to the list's pairs (list_length
                // halved, a trailing buffer counted) as xpalloc grows them.
                let length = items.len() / 2;
                if length > interp.search_regs_num_regs {
                    interp.search_regs_num_regs = crate::lisp::primitives::xpalloc_registers(
                        interp.search_regs_num_regs,
                        length - interp.search_regs_num_regs,
                    );
                }
                let mut restored = Vec::new();
                let mut restored_buffer = None;
                // search.c:Fset_match_data coerces detached markers to zero;
                // ordinary buffer-position coercion correctly rejects them.
                let match_position = |value: &Value| match value.kind() {
                    Kind::Marker(marker) => Ok(marker.position().unwrap_or(0)),
                    _ => position_from_value(interp, value),
                };
                let mut index = 0usize;
                while index + 1 < items.len() {
                    if let Kind::Buffer(buffer) = items[index].kind() {
                        restored_buffer = Some(buffer);
                        break;
                    }
                    for item in [&items[index], &items[index + 1]] {
                        if let Kind::Marker(marker_id) = item.kind()
                            && restored_buffer.is_none()
                        {
                            restored_buffer = interp
                                .marker_buffer_id(marker_id)
                                .and_then(|id| interp.buffer_object(id));
                        }
                    }
                    let start = if items[index].is_nil() {
                        None
                    } else {
                        Some(match_position(&items[index])?)
                    };
                    let end = if items[index + 1].is_nil() {
                        None
                    } else {
                        Some(match_position(&items[index + 1])?)
                    };
                    restored.push(match (start, end) {
                        (Some(start), Some(end)) => Some((start, end)),
                        _ => None,
                    });
                    index += 2;
                }
                if let Some(Kind::Buffer(buffer)) = items.get(index).map(|v| v.kind()) {
                    restored_buffer = Some(buffer);
                }
                if args.get(1).is_some_and(Value::is_truthy) {
                    let mut tail = args[0];
                    while let Kind::Cons(cell) = tail.kind() {
                        let marker_id = match cell.car.get().kind() {
                            Kind::Marker(marker_id) => Some(marker_id),
                            _ => None,
                        };
                        if let Some(marker_id) = marker_id {
                            interp.set_marker(marker_id, None, None)?;
                            cell.car.set(Value::Nil);
                        }
                        tail = cell.cdr.get();
                    }
                }
                interp.last_match_data = (interp.search_regs_num_regs > 0).then_some(restored);
                interp.last_thing_searched = restored_buffer;
                Ok(Value::Nil)
            }
            "match-data--translate" => {
                need_args(name, args, 1)?;
                let Kind::Integer(delta) = args[0].kind() else {
                    return Err(LispError::WrongTypeArgument("fixnump".into(), args[0]));
                };
                if let Some(match_data) = &mut interp.last_match_data {
                    for entry in match_data.iter_mut().flatten() {
                        entry.0 = (entry.0 as i64).saturating_add(delta).max(0) as usize;
                        entry.1 = (entry.1 as i64).saturating_add(delta).max(0) as usize;
                    }
                }
                Ok(Value::Nil)
            }
            "looking-at" | "posix-looking-at" => looking_at_named(interp, name, args, env),
            "newline-cache-check" => {
                need_arg_range(name, args, 0, 1)?;
                // search.c: CHECK_BUFFER, a killed buffer included.
                interp.decode_buffer(args.first())?;
                // Emaxx does not maintain GNU's optional long-line newline
                // cache.  GNU's documented result when no cache exists is nil.
                Ok(Value::Nil)
            }
            "re--describe-compiled" => {
                need_arg_range(name, args, 1, 2)?;
                let raw = args.get(1).is_some_and(Value::is_truthy);
                search::describe_compiled(interp, env, &args[0], raw)
            }

            "replace-match" => {
                need_arg_range(name, args, 1, 5)?;
                replace_match(interp, args, env)
            }

            "replace-buffer-contents" => {
                need_arg_range(name, args, 1, 3)?;
                // editfns.c: Fget_buffer and nsberror, then the liveness.
                let source = interp.get_buffer_or_error(&args[0])?;
                let source_id = interp
                    .live_buffer_id(source)
                    .ok_or_else(|| LispError::Signal("Selecting deleted buffer".into()))?;
                if source_id == interp.current_buffer_id() {
                    return Err(LispError::Signal(
                        "Cannot replace a buffer with itself".into(),
                    ));
                }
                let (source_text, source_props) = {
                    let source = interp.get_buffer_by_id(source_id).ok_or_else(|| {
                        LispError::Signal(format!("No buffer with id {source_id}"))
                    })?;
                    (
                        source
                            .buffer_substring(source.point_min(), source.point_max())
                            .map_err(|error| LispError::Signal(error.to_string()))?,
                        source.copy_intervals(source.point_min(), source.point_max()),
                    )
                };
                let target_start = interp.current_buffer().begv();
                let target_end = interp.current_buffer().zv();
                let target_text = interp
                    .buffer
                    .borrow()
                    .buffer_substring(target_start, target_end)
                    .map_err(|error| LispError::Signal(error.to_string()))?;
                let old_chars: Vec<char> = target_text.chars().collect();
                let new_chars: Vec<char> = source_text.chars().collect();

                let max_costs = match args.get(2).map(|v| v.kind()) {
                    None | Some(Kind::Nil) => 1_000_000,
                    Some(Kind::Integer(value)) => (value).max(0) as usize,
                    Some(Kind::BigInteger(value)) => value.to_usize().unwrap_or_else(|| {
                        if value.sign() == Sign::Minus {
                            0
                        } else {
                            usize::MAX
                        }
                    }),
                    Some(value) => {
                        return Err(LispError::WrongTypeArgument(
                            "integerp".into(),
                            value.value(),
                        ));
                    }
                };
                let deadline = match args.get(1).map(|v| v.kind()) {
                    None | Some(Kind::Nil) => None,
                    Some(value) => {
                        let seconds = numeric_to_f64(interp, &value.value())?;
                        if seconds <= 0.0 {
                            Some(Instant::now())
                        } else if seconds.is_finite() {
                            Some(Instant::now() + Duration::from_secs_f64(seconds))
                        } else {
                            None
                        }
                    }
                };

                let (hunks, non_destructive) = match non_destructive_replacement_hunks(
                    &old_chars, &new_chars, max_costs, deadline,
                ) {
                    Some(hunks) => (hunks, true),
                    None => (
                        vec![BufferReplacementHunk {
                            old_start: 0,
                            old_end: old_chars.len(),
                            new_start: 0,
                            new_end: new_chars.len(),
                        }],
                        false,
                    ),
                };
                apply_buffer_replacement_hunks(
                    interp,
                    env,
                    target_start,
                    target_end,
                    &new_chars,
                    source_props.as_ref(),
                    &hunks,
                )?;
                Ok(if non_destructive {
                    Value::T
                } else {
                    Value::Nil
                })
            }
            "subst-char-in-region" => {
                // (subst-char-in-region START END FROMCHAR TOCHAR &optional NOUNDO)
                need_arg_range(name, args, 4, 5)?;
                let (from, to) = validate_region(interp, &args[0], &args[1])?;
                let character = |value: Value| match value.kind() {
                    Kind::Integer(code) if (0..=MAX_CHAR as i64).contains(&code) => Ok(code as u32),
                    _ => Err(LispError::WrongTypeArgument("characterp".into(), value)),
                };
                let fromc = character(args[2])?;
                let toc = character(args[3])?;
                // editfns.c: in a multibyte buffer the two characters must
                // be as long; in a unibyte one each stands for its byte.
                let multibyte = interp.current_buffer().multibyte();
                let (fromc, toc) = if multibyte {
                    if emacs_multibyte_char_len(fromc)? != emacs_multibyte_char_len(toc)? {
                        return Err(crate::lisp::primitives::values::doprnt_error(
                            interp,
                            "Characters in `subst-char-in-region' have different byte-lengths",
                            &[],
                        ));
                    }
                    (fromc, toc)
                } else {
                    (fromc & 0xFF, toc & 0xFF)
                };
                // modify_text from the first FROMCHAR to END, then a
                // signal of the first to the last substituted.
                let Some(first) = buffer_region_codes(interp, from, to)
                    .iter()
                    .position(|&code| code == fromc)
                else {
                    return Ok(Value::Nil);
                };
                let changed = from + first;
                let noundo = args.get(4).is_some_and(Value::is_truthy);
                modify_current_buffer(interp, changed, to, false, env, |interp, _, env| {
                    let to = to.min(interp.current_buffer().zv()).max(changed);
                    let mut codes = buffer_region_codes(interp, changed, to);
                    let Some(last) = codes.iter().rposition(|&code| code == fromc) else {
                        return Ok((None, ()));
                    };
                    codes.truncate(last + 1);
                    let last_changed = changed + last + 1;
                    let fontify = !noundo
                        && !interp
                            .symbol_value_key(cached_symbol!("buffer-access-fontify-functions"))
                            .unwrap_or(Value::Nil)
                            .is_nil();
                    if fontify {
                        // Each record_change's make_buffer_string runs
                        // `buffer-access-fontify-functions' over its
                        // character, the ones before it substituted.
                        interp.buffer.borrow_mut().modify_text(changed, to);
                        let (replacement, extended) = text_from_codes(&[toc], multibyte);
                        for (offset, &code) in codes.iter().enumerate() {
                            if code != fromc {
                                continue;
                            }
                            let pos = changed + offset;
                            crate::lisp::primitives::textprop::update_buffer_properties(
                                interp,
                                pos,
                                pos + 1,
                                env,
                            )?;
                            let mut buffer = interp.buffer.borrow_mut();
                            if pos >= buffer.point_max() {
                                break;
                            }
                            buffer.record_change(pos, 1);
                            buffer.replace_text_in_place(pos, pos + 1, &replacement, &extended)?;
                            drop(buffer);
                            interp.family_after_in_place_edit();
                        }
                        let length = last_changed - changed;
                        return Ok((
                            Some(AfterChange::new(changed, length, length).composing(
                                changed,
                                last_changed,
                                CHECK_ALL,
                            )),
                            (),
                        ));
                    }
                    let mut buffer = interp.buffer.borrow_mut();
                    // modify_text at the first change, from it to the
                    // region's end, then record_change for each character
                    // replaced (none under NOUNDO).
                    if noundo {
                        buffer.modify_text_unrecorded(changed, to);
                    } else {
                        buffer.modify_text(changed, to);
                    }
                    for (offset, code) in codes.iter_mut().enumerate() {
                        if *code == fromc {
                            if !noundo {
                                buffer.record_change(changed + offset, 1);
                            }
                            *code = toc;
                        }
                    }
                    let (replaced, extended) = text_from_codes(&codes, multibyte);
                    // GNU substitutes characters IN PLACE: text properties
                    // and markers in the region are untouched (fill-region's
                    // newline→space pass must keep erc-button's props intact).
                    buffer.replace_text_in_place(changed, last_changed, &replaced, &extended)?;
                    drop(buffer);
                    interp.family_after_in_place_edit();
                    let length = last_changed - changed;
                    Ok((
                        Some(AfterChange::new(changed, length, length).composing(
                            changed,
                            last_changed,
                            CHECK_ALL,
                        )),
                        (),
                    ))
                })?;
                Ok(Value::Nil)
            }

            "internal--labeled-narrow-to-region" => {
                need_args(name, args, 3)?;
                // editfns.c:Finternal__labeled_narrow_to_region: the bounds
                // before as the outermost restriction (when none is labeled
                // yet), Fnarrow_to_region, then the bounds after under
                // LABEL.
                let buffer_id = interp.current_buffer_id();
                let outermost = (interp.current_buffer().begv(), interp.current_buffer().zv());
                super::buffer_edit::narrow_current_buffer(interp, &args[0], &args[1])?;
                let (start, end) = (interp.current_buffer().begv(), interp.current_buffer().zv());
                interp.push_labeled_restriction(buffer_id, args[2], start, end, outermost)?;
                Ok(Value::Nil)
            }

            "internal--labeled-widen" => {
                need_args(name, args, 1)?;
                // editfns.c:Finternal__labeled_widen: the innermost
                // restriction goes when it is LABEL's (EQ), then Fwiden.
                let buffer_id = interp.current_buffer_id();
                if interp.labeled_restriction_label_is(buffer_id, args[0]) {
                    interp.pop_labeled_restriction(buffer_id);
                }
                super::buffer_edit::widen_current_buffer(interp);
                Ok(Value::Nil)
            }

            "transpose-regions" => {
                if args.len() < 4 || args.len() > 5 {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                // editfns.c:Ftranspose_regions validates each region.
                let (mut start1, mut end1) = validate_region(interp, &args[0], &args[1])?;
                let (mut start2, mut end2) = validate_region(interp, &args[2], &args[3])?;
                let given = [(start1, end1), (start2, end2)];
                if start2 < end1 {
                    std::mem::swap(&mut start1, &mut start2);
                    std::mem::swap(&mut end1, &mut end2);
                }
                if start2 < end1 {
                    return Err(LispError::Signal("Transposed regions overlap".into()));
                }
                if (start1 == end1 || start2 == end2) && end1 == start2 {
                    return Ok(Value::Nil);
                }
                let leave_markers = args.get(4).is_some_and(|value| value.is_truthy());
                // The spans record_change makes strings of, each running
                // `buffer-access-fontify-functions': before modify_text
                // (and so before the change hooks) when the second region
                // is the shorter in bytes, after it otherwise.
                let (len1_byte, len2_byte) = {
                    let buffer = interp.buffer.borrow();
                    let byte = |position| buffer.marker_byte_position(position);
                    (byte(end1) - byte(start1), byte(end2) - byte(start2))
                };
                let recorded: &[(usize, usize)] = if end1 != start2 && len1_byte == len2_byte {
                    &[(start1, end1), (start2, end2)]
                } else {
                    &[(start1, end2)]
                };
                let early = end1 != start2 && len1_byte > len2_byte;
                if early {
                    crate::lisp::primitives::textprop::update_buffer_properties(
                        interp, start1, end2, env,
                    )?;
                }
                // editfns.c: modify_text over both regions and what lies
                // between, the text rearranged where it stands, then one
                // change of it all.
                modify_current_buffer(interp, start1, end2, false, env, |interp, _, env| {
                    if !early {
                        for &(from, to) in recorded {
                            crate::lisp::primitives::textprop::update_buffer_properties(
                                interp, from, to, env,
                            )?;
                        }
                    }
                    // GNU rearranges the text the hooks left without looking
                    // again; text they removed is out of range here.
                    if end2 > interp.current_buffer().z() {
                        return Err(LispError::SignalValue(Value::list([
                            Value::symbol("args-out-of-range"),
                            Value::Integer(start1 as i64),
                            Value::Integer(end2 as i64),
                        ])));
                    }
                    // LEAVE_MARKERS: adjust_markers_bytepos over the
                    // whole span (transpose_markers makes no such check).
                    if leave_markers {
                        interp.adjust_suspend_auto_hscroll(start1, end2);
                    }
                    interp.buffer.borrow_mut().transpose_regions(
                        (start1, end1),
                        (start2, end2),
                        given,
                        leave_markers,
                    )?;
                    interp.family_after_in_place_edit();
                    // The compositions at the rearranged regions' edges,
                    // before the change is signaled.
                    let (len1, len2) = (end1 - start1, end2 - start2);
                    update_compositions(interp, start1, start1 + len2, CHECK_BORDER, env)?;
                    if end1 == start2 {
                        update_compositions(interp, start1 + len2, end2, CHECK_TAIL, env)?;
                    } else {
                        update_compositions(interp, end2 - len1, end2, CHECK_BORDER, env)?;
                    }
                    Ok((
                        Some(AfterChange::new(start1, end2 - start1, end2 - start1)),
                        (),
                    ))
                })?;
                Ok(Value::Nil)
            }

            "encode-coding-region" | "decode-coding-region" => {
                if args.len() < 3 {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                // GNU records the coding under the symbol the caller gave
                // (the euc-jp alias stays `euc-jp'); canonicalization is the
                // codec's business, not last-coding-system-used's.
                load_coding_system(interp, &args[2], env)?;
                let coding =
                    crate::lisp::primitives::coding::checked_coding_given(interp, &args[2])?;
                enum Destination {
                    Replace,
                    Return,
                    Buffer(u64),
                }
                // coding.c:code_convert_region: CHECK_BUFFER of a
                // destination other than nil and t, then validate_region.
                // Nil is the current buffer, and the current buffer given
                // is the source itself, converted where it stands.
                let destination = match args.get(3).map(|v| v.kind()) {
                    None | Some(Kind::Nil) => Destination::Replace,
                    Some(Kind::T) => Destination::Return,
                    Some(Kind::Buffer(_)) => match interp.resolve_buffer_id(&args[3])? {
                        id if id == interp.current_buffer_id() => Destination::Replace,
                        id => Destination::Buffer(id),
                    },
                    Some(_) => return Err(LispError::WrongTypeArgument("bufferp".into(), args[3])),
                };
                let (start, end) = validate_region(interp, &args[0], &args[1])?;
                // The region as encode_coding_object and decode_coding_object
                // read it: its characters (those beyond Unicode included)
                // and, for encoding, the `charset' properties the ISO-2022
                // encoder takes as annotations.
                let region = {
                    let buffer = interp.buffer.borrow();
                    let text = buffer
                        .buffer_substring(start, end)
                        .map_err(|error| LispError::Signal(error.to_string()))?;
                    let props = if name == "encode-coding-region" {
                        buffer.copy_intervals(start, end)
                    } else {
                        None
                    };
                    make_shared_string_value_with_extended_chars(
                        text,
                        props,
                        buffer.is_multibyte(),
                        buffer.substring_extended_chars(start, end),
                    )
                };
                let return_string = matches!(destination, Destination::Return);
                let mut buffer_decode = None;
                let transformed = if name == "encode-coding-region" {
                    crate::lisp::primitives::coding::encode_coding_region_value(
                        interp, &region, coding, env,
                    )?
                } else {
                    // decode_coding_object decodes into the destination
                    // buffer as it is, multibyte or not; a string result
                    // follows the coding.
                    let dst_multibyte = match destination {
                        Destination::Replace => Some(interp.current_buffer().multibyte()),
                        Destination::Return => None,
                        Destination::Buffer(id) => interp
                            .get_buffer_by_id(id)
                            .map(|buffer| buffer.is_multibyte()),
                    };
                    match dst_multibyte {
                        Some(dst_multibyte) => {
                            let decoded =
                                crate::lisp::primitives::coding::decode_coding_text_for_buffer(
                                    interp,
                                    &region,
                                    coding,
                                    dst_multibyte,
                                    env,
                                )?;
                            let value = decoded.value;
                            buffer_decode = Some(decoded);
                            value
                        }
                        None => decode_coding_text(
                            interp,
                            &region,
                            coding,
                            None,
                            return_string,
                            true,
                            env,
                        )?,
                    }
                };
                let transformed_string = string_like(&transformed)
                    .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), transformed))?;
                // coding->produced_char: the characters converted, however
                // many bytes they take in a unibyte buffer.
                let transformed_length = transformed_string.text.chars().count();
                let decoding = name == "decode-coding-region";
                match destination {
                    Destination::Return => Ok(transformed),
                    Destination::Replace => {
                        // produce_charset's `charset' properties go on
                        // with the text, at its characters' offsets even
                        // in a unibyte buffer.
                        let transformed_props = transformed_string.props.clone();
                        // A decode inserted a call at a time takes its
                        // characters, written into a unibyte buffer as
                        // each call's are.
                        let layout = buffer_decode
                            .as_ref()
                            .and_then(|decode| decode.layout.as_ref());
                        let (decoded_text, decoded_extended) = match layout {
                            Some(_) => (
                                transformed_string.text.clone(),
                                transformed_string.extended_chars.clone(),
                            ),
                            None => (String::new(), Vec::new()),
                        };
                        let form = if decoding
                            && !interp.current_buffer().multibyte()
                            && transformed_string.multibyte
                        {
                            unibyte_destination_form(&transformed_string)?
                        } else {
                            transformed_string
                        };
                        let inserted = form.text.chars().count();
                        let old_length = end - start;
                        // decode_coding_object and encode_coding_object
                        // save point and mark the markers to put back
                        // before the hooks and the deletion, which a
                        // decoding makes with point at FROM.
                        let saved_pt = interp.current_buffer().pt();
                        interp.mark_markers_for_conversion(start, end);
                        if decoding {
                            interp.buffer.borrow_mut().goto_char(start);
                        }
                        let replaced = modify_current_buffer(
                            interp,
                            start,
                            end,
                            false,
                            env,
                            |interp, _, env| {
                                interp
                                    .delete_region_current_buffer_unreturned(start, end)
                                    .map_err(|error| LispError::Signal(error.to_string()))?;
                                interp.buffer.borrow_mut().goto_char(start);
                                let (text, extended) = match layout {
                                    Some(_) => (&decoded_text, &decoded_extended),
                                    None => (&form.text, &form.extended_chars),
                                };
                                insert_converted_text_at(
                                    interp,
                                    start,
                                    text,
                                    transformed_props.as_ref(),
                                    extended,
                                    transformed_length,
                                    decoding,
                                    layout,
                                    env,
                                )?;
                                // produce_annotation's Fput_text_property of
                                // a range a translation left past the call's
                                // text: over what follows it in the buffer,
                                // args-out-of-range past its end.
                                if let Some((from, to, charset)) =
                                    buffer_decode.as_ref().and_then(|decode| decode.overrun)
                                {
                                    let (from, to) = (start + from, start + to);
                                    if to > interp.current_buffer().zv() {
                                        return Err(LispError::SignalValue(Value::list([
                                            Value::symbol("args-out-of-range"),
                                            Value::Integer(from as i64),
                                            Value::Integer(to as i64),
                                        ])));
                                    }
                                    if let Some(charset) = charset {
                                        let plist = Value::list([
                                            Value::Symbol(cached_symbol!("charset").symbol()),
                                            Value::Symbol(charset),
                                        ]);
                                        crate::lisp::primitives::textprop::add_text_properties(
                                            interp,
                                            &Value::Integer(from as i64),
                                            &Value::Integer(to as i64),
                                            plist,
                                            Value::Nil,
                                            env,
                                        )?;
                                    }
                                }
                                Ok((
                                    Some(
                                        AfterChange::new(start, old_length, transformed_length)
                                            .composing(
                                                start,
                                                start + transformed_length,
                                                CHECK_ALL,
                                            ),
                                    ),
                                    (),
                                ))
                            },
                        );
                        // The post-read conversion where the text was
                        // decoded, its additions counted in what was
                        // produced.
                        let produced = replaced.and_then(|()| match &buffer_decode {
                            Some(decode) => crate::lisp::primitives::coding::finish_buffer_decode(
                                interp,
                                decode,
                                start,
                                transformed_length,
                                env,
                            ),
                            None => Ok(transformed_length),
                        });
                        // Where the converted text now ends: coding->produced
                        // past FROM in a unibyte buffer, produced_char in a
                        // multibyte one, the conversion's change included.
                        let new_end = (start
                            + inserted
                            + produced.as_ref().copied().unwrap_or(transformed_length))
                        .saturating_sub(transformed_length);
                        interp.settle_markers_after_conversion(start, new_end);
                        let produced = produced?;
                        let point = if saved_pt < start {
                            saved_pt
                        } else if saved_pt < end {
                            start
                        } else {
                            (saved_pt + new_end).saturating_sub(end)
                        };
                        interp.buffer.borrow_mut().goto_char(point);
                        Ok(Value::Integer(produced as i64))
                    }
                    Destination::Buffer(buffer_id) => insert_converted_text(
                        interp,
                        buffer_id,
                        &transformed,
                        buffer_decode.as_ref(),
                        env,
                    ),
                }
            }

            "encode-coding-string" => {
                if args.len() < 2 {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                // coding.c:code_convert_string: CHECK_STRING, then the
                // coding system, then a destination that is no t a buffer.
                if !args[0].is_string() {
                    return Err(LispError::WrongTypeArgument("stringp".into(), args[0]));
                }
                // Verbatim for the same reason as the region ops above.
                load_coding_system(interp, &args[1], env)?;
                let coding =
                    crate::lisp::primitives::coding::checked_coding_given(interp, &args[1])?;
                let nocopy = args.get(2).is_some_and(Value::is_truthy);
                let Some(buffer_id) = code_convert_destination(interp, args.get(3))? else {
                    // code_convert_string's fast path for a string result
                    // stores the coding system as given.
                    return encode_coding_value(
                        interp,
                        &args[0],
                        coding,
                        Some(args[1]),
                        nocopy,
                        env,
                    );
                };
                // A nil coding system with a buffer destination encodes
                // with no-conversion.
                let encoded = encode_coding_value(
                    interp,
                    &args[0],
                    Some(coding.unwrap_or_else(|| {
                        crate::lisp::types::SymbolName::intern_str("no-conversion")
                    })),
                    None,
                    false,
                    env,
                )?;
                insert_converted_text(interp, buffer_id, &encoded, None, env)
            }

            "decode-coding-string" => {
                if args.len() < 2 {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                if !args[0].is_string() {
                    return Err(LispError::WrongTypeArgument("stringp".into(), args[0]));
                }
                load_coding_system(interp, &args[1], env)?;
                let coding =
                    crate::lisp::primitives::coding::checked_coding_given(interp, &args[1])?;
                let nocopy = args.get(2).is_some_and(Value::is_truthy);
                let destination = code_convert_destination(interp, args.get(3))?;
                // code_convert_string's ASCII shortcut applies only when
                // returning a string, never when inserting into a buffer.
                let dst_multibyte = destination.and_then(|id| {
                    interp
                        .get_buffer_by_id(id)
                        .map(|buffer| buffer.is_multibyte())
                });
                match (destination, dst_multibyte) {
                    (Some(buffer_id), Some(dst_multibyte)) => {
                        let decoded =
                            crate::lisp::primitives::coding::decode_coding_text_for_buffer(
                                interp,
                                &args[0],
                                coding,
                                dst_multibyte,
                                env,
                            )?;
                        let value = decoded.value;
                        insert_converted_text(interp, buffer_id, &value, Some(&decoded), env)
                    }
                    _ => decode_coding_text(
                        interp,
                        &args[0],
                        coding,
                        Some(args[1]),
                        nocopy,
                        false,
                        env,
                    ),
                }
            }
            "json-parse-string" => {
                if args.is_empty() {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                // json.c Fjson_parse_string: CHECK_STRING, then the
                // arguments, then the string's bytes as Emacs holds them.
                let Kind::StringObject(string) = args[0].kind() else {
                    return Err(LispError::WrongTypeArgument("stringp".into(), args[0]));
                };
                let options = json_parse_options(&args[1..])?;
                let input = string.borrow().bytes().to_vec();
                json::parse_string_bytes(interp, &input, &options)
            }
            "json-parse-buffer" => {
                let options = json_parse_options(args)?;
                // json.c Fjson_parse_buffer reads from point to Z, the
                // narrowing ignored.  It leaves point past the value even
                // beyond ZV; point here stays within the narrowing.
                let (start, text, extended, multibyte) = {
                    let buffer = interp.buffer.borrow();
                    let start = buffer.point();
                    (
                        start,
                        buffer.text_to_z(start),
                        buffer.substring_extended_chars(start, buffer.size_total() + 1),
                        buffer.is_multibyte(),
                    )
                };
                let (value, moved) =
                    json::parse_buffer_text(interp, &text, multibyte, &extended, &options)?;
                interp.buffer.borrow_mut().goto_char(start + moved);
                Ok(value)
            }
            "json-serialize" => {
                if args.is_empty() {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                let (null_object, false_object) = json_serialize_options(&args[1..])?;
                Ok(json::serialize(interp, &args[0], &null_object, &false_object)?.into_value())
            }
            "json-insert" => {
                if args.is_empty() {
                    return Err(LispError::WrongNumberOfArgs(name.into(), args.len()));
                }
                let (null_object, false_object) = json_serialize_options(&args[1..])?;
                let serialized = json::serialize(interp, &args[0], &null_object, &false_object)?;
                // json.c Fjson_insert copies the UTF-8 bytes into the gap: a
                // multibyte buffer reads them as its own characters, a real
                // U+E000..U+E0FF included.
                if interp.current_buffer().multibyte() {
                    let text = serialized.text();
                    let extended: Vec<(usize, u32)> =
                        if memchr::memchr(0xEE, text.as_bytes()).is_some() {
                            text.chars()
                                .enumerate()
                                .filter(|(_, ch)| raw_byte_from_regex_char(*ch).is_some())
                                .map(|(index, ch)| (index, ch as u32))
                                .collect()
                        } else {
                            Vec::new()
                        };
                    insert_text_from_gap(interp, text, &extended, env)?;
                } else {
                    let text = serialized.unibyte_text();
                    insert_text_from_gap(interp, &text, &[], env)?;
                }
                Ok(Value::Nil)
            }

            "insert-before-markers" => insert_impl(interp, args, env, false, true),
            "insert-before-markers-and-inherit" => insert_impl(interp, args, env, true, true),
        }
    }
);

/// The `looking-at' family under NAME: one body, each name a subr's
/// function pointer below.
fn looking_at_named(
    interp: &mut Interpreter,
    name: &str,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    need_arg_range(name, args, 1, 2)?;
    regexp::looking_at_impl(
        interp,
        &args[0],
        name == "posix-looking-at",
        !args.get(1).is_some_and(Value::is_truthy),
        env,
    )
}

/// The `looking-at' primitive, callable directly (a subr's function pointer).
pub(super) fn direct_looking_at(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    looking_at_named(interp, "looking-at", args, env)
}

/// The `posix-looking-at' primitive, callable directly (a subr's function pointer).
pub(super) fn direct_posix_looking_at(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    looking_at_named(interp, "posix-looking-at", args, env)
}

/// The `match-beginning' family under NAME: one body, each name a subr's
/// function pointer below.
fn match_bound_named(
    interp: &mut Interpreter,
    name: &str,
    args: &[Value],
    _env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    need_args(name, args, 1)?;
    // search.c:match_limit: CHECK_FIXNUM, a negative subexpression
    // args-out-of-range against 0.
    let index = args[0].as_fixnum()?;
    if index < 0 {
        return Err(LispError::SignalValue(Value::list([
            Value::symbol("args-out-of-range"),
            args[0],
            Value::Integer(0),
        ])));
    }
    let match_data = interp
        .last_match_data
        .as_ref()
        .ok_or_else(|| LispError::Signal("No match data, because no search succeeded".into()))?;
    let result = match_data
        .get(index as usize)
        .and_then(|entry| *entry)
        .map(|(start, end)| {
            if name == "match-beginning" {
                Value::Integer(start as i64)
            } else {
                Value::Integer(end as i64)
            }
        })
        .unwrap_or(Value::Nil);
    Ok(result)
}

/// The `match-beginning' primitive, callable directly (a subr's function pointer).
pub(super) fn direct_match_beginning(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    match_bound_named(interp, "match-beginning", args, env)
}

/// The `match-end' primitive, callable directly (a subr's function pointer).
pub(super) fn direct_match_end(
    interp: &mut Interpreter,
    args: &[Value],
    env: &mut crate::lisp::types::Env,
) -> Result<Value, LispError> {
    match_bound_named(interp, "match-end", args, env)
}

/// code_convert_string's DST_OBJECT: nil or t returns a string, anything
/// else must be a buffer to insert into.
fn code_convert_destination(
    interp: &Interpreter,
    destination: Option<&Value>,
) -> Result<Option<u64>, LispError> {
    match destination {
        None => Ok(None),
        Some(value) if value.is_nil() || crate::lisp::types::eq(*value, Value::T) => Ok(None),
        Some(value) if !matches!(value.kind(), Kind::Buffer(_)) => {
            Err(LispError::WrongTypeArgument("bufferp".into(), *value))
        }
        Some(value) => interp.resolve_buffer_id(value).map(Some),
    }
}

/// code_convert_string with a buffer destination: CONVERTED inserted at
/// the buffer's point, which stays before it, and the number of
/// characters produced as the value.
/// produce_chars into a unibyte destination writes an eight-bit character
/// as its byte and any other in its multibyte form; each still counts as
/// one character produced.
fn unibyte_destination_form(converted: &StringLike) -> Result<StringLike, LispError> {
    let mut bytes = Vec::with_capacity(converted.text.len());
    for code in converted.character_codes_iter() {
        let code = code as u32;
        if (0x3F_FF80..=0x3F_FFFF).contains(&code) {
            bytes.push((code - 0x3F_FF00) as u8);
        } else {
            let (encoded, width) = crate::lisp::types::string_data::encode_character(code)?;
            bytes.extend_from_slice(&encoded[..width]);
        }
    }
    Ok(string_like(&bytes_to_shared_unibyte_value(&bytes)).expect("a unibyte string"))
}

fn insert_converted_text(
    interp: &mut Interpreter,
    buffer_id: u64,
    converted: &Value,
    decode: Option<&crate::lisp::primitives::coding::BufferDecode>,
    env: &mut Env,
) -> Result<Value, LispError> {
    let converted = string_like(converted)
        .ok_or_else(|| LispError::WrongTypeArgument("stringp".into(), *converted))?;
    let produced = converted.text.chars().count();
    // produce_charset's runs, at the characters' offsets even in a
    // unibyte destination.
    let props = converted.props.clone();
    let layout = decode.and_then(|decode| decode.layout.as_ref());
    // decode_coding_object's set_buffer_internal of the destination: no
    // window shows it for the conversion.
    let saved_buffer_id = interp.current_buffer_id();
    interp.set_current_buffer_id(buffer_id)?;
    let dst_pos = interp.current_buffer().pt();
    // A decode inserted a call at a time writes each call's characters
    // into a unibyte buffer itself.
    let converted =
        if layout.is_none() && converted.multibyte && !interp.current_buffer().multibyte() {
            match unibyte_destination_form(&converted) {
                Ok(converted) => converted,
                Err(error) => {
                    let _ = interp.set_current_buffer_id(saved_buffer_id);
                    return Err(error);
                }
            }
        } else {
            converted
        };
    let inserted = insert_text_before_point(
        interp,
        &converted.text,
        props.as_ref(),
        &converted.extended_chars,
        produced,
        decode.is_some(),
        layout,
        env,
    );
    // decode_coding_object finishes in the destination buffer.
    let produced = inserted.and_then(|_| match decode {
        Some(decode) => crate::lisp::primitives::coding::finish_buffer_decode(
            interp, decode, dst_pos, produced, env,
        ),
        None => Ok(produced),
    });
    let _ = interp.set_current_buffer_id(saved_buffer_id);
    Ok(Value::Integer(produced? as i64))
}
