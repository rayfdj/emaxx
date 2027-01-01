#![allow(dead_code)]

use crate::intervals::{self, Intervals, PropertyRecorder, PropertySetType, PropertyVariables};
use crate::lisp::types::{BufferRef, Kind, MarkerRef};
use crate::lisp::types::{PropertyKey, PropertyName, Value};
use std::cell::{Cell, RefCell};

mod gap;
pub(crate) use gap::BUF_BYTES_MAX;
pub use gap::{BufferOverflow, GapText};
pub(crate) use gap::{GapLayout, RawParts, backward_bytes, count_chars, forward_bytes};
use std::time::SystemTime;

/// One edit of a buffer: the characters [START, OLD_END) became
/// [START, NEW_END) (1-based positions after the edit for NEW_END, before
/// it for OLD_END), by a text change (`text') or a text-property change
/// (the range's characters unchanged, OLD_END == NEW_END).  SERIAL is the
/// buffer's edit serial after the edit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EditRecord {
    pub serial: u64,
    pub start: usize,
    pub old_end: usize,
    pub new_end: usize,
    pub text: bool,
}

const EDIT_LOG_LIMIT: usize = 64;

/// Modification counter. Bumped on every edit, used to detect
/// whether a buffer has changed since some snapshot (e.g. last save).
pub type ModCount = i64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileModTime {
    pub modified: SystemTime,
}

/// buffer.h's `modtime' and `modtime_size': the visited file's
/// modification time when the buffer last read or wrote it, and the
/// file's size then (-1 when unknown).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VisitedModtime {
    pub stamp: ModtimeStamp,
    pub size: i64,
}

/// A `modtime' timespec: a time, or one of the tv_nsec sentinels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModtimeStamp {
    /// UNKNOWN_MODTIME_NSECS: the visited file's time is unknown.
    Unknown,
    /// NONEXISTENT_MODTIME_NSECS: the visited file did not exist.
    Nonexistent,
    Time(SystemTime),
}

impl VisitedModtime {
    /// What reset_buffer records.
    pub const UNKNOWN: Self = Self {
        stamp: ModtimeStamp::Unknown,
        size: -1,
    };

    pub fn time(&self) -> Option<SystemTime> {
        match self.stamp {
            ModtimeStamp::Time(time) => Some(time),
            _ => None,
        }
    }
}

/// The pt_marker, begv_marker and zv_marker of a buffer whose text is
/// shared (the base of an indirect buffer, or an indirect buffer): the
/// last two of insertion type nil and t, as Fmake_indirect_buffer makes
/// them.
#[derive(Clone, Copy)]
pub(crate) struct PositionMarkers {
    pub(crate) pt: MarkerRef,
    pub(crate) begv: MarkerRef,
    pub(crate) zv: MarkerRef,
}

enum BufferMark {
    Position(Option<usize>),
    Object { marker: MarkerRef, owner: BufferRef },
}

impl BufferMark {
    fn position(&self) -> Option<usize> {
        match self {
            Self::Position(position) => *position,
            Self::Object { marker, .. } => marker.position(),
        }
    }
}

impl Clone for BufferMark {
    fn clone(&self) -> Self {
        // Buffer::clone is a text snapshot; it must not share a mutable mark.
        Self::Position(self.position())
    }
}

/// A single editing buffer.
///
/// Positions are 1-based to match Emacs semantics: position 1 is
/// before the first character, position (len+1) is after the last.
/// Internally we convert to 0-based char indices into the text.
pub struct Buffer {
    /// BVAR (b, name): the Lisp string naming the buffer (the object
    /// `buffer-name' returns and Vbuffer_alist's entry holds), nil once
    /// Fkill_buffer kills it.
    name: Value,

    /// BVAR (b, last_name): the name before the last `rename-buffer',
    /// the name itself at creation and once killed.
    last_name: Value,

    /// buffer.h's `text': the buffer_text this buffer reads, the own_text
    /// of its object or, for an indirect buffer, of its base.
    text: TextSlot,

    /// BVAR (b, pt_marker), begv_marker and zv_marker: where the point
    /// and bounds of a buffer that shares its text are kept while it is
    /// not current, markers of the text that its edits move.
    position_markers: Option<PositionMarkers>,

    /// Whether the buffer is not current, its point and bounds those of
    /// its markers: a change of them made here (a window's point set
    /// in its buffer) goes into the markers, as GNU's switch to the
    /// buffer and back records them.
    positions_away: bool,

    /// BUF_Z - BUF_BEG, BUF_BEGV and BUF_ZV as a killed buffer's freed
    /// text left them: GNU's free_buffer_text frees the text and keeps its
    /// positions.
    killed_size: usize,
    killed_bounds: (usize, usize),

    /// A killed buffer's always-local slots held apart from its fields, as
    /// they were when it was killed: the fixed slots in their order
    /// (`FIXED_SLOT_NAMES'), None for one that was not a binding, then
    /// `mark-active'; None for a live buffer.
    #[allow(clippy::type_complexity)]
    pub(crate) killed_locals: Option<Box<[Option<Value>; crate::lisp::eval::FIXED_SLOTS + 1]>>,

    /// Current cursor position (1-based char offset).
    pt: usize,

    /// PT_BYTE: point's byte position in the stored text (BEG_BYTE 1),
    /// kept with `pt' as GNU keeps it: SET_PT_BOTH, insdel's adjustments,
    /// narrowing and fetch_buffer_markers.  The stored bytes are UTF-8
    /// with the raw-byte markers, not GNU's; `position-bytes' converts.
    pt_byte: usize,

    /// A standalone buffer has no Lisp allocation. Installation replaces its
    /// position with the actual mark object, without retaining a position copy.
    mark: BufferMark,

    /// BVAR (b, mark_active): any Lisp object, non-nil when the region
    /// between point and mark is active.
    mark_active: Value,

    /// BUF_AUTOSAVE_MODIFF: the modification count at the last auto-save
    /// (0 before any).
    autosave_modiff: ModCount,

    /// auto_save_failure_time: when an auto-save last took over a minute
    /// (seconds since the epoch), 0 for none.
    pub(crate) auto_save_failure_time: i64,

    /// Narrowing: accessible region [begv, zv] (1-based, inclusive of begv,
    /// exclusive of zv in the sense that zv is one past the last accessible char).
    begv: usize,
    zv: usize,
    /// BEGV_BYTE and ZV_BYTE, in the stored text as `pt_byte'.
    begv_byte: usize,
    zv_byte: usize,

    /// BVAR (b, filename): nil or the string `buffer-file-name' holds, the
    /// object itself.
    file: Value,

    /// BVAR (b, file_truename): nil or the string
    /// `buffer-file-truename' holds.
    file_truename: Value,

    /// The visited file's time and size as the buffer last read or wrote
    /// it.
    visited_file_modtime: VisitedModtime,

    /// BVAR (b, undo_list), `buffer-undo-list' itself: t while no undo is
    /// kept, otherwise the list undo.c's record_* functions push onto.
    undo_list: Value,

    /// BVAR (b, keymap): the map `use-local-map' installed, a slot with no
    /// Lisp variable.
    keymap: Value,

    /// keyboard.c's `point_before_last_command_or_undo', held by the one
    /// buffer `buffer_before_last_command_or_undo' names (the interpreter
    /// clears it in the buffer that held it before): where point stood
    /// before the last command or `undo-boundary', which record_point
    /// records into the first change after a boundary.
    point_before_last_command_or_undo: Option<usize>,

    /// undo.c's `undo_inhibit_record_point' (`undo-inhibit-record-point'),
    /// a C variable each buffer holds as the interpreter last stored it,
    /// which turns record_point off.
    undo_inhibit_record_point: bool,

    /// buffer.h's last_window_start: the start of the last window to stop
    /// showing the buffer (window.c:unshow_buffer), where set_window_buffer
    /// starts the next; reset_buffer makes it 1.
    last_window_start: usize,

    /// BVAR (b, last_selected_window): the window select_window last
    /// selected showing the buffer, or nil; unshow_buffer keeps that
    /// window's point in the buffer while it still shows it.
    last_selected_window: Value,

    /// Overlays attached to this buffer.
    pub overlays: crate::overlay::OverlayTree,

    /// When true, suppress creation/kill buffer hooks for this buffer.
    pub inhibit_hooks: bool,

    /// buffer.h's Lisp field and independent per-buffer local flag.
    /// A C bset changes the field without creating a Lisp local binding.
    pub(crate) text_conversion_style: Value,
    pub(crate) text_conversion_style_is_local: bool,

    /// Whether positions in this buffer are interpreted as multibyte character positions.
    multibyte: bool,

    /// buffer.h's clip_changed: the accessible region changed (or the
    /// text was swapped, a file inserted) since the windows showing the
    /// buffer were last redisplayed.
    clip_changed: bool,

    /// buffer.h's prevent_redisplay_optimizations_p: the next redisplay
    /// of the buffer's windows must not take a shortcut (a fresh or reset
    /// buffer, a forced mode-line update, an hscroll).
    prevent_redisplay_optimizations_p: bool,

    /// buffer.h's long_line_optimizations_p: redisplay_window found a
    /// line longer than `long-line-threshold' in the buffer, and the
    /// display and the command loop limit what they consider in it.
    /// Only reset_buffer clears it.
    long_line_optimizations_p: bool,
}

// A Buffer clone is a text snapshot, without linked Lisp overlay objects.
// The image copier relocates the original buffer's overlay graph explicitly.
impl Clone for Buffer {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            last_name: self.last_name,
            // A snapshot's own text, apart from any family's, which no
            // window shows.
            text: TextSlot::pending(BufferText {
                window_count: 0,
                ..self.text.get().borrow().clone()
            }),
            position_markers: None,
            positions_away: false,
            killed_size: self.killed_size,
            killed_bounds: self.killed_bounds,
            killed_locals: self.killed_locals.clone(),
            pt: self.pt,
            pt_byte: self.pt_byte,
            mark: self.mark.clone(),
            mark_active: self.mark_active,
            autosave_modiff: self.autosave_modiff,
            auto_save_failure_time: self.auto_save_failure_time,
            begv: self.begv,
            zv: self.zv,
            begv_byte: self.begv_byte,
            zv_byte: self.zv_byte,
            file: self.file,
            file_truename: self.file_truename,
            visited_file_modtime: self.visited_file_modtime,
            undo_list: self.undo_list,
            keymap: self.keymap,
            point_before_last_command_or_undo: self.point_before_last_command_or_undo,
            undo_inhibit_record_point: self.undo_inhibit_record_point,
            last_window_start: self.last_window_start,
            last_selected_window: self.last_selected_window,
            overlays: crate::overlay::OverlayTree::default(),
            inhibit_hooks: self.inhibit_hooks,
            text_conversion_style: self.text_conversion_style,
            text_conversion_style_is_local: self.text_conversion_style_is_local,
            multibyte: self.multibyte,
            clip_changed: self.clip_changed,
            prevent_redisplay_optimizations_p: self.prevent_redisplay_optimizations_p,
            long_line_optimizations_p: self.long_line_optimizations_p,
        }
    }
}

/// The buffer's text with its character and byte counts, GNU's Z and
/// Z_BYTE: the bytes in a gap buffer (`gap::GapText'), as insdel.c keeps
/// them, with the count of the raw-byte markers among them.  All changes
/// go through `insert' and `remove', which keep the counts.
/// Where a buffer's `text' is: an object's own_text (its own object's,
/// or its base's), or, for a buffer state not yet placed in an object
/// (one being made, or a snapshot), a text of its own that the object
/// takes when the state is placed in it (`BufferRef::adopt_text').
struct TextSlot {
    /// buffer.h's `b->text' itself: the buffer_text HOLDER keeps.
    text: std::ptr::NonNull<RefCell<BufferText>>,
    holder: TextHolder,
}

/// What holds the buffer_text a buffer reads.
enum TextHolder {
    /// The own_text of the buffer's object, or of its base's.
    Object(BufferRef),
    /// The text of a state not yet placed in an object.
    Pending(Box<RefCell<BufferText>>),
}

impl TextSlot {
    fn pending(text: BufferText) -> Self {
        let text = Box::new(RefCell::new(text));
        TextSlot {
            text: std::ptr::NonNull::from(&*text),
            holder: TextHolder::Pending(text),
        }
    }

    /// OWNER's own_text.
    fn object(owner: BufferRef) -> Self {
        TextSlot {
            text: std::ptr::NonNull::from(&owner.own_text),
            holder: TextHolder::Object(owner),
        }
    }

    /// buffer.h's `b->text': the own_text of the buffer's object, or of its
    /// base's, or the text a state not yet placed holds.
    #[inline(always)]
    fn get(&self) -> &RefCell<BufferText> {
        // SAFETY: `text' points at what `holder' keeps: a box this slot
        // owns, whose contents do not move, or an object's own_text.  The
        // object outlives the state: it holds the state, or it is the
        // base, which mark_buffer keeps while an indirect buffer that
        // shares its text lives and Fkill_buffer kills after it.
        unsafe { self.text.as_ref() }
    }
}

#[derive(Clone, Default)]
pub(crate) struct BufferText {
    text: GapText,
    /// The raw-byte markers (U+E080..U+E0FF) in the text, whose stored
    /// form is a byte longer than GNU's: a marker's byte position needs
    /// their count before it only when there are any.
    raw_markers: usize,
    /// The text's caches, in their own allocation as GNU's region caches
    /// are xmalloc'd outside the buffer.
    caches: Box<TextCaches>,

    /// Bumped on every modification.
    modiff: ModCount,

    /// Updated when buffer characters change, but not for metadata-only
    /// modifications such as `set-buffer-modified-p'.
    chars_modiff: ModCount,

    /// Counts of this process's edits, monotonic: `modiff' is Lisp-visible
    /// and `internal--set-buffer-modified-tick' can move it backwards, so a
    /// cache keyed on it could take an old entry for a new state.  The text
    /// serial advances with the characters, the edit serial with the
    /// characters and the text properties.  Neither is dumped: a loaded
    /// buffer starts both at zero in a process without cache entries.
    edit_serial: u64,
    text_edit_serial: u64,

    /// The last `EDIT_LOG_LIMIT' edits, oldest first, one record per
    /// serial: a cache holding a view of an earlier state replays the
    /// records since its serial instead of reading the whole buffer
    /// again.  Emptied wherever the text is replaced without a record
    /// (a swap of buffer texts, a change of representation), which a
    /// gap in the serials then reports as unreachable.  Not dumped.
    edits: std::collections::VecDeque<EditRecord>,

    /// Value of modiff at last save.
    save_modiff: ModCount,

    /// BUF_COMPACT: the value of modiff at the buffer's last
    /// compact_buffer, which a collection skips the buffer at.
    compact: ModCount,

    /// buffer.h's text->redisplay: a window showing this text (the
    /// buffer or one of its indirect family) must be redisplayed.
    redisplay: bool,

    /// buffer.h's window_count: the windows showing the buffer or one of
    /// its indirect buffers, which window.c's adjust_window_count keeps on
    /// the base buffer; here on the text the family shares.
    window_count: usize,

    /// buffer.h's overlay_modiff: bumped by every change of an overlay
    /// (modify_overlay).
    overlay_modiff: ModCount,

    /// Bumped by every change of a text property that can change how the
    /// text is laid out (all but layout_neutral_property's): redisplay's
    /// walks are made again after `fontification-functions' only when
    /// the functions changed the text, its overlays or this.
    layout_properties_modiff: ModCount,

    /// buffer.h's beg_unchanged, end_unchanged, unchanged_modified and
    /// overlay_unchanged_modified: the characters at the start and the
    /// end left unchanged since redisplay last took the counts
    /// (BUF_COMPUTE_UNCHANGED), and those counts.
    beg_unchanged: i64,
    end_unchanged: i64,
    unchanged_modified: ModCount,
    overlay_unchanged_modified: ModCount,

    /// buffer_intervals: the intervals of the whole text [BEG, Z), none
    /// until a property is first given, and none again once a deletion
    /// takes the whole text (adjust_intervals_for_deletion).
    intervals: Option<Intervals>,

    /// Sparse 1-based character positions for GNU Emacs characters outside
    /// Unicode's scalar range.  The text holds one placeholder scalar at each
    /// position; this typed sidecar is runtime representation, never a Lisp
    /// text property.
    extended_chars: Vec<(usize, u32)>,
}

/// What the text's readers keep of it to find positions and lines
/// again, each kept or moved by an edit as it says.
#[derive(Clone, Default)]
struct TextCaches {
    /// The count of the raw-byte markers before a byte offset, as the
    /// last count found it: the next count scans from there, from the
    /// start or from the end, whichever is nearest, as
    /// buf_charpos_to_bytepos starts from the nearest known position.
    /// Edits after it leave it; one before it moves it.
    raw_anchor: Cell<(usize, usize)>,
    /// Recent char/byte conversions of a text whose characters are not
    /// all one byte.
    positions: Cell<PositionCache>,
    /// The conversions found far from every known position, in order:
    /// buf_charpos_to_bytepos keeps one as a marker until the next GC
    /// when it scanned more than 5000 characters for it, so a pass over
    /// positions all through the text (sort-lines comparing its lines)
    /// scans from the nearest of them.  Moved by an edit before them,
    /// dropped by one over them.
    checkpoints: RefCell<Vec<(usize, usize)>>,
    /// Derived character view of the text around the last character read.
    /// Syntax and motion code commonly scan adjacent characters through
    /// `char_at`; retaining a decoded window avoids a conversion per
    /// character while keeping the text the sole authority.
    char_cache: RefCell<RopeCharCache>,
    /// The newlines of the text, emptied by each change of its characters.
    newlines: gap::NewlineIndex,
}

/// buf_charpos_to_bytepos's distance past which a conversion is kept.
const CHECKPOINT_DISTANCE: usize = 5000;

/// The most checkpoints a text keeps: beyond, they start again (GNU's go
/// at the next GC).
const CHECKPOINT_LIMIT: usize = 4096;

/// editfns.c:transpose_markers' move of POSITION: in the first region by
/// the second's length and the distance between them, between them by the
/// difference of the lengths, in the second back by the first's length
/// and that distance.
fn transposed_position(
    position: usize,
    start1: usize,
    end1: usize,
    start2: usize,
    end2: usize,
) -> usize {
    if position < start1 || position >= end2 {
        position
    } else if position < end1 {
        position + (end2 - start2) + (start2 - end1)
    } else if position < start2 {
        position + (end2 - start2) - (end1 - start1)
    } else {
        position - (end1 - start1) - (start2 - end1)
    }
}

/// marker.c buf_charpos_to_bytepos's cache, for a text whose characters
/// are not all one byte: the char and byte offsets of recent conversions,
/// shifted by an edit before them and dropped by one over them.
#[derive(Clone, Copy, Default)]
struct PositionCache {
    entries: [(usize, usize); 4],
    len: usize,
    next: usize,
}

impl PositionCache {
    fn entries(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        self.entries[..self.len].iter().copied()
    }

    fn by_char(&self, index: usize) -> Option<usize> {
        self.entries[..self.len]
            .iter()
            .find(|entry| entry.0 == index)
            .map(|entry| entry.1)
    }

    fn by_byte(&self, byte: usize) -> Option<usize> {
        self.entries[..self.len]
            .iter()
            .find(|entry| entry.1 == byte)
            .map(|entry| entry.0)
    }

    fn record(&mut self, index: usize, byte: usize) {
        self.entries[self.next] = (index, byte);
        self.next = (self.next + 1) % self.entries.len();
        self.len = (self.len + 1).min(self.entries.len());
    }

    /// CHARS characters, BYTES bytes, inserted at char INDEX.
    fn inserted(&mut self, index: usize, chars: usize, bytes: usize) {
        for entry in &mut self.entries[..self.len] {
            if entry.0 > index {
                *entry = (entry.0 + chars, entry.1 + bytes);
            }
        }
    }

    /// The characters of RANGE, BYTES bytes, removed.
    fn removed(&mut self, range: std::ops::Range<usize>, bytes: usize) {
        let mut kept = 0;
        for at in 0..self.len {
            let (index, byte) = self.entries[at];
            let entry = if index <= range.start {
                (index, byte)
            } else if index >= range.end {
                (index - range.len(), byte - bytes)
            } else {
                continue;
            };
            self.entries[kept] = entry;
            kept += 1;
        }
        self.len = kept;
        self.next = kept % self.entries.len();
    }
}

/// A buffer's text as a scan reads it apart from the buffer (see
/// `Buffer::scan_text'): the gap buffer's bytes, shared until the next
/// change.
pub type ScanText = GapText;

/// `Buffer::match_view': what a regexp match reads of the buffer besides
/// its text, the region's ends and point (1-based) with their offsets in
/// the stored bytes (0-based), and what the matcher needs to know of the
/// text.
pub(crate) struct MatchView {
    /// The accessible text's bytes in place, before the gap and after it,
    /// as raw parts (`GapText::raw_parts'): reading them is the reader's
    /// unsafe act.
    pub(crate) parts: RawParts,
    /// Where the text's bytes are and how they lie, as the parts were
    /// made.
    pub(crate) layout: GapLayout,
    pub(crate) begv: usize,
    pub(crate) begv_byte: usize,
    pub(crate) zv: usize,
    pub(crate) zv_byte: usize,
    pub(crate) point: usize,
    pub(crate) point_byte: usize,
    pub(crate) multibyte: bool,
    /// Characters beyond Unicode lie in the region.
    pub(crate) side: bool,
    pub(crate) ascii: bool,
}

/// What an insertion puts in the text: characters, or a unibyte
/// insertion's bytes, HIGH of them above 0x7F, written into the gap as
/// their characters.
#[derive(Clone, Copy)]
enum Inserted<'a> {
    Text(&'a str),
    RawBytes(&'a [u8], usize),
}

impl Inserted<'_> {
    fn is_empty(&self) -> bool {
        match self {
            Inserted::Text(s) => s.is_empty(),
            Inserted::RawBytes(bytes, _) => bytes.is_empty(),
        }
    }
}

/// The raw-byte markers U+E080..U+E0FF (EE 82 80 .. EE 83 BF) in BYTES,
/// which hold whole characters.  From the first EE on, every pair of
/// bytes is tested, 32 pairs a block in byte-wide counts the compiler
/// vectorizes, where a stop at each EE made a text of many raw bytes (a
/// unibyte buffer's non-ASCII file) cost a stop a byte.
fn count_raw_markers(bytes: &[u8]) -> usize {
    let Some(first) = memchr::memchr(0xEE, bytes) else {
        return 0;
    };
    let bytes = &bytes[first..];
    let marker = |lead: u8, next: u8| (lead == 0xEE) & (next & 0xFE == 0x82);
    let pairs = bytes.len() - 1;
    let mut count = 0;
    let mut at = 0;
    while at + 32 <= pairs {
        let leads: &[u8; 32] = bytes[at..at + 32].try_into().expect("32 bytes");
        let nexts: &[u8; 32] = bytes[at + 1..at + 33].try_into().expect("32 bytes");
        let mut block = 0u8;
        for (&lead, &next) in leads.iter().zip(nexts) {
            block = block.wrapping_add(u8::from(marker(lead, next)));
        }
        count += usize::from(block);
        at += 32;
    }
    count
        + (at..pairs)
            .filter(|&k| marker(bytes[k], bytes[k + 1]))
            .count()
}

impl BufferText {
    fn from_str(text: &str) -> Result<Self, BufferOverflow> {
        Ok(Self {
            text: GapText::from_str(text)?,
            raw_markers: count_raw_markers(text.as_bytes()),
            caches: Box::default(),
            modiff: 1,
            chars_modiff: 1,
            edit_serial: 0,
            text_edit_serial: 0,
            edits: std::collections::VecDeque::new(),
            save_modiff: 1,
            compact: 1,
            redisplay: false,
            window_count: 0,
            overlay_modiff: 1,
            layout_properties_modiff: 1,
            beg_unchanged: 0,
            end_unchanged: 0,
            unchanged_modified: 1,
            overlay_unchanged_modified: 1,
            intervals: None,
            extended_chars: Vec::new(),
        })
    }

    /// The characters replaced by TEXT's, as a change of representation
    /// replaces them: the counts, intervals and side table kept.
    fn replace_chars(&mut self, text: &str) -> Result<(), BufferOverflow> {
        let fresh = Self::from_str(text)?;
        self.text = fresh.text;
        self.raw_markers = fresh.raw_markers;
        self.caches = fresh.caches;
        Ok(())
    }

    /// The raw-byte markers in the first BYTES bytes of the text, counted
    /// from the nearest of the anchor, the start and the end.
    fn raw_markers_before(&self, bytes: usize) -> usize {
        if self.raw_markers == 0 {
            return 0;
        }
        let (at, count) = self.caches.raw_anchor.get();
        let to_end = self.text.len() - bytes;
        let count = if bytes.abs_diff(at) <= bytes.min(to_end) {
            if bytes >= at {
                count + self.raw_markers_between(at, bytes)
            } else {
                count - self.raw_markers_between(bytes, at)
            }
        } else if bytes <= to_end {
            self.raw_markers_between(0, bytes)
        } else {
            self.raw_markers - self.raw_markers_between(bytes, self.text.len())
        };
        self.caches.raw_anchor.set((bytes, count));
        count
    }

    /// The raw-byte markers in bytes [FROM, TO) of the text.
    fn raw_markers_between(&self, from: usize, to: usize) -> usize {
        let (first, second) = self.text.range_halves(from..to);
        count_raw_markers(first.as_bytes()) + count_raw_markers(second.as_bytes())
    }

    #[inline]
    fn len_chars(&self) -> usize {
        self.text.chars()
    }

    #[inline]
    fn len_bytes(&self) -> usize {
        self.text.len()
    }

    /// The half of the text holding char index INDEX, with the byte and
    /// char indices of its start: the text before the gap or after it.
    #[inline]
    fn chunk_at_char(&self, index: usize) -> (&str, usize, usize) {
        self.text.chunk_at_char(index)
    }

    /// The half holding byte index INDEX, as `chunk_at_char'.
    #[inline]
    fn chunk_at_byte(&self, index: usize) -> (&str, usize, usize) {
        self.text.chunk_at_byte(index)
    }

    /// The text from byte BYTE to the end of the half holding it.
    #[inline]
    fn rest_at_byte(&self, byte: usize) -> &str {
        let (chunk, chunk_byte, _) = self.text.chunk_at_byte(byte);
        &chunk[byte - chunk_byte..]
    }

    /// The text before byte BYTE back to the start of the half holding
    /// the byte before it.
    #[inline]
    fn before_byte(&self, byte: usize) -> &str {
        let (chunk, chunk_byte, _) = self.text.chunk_at_byte(byte.saturating_sub(1));
        &chunk[..byte - chunk_byte]
    }

    #[inline]
    fn char(&self, index: usize) -> char {
        self.rest_at_byte(self.char_to_byte(index))
            .chars()
            .next()
            .expect("char index within the text")
    }

    /// buf_charpos_to_bytepos: the byte index of char INDEX, counted from
    /// the nearest position known (the text's ends, the gap, a recent
    /// conversion).
    #[inline]
    fn char_to_byte(&self, index: usize) -> usize {
        if self.text.is_ascii() {
            return index;
        }
        self.char_to_byte_counted(index)
    }

    /// Remember that char INDEX starts at byte BYTE, found by a scan that
    /// counted both, as find_newline returns both positions.
    fn note_position(&self, index: usize, byte: usize) {
        if self.text.is_ascii() {
            return;
        }
        let mut positions = self.caches.positions.get();
        if positions.by_char(index).is_none() {
            positions.record(index, byte);
            self.caches.positions.set(positions);
        }
    }

    fn char_to_byte_counted(&self, index: usize) -> usize {
        // CONSIDER of BEG and Z, which buf_charpos_to_bytepos returns
        // before it looks further.
        if index == 0 {
            return 0;
        }
        if index == self.text.chars() {
            return self.text.len();
        }
        let mut positions = self.caches.positions.get();
        if let Some(byte) = positions.by_char(index) {
            return byte;
        }
        let checkpoints = self.caches.checkpoints.borrow();
        let at = checkpoints.partition_point(|&(char, _)| char < index);
        let near = &checkpoints[at.saturating_sub(1)..(at + 1).min(checkpoints.len())];
        let (byte, counted) = self
            .text
            .char_to_byte_counting(index, positions.entries().chain(near.iter().copied()));
        drop(checkpoints);
        if counted > CHECKPOINT_DISTANCE {
            self.keep_checkpoint(at, index, byte);
        }
        positions.record(index, byte);
        self.caches.positions.set(positions);
        byte
    }

    /// Char INDEX at byte BYTE kept as the AT'th checkpoint.
    fn keep_checkpoint(&self, at: usize, index: usize, byte: usize) {
        let mut checkpoints = self.caches.checkpoints.borrow_mut();
        if checkpoints.len() >= CHECKPOINT_LIMIT {
            checkpoints.clear();
            checkpoints.push((index, byte));
        } else {
            checkpoints.insert(at, (index, byte));
        }
    }

    /// buf_bytepos_to_charpos: the char index of the character byte index
    /// BYTE lies in.
    #[inline]
    fn byte_to_char(&self, byte: usize) -> usize {
        if self.text.is_ascii() {
            return byte;
        }
        self.byte_to_char_counted(byte)
    }

    fn byte_to_char_counted(&self, byte: usize) -> usize {
        if byte == 0 {
            return 0;
        }
        if byte == self.text.len() {
            return self.text.chars();
        }
        let mut positions = self.caches.positions.get();
        if let Some(index) = positions.by_byte(byte) {
            return index;
        }
        // A byte inside a character belongs to the character it continues.
        let mut start = byte;
        while start > 0 && start < self.text.len() && self.text.byte(start) & 0xC0 == 0x80 {
            start -= 1;
        }
        let checkpoints = self.caches.checkpoints.borrow();
        let at = checkpoints.partition_point(|&(_, at)| at < start);
        let near = &checkpoints[at.saturating_sub(1)..(at + 1).min(checkpoints.len())];
        let (index, counted) = self
            .text
            .byte_to_char_counting(start, positions.entries().chain(near.iter().copied()));
        drop(checkpoints);
        // A byte that starts its character is that character's position,
        // remembered as buf_bytepos_to_charpos remembers the last it
        // converted (a match's registers then count from each other).
        if start == byte {
            if counted > CHECKPOINT_DISTANCE {
                self.keep_checkpoint(at, index, byte);
            }
            positions.record(index, byte);
            self.caches.positions.set(positions);
        }
        index
    }

    /// The text of RANGE (char indices) as a String.
    fn string(&self, range: std::ops::Range<usize>) -> String {
        let start = self.char_to_byte(range.start);
        let end = self.char_to_byte(range.end);
        self.text.string(start..end)
    }

    /// The text of RANGE (char indices) before the gap and after it.
    fn range_halves(&self, range: std::ops::Range<usize>) -> (&str, &str) {
        let start = self.char_to_byte(range.start);
        let end = self.char_to_byte(range.end);
        self.text.range_halves(start..end)
    }

    /// The newlines in byte RANGE.
    fn newlines_in(&self, range: std::ops::Range<usize>) -> usize {
        if let Some(offsets) = self.caches.newlines.offsets(&self.text) {
            let before = |byte: usize| offsets.partition_point(|&at| (at as usize) < byte);
            return before(range.end) - before(range.start);
        }
        self.caches.newlines.note_scan(range.len());
        let (first, second) = self.text.range_halves(range);
        memchr::memchr_iter(b'\n', first.as_bytes()).count()
            + memchr::memchr_iter(b'\n', second.as_bytes()).count()
    }

    /// The text's lines: its newlines and one.
    fn len_lines(&self) -> usize {
        self.newlines_in(0..self.text.len()) + 1
    }

    /// The char index of the start of 0-based line INDEX: just after the
    /// INDEXth newline, the end when there are fewer.
    fn line_to_char(&self, index: usize) -> usize {
        if index == 0 {
            return 0;
        }
        if let Some(offsets) = self.caches.newlines.offsets(&self.text) {
            return offsets
                .get(index - 1)
                .map_or(self.text.chars(), |&at| self.byte_to_char(at as usize + 1));
        }
        let (before, after) = self.text.halves();
        let mut left = index;
        for (half, start) in [(before, 0), (after, before.len())] {
            for at in memchr::memchr_iter(b'\n', half.as_bytes()) {
                left -= 1;
                if left == 0 {
                    self.caches.newlines.note_scan(start + at + 1);
                    return self.byte_to_char(start + at + 1);
                }
            }
        }
        self.caches.newlines.note_scan(self.text.len());
        self.text.chars()
    }

    /// The 0-based line char index INDEX is on: the newlines before it.
    fn char_to_line(&self, index: usize) -> usize {
        self.newlines_in(0..self.char_to_byte(index))
    }

    /// The text of 0-based line INDEX, its newline included.
    fn line(&self, index: usize) -> String {
        let start = self.line_to_char(index);
        let end = self.line_to_char(index + 1);
        self.string(start..end)
    }

    /// The text for a scan that must not hold the buffer: its bytes,
    /// shared until the next change.
    fn scan_text(&self) -> ScanText {
        self.text.clone()
    }

    fn whole_string(&self) -> String {
        self.text.string(0..self.text.len())
    }

    /// BUF_COMPUTE_UNCHANGED (buf, START, END).
    fn compute_unchanged(&mut self, start: i64, end: i64) {
        let z = self.len_chars() as i64 + 1;
        if self.unchanged_modified == self.modiff
            && self.overlay_unchanged_modified == self.overlay_modiff
        {
            self.beg_unchanged = start - 1;
            self.end_unchanged = z - end;
        } else {
            if z - end < self.end_unchanged {
                self.end_unchanged = z - end;
            }
            if start - 1 < self.beg_unchanged {
                self.beg_unchanged = start - 1;
            }
        }
    }

    /// gap_left and gap_right's BUF_COMPUTE_UNCHANGED (current_buffer,
    /// charpos, GPT) as the gap moves to CHAR_INDEX (0-based).
    fn moving_gap_to(&mut self, char_index: usize) {
        let gpt = self.text.gap_char();
        if char_index != gpt {
            self.compute_unchanged(char_index as i64 + 1, gpt as i64 + 1);
        }
    }

    fn insert(&mut self, char_index: usize, text: &str) -> Result<(), BufferOverflow> {
        if !text.is_empty() {
            self.moving_gap_to(char_index);
        }
        let added = ropey::str_utils::byte_to_char_idx(text, text.len());
        let raw_markers = count_raw_markers(text.as_bytes());
        let byte = self.char_to_byte(char_index);
        self.text.insert(byte, char_index, text, added)?;
        self.inserted(char_index, byte, added, text.len(), raw_markers);
        Ok(())
    }

    /// insert_from_gap_1 of BYTES into a unibyte text, HIGH of them above
    /// 0x7F: their raw-byte characters written into the gap.
    fn insert_raw_bytes(
        &mut self,
        char_index: usize,
        bytes: &[u8],
        high: usize,
    ) -> Result<(), BufferOverflow> {
        let len = bytes.len() + 2 * high;
        if len != 0 {
            self.moving_gap_to(char_index);
        }
        let byte = self.char_to_byte(char_index);
        self.text
            .insert_with(byte, char_index, len, bytes.len(), |gap| {
                crate::lisp::primitives::write_raw_byte_text(gap, bytes)
            })?;
        self.inserted(char_index, byte, bytes.len(), len, high);
        Ok(())
    }

    /// The counts after ADDED characters of LEN bytes, RAW_MARKERS of
    /// them raw-byte characters, went in at CHAR_INDEX, byte BYTE.
    fn inserted(
        &mut self,
        char_index: usize,
        byte: usize,
        added: usize,
        len: usize,
        raw_markers: usize,
    ) {
        if len != 0 {
            self.caches.newlines = gap::NewlineIndex::default();
        }
        self.caches
            .positions
            .get_mut()
            .inserted(char_index, added, len);
        let checkpoints = self.caches.checkpoints.get_mut();
        let after = checkpoints.partition_point(|&(char, _)| char <= char_index);
        for entry in &mut checkpoints[after..] {
            *entry = (entry.0 + added, entry.1 + len);
        }
        self.raw_markers += raw_markers;
        let (at, count) = self.caches.raw_anchor.get();
        if at > byte {
            self.caches.raw_anchor.set((at + len, count + raw_markers));
        }
        self.check_counts();
    }

    fn remove(&mut self, range: std::ops::Range<usize>) {
        let start = self.char_to_byte(range.start);
        let end = self.char_to_byte(range.end);
        let removed = if range.len() == self.text.chars() {
            self.raw_markers
        } else if self.raw_markers == 0 {
            0
        } else {
            self.raw_markers_between(start, end)
        };
        self.delete(range, start, end - start, removed);
    }

    /// `remove' for a caller that already holds the removed text.
    fn remove_text(&mut self, range: std::ops::Range<usize>, removed: &str) {
        let markers = if range.len() == self.text.chars() {
            self.raw_markers
        } else {
            count_raw_markers(removed.as_bytes())
        };
        let start = self.char_to_byte(range.start);
        self.delete(range, start, removed.len(), markers);
    }

    /// The characters of RANGE, BYTES bytes from byte START, deleted,
    /// MARKERS raw-byte markers among them.
    fn delete(
        &mut self,
        range: std::ops::Range<usize>,
        start: usize,
        bytes: usize,
        markers: usize,
    ) {
        // del_range_2: gap_right to FROM past the gap, gap_left to TO
        // before it.
        if bytes != 0 {
            let gpt = self.text.gap_char();
            if gpt < range.start {
                self.moving_gap_to(range.start);
            } else if gpt > range.end {
                self.moving_gap_to(range.end);
            }
        }
        self.text.delete(start..start + bytes, range.clone());
        if bytes != 0 {
            self.caches.newlines = gap::NewlineIndex::default();
        }
        self.caches
            .positions
            .get_mut()
            .removed(range.clone(), bytes);
        let checkpoints = self.caches.checkpoints.get_mut();
        let first = checkpoints.partition_point(|&(char, _)| char <= range.start);
        // One at the deletion's end would land on one at its start.
        let last = checkpoints.partition_point(|&(char, _)| char <= range.end);
        checkpoints.drain(first..last);
        for entry in &mut checkpoints[first..] {
            *entry = (entry.0 - range.len(), entry.1 - bytes);
        }
        self.raw_markers -= markers;
        let (at, count) = self.caches.raw_anchor.get();
        if at >= start + bytes {
            self.caches.raw_anchor.set((at - bytes, count - markers));
        } else if at > start {
            self.caches.raw_anchor.set((0, 0));
        }
        self.check_counts();
    }

    fn check_counts(&self) {
        // A recount walks all the text, which at every edit would make a
        // million insertions quadratic (undo-tests' flush-lines buffer):
        // a short text's counts are checked.
        if cfg!(debug_assertions) && self.text.len() <= 4096 {
            let (before, after) = self.text.halves();
            let before_chars = gap::count_chars(before.as_bytes());
            assert_eq!(self.text.gap_char(), before_chars);
            assert_eq!(
                self.text.chars(),
                before_chars + gap::count_chars(after.as_bytes())
            );
            assert_eq!(
                self.raw_markers,
                count_raw_markers(before.as_bytes()) + count_raw_markers(after.as_bytes())
            );
            let (at, count) = self.caches.raw_anchor.get();
            assert_eq!(count, self.raw_markers_between(0, at));
        }
    }
}

/// The characters `char_at' decodes before the one asked for, and in all.
const CHAR_CACHE_BEHIND: usize = 64;
const CHAR_CACHE_WINDOW: usize = 256;

#[derive(Clone, Default)]
struct RopeCharCache {
    start: usize,
    chars: Vec<char>,
    valid: bool,
    /// The last character read outside the window: a read next to it
    /// continues a scan, which fills the window, where a read elsewhere
    /// decodes its character alone.
    last_single: Option<usize>,
}

impl RopeCharCache {
    fn character(&self, index: usize) -> Option<char> {
        if !self.valid {
            return None;
        }
        self.chars.get(index.checked_sub(self.start)?).copied()
    }
}

/// GNU's `(t . TIME)' first-change undo entry: TIME is the visited
/// file's modtime, which `primitive-undo' compares against
/// `visited-file-modtime' to restore the unmodified state.
fn undo_first_change_marker(modtime: ModtimeStamp) -> Value {
    // buffer_visited_file_modtime: the integer flag 0 for an unknown time
    // and -1 for a file that did not exist, so (t . 0) and (t . -1).
    let time = match modtime {
        ModtimeStamp::Unknown => return Value::cons(Value::T, Value::Integer(0)),
        ModtimeStamp::Nonexistent => return Value::cons(Value::T, Value::Integer(-1)),
        ModtimeStamp::Time(time) => time,
    };
    let (seconds, nanoseconds) = crate::lisp::primitives::system_time_seconds_nanos(time);
    Value::list([
        Value::T,
        Value::Integer(seconds >> 16),
        Value::Integer(seconds & 0xffff),
        Value::Integer(nanoseconds.div_euclid(1_000)),
        Value::Integer(nanoseconds.rem_euclid(1_000) * 1_000),
    ])
}

/// A buffer's fields as pdumper.c's `dump_buffer' copies them from the
/// `struct buffer': the text and the positions, counters, file
/// metadata, undo list and property spans that are the buffer's own
/// state.  The overlays are not here (GNU refuses to dump a buffer that
/// has any; the writer checks `overlays' itself), and neither are the
/// derived caches, which a restored buffer rebuilds.
pub(crate) struct BufferImage {
    pub(crate) name: Value,
    pub(crate) text: String,
    pub(crate) pt: usize,
    pub(crate) mark: Option<usize>,
    pub(crate) mark_active: Value,
    pub(crate) modiff: ModCount,
    pub(crate) chars_modiff: ModCount,
    pub(crate) save_modiff: ModCount,
    pub(crate) autosave_modiff: ModCount,
    pub(crate) begv: usize,
    pub(crate) zv: usize,
    pub(crate) file: Value,
    pub(crate) file_truename: Value,
    pub(crate) visited_file_modtime: VisitedModtime,
    pub(crate) undo_list: Value,
    pub(crate) keymap: Value,
    pub(crate) intervals: Option<Intervals>,
    pub(crate) extended_chars: Vec<(usize, u32)>,
    pub(crate) inhibit_hooks: bool,
    pub(crate) text_conversion_style: Value,
    pub(crate) text_conversion_style_is_local: bool,
    pub(crate) multibyte: bool,
}

/// One interval of an object's text: [START, END) and its plist.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PropertyInterval {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) plist: Value,
    /// The interval's index in its object's intervals, where the next and
    /// previous ones are.
    index: usize,
}

impl PropertyInterval {
    pub(crate) fn index(&self) -> usize {
        self.index
    }
}

/// An object's intervals as textprop.c walks them: find_interval, then
/// next_interval and previous_interval from where it is.
#[derive(Clone, Copy)]
pub(crate) struct PropertyIntervals<'a> {
    intervals: &'a Intervals,
}

impl<'a> PropertyIntervals<'a> {
    pub(crate) fn new(intervals: &'a Intervals) -> Self {
        Self { intervals }
    }

    pub(crate) fn intervals(&self) -> &'a Intervals {
        self.intervals
    }

    /// The interval at INDEX.
    #[inline]
    pub(crate) fn at(&self, index: usize) -> PropertyInterval {
        let (start, end, plist) = self.intervals.bounds(index);
        PropertyInterval {
            start,
            end,
            plist,
            index,
        }
    }

    /// intervals.c:find_interval: the interval holding POS, the last one
    /// for POS at the end of the text.
    pub(crate) fn find(&self, pos: usize) -> PropertyInterval {
        let pos = pos.clamp(self.intervals.origin(), self.intervals.end());
        self.at(self.intervals.find(pos))
    }

    /// `find' of a position near the interval at INDEX.
    pub(crate) fn find_near(&self, pos: usize, index: usize) -> PropertyInterval {
        let intervals = self.intervals;
        let pos = pos.clamp(intervals.origin(), intervals.end());
        let mut index = index.min(intervals.count() - 1);
        for _ in 0..4 {
            if pos < intervals.start(index) {
                index -= 1;
            } else if pos >= intervals.last_pos(index) && index + 1 < intervals.count() {
                index += 1;
            } else {
                return self.at(index);
            }
        }
        self.find(pos)
    }

    /// next_interval.
    #[inline]
    pub(crate) fn next(&self, interval: &PropertyInterval) -> Option<PropertyInterval> {
        self.intervals
            .next(interval.index)
            .map(|index| self.at(index))
    }

    /// previous_interval.
    #[inline]
    pub(crate) fn previous(&self, interval: &PropertyInterval) -> Option<PropertyInterval> {
        self.intervals
            .previous(interval.index)
            .map(|index| self.at(index))
    }
}

/// What an insertion gives the buffer's intervals for its text
/// (graft_intervals_into_buffer's SOURCE and INHERIT).
#[derive(Clone, Copy)]
pub(crate) enum InsertedProperties<'a> {
    /// No intervals: without INHERIT the text gets no properties, with it
    /// what offset_intervals gave it.
    None { inherit: bool },
    /// A string's intervals, from 0 over the inserted text: copied over
    /// it, or with INHERIT merged into what offset_intervals gave it.
    Intervals {
        source: &'a Intervals,
        inherit: bool,
    },
    /// insdel.c:insert_from_buffer_1 of text of the buffer's own text:
    /// the intervals of the inserted length from FROM, copied once
    /// offset_intervals has made room for the insertion, FROM moving with
    /// it when CURRENT (the text the current buffer's, not another
    /// buffer's of its indirect family) and the insertion is at or before
    /// FROM.
    OwnText { from: usize, current: bool },
}

impl InsertedProperties<'_> {
    pub(crate) const PLAIN: Self = Self::None { inherit: false };
}

/// undo.c:record_property_change into a buffer's undo list.
struct UndoRecorder<'a> {
    undo_list: &'a mut Value,
}

impl PropertyRecorder for UndoRecorder<'_> {
    fn record(&mut self, start: usize, length: usize, prop: Value, value: Value) {
        let entry = Value::cons(
            Value::Nil,
            Value::cons(
                prop,
                Value::cons(
                    value,
                    Value::cons(
                        Value::Integer(start as i64),
                        Value::Integer((start + length) as i64),
                    ),
                ),
            ),
        );
        *self.undo_list = Value::cons(entry, *self.undo_list);
    }
}

/// Errors that buffer operations can produce.
#[derive(Debug, PartialEq)]
pub enum BufferError {
    BeginningOfBuffer,
    EndOfBuffer,
    ReadOnly, // placeholder for later
    InvalidPosition(usize),
    /// insdel.c's buffer_overflow: a growth of a text past BUF_BYTES_MAX.
    Overflow,
    /// enlarge_buffer_text's failed xrealloc of a text of this many
    /// bytes, which a caller holding the interpreter hands to alloc.c's
    /// memory_full (`try_reserve_insertion''s callers in hash_insert.rs).
    MemoryFull(usize),
}

impl std::fmt::Display for BufferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BufferError::BeginningOfBuffer => write!(f, "Beginning of buffer"),
            BufferError::EndOfBuffer => write!(f, "End of buffer"),
            BufferError::ReadOnly => write!(f, "Buffer is read-only"),
            BufferError::InvalidPosition(p) => write!(f, "Invalid position: {}", p),
            BufferError::Overflow => write!(f, "Maximum buffer size exceeded"),
            BufferError::MemoryFull(_) => write!(
                f,
                "Memory exhausted--use M-x save-some-buffers then exit and restart Emacs"
            ),
        }
    }
}

impl std::error::Error for BufferError {}

/// A text property no part of a window's layout reads: the faces and
/// the records fontification keeps (`fontified', `face',
/// `font-lock-face', `font-lock-multiline', `jit-lock-defer-multiline'),
/// syntax, keymaps, mouse and pointer feedback, stickiness, motion and
/// modification hooks.  Any other property (`invisible', `display',
/// `composition', the prefixes, `category' and those not known) may
/// change how text is laid out.
pub(crate) fn layout_neutral_property(name: Value) -> bool {
    use crate::lisp::types::symbols::{SlotKey, SymbolKey};
    use crate::lisp::{cached_symbol, symbol_key};
    // GNU has DEFSYMs for eighteen of the names and none for the three
    // multiline ones, which stand after the first three.
    const NEUTRAL_FIRST: [SymbolKey; 3] = [
        symbol_key!("fontified"),
        symbol_key!("face"),
        symbol_key!("font-lock-face"),
    ];
    const NEUTRAL_LISP: [SlotKey; 3] = [
        cached_symbol!("font-lock-multiline"),
        cached_symbol!("jit-lock-defer-multiline"),
        cached_symbol!("syntax-multiline"),
    ];
    const NEUTRAL_REST: [SymbolKey; 15] = [
        symbol_key!("syntax-table"),
        symbol_key!("mouse-face"),
        symbol_key!("help-echo"),
        symbol_key!("pointer"),
        symbol_key!("keymap"),
        symbol_key!("local-map"),
        symbol_key!("rear-nonsticky"),
        symbol_key!("front-sticky"),
        symbol_key!("read-only"),
        symbol_key!("field"),
        symbol_key!("point-entered"),
        symbol_key!("point-left"),
        symbol_key!("modification-hooks"),
        symbol_key!("insert-in-front-hooks"),
        symbol_key!("insert-behind-hooks"),
    ];
    // EQ to each: the bare symbol, a symbol with position's while
    // `symbols-with-pos-enabled' is set, compared with the keys' slots.
    let Some(symbol) = crate::lisp::types::eq_dispatch(name).symbol_cell() else {
        return false;
    };
    crate::lisp::types::symbols::is_among(&NEUTRAL_FIRST, &NEUTRAL_LISP, &NEUTRAL_REST, &symbol)
        || cursor_sensor_functions(symbol)
}

/// The symbol the initial obarray holds as `cursor-sensor-functions', a
/// name GNU's startup leaves to the library that defines it (so no key
/// names it): one so named and interned there.
fn cursor_sensor_functions(symbol: crate::lisp::types::SymbolName) -> bool {
    symbol.name_bytes_eq(b"cursor-sensor-functions")
        && symbol.cell().interned() == crate::lisp::alloc::SymbolInterned::InInitialObarray
}

impl Buffer {
    /// Create an empty buffer with the given name.
    pub fn new(name: &str) -> Self {
        Self::named(Value::string(name))
    }

    /// An empty buffer whose BVAR (b, name) is NAME, a Lisp string.
    pub(crate) fn named(name: Value) -> Self {
        // Fget_buffer_create's alloc_buffer_text: no growth to test.
        let text = BufferText::from_str("").expect("an empty text is within BUF_BYTES_MAX");
        Buffer {
            name,
            last_name: Value::Nil,
            text: TextSlot::pending(text),
            position_markers: None,
            positions_away: false,
            killed_size: 0,
            killed_bounds: (1, 1),
            killed_locals: None,
            pt: 1,
            pt_byte: 1,
            mark: BufferMark::Position(None),
            mark_active: Value::Nil,
            autosave_modiff: 0,
            auto_save_failure_time: 0,
            begv: 1,
            zv: 1, // empty buffer: zv = 1
            begv_byte: 1,
            zv_byte: 1,
            file: Value::Nil,
            file_truename: Value::Nil,
            visited_file_modtime: VisitedModtime::UNKNOWN,
            undo_list: Value::Nil,
            keymap: Value::Nil,
            point_before_last_command_or_undo: None,
            undo_inhibit_record_point: false,
            last_window_start: 1,
            last_selected_window: Value::Nil,
            overlays: crate::overlay::OverlayTree::default(),
            inhibit_hooks: false,
            text_conversion_style: Value::Nil,
            text_conversion_style_is_local: false,
            multibyte: true,
            clip_changed: false,
            // Fget_buffer_create and reset_buffer: a new buffer's first
            // redisplay takes no shortcut.
            prevent_redisplay_optimizations_p: true,
            long_line_optimizations_p: false,
        }
    }

    /// BVAR (b, name): the Lisp string, or nil for a killed buffer.
    pub fn name(&self) -> Value {
        self.name
    }

    /// bset_name.
    pub(crate) fn set_name(&mut self, name: Value) {
        self.name = name;
    }

    /// BVAR (b, last_name).
    pub(crate) fn last_name(&self) -> Value {
        self.last_name
    }

    /// bset_last_name.
    pub(crate) fn set_last_name(&mut self, name: Value) {
        self.last_name = name;
    }

    /// The name's text, for host code that shows or matches it (empty for
    /// a killed buffer's nil name).
    pub fn name_text(&self) -> String {
        crate::lisp::primitives::with_string_text(&self.name, str::to_owned).unwrap_or_default()
    }

    /// The text host formatting shows for the buffer: its name's, or a
    /// killed buffer's last name's.
    pub(crate) fn display_name_text(&self) -> String {
        let name = if self.name.is_nil() {
            self.last_name
        } else {
            self.name
        };
        crate::lisp::primitives::with_string_text(&name, str::to_owned).unwrap_or_default()
    }

    /// Whether the name is the string TEXT: Fstring_equal of the name and
    /// TEXT's multibyte string (the same characters in the same bytes).
    pub(crate) fn name_is(&self, text: &str) -> bool {
        crate::lisp::primitives::string_is_text(&self.name, text)
    }

    /// Create a buffer from a string (useful for tests and loading files).
    /// No caller but a test's makes one; the string is in memory, which
    /// no address space makes as long as BUF_BYTES_MAX.
    pub fn from_text(name: &str, s: &str) -> Self {
        let text = BufferText::from_str(s).expect("a string in memory is within BUF_BYTES_MAX");
        let len = text.len_chars();
        let len_bytes = text.len_bytes();
        Buffer {
            name: Value::string(name),
            last_name: Value::Nil,
            text: TextSlot::pending(text),
            position_markers: None,
            positions_away: false,
            killed_size: 0,
            killed_bounds: (1, 1),
            killed_locals: None,
            pt: 1,
            pt_byte: 1,
            mark: BufferMark::Position(None),
            mark_active: Value::Nil,
            autosave_modiff: 0,
            auto_save_failure_time: 0,
            begv: 1,
            zv: len + 1,
            begv_byte: 1,
            zv_byte: len_bytes + 1,
            file: Value::Nil,
            file_truename: Value::Nil,
            visited_file_modtime: VisitedModtime::UNKNOWN,
            undo_list: Value::Nil,
            keymap: Value::Nil,
            point_before_last_command_or_undo: None,
            undo_inhibit_record_point: false,
            last_window_start: 1,
            last_selected_window: Value::Nil,
            overlays: crate::overlay::OverlayTree::default(),
            inhibit_hooks: false,
            text_conversion_style: Value::Nil,
            text_conversion_style_is_local: false,
            multibyte: true,
            clip_changed: false,
            // Fget_buffer_create and reset_buffer: a new buffer's first
            // redisplay takes no shortcut.
            prevent_redisplay_optimizations_p: true,
            long_line_optimizations_p: false,
        }
    }

    // ── Position queries (Emacs: point, point-min, point-max, buffer-size) ──

    /// Current point (1-based).
    pub fn point(&self) -> usize {
        self.pt
    }

    /// First accessible position (1-based). Equals 1 unless narrowed.
    pub fn point_min(&self) -> usize {
        self.begv
    }

    /// One past last accessible position (1-based).
    pub fn point_max(&self) -> usize {
        self.zv
    }

    pub fn restriction(&self) -> (usize, usize) {
        (self.begv, self.zv)
    }

    /// Number of accessible characters.
    pub fn buffer_size(&self) -> usize {
        self.zv - self.begv
    }

    pub fn is_multibyte(&self) -> bool {
        self.multibyte
    }

    /// CHARS_MODIFF analog: bumped only when buffer text changes, so a
    /// text-derived cache keyed on it can never serve stale content.
    /// This process's count of text edits (see `edit_serial').
    pub fn text_edit_serial(&self) -> u64 {
        self.text.get().borrow().text_edit_serial
    }

    /// This process's count of text and text-property edits.
    pub fn edit_serial(&self) -> u64 {
        self.text.get().borrow().edit_serial
    }

    /// The edits after SERIAL, oldest first, or None when the log no
    /// longer reaches back to SERIAL (more than `EDIT_LOG_LIMIT' edits
    /// since, or a text replacement that emptied it): the records
    /// SERIAL+1 ..= the current serial, each present.
    pub fn edits_since(&self, serial: u64) -> Option<Vec<EditRecord>> {
        if serial == self.text.get().borrow().edit_serial {
            return Some(Vec::new());
        }
        if serial > self.text.get().borrow().edit_serial {
            return None;
        }
        let first = self
            .text
            .get()
            .borrow()
            .edits
            .partition_point(|record| record.serial <= serial);
        let records = self
            .text
            .get()
            .borrow()
            .edits
            .range(first..)
            .copied()
            .collect::<Vec<_>>();
        let contiguous = records
            .first()
            .is_some_and(|record| record.serial == serial + 1)
            && records
                .last()
                .is_some_and(|record| record.serial == self.text.get().borrow().edit_serial)
            && records.len() as u64 == self.text.get().borrow().edit_serial - serial;
        contiguous.then_some(records)
    }

    /// Advance the edit serial (and the text serial when TEXT) and record
    /// the edit of [START, OLD_END) into [START, NEW_END).
    fn log_edit(&mut self, start: usize, old_end: usize, new_end: usize, text: bool) {
        let mut stored = self.text.get().borrow_mut();
        stored.edit_serial += 1;
        if text {
            stored.text_edit_serial += 1;
        }
        if stored.edits.len() >= EDIT_LOG_LIMIT {
            stored.edits.pop_front();
        }
        let serial = stored.edit_serial;
        stored.edits.push_back(EditRecord {
            serial,
            start,
            old_end,
            new_end,
            text,
        });
        drop(stored);
        // An edit made in a buffer not current, as if it were made current
        // for it.
        self.note_positions_moved();
    }

    /// Advance both serials for a text replacement no record describes
    /// and empty the log, so no view of an earlier state can be replayed
    /// across it.
    fn text_replaced_without_record(&mut self) {
        self.text.get().borrow_mut().edit_serial += 1;
        self.text.get().borrow_mut().text_edit_serial += 1;
        self.text.get().borrow_mut().edits.clear();
    }

    pub fn chars_modification_count(&self) -> ModCount {
        self.text.get().borrow().chars_modiff
    }

    pub fn set_multibyte(&mut self, enabled: bool) {
        self.multibyte = enabled;
        self.refresh_marker_byte_positions();
    }

    /// Replace the internal character view while preserving the underlying
    /// byte sequence.  POSITION_MAP contains the new 1-based position for
    /// every old character boundary, including point-max; EXTENDED holds
    /// the new text's characters its view cannot carry, by position.
    pub fn set_multibyte_representation(
        &mut self,
        enabled: bool,
        text: String,
        position_map: &[usize],
        extended: Vec<(usize, u32)>,
    ) -> Result<(), BufferOverflow> {
        // The new text first, so that buffer_overflow's error leaves the
        // buffer as it was.
        self.text.get().borrow_mut().replace_chars(&text)?;
        let remap = |position: usize| {
            position_map
                .get(position.saturating_sub(1))
                .copied()
                .unwrap_or_else(|| text.chars().count() + 1)
        };

        self.pt = remap(self.pt);
        self.begv = remap(self.begv);
        self.zv = remap(self.zv);
        if let BufferMark::Position(mark) = &mut self.mark {
            *mark = mark.map(remap);
        } else if let BufferMark::Object { owner, .. } = self.mark {
            for marker in owner.markers() {
                marker.set_positions(remap(marker.last_position()), marker.bytepos());
            }
        }
        // Overlay endpoints already use the text's character coordinates.
        // The unibyte overlay API translates those coordinates at its public
        // boundary, so remapping them here would apply the byte-to-character
        // conversion twice.
        // intervals.c:set_intervals_multibyte: each interval's bounds in
        // the new positions, one left with no text gone.
        if let Some(intervals) = &mut self.text.get().borrow_mut().intervals {
            intervals.remap(remap);
        }
        self.text.get().borrow_mut().extended_chars = extended;
        self.invalidate_char_cache();
        self.multibyte = enabled;
        self.text_replaced_without_record();
        // set-buffer-multibyte's TEMP_SET_PT_BOTH and SET_BUF_BEGV_BOTH
        // and SET_BUF_ZV_BOTH over the new text.
        self.refresh_position_bytes();
        Ok(())
    }

    /// Total characters in the buffer (ignoring narrowing).
    pub fn size_total(&self) -> usize {
        self.text.get().borrow().len_chars()
    }

    /// GPT: the character position of the gap.
    pub fn gap_position(&self) -> usize {
        self.text.get().borrow().text.gap_char() + 1
    }

    /// GAP_SIZE: the gap's bytes.
    pub fn gap_size(&self) -> usize {
        self.text.get().borrow().text.gap_size()
    }

    /// A killed buffer's size as Fkill_buffer left it (editfns.c's
    /// buffer-size reads it).
    pub(crate) fn killed_size(&self) -> usize {
        self.killed_size
    }

    /// A killed buffer's BEGV and ZV as Fkill_buffer left them.
    pub(crate) fn killed_bounds(&self) -> (usize, usize) {
        self.killed_bounds
    }

    // ── Position predicates ──

    /// Point is at beginning of accessible region.
    pub fn bobp(&self) -> bool {
        self.pt == self.begv
    }

    /// Point is at end of accessible region.
    pub fn eobp(&self) -> bool {
        self.pt == self.zv
    }

    /// Point is at beginning of a line.
    pub fn bolp(&self) -> bool {
        if self.pt == self.begv {
            return true;
        }
        // char just before point is a newline
        let idx = self.pt - 1; // 1-based to 0-based, then -1 for previous char
        if idx == 0 {
            return true;
        }
        self.text.get().borrow().char(idx - 1) == '\n'
    }

    /// Point is at end of a line.
    pub fn eolp(&self) -> bool {
        if self.pt == self.zv {
            return true;
        }
        self.text.get().borrow().char(self.pt - 1) == '\n'
    }

    // ── Point movement ──

    /// Move point to an absolute position (1-based). Clamps to accessible region.
    /// Returns the new point.
    pub fn goto_char(&mut self, pos: usize) -> usize {
        self.set_pt(pos.clamp(self.begv, self.zv));
        self.note_positions_moved();
        self.pt
    }

    /// buf_charpos_to_bytepos in the stored text: the byte position of
    /// POS, PT_BYTE, BEGV_BYTE or ZV_BYTE when it is one of those
    /// (CONSIDERed before a count), POS itself while each character is
    /// one byte (Z == Z_BYTE), else counted.  The kept bytes must be
    /// their positions' (see `converted_stored_byte').
    #[inline]
    fn stored_byte_of(&self, pos: usize) -> usize {
        if pos == self.pt {
            self.pt_byte
        } else if pos == self.begv {
            self.begv_byte
        } else if pos == self.zv {
            self.zv_byte
        } else {
            self.converted_stored_byte(pos)
        }
    }

    /// `stored_byte_of' from the text alone, for positions whose kept
    /// bytes are to be found again.
    #[inline]
    fn converted_stored_byte(&self, pos: usize) -> usize {
        let text = self.text.get().borrow();
        if text.text.is_ascii() {
            pos
        } else {
            text.char_to_byte(pos - 1) + 1
        }
    }

    /// SET_PT_BOTH.
    #[inline]
    fn set_pt_both(&mut self, pt: usize, pt_byte: usize) {
        self.pt = pt;
        self.pt_byte = pt_byte;
    }

    /// SET_PT: point at POS, with its byte position.
    #[inline]
    fn set_pt(&mut self, pos: usize) {
        let byte = self.stored_byte_of(pos);
        self.set_pt_both(pos, byte);
    }

    /// SET_BUF_BEGV and SET_BUF_ZV: the bounds BEGV and ZV, with their
    /// byte positions.
    fn set_bounds(&mut self, begv: usize, zv: usize) {
        let (begv_byte, zv_byte) = (self.stored_byte_of(begv), self.stored_byte_of(zv));
        (self.begv, self.begv_byte) = (begv, begv_byte);
        (self.zv, self.zv_byte) = (zv, zv_byte);
    }

    /// The byte positions of point and the bounds found again, after a
    /// change of the text that moved them without its byte counts at
    /// hand (a replacement, a change of representation) or a fetch of
    /// the positions from their markers.
    fn refresh_position_bytes(&mut self) {
        self.pt_byte = self.converted_stored_byte(self.pt);
        self.begv_byte = self.converted_stored_byte(self.begv);
        self.zv_byte = self.converted_stored_byte(self.zv);
    }

    /// PT_BYTE, BEGV_BYTE and ZV_BYTE in the stored text.
    #[inline]
    pub(crate) fn position_bytes_stored(&self) -> (usize, usize, usize) {
        debug_assert_eq!(
            (self.pt_byte, self.begv_byte, self.zv_byte),
            (
                self.converted_stored_byte(self.pt),
                self.converted_stored_byte(self.begv),
                self.converted_stored_byte(self.zv)
            ),
            "the byte positions follow the positions"
        );
        (self.pt_byte, self.begv_byte, self.zv_byte)
    }

    /// Move point forward by n characters. Errors if hitting the boundary.
    pub fn forward_char(&mut self, n: isize) -> Result<usize, BufferError> {
        let new_pt = if n >= 0 {
            self.pt.saturating_add(n as usize)
        } else {
            self.pt.saturating_sub((-n) as usize)
        };

        if new_pt < self.begv {
            self.set_pt_both(self.begv, self.begv_byte);
            return Err(BufferError::BeginningOfBuffer);
        }
        if new_pt > self.zv {
            self.set_pt_both(self.zv, self.zv_byte);
            return Err(BufferError::EndOfBuffer);
        }

        self.set_pt(new_pt);
        Ok(self.pt)
    }

    /// Advance toward LIMIT while PREDICATE accepts each character.
    ///
    /// The text's two halves are read in place, as syntax.c's skip_chars
    /// reads the buffer text directly.
    pub fn skip_forward_while(
        &mut self,
        limit: usize,
        mut predicate: impl FnMut(char) -> bool,
    ) -> usize {
        let text = self.text.get().borrow();
        let start = self.pt;
        let end = limit.clamp(start, self.zv);
        let mut remaining = end - start;
        let mut byte = self.pt_byte - 1;
        let mut count = 0;
        'chunks: while remaining > 0 && byte < text.len_bytes() {
            let rest = text.rest_at_byte(byte);
            for ch in rest.chars() {
                if remaining == 0 || !predicate(ch) {
                    break 'chunks;
                }
                count += 1;
                remaining -= 1;
                byte += ch.len_utf8();
            }
        }
        self.pt += count;
        self.pt_byte = byte + 1;
        count
    }

    /// Retreat toward LIMIT while PREDICATE accepts each character.
    pub fn skip_backward_while(
        &mut self,
        limit: usize,
        mut predicate: impl FnMut(char) -> bool,
    ) -> usize {
        let text = self.text.get().borrow();
        let start = self.pt;
        let end = limit.clamp(self.begv, start);
        let mut remaining = start - end;
        let mut byte = self.pt_byte - 1;
        let mut count = 0;
        'chunks: while remaining > 0 && byte > 0 {
            let before = text.before_byte(byte);
            for ch in before.chars().rev() {
                if remaining == 0 || !predicate(ch) {
                    break 'chunks;
                }
                count += 1;
                remaining -= 1;
                byte -= ch.len_utf8();
            }
        }
        self.pt -= count;
        self.pt_byte = byte + 1;
        count
    }

    /// The text of 0-based character range [FROM, TO).
    fn text_range_string(&self, from: usize, to: usize) -> String {
        self.text_range_with_bytes(from, to).0
    }

    /// `text_range_string' with the store byte offsets of the range's
    /// ends, the end's counted from FROM's.
    fn text_range_with_bytes(&self, from: usize, to: usize) -> (String, usize, usize) {
        let text = self.text.get().borrow();
        let to = to.min(text.len_chars()).max(from);
        let start = text.char_to_byte(from);
        let end = if self.text_is_ascii() {
            to
        } else {
            text.text
                .char_to_byte_near(to, std::iter::once((from, start)))
        };
        (text.text.string(start..end), start, end)
    }

    /// search.c's find_newline forward: the 0-based index of the first
    /// newline at or after char index FROM, scanned a half at a time with
    /// memchr and its position counted from FROM's.
    fn newline_at_or_after(&self, from: usize) -> Option<usize> {
        let text = self.text.get().borrow();
        if from >= text.len_chars() {
            return None;
        }
        let start = text.char_to_byte(from);
        let mut byte = start;
        while byte < text.len_bytes() {
            let rest = text.rest_at_byte(byte);
            if let Some(offset) = memchr::memchr(b'\n', rest.as_bytes()) {
                let found = byte + offset;
                let index = from + text.text.chars_in(start..found);
                text.note_position(index, found);
                return Some(index);
            }
            byte += rest.len();
        }
        None
    }

    /// redisplay_window's test for long lines: whether a line of the
    /// accessible text, its newline counted, is longer than THRESHOLD
    /// characters, each line found with find_newline1 (CUR, ..., 0, -1, 1)
    /// from BEGV on, the scan stopping at the first line past THRESHOLD
    /// or the last one.
    pub(crate) fn has_line_longer_than(&self, threshold: i64) -> bool {
        let (begv, zv) = (self.begv, self.zv);
        let mut longest = 0i64;
        let mut cur = begv;
        while cur < zv {
            let (next, found) = match self.newline_at_or_after(cur - 1) {
                Some(index) if index + 1 < zv => (index + 2, true),
                _ => (zv, false),
            };
            longest = longest.max((next - cur) as i64);
            if !found || longest > threshold {
                break;
            }
            cur = next;
        }
        longest > threshold
    }

    /// search.c find_before_next_newline (FROM, TO, 1): the position of
    /// the first newline from FROM on before TO, else TO.
    pub(crate) fn find_before_next_newline(&self, from: usize, to: usize) -> usize {
        if from >= to {
            return to;
        }
        match self.newline_at_or_after(from.saturating_sub(1)) {
            Some(index) if index + 1 < to => index + 1,
            _ => to,
        }
    }

    /// Whether every character of the text is one byte, so that a char
    /// index within a chunk is its byte index (the counts are kept).
    pub(crate) fn text_is_ascii(&self) -> bool {
        self.text.get().borrow().len_chars() == self.text.get().borrow().len_bytes()
    }

    /// search.c's find_newline backward: the 0-based index of the last
    /// newline before char index BEFORE.
    fn newline_before(&self, before: usize) -> Option<usize> {
        let stored = self.text.get().borrow();
        let before = before.min(stored.len_chars());
        let end = stored.char_to_byte(before);
        let mut byte = end;
        while byte > 0 {
            let text = stored.before_byte(byte);
            let start = byte - text.len();
            if let Some(offset) = memchr::memrchr(b'\n', text.as_bytes()) {
                let found = start + offset;
                let index = before - stored.text.chars_in(found..end);
                stored.note_position(index, found);
                return Some(index);
            }
            byte = start;
        }
        None
    }

    /// search.c's find_newline backward from POS to no further than
    /// LIMIT (positions, LIMIT <= POS): the position after the last
    /// newline in [LIMIT, POS), if there is one.
    pub(crate) fn line_start_within(&self, pos: usize, limit: usize) -> Option<usize> {
        let stored = self.text.get().borrow();
        let end_index = pos.saturating_sub(1).min(stored.len_chars());
        let start_index = limit.saturating_sub(1).min(end_index);
        let end = stored.char_to_byte(end_index);
        let floor = stored.char_to_byte(start_index);
        let mut byte = end;
        while byte > floor {
            let text = stored.before_byte(byte);
            let chunk_start = byte - text.len();
            let from = floor.max(chunk_start);
            if let Some(offset) = memchr::memrchr(b'\n', &text.as_bytes()[from - chunk_start..]) {
                let found = from + offset;
                let index = end_index - stored.text.chars_in(found..end);
                stored.note_position(index, found);
                return Some(index + 2);
            }
            byte = chunk_start;
        }
        None
    }

    /// Move to the beginning of the current line. Returns new point.
    pub fn beginning_of_line(&mut self) -> usize {
        self.set_pt(self.line_start_at(self.pt));
        self.pt
    }

    /// Return the beginning of the line containing POS without moving point.
    pub fn line_start_at(&self, pos: usize) -> usize {
        let pt = pos.clamp(self.begv, self.zv);
        let char_index = pt
            .saturating_sub(1)
            .min(self.text.get().borrow().len_chars());
        let line_start = self
            .newline_before(char_index)
            .map_or(1, |newline| newline + 2);
        line_start.max(self.begv)
    }

    /// Move to the end of the current line. Returns new point.
    pub fn end_of_line(&mut self) -> usize {
        if self.pt == self.zv {
            return self.pt;
        }
        let idx0 = self.pt - 1; // 0-based
        let pt = match self.newline_at_or_after(idx0) {
            // The 1-based position of the newline character.
            Some(newline) => (newline + 1).min(self.zv),
            None => self.zv,
        };
        self.set_pt(pt);
        self.pt
    }

    /// Move forward n lines. Returns the number of lines we couldn't move
    /// (0 means we moved all of them, like Emacs forward-line).
    pub fn forward_line(&mut self, n: isize) -> isize {
        if n == 0 {
            self.beginning_of_line();
            return 0;
        }

        let mut remaining = n.unsigned_abs();
        if n > 0 {
            while remaining > 0 {
                if self.pt >= self.zv {
                    return remaining as isize;
                }
                // Find next newline from current point, inside the
                // accessible region.
                let idx0 = self.pt - 1;
                let found = match self.newline_at_or_after(idx0) {
                    Some(newline) if newline + 1 < self.zv => {
                        // The position after the newline, 1-based.
                        self.set_pt((newline + 2).min(self.zv));
                        true
                    }
                    _ => false,
                };
                if !found {
                    // GNU counts the unterminated final line as a line that
                    // can be crossed: moving from anywhere on it to ZV
                    // satisfies one requested forward-line step.  Only a
                    // call already at ZV has the full remaining shortage.
                    let crossed_final_line = self.pt < self.zv;
                    self.set_pt_both(self.zv, self.zv_byte);
                    return remaining.saturating_sub(usize::from(crossed_final_line)) as isize;
                }
                remaining -= 1;
            }
            0
        } else {
            // negative: move backward
            while remaining > 0 {
                if self.pt <= self.begv {
                    return -(remaining as isize);
                }
                // Go to beginning of current line first
                self.beginning_of_line();
                if self.pt <= self.begv {
                    return -(remaining as isize);
                }
                // Step back one char (over the newline before this line)
                self.set_pt(self.pt - 1);
                self.beginning_of_line();
                remaining -= 1;
            }
            0
        }
    }

    // ── Mark ──

    pub(crate) fn mark_object(&self) -> Option<MarkerRef> {
        match self.mark {
            BufferMark::Position(_) => None,
            BufferMark::Object { marker, .. } => Some(marker),
        }
    }

    pub(crate) fn install_mark_object(&mut self, owner: BufferRef, restored: Option<MarkerRef>) {
        let position = self.mark();
        if let Some(old) = self.mark_object() {
            old.detach();
        }
        let marker = restored.unwrap_or_else(MarkerRef::new);
        self.mark = BufferMark::Object { marker, owner };
        if restored.is_none()
            && let Some(position) = position
        {
            marker.attach(owner, position, self.marker_byte_position(position));
        }
    }

    /// The buffer's text, which an indirect family shares.
    pub(crate) fn shares_text_with(&self, other: &Buffer) -> bool {
        std::ptr::eq(self.text.get(), other.text.get())
    }

    /// The text's address: one value for a base buffer and each of its
    /// indirect buffers.
    pub(crate) fn text_identity(&self) -> usize {
        std::ptr::from_ref(self.text.get()) as usize
    }

    /// The object whose own_text the buffer reads, once placed.
    pub(crate) fn text_owner(&self) -> Option<BufferRef> {
        match self.text.holder {
            TextHolder::Object(owner) => Some(owner),
            TextHolder::Pending(_) => None,
        }
    }

    /// The text a state not yet placed holds, for the object that takes
    /// it as its own_text; the state reads OWNER's from then on.
    pub(crate) fn take_pending_text(&mut self, owner: BufferRef) -> Option<BufferText> {
        let slot = std::mem::replace(&mut self.text, TextSlot::object(owner));
        match slot.holder {
            TextHolder::Pending(text) => Some(text.into_inner()),
            TextHolder::Object(previous) => {
                self.text = TextSlot::object(previous);
                None
            }
        }
    }

    /// Fmake_indirect_buffer's `b->text = b->base_buffer->text': this
    /// buffer, made empty for it, takes the text of BASE.
    pub(crate) fn share_text_of(&mut self, base: &Buffer) {
        if let Some(owner) = base.text_owner() {
            self.text = TextSlot::object(owner);
        }
        self.multibyte = base.multibyte;
        self.refresh_position_bytes();
    }

    /// BVAR (b, pt_marker), begv_marker and zv_marker, when it has them.
    pub(crate) fn position_markers(&self) -> Option<PositionMarkers> {
        self.position_markers
    }

    /// Fmake_indirect_buffer's markers for the point and bounds of a
    /// buffer whose text is shared, at AT (pt, begv, zv) of OWNER, the
    /// buffer itself; ZV's of insertion type t.
    pub(crate) fn make_position_markers(
        &mut self,
        owner: BufferRef,
        at: (usize, usize, usize),
        current: bool,
    ) {
        let make = |position: usize, insertion_type: bool| {
            let marker = MarkerRef::new();
            marker.set_insertion_type(insertion_type);
            marker.attach(owner, position, self.marker_byte_position(position));
            marker
        };
        let markers = PositionMarkers {
            pt: make(at.0, false),
            begv: make(at.1, false),
            zv: make(at.2, true),
        };
        self.position_markers = Some(markers);
        self.positions_away = !current;
    }

    /// After Fbuffer_swap_text gave the buffer the other's pt_marker,
    /// begv_marker and zv_marker: buffer.h's BUF_PT, BUF_BEGV and BUF_ZV
    /// of a buffer that is not current and has the markers are theirs
    /// (fetch_buffer_markers reads them as it becomes current), the
    /// current buffer's are its own fields.
    pub(crate) fn take_swapped_position_markers(&mut self, current: bool) {
        self.positions_away = !current && self.position_markers.is_some();
        if self.positions_away {
            self.fetch_position_markers();
        }
    }

    /// set_buffer_internal_2 leaving the buffer: record_buffer_markers.
    pub(crate) fn leave_position_markers(&mut self) {
        self.record_position_markers();
        self.positions_away = self.position_markers.is_some();
    }

    /// set_buffer_internal_2 entering the buffer: fetch_buffer_markers.
    pub(crate) fn enter_position_markers(&mut self) {
        self.fetch_position_markers();
        self.positions_away = false;
    }

    /// A change of the point or bounds of a buffer not current, into the
    /// markers that keep them.
    fn note_positions_moved(&self) {
        if self.positions_away {
            self.record_position_markers();
        }
    }

    /// buffer.c:record_buffer_markers, as a buffer stops being current:
    /// its point and bounds into its markers.
    pub(crate) fn record_position_markers(&self) {
        if let Some(markers) = self.position_markers {
            for (marker, position, stored) in [
                (markers.pt, self.pt, self.pt_byte),
                (markers.begv, self.begv, self.begv_byte),
                (markers.zv, self.zv, self.zv_byte),
            ] {
                marker.set_positions(position, self.byte_position_at_stored(position, stored - 1));
            }
        }
    }

    /// buffer.c:fetch_buffer_markers, as a buffer becomes current, and
    /// BUF_PT, BUF_BEGV and BUF_ZV of one that is not: its point and
    /// bounds from its markers.
    pub(crate) fn fetch_position_markers(&mut self) {
        if let Some(markers) = self.position_markers {
            let limit = self.size_total() + 1;
            let read = |marker: MarkerRef| marker.last_position().clamp(1, limit);
            self.pt = read(markers.pt);
            self.begv = read(markers.begv);
            self.zv = read(markers.zv);
            self.refresh_position_bytes();
        }
    }

    /// GNU's byte position of character position POSITION
    /// (buf_charpos_to_bytepos): the stored text's byte offset, less a byte
    /// for each raw byte before it (stored in three bytes, two in GNU), and
    /// adjusted for each character the side table holds: one beyond
    /// Unicode is a three-byte placeholder for GNU's four or five bytes, a
    /// genuine U+E080..U+E0FF counted as a raw byte is three in both.
    pub(crate) fn marker_byte_position(&self, position: usize) -> usize {
        if !self.multibyte
            || self.text.get().borrow().len_bytes() == self.text.get().borrow().len_chars()
        {
            return position;
        }
        self.byte_position_at_stored(
            position,
            self.text.get().borrow().char_to_byte(position - 1),
        )
    }

    /// `marker_byte_position' of POSITION, whose character starts at byte
    /// STORED of the text as stored.
    fn byte_position_at_stored(&self, position: usize, stored: usize) -> usize {
        if !self.multibyte
            || self.text.get().borrow().len_bytes() == self.text.get().borrow().len_chars()
        {
            return position;
        }
        let mut bytes = stored - self.text.get().borrow().raw_markers_before(stored);
        for &(at, code) in &self.text.get().borrow().extended_chars {
            if at >= position {
                break;
            }
            let length = crate::lisp::primitives::emacs_multibyte_char_len(code)
                .expect("valid buffer character");
            bytes = bytes + length + usize::from((0xE080..=0xE0FF).contains(&code)) - 3;
        }
        1 + bytes
    }

    fn refresh_marker_byte_positions(&self) {
        if let BufferMark::Object { owner, .. } = self.mark {
            for marker in owner.markers() {
                let position = marker.last_position();
                marker.set_positions(position, self.marker_byte_position(position));
            }
        }
    }

    pub fn mark(&self) -> Option<usize> {
        self.mark.position()
    }

    pub fn mark_active(&self) -> bool {
        !self.mark_active.is_nil()
    }

    /// `mark-active' as stored, any Lisp object.
    pub fn mark_active_value(&self) -> Value {
        self.mark_active
    }

    pub fn set_mark(&mut self, pos: usize) {
        self.set_mark_position(pos);
        self.mark_active = Value::T;
    }

    /// Move the buffer's mark marker without changing whether the region is
    /// active.  GNU's `set-marker' and the first half of `push-mark' do this;
    /// `set-mark' is the separate operation that activates it.
    pub fn set_mark_position(&mut self, pos: usize) {
        let pos = pos.clamp(1, self.size_total() + 1);
        match self.mark {
            BufferMark::Position(_) => self.mark = BufferMark::Position(Some(pos)),
            BufferMark::Object { marker, owner } => {
                marker.attach(owner, pos, self.marker_byte_position(pos))
            }
        }
    }

    /// A store into the slot: buffer.c keeps whatever `mark-active' is
    /// set to, mark or no mark.
    pub fn set_mark_active_value(&mut self, value: Value) {
        self.mark_active = value;
    }

    pub fn clear_mark(&mut self) {
        match self.mark {
            BufferMark::Position(_) => self.mark = BufferMark::Position(None),
            BufferMark::Object { marker, .. } => marker.detach(),
        }
        self.mark_active = Value::Nil;
    }

    pub fn deactivate_mark(&mut self) {
        self.mark_active = Value::Nil;
    }

    pub fn region(&self) -> Option<(usize, usize)> {
        self.mark().map(|m| {
            let a = self.pt.min(m);
            let b = self.pt.max(m);
            (a, b)
        })
    }

    // ── Text access ──

    /// Get the full buffer text as a String.
    pub fn buffer_string(&self) -> String {
        let start = self.begv - 1;
        let end = self.zv - 1;
        self.text.get().borrow().string(start..end)
    }

    /// What a regexp match reads of the buffer before it starts, as
    /// looking_at_1 and search_buffer_re take BEGV, ZV, PT and their
    /// bytes: the fields, the accessible text as raw parts, and of the
    /// text whether each character is one byte and whether characters
    /// beyond Unicode lie in the region.
    #[inline(always)]
    pub(crate) fn match_view(&self) -> MatchView {
        let (point_byte, begv_byte, zv_byte) = self.position_bytes_stored();
        // SAFETY: no reference into the text outlives this call (the view
        // holds raw parts, numbers and flags), and nothing here takes a
        // mutable guard of it.
        let text = unsafe { self.text.get().try_borrow_unguarded() }
            .expect("buffer text already mutably borrowed");
        let (begv, zv, point) = (self.begv, self.zv, self.pt);
        let side = !text.extended_chars.is_empty() && {
            let first = text
                .extended_chars
                .partition_point(|(position, _)| *position < begv);
            text.extended_chars
                .get(first)
                .is_some_and(|(position, _)| *position < zv)
        };
        MatchView {
            parts: text.text.raw_parts(begv_byte - 1, zv_byte - 1),
            layout: text.text.layout(),
            begv,
            begv_byte: begv_byte - 1,
            zv,
            zv_byte: zv_byte - 1,
            point,
            point_byte: point_byte - 1,
            multibyte: self.multibyte,
            side,
            ascii: text.text.is_ascii(),
        }
    }

    /// Where the text's bytes are and how they lie now.
    pub(crate) fn text_layout(&self) -> GapLayout {
        self.text.get().borrow().text.layout()
    }

    /// The text for a scan apart from the buffer: the gap buffer's bytes,
    /// shared until the next change copies them.
    pub fn scan_text(&self) -> ScanText {
        self.text.get().borrow().scan_text()
    }

    /// The stored text's characters and UTF-8 bytes, which the buffer
    /// keeps.
    pub fn text_counts(&self) -> (usize, usize) {
        (
            self.text.get().borrow().len_chars(),
            self.text.get().borrow().len_bytes(),
        )
    }

    /// The text of [FROM, TO) (1-based), read past any narrowing.
    pub(crate) fn absolute_text_range(&self, from: usize, to: usize) -> String {
        self.text.get().borrow().string(from - 1..to - 1)
    }

    pub fn full_buffer_string(&self) -> String {
        self.text.get().borrow().whole_string()
    }

    /// Text of up to COUNT lines starting at 1-based LINE, one string per
    /// line without its terminator.
    pub fn lines_from(&self, line: usize, count: usize) -> Vec<String> {
        let total = self.text.get().borrow().len_lines();
        let start = line.saturating_sub(1).min(total);
        let end = start.saturating_add(count).min(total);
        (start..end)
            .map(|index| {
                let mut text = self.text.get().borrow().line(index);
                while text.ends_with(['\n', '\r']) {
                    text.pop();
                }
                text
            })
            .collect()
    }

    /// The stored text's byte offset of POS plus one: what a consumer of
    /// the UTF-8 text itself (tree-sitter) indexes by, which differs from
    /// GNU's byte position where raw bytes or characters beyond Unicode
    /// sit before POS.
    pub fn storage_byte_position(&self, pos: usize) -> Option<usize> {
        let char_len = self.text.get().borrow().len_chars();
        if pos == 0 || pos > char_len + 1 {
            return None;
        }
        Some(1 + self.text.get().borrow().char_to_byte(pos - 1))
    }

    /// The position of the character the stored text's byte offset
    /// BYTE - 1 lies in: `storage_byte_position' inverted.
    pub fn storage_byte_to_position(&self, byte: usize) -> Option<usize> {
        if byte == 0 || byte > self.text.get().borrow().len_bytes() + 1 {
            return None;
        }
        Some(self.text.get().borrow().byte_to_char(byte - 1) + 1)
    }

    /// Fposition_bytes: GNU's byte position of POS in [BEG, Z].
    pub fn position_bytes(&self, pos: usize) -> Option<usize> {
        let char_len = self.text.get().borrow().len_chars();
        if pos == 0 || pos > char_len + 1 {
            return None;
        }
        // buf_charpos_to_bytepos CONSIDERs PT, BEGV and ZV, whose bytes
        // the buffer keeps, before it counts.
        let (pt_byte, begv_byte, zv_byte) = self.position_bytes_stored();
        let kept = [
            (self.pt, pt_byte),
            (self.begv, begv_byte),
            (self.zv, zv_byte),
        ];
        if let Some(&(_, stored)) = kept.iter().find(|(at, _)| *at == pos) {
            return Some(self.byte_position_at_stored(pos, stored - 1));
        }
        Some(self.marker_byte_position(pos))
    }

    /// Fbyte_to_position: the character at GNU byte position BYTE in
    /// [BEG_BYTE, Z_BYTE], the one a byte inside a character belongs to.
    pub fn byte_to_position(&self, byte: usize) -> Option<usize> {
        let end = self.text.get().borrow().len_chars() + 1;
        if byte == 0 || byte > self.marker_byte_position(end) {
            return None;
        }
        let (mut low, mut high) = (1, end);
        while low < high {
            let middle = low + (high - low).div_ceil(2);
            if self.marker_byte_position(middle) <= byte {
                low = middle;
            } else {
                high = middle - 1;
            }
        }
        Some(low)
    }

    /// The text from 1-based FROM to Z as it stands, the part before the
    /// gap and the part after: FROM's byte offset is the one conversion,
    /// as a scan from FROM converts only where it starts.
    pub(crate) fn text_from(
        &self,
        from: usize,
    ) -> (std::cell::Ref<'_, str>, std::cell::Ref<'_, str>) {
        std::cell::Ref::map_split(self.text.get().borrow(), |text| {
            let start = text.char_to_byte(from - 1);
            text.text.range_halves(start..text.len_bytes())
        })
    }

    /// The byte offsets in the text of positions FROM and TO (1-based).
    pub(crate) fn span_bytes(&self, from: usize, to: usize) -> (usize, usize) {
        (
            self.text.get().borrow().char_to_byte(from - 1),
            self.text.get().borrow().char_to_byte(to - 1),
        )
    }

    /// The text of byte offsets [START, END) as it stands, the part before
    /// the gap and the part after.
    pub(crate) fn byte_halves(
        &self,
        start: usize,
        end: usize,
    ) -> (std::cell::Ref<'_, str>, std::cell::Ref<'_, str>) {
        std::cell::Ref::map_split(self.text.get().borrow(), |text| {
            text.text.range_halves(start..end)
        })
    }

    /// Remember that position POS (1-based) starts at byte offset BYTE, as
    /// a scan that counted both finds it (GNU keeps PT_BYTE with PT).
    pub(crate) fn note_position(&self, pos: usize, byte: usize) {
        self.text.get().borrow().note_position(pos - 1, byte);
    }

    /// Get a substring. Positions are 1-based, range is [from, to).
    pub fn buffer_substring(&self, from: usize, to: usize) -> Result<String, BufferError> {
        let (from, to) = if from <= to { (from, to) } else { (to, from) };
        let from = from.max(self.begv);
        let to = to.min(self.zv);
        if from > to {
            return Err(BufferError::InvalidPosition(from));
        }
        Ok(self.text.get().borrow().string((from - 1)..(to - 1)))
    }

    /// The text [FROM, TO), past any narrowing, within BEG..Z.
    pub(crate) fn text_between(&self, from: usize, to: usize) -> String {
        let text = self.text.get().borrow();
        let end = text.len_chars();
        let from = from.saturating_sub(1).min(end);
        let to = to.saturating_sub(1).clamp(from, end);
        text.string(from..to)
    }

    /// The text from FROM to Z, past any narrowing.
    pub(crate) fn text_to_z(&self, from: usize) -> String {
        self.text
            .get()
            .borrow()
            .string((from - 1)..self.text.get().borrow().len_chars())
    }

    /// The text of [FROM, TO) where it stands, when one side of the gap
    /// holds all of it.
    pub(crate) fn contiguous_text(
        &self,
        from: usize,
        to: usize,
    ) -> Option<std::cell::Ref<'_, str>> {
        std::cell::Ref::filter_map(self.text.get().borrow(), |text| {
            match text.range_halves((from - 1)..(to - 1)) {
                (text, "") | ("", text) => Some(text),
                _ => None,
            }
        })
        .ok()
    }

    pub fn extended_char_at(&self, pos: usize) -> Option<u32> {
        self.text
            .get()
            .borrow()
            .extended_chars
            .binary_search_by_key(&pos, |(position, _)| *position)
            .ok()
            .map(|index| self.text.get().borrow().extended_chars[index].1)
    }

    /// Whether any character of [FROM, TO) has a sidecar entry (a code
    /// outside Unicode's scalars), which the regexp haystack of the span
    /// then renders differently from the stored text.
    pub fn has_extended_chars_in(&self, from: usize, to: usize) -> bool {
        let (from, to) = if from <= to { (from, to) } else { (to, from) };
        let text = self.text.get().borrow();
        let first = text
            .extended_chars
            .partition_point(|(position, _)| *position < from);
        text.extended_chars
            .get(first)
            .is_some_and(|(position, _)| *position < to)
    }

    /// Return character-indexed sidecar entries relative to FROM.
    pub fn substring_extended_chars(&self, from: usize, to: usize) -> Vec<(usize, u32)> {
        let (from, to) = if from <= to { (from, to) } else { (to, from) };
        self.text
            .get()
            .borrow()
            .extended_chars
            .iter()
            .filter(|(position, _)| from <= *position && *position < to)
            .map(|(position, code)| (position - from, *code))
            .collect()
    }

    pub fn set_inserted_extended_chars(&mut self, start: usize, chars: &[(usize, u32)]) {
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .extend(chars.iter().map(|(offset, code)| (start + *offset, *code)));
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .sort_unstable_by_key(|(position, _)| *position);
        if !chars.is_empty() {
            self.refresh_marker_byte_positions();
        }
    }

    /// `has_text_property' for the intervals meeting FROM to TO.
    pub fn has_text_property_in(&self, property: PropertyName, from: usize, to: usize) -> bool {
        let Some(intervals) = &self.text.get().borrow().intervals else {
            return false;
        };
        let name = property.value();
        let from = from.clamp(intervals.origin(), intervals.end());
        let mut i = intervals.find(from);
        loop {
            if intervals.start(i) >= to {
                return false;
            }
            if plist_has_name(intervals.plist(i), name) {
                return true;
            }
            match intervals.next(i) {
                Some(next) => i = next,
                None => return false,
            }
        }
    }

    /// Whether an interval's plist names PROPERTY, compared with EQ as
    /// textprop.c compares a plist's names with a property.
    pub fn has_text_property(&self, property: PropertyName) -> bool {
        let name = property.value();
        self.text
            .get()
            .borrow()
            .intervals
            .as_ref()
            .is_some_and(|intervals| intervals.plists().any(|plist| plist_has_name(plist, name)))
    }

    /// Rewrite every Lisp value stored in this buffer through COPY
    /// (image-template deep clone; see `Interpreter::deep_clone_image').
    pub(crate) fn rewrite_lisp_values(&mut self, copy: &mut impl FnMut(&Value) -> Value) {
        self.name = copy(&self.name);
        self.last_name = copy(&self.last_name);
        self.text_conversion_style = copy(&self.text_conversion_style);
        self.mark_active = copy(&self.mark_active);
        if let Some(intervals) = &mut self.text.get().borrow_mut().intervals {
            intervals.rewrite_plists(|plist| copy(&plist));
        }
        self.undo_list = copy(&self.undo_list);
        self.keymap = copy(&self.keymap);
        self.last_selected_window = copy(&self.last_selected_window);
        self.file = copy(&self.file);
        self.file_truename = copy(&self.file_truename);
    }

    /// Visit every Lisp value retained by this buffer.  Garbage collection
    /// uses the same ownership boundary as `rewrite_lisp_values`: the text,
    /// positions and file metadata are native data, while the intervals'
    /// plists, the undo list and attached overlay objects are Lisp roots.
    pub(crate) fn visit_lisp_values(&self, visit: &mut impl FnMut(&Value)) {
        visit(&self.name);
        visit(&self.last_name);
        visit(&self.text_conversion_style);
        visit(&self.mark_active);
        if let Some(marker) = self.mark_object() {
            visit(&Value::Marker(marker));
        }
        if let Some(markers) = self.position_markers {
            for marker in [markers.pt, markers.begv, markers.zv] {
                visit(&Value::Marker(marker));
            }
        }
        if let Some(intervals) = &self.text.get().borrow().intervals {
            for plist in intervals.plists() {
                visit(&plist);
            }
        }
        visit(&self.undo_list);
        visit(&self.keymap);
        visit(&self.last_selected_window);
        visit(&self.file);
        visit(&self.file_truename);
        for value in self
            .killed_locals
            .iter()
            .flat_map(|slots| slots.iter().flatten())
        {
            visit(value);
        }
        self.overlays.visit_lisp_values(visit);
    }

    /// How many intervals this buffer holds (the census's `intervals').
    pub(crate) fn text_property_span_count(&self) -> usize {
        self.text
            .get()
            .borrow()
            .intervals
            .as_ref()
            .map_or(0, Intervals::count)
    }

    /// Whether any text property is set.
    pub fn has_text_properties(&self) -> bool {
        self.text
            .get()
            .borrow()
            .intervals
            .as_ref()
            .is_some_and(|intervals| intervals.plists().any(|plist| !plist.is_nil()))
    }

    /// Whether the buffer has intervals (buffer_intervals non-null), every
    /// plist of which may be empty.
    pub fn has_interval_tree(&self) -> bool {
        self.text.get().borrow().intervals.is_some()
    }

    /// buffer_intervals.
    pub(crate) fn intervals(&self) -> Option<std::cell::Ref<'_, Intervals>> {
        std::cell::Ref::filter_map(self.text.get().borrow(), |text| text.intervals.as_ref()).ok()
    }

    /// set_buffer_intervals.
    pub(crate) fn set_intervals(&mut self, intervals: Option<Intervals>) {
        self.text.get().borrow_mut().intervals = intervals;
    }

    /// PROP in the plist of the character at POS (none outside the
    /// accessible text or at its very end), by the interval's own plist
    /// alone.
    pub fn text_property_at(&self, pos: usize, prop: impl PropertyKey) -> Option<Value> {
        let mut tail = self.text_plist_at(pos);
        while let Some(cell) = tail.cons_ref() {
            let Some(value) = cell.cdr.get().cons_ref() else {
                break;
            };
            if prop.is(cell.car.get()) {
                return Some(value.car.get());
            }
            tail = value.cdr.get();
        }
        None
    }

    /// The plist of the interval holding the character at POS, the
    /// interval's own list (textprop.c Ftext_properties_at): nil outside
    /// the accessible text, when it is empty (validate_interval_range's
    /// NULL), at Z, where no character follows, or without intervals.  At
    /// ZV short of Z it is the character's there.
    pub(crate) fn text_plist_at(&self, pos: usize) -> Value {
        if pos < self.point_min()
            || pos > self.point_max()
            || self.point_min() == self.point_max()
            || pos > self.size_total()
        {
            return Value::Nil;
        }
        match &self.text.get().borrow().intervals {
            Some(intervals) => intervals.plist(intervals.find(pos)),
            None => Value::Nil,
        }
    }

    /// F over each interval from the one holding FROM (find_interval)
    /// while it starts before TO, as textprop.c's loops walk them: its
    /// start, end and plist.  Nothing without intervals.
    pub(crate) fn try_for_each_interval<E>(
        &self,
        from: usize,
        to: usize,
        mut f: impl FnMut(usize, usize, Value) -> Result<(), E>,
    ) -> Result<(), E> {
        let Some(intervals) = &self.text.get().borrow().intervals else {
            return Ok(());
        };
        let mut i = intervals.find(from.clamp(intervals.origin(), intervals.end()));
        loop {
            f(
                intervals.start(i),
                intervals.last_pos(i),
                intervals.plist(i),
            )?;
            match intervals.next(i) {
                Some(next) if intervals.start(next) < to => i = next,
                _ => return Ok(()),
            }
        }
    }

    /// The interval holding the character at POS, by its index, and its
    /// plist: None without intervals.
    pub(crate) fn interval_at(&self, pos: usize) -> Option<(usize, Value)> {
        let intervals = self.intervals()?;
        let i = intervals.find(pos.clamp(intervals.origin(), intervals.end()));
        Some((i, intervals.plist(i)))
    }

    /// The buffer's intervals over its whole text [BEG, Z), narrowing
    /// aside; None where buffer_intervals is null.
    /// The interval [start, end) around POS, clipped to the accessible
    /// text: where the plist is constant (syntax.h's b_property and
    /// e_property for update_syntax_table), the whole accessible text
    /// without intervals.
    pub(crate) fn text_property_interval_around(&self, pos: usize) -> (usize, usize) {
        let begv = self.point_min();
        let zv = self.point_max();
        let Some(intervals) = &self.text.get().borrow().intervals else {
            return (begv, zv);
        };
        let i = intervals.find(pos.clamp(intervals.origin(), intervals.end()));
        let start = intervals.start(i).max(begv);
        let end = intervals.last_pos(i).min(zv).max(start);
        (start, end)
    }

    /// textprop.c:modify_text_properties's part of a property change:
    /// the first change since a save recorded, the modification counted.
    fn begin_text_property_change(&mut self, start: usize, end: usize) {
        // BUF_COMPUTE_UNCHANGED (buf, b - 1, e).
        self.compute_unchanged(start as i64 - 1, end as i64);
        if !self.is_modified() {
            self.record_first_change();
        }
        modiff_incr(&mut self.text.get().borrow_mut().modiff, 1);
        self.log_edit(start, end, end, false);
    }

    /// The intervals [START, END) of a change made, created where there
    /// are none (validate_interval_range with FORCE): None for no text in
    /// the range.
    fn intervals_for_change(
        &mut self,
        start: usize,
        end: usize,
        force: bool,
    ) -> Option<(usize, usize)> {
        let start = start.max(self.point_min());
        let end = end.min(self.point_max());
        if start >= end {
            return None;
        }
        if self.text.get().borrow().intervals.is_none() {
            if !force {
                return None;
            }
            let total = self.size_total();
            self.text.get().borrow_mut().intervals = Some(Intervals::root(1, total + 1));
        }
        Some((start, end))
    }

    /// Whether add_text_properties_1 of PROPERTIES (validated) over
    /// [START, END) would change a plist.
    pub(crate) fn would_add_text_properties(
        &self,
        start: usize,
        end: usize,
        properties: Value,
    ) -> bool {
        let (start, end) = (start.max(self.point_min()), end.min(self.point_max()));
        if start >= end || properties.is_nil() {
            return false;
        }
        match &self.text.get().borrow().intervals {
            // A new root interval has no properties.
            None => true,
            Some(intervals) => {
                intervals::would_add_properties(intervals, start, end - start, properties)
                    .unwrap_or(true)
            }
        }
    }

    /// Whether removing the properties of PLIST (or of LIST's names)
    /// from [START, END) would change a plist.
    pub(crate) fn would_remove_text_properties(
        &self,
        start: usize,
        end: usize,
        plist: Value,
        list: Value,
    ) -> bool {
        let (start, end) = (start.max(self.point_min()), end.min(self.point_max()));
        match &self.text.get().borrow().intervals {
            Some(intervals) if start < end => {
                intervals::would_remove_properties(intervals, start, end - start, plist, list)
                    .unwrap_or(true)
            }
            _ => false,
        }
    }

    /// add_text_properties_1's interval analysis of [START, END) before
    /// its modify_text_properties: the intervals made where there are none
    /// (validate_interval_range with HARD) and, when PROPERTIES
    /// (validated) would change the range, the interval at START split
    /// there unless it has them all.  Whether they would change it.
    pub(crate) fn prepare_add_text_properties(
        &mut self,
        start: usize,
        end: usize,
        properties: Value,
    ) -> Result<bool, crate::lisp::types::LispError> {
        if properties.is_nil() {
            return Ok(false);
        }
        let Some((start, end)) = self.intervals_for_change(start, end, true) else {
            return Ok(false);
        };
        let mut stored = self.text.get().borrow_mut();
        let intervals = stored.intervals.as_mut().expect("intervals for the change");
        intervals::split_for_add(intervals, start, end - start, properties)
    }

    /// set_text_properties' validation of [START, END) before its
    /// modify_text_properties: the intervals made where there are none
    /// when PROPERTIES (validated) are to be set.
    pub(crate) fn prepare_set_text_properties(
        &mut self,
        start: usize,
        end: usize,
        properties: Value,
    ) {
        self.intervals_for_change(start, end, !properties.is_nil());
    }

    /// Fremove_text_properties' (PLIST the properties) and
    /// Fremove_list_of_text_properties' (PLIST nil, LIST the names)
    /// interval analysis of [START, END) before their
    /// modify_text_properties, splitting as they split there: whether a
    /// property would go.
    pub(crate) fn prepare_remove_text_properties(
        &mut self,
        start: usize,
        end: usize,
        plist: Value,
        list: Value,
    ) -> Result<bool, crate::lisp::types::LispError> {
        let (start, end) = (start.max(self.point_min()), end.min(self.point_max()));
        if start >= end {
            return Ok(false);
        }
        let mut stored = self.text.get().borrow_mut();
        match stored.intervals.as_mut() {
            Some(intervals) => {
                intervals::split_for_remove(intervals, start, end - start, plist, list)
            }
            None => Ok(false),
        }
    }

    /// textprop.c:add_text_properties_1's change of the buffer, after its
    /// hooks: PROPERTIES (validated, non-nil) over [START, END), counted
    /// and recorded for undo as modify_text_properties and add_properties
    /// do.  Whether a plist changed.
    pub(crate) fn add_text_properties_range(
        &mut self,
        start: usize,
        end: usize,
        properties: Value,
        set_type: PropertySetType,
        destructive: bool,
    ) -> Result<bool, crate::lisp::types::LispError> {
        if !self.would_add_text_properties(start, end, properties) {
            return Ok(false);
        }
        let Some((start, end)) = self.intervals_for_change(start, end, true) else {
            return Ok(false);
        };
        self.begin_text_property_change(start, end);
        self.note_layout_properties(properties, false);
        let disabled = self.undo_recording_disabled();
        let mut stored = self.text.get().borrow_mut();
        let intervals = stored.intervals.as_mut().expect("intervals for the change");
        if disabled {
            intervals::add_text_properties_range(
                intervals,
                start,
                end - start,
                properties,
                &mut intervals::NoRecord,
                set_type,
                destructive,
            )
        } else {
            let mut recorder = UndoRecorder {
                undo_list: &mut self.undo_list,
            };
            intervals::add_text_properties_range(
                intervals,
                start,
                end - start,
                properties,
                &mut recorder,
                set_type,
                destructive,
            )
        }
    }

    /// textprop.c:set_text_properties's change of the buffer: PROPERTIES
    /// (validated) the plist of [START, END), intervals made for
    /// properties to set; a COHERENT change (Fset_text_properties)
    /// counted as modify_text_properties counts it.  Whether it set
    /// anything.
    pub(crate) fn set_text_properties_range(
        &mut self,
        start: usize,
        end: usize,
        properties: Value,
        coherent: bool,
    ) -> Result<bool, crate::lisp::types::LispError> {
        let Some((start, end)) = self.intervals_for_change(start, end, !properties.is_nil()) else {
            return Ok(false);
        };
        if coherent {
            self.begin_text_property_change(start, end);
        }
        // What goes and what comes.
        let mut old = Vec::new();
        let Ok(()) = self.try_for_each_interval(start, end, |_, _, plist| {
            old.push(plist);
            Ok::<(), std::convert::Infallible>(())
        });
        for plist in old {
            self.note_layout_properties(plist, false);
        }
        self.note_layout_properties(properties, false);
        self.set_text_properties_1(start, end, properties)?;
        Ok(true)
    }

    /// textprop.c:set_text_properties_1 over [START, END) of the buffer's
    /// intervals (which there are), undo recorded.
    fn set_text_properties_1(
        &mut self,
        start: usize,
        end: usize,
        properties: Value,
    ) -> Result<(), crate::lisp::types::LispError> {
        let disabled = self.undo_recording_disabled();
        let mut stored = self.text.get().borrow_mut();
        let Some(intervals) = stored.intervals.as_mut() else {
            return Ok(());
        };
        if disabled {
            intervals::set_text_properties_range(
                intervals,
                start,
                end - start,
                properties,
                &mut intervals::NoRecord,
            )
        } else {
            let mut recorder = UndoRecorder {
                undo_list: &mut self.undo_list,
            };
            intervals::set_text_properties_range(
                intervals,
                start,
                end - start,
                properties,
                &mut recorder,
            )
        }
    }

    /// Fremove_text_properties' (PLIST the properties) and
    /// Fremove_list_of_text_properties' (PLIST nil, LIST the names) change
    /// of the buffer after their hooks: counted, recorded for undo.
    /// Whether one went.
    pub(crate) fn remove_text_properties_range(
        &mut self,
        start: usize,
        end: usize,
        plist: Value,
        list: Value,
    ) -> Result<bool, crate::lisp::types::LispError> {
        if !self.would_remove_text_properties(start, end, plist, list) {
            return Ok(false);
        }
        let (start, end) = (start.max(self.point_min()), end.min(self.point_max()));
        self.begin_text_property_change(start, end);
        if list.is_nil() {
            self.note_layout_properties(plist, false);
        } else {
            self.note_layout_properties(list, true);
        }
        let disabled = self.undo_recording_disabled();
        let mut stored = self.text.get().borrow_mut();
        let intervals = stored
            .intervals
            .as_mut()
            .expect("intervals with properties");
        if disabled {
            intervals::remove_text_properties_range(
                intervals,
                start,
                end - start,
                plist,
                list,
                &mut intervals::NoRecord,
            )
        } else {
            let mut recorder = UndoRecorder {
                undo_list: &mut self.undo_list,
            };
            intervals::remove_text_properties_range(
                intervals,
                start,
                end - start,
                plist,
                list,
                &mut recorder,
            )
        }
    }

    /// Fput_text_property of NAME's VALUE over [START, END), for callers
    /// that are not a Lisp primitive (its hooks the caller's).
    pub fn put_text_property(
        &mut self,
        start: usize,
        end: usize,
        name: PropertyName,
        value: Value,
    ) {
        let _ = self.add_text_properties_range(
            start,
            end,
            Value::list([name.value(), value]),
            PropertySetType::Replace,
            true,
        );
    }

    /// Fadd_text_properties of PROPS (pairs) over [START, END), for
    /// callers that are not a Lisp primitive.
    pub fn add_text_properties(
        &mut self,
        start: usize,
        end: usize,
        props: &[(PropertyName, Value)],
    ) {
        if props.is_empty() {
            return;
        }
        let plist = Value::list(
            props
                .iter()
                .flat_map(|(name, value)| [name.value(), *value]),
        );
        let _ = self.add_text_properties_range(start, end, plist, PropertySetType::Replace, true);
    }

    /// Fset_text_properties of PROPS (pairs) over [START, END), for
    /// callers that are not a Lisp primitive.
    pub fn set_text_properties(
        &mut self,
        start: usize,
        end: usize,
        props: &[(PropertyName, Value)],
    ) {
        let plist = Value::list(
            props
                .iter()
                .flat_map(|(name, value)| [name.value(), *value]),
        );
        let _ = self.set_text_properties_range(start, end, plist, true);
    }

    /// Fremove_list_of_text_properties of NAMES over [START, END), for
    /// callers that are not a Lisp primitive.
    pub fn remove_list_of_text_properties(
        &mut self,
        start: usize,
        end: usize,
        names: &[PropertyName],
    ) {
        let list = Value::list(names.iter().map(|name| name.value()));
        let _ = self.remove_text_properties_range(start, end, Value::Nil, list);
    }

    /// The intervals of [FROM, TO) as a string's (copy_intervals, from 0);
    /// none where the buffer has none there.
    pub(crate) fn copy_intervals(&self, from: usize, to: usize) -> Option<Intervals> {
        let stored = self.text.get().borrow();
        let intervals = stored.intervals.as_ref()?;
        if from >= to {
            return None;
        }
        intervals.copy(from, to - from).ok().flatten()
    }

    /// editfns.c:make_buffer_string_both's properties for [FROM, TO):
    /// its intervals, unless no property changes before TO
    /// (next-property-change) and the text at FROM has none.
    pub(crate) fn string_intervals(&self, from: usize, to: usize) -> Option<Intervals> {
        let stored = self.text.get().borrow();
        let tree = stored.intervals.as_ref()?;
        if from >= to {
            return None;
        }
        let first = tree.find(from);
        let plist = tree.plist(first);
        let changes = std::iter::successors(tree.next(first), |&i| tree.next(i))
            .take_while(|&i| tree.start(i) < to)
            .any(|i| !intervals::intervals_equal(plist, tree.plist(i)));
        if !changes && plist.is_nil() {
            return None;
        }
        self.copy_intervals(from, to)
    }

    fn invalidate_char_cache(&mut self) {
        self.text
            .get()
            .borrow_mut()
            .caches
            .char_cache
            .get_mut()
            .valid = false;
    }

    /// Character at position (1-based). None if out of range.
    pub fn char_at(&self, pos: usize) -> Option<char> {
        if pos < self.begv || pos >= self.zv {
            return None;
        }
        self.text_char_at(pos)
    }

    /// Fchar_after's FETCH_CHAR (CHAR_TO_BYTE (POS)) in a text whose
    /// characters are each one byte (Z == Z_BYTE), with none beyond
    /// Unicode: the byte at POS of the accessible text, None outside it;
    /// None for any other text.
    #[inline]
    pub(crate) fn ascii_char_at(&self, pos: usize) -> Option<Option<u8>> {
        let text = self.text.get().borrow();
        text.text
            .is_ascii()
            .then(|| (self.begv <= pos && pos < self.zv).then(|| text.text.byte(pos - 1)))
    }

    /// buffer.h FETCH_CHAR: the character at POS anywhere in the text,
    /// the restriction aside (BEG <= POS < Z).
    pub(crate) fn fetch_char(&self, pos: usize) -> Option<char> {
        if pos < 1 || pos > self.size_total() {
            return None;
        }
        self.text_char_at(pos)
    }

    fn text_char_at(&self, pos: usize) -> Option<char> {
        let index = pos - 1;
        let text = self.text.get().borrow();
        // An ASCII text's character is its byte, read in place as
        // FETCH_CHAR reads it, with no chunk decoded into the cache.
        if text.len_chars() == text.len_bytes() {
            return Some(char::from(text.text.byte(index)));
        }
        if let Some(ch) = text.caches.char_cache.borrow().character(index) {
            return Some(ch);
        }
        // A read away from the last one (`following-char' at each line's
        // start) decodes its character where it stands, as FETCH_CHAR does.
        {
            let mut cache = text.caches.char_cache.borrow_mut();
            let scanning = cache
                .last_single
                .is_some_and(|last| last.abs_diff(index) <= 1);
            cache.last_single = Some(index);
            if !scanning {
                drop(cache);
                // CHAR_TO_BYTE, which knows point's byte.
                let byte = if pos == self.pt {
                    self.pt_byte - 1
                } else {
                    text.char_to_byte(index)
                };
                return text.rest_at_byte(byte).chars().next();
            }
        }

        // A window of the half around INDEX, decoded once for the reads
        // near it (a scan's next characters or its previous ones).
        let (_, _, chunk_start) = text.chunk_at_char(index);
        let first = index.saturating_sub(CHAR_CACHE_BEHIND).max(chunk_start);
        let byte = text.char_to_byte(first);
        let mut cache = text.caches.char_cache.borrow_mut();
        cache.start = first;
        cache.chars.clear();
        cache
            .chars
            .extend(text.rest_at_byte(byte).chars().take(CHAR_CACHE_WINDOW));
        cache.valid = true;
        cache.character(index)
    }

    /// Character just after point.
    pub fn char_after(&self) -> Option<char> {
        self.char_at(self.pt)
    }

    /// Character just before point.
    pub fn char_before(&self) -> Option<char> {
        if self.pt <= self.begv {
            None
        } else {
            self.char_at(self.pt - 1)
        }
    }

    // ── Insertion ──

    /// Insert text at point and advance point past it, or answer
    /// buffer_overflow's error when the text would pass BUF_BYTES_MAX.
    pub fn insert(&mut self, s: &str) -> Result<(), BufferOverflow> {
        self.insert_text(
            s,
            InsertedProperties::PLAIN,
            false,
            &PropertyVariables::NONE,
        )
    }

    /// insert_1_both's make_gap for an insertion of BYTES bytes:
    /// buffer_overflow's error past BUF_BYTES_MAX, or
    /// `BufferError::MemoryFull' with the text's new size when
    /// enlarge_buffer_text cannot have it.
    pub(crate) fn try_reserve_insertion(&mut self, bytes: usize) -> Result<(), BufferError> {
        self.text.get().borrow_mut().text.try_reserve_gap(bytes)
    }

    /// `insert' with the properties PROPS gives the text and the
    /// variables VARS that its stickiness reads.
    pub(crate) fn insert_with(
        &mut self,
        s: &str,
        props: InsertedProperties<'_>,
        before_markers: bool,
        vars: &PropertyVariables,
    ) -> Result<(), BufferOverflow> {
        self.insert_text(s, props, before_markers, vars)
    }

    pub(crate) fn insert_before_markers(&mut self, s: &str) -> Result<(), BufferOverflow> {
        self.insert_text(s, InsertedProperties::PLAIN, true, &PropertyVariables::NONE)
    }

    /// intervals.c:offset_intervals for NCHARS characters inserted at
    /// POS, then graft_intervals_into_buffer of PROPS over them.
    fn adjust_intervals_for_insert(
        &mut self,
        pos: usize,
        nchars: usize,
        props: InsertedProperties<'_>,
        vars: &PropertyVariables,
    ) {
        if nchars == 0 {
            return;
        }
        if let Some(intervals) = &mut self.text.get().borrow_mut().intervals {
            let mut host = *vars;
            let _ = intervals.adjust_for_insertion(&mut host, pos, nchars);
        }
        self.graft_intervals(props, pos, nchars);
    }

    /// intervals.c:graft_intervals_into_buffer of PROPS over the LENGTH
    /// characters just inserted at POSITION.
    fn graft_intervals(&mut self, props: InsertedProperties<'_>, position: usize, length: usize) {
        match props {
            InsertedProperties::None { inherit } => {
                // Without inheritance, the new text's properties are
                // cleared out.
                if !inherit && self.text.get().borrow().intervals.is_some() && length > 0 {
                    let _ = self.set_text_properties_1(position, position + length, Value::Nil);
                }
            }
            InsertedProperties::Intervals { source, inherit } => {
                if self.size_total() == length {
                    // The inserted text is the whole buffer: a copy of the
                    // interval structure.
                    if let Ok(tree) = intervals::reproduce(source, 1) {
                        self.text.get().borrow_mut().intervals = Some(tree);
                    }
                    return;
                }
                let total = self.size_total();
                let mut stored = self.text.get().borrow_mut();
                let tree = stored
                    .intervals
                    .get_or_insert_with(|| Intervals::root(1, total + 1));
                let _ = intervals::graft_into(tree, source, position, inherit);
            }
            InsertedProperties::OwnText { from, current } => {
                let from = if current && position <= from {
                    from + length
                } else {
                    from
                };
                let copy = self.copy_intervals(from, from + length);
                let props = match &copy {
                    Some(source) => InsertedProperties::Intervals {
                        source,
                        inherit: false,
                    },
                    None => InsertedProperties::PLAIN,
                };
                self.graft_intervals(props, position, length);
            }
        }
    }

    fn insert_text(
        &mut self,
        s: &str,
        props: InsertedProperties<'_>,
        before_markers: bool,
        vars: &PropertyVariables,
    ) -> Result<(), BufferOverflow> {
        self.insert_inserted(Inserted::Text(s), props, before_markers, vars)
    }

    /// insdel.c's insert_from_gap_1 of BYTES into this unibyte buffer
    /// at point, their characters' text written straight into the gap,
    /// with no text properties.
    pub(crate) fn insert_raw_bytes(
        &mut self,
        bytes: &[u8],
        vars: &PropertyVariables,
    ) -> Result<(), BufferOverflow> {
        debug_assert!(!self.multibyte);
        let high = crate::lisp::primitives::high_byte_count(bytes);
        self.insert_inserted(
            Inserted::RawBytes(bytes, high),
            InsertedProperties::PLAIN,
            false,
            vars,
        )
    }

    fn insert_inserted(
        &mut self,
        inserted: Inserted<'_>,
        props: InsertedProperties<'_>,
        before_markers: bool,
        vars: &PropertyVariables,
    ) -> Result<(), BufferOverflow> {
        if inserted.is_empty() {
            return Ok(());
        }

        let insert_at = self.pt;
        let idx0 = self.pt - 1; // 0-based
        // The text keeps its length; what it grew by is the insertion's.
        let (before, before_bytes) = {
            let text = self.text.get().borrow();
            (text.len_chars(), text.len_bytes())
        };
        match inserted {
            Inserted::Text(s) => self.text.get().borrow_mut().insert(idx0, s),
            Inserted::RawBytes(bytes, high) => self
                .text
                .get()
                .borrow_mut()
                .insert_raw_bytes(idx0, bytes, high),
        }?;
        let (nchars, stored_bytes) = {
            let text = self.text.get().borrow();
            (text.len_chars() - before, text.len_bytes() - before_bytes)
        };
        self.invalidate_char_cache();
        self.record_insert(insert_at, nchars);

        // insert_1_both's adjust_point (nchars, nbytes): point past the
        // insertion, and ZV and ZV_BYTE grown by it.
        self.set_pt_both(self.pt + nchars, self.pt_byte + stored_bytes);
        self.zv += nchars;
        self.zv_byte += stored_bytes;

        match &mut self.mark {
            BufferMark::Position(mark) => {
                if let Some(mark) = mark
                    && *mark > insert_at
                {
                    *mark += nchars;
                }
            }
            BufferMark::Object { owner, .. } => {
                // A unibyte buffer's character is a byte, a multibyte
                // one's raw byte two.
                let nbytes = match inserted {
                    _ if !self.multibyte => nchars,
                    Inserted::Text(s) => {
                        crate::lisp::primitives::lisp_string_storage_byte_len(s, true, &[])
                    }
                    Inserted::RawBytes(bytes, high) => bytes.len() + high,
                };
                for marker in owner.markers() {
                    let position = marker.last_position();
                    if position > insert_at || (position == insert_at && marker.insertion_type()) {
                        marker.set_positions(position + nchars, marker.bytepos() + nbytes);
                    }
                }
            }
        }

        // Adjust overlays
        self.overlays.insert_gap(insert_at, nchars, before_markers);

        self.adjust_intervals_for_insert(insert_at, nchars, props, vars);
        self.adjust_extended_chars_for_insert(insert_at, nchars);

        modiff_incr(&mut self.text.get().borrow_mut().modiff, nchars);
        {
            let mut text = self.text.get().borrow_mut();
            text.chars_modiff = text.modiff;
        }
        self.log_edit(insert_at, insert_at, insert_at + nchars, true);
        Ok(())
    }

    /// Replace [FROM, TO) by TEXT of the same length in place, EXTENDED
    /// (offsets into TEXT) the side-table entries of its characters, as
    /// casefiddle.c and translate-region do: insdel.c's modify_text, the
    /// change recorded as one record_change unless NOUNDO, then the text.
    /// Text properties and markers are untouched.
    pub fn replace_region_in_place(
        &mut self,
        from: usize,
        to: usize,
        text: &str,
        extended: &[(usize, u32)],
        noundo: bool,
    ) -> Result<(), BufferOverflow> {
        if noundo {
            modiff_incr(&mut self.text.get().borrow_mut().modiff, to - from);
            {
                let mut text = self.text.get().borrow_mut();
                text.chars_modiff = text.modiff;
            }
        } else {
            self.modify_text(from, to);
            self.record_change(from, to - from);
        }
        self.replace_text_in_place(from, to, text, extended)?;
        Ok(())
    }

    /// insdel.c:modify_text's count of a change to [START, END), the first
    /// change since a save recorded before it.
    pub(crate) fn modify_text(&mut self, start: usize, end: usize) {
        // BUF_COMPUTE_UNCHANGED (current_buffer, start - 1, end).
        self.compute_unchanged(start as i64 - 1, end as i64);
        if !self.is_modified() {
            self.record_first_change();
        }
        modiff_incr(&mut self.text.get().borrow_mut().modiff, end - start);
        {
            let mut text = self.text.get().borrow_mut();
            text.chars_modiff = text.modiff;
        }
    }

    /// editfns.c:subst-char-in-region's modify_text under NOUNDO (a list
    /// of t, so no first change), which leaves a buffer unmodified when
    /// the count moved by one.
    pub(crate) fn modify_text_unrecorded(&mut self, start: usize, end: usize) {
        self.compute_unchanged(start as i64 - 1, end as i64);
        modiff_incr(&mut self.text.get().borrow_mut().modiff, end - start);
        {
            let mut text = self.text.get().borrow_mut();
            text.chars_modiff = text.modiff;
        }
        if self.text.get().borrow().save_modiff == self.text.get().borrow().modiff - 1 {
            {
                let mut text = self.text.get().borrow_mut();
                text.save_modiff = text.modiff;
            }
        }
        if self.autosave_modiff == self.text.get().borrow().modiff - 1 {
            self.autosave_modiff = self.text.get().borrow().modiff;
        }
    }

    /// undo.c:record_change: the LENGTH characters at BEG about to be
    /// replaced by as many, recorded as their deletion and an insertion.
    /// Their string (make_buffer_string, with its properties) is made
    /// before record_delete looks at the undo list, so a buffer without
    /// undo still allocates it, as casify_region's record_delete does.
    pub(crate) fn record_change(&mut self, beg: usize, length: usize) {
        let old = self.text_range_string(beg - 1, beg - 1 + length);
        let string = self.deleted_text_value(&old, beg, beg + length);
        if self.undo_recording_disabled() {
            return;
        }
        self.record_delete(beg, string, length);
        self.record_insert(beg, length);
    }

    /// editfns.c:Ftranspose_regions after prepare_to_modify_buffer, with
    /// START1 <= END1 <= START2 <= END2 and the regions not adjacent with
    /// one empty.  modify_text and record_change as GNU calls them in each
    /// case (both regions adjacent, separate regions of equal byte length,
    /// the second longer or shorter in bytes), each region's (and the
    /// text between's) intervals copied, the properties cleared where GNU
    /// clears them, the text rearranged where it stands and the copies
    /// grafted without inheritance where GNU grafts them; then
    /// transpose_markers (point and the mark included, overlays not)
    /// unless LEAVE_MARKERS.  GIVEN is the regions as the caller gave them
    /// (each in order, the two not swapped): GNU clears the properties of
    /// the span from the first's start to the second's end
    /// (validate_interval_range of STARTR1 and ENDR2, nothing when they
    /// are equal), or of each given region when they are equal in bytes.
    pub(crate) fn transpose_regions(
        &mut self,
        (start1, end1): (usize, usize),
        (start2, end2): (usize, usize),
        given: [(usize, usize); 2],
        leave_markers: bool,
    ) -> Result<(), BufferOverflow> {
        let (len1, len2, len_mid) = (end1 - start1, end2 - start2, start2 - end1);
        let byte = |position: usize| self.marker_byte_position(position);
        let (len1_byte, len2_byte) = (byte(end1) - byte(start1), byte(end2) - byte(start2));
        let piece = |from: usize, to: usize| {
            (
                self.text.get().borrow().string((from - 1)..(to - 1)),
                self.substring_extended_chars(from, to),
            )
        };
        let (text1, extended1) = piece(start1, end1);
        let (text_mid, extended_mid) = piece(end1, start2);
        let (text2, extended2) = piece(start2, end2);
        let mut text = String::with_capacity(text1.len() + text_mid.len() + text2.len());
        let mut extended = Vec::new();
        for (part, part_extended) in [
            (&text2, &extended2),
            (&text_mid, &extended_mid),
            (&text1, &extended1),
        ] {
            let offset = text.chars().count();
            text.push_str(part);
            extended.extend(part_extended.iter().map(|(at, code)| (offset + at, *code)));
        }
        let clear = |buffer: &mut Self, from: usize, to: usize| {
            if from != to {
                let _ = buffer.set_text_properties_1(from.min(to), from.max(to), Value::Nil);
            }
        };
        let [(given_start1, given_end1), (given_start2, given_end2)] = given;
        let graft =
            |buffer: &mut Self, tree: &Option<Intervals>, position: usize, length: usize| {
                let props = match tree {
                    Some(source) => InsertedProperties::Intervals {
                        source,
                        inherit: false,
                    },
                    None => InsertedProperties::PLAIN,
                };
                buffer.graft_intervals(props, position, length);
            };
        if end1 == start2 {
            self.modify_text(start1, end2);
            self.record_change(start1, len1 + len2);
            let tree1 = self.copy_intervals(start1, end1);
            let tree2 = self.copy_intervals(start2, end2);
            clear(self, given_start1, given_end2);
            self.replace_text_in_place(start1, end2, &text, &extended)?;
            graft(self, &tree1, start1 + len2, len1);
            graft(self, &tree2, start1, len2);
        } else if len1_byte == len2_byte {
            self.modify_text(start1, end2);
            self.record_change(start1, len1);
            self.record_change(start2, len2);
            let tree1 = self.copy_intervals(start1, end1);
            let tree2 = self.copy_intervals(start2, end2);
            clear(self, given_start1, given_end1);
            clear(self, given_start2, given_end2);
            self.replace_text_in_place(start1, end2, &text, &extended)?;
            // GNU's positions, which assume equal lengths in characters.
            graft(self, &tree1, start2, len1);
            graft(self, &tree2, start1, len2);
        } else {
            // The second region shorter: record_change before modify_text.
            if len1_byte < len2_byte {
                self.modify_text(start1, end2);
                self.record_change(start1, end2 - start1);
            } else {
                self.record_change(start1, end2 - start1);
                self.modify_text(start1, end2);
            }
            let tree1 = self.copy_intervals(start1, end1);
            let tree_mid = self.copy_intervals(end1, start2);
            let tree2 = self.copy_intervals(start2, end2);
            clear(self, given_start1, given_end2);
            self.replace_text_in_place(start1, end2, &text, &extended)?;
            graft(self, &tree1, end2 - len1, len1);
            graft(self, &tree_mid, start1 + len2, len_mid);
            graft(self, &tree2, start1, len2);
        }
        if !leave_markers {
            self.transpose_markers(start1, end1, start2, end2);
        }
        Ok(())
    }

    /// editfns.c:transpose_markers: point and each marker in a region
    /// moved by the other's length and the distance between them, those
    /// between by the difference of the lengths.
    fn transpose_markers(&mut self, start1: usize, end1: usize, start2: usize, end2: usize) {
        self.set_pt(transposed_position(self.pt, start1, end1, start2, end2));
        self.transpose_marker_positions(start1, end1, start2, end2);
    }

    fn transpose_marker_positions(
        &mut self,
        start1: usize,
        end1: usize,
        start2: usize,
        end2: usize,
    ) {
        let moved = |position| transposed_position(position, start1, end1, start2, end2);
        match &mut self.mark {
            BufferMark::Position(mark) => *mark = mark.map(moved),
            BufferMark::Object { owner, .. } => {
                for marker in owner.markers() {
                    let position = moved(marker.last_position());
                    marker.set_positions(position, self.marker_byte_position(position));
                }
            }
        }
    }

    /// casefiddle.c:casify_region's record_delete of [FROM, TO) as
    /// make_buffer_string makes it, before the text is cased: the string
    /// made even in a buffer without undo, as in record_change.
    pub(crate) fn record_casing_deletion(&mut self, from: usize, to: usize) {
        let old = self.text_range_string(from - 1, to - 1);
        let string = self.deleted_text_value(&old, from, to);
        if self.undo_recording_disabled() {
            return;
        }
        self.record_delete(from, string, to - from);
    }

    /// casefiddle.c:casify_region's record_insert of the LENGTH characters
    /// the casing left at FROM.
    pub(crate) fn record_casing_insertion(&mut self, from: usize, length: usize) {
        self.record_insert(from, length);
    }

    /// coding.c:decode_coding into a buffer: the first change recorded
    /// while the buffer is unmodified, then `buffer-undo-list' t while
    /// the decoder inserts and puts its `charset' runs; the list it had.
    pub(crate) fn suspend_undo_for_decoding(&mut self) -> Value {
        if !self.is_modified() {
            self.record_first_change();
        }
        std::mem::replace(&mut self.undo_list, Value::T)
    }

    /// The end of decode_coding: LIST back, and record_insert of the
    /// PRODUCED characters at FROM (coding->produced_char, a character
    /// decoded into a unibyte buffer counted once).
    pub(crate) fn resume_undo_after_decoding(&mut self, list: Value, from: usize, produced: usize) {
        self.undo_list = list;
        self.record_insert(from, produced);
    }

    /// insdel.c:replace_range_2 without MARKERS, as
    /// do_casify_multibyte_region calls it: the character at FROM replaced
    /// by TEXT (EXTENDED its side table) where it stands, unrecorded.
    /// Markers and overlays keep their character positions (marker byte
    /// positions follow the new text), the intervals are offset at FROM
    /// (offset_intervals), point moves as a marker would, and the change
    /// counts as the characters deleted and inserted.
    pub(crate) fn replace_char_unrecorded(
        &mut self,
        from: usize,
        text: &str,
        extended: &[(usize, u32)],
        vars: &PropertyVariables,
    ) -> Result<(), BufferOverflow> {
        let inschars = text.chars().count();
        let to = from + 1;
        self.text.get().borrow_mut().remove(from - 1..to - 1);
        self.text.get().borrow_mut().insert(from - 1, text)?;
        self.invalidate_char_cache();
        self.adjust_extended_chars_for_delete(from, to);
        self.adjust_extended_chars_for_insert(from, inschars);
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .extend(extended.iter().map(|(offset, code)| (from + offset, *code)));
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .sort_unstable_by_key(|(position, _)| *position);
        self.zv = self.zv + inschars - 1;
        self.offset_intervals(from, inschars as isize - 1, vars);
        if from < self.pt && inschars != 1 {
            self.pt = self.pt + inschars - 1;
        }
        self.refresh_position_bytes();
        self.refresh_marker_byte_positions();
        modiff_incr(&mut self.text.get().borrow_mut().modiff, 1 + inschars);
        {
            let mut text = self.text.get().borrow_mut();
            text.chars_modiff = text.modiff;
        }
        self.log_edit(from, to, from + inschars, true);
        Ok(())
    }

    /// [FROM, TO) replaced by TEXT of the same length where it stands,
    /// unrecorded and uncounted.
    pub(crate) fn replace_text_in_place(
        &mut self,
        from: usize,
        to: usize,
        text: &str,
        extended: &[(usize, u32)],
    ) -> Result<(), BufferOverflow> {
        self.text.get().borrow_mut().remove(from - 1..to - 1);
        self.text.get().borrow_mut().insert(from - 1, text)?;
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .retain(|(position, _)| *position < from || *position >= to);
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .extend(extended.iter().map(|(offset, code)| (from + offset, *code)));
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .sort_unstable_by_key(|(position, _)| *position);
        self.invalidate_char_cache();
        self.refresh_position_bytes();
        self.refresh_marker_byte_positions();
        self.log_edit(from, to, to, true);
        Ok(())
    }

    /// insdel.c:replace_range's buffer change: [FROM, TO) replaced by
    /// TEXT (EXTENDED its side table, offsets into TEXT), clamped to the
    /// accessible region, without the change hooks or text properties
    /// (the caller grafts the new text's).  The undo list records the
    /// insertion first, then the deletion, so undoing deletes after it
    /// reinserts; with MARKERS, markers inside the old text move to FROM
    /// and those at or after TO shift (adjust_markers_for_replace), and
    /// overlays take the insertion as if made before markers at TO, then
    /// the deletion.  Point moves as a marker would.  Like GNU's
    /// replace_range it answers nothing but buffer_overflow's error,
    /// past BUF_BYTES_MAX; the caller has FROM clamped as it clamps it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn replace_range(
        &mut self,
        from: usize,
        to: usize,
        text: &str,
        extended: &[(usize, u32)],
        markers: bool,
        props: InsertedProperties<'_>,
        vars: &PropertyVariables,
    ) -> Result<(), BufferOverflow> {
        let from = from.max(self.begv);
        let to = to.min(self.zv).max(from);
        let nchars_del = to - from;
        let inschars = text.chars().count();
        if nchars_del == 0 && inschars == 0 {
            return Ok(());
        }
        let from0 = from - 1;
        let old_pt = self.pt;
        let deleted = self.text_range_string(from0, to - 1);
        // The insertion is recorded first, so that undoing reinserts the
        // deletion before it deletes the insertion; both whenever undo is
        // kept, either of them empty.
        if !self.undo_recording_disabled() {
            let string = self.deleted_text_value(&deleted, from, to);
            self.record_insert(from + nchars_del, inschars);
            self.record_delete(from, string, nchars_del);
        }
        let from_byte = self.marker_byte_position(from);
        let to_byte = self.marker_byte_position(to);
        if nchars_del > 0 {
            self.text
                .get()
                .borrow_mut()
                .remove_text(from0..to - 1, &deleted);
        }
        if inschars > 0 {
            self.text.get().borrow_mut().insert(from0, text)?;
        }
        self.invalidate_char_cache();
        let new_bytes =
            crate::lisp::primitives::lisp_string_storage_byte_len(text, self.multibyte, extended);
        let shift = |position: usize| position + inschars - nchars_del;
        if markers {
            match &mut self.mark {
                BufferMark::Position(mark) => {
                    if let Some(mark) = mark {
                        if *mark >= to {
                            *mark = shift(*mark);
                        } else if *mark > from {
                            *mark = from;
                        }
                    }
                }
                BufferMark::Object { owner, .. } => {
                    for marker in owner.markers() {
                        let position = marker.last_position();
                        if position >= to {
                            marker.set_positions(
                                shift(position),
                                marker.bytepos() + new_bytes - (to_byte - from_byte),
                            );
                        } else if position > from {
                            marker.set_positions(from, from_byte);
                        }
                    }
                }
            }
        }
        if from < old_pt {
            self.pt = from + inschars + old_pt - old_pt.min(to);
        }
        self.overlays.insert_gap(to, inschars, true);
        if nchars_del > 0 {
            self.overlays
                .delete_gap_with(from, nchars_del, vars.aliases);
        }
        self.adjust_extended_chars_for_delete(from, to);
        self.adjust_extended_chars_for_insert(from, inschars);
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .extend(extended.iter().map(|(offset, code)| (from + offset, *code)));
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .sort_unstable_by_key(|(position, _)| *position);
        // insdel.c:replace_range: offset_intervals by the change in length
        // at FROM, then graft_intervals_into_buffer of the new text's.
        self.offset_intervals(from, inschars as isize - nchars_del as isize, vars);
        self.graft_intervals(props, from, inschars);
        self.zv = self.zv + inschars - nchars_del;
        self.refresh_position_bytes();
        self.refresh_marker_byte_positions();
        modiff_incr(
            &mut self.text.get().borrow_mut().modiff,
            nchars_del + inschars,
        );
        {
            let mut text = self.text.get().borrow_mut();
            text.chars_modiff = text.modiff;
        }
        self.log_edit(from, to, from + inschars, true);
        Ok(())
    }

    /// Insert a single character at point.
    pub fn insert_char(&mut self, c: char) -> Result<(), BufferOverflow> {
        let mut buf = [0u8; 4];
        let s = c.encode_utf8(&mut buf);
        self.insert(s)
    }

    // ── Deletion ──

    /// Delete characters in the range [from, to) (1-based). Returns deleted text.
    pub fn delete_region(&mut self, from: usize, to: usize) -> Result<String, BufferError> {
        self.delete_region_1(from, to, true, Value::Nil)
            .map(Option::unwrap_or_default)
    }

    /// `delete_region' (the text when RET_STRING) as del_range_1 makes it
    /// for a Lisp caller, ALIASES being `char-property-alias-alist', which
    /// evaporate_overlays' Foverlay_get reads.
    pub(crate) fn delete_region_aliased(
        &mut self,
        from: usize,
        to: usize,
        ret_string: bool,
        aliases: Value,
    ) -> Result<Option<String>, BufferError> {
        self.delete_region_1(from, to, ret_string, aliases)
    }

    /// `delete_region' for a caller that has no use for the deleted text,
    /// which is then read only for the undo list (del_range_1 without
    /// RET_STRING).
    pub fn delete_region_unreturned(&mut self, from: usize, to: usize) -> Result<(), BufferError> {
        self.delete_region_1(from, to, false, Value::Nil).map(drop)
    }

    /// decode_eol's deletions of the characters at POSITIONS (each one
    /// where the text stands when its turn comes, ascending), del_range_2
    /// one at a time with no undo record: the text, point, the mark and
    /// the markers, the overlays, the intervals and the side table end as
    /// those deletions leave them, and the modification counts go up by one
    /// a character.  Each deleted character is a single byte (a CR).
    pub(crate) fn delete_chars_each(&mut self, positions: &[usize]) {
        let Some(&first) = positions.first() else {
            return;
        };
        let n = positions.len();
        // Where each character is before any of them goes.
        let original: Vec<usize> = positions
            .iter()
            .enumerate()
            .map(|(index, &position)| position + index)
            .collect();
        let last = original[n - 1];
        let before = |position: usize| original.partition_point(|&deleted| deleted < position);
        let kept = {
            let region = self.buffer_substring(first, last + 1).unwrap_or_default();
            let mut kept = String::with_capacity(region.len());
            let mut deleted = original.iter().copied().peekable();
            // The position of the character at byte AT, and the bytes up
            // to COPIED done.
            let mut position = first;
            let mut copied = 0;
            for (at, &byte) in region.as_bytes().iter().enumerate() {
                if byte == b'\r' && deleted.peek() == Some(&position) {
                    deleted.next();
                    kept.push_str(&region[copied..at]);
                    copied = at + 1;
                }
                position += usize::from((byte as i8) >= -0x40);
            }
            debug_assert!(deleted.peek().is_none(), "decode_eol deletes only CRs");
            kept.push_str(&region[copied..]);
            kept
        };
        self.text.get().borrow_mut().remove(first - 1..last);
        // The kept text is shorter than the removed, whose bytes the gap
        // now holds: no growth.
        self.text
            .get()
            .borrow_mut()
            .insert(first - 1, &kept)
            .expect("the gap holds the kept text");
        self.invalidate_char_cache();
        self.pt -= before(self.pt);
        match &mut self.mark {
            BufferMark::Position(mark) => {
                if let Some(mark) = mark {
                    *mark -= before(*mark);
                }
            }
            BufferMark::Object { owner, .. } => {
                for marker in owner.markers() {
                    let position = marker.last_position();
                    let moved = before(position);
                    if moved > 0 {
                        marker.set_positions(position - moved, marker.bytepos() - moved);
                    }
                }
            }
        }
        if !self.overlays.is_empty() {
            for &position in positions {
                self.overlays.delete_gap(position, 1);
            }
        }
        {
            let mut stored = self.text.get().borrow_mut();
            if let Some(intervals) = &mut stored.intervals
                && !intervals.adjust_for_deletions(&original)
            {
                stored.intervals = None;
            }
        }
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .iter_mut()
            .for_each(|(position, _)| *position -= before(*position));
        self.zv -= n;
        self.refresh_position_bytes();
        {
            let mut text = self.text.get().borrow_mut();
            for _ in 0..n {
                modiff_incr(&mut text.modiff, 1);
            }
            text.chars_modiff = text.modiff;
        }
        self.log_edit(first, last + 1, last + 1 - n, true);
    }

    fn delete_region_1(
        &mut self,
        from: usize,
        to: usize,
        ret_string: bool,
        aliases: Value,
    ) -> Result<Option<String>, BufferError> {
        let from = from.max(self.begv);
        let to = to.min(self.zv);
        if from >= to {
            return Ok(ret_string.then(String::new));
        }

        let from0 = from - 1;
        let to0 = to - 1;

        let nchars = to - from;
        // Grab text for undo before deleting, with the byte offsets of its
        // ends in the same walk.
        let (deleted, from_stored, to_stored) = if ret_string {
            let (deleted, from_stored, to_stored) = self.text_range_with_bytes(from0, to0);
            if !self.undo_recording_disabled() {
                let string = self.deleted_text_value(&deleted, from, to);
                self.record_delete(from, string, nchars);
            }
            (Some(deleted), from_stored, to_stored)
        } else if !self.undo_recording_disabled() {
            // The undo record's string made from the buffer's own bytes:
            // a range on one side of the gap is read in place.
            let (string, from_stored, to_stored) = self.deleted_text_value_in_place(from0, to0);
            self.record_delete(from, string, nchars);
            (None, from_stored, to_stored)
        } else {
            (
                None,
                self.text.get().borrow().char_to_byte(from0),
                self.text.get().borrow().char_to_byte(to0),
            )
        };

        let from_byte = self.byte_position_at_stored(from, from_stored);
        let to_byte = self.byte_position_at_stored(to, to_stored);
        match &deleted {
            Some(deleted) => self
                .text
                .get()
                .borrow_mut()
                .remove_text(from0..to0, deleted),
            None => self.text.get().borrow_mut().remove(from0..to0),
        }
        self.invalidate_char_cache();

        // del_range_2's adjustment of point: back over the deletion after
        // it, to FROM within it.
        let stored_bytes = to_stored - from_stored;
        if self.pt > to {
            self.set_pt_both(self.pt - nchars, self.pt_byte - stored_bytes);
        } else if self.pt > from {
            self.set_pt_both(from, from_stored + 1);
        }

        match &mut self.mark {
            BufferMark::Position(mark) => {
                if let Some(mark) = mark {
                    *mark = if *mark > to {
                        *mark - nchars
                    } else {
                        (*mark).min(from)
                    };
                }
            }
            BufferMark::Object { owner, .. } => {
                for marker in owner.markers() {
                    let position = marker.last_position();
                    if position > to {
                        marker.set_positions(
                            position - nchars,
                            marker.bytepos() - (to_byte - from_byte),
                        );
                    } else if position > from {
                        marker.set_positions(from, from_byte);
                    }
                }
            }
        }

        // Adjust overlays and evaporate empty ones
        self.overlays
            .delete_gap_with(from, to.saturating_sub(from), aliases);
        self.offset_intervals(from, -(nchars as isize), &PropertyVariables::NONE);
        self.adjust_extended_chars_for_delete(from, to);

        // Shrink accessible region
        self.zv -= nchars;
        self.zv_byte -= stored_bytes;

        modiff_incr(&mut self.text.get().borrow_mut().modiff, nchars);
        {
            let mut text = self.text.get().borrow_mut();
            text.chars_modiff = text.modiff;
        }
        self.log_edit(from, to, from, true);
        Ok(deleted)
    }

    /// Delete n characters forward from point (like Emacs delete-char).
    pub fn delete_char(&mut self, n: isize) -> Result<String, BufferError> {
        if n >= 0 {
            let to = self.pt + n as usize;
            if to > self.zv {
                return Err(BufferError::EndOfBuffer);
            }
            self.delete_region(self.pt, to)
        } else {
            let count = (-n) as usize;
            if self.pt < self.begv + count {
                return Err(BufferError::BeginningOfBuffer);
            }
            let from = self.pt - count;
            self.delete_region(from, self.pt)
        }
    }

    // ── Narrowing ──

    /// Restrict the accessible portion of the buffer.
    pub fn narrow_to_region(&mut self, start: usize, end: usize) {
        let lower = start.min(end);
        let upper = start.max(end);
        let start = lower.max(1).min(self.text.get().borrow().len_chars() + 1);
        let end = upper
            .max(start)
            .min(self.text.get().borrow().len_chars() + 1);
        self.set_bounds(start, end);
        // Clamp point into the new region
        self.clamp_point();
        self.note_positions_moved();
    }

    /// Remove narrowing.
    pub fn widen(&mut self) {
        let (z, z_byte) = {
            let text = self.text.get().borrow();
            (text.len_chars() + 1, text.len_bytes() + 1)
        };
        (self.begv, self.begv_byte) = (1, 1);
        (self.zv, self.zv_byte) = (z, z_byte);
        self.note_positions_moved();
    }

    /// Fnarrow_to_region's move of point into the bounds, with its byte
    /// position.
    fn clamp_point(&mut self) {
        if self.pt < self.begv {
            self.set_pt_both(self.begv, self.begv_byte);
        } else if self.pt > self.zv {
            self.set_pt_both(self.zv, self.zv_byte);
        }
    }

    pub fn restore_restriction(&mut self, start: usize, end: usize) {
        let lower = start.min(end);
        let upper = start.max(end);
        let begv = lower.max(1).min(self.text.get().borrow().len_chars() + 1);
        let zv = upper
            .max(begv)
            .min(self.text.get().borrow().len_chars() + 1);
        self.set_bounds(begv, zv);
        self.clamp_point();
        // GNU narrowing moves point, but does not move markers outside it.
        self.note_positions_moved();
    }

    // ── Modification state ──

    pub fn is_modified(&self) -> bool {
        self.text.get().borrow().save_modiff < self.text.get().borrow().modiff
    }

    pub fn set_unmodified(&mut self) {
        {
            let mut text = self.text.get().borrow_mut();
            text.save_modiff = text.modiff;
        }
    }

    pub fn visited_file_modtime(&self) -> VisitedModtime {
        self.visited_file_modtime
    }

    pub fn set_visited_file_modtime(&mut self, modtime: VisitedModtime) {
        self.visited_file_modtime = modtime;
    }

    /// COUNT one-byte insertions or deletions that record nothing and run
    /// no hooks, as Fset_buffer_multibyte's insert_1_both and del_range_2
    /// change an eight-bit character's form: MODIFF advanced by
    /// `modiff_incr (&MODIFF, 1)' for each, and CHARS_MODIFF = MODIFF.
    pub(crate) fn count_unrecorded_byte_edits(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        let mut text = self.text.get().borrow_mut();
        for _ in 0..count {
            modiff_incr(&mut text.modiff, 1);
        }
        text.chars_modiff = text.modiff;
    }

    /// Frestore_buffer_modified_p's non-nil FLAG: when SAVE_MODIFF >=
    /// MODIFF, SAVE_MODIFF = modiff_incr (&MODIFF, 1).
    pub fn set_modified(&mut self) {
        if self.text.get().borrow().save_modiff >= self.text.get().borrow().modiff {
            {
                let mut text = self.text.get().borrow_mut();
                text.save_modiff = text.modiff;
            }
            modiff_incr(&mut self.text.get().borrow_mut().modiff, 1);
        }
    }

    /// Fbuffer_modified_p's `autosaved': modified, and auto-saved since.
    pub fn is_autosaved(&self) -> bool {
        self.is_modified() && self.autosave_modiff == self.text.get().borrow().modiff
    }

    /// Frecent_auto_save_p: auto-saved since last read or saved.
    pub fn recent_auto_save_p(&self) -> bool {
        self.text.get().borrow().save_modiff < self.autosave_modiff
    }

    /// BUF_AUTOSAVE_MODIFF = MODIFF.
    pub fn set_autosaved(&mut self) {
        self.autosave_modiff = self.text.get().borrow().modiff;
    }

    /// BUF_AUTOSAVE_MODIFF = COUNT, a count of the text this buffer
    /// shares as an indirect family's base.
    pub(crate) fn set_autosave_modiff(&mut self, count: ModCount) {
        self.autosave_modiff = count;
    }

    /// The counts of struct buffer_text: MODIFF, CHARS_MODIFF and
    /// SAVE_MODIFF, which an indirect buffer shares with its base.
    pub(crate) fn text_counters(&self) -> [ModCount; 3] {
        [
            self.text.get().borrow().modiff,
            self.text.get().borrow().chars_modiff,
            self.text.get().borrow().save_modiff,
        ]
    }

    pub(crate) fn set_text_counters(&mut self, [modiff, chars_modiff, save_modiff]: [ModCount; 3]) {
        self.text.get().borrow_mut().modiff = modiff;
        self.text.get().borrow_mut().chars_modiff = chars_modiff;
        self.text.get().borrow_mut().save_modiff = save_modiff;
    }

    /// Fdo_auto_save's test: changed since the last real save and since
    /// the last auto-save.
    pub(crate) fn changed_since_saves(&self) -> bool {
        self.text.get().borrow().save_modiff < self.text.get().borrow().modiff
            && self.autosave_modiff < self.text.get().borrow().modiff
    }

    // ── Undo (undo.c) ──

    /// buffer.h's last_window_start (window.c reads and sets it).
    pub(crate) fn last_window_start(&self) -> usize {
        self.last_window_start
    }

    pub(crate) fn set_last_window_start(&mut self, start: usize) {
        self.last_window_start = start;
    }

    /// BVAR (b, filename): nil or the visited file's name, the string
    /// stored.
    pub(crate) fn file_name(&self) -> Value {
        self.file
    }

    /// bset_filename.
    pub(crate) fn set_file_name(&mut self, name: Value) {
        self.file = name;
    }

    /// The visited file's name as text, for a host path or a comparison
    /// by name; None when the buffer visits no file.
    pub(crate) fn file_name_text(&self) -> Option<String> {
        crate::lisp::primitives::string_text(&self.file).ok()
    }

    /// Whether BVAR (b, filename) is non-nil.
    pub(crate) fn visits_file(&self) -> bool {
        !self.file.is_nil()
    }

    /// BVAR (b, file_truename).
    pub(crate) fn file_truename(&self) -> Value {
        self.file_truename
    }

    /// bset_file_truename.
    pub(crate) fn set_file_truename(&mut self, name: Value) {
        self.file_truename = name;
    }

    /// The visited file's truename as text.
    pub(crate) fn file_truename_text(&self) -> Option<String> {
        crate::lisp::primitives::string_text(&self.file_truename).ok()
    }

    /// BVAR (b, last_selected_window).
    pub(crate) fn last_selected_window(&self) -> Value {
        self.last_selected_window
    }

    /// bset_last_selected_window.
    pub(crate) fn set_last_selected_window(&mut self, window: Value) {
        self.last_selected_window = window;
    }

    /// BVAR (b, keymap): Fcurrent_local_map's value.
    pub(crate) fn keymap(&self) -> Value {
        self.keymap
    }

    /// bset_keymap: Fuse_local_map, reset_buffer_local_variables and
    /// clone_per_buffer_values store it.
    pub(crate) fn set_keymap(&mut self, keymap: Value) {
        self.keymap = keymap;
    }

    /// BVAR (b, undo_list).
    pub fn undo_list(&self) -> Value {
        self.undo_list
    }

    /// bset_undo_list: `buffer-undo-list' set, bound or restored.
    pub fn set_undo_list(&mut self, list: Value) {
        self.undo_list = list;
    }

    /// Whether `buffer-undo-list' is t, which each record_* function and
    /// insdel.c's run_undoable_change test first.
    pub fn undo_recording_disabled(&self) -> bool {
        matches!(self.undo_list.kind(), Kind::T)
    }

    /// buffer.c:Fbuffer_enable_undo: a list of t becomes nil.
    pub fn enable_undo(&mut self) {
        if self.undo_recording_disabled() {
            self.undo_list = Value::Nil;
        }
    }

    /// Fcons ENTRY onto the list, as each bset_undo_list of undo.c does.
    fn push_undo(&mut self, entry: Value) {
        self.undo_list = Value::cons(entry, self.undo_list);
    }

    /// keyboard.c's `point_before_last_command_or_undo' for this buffer:
    /// Some only while `buffer_before_last_command_or_undo' is this one.
    pub(crate) fn set_point_before_last_command_or_undo(&mut self, point: Option<usize>) {
        self.point_before_last_command_or_undo = point;
    }

    /// The value of `undo-inhibit-record-point' as the interpreter stores
    /// it.
    pub(crate) fn set_undo_inhibit_record_point(&mut self, inhibit: bool) {
        self.undo_inhibit_record_point = inhibit;
    }

    /// undo.c:record_point: a change after a boundary (or into an empty
    /// list) records where point stood before the last command or
    /// `undo-boundary', when that was in this buffer and is not BEG; the
    /// first change since the buffer was saved records its (t . TIME)
    /// first, the boundary test made before it.  Under
    /// `undo-inhibit-record-point' it records neither.
    fn record_point(&mut self, beg: usize) {
        if self.undo_inhibit_record_point {
            return;
        }
        let at_boundary = self
            .undo_list
            .cons_values()
            .is_none_or(|(head, _)| head.is_nil());
        if !self.is_modified() {
            self.record_first_change();
        }
        if at_boundary
            && let Some(point) = self.point_before_last_command_or_undo
            && point != beg
        {
            self.push_undo(Value::Integer(point as i64));
        }
    }

    /// undo.c:record_insert: LENGTH characters inserted at BEG, merged
    /// into the newest record when that is an insertion ending at BEG
    /// (its END changed in place, as Lisp holding the list sees it).
    fn record_insert(&mut self, beg: usize, length: usize) {
        if self.undo_recording_disabled() {
            return;
        }
        self.record_point(beg);
        let list = self.undo_list;
        if let Some((head, _)) = list.cons_values()
            && let Some((start, end)) = head.cons_cells()
            && start.get().fixnum().is_some()
            && end.get().fixnum() == Some(beg as i64)
        {
            end.set(Value::Integer((beg + length) as i64));
            return;
        }
        self.push_undo(Value::cons(
            Value::Integer(beg as i64),
            Value::Integer((beg + length) as i64),
        ));
    }

    /// undo.c:record_delete: STRING, the CHARS characters about to be
    /// deleted at BEG with their properties (insdel.c's
    /// `make_buffer_string (from, to, true)'), at -BEG when point is at
    /// their end.
    fn record_delete(&mut self, beg: usize, string: Value, chars: usize) {
        if self.undo_recording_disabled() {
            return;
        }
        self.record_point(beg);
        let position = if self.pt == beg + chars {
            -(beg as i64)
        } else {
            beg as i64
        };
        self.push_undo(Value::cons(string, Value::Integer(position)));
    }

    /// The text of [FROM, TO) as record_delete records it: a string of
    /// this buffer's multibyteness with the text's properties.
    /// `deleted_text_value' of 0-based characters FROM0..TO0, with the
    /// byte offsets of their ends: the text read where the buffer holds
    /// it, copied only when the range spans the gap.
    fn deleted_text_value_in_place(&self, from0: usize, to0: usize) -> (Value, usize, usize) {
        let text = self.text.get().borrow();
        let to0 = to0.min(text.len_chars()).max(from0);
        let start = text.char_to_byte(from0);
        let end = if self.text_is_ascii() {
            to0
        } else {
            text.text
                .char_to_byte_near(to0, std::iter::once((from0, start)))
        };
        let (before, after) = text.text.range_halves(start..end);
        let value = if after.is_empty() {
            self.deleted_text_value(before, from0 + 1, to0 + 1)
        } else if before.is_empty() {
            self.deleted_text_value(after, from0 + 1, to0 + 1)
        } else {
            self.deleted_text_value(&[before, after].concat(), from0 + 1, to0 + 1)
        };
        (value, start, end)
    }

    fn deleted_text_value(&self, text: &str, from: usize, to: usize) -> Value {
        Value::StringObject(crate::lisp::types::StringObjectRef::from_text_ref(
            text,
            crate::lisp::types::string_data::StringProperties::new(self.string_intervals(from, to)),
            self.multibyte,
            &self.substring_extended_chars(from, to),
        ))
    }

    /// undo.c:record_marker_adjustments' (MARKER . ADJUSTMENT) entries for
    /// the deletion just recorded, under it as record_delete leaves them:
    /// `primitive-undo' reads them right after the deletion.
    pub(crate) fn record_marker_adjustments(
        &mut self,
        adjustments: impl IntoIterator<Item = Value>,
    ) {
        if self.undo_recording_disabled() {
            return;
        }
        let list = self.undo_list;
        let Some((_, rest)) = list.cons_cells() else {
            return;
        };
        let spliced = adjustments
            .into_iter()
            .fold(rest.get(), |tail, adjustment| Value::cons(adjustment, tail));
        rest.set(spliced);
    }

    /// undo.c:record_first_change: (t . TIME), TIME the visited file's
    /// modtime, which `primitive-undo' compares with `visited-file-modtime'.
    fn record_first_change(&mut self) {
        if self.undo_recording_disabled() {
            return;
        }
        self.push_undo(undo_first_change_marker(self.visited_file_modtime.stamp));
    }

    /// undo.c:Fundo_boundary's change to the list, for a list that is not
    /// t: nil consed on unless its car is nil already.  Err with the list
    /// when it is not one, whose car Fcar refuses.
    pub fn undo_boundary(&mut self) -> Result<(), Value> {
        match self.undo_list.cons_values() {
            Some((head, _)) if !head.is_nil() => self.push_undo(Value::Nil),
            Some(_) => {}
            None if self.undo_list.is_nil() => {}
            None => return Err(self.undo_list),
        }
        Ok(())
    }

    /// Release editing storage when the buffer dies, even if Lisp still
    /// retains the buffer object.  GNU Fkill_buffer clears undo, intervals
    /// and overlays and frees text; file slots remain readable afterwards.
    pub(crate) fn release_killed_storage(&mut self, object: BufferRef) {
        self.killed_size = self.size_total();
        self.killed_bounds = (self.point_min(), self.point_max());
        // free_buffer_text: the dead buffer leaves its text, which an
        // indirect buffer's base keeps; the counts stay readable.
        let (modiff, chars_modiff, save_modiff) = {
            let text = self.text.get().borrow();
            (text.modiff, text.chars_modiff, text.save_modiff)
        };
        *object.own_text.borrow_mut() = BufferText {
            modiff,
            chars_modiff,
            save_modiff,
            ..BufferText::default()
        };
        self.text = TextSlot::object(object);
        self.position_markers = None;
        self.positions_away = false;
        self.undo_list = Value::Nil;
        self.point_before_last_command_or_undo = None;
        self.text_conversion_style = Value::Nil;
        self.text_conversion_style_is_local = false;
        self.overlays.clear();
        // Fkill_buffer detaches only markers whose buffer is dying. Its
        // mark can have been moved into another buffer and must survive there.
        self.mark_active = Value::Nil;
        self.mark = BufferMark::Position(None);
        self.set_pt_both(1, 1);
        (self.begv, self.begv_byte) = (1, 1);
        (self.zv, self.zv_byte) = (1, 1);
        // Fkill_buffer: `bset_last_name (b, BVAR (b, name));
        // bset_name (b, Qnil)'.
        self.last_name = self.name;
        self.name = Value::Nil;
    }

    /// The fields `dump_buffer' writes, copied out of this buffer.
    pub(crate) fn image_parts(&self) -> BufferImage {
        BufferImage {
            name: self.name,
            text: self.text.get().borrow().whole_string(),
            pt: self.pt,
            mark: self.mark(),
            mark_active: self.mark_active,
            modiff: self.text.get().borrow().modiff,
            chars_modiff: self.text.get().borrow().chars_modiff,
            save_modiff: self.text.get().borrow().save_modiff,
            autosave_modiff: self.autosave_modiff,
            begv: self.begv,
            zv: self.zv,
            file: self.file,
            file_truename: self.file_truename,
            visited_file_modtime: self.visited_file_modtime,
            undo_list: self.undo_list,
            keymap: self.keymap,
            intervals: self.text.get().borrow().intervals.clone(),
            extended_chars: self.text.get().borrow().extended_chars.clone(),
            inhibit_hooks: self.inhibit_hooks,
            text_conversion_style: self.text_conversion_style,
            text_conversion_style_is_local: self.text_conversion_style_is_local,
            multibyte: self.multibyte,
        }
    }

    /// A buffer from the fields an image holds: `dump_buffer' cleared
    /// `last_name' before writing, the overlays were refused, and the
    /// character cache is rebuilt on demand.  Its text is made whole, a
    /// growth that answers buffer_overflow's error past BUF_BYTES_MAX.
    pub(crate) fn from_image_parts(parts: BufferImage) -> Result<Self, BufferOverflow> {
        let mut buffer = Buffer {
            name: parts.name,
            last_name: Value::Nil,
            text: TextSlot::pending(BufferText {
                modiff: parts.modiff,
                chars_modiff: parts.chars_modiff,
                save_modiff: parts.save_modiff,
                intervals: parts.intervals,
                extended_chars: parts.extended_chars,
                ..BufferText::from_str(&parts.text)?
            }),
            position_markers: None,
            positions_away: false,
            killed_size: 0,
            killed_bounds: (1, 1),
            killed_locals: None,
            pt: parts.pt,
            pt_byte: 1,
            mark: BufferMark::Position(parts.mark),
            mark_active: parts.mark_active,
            autosave_modiff: parts.autosave_modiff,
            auto_save_failure_time: 0,
            begv: parts.begv,
            zv: parts.zv,
            begv_byte: 1,
            zv_byte: 1,
            file: parts.file,
            file_truename: parts.file_truename,
            visited_file_modtime: parts.visited_file_modtime,
            undo_list: parts.undo_list,
            keymap: parts.keymap,
            point_before_last_command_or_undo: None,
            undo_inhibit_record_point: false,
            last_window_start: 1,
            last_selected_window: Value::Nil,
            overlays: crate::overlay::OverlayTree::default(),
            inhibit_hooks: parts.inhibit_hooks,
            text_conversion_style: parts.text_conversion_style,
            text_conversion_style_is_local: parts.text_conversion_style_is_local,
            multibyte: parts.multibyte,
            clip_changed: false,
            // Fget_buffer_create and reset_buffer: a new buffer's first
            // redisplay takes no shortcut.
            prevent_redisplay_optimizations_p: true,
            long_line_optimizations_p: false,
        };
        // The image holds the positions; their bytes are the text's.
        buffer.refresh_position_bytes();
        Ok(buffer)
    }

    pub fn modified_tick(&self) -> ModCount {
        self.text.get().borrow().modiff
    }

    /// BUF_OVERLAY_MODIFF.
    pub(crate) fn overlay_modified_tick(&self) -> ModCount {
        self.text.get().borrow().overlay_modiff
    }

    /// The count of layout-affecting text property changes.
    pub(crate) fn layout_properties_tick(&self) -> ModCount {
        self.text.get().borrow().layout_properties_modiff
    }

    /// Count a property change when PLIST (a property list, or with NAMES
    /// a list of names) holds a property that can change the layout.
    fn note_layout_properties(&mut self, plist: Value, names: bool) {
        let mut tail = plist;
        while let Some(cell) = tail.cons_ref() {
            if !layout_neutral_property(cell.car.get()) {
                modiff_incr(
                    &mut self.text.get().borrow_mut().layout_properties_modiff,
                    1,
                );
                return;
            }
            tail = cell.cdr.get();
            if !names {
                tail = tail.cons_ref().map_or(Value::Nil, |value| value.cdr.get());
            }
        }
    }

    /// modify_overlay's `modiff_incr (&BUF_OVERLAY_MODIFF (buf), 1)'.
    pub(crate) fn bump_overlay_modified_tick(&mut self) {
        self.text.get().borrow_mut().overlay_modiff += 1;
    }

    /// buffer.h BUF_COMPUTE_UNCHANGED: a change of [START, END) shrinks
    /// the text known unchanged since redisplay last took the counts,
    /// which a first change since then sets afresh.
    pub(crate) fn compute_unchanged(&mut self, start: i64, end: i64) {
        self.text.get().borrow_mut().compute_unchanged(start, end);
    }

    /// BUF_BEG_UNCHANGED and BUF_END_UNCHANGED.
    pub(crate) fn unchanged_extent(&self) -> (i64, i64) {
        let text = self.text.get().borrow();
        (text.beg_unchanged, text.end_unchanged)
    }

    /// BEG + BEG_UNCHANGED and Z - END_UNCHANGED: the text before the
    /// first and after the last change since redisplay took the counts.
    pub(crate) fn changed_region(&self) -> (i64, i64) {
        let text = self.text.get().borrow();
        let z = text.len_chars() as i64 + 1;
        (1 + text.beg_unchanged, z - text.end_unchanged)
    }

    /// mark_window_display_accurate_1's `BUF_UNCHANGED_MODIFIED (b) =
    /// BUF_MODIFF (b)' and the rest: the counts taken, the unchanged text
    /// what is before and after the gap.
    pub(crate) fn take_unchanged_counts(&mut self) {
        let mut text = self.text.get().borrow_mut();
        text.unchanged_modified = text.modiff;
        text.overlay_unchanged_modified = text.overlay_modiff;
        let gpt = text.text.gap_char() as i64;
        let z = text.len_chars() as i64;
        text.beg_unchanged = gpt;
        text.end_unchanged = z - gpt;
    }

    /// b->text->redisplay.
    pub(crate) fn text_redisplay(&self) -> bool {
        self.text.get().borrow().redisplay
    }

    pub(crate) fn set_text_redisplay(&mut self, on: bool) {
        self.text.get().borrow_mut().redisplay = on;
    }

    /// buffer.h buffer_window_count: the windows showing the buffer or a
    /// buffer sharing its text.
    pub(crate) fn window_count(&self) -> usize {
        self.text.get().borrow().window_count
    }

    /// window.c adjust_window_count's `b->window_count += arg'.
    pub(crate) fn adjust_window_count(&mut self, shown: bool) {
        let mut text = self.text.get().borrow_mut();
        text.window_count = if shown {
            text.window_count + 1
        } else {
            text.window_count.saturating_sub(1)
        };
    }

    /// The count set outright: the windows counted anew.
    pub(crate) fn set_window_count(&mut self, count: usize) {
        self.text.get().borrow_mut().window_count = count;
    }

    /// BEGV and ZV.
    pub(crate) fn accessible_bounds(&self) -> (usize, usize) {
        (self.point_min(), self.point_max())
    }

    /// b->clip_changed.
    pub(crate) fn clip_changed(&self) -> bool {
        self.clip_changed
    }

    pub(crate) fn set_clip_changed(&mut self, on: bool) {
        self.clip_changed = on;
    }

    /// b->prevent_redisplay_optimizations_p.
    pub(crate) fn prevent_redisplay_optimizations_p(&self) -> bool {
        self.prevent_redisplay_optimizations_p
    }

    pub(crate) fn set_prevent_redisplay_optimizations_p(&mut self, on: bool) {
        self.prevent_redisplay_optimizations_p = on;
    }

    /// b->long_line_optimizations_p.
    pub(crate) fn long_line_optimizations_p(&self) -> bool {
        self.long_line_optimizations_p
    }

    pub(crate) fn set_long_line_optimizations_p(&mut self, on: bool) {
        self.long_line_optimizations_p = on;
    }

    /// BUF_COMPACT.
    pub(crate) fn compact_tick(&self) -> ModCount {
        self.text.get().borrow().compact
    }

    pub(crate) fn set_compact_tick(&mut self, tick: ModCount) {
        self.text.get().borrow_mut().compact = tick;
    }

    pub fn chars_modified_tick(&self) -> ModCount {
        self.text.get().borrow().chars_modiff
    }

    /// BUF_UNCHANGED_MODIFIED: BUF_MODIFF when redisplay last took the
    /// counts (mark_window_display_accurate_1).
    pub(crate) fn unchanged_modified(&self) -> ModCount {
        self.text.get().borrow().unchanged_modified
    }

    pub fn set_modified_tick(&mut self, tick: ModCount) {
        self.text.get().borrow_mut().modiff = tick;
    }

    pub(crate) fn set_chars_modified_tick(&mut self, tick: ModCount) {
        self.text.get().borrow_mut().chars_modiff = tick;
    }

    pub fn swap_text_state(&mut self, other: &mut Buffer) {
        // swapfield (own_text, struct buffer_text): each object's own_text,
        // which each buffer, not indirect, reads.
        match (&self.text.holder, &other.text.holder) {
            (TextHolder::Object(own), TextHolder::Object(others)) => {
                own.own_text.swap(&others.own_text)
            }
            _ => std::mem::swap(&mut self.text, &mut other.text),
        }
        // modiff_incr of each text's modiff, chars_modiff and
        // overlay_modiff by one: both buffers are modified by the swap.
        for text in [self.text.get(), other.text.get()] {
            let mut text = text.borrow_mut();
            modiff_incr(&mut text.modiff, 1);
            modiff_incr(&mut text.chars_modiff, 1);
            modiff_incr(&mut text.overlay_modiff, 1);
        }
        // buffer.c:Fbuffer_swap_text swaps neither buffer's window_count:
        // each buffer's windows still show it.
        let (count, other_count) = (self.window_count(), other.window_count());
        self.set_window_count(other_count);
        other.set_window_count(count);
        std::mem::swap(&mut self.pt, &mut other.pt);
        std::mem::swap(&mut self.pt_byte, &mut other.pt_byte);
        // swapfield_ (pt_marker, Lisp_Object), begv_marker and zv_marker:
        // the markers go with the text, on whose chain they are.  Which
        // buffer then reads its point from them is the caller's to say
        // (`take_swapped_position_markers').
        std::mem::swap(&mut self.position_markers, &mut other.position_markers);
        std::mem::swap(&mut self.mark_active, &mut other.mark_active);
        std::mem::swap(&mut self.begv, &mut other.begv);
        std::mem::swap(&mut self.zv, &mut other.zv);
        std::mem::swap(&mut self.begv_byte, &mut other.begv_byte);
        std::mem::swap(&mut self.zv_byte, &mut other.zv_byte);
        std::mem::swap(&mut self.undo_list, &mut other.undo_list);
        std::mem::swap(&mut self.overlays, &mut other.overlays);
        std::mem::swap(&mut self.multibyte, &mut other.multibyte);
        std::mem::swap(
            &mut self.long_line_optimizations_p,
            &mut other.long_line_optimizations_p,
        );
        match (&mut self.mark, &mut other.mark) {
            (
                BufferMark::Object { marker, owner },
                BufferMark::Object {
                    marker: other_marker,
                    owner: other_owner,
                },
            ) => {
                std::mem::swap(marker, other_marker);
                owner.swap_marker_chains(*other_owner);
                self.overlays.set_owner(*owner);
                other.overlays.set_owner(*other_owner);
            }
            (BufferMark::Position(mark), BufferMark::Position(other_mark)) => {
                std::mem::swap(mark, other_mark)
            }
            _ => {
                // A standalone Rust snapshot cannot own Lisp markers. Detach
                // the installed buffer's chain and keep each side's owner.
                let mark = self.mark();
                let other_mark = other.mark();
                if let BufferMark::Object { owner, .. } = self.mark {
                    owner.detach_markers();
                }
                if let BufferMark::Object { owner, .. } = other.mark {
                    owner.detach_markers();
                }
                if let Some(pos) = other_mark {
                    self.set_mark_position(pos);
                } else {
                    self.clear_mark();
                }
                if let Some(pos) = mark {
                    other.set_mark_position(pos);
                } else {
                    other.clear_mark();
                }
            }
        }

        // Each buffer's serials stay its own and count on: the text behind
        // them changed without an edit, so every view keyed on either
        // buffer's serial is stale.
        self.text_replaced_without_record();
        other.text_replaced_without_record();
    }

    // ── Line/column helpers ──

    /// Return the line number (1-based) at the given position (1-based).
    /// The text of 1-based [FROM, TO) where it stands, before the gap and
    /// after it.
    pub(crate) fn text_halves(
        &self,
        from: usize,
        to: usize,
    ) -> (std::cell::Ref<'_, str>, std::cell::Ref<'_, str>) {
        std::cell::Ref::map_split(self.text.get().borrow(), |text| {
            text.range_halves((from - 1)..(to - 1))
        })
    }

    /// xdisp.c count_lines: the newlines from 1-based FROM to TO.
    pub(crate) fn count_newlines(&self, from: usize, to: usize) -> usize {
        let (from, to) = (from.min(to), from.max(to));
        let end = self.text.get().borrow().len_chars();
        let start = self.text.get().borrow().char_to_byte((from - 1).min(end));
        let stop = self.text.get().borrow().char_to_byte((to - 1).min(end));
        self.text.get().borrow().newlines_in(start..stop)
    }

    pub fn line_number_at_pos(&self, pos: usize) -> usize {
        let pos0 = (pos - 1).min(self.text.get().borrow().len_chars());
        self.text.get().borrow().char_to_line(pos0) + 1
    }

    /// Start position (1-based) of the 1-based LINE, clamped to the text.
    pub fn line_start_of(&self, line: usize) -> usize {
        let total = self.text.get().borrow().len_lines();
        let index = line.saturating_sub(1).min(total.saturating_sub(1));
        self.text.get().borrow().line_to_char(index) + 1
    }

    /// Where display of the 1-based LINE begins: its start, or BEGV when
    /// the accessible region begins inside it (the display iterator never
    /// looks before BEGV).
    pub fn display_line_start_of(&self, line: usize) -> usize {
        self.line_start_of(line).max(self.begv)
    }

    /// search.c's find_newline backward from Z over the whole text: the
    /// position just after the COUNTth newline before the end, or None when
    /// the text has fewer. Only newlines count as line breaks.
    pub fn after_newlines_from_end(&self, count: usize) -> Option<usize> {
        let newlines = self.text.get().borrow().len_lines() - 1;
        (count >= 1 && count <= newlines)
            .then(|| self.text.get().borrow().line_to_char(newlines - count + 1) + 1)
    }

    /// Current column (0-based) of point.
    pub fn current_column(&self) -> usize {
        let idx0 = self.pt - 1;
        let line_start = self
            .text
            .get()
            .borrow()
            .line_to_char(self.text.get().borrow().char_to_line(idx0));
        idx0 - line_start
    }

    /// Number of lines in the accessible region.
    pub fn count_lines(&self) -> usize {
        let start = self.begv - 1;
        let end = (self.zv - 1).min(self.text.get().borrow().len_chars());
        if start >= end {
            return 0;
        }
        let (start_byte, end_byte) = (
            self.text.get().borrow().char_to_byte(start),
            self.text.get().borrow().char_to_byte(end),
        );
        // Count newlines + 1 (last line might not end with newline)
        let newlines = self.text.get().borrow().newlines_in(start_byte..end_byte);
        if end > start { newlines + 1 } else { 0 }
    }

    /// intervals.c:offset_intervals: LENGTH characters inserted (positive)
    /// at START, or -LENGTH deleted from it; a deletion of the whole text
    /// leaves no intervals.
    fn offset_intervals(&mut self, start: usize, length: isize, vars: &PropertyVariables) {
        let mut stored = self.text.get().borrow_mut();
        let Some(intervals) = &mut stored.intervals else {
            return;
        };
        if length > 0 {
            let mut host = *vars;
            let _ = intervals.adjust_for_insertion(&mut host, start, length as usize);
        } else if length < 0 && !intervals.adjust_for_deletion(start, length.unsigned_abs()) {
            stored.intervals = None;
        }
    }

    fn adjust_extended_chars_for_insert(&mut self, pos: usize, nchars: usize) {
        for (position, _) in &mut self.text.get().borrow_mut().extended_chars {
            if *position >= pos {
                *position += nchars;
            }
        }
    }

    fn adjust_extended_chars_for_delete(&mut self, from: usize, to: usize) {
        let removed = to.saturating_sub(from);
        self.text
            .get()
            .borrow_mut()
            .extended_chars
            .retain_mut(|(position, _)| {
                if *position < from {
                    true
                } else if *position >= to {
                    *position -= removed;
                    true
                } else {
                    false
                }
            });
    }
}

/// lisp.h modiff_incr: a change of LEN characters counts one more than
/// LEN's binary logarithm, so a large change counts more than a small one.
fn modiff_incr(count: &mut ModCount, len: usize) {
    *count += if len == 0 {
        1
    } else {
        i64::from(len.ilog2()) + 1
    };
}

/// Whether PLIST has a property named NAME (by EQ).
fn plist_has_name(plist: Value, name: Value) -> bool {
    let mut tail = plist;
    while let Some(cell) = tail.cons_ref() {
        if crate::lisp::types::eq(cell.car.get(), name) {
            return true;
        }
        let Some(value) = cell.cdr.get().cons_ref() else {
            return false;
        };
        tail = value.cdr.get();
    }
    false
}

fn position_to_byte_in_text(text: &str, pos: usize) -> Option<usize> {
    let char_len = text.chars().count();
    if pos == 0 || pos > char_len + 1 {
        return None;
    }
    Some(
        1 + text
            .chars()
            .take(pos - 1)
            .map(char::len_utf8)
            .sum::<usize>(),
    )
}

fn byte_to_position_in_text(text: &str, byte: usize) -> Option<usize> {
    if byte == 0 {
        return None;
    }
    let total_bytes = text.len();
    if byte > total_bytes + 1 {
        return None;
    }
    if byte == total_bytes + 1 {
        return Some(text.chars().count() + 1);
    }
    let mut current_byte = 1usize;
    for (index, ch) in text.chars().enumerate() {
        let next = current_byte + ch.len_utf8();
        if byte < next {
            return Some(index + 1);
        }
        current_byte = next;
    }
    Some(text.chars().count() + 1)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn raw_markers_are_counted_across_block_edges() {
        // Every length and offset around the 32-pair blocks, against the
        // markers counted one place at a time; a lone EE, and one before a
        // byte that leads no raw byte, count nothing.
        let unit = "a\u{E080}\u{E0FF}é\u{E07F}\u{E100}b\u{E0C3}";
        let text = unit.repeat(9);
        let bytes = text.as_bytes();
        for start in 0..40 {
            for end in start..bytes.len().min(start + 120) {
                let run = &bytes[start..end];
                let expected = (0..run.len().saturating_sub(1))
                    .filter(|&k| run[k] == 0xEE && matches!(run[k + 1], 0x82 | 0x83))
                    .count();
                assert_eq!(count_raw_markers(run), expected, "{start}..{end}");
            }
        }
        assert_eq!(count_raw_markers(&[0xEE]), 0);
        assert_eq!(count_raw_markers(&[0xEE, 0x81, 0x80]), 0);
    }

    /// Byte positions of a text holding raw bytes, read in and out of
    /// order between edits before, inside and after the last count's
    /// anchor, against a count from the start.
    #[test]
    fn raw_marker_counts_follow_edits_around_their_anchor() {
        let mut buf = Buffer::from_text("test", &"ab\u{E0FF}c\u{E080}\n".repeat(300));
        assert!(buf.is_multibyte());
        let recount = |buf: &Buffer, position: usize| {
            let text = buf.buffer_string();
            let stored: usize = text.chars().take(position - 1).map(char::len_utf8).sum();
            1 + stored - count_raw_markers(&text.as_bytes()[..stored])
        };
        let mut seed = 4_242_u64;
        let mut next = |bound: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) as usize % bound
        };
        for _ in 0..800 {
            let size = buf.size_total();
            for _ in 0..3 {
                let position = 1 + next(size + 1);
                assert_eq!(buf.marker_byte_position(position), recount(&buf, position));
            }
            if next(2) == 0 {
                buf.goto_char(1 + next(size + 1));
                buf.insert(["x", "\u{E0C0}y", "é\u{E081}"][next(3)])
                    .unwrap();
            } else if size > 2 {
                let from = 1 + next(size - 1);
                let to = (from + 1 + next(8)).min(size + 1);
                buf.delete_region(from, to).unwrap();
            }
        }
    }

    /// Conversions all through a long non-ASCII text, in and out of
    /// order between edits, against a count from the start; the
    /// checkpoints the far ones leave stay in order and true.
    #[test]
    fn far_conversions_leave_checkpoints_that_edits_keep_true() {
        let mut buf = Buffer::from_text("test", &"aé€𝄞 line\n".repeat(4000));
        let mut seed = 777_u64;
        let mut next = |bound: usize| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) as usize % bound
        };
        for round in 0..300 {
            let text = buf.buffer_string();
            let offsets: Vec<usize> = text
                .char_indices()
                .map(|(at, _)| at)
                .chain([text.len()])
                .collect();
            let chars = offsets.len() - 1;
            for _ in 0..4 {
                let index = next(chars + 1);
                assert_eq!(
                    buf.text.get().borrow().char_to_byte(index),
                    offsets[index],
                    "round {round}"
                );
                assert_eq!(
                    buf.text.get().borrow().byte_to_char(offsets[index]),
                    index,
                    "round {round}"
                );
            }
            let checkpoints = buf.text.get().borrow().caches.checkpoints.borrow().clone();
            assert!(checkpoints.windows(2).all(|pair| pair[0].0 < pair[1].0));
            for (index, byte) in checkpoints {
                assert_eq!(offsets[index], byte, "round {round}");
            }
            match next(3) {
                0 => {
                    buf.goto_char(1 + next(chars + 1));
                    buf.insert(["x", "λ𝄞", "é\n"][next(3)]).unwrap();
                }
                1 => {
                    let from = 1 + next(chars - 1);
                    let to = (from + 1 + next(30)).min(chars + 1);
                    buf.delete_region(from, to).unwrap();
                }
                _ => {}
            }
        }
        assert!(
            !buf.text
                .get()
                .borrow()
                .caches
                .checkpoints
                .borrow()
                .is_empty()
        );
    }

    #[test]
    fn byte_conversions_remember_only_character_starts() {
        // A text with its gap moved about converted byte by byte, in and out of order
        // and in the middle of characters, after edits: the conversions a
        // character's first byte records must not answer for another byte.
        let mut buf = Buffer::from_text("test", &"aé€𝄞\n".repeat(600));
        for round in 0..2 {
            let text = buf.buffer_string();
            let len = text.len();
            let order: Vec<usize> = (0..len)
                .step_by(7)
                .chain((0..len).rev().step_by(13))
                .chain([0, len, len / 2, len / 2 + 1, len / 2 + 2, len / 2 + 1])
                .collect();
            for byte in order {
                // The character a byte lies in: a middle byte answers the
                // character it is part of.
                let start = (0..=byte)
                    .rev()
                    .find(|&at| text.is_char_boundary(at))
                    .unwrap();
                assert_eq!(
                    buf.storage_byte_to_position(byte + 1),
                    Some(text[..start].chars().count() + 1),
                    "round {round} byte {byte}"
                );
            }
            buf.goto_char(700);
            buf.insert("λ𝄞").unwrap();
            buf.delete_region(50, 53).unwrap();
        }
    }

    // -- Tests derived from Emacs test/src/editfns-tests.el --

    #[test]
    fn point_and_goto_char() {
        // editfns-tests--point-and-goto-char
        let mut buf = Buffer::from_text("test", "abc");
        assert_eq!(buf.point(), 1);
        assert_eq!(buf.goto_char(2), 2);
        assert_eq!(buf.point(), 2);
        assert_eq!(buf.goto_char(4), 4); // one past last char
        assert_eq!(buf.point(), 4);
    }

    #[test]
    fn point_min_max_buffer_size() {
        // editfns-tests--point-min-max-and-buffer-size
        let buf = Buffer::from_text("test", "abc");
        assert_eq!(buf.point_min(), 1);
        assert_eq!(buf.point_max(), 4); // len + 1
        assert_eq!(buf.buffer_size(), 3);
    }

    #[test]
    fn region_beginning_end() {
        // editfns-tests--region-beginning-end
        let mut buf = Buffer::from_text("test", "abcd");
        buf.goto_char(3);
        buf.set_mark(1);
        let (beg, end) = buf.region().unwrap();
        assert_eq!(beg, 1);
        assert_eq!(end, 3);
    }

    #[test]
    fn buffer_string_and_substring() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        // editfns-tests--buffer-string-compare-substrings
        let mut buf = Buffer::from_text("test", "abc");
        assert_eq!(buf.buffer_string(), "abc");
        assert_eq!(buf.buffer_substring(1, 3).unwrap(), "ab");
        assert_eq!(buf.buffer_substring(2, 4).unwrap(), "bc");
        assert_eq!(buf.buffer_substring(4, 2).unwrap(), "bc");

        buf.add_text_properties(2, 3, &[("sample".into(), Value::T)]);
        let copied = buf.copy_intervals(2, 4).expect("intervals of [2, 4)");
        let spans: Vec<_> = copied.iter().map(|(start, end, _)| (start, end)).collect();
        assert_eq!(spans, [(0, 1), (1, 2)]);
        assert!(copied.plist(1).is_nil());
    }

    #[test]
    fn sparse_text_property_lookup_respects_span_boundaries() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        let mut buf = Buffer::from_text("properties", &"x".repeat(400));
        for index in 0..64 {
            let start = 2 + index * 5;
            buf.set_text_properties(
                start,
                start + 2,
                &[("slot".into(), Value::Integer(index as i64))],
            );
        }

        assert!(buf.text_plist_at(1).is_nil());
        assert!(buf.text_plist_at(buf.point_max()).is_nil());
        for index in 0..64 {
            let start = 2 + index * 5;
            for pos in [start, start + 1] {
                assert_eq!(
                    buf.text_property_at(pos, PropertyName::symbol("slot")),
                    Some(Value::Integer(index as i64))
                );
            }
            assert!(buf.text_plist_at(start + 2).is_nil());
        }

        // Fill the first gap with the preceding span's properties.  As in
        // set_text_properties_1, the changed intervals merge only with each
        // other, so the equal interval before them stays separate.
        buf.set_text_properties(4, 7, &[("slot".into(), Value::Integer(0))]);
        assert_eq!(
            buf.text_property_at(6, PropertyName::symbol("slot")),
            Some(Value::Integer(0))
        );
        assert_eq!(
            buf.text_property_at(7, PropertyName::symbol("slot")),
            Some(Value::Integer(1))
        );
        let spans: Vec<_> = buf
            .intervals()
            .expect("intervals")
            .iter()
            .map(|(start, end, _)| (start, end))
            .take(4)
            .collect();
        assert_eq!(spans, [(1, 2), (2, 4), (4, 7), (7, 9)]);
    }

    #[test]
    fn line_boundaries() {
        // editfns-tests--line-boundaries
        let mut buf = Buffer::from_text("test", "ab\ncd\n");
        assert!(buf.bobp());
        assert!(buf.bolp());
        assert!(!buf.eobp());
        assert!(!buf.eolp());

        buf.goto_char(3); // the newline
        assert!(buf.eolp());

        buf.goto_char(4); // 'c'
        assert!(buf.bolp());

        buf.goto_char(7); // past the last newline
        assert!(buf.eobp());
    }

    #[test]
    fn insert_and_point_advance() {
        let mut buf = Buffer::new("test");
        assert_eq!(buf.point(), 1);
        buf.insert("hello").unwrap();
        assert_eq!(buf.point(), 6);
        assert_eq!(buf.buffer_string(), "hello");
        assert_eq!(buf.buffer_size(), 5);
    }

    #[test]
    fn insert_in_middle() {
        let mut buf = Buffer::from_text("test", "ac");
        buf.goto_char(2); // between 'a' and 'c'
        buf.insert("b").unwrap();
        assert_eq!(buf.buffer_string(), "abc");
        assert_eq!(buf.point(), 3); // after 'b'
    }

    #[test]
    fn character_cache_tracks_text_mutation_and_swap() {
        let text = format!("{}λ{}", "a".repeat(1500), "b".repeat(1500));
        let mut buf = Buffer::from_text("cached", &text);
        // A read alone decodes its character where it stands; the next
        // one beside it scans, filling the window.
        assert_eq!(buf.char_at(1500), Some('a'));
        assert!(!buf.text.get().borrow().caches.char_cache.borrow().valid);
        assert_eq!(buf.char_at(1501), Some('λ'));
        assert!(buf.text.get().borrow().caches.char_cache.borrow().valid);
        assert_eq!(buf.char_at(3001), Some('b'));
        assert_eq!(
            buf.text.get().borrow().caches.char_cache.borrow().start,
            1500 - CHAR_CACHE_BEHIND
        );

        buf.goto_char(1);
        buf.insert("z").unwrap();
        assert!(!buf.text.get().borrow().caches.char_cache.borrow().valid);
        assert_eq!(buf.char_at(1502), Some('λ'));

        buf.replace_region_in_place(1502, 1503, "Ω", &[], false)
            .unwrap();
        assert!(!buf.text.get().borrow().caches.char_cache.borrow().valid);
        assert_eq!(buf.char_at(1502), Some('Ω'));

        assert_eq!(buf.delete_region(1, 2), Ok("z".into()));
        assert_eq!(buf.char_at(1501), Some('Ω'));

        let mut other = Buffer::from_text("other", "q");
        assert_eq!(other.char_at(1), Some('q'));
        buf.swap_text_state(&mut other);
        assert_eq!(buf.char_at(1), Some('q'));
        assert_eq!(other.char_at(1501), Some('Ω'));
    }

    #[test]
    fn position_cache_follows_edits_before_and_over_it() {
        // Conversions recorded since an edit stay right across the edits
        // after them: shifted by an edit before, dropped by one over them;
        // and each counts right across the gap the edits leave.
        let mut model: Vec<char> = "aé€bc\n".repeat(400).chars().collect();
        let mut text = BufferText::from_str(&model.iter().collect::<String>()).unwrap();
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = |bound: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % bound.max(1) as u64) as usize
        };
        let byte_of = |model: &[char], index: usize| -> usize {
            model[..index].iter().map(|ch| ch.len_utf8()).sum()
        };
        for round in 0..400 {
            for _ in 0..3 {
                let index = next(model.len() + 1);
                assert_eq!(text.char_to_byte(index), byte_of(&model, index));
                let byte = byte_of(&model, index);
                assert_eq!(text.byte_to_char(byte), index);
            }
            let at = next(model.len());
            if round % 2 == 0 {
                let inserted = ["x", "λ", "€é", "\n"][next(4)];
                text.insert(at, inserted).unwrap();
                for (offset, ch) in inserted.chars().enumerate() {
                    model.insert(at + offset, ch);
                }
            } else {
                let end = (at + 1 + next(3)).min(model.len());
                text.remove(at..end);
                model.drain(at..end);
            }
            assert_eq!(text.len_chars(), model.len());
        }
    }

    #[test]
    fn a_text_answers_through_insertions_and_deletions_around_its_gap() {
        // Each step answers as the text it holds, multibyte characters and
        // lines included, wherever the last edit left the gap; a scan's
        // copy taken before an edit keeps the text it was taken of.
        fn check(buf: &Buffer, expected: &str) {
            assert_eq!(buf.full_buffer_string(), expected);
            assert_eq!(buf.size_total(), expected.chars().count());
            let scan = buf.scan_text();
            let (before, after) = scan.halves();
            assert_eq!(format!("{before}{after}"), expected);
            assert_eq!(scan.chars(), expected.chars().count());
            let lines: Vec<&str> = expected.split('\n').collect();
            assert_eq!(buf.text.get().borrow().len_lines(), lines.len());
            assert_eq!(buf.lines_from(2, 1), vec![lines[1].to_string()]);
            let second_line = expected
                .find('\n')
                .map_or(0, |at| expected[..=at].chars().count());
            assert_eq!(buf.text.get().borrow().line_to_char(1), second_line);
            assert_eq!(buf.text.get().borrow().char_to_line(second_line), 1);
            for (index, ch) in expected.chars().enumerate().step_by(97) {
                assert_eq!(buf.char_at(index + 1), Some(ch));
                let byte = expected.char_indices().nth(index).expect("char").0;
                assert_eq!(buf.position_bytes(index + 1), Some(byte + 1));
            }
            let end = buf.size_total() + 1;
            assert_eq!(
                buf.buffer_substring(1, end).as_deref(),
                Ok(expected),
                "substring of the whole text"
            );
        }
        let mut buf = Buffer::from_text("small", "λx\nab\n");
        check(&buf, "λx\nab\n");

        let line = "abcλ\u{1F600}def\n";
        let mut expected = String::from("λx\nab\n");
        let first = buf.scan_text();
        while expected.len() <= 4096 {
            buf.goto_char(3);
            buf.insert(line).unwrap();
            expected.insert_str(expected.char_indices().nth(2).expect("char").0, line);
            check(&buf, &expected);
        }
        let (before, after) = first.halves();
        assert_eq!(format!("{before}{after}"), "λx\nab\n");

        while expected.len() > 1024 {
            let from = 3;
            let to = from + line.chars().count();
            assert_eq!(buf.delete_region(from, to).as_deref(), Ok(line));
            let start = expected.char_indices().nth(from - 1).expect("char").0;
            expected.replace_range(start..start + line.len(), "");
            check(&buf, &expected);
        }
    }

    #[test]
    fn a_text_answers_its_lines_alike_scanned_and_from_its_recorded_newlines() {
        // The first questions scan; once they have read the text's size
        // the newlines are recorded and answer the rest, until a change
        // drops the record.  Every answer is the scan's.
        fn answers(buf: &Buffer) -> Vec<usize> {
            let mut answers = vec![buf.text.get().borrow().len_lines()];
            let end = buf.size_total() + 1;
            for pos in (1..=end).step_by(7) {
                answers.push(buf.line_number_at_pos(pos));
                answers.push(buf.count_newlines(1, pos));
            }
            for line in 0..=answers[0] + 1 {
                answers.push(buf.line_start_of(line));
            }
            answers.push(buf.after_newlines_from_end(2).unwrap_or(0));
            answers
        }
        let text: String = (0..60)
            .map(|line| format!("{}λ{line}\n", "x".repeat(line % 9)))
            .collect();
        let recorded = |buf: &Buffer| {
            let text = buf.text.get().borrow();
            text.caches.newlines.offsets(&text.text).is_some()
        };
        let mut buf = Buffer::from_text("lines", &text);
        let scanned = answers(&buf);
        assert!(recorded(&buf));
        assert_eq!(answers(&buf), scanned);
        buf.goto_char(40);
        buf.insert("ab\ncd\n").unwrap();
        assert!(!recorded(&buf));
        let reference = Buffer::from_text("reference", &buf.full_buffer_string());
        let edited = answers(&reference);
        assert_eq!(answers(&buf), edited);
        assert_eq!(answers(&buf), edited);
        assert!(recorded(&buf));
        assert_eq!(buf.delete_region(40, 46).as_deref(), Ok("ab\ncd\n"));
        assert_eq!(answers(&buf), {
            let reference = Buffer::from_text("reference", &buf.full_buffer_string());
            answers(&reference)
        });
    }

    #[test]
    fn inherited_text_properties_obey_directional_stickiness() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        let mut prompt = Buffer::from_text("prompt", "p");
        prompt.set_text_properties(
            1,
            2,
            &[
                ("field".into(), Value::Symbol("prompt".into())),
                ("read-only".into(), Value::T),
                (
                    "front-sticky".into(),
                    Value::list([
                        Value::Symbol("field".into()),
                        Value::Symbol("read-only".into()),
                    ]),
                ),
                (
                    "rear-nonsticky".into(),
                    Value::list([
                        Value::Symbol("field".into()),
                        Value::Symbol("read-only".into()),
                    ]),
                ),
            ],
        );
        prompt.goto_char(2);
        prompt
            .insert_with(
                "x",
                InsertedProperties::None { inherit: true },
                false,
                &PropertyVariables::NONE,
            )
            .unwrap();
        assert_eq!(
            prompt.text_property_at(2, PropertyName::symbol("field")),
            None
        );
        assert_eq!(
            prompt.text_property_at(2, PropertyName::symbol("read-only")),
            None
        );

        fn adjacent_buffer() -> Buffer {
            let mut buffer = Buffer::from_text("adjacent", "ab");
            buffer.set_text_properties(
                1,
                2,
                &[
                    ("from-rear".into(), Value::Integer(1)),
                    (
                        "rear-nonsticky".into(),
                        Value::list([Value::Symbol("face".into())]),
                    ),
                ],
            );
            buffer.set_text_properties(
                2,
                3,
                &[
                    ("from-front".into(), Value::Integer(2)),
                    (
                        "front-sticky".into(),
                        Value::list([Value::Symbol("from-front".into())]),
                    ),
                ],
            );
            buffer
        }

        let mut adjacent = adjacent_buffer();
        adjacent.goto_char(2);
        adjacent
            .insert_with(
                "x",
                InsertedProperties::None { inherit: true },
                false,
                &PropertyVariables::NONE,
            )
            .unwrap();
        assert_eq!(
            adjacent.text_property_at(2, PropertyName::symbol("from-rear")),
            Some(Value::Integer(1))
        );
        assert_eq!(
            adjacent.text_property_at(2, PropertyName::symbol("from-front")),
            Some(Value::Integer(2))
        );

        let vars = PropertyVariables {
            default_nonsticky: Value::list([Value::cons(
                Value::Symbol("from-rear".into()),
                Value::T,
            )]),
            ..PropertyVariables::NONE
        };
        let mut nonsticky = adjacent_buffer();
        nonsticky.goto_char(2);
        nonsticky
            .insert_with(
                "x",
                InsertedProperties::None { inherit: true },
                false,
                &vars,
            )
            .unwrap();
        assert_eq!(
            nonsticky.text_property_at(2, PropertyName::symbol("from-rear")),
            None
        );
        assert_eq!(
            nonsticky.text_property_at(2, PropertyName::symbol("from-front")),
            Some(Value::Integer(2))
        );
    }

    #[test]
    fn delete_region_basic() {
        let mut buf = Buffer::from_text("test", "abcde");
        let deleted = buf.delete_region(2, 4).unwrap();
        assert_eq!(deleted, "bc");
        assert_eq!(buf.buffer_string(), "ade");
    }

    #[test]
    fn delete_char_forward() {
        let mut buf = Buffer::from_text("test", "abc");
        buf.goto_char(2);
        buf.delete_char(1).unwrap();
        assert_eq!(buf.buffer_string(), "ac");
        assert_eq!(buf.point(), 2);
    }

    #[test]
    fn delete_char_backward() {
        let mut buf = Buffer::from_text("test", "abc");
        buf.goto_char(3); // after 'b'
        buf.delete_char(-1).unwrap();
        assert_eq!(buf.buffer_string(), "ac");
        assert_eq!(buf.point(), 2);
    }

    #[test]
    fn forward_char_errors_at_boundary() {
        let mut buf = Buffer::from_text("test", "ab");
        buf.goto_char(3); // end of buffer
        assert_eq!(buf.forward_char(1), Err(BufferError::EndOfBuffer));

        buf.goto_char(1);
        assert_eq!(buf.forward_char(-1), Err(BufferError::BeginningOfBuffer));
    }

    #[test]
    fn forward_line_basic() {
        // forward-line returns 0 on success, shortage on failure
        let mut buf = Buffer::from_text("test", "aa\nbb\ncc");
        buf.goto_char(1);
        assert_eq!(buf.forward_line(1), 0);
        assert_eq!(buf.point(), 4); // start of "bb"

        assert_eq!(buf.forward_line(1), 0);
        assert_eq!(buf.point(), 7); // start of "cc"

        // The unterminated final line can be crossed successfully to ZV.
        assert_eq!(buf.forward_line(1), 0);
        assert_eq!(buf.point(), buf.point_max());

        // Only another step from ZV has a shortage.
        assert_eq!(buf.forward_line(1), 1);
    }

    #[test]
    fn narrowing() {
        let mut buf = Buffer::from_text("test", "abcdef");
        buf.narrow_to_region(2, 5); // accessible: "bcd"
        assert_eq!(buf.point_min(), 2);
        assert_eq!(buf.point_max(), 5);
        assert_eq!(buf.buffer_size(), 3);
        assert_eq!(buf.buffer_string(), "bcd");

        buf.widen();
        assert_eq!(buf.point_min(), 1);
        assert_eq!(buf.point_max(), 7);
        assert_eq!(buf.buffer_string(), "abcdef");
    }

    #[test]
    fn byte_positions_use_absolute_buffer_positions_when_narrowed() {
        let mut buf = Buffer::from_text("test", "abcdef");
        buf.narrow_to_region(3, 6); // accessible: "cde"

        assert_eq!(buf.position_bytes(3), Some(3));
        assert_eq!(buf.position_bytes(6), Some(6));
        assert_eq!(buf.byte_to_position(3), Some(3));
        assert_eq!(buf.byte_to_position(6), Some(6));
    }

    /// The list's entries, newest first.
    fn undo_entries(buf: &Buffer) -> Vec<Value> {
        buf.undo_list().to_vec().expect("undo list")
    }

    #[test]
    fn insertion_records_gnu_undo_entries() {
        let mut buf = Buffer::new("test");
        buf.insert("hello").unwrap();
        assert_eq!(buf.buffer_string(), "hello");
        // undo.c: (BEG . END) over the first change's (t . 0).
        assert_eq!(
            undo_entries(&buf),
            vec![
                Value::cons(Value::Integer(1), Value::Integer(6)),
                Value::cons(Value::T, Value::Integer(0)),
            ]
        );
    }

    #[test]
    fn adjacent_inserts_share_one_gnu_undo_record_and_public_pair() {
        let mut buf = Buffer::new("test");
        buf.insert("a").unwrap();
        let first_insert = buf.undo_list().car().expect("first undo record");
        buf.insert("bc").unwrap();

        assert_eq!(undo_entries(&buf).len(), 2, "save marker plus insertion");
        let second_insert = buf.undo_list().car().expect("coalesced undo record");
        assert!(matches!(
            (first_insert.kind(), second_insert.kind()),
            (Kind::Cons(left), Kind::Cons(right)) if crate::lisp::types::SharedCons::ptr_eq(&left, &right)
        ));
        assert_eq!(
            second_insert,
            Value::cons(Value::Integer(1), Value::Integer(4))
        );
    }

    #[test]
    fn deletion_records_its_text_and_position() {
        let mut buf = Buffer::from_text("test", "abc");
        buf.goto_char(2);
        buf.delete_char(1).unwrap();
        assert_eq!(buf.buffer_string(), "ac");
        let entries = undo_entries(&buf);
        let (text, position) = entries[0].cons_values().expect("deletion record");
        assert_eq!(
            text,
            Value::String(crate::lisp::types::SharedText::from_host_str("b"))
        );
        assert_eq!(position, Value::Integer(2));
        assert_eq!(entries[1], Value::cons(Value::T, Value::Integer(0)));
        buf.goto_char(2);
        buf.delete_char(-1).unwrap();
        // Point at the end of the deleted text: the position is negative.
        let (text, position) = buf.undo_list().car().unwrap().cons_values().unwrap();
        assert_eq!(
            text,
            Value::String(crate::lisp::types::SharedText::from_host_str("a"))
        );
        assert_eq!(position, Value::Integer(-1));
    }

    #[test]
    fn deletion_record_keeps_text_properties() {
        // An editor, in whose obarray the symbols below are interned.
        let _editor = crate::lisp::eval::Interpreter::new();
        let mut buf = Buffer::from_text("test", "abc");
        buf.add_text_properties(
            2,
            3,
            &[(
                "markup".into(),
                Value::String(crate::lisp::types::SharedText::from_host_str("x")),
            )],
        );
        buf.undo_boundary().unwrap();
        buf.goto_char(2);
        buf.delete_char(1).unwrap();
        assert_eq!(buf.buffer_string(), "ac");
        let (text, _) = buf.undo_list().car().unwrap().cons_values().unwrap();
        let string = crate::lisp::primitives::string_like(&text).expect("deleted text");
        assert_eq!(string.text, "b");
        let intervals = string.props.as_ref().expect("deleted text's intervals");
        let spans: Vec<_> = intervals
            .iter()
            .map(|(start, end, _)| (start, end))
            .collect();
        assert_eq!(spans, [(0, 1)]);
        assert_eq!(
            intervals::plist_get(intervals.plist(0), Value::Symbol("markup".into())),
            Value::String(crate::lisp::types::SharedText::from_host_str("x"))
        );
    }

    #[test]
    fn extended_character_metadata_tracks_edits_and_undo() {
        let mut buf = Buffer::new("test");
        buf.insert("\u{e000}").unwrap();
        buf.set_inserted_extended_chars(1, &[(0, 0x3f_ffff)]);

        buf.goto_char(1);
        buf.insert("x").unwrap();
        assert_eq!(buf.extended_char_at(2), Some(0x3f_ffff));
        buf.delete_region(1, 2).unwrap();
        assert_eq!(buf.extended_char_at(1), Some(0x3f_ffff));

        buf.set_undo_list(Value::Nil);
        buf.delete_region(1, 2).unwrap();
        assert_eq!(buf.extended_char_at(1), None);
        let (text, _) = buf.undo_list().car().unwrap().cons_values().unwrap();
        let Kind::StringObject(state) = text.kind() else {
            panic!("deleted text is a string");
        };
        assert_eq!(state.borrow().character_at(0), Some(0x3f_ffff));
    }

    #[test]
    fn modification_tracking() {
        let mut buf = Buffer::new("test");
        assert!(!buf.is_modified());
        buf.insert("x").unwrap();
        assert!(buf.is_modified());
        buf.set_unmodified();
        assert!(!buf.is_modified());
    }

    #[test]
    fn inverse_edits_remain_modified_until_explicitly_marked_clean() {
        let mut buf = Buffer::from_text("test", "ab");
        buf.set_unmodified();
        buf.goto_char(1);
        let deleted = buf.delete_char(1).unwrap();
        buf.insert(&deleted).unwrap();

        assert_eq!(buf.full_buffer_string(), "ab");
        assert!(buf.is_modified());
        buf.set_unmodified();
        assert!(!buf.is_modified());
    }

    #[test]
    fn modification_tracking_ignores_narrowing() {
        let mut buf = Buffer::from_text("test", "abcdef");
        buf.set_unmodified();
        buf.narrow_to_region(2, 5);

        assert!(!buf.is_modified());
        assert_eq!(buf.buffer_string(), "bcd");
        assert_eq!(buf.full_buffer_string(), "abcdef");
    }

    #[test]
    fn char_access() {
        let buf = Buffer::from_text("test", "abc");
        assert_eq!(buf.char_at(1), Some('a'));
        assert_eq!(buf.char_at(2), Some('b'));
        assert_eq!(buf.char_at(3), Some('c'));
        assert_eq!(buf.char_at(4), None); // past end
    }

    #[test]
    fn point_and_the_bounds_keep_their_stored_bytes() {
        // pt_byte, begv_byte and zv_byte against a conversion of pt, begv
        // and zv after each change, in ASCII text (Z == Z_BYTE), text of
        // several-byte characters and text with raw-byte markers.
        fn check(buf: &Buffer, label: &str) {
            let converted = (
                buf.converted_stored_byte(buf.pt),
                buf.converted_stored_byte(buf.begv),
                buf.converted_stored_byte(buf.zv),
            );
            assert_eq!(
                (buf.pt_byte, buf.begv_byte, buf.zv_byte),
                converted,
                "{label}"
            );
        }
        for text in [
            "abc\ndef\nghi",
            "a\u{e9}\u{4e2d}\u{1f600}b\nc\u{e9}d\ne",
            "x\u{e0ff}\u{e080}y\u{e9}z\nq\u{e0aa}r",
        ] {
            let mut buf = Buffer::from_text("bytes", text);
            check(&buf, "new");
            buf.goto_char(4);
            check(&buf, "goto");
            assert_eq!(buf.forward_char(2).ok(), Some(6));
            check(&buf, "forward");
            assert!(buf.forward_char(100).is_err());
            assert_eq!(buf.point(), buf.point_max());
            check(&buf, "forward past the end");
            buf.goto_char(3);
            buf.insert("\u{e9}\u{4e2d}").unwrap();
            check(&buf, "insert at point");
            buf.narrow_to_region(2, buf.size_total());
            check(&buf, "narrow");
            buf.goto_char(1);
            check(&buf, "goto clamped");
            assert!(buf.delete_region(2, 4).is_ok());
            check(&buf, "delete at begv");
            buf.goto_char(5);
            assert!(buf.delete_region(3, 4).is_ok());
            check(&buf, "delete before point");
            buf.forward_line(1);
            check(&buf, "forward line");
            buf.end_of_line();
            check(&buf, "end of line");
            buf.beginning_of_line();
            check(&buf, "beginning of line");
            buf.skip_forward_while(buf.point_max(), |ch| ch != '\n');
            check(&buf, "skip forward");
            buf.skip_backward_while(buf.point_min(), |_| true);
            check(&buf, "skip backward");
            buf.widen();
            check(&buf, "widen");
            buf.restore_restriction(3, 6);
            check(&buf, "restore restriction");
            let image = Buffer::from_image_parts(buf.image_parts()).unwrap();
            check(&image, "image");
            check(&buf.clone(), "clone");
        }
    }

    #[test]
    fn skip_while_walks_long_rope_slices_in_both_directions() {
        let mut buf = Buffer::from_text(
            "test",
            &format!("{}x{}", " ".repeat(10_000), "\t".repeat(10_000)),
        );
        assert_eq!(
            buf.skip_forward_while(buf.point_max(), |ch| ch == ' '),
            10_000
        );
        assert_eq!(buf.char_after(), Some('x'));

        buf.goto_char(buf.point_max());
        assert_eq!(
            buf.skip_backward_while(buf.point_min(), |ch| ch == '\t'),
            10_000
        );
        assert_eq!(buf.char_before(), Some('x'));
    }

    #[test]
    fn current_column_tracking() {
        // editfns-tests--current-column-move-to-column
        let mut buf = Buffer::from_text("test", "abcd\nefgh");
        assert_eq!(buf.current_column(), 0);
        buf.goto_char(3);
        assert_eq!(buf.current_column(), 2);
        buf.goto_char(6); // 'e'
        assert_eq!(buf.current_column(), 0);
        buf.goto_char(8); // 'g'
        assert_eq!(buf.current_column(), 2);
    }

    #[test]
    fn beginning_and_end_of_line() {
        let mut buf = Buffer::from_text("test", "abc\ndef\nghi");
        buf.goto_char(5); // 'd'
        buf.beginning_of_line();
        assert_eq!(buf.point(), 5);
        buf.end_of_line();
        assert_eq!(buf.point(), 8); // position of '\n' after "def"

        buf.goto_char(2); // 'b'
        buf.beginning_of_line();
        assert_eq!(buf.point(), 1);

        buf.narrow_to_region(6, 12); // Start in the middle of "def".
        buf.goto_char(7);
        assert_eq!(buf.beginning_of_line(), 6);

        let mut trailing_newline = Buffer::from_text("test", "abc\n");
        trailing_newline.goto_char(trailing_newline.point_max());
        assert_eq!(trailing_newline.beginning_of_line(), 5);

        // GNU buffer motion recognizes LF as the line separator.  A lone CR
        // is ordinary buffer text (terminal filters may interpret it later).
        let mut carriage_return = Buffer::from_text("test", "hello\rgoodbye\n");
        carriage_return.goto_char(7);
        assert_eq!(carriage_return.beginning_of_line(), 1);
        assert_eq!(carriage_return.end_of_line(), 14);
    }

    #[test]
    fn self_insert_negative_arg() {
        // cmds-tests: self-insert-command-with-negative-argument
        // In our case, insert_char doesn't take a count, but delete_char(-n)
        // with n > point should error
        let mut buf = Buffer::from_text("test", "x");
        buf.goto_char(1);
        assert!(buf.delete_char(-1).is_err());
    }

    #[test]
    fn multibyte_basic() {
        let mut buf = Buffer::from_text("test", "héllo");
        assert_eq!(buf.buffer_size(), 5); // 5 chars, not 6 bytes
        assert_eq!(buf.char_at(2), Some('é'));
        buf.goto_char(3);
        buf.insert("X").unwrap();
        assert_eq!(buf.buffer_string(), "héXllo");
    }

    #[test]
    fn empty_buffer_predicates() {
        let buf = Buffer::new("empty");
        assert!(buf.bobp());
        assert!(buf.eobp());
        assert!(buf.bolp());
        assert!(buf.eolp());
        assert_eq!(buf.buffer_size(), 0);
        assert_eq!(buf.point(), 1);
        assert_eq!(buf.point_min(), 1);
        assert_eq!(buf.point_max(), 1);
    }
}
