# The Grid Project | Native pane protocol v0

**Draft for two independent implementations · 2026-12-22.** This document proposes a first interoperable subset. No endpoint ships with this document. The [HexoKit plan](https://github.com/shllai/hexokit/blob/grid/fab/plans/sahil/grid/26-12-22-the-grid-project.md) owns scope and measurements. This file owns the wire format. Pin the same revision in the encoder, reference decoder and later browser tests.

## First usable cut

One trusted local daemon connection per tmux server carries many live subscriptions. Each stream observes one application pane. tmux parses application output once and publishes its base screen, including the active alternate buffer. The viewer draws cells. There is no outer terminal, prefix-key interpreter, attached TTY, composed window, status line, border, popup or copy-mode screen in this interface.

Start with snapshots, replacement rows, cursor, ordinary shell input, paste, constrained resize and recovery. Whole rows simplify the first decoder. Measure them against narrow edits and continuous scrolling before adding spans, scroll copies, persistent style caches or compression. Keep scrollback in tmux. Visible data alone cannot reconstruct history.

## Transport and addressing

- Proposed entry point `tmux -L <server> grid-stream` over binary stdin/stdout pipes. Open an existing server only. Keep diagnostics on stderr. Advertise `grid-v0` in `#{hexokit_features}` only once the endpoint works. Use a separate pipe from textual control mode. Keep existing tmux socket access checks.
- The daemon chooses the authorized server. One connection is one server lifetime. Each stream binds an expected window ID and pane ID, encoded as the integers in `@N` and `%N`. Zero is valid for either. Subscription never selects a window, enters a mode or changes an active pane.
- On move to a different window, respawn, exit or removal, terminate the old binding before accepting more input. Resolve again explicitly. Server loss invalidates the connection and every ID mapping. After a server restart require refreshed identity and user confirmation for an ambiguous target before enabling input. Never replay input on reconnect.
- Browser transport is a later adapter. The daemon authenticates, checks membership and permissions, maps tab-local IDs to upstream IDs and returns only authorized data. Never expose the local command pipe to browsers.

## Framing

Unsigned integers are big-endian. Fixed 16-byte header, followed by exactly `length` payload bytes. Pipes can split or combine records arbitrarily.

| Offset | Type | Field |
|---|---|---|
| 0 | u32 | Payload length, 0–16,384 |
| 4 | u8 | Opcode |
| 5 | u8 | Flags, bit 0 MORE, other bits zero |
| 6 | u16 | Reserved zero |
| 8 | u32 | Stream, 0 for connection control. Client allocates positive IDs once per connection |
| 12 | u32 | Frame sequence, zero except where specified below |

Only HELLO and WELCOME use stream 0. Only SNAPSHOT, UPDATE and ACK use nonzero sequences. Only SNAPSHOT and UPDATE can fragment. Concatenate payload bytes for the same stream, opcode and sequence until MORE clears. Other streams may interleave. One unfinished transaction per stream. CLOSED aborts a partial transaction. Cap a logical frame at 1 MiB and 64 fragments. Emit full 16 KiB nonfinal fragments. Reject excessive sizes before allocation. Invalid connection framing or handshake closes the pipe. An invalid operation on an identified stream closes that stream. No unknown opcodes, implicit padding or trailing bytes.

## Message table

Payload fields appear in wire order. `bytes` fills the remaining payload. Empty means zero bytes. C is the daemon or reference client and S is tmux.

| Hex | Message | Direction | Payload and effect |
|---|---|---|---|
| 01 | HELLO | C → S | Stream 0. Four ASCII bytes `GRID`, u16 version 0, u16 required features 0 |
| 02 | WELCOME | S → C | Same payload. Exact match required before subscribing. Reject unsupported versions and features |
| 10 | SUBSCRIBE | C → S | u32 window, u32 pane, u8 access (0 observe, 1 interactive), u8 priority (0 normal, 1 focused). Validate ownership and access. First snapshot confirms success |
| 11 | UNSUBSCRIBE | C → S | Empty. Stop work and release resources |
| 12 | CLOSED | S → C | u16 reason. Terminal for stream, also used to reject a subscription |
| 13 | RESYNC | C → S | Empty. Request a fresh snapshot at the next transaction boundary |
| 14 | PRIORITY | C → S | u8 priority. Scheduling hint only |
| 15 | ACK | C → S | Empty. Header sequence is the last completely applied frame |
| 20 | SNAPSHOT | S → C | Full screen transaction. Header sequence starts at 1 and increases for every transaction |
| 21 | UPDATE | S → C | Incremental transaction against the preceding applied frame. Header sequence is base + 1 |
| 30 | INPUT | C → S | u8 kind then bytes. 0 UTF-8 text, 1 special key, 2 UTF-8 paste. Maximum 16,383 data bytes |
| 31 | RESIZE | C → S | u16 columns, u16 rows. Apply only when eligible. Return an authoritative snapshot on success, even for a no-op |
| 32 | REJECTED | S → C | u8 rejected opcode, u16 reason. Stream remains open. Never automatically retry input |

Reason values are 0 normal, 1 target gone or changed, 2 denied, 3 bad record or state, 4 unsupported, 5 resource limit, 6 slow consumer, 7 sizing conflict and 8 pane busy. Treat unknown reasons as failure. Discard late ACKs for retired IDs. A connection EOF releases all its subscriptions without killing applications.

### Screen transaction

The fixed prefix is `base:u32 cols:u16 rows:u16 cursorX:u16 cursorY:u16 cursorFlags:u8 modes:u8 rowCount:u16`. The origin is the top left, indices start at zero. Columns and rows are positive with at most 65,536 visible cells. Validate multiplication before allocation. The cursor lies inside the grid. Clamp a pending wrap at the last column for display.

- Cursor flags bit 0 visible, bit 1 blink, bits 2–3 shape (0 default, 1 block, 2 underline, 3 bar).
- Mode bits 0 alternate screen, 1 bracketed paste, 2 application cursor keys, 3 application keypad. Unassigned bits are zero. These are protocol values independent of internal tmux constants.
- SNAPSHOT has base 0, every row once in ascending order and complete state. UPDATE has the prior sequence as base, unchanged dimensions and buffer kind, and zero or more distinct replacement rows in ascending order. A cursor-only update has zero rows. Resize, buffer transition, reflow or uncertain damage requires a snapshot.
- Each row is `y:u16 wrapped:u8 runCount:u16` followed by runs. Wrapped is 1 for continuation onto the next line, otherwise 0. Include trailing blanks and their attributes. Every row covers exactly `cols` cells.
- Each run is `repeat:u16 width:u8 attrs:u16 fg:u32 bg:u32 utf8Length:u16 glyph:bytes[utf8Length]`. Repeat is positive. Encode one valid UTF-8 grapheme of 1–255 bytes, including combining marks, with authoritative width 1 or 2. Repeat consumes `repeat × width` cells. A wide glyph includes its continuation cell. Use a space for a blank. Reject overrun, malformed text and control characters. Never execute text as escape sequences.
- Attribute bits 0–7 represent bold, dim, italic, single underline, blink, reverse, hidden and strike respectively. Reserved bits are zero. Colors use 0 for theme default, `0x010000NN` for an indexed color and `0x02RRGGBB` for RGB. Resolve custom palette overrides in tmux. Extended decoration and hyperlink metadata need a later revision. Record any fidelity differences against the feature inventory.
- Decode into staging storage, validate and commit the whole transaction atomically. On a missing base, discard uncommitted data, issue RESYNC once and ignore updates until a valid newer snapshot. A malformed frame is a protocol error. Retire the stream before sequence wrap.

### Input and sizing

Enable input only after the initial snapshot is installed. Route to the bound live pane and check permissions and mode again at dispatch. Reject input from observers. Also reject input for input-disabled panes, active tmux modes and synchronized-pane fan-out. Never cancel a user's copy mode or send to a sibling. In v0 a busy pane remains observable through its underlying application screen.

Text is literal UTF-8 without C0 controls or DEL. A special key is exactly two bytes, key code then modifiers. Key codes 1–10 are Enter, Tab, Backspace, Escape, Up, Down, Left, Right, Home, End. Codes 32–126 represent printable ASCII. Modifier bits 0–2 mean Shift, Alt, Ctrl. Other combinations without a supported tmux mapping return REJECTED. Use tmux's input encoding with current application modes. No tmux prefix dispatch. A paste is one bounded UTF-8 unit allowing tab, CR and LF, excluding other C0 controls and DEL. tmux adds bracketed paste delimiters exactly once if requested. Reject oversized pastes in the client before sending. An ACK acknowledges screen state only. A disconnect leaves uncertain input delivery.

For the first cut allow resize only for a sole interactive subscriber on a single-pane window without competing sized clients, subject to existing tmux sizing rules. Observer subscriptions never size a pane. Reject conflicts without changing geometry. Use tmux's window sizing path and report actual dimensions to every viewer. A split pane can stream at its existing size. Multiple writers and shared sizing require a separate product decision. Admit at most one interactive subscriber per pane in v0.

## Backpressure and recovery

Start with one outstanding transaction per stream. ACK promptly after validated application, independently of GPU presentation. The daemon associates completion with downstream application or a bounded replica that can recover that viewer independently. Never wait for all viewers to advance one shared sequence. Measure the WAN throughput limit of this simple policy before freezing v1.

While waiting, track dirty rows against the last emitted state and fold repeated changes into the next transaction. Preserve application bytes, history, input order and synchronized-output boundaries. A gap or RESYNC releases the obsolete outstanding transaction and forces a fresh snapshot. Ignore late ACKs below the current outstanding sequence. A future ACK is invalid. Avoid an ACK deadlock on a partially sent frame by finishing it before the replacement. For the prototype close a stream still awaiting ACK 10 seconds after the complete frame was written. Send CLOSED with reason 6. On receiving CLOSED, discard pending requests and any partial frame for that ID.

Schedule ready streams in rotating order, one fragment per visit, with bounded extra service for focus. Start with 1,024 live streams and 16 MiB of outbound staging per connection. Defer encoding until space is available, preserving dirty state. Reject excess opens explicitly. Measure the limits and tune them before freezing v1. Generate large snapshots on demand from a consistent view. Avoid allocating the maximum per subscription. A blocked pipe cannot provide per-stream isolation by itself. The daemon must keep reading, retire laggards and bound each viewer's queue. Test a stalled daemon separately from a stalled viewer.

## Worked example and first fixtures

To subscribe to `@4`, `%7` for interactive use on focused stream 9 after the handshake, send these 26 bytes.

```text
00 00 00 0a  10 00 00 00  00 00 00 09  00 00 00 00
00 00 00 04  00 00 00 07  01 01
```

Expect SNAPSHOT 1 → ACK 1 → UPDATE 2 with base 1 → ACK 2. A receiver still at 1 that gets an update based on 2 requests RESYNC, keeps the prior screen visible and accepts a new full snapshot before proceeding.

Before freezing the format, check in binary fixtures with expected decoded screens for this exchange, fragmented wide text, a blank styled row, cursor-only movement, alternate screen, resize, two interleaved streams, resync without ACK, close during snapshot and stale target input. Include invalid lengths, repeat overflow, bad UTF-8 and unauthorized input. Require independent decoding outside tmux.

## Deliberate omissions

No scrollback retrieval, application mouse or focus reporting, clipboard commands, link metadata, progress notifications, image payloads, compression or browser envelope in v0. Preserve application history at its configured tmux limit. Design paged history with stable anchors and explicit truncation before browser cutover. Promote missing application events to ordered protocol messages where required. They cannot be derived reliably from final pixels.
