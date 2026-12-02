# Known gap: a fully empty order book is invisible

Status: **open, unconfirmed on the wire**. Found 2026-12-02 while hardening MDDS reconnect.

## What happens

DNSE publishes the order book as a "top price" message (Wrapper field 46) that lists the
price levels on each side. `parseMddsTopPrice` in `dnse/dnse.go` only marks a message as a
book (`isQuote`) when it contains at least one level. A message with **no levels on either
side** is therefore discarded in `handleMddsPublish` without a log line.

| Book state | Message carries | Zalo-bot sees it? |
|---|---|---|
| both sides present | levels on both sides | yes |
| only bids, or only asks | levels on one side | yes. `BoardState.OnQuote` replaces the whole book, so the empty side is cleared and `NO_BID` / `NO_ASK` can fire |
| **nothing on either side** | zero levels (if DNSE sends it at all) | **no, the message is dropped** |

## Consequence

If a market maker pulls every order from a covered warrant and DNSE sends an empty book,
the previous non-empty book stays in memory with `HasDepth = true`. `NO_BOTH_SIDES` can
then never fire from live data, and the warrant keeps looking quoted. That is a real
compliance failure that would go unreported.

The comment in `BoardState.OnQuote` about empty sides describes the one-sided case only.

## What was measured

Read-only probe, 2026-12-02 11:37 ICT (lunch break, so every frame is the broker's retained
last value). Subscribed to the roundlot top-price topic of 476 covered warrants taken from
the previous day's board log, 25 s:

| Frames | Count |
|---|---|
| received | 476 (all retained, one per warrant; 0 warrants silent) |
| both sides present | 378 |
| bids only | 72 |
| asks only | 26 |
| **no levels on either side** | **0** |
| containing a price-0 level (ATO/ATC style placeholder) | 0 |

One-sided books are common (about 20 %) and handled correctly. No fully empty book existed
in this sample.

## What is not known

A zero in that table does not say which of these is true:

1. DNSE sends a zero-level top-price message when a book empties, and none was empty at the
   time of the probe.
2. DNSE never sends one. The last non-empty book would then remain as the retained value,
   and no client could tell the book emptied.
3. DNSE encodes an empty book some other way (a placeholder level, a different field).

The parser must not be changed until this is known, because each case needs a different fix
and the wrong one could clear healthy books.

## How to settle it

Capture raw top-price frames during a live session while a warrant's maker has withdrawn
both sides, for example around the 09:00 open or the 14:30 close, or whenever
`NO_BOTH_SIDES` shows on the dashboard. For each frame log the topic, the retained flag,
the payload length and the first bytes in hex, and count levels per side.

- trading-client-go has probes for this on `origin/master`:
  `cmd/probes/dnse_rawtap` (with `-capture`) and `cmd/probes/mdds_retain_probe`.
- The probe used for the table above subscribes to `quotes/krx/mdds/topprice/v1/roundlot/symbol/<SYM>`
  with the public broker login, waits for the retained replay and classifies each frame by
  level count. It is simple to rebuild from `ParseDNSEProto`.

## Fix sketch, once confirmed

- Case 1: let `ParseDNSEProto` report "a top-price message arrived" separately from "it had
  levels", and deliver it as a depth update with empty `Bids` / `Asks`. Add a test with a
  zero-level frame, and a replay test so a retained empty book after reconnect is handled.
- Case 2: the feed cannot show an emptied book. Alerting would need another source, for
  example a periodic REST book snapshot, and this note should say so.
- Case 3: parse the placeholder and treat it as no level.
