# Plan: move market data from DNSE MDDS to MBS S24

Status: **switched to `mbs`** (2026-12-04). `config.json` now has `"feed": "mbs"`, and `"dnse"` is the rollback. The switch followed two shadow sessions (section 10). The deployed bot changes feed only when it is rebuilt and restarted with the MBS login in its `.env`.

## 1. Summary

MBS can feed this bot. On live data its books matched the books our DNSE parser produced:
493 of 499 stream books for the watch list were identical in price and quantity, and floor,
ceiling and reference matched on 26 of 26 symbols.

It is not a drop-in swap. The MBS broker **replays nothing** after a subscribe, so the bot
must seed state from an HTTP snapshot on every connect. Without that, quiet warrants have no
book and **their alerts stay silent**.

Recommended shape: a new `mbs` package next to `dnse`, selected by a setting, with DNSE kept
as fallback until MBS has run through full sessions.

### Decisions (2026-12-03)

| Question | Decision |
|---|---|
| Cutover | A setting picks `dnse` or `mbs`. Shadow run first; DNSE stays as manual rollback |
| MBS login | The MBS **vault guest** account (`username_mbs_public` in the `trading-client-go` vault), supplied to the bot as `MBS_MQTT_USER` / `MBS_MQTT_PASS`. Market data only. Not the `mbs_mqtts24` login hardcoded in `trading-client-go`. **Tested 2026-12-03, 11:38** (section 3.4): connects, subscribes and streams correctly |
| Warrant with no trade today | Alert anyway: apply the 200 VND filter to the reference price until the first trade (section 5.3) |
| DNSE scaling bug | Fixed now, ahead of the migration (section 7) |

## 2. What differs

| Topic | DNSE MDDS (today) | MBS S24 |
|---|---|---|
| Endpoint | `wss://datafeed-krx.dnse.com.vn/wss` | `wss://mkt-stream-web.mbs.com.vn/wss`, `Origin: https://mkt-stream-web.mbs.com.vn` |
| Topics | `quotes/krx/mdds/{stockinfo,topprice,tick}/v1/roundlot/symbol/<S>` | `mkt/quote/main/<S>`, `mkt/lasttrade/main/<S>` |
| Envelope | protobuf wrapper, fields 41 / 45 / 46 | `Wrappers{1: Any{1: type_url, 2: value}}` |
| Price unit | thousands of VND (float) | **VND** (integer on stream, double in snapshot). No scaling |
| Quantity unit | lots, we multiply by 10 | **shares**. No multiplier |
| Replay on subscribe | retained last value for every topic | **none** (0 of 5,442 publishes flagged retained) |
| Ceiling / floor / reference | StockInfo on stream | **snapshot only** |
| Empty side | levels left out | 3 slots present, each holding only its index |
| Subscribe | batches of 100 topics | wildcard accepted; 1,506 topics in one frame got the socket closed (1006) |
| Arrival | baseline | behind DNSE on identical books: p10 9 ms, p50 84 ms, p90 881 ms (n=485) |

## 3. MBS wire format

### 3.1 Stream messages

| `type_url` suffix | Topic | Fields used | Action |
|---|---|---|---|
| `mkt.StockQuoteTick` | `mkt/quote/main` | 1 header; 3 bids, 4 asks (repeated `{1 price, 2 qty, 3 index, 4 colour}`); 5 total volume; 6 total value; optional 2 embedded trade | book |
| `mkt.LastTrade` | `mkt/lasttrade/main` | 1 header; 2 price; 3 qty; 4 total volume; 8 total value; 9 side code | trade |
| `mkt.ForeignerRoom` | `mkt/quote/main` | 2 total room; 3 current room | ignore |
| `mkt.ForeignNet` | `mkt/quote/main` | not decoded | ignore |

Header: 1 epoch ms; 2 date `YYYYMMDD`; 3 time `HHMMSSmmm`; 6 symbol.

Rules the parser must follow:

- **Timestamp:** build it from header fields 2 and 3 in ICT. Field 1 is 7 hours behind true UTC.
- **Book:** a StockQuoteTick with level slots replaces the whole book. HOSE sends 3 slots per
  side, HNX / UPCOM stocks and derivatives send 10.
- **Empty level:** a slot with only an index. Drop it.
- **Empty book:** all slots present and all empty. Deliver it as depth with no bids and no
  asks. Seen live on warrants, and it closes the MBS side of the gap in `empty-books.md`.
- **Header only, no slots:** seen about every minute on 8-character ETF symbols (`E1VFVN30`,
  `FUE...`). It is **not** an empty book. Ignore it.
- **Embedded trade (field 2):** ignore it and take trades from `mkt/lasttrade`, so a tick is
  not logged twice.

### 3.2 Snapshot

`POST https://mkt-api-web.mbs.com.vn/mktservice.MarketDataService/GetStreamPriceInfoFull`,
`Content-Type: application/grpc-web+proto`. Request: `{1: request id, 2: repeated symbol}`.
It answered without credentials. All 482 listed warrants came back in one request
(0.29 s, 323 KB).

| PriceInfoFull field | Content |
|---|---|
| 1 | symbol |
| 2 basic | **8 floor, 9 ceiling, 10 reference**; for warrants 20 underlying, 21 issuer, 23 maturity, 24 last trading date, 25 ratio, 26 exercise price |
| 3 quotes | 2 bid side, 3 ask side; each `5 levels {1 index, 2 price, 3 qty}` |
| 4 last sale | 4 price, 5 qty, 6 time (**absent when there was no trade today**; price then looks like the reference) |
| 5 summary | 3 reference, 4 open, 5 high, 6 low, 7 close, 8 average, 20 total volume, 21 total value |
| 7 foreign | 3 buy qty, 4 sell qty, 5 current room, 6 total room |

Prices are `DoubleValue` in VND; an empty wrapper means zero.

### 3.3 How the S24 web board connects

Read from the public site's scripts on 2026-12-03: `mqtt.js` in the browser, MQTT 3.1.1 over
`wss://<host>:<port>/wss`, clean session, keep-alive 600 s, reconnect every 1 s with the
library's default resubscribe, client ID `web_<random>`, protobuf payloads, topics under
`mkt/quote/main/`, `mkt/lasttrade/main/`, `mkt/index/` and `mkt/general/`. Host and login are
loaded at run time and were not traced. The broker software is not known.

### 3.4 Live subscribe / SUBACK / reconnect test (vault guest account, 2026-12-03 11:38 ICT)

A standalone `paho` client (not yet part of this repo) ran five checks against the live
broker with the vault guest account. Market closed for lunch partway through (from 11:30),
which explains the quiet windows below.

| Check | Result |
|---|---|
| Connect | CONNACK accepted, 127 ms |
| Subscribe `mkt/quote/main/#` + `mkt/lasttrade/main/#` | SUBACK `[0, 0]`, 23 ms; first message 101 ms later; 232 messages in the next 15 s |
| Forced drop, reconnect **without** resubscribing | reconnected in 0.3 s; **zero** messages in the next 8 s — confirms no resubscribe means no data, even on a fresh session |
| Resubscribe after that reconnect | SUBACK `[0, 0]`, 6 ms; data resumed (210 messages in 10 s) |
| Subscribe 502 symbols individually (1,004 topics, batches of 100, 150 ms apart — the same pacing `dnse` already uses) | **11 batches, 0 refused**, 1.6 s total. This is the fix for the "1,506 topics in one frame closes the socket" failure in section 2; batching avoids it |
| 40 s simulated outage | paho's own keepalive (30 s) caught the drop; reconnected 5.3 s after the network returned; resubscribe (same 502 symbols) again clean, 0 refused |
| Two sessions, one account, concurrently | both stayed connected and subscribed for 10 s with no sign the second kicked the first — a shadow run and the production run can share the guest account if needed |

Conclusion: paho's ordinary `AutoReconnect` plus a resubscribe in `OnConnect` (as `dnse`
already does) is sufficient. No MBS-specific reconnect logic is needed beyond always
resubscribing and reseeding (5.2).

## 4. Do not copy these from `trading-client-go`

| Problem | Effect | Instead |
|---|---|---|
| The hand-written MQTT client drops packets split across WebSocket frames | lost and garbled messages (seen on the first capture) | use paho, as `dnse` does |
| `market_data.proto` declares floor / ceiling / reference as fields 10 / 11 / 12; the wire has 8 / 9 / 10 | the "FloorPrice holds the reference" workaround; ceiling and floor are never read | use 8 / 9 / 10 |
| `mktservice.*` MQTT prices are multiplied by 1000 | the May 2026 captures there show VND already | no scaling |
| It listens on `market/ticker/<S>` | no message arrived there in any capture today, wildcard included | use the `mkt/...` topics |
| The probe and priceboard carry an MQTT password in source | must not be copied into this repository | environment variables |

## 5. Design

### 5.1 Files

| File | Content |
|---|---|
| `mbs/wire.go` | decoder for the two stream types and the snapshot; no new dependency |
| `mbs/stream.go` | paho client with the same lifecycle surface as `dnse` (epoch, callbacks, health) |
| `mbs/snapshot.go` | gRPC-web request, retry, mapping to `domain.Quote` |
| `mbs/testdata/` | fixtures cut from `docs/mbs-captures/` |
| `main.go` | feed selection (`feed: dnse \| mbs`), feed-neutral channel names, seeding order |
| `scanner/scanner.go`, `config.json` | `feed` setting |
| `dashboard/web/index.html` | header no longer hard-codes "DNSE KRX" |

`alerts`, `mm`, `iv` and `scanner` logic need no change: they already work in VND and shares.
Warrant metadata stays on SSI iBoard.

`main.go` used to key behaviour on the strings `mdds_trade` and `mdds_replay` (stale replay
filter, tick log). They are now `domain.ChannelTrade`, `ChannelBook` and `ChannelReplay`
("trade", "book", "replay"), used by both feeds, plus `ChannelSnapshot` for seed quotes.

### 5.2 Connect and reconnect

1. Connect and subscribe `mkt/quote/main/<S>` and `mkt/lasttrade/main/<S>` for each of our symbols, in batches of 100 topics 150 ms apart (verified in 3.4). Wildcards also work but deliver every symbol on the exchange, so the per-symbol form is used.
2. Request the snapshot for every warrant and underlying.
3. Apply a snapshot symbol only if no stream message for it arrived after the request was sent.
4. **Only then** call `AlertEngine.FeedUp`, which starts the 30 s hold. DNSE calls it on
   connect; MBS must not, because books held from before a drop may be wrong.
5. If the snapshot fails, stay in feed-down and retry.

While connected:

- Re-request the snapshot every 60 s. Delivery is QoS 0 with no replay, so one lost message on
  a quiet warrant would otherwise leave a wrong book until the next change. Log differences.
- Request it again before the open (08:30) so ceiling, floor and reference are today's.
- Take the last price from the snapshot only when last-sale field 6 is dated today.

Why seeding matters: in a 150 s capture, 8 of the 13 monitored warrants sent no message at all.

### 5.3 Alerts before the first trade

Today `EvaluateAlerts` drops a warrant whose last price is 200 VND or less, and a warrant
with no trade today has a last price of zero, so it is never alerted. New rule: when there is
no trade today, use today's reference price for that filter. Book rules (missing side, spread)
then run from the open.

- Put this in `main.go`, so it applies to both feeds and the shadow run compares like with
  like. This changes DNSE alert behaviour too.
- Ceiling and floor exemptions keep using the last traded price only.
- The 200 VND filter stays. On 2026-12-03 only 5 of the 13 watched warrants had a reference
  above 200 (`CHDB2610`, `CMWG2621`, `CSTB2624`, `CVHM2615`, `CVIC2607`).
- This adds no separate "no trade" alert.

## 6. Phases

| # | Work | Done when |
|---|---|---|
| 0 | Fix the live DNSE scaling bug (section 7). Independent of the migration | **done 2026-12-03** (commit `5bed9c4`) |
| 1 | `mbs/wire.go` with fixture tests, including empty book, header-only and 10-level cases | **done 2026-12-03**: tests pass on captured packets, truncated and corrupted input never panics |
| 2 | **done 2026-12-03**. `mbs/stream.go` and `mbs/snapshot.go`, broker stub tests for reconnect and seeding. Guest account, paho and batched subscribe already verified live (3.4); this phase is the real client built the same way | forced drop recovers and reseeds in this repo's own tests |
| 3 | **done 2026-12-03**. Wire into `main.go` behind `feed`, default `dnse`; add the no-trade rule (5.3) | both feeds start from the same binary; rule covered by a test |
| 4 | **done 2026-12-03/04**. Shadow run: a second instance on MBS with Zalo disabled and its own ports and logs | over full sessions, alert logs match DNSE or each difference is explained (section 10) |
| 5 | **done 2026-12-04** (on the operator's decision, after 2 sessions instead of a week). `config.json` `feed: mbs`; `feed: dnse` is the rollback | the deployed bot is rebuilt and restarted with the MBS login in `.env` |

### 5.4 What was built (2026-12-03)

| Piece | Where | Notes |
|---|---|---|
| Decoder | `mbs/wire.go` | no new dependency; hand-written bounded protobuf reader |
| Snapshot | `mbs/snapshot.go` | gRPC-web POST, 500 symbols per request, 32 MiB cap |
| Stream | `mbs/stream.go` | paho; subscribe, then seed, then `OnReady`; re-seed every 60 s |
| Feed switch | `feed.go`, `config.json` `"feed"`, flag `-feed` | default `dnse`; unknown value or missing login refuses to start |
| Login | `MBS_MQTT_USER`, `MBS_MQTT_PASS` | read from the environment or the git-ignored `.env` (`envfile.go`); never in source |
| No-trade rule | `alertFilterPrice` in `main.go` | last price, else reference price, for the 200 VND filter |
| Dashboard | `dashboard/web/index.html` | header no longer says "DNSE KRX" |
| Live check | `MBS_LIVE=1 go test ./mbs -run TestLiveBroker -v` | login, batched subscribe, SUBACK, seed, ready; needs no open market |

Behaviour worth knowing:

- **Feed-down until seeded.** For MBS the alert engine is told the feed is down when a
  connection attempt starts and is told it is up only from `OnReady`, after the SUBACKs and the
  snapshot. DNSE keeps its old behaviour (up on connect).
- **Stream beats snapshot.** A snapshot request records a sequence number. A symbol whose book
  or trade arrived on the stream after that is not overwritten by the (older) snapshot. A
  sequence is used instead of a timestamp because the Windows clock is too coarse to order a
  message against a request a millisecond earlier; this showed up as a flaky test.
- **Session bounds are always applied.** The stream never carries ceiling, floor or reference,
  so every snapshot refreshes them (this also covers the 08:30 refresh).
- **Unchanged books are not re-delivered**, on the stream or by a re-seed. A re-seed that finds a
  differing book logs a warning ("a stream message was lost?") and applies it.
- **Subscribe not fully acknowledged** (any refusal) keeps `SubscribedOK()` false, so the existing
  supervisor rebuilds the connection after 45 s.
- **Snapshot keeps failing:** retried with 2 s to 20 s backoff; the feed stays down, and the
  supervisor rebuilds the connection at 45 s.
- **Not handled:** a bot left running across midnight keeps yesterday's last price for a warrant
  that has not traded yet today (the snapshot does not overwrite it, because that price is not
  today's). This is an existing property of the board state, not new with MBS; restart daily.

First live run of the built client (11:59 ICT, lunch break): login, 52 topics in one batch with
0 refused, 26 of 26 symbols seeded, ready after 112 ms; 26 had session bounds, 26 had a book
and 22 had traded today.

## 7. Bug found in the current DNSE path (fixed)

`domain.ScalePriceToVND` multiplies a warrant price by 1000 only when it is below 10. DNSE
sends thousands, so a warrant at 10,000 VND or more was left unscaled. `CVIC2516` was parsed
as 25.9 while SSI showed 25,900, and its ceiling (32,390) was scaled correctly, so price and
bounds disagreed by 1000x. It was the only such warrant on the board on 2026-12-03. It is not
on the watch list, but its IV and scanner ranking were wrong.

Fix: every DNSE price (book, last, expected, bounds) now goes through `scaleMddsPrice` in
`dnse/dnse.go`, a fixed x1000 for everything except futures. Covered by
`TestWarrantPricesOfTenThousandVNDOrMoreAreScaled`; all tests pass. Checked on the live feed
at 11:06 ICT: `CVIC2516` bid 26,820, ask 27,100, last 25,900. The running bot needs a rebuild
and restart to pick it up.

## 8. Not yet verified

- Whether the **login in `.env`** is the vault guest account or the `mbs_mqtts24` one is up to the
  operator; the code is login-agnostic. Section 1 recommends the guest account.
- The book and snapshot captures in sections 2–3.2 still used the `mbs_mqtts24` login (its
  origin is unconfirmed: the name suggests the S24 web board, but the username was not found
  in the S24 site's scripts or stored settings). The vault guest account was separately
  confirmed in 3.4 to connect, subscribe and stream; it was not yet used to re-run the book
  comparison against DNSE. Worth one more pass before phase 2, but low risk: MQTT is
  account-agnostic once connected, so the wire format should not differ by login.
- ~~ATO / ATC encoding~~: verified 2026-12-04 (section 10).
- Reconnect over a full day. Neither shadow session had a drop, so only 3.4's forced drop and
  40 s outage have been seen live.
- ~~Snapshot before the open~~: at 08:29 it seeded 502 of 502 symbols with bounds and books.
  Lunch break not checked.
- Meaning of the LastTrade side code (not used by alerts).
- StockQuoteTick fields 7-11 (high, low, open, average) are inferred; not needed.
- Whether MBS permits this use of the S24 account and snapshot endpoint. Both are web-app
  interfaces without a published contract, so they can change without notice.

## 9. Captures

In `docs/mbs-captures/` (market data only, no credentials):

| File | Content |
|---|---|
| `stream_20261203_1041_watchlist.txt` | 150 s, 13 warrants and 13 underlyings; `ms\|PUB\|retain\|qos\|topic\|base64` |
| `stream_20261203_1049_edge_cases.txt` | one each: 10-level stock, header-only ETF, empty warrant book |
| `snapshot_20261203_1051_sample.grpcweb.bin` | raw snapshot response for `CACB2616`, `CVPB2619`, `CVIC2516`, `ACB` |

## 10. Shadow runs (2026-12-03 and 2026-12-04)

Two instances of the same binary ran from `D:\Documents\Zalo-bot-trial`, one per feed, with
Zalo disabled. On 2026-12-03 they ran 13:00 to the close; on 2026-12-04 from 08:29 to the
close. On 2026-12-04 a second MBS session (`tools/mbscapture`) recorded every raw last-trade
frame, and every frame in 08:55-09:20 and 14:25-14:50, for an independent check.

| 2026-12-04 | DNSE | MBS |
|---|---|---|
| Alerts | 2 | 2 (same fire/resolve, `SPREAD_HIGH` `CHDB2610` 09:17:33) |
| CW trades | 10,689 | 10,675, all matching DNSE on price and qty |
| CW trades only on this feed | 14 | 0 |
| Trades logged 09:00-09:15 | 0 | 0 (11,274 indicative frames dropped) |
| Trades 14:30-14:45 / closing match at 14:45 | 1 / 268 | 1 / 268 |
| Disconnects, rebuilds | 0 | 0 |

Findings:

- **Auctions.** During ATO and ATC the last-trade topic carries the indicative match: price,
  matchable volume as qty, and an unchanged cumulative volume (0 in ATO). On 2026-12-03, before
  the fix, these logged as about 270 fake trades in 14:30-14:45. `mbs/stream.go` now drops a
  last-trade frame inside an auction window (by exchange time) unless its cumulative volume
  grows (commit `1ded280`). The book topic needs no special case: no ATO book was crossed.
- **MBS drops some trades at the broker.** Each trade carries the running volume, so
  `TotalVol > previous + Qty` shows a lost trade. The bot logs this as "Trade stream gap". On
  2026-12-04 the bot's session and the capture session showed identical gaps (16 in
  09:15-09:20), and no frame was rejected by the decoder. The loss is therefore upstream and
  applies to every subscriber. Over the day: 433 gaps (415 on stocks, 18 on warrants), and 14 CW
  trades (0.13%) absent against DNSE, 8 of them in the 13:00:01-03 reopen burst.
- **Books are probably conflated the same way.** The 60 s re-seed corrected 94 books over the
  day, mostly fast underlyings (SHB, SSB). It brings them back within a minute.
- **Consequence.** Book state, last price and alerts match DNSE. The tick log
  (`board_iv_ticks.csv`) and anything that counts trades can miss a trade in busy moments.
  Cumulative volume stays correct.

Archived logs: `D:\Documents\Zalo-bot-trial\archive-2026-12-03\` and
`D:\Documents\Zalo-bot-trial\{dnse,mbs}\logs` (2026-12-04), raw capture
`D:\Documents\Zalo-bot-trial\capture\mbs_20261204.tsv`. Re-analyse it with
`go run ./tools/mbscapture/analyze -in <file> [-from HH:MM -to HH:MM] [-symbol S]`.
