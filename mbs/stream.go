package mbs

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/telemetry"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// Names put on domain.Quote. The consumer keys behaviour on RawChannel, so they are
// feed-neutral: the DNSE feed uses the same ones.
const (
	Exchange        = "MBS"
	ChannelBook     = domain.ChannelBook
	ChannelTrade    = domain.ChannelTrade
	ChannelSnapshot = domain.ChannelSnapshot
)

// DefaultBrokerURL is the S24 board's MQTT-over-WebSocket endpoint.
const (
	DefaultBrokerURL = "wss://mkt-stream-web.mbs.com.vn/wss"
	brokerOrigin     = "https://mkt-stream-web.mbs.com.vn"
)

const (
	quoteTopicPrefix = "mkt/quote/main/"
	tradeTopicPrefix = "mkt/lasttrade/main/"

	subscribeQoS byte = 0
	// A single SUBSCRIBE carrying all ~1,500 topics got the socket closed (1006) in the
	// 2026-12-03 tests; batches of 100 at 150 ms (the pacing the dnse client uses) did not.
	subscribeBatchSize = 100

	keepAlive           = 30 * time.Second
	pingTimeout         = 10 * time.Second
	connectTimeout      = 15 * time.Second
	maxReconnectBackoff = 15 * time.Second
	snapshotTimeout     = 25 * time.Second
	logName             = "MBS-Stream"
)

// Timing knobs. Vars only so tests can shorten them.
var (
	subscribeBatchDelay = 150 * time.Millisecond
	subackWait          = 15 * time.Second
	reseedInterval      = 60 * time.Second
	seedRetryMin        = 2 * time.Second
	seedRetryMax        = 20 * time.Second
)

// ErrNoCredentials is returned by Connect when the MQTT login is missing.
var ErrNoCredentials = errors.New("MBS MQTT login missing: set MBS_MQTT_USER and MBS_MQTT_PASS")

// Client streams MBS books and trades.
//
// The broker keeps no state for a clean session and replays nothing after a
// SUBSCRIBE, so every connect must (1) subscribe again and (2) seed every symbol from
// the HTTP snapshot. OnReady fires only after both are done: until then the consumer
// must treat the feed as down, because any book it still holds from before a drop may
// be wrong.
type Client struct {
	BrokerURL string
	Username  string
	Password  string
	Snapshots Fetcher

	Symbols []string
	// PrioritySymbols are subscribed first after every (re)connect.
	PrioritySymbols []string
	OnQuote         func(symbol string, quote domain.Quote)

	// Lifecycle callbacks. They run on their own goroutines and must not block.
	OnReady        func(epoch uint64) // subscribed and seeded: the feed can be trusted again
	OnDisconnected func(err error)    // the MQTT session dropped; paho will retry

	client    mqtt.Client
	mu        sync.Mutex
	isClosing bool
	syms      map[string]*symState

	epoch           atomic.Uint64
	gen             atomic.Uint64 // cancels superseded session goroutines
	seq             atomic.Uint64 // orders stream messages against snapshot requests
	ready           atomic.Bool
	connectedAtNano atomic.Int64
	lastMsgNano     atomic.Int64
	drops           atomic.Int64 // last-trade publishes the decoder discarded
	indicative      atomic.Int64 // auction indicative-match messages ignored
}

// symState is what the client remembers per symbol, guarded by Client.mu.
type symState struct {
	// Sequence numbers of the last book and trade the stream delivered. A sequence
	// is used, not a timestamp: on Windows the clock is too coarse to order a message
	// against a request that happened a millisecond earlier.
	bookSeq  uint64
	tradeSeq uint64
	bookFP   string // fingerprint of the last book handed to the consumer

	// streamVol is the cumulative volume of the last streamed trade. Each trade carries
	// the running total, so a jump larger than the trade's own quantity means a trade
	// before it never reached us. Only the stream feeds it, so a snapshot cannot hide
	// a gap.
	streamVol int64
	// totalVol is the highest cumulative volume seen from the stream or a snapshot:
	// what an auction message must exceed to count as a trade.
	totalVol int64
}

// maxDropDumps bounds how many undecodable-as-trade payloads are dumped to the log.
const maxDropDumps = 20

// NewClient returns a client for brokerURL ("" selects DefaultBrokerURL).
func NewClient(brokerURL string, snapshots Fetcher) *Client {
	if brokerURL == "" {
		brokerURL = DefaultBrokerURL
	}
	return &Client{BrokerURL: brokerURL, Snapshots: snapshots, syms: map[string]*symState{}}
}

func logInfo(msg string) { telemetry.GetSystemLogger().Info(logName, msg) }
func logWarn(msg string) { telemetry.GetSystemLogger().Warn(logName, msg) }

// Epoch counts the MQTT sessions established so far (0 before the first).
func (c *Client) Epoch() uint64 { return c.epoch.Load() }

// SubscribedOK reports that the current session is fully subscribed and seeded. The
// stream supervisor treats a socket that stays false here as unusable.
func (c *Client) SubscribedOK() bool { return c.ready.Load() }

// ConnectedAt is when the current MQTT session was established (zero before the first).
func (c *Client) ConnectedAt() time.Time { return nanoTime(c.connectedAtNano.Load()) }

// LastMessageAt is when the last publish arrived on any topic (zero if none).
func (c *Client) LastMessageAt() time.Time { return nanoTime(c.lastMsgNano.Load()) }

func nanoTime(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

func (c *Client) isCurrent(client mqtt.Client) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.client != nil && c.client == client
}

// StartMarketData sets the symbols and callback and connects.
func (c *Client) StartMarketData(symbols []string, onQuote func(string, domain.Quote)) error {
	c.mu.Lock()
	c.Symbols = append([]string(nil), symbols...)
	c.OnQuote = onQuote
	c.mu.Unlock()
	return c.Connect()
}

// Connect opens the MQTT session. paho then reconnects by itself; every (re)connect
// runs onConnect.
func (c *Client) Connect() error {
	if c.Username == "" || c.Password == "" {
		return ErrNoCredentials
	}
	if c.Snapshots == nil {
		return errors.New("MBS client has no snapshot source")
	}
	c.mu.Lock()
	old := c.client
	c.client = nil
	c.isClosing = false
	c.mu.Unlock()
	if old != nil {
		c.gen.Add(1)
		old.Disconnect(250)
	}

	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	opts := mqtt.NewClientOptions()
	opts.AddBroker(c.BrokerURL)
	opts.SetClientID(fmt.Sprintf("web_%x", rnd))
	opts.SetUsername(c.Username)
	opts.SetPassword(c.Password)
	opts.SetProtocolVersion(4)
	opts.SetTLSConfig(&tls.Config{InsecureSkipVerify: false})
	opts.SetKeepAlive(keepAlive)
	opts.SetPingTimeout(pingTimeout)
	opts.SetConnectTimeout(connectTimeout)
	// paho's default reconnect backoff grows to ten minutes; bound it.
	opts.SetAutoReconnect(true)
	opts.SetMaxReconnectInterval(maxReconnectBackoff)
	opts.SetHTTPHeaders(http.Header{
		"Origin":     []string{brokerOrigin},
		"User-Agent": []string{"Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0 Safari/537.36"},
	})
	opts.SetConnectionLostHandler(func(client mqtt.Client, err error) {
		if !c.isCurrent(client) {
			return
		}
		c.ready.Store(false)
		logWarn(fmt.Sprintf("Connection lost: %v; paho will retry (max interval %s)", err, maxReconnectBackoff))
		c.mu.Lock()
		cb := c.OnDisconnected
		c.mu.Unlock()
		if cb != nil {
			cb(err)
		}
	})
	opts.SetReconnectingHandler(func(client mqtt.Client, _ *mqtt.ClientOptions) {
		if c.isCurrent(client) {
			logInfo("Reconnect attempt starting")
		}
	})
	opts.OnConnect = c.onConnect
	opts.SetDefaultPublishHandler(c.handlePublish)

	client := mqtt.NewClient(opts)
	c.mu.Lock()
	c.client = client
	c.mu.Unlock()
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return token.Error()
	}
	return nil
}

// onConnect runs on every connect and reconnect. The session is clean, so the broker
// has forgotten every subscription and nothing is replayed.
func (c *Client) onConnect(client mqtt.Client) {
	if !c.isCurrent(client) {
		return
	}
	epoch := c.epoch.Add(1)
	gen := c.gen.Add(1) // cancels the session goroutine of an earlier epoch
	c.ready.Store(false)
	c.connectedAtNano.Store(time.Now().UnixNano())

	c.mu.Lock()
	// Forget what was delivered: the first book and snapshot of the new session must
	// reach the consumer even when identical to the last one before the drop.
	c.syms = map[string]*symState{}
	symbols := append([]string(nil), c.Symbols...)
	priority := append([]string(nil), c.PrioritySymbols...)
	c.mu.Unlock()

	logInfo(fmt.Sprintf("Connected to MBS MQTT broker (epoch %d)", epoch))
	go c.session(client, symbols, priority, epoch, gen)
}

// aborted reports whether a session goroutine must stop: the client is closing, a
// newer connect superseded it, or the socket is down.
func (c *Client) aborted(client mqtt.Client, gen uint64) bool {
	c.mu.Lock()
	closing := c.isClosing
	c.mu.Unlock()
	return closing || c.gen.Load() != gen || !client.IsConnectionOpen()
}

// session subscribes, seeds, signals readiness and then keeps re-seeding until the
// connection or generation ends.
func (c *Client) session(client mqtt.Client, symbols, priority []string, epoch, gen uint64) {
	topics := buildTopics(symbols, priority)
	if len(topics) == 0 {
		return
	}
	if !c.subscribeAll(client, topics, gen) {
		return
	}
	if !c.seedUntilDone(client, symbols, gen) {
		return
	}
	if c.aborted(client, gen) {
		return
	}
	c.ready.Store(true)
	c.mu.Lock()
	cb := c.OnReady
	c.mu.Unlock()
	if cb != nil {
		cb(epoch)
	}

	t := time.NewTicker(reseedInterval)
	defer t.Stop()
	for range t.C {
		if c.aborted(client, gen) {
			return
		}
		c.reseed(symbols, gen, false)
	}
}

// buildTopics lists both topics of every symbol, priority symbols first.
func buildTopics(symbols, priority []string) []string {
	in := make(map[string]bool, len(symbols))
	for _, s := range symbols {
		in[s] = true
	}
	seen := make(map[string]bool, len(symbols))
	ordered := make([]string, 0, len(symbols))
	for _, list := range [][]string{priority, symbols} {
		for _, s := range list {
			if in[s] && !seen[s] {
				seen[s] = true
				ordered = append(ordered, s)
			}
		}
	}
	topics := make([]string, 0, 2*len(ordered))
	for _, s := range ordered {
		topics = append(topics, quoteTopicPrefix+s, tradeTopicPrefix+s)
	}
	return topics
}

type batch struct {
	filters map[string]byte
	token   mqtt.Token
	failed  bool
}

// subscribeAll sends the topics as paced batches and waits for every SUBACK. It
// retries failed batches once and reports whether all topics were accepted.
func (c *Client) subscribeAll(client mqtt.Client, topics []string, gen uint64) bool {
	started := time.Now()
	var batches []*batch
	for i := 0; i < len(topics); i += subscribeBatchSize {
		end := i + subscribeBatchSize
		if end > len(topics) {
			end = len(topics)
		}
		if c.aborted(client, gen) {
			logWarn(fmt.Sprintf("Subscribe aborted after %d of %d topics: connection closed or superseded", i, len(topics)))
			return false
		}
		f := make(map[string]byte, end-i)
		for _, t := range topics[i:end] {
			f[t] = subscribeQoS
		}
		batches = append(batches, &batch{filters: f, token: client.SubscribeMultiple(f, nil)})
		if end < len(topics) {
			time.Sleep(subscribeBatchDelay)
		}
	}

	refused, errs, unacked := collectSubacks(batches)
	if errs+unacked > 0 && !c.aborted(client, gen) {
		var retry []*batch
		for _, b := range batches {
			if b.failed {
				retry = append(retry, &batch{filters: b.filters, token: client.SubscribeMultiple(b.filters, nil)})
			}
		}
		r2, e2, u2 := collectSubacks(retry)
		refused = append(refused, r2...)
		errs, unacked = e2, u2
	}
	ok := len(refused) == 0 && errs == 0 && unacked == 0
	msg := fmt.Sprintf("Subscribed to %d topics in %d batches (%v): %d refused, %d batch errors, %d batches without SUBACK",
		len(topics), len(batches), time.Since(started).Round(time.Millisecond), len(refused), errs, unacked)
	if ok {
		logInfo(msg)
	} else {
		sort.Strings(refused)
		if len(refused) > 5 {
			refused = refused[:5]
		}
		logWarn(msg + fmt.Sprintf("; refused e.g. %v", refused))
	}
	return ok
}

func collectSubacks(batches []*batch) (refused []string, errs, unacked int) {
	deadline := time.Now().Add(subackWait)
	for _, b := range batches {
		b.failed = false
		if !b.token.WaitTimeout(time.Until(deadline)) {
			unacked++
			b.failed = true
			continue
		}
		if err := b.token.Error(); err != nil {
			errs++
			b.failed = true
			continue
		}
		if st, ok := b.token.(*mqtt.SubscribeToken); ok {
			for topic, code := range st.Result() {
				if code == 0x80 {
					refused = append(refused, topic)
				}
			}
		}
	}
	return refused, errs, unacked
}

// seedUntilDone fetches the snapshot until it succeeds, backing off between tries.
// The request is sent only after the SUBACKs, so nothing that changes afterwards is
// missed: it reaches the consumer through the stream.
func (c *Client) seedUntilDone(client mqtt.Client, symbols []string, gen uint64) bool {
	wait := seedRetryMin
	for {
		if c.aborted(client, gen) {
			return false
		}
		if c.reseed(symbols, gen, true) {
			return true
		}
		time.Sleep(wait)
		if wait *= 2; wait > seedRetryMax {
			wait = seedRetryMax
		}
	}
}

// reseed fetches a snapshot and applies it. It reports whether the fetch worked.
func (c *Client) reseed(symbols []string, gen uint64, initial bool) bool {
	ctx, cancel := context.WithTimeout(context.Background(), snapshotTimeout)
	defer cancel()
	reqSeq := c.seq.Load() // stream messages numbered above this arrived after the request
	snaps, err := c.Snapshots.Fetch(ctx, symbols)
	if err != nil {
		logWarn(fmt.Sprintf("Snapshot failed: %v", err))
		return false
	}
	if c.gen.Load() != gen {
		return true // superseded while waiting; the new session seeds for itself
	}
	c.applySnapshots(snaps, symbols, reqSeq, initial)
	return true
}

// applySnapshots hands a snapshot to the consumer, symbol by symbol. The stream is
// newer than a snapshot for any symbol it delivered after the request was sent, so
// that part of the snapshot is dropped. Session bounds are never on the stream and
// are always delivered.
func (c *Client) applySnapshots(snaps []Snapshot, wanted []string, reqSeq uint64, initial bool) {
	now := time.Now()
	type out struct {
		sym string
		q   domain.Quote
	}
	var deliver []out
	var drifted []string

	c.mu.Lock()
	cb := c.OnQuote
	got := make(map[string]bool, len(snaps))
	for _, s := range snaps {
		got[s.Symbol] = true
		st := c.state(s.Symbol)
		if s.TotalVol > st.totalVol {
			st.totalVol = s.TotalVol // the baseline an auction message must beat
		}
		withBook := st.bookSeq <= reqSeq
		withTrade := st.tradeSeq <= reqSeq
		if withBook && s.HasBook {
			fp := bookFingerprint(s.Bids, s.Asks)
			if fp == st.bookFP {
				withBook = false // identical to what the consumer already has
			} else {
				if st.bookFP != "" && !initial {
					drifted = append(drifted, s.Symbol)
				}
				st.bookFP = fp
			}
		}
		q := snapshotQuote(s, now, withBook, withTrade)
		if q.HasDepth || !q.RefPrice.IsZero() || !q.Ceiling.IsZero() || !q.Floor.IsZero() || !q.LastPrice.IsZero() {
			deliver = append(deliver, out{s.Symbol, q})
		}
	}
	c.mu.Unlock()

	if cb != nil {
		for _, d := range deliver {
			cb(d.sym, d.q)
		}
	}

	missing := 0
	for _, w := range wanted {
		if !got[w] {
			missing++
		}
	}
	switch {
	case initial:
		logInfo(fmt.Sprintf("Seeded %d of %d symbols from snapshot (%d unknown to the broker)", len(snaps), len(wanted), missing))
	case len(drifted) > 0:
		sort.Strings(drifted)
		if len(drifted) > 5 {
			drifted = drifted[:5]
		}
		logWarn(fmt.Sprintf("Snapshot reseed: %d books differed from the stream (a stream message was lost?), e.g. %v; snapshot applied", len(drifted), drifted))
	}
}

// state returns the per-symbol record. Callers hold c.mu.
func (c *Client) state(sym string) *symState {
	st := c.syms[sym]
	if st == nil {
		st = &symState{}
		c.syms[sym] = st
	}
	return st
}

func bookFingerprint(bids, asks []Level) string {
	var sb strings.Builder
	for _, l := range bids {
		sb.WriteString(strconv.FormatInt(l.Price, 10))
		sb.WriteByte(':')
		sb.WriteString(strconv.FormatInt(l.Qty, 10))
		sb.WriteByte(',')
	}
	sb.WriteByte('|')
	for _, l := range asks {
		sb.WriteString(strconv.FormatInt(l.Price, 10))
		sb.WriteByte(':')
		sb.WriteString(strconv.FormatInt(l.Qty, 10))
		sb.WriteByte(',')
	}
	return sb.String()
}

func (c *Client) handlePublish(client mqtt.Client, msg mqtt.Message) {
	if !c.isCurrent(client) {
		return
	}
	now := time.Now()
	c.lastMsgNano.Store(now.UnixNano())

	msgs, err := DecodeStream(msg.Payload())
	if err != nil {
		logWarn(fmt.Sprintf("Undecodable message on %s: %v", msg.Topic(), err))
		return
	}
	// A publish on a last-trade topic that yields no trade was discarded by the decoder
	// (zero price or quantity). Dump the first few so a silent loss can be diagnosed.
	if strings.HasPrefix(msg.Topic(), "mkt/lasttrade/") && !hasTrade(msgs) && c.drops.Add(1) <= maxDropDumps {
		logWarn(fmt.Sprintf("Last-trade publish on %s produced no trade; payload %x", msg.Topic(), msg.Payload()))
	}
	for _, m := range msgs {
		switch {
		case m.Book != nil:
			c.onBook(m.Book, now, msg.Retained())
		case m.Trade != nil:
			c.onTrade(m.Trade, now, msg.Retained())
		}
	}
}

// inAuctionWindow reports whether exchange time t falls in the HOSE opening
// (09:00-09:15) or closing (14:30-14:45) auction. A zero time is not in a window.
func inAuctionWindow(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	h, m, _ := t.In(ict).Clock()
	mins := h*60 + m
	return (mins >= 9*60 && mins < 9*60+15) || (mins >= 14*60+30 && mins < 14*60+45)
}

func hasTrade(msgs []Message) bool {
	for _, m := range msgs {
		if m.Trade != nil {
			return true
		}
	}
	return false
}

func (c *Client) onBook(b *Book, now time.Time, retained bool) {
	c.mu.Lock()
	st := c.state(b.Symbol)
	st.bookSeq = c.seq.Add(1)
	fp := bookFingerprint(b.Bids, b.Asks)
	same := fp == st.bookFP
	st.bookFP = fp
	cb := c.OnQuote
	c.mu.Unlock()
	if same || cb == nil {
		return
	}
	q := bookQuote(b, now)
	q.Retained = retained
	cb(b.Symbol, q)
}

func (c *Client) onTrade(t *Trade, now time.Time, retained bool) {
	c.mu.Lock()
	st := c.state(t.Symbol)
	// During the opening and closing auctions the broker publishes the indicative
	// match (price and volume the auction would clear at) on the last-trade topic.
	// Nothing has traded, so the cumulative volume has not moved. It is not a trade
	// and must not become the last price. The real match arrives after the window
	// with the volume added.
	if inAuctionWindow(t.Time) && t.TotalVol <= st.totalVol {
		c.indicative.Add(1)
		c.mu.Unlock()
		return
	}
	st.tradeSeq = c.seq.Add(1)
	if st.streamVol > 0 && t.TotalVol > st.streamVol+t.Qty {
		logWarn(fmt.Sprintf("Trade stream gap on %s: total volume %d -> %d but this trade is only %d; %d shares missing",
			t.Symbol, st.streamVol, t.TotalVol, t.Qty, t.TotalVol-st.streamVol-t.Qty))
	}
	if t.TotalVol > st.streamVol {
		st.streamVol = t.TotalVol
	}
	if t.TotalVol > st.totalVol {
		st.totalVol = t.TotalVol
	}
	cb := c.OnQuote
	c.mu.Unlock()
	if cb == nil {
		return
	}
	q := tradeQuote(t, now)
	q.Retained = retained
	cb(t.Symbol, q)
}

// Close tears the session down and cancels any in-flight session goroutine.
func (c *Client) Close() {
	c.mu.Lock()
	c.isClosing = true
	client := c.client
	c.mu.Unlock()
	c.gen.Add(1)
	c.ready.Store(false)
	if client != nil {
		client.Disconnect(250)
	}
}

// IsHealthy reports whether the MQTT socket is really open. paho's IsConnected stays
// true while it retries, which would hide a dead connection from the supervisor.
func (c *Client) IsHealthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isClosing {
		return false
	}
	return c.client != nil && c.client.IsConnectionOpen()
}
