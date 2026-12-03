package mbs

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cw_board_iv_prod/domain"
)

// fakeFetcher stands in for the HTTP snapshot.
type fakeFetcher struct {
	mu      sync.Mutex
	calls   int
	failing int           // fail this many calls first
	gate    chan struct{} // when set, Fetch waits for it to be closed
	during  func()        // runs inside Fetch, after the request "was sent"
	snaps   func(symbols []string) []Snapshot
}

func (f *fakeFetcher) Fetch(ctx context.Context, symbols []string) ([]Snapshot, error) {
	f.mu.Lock()
	f.calls++
	fail := f.calls <= f.failing
	gate, during, snaps := f.gate, f.during, f.snaps
	f.mu.Unlock()
	if gate != nil {
		<-gate
	}
	if during != nil {
		during()
	}
	if fail {
		return nil, errors.New("snapshot unavailable")
	}
	if snaps == nil {
		snaps = defaultSnaps
	}
	return snaps(symbols), nil
}

func (f *fakeFetcher) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func defaultSnaps(symbols []string) []Snapshot {
	var out []Snapshot
	for _, s := range symbols {
		out = append(out, Snapshot{
			Symbol: s, Floor: 24090, Ceiling: 32390, Reference: 28240,
			HasBook: true,
			Bids:    []Level{{26210, 2500}},
			Asks:    []Level{{26490, 800}},
			// Last sale "today": its time is the moment of the fetch.
			LastPrice: 25900, LastQty: 100, LastTime: time.Now().In(ict), TotalVol: 200, TotalVal: 5190000,
		})
	}
	return out
}

type sink struct {
	mu sync.Mutex
	q  []domain.Quote
}

func (s *sink) add(_ string, q domain.Quote) {
	s.mu.Lock()
	s.q = append(s.q, q)
	s.mu.Unlock()
}

func (s *sink) all() []domain.Quote {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.Quote(nil), s.q...)
}

// find returns the quotes for a symbol and RawChannel.
func (s *sink) find(sym, channel string) []domain.Quote {
	var out []domain.Quote
	for _, q := range s.all() {
		if q.Symbol == sym && q.RawChannel == channel {
			out = append(out, q)
		}
	}
	return out
}

func fastTimings(t *testing.T) {
	t.Helper()
	oldBatch, oldSuback, oldReseed, oldMin, oldMax := subscribeBatchDelay, subackWait, reseedInterval, seedRetryMin, seedRetryMax
	subscribeBatchDelay, subackWait, reseedInterval, seedRetryMin, seedRetryMax = time.Millisecond, 2*time.Second, time.Hour, 20*time.Millisecond, 40*time.Millisecond
	t.Cleanup(func() {
		subscribeBatchDelay, subackWait, reseedInterval, seedRetryMin, seedRetryMax = oldBatch, oldSuback, oldReseed, oldMin, oldMax
	})
}

type rig struct {
	broker  *stubBroker
	fetch   *fakeFetcher
	client  *Client
	out     *sink
	ready   atomic.Uint64 // last epoch passed to OnReady
	readies atomic.Int64
	lost    atomic.Int64
	// readyAtLoss is what SubscribedOK reported at the instant the drop was signalled.
	readyAtLoss atomic.Bool
}

func newRig(t *testing.T, symbols ...string) *rig {
	t.Helper()
	fastTimings(t)
	r := &rig{broker: newStubBroker(t), fetch: &fakeFetcher{}, out: &sink{}}
	r.client = NewClient(r.broker.url(), r.fetch)
	r.client.Username, r.client.Password = "guest", "secret"
	r.client.OnReady = func(epoch uint64) { r.ready.Store(epoch); r.readies.Add(1) }
	r.client.OnDisconnected = func(error) { r.readyAtLoss.Store(r.client.SubscribedOK()); r.lost.Add(1) }
	r.client.Symbols = symbols
	t.Cleanup(r.client.Close)
	return r
}

func (r *rig) start(t *testing.T) {
	t.Helper()
	if err := r.client.StartMarketData(r.client.Symbols, r.out.add); err != nil {
		t.Fatal(err)
	}
}

func TestBuildTopicsPutsPrioritySymbolsFirst(t *testing.T) {
	got := buildTopics([]string{"AAA", "BBB", "CCC", "DDD"}, []string{"CCC", "ZZZ", "BBB", "CCC"})
	want := "mkt/quote/main/CCC,mkt/lasttrade/main/CCC,mkt/quote/main/BBB,mkt/lasttrade/main/BBB," +
		"mkt/quote/main/AAA,mkt/lasttrade/main/AAA,mkt/quote/main/DDD,mkt/lasttrade/main/DDD"
	if strings.Join(got, ",") != want {
		t.Fatalf("got %v", got)
	}
}

func TestConnectNeedsCredentials(t *testing.T) {
	c := NewClient("ws://127.0.0.1:1", &fakeFetcher{})
	if err := c.Connect(); !errors.Is(err, ErrNoCredentials) {
		t.Fatalf("got %v", err)
	}
}

func TestSeedsAfterSubscribeThenReportsReady(t *testing.T) {
	r := newRig(t, "CAAA2601", "CBBB2602")
	r.fetch.gate = make(chan struct{})
	r.start(t)

	waitFor(t, "both symbols subscribed", 5*time.Second, func() bool { return len(r.broker.subscribed(1)) == 4 })
	waitFor(t, "snapshot requested", 5*time.Second, func() bool { return r.fetch.callCount() == 1 })

	// The snapshot is in flight: the feed is connected but must not be trusted yet.
	time.Sleep(100 * time.Millisecond)
	if r.client.SubscribedOK() || r.readies.Load() != 0 {
		t.Fatal("ready before the snapshot was applied")
	}
	if !r.client.IsHealthy() {
		t.Fatal("socket should be healthy")
	}

	close(r.fetch.gate)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	if !r.client.SubscribedOK() {
		t.Fatal("SubscribedOK must be true once seeded")
	}

	// Seed quotes carry the bounds, book and today's last sale, on the snapshot channel.
	for _, sym := range []string{"CAAA2601", "CBBB2602"} {
		qs := r.out.find(sym, ChannelSnapshot)
		if len(qs) != 1 {
			t.Fatalf("%s: want one seed quote, got %d", sym, len(qs))
		}
		q := qs[0]
		if q.Ceiling.IntPart() != 32390 || q.Floor.IntPart() != 24090 || q.RefPrice.IntPart() != 28240 {
			t.Fatalf("%s bounds %v/%v/%v", sym, q.Floor, q.Ceiling, q.RefPrice)
		}
		if !q.HasDepth || q.BestBid.IntPart() != 26210 || q.BestAsk.IntPart() != 26490 || q.BidQty != 2500 {
			t.Fatalf("%s book %+v", sym, q)
		}
		if q.LastPrice.IntPart() != 25900 || q.Exchange != Exchange {
			t.Fatalf("%s last %v exch %q", sym, q.LastPrice, q.Exchange)
		}
	}

	broker := r.broker
	broker.mu.Lock()
	user, pass, origin := broker.user, broker.pass, broker.origin
	broker.mu.Unlock()
	if user != "guest" || pass != "secret" || origin != brokerOrigin {
		t.Fatalf("login/origin not sent: %q %q %q", user, pass, origin)
	}
}

func TestSnapshotFailureIsRetriedAndFeedStaysDownMeanwhile(t *testing.T) {
	r := newRig(t, "CAAA2601")
	r.fetch.failing = 3
	r.start(t)

	waitFor(t, "ready after retries", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	if got := r.fetch.callCount(); got != 4 {
		t.Fatalf("want 3 failures + 1 success, got %d calls", got)
	}
	if r.readies.Load() != 1 {
		t.Fatalf("OnReady fired %d times", r.readies.Load())
	}
}

func TestRefusedSubscribeNeverBecomesReady(t *testing.T) {
	r := newRig(t, "CAAA2601", "REFUSE1")
	r.start(t)
	waitFor(t, "subscribe attempted", 5*time.Second, func() bool { return len(r.broker.subscribed(1)) >= 4 })
	time.Sleep(200 * time.Millisecond)
	if r.client.SubscribedOK() || r.readies.Load() != 0 || r.fetch.callCount() != 0 {
		t.Fatalf("a refused subscription must hold the feed down (ok=%v readies=%d fetches=%d)",
			r.client.SubscribedOK(), r.readies.Load(), r.fetch.callCount())
	}
}

func TestReconnectResubscribesAndReseeds(t *testing.T) {
	r := newRig(t, "CAAA2601", "CBBB2602")
	r.start(t)
	waitFor(t, "first ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	if r.fetch.callCount() != 1 {
		t.Fatalf("calls %d", r.fetch.callCount())
	}
	first := r.client.ConnectedAt()

	r.broker.dropAll()
	waitFor(t, "drop noticed", 5*time.Second, func() bool { return r.lost.Load() >= 1 })
	// Checked in the callback itself: on loopback paho reconnects and reseeds within
	// milliseconds, so the state a moment later says nothing about the outage.
	if r.readyAtLoss.Load() {
		t.Fatal("a dropped session must not count as ready")
	}
	waitFor(t, "second ready", 15*time.Second, func() bool { return r.ready.Load() == 2 })

	if got := len(r.broker.subscribed(2)); got != 4 {
		t.Fatalf("second session subscribed %d topics, want all 4 again", got)
	}
	if r.fetch.callCount() != 2 {
		t.Fatalf("snapshot must be fetched again on reconnect, calls = %d", r.fetch.callCount())
	}
	if !r.client.ConnectedAt().After(first) || r.client.Epoch() != 2 {
		t.Fatalf("epoch %d connectedAt moved=%v", r.client.Epoch(), r.client.ConnectedAt().After(first))
	}
	// The identical snapshot book must reach the consumer again after a reconnect:
	// the consumer's state was frozen during the outage.
	if got := len(r.out.find("CAAA2601", ChannelSnapshot)); got != 2 {
		t.Fatalf("seed quotes for CAAA2601 = %d, want one per session", got)
	}
	for _, q := range r.out.find("CAAA2601", ChannelSnapshot) {
		if !q.HasDepth {
			t.Fatal("the reseed after reconnect must include the book")
		}
	}
}

func TestStreamBeatsSnapshotThatWasInFlight(t *testing.T) {
	r := newRig(t, "CAAA2601", "CBBB2602")
	r.fetch.during = func() {
		// While the snapshot request is out, CAAA2601 gets a live book and trade.
		r.broker.publishAll(quoteTopicPrefix+"CAAA2601", quoteTickPayload("CAAA2601", "104859043",
			[][2]uint64{{26000, 1000}}, [][2]uint64{{26300, 500}}))
		r.broker.publishAll(tradeTopicPrefix+"CAAA2601", lastTradePayload("CAAA2601", "104859100", 26100, 300, 900))
		waitFor(t, "live messages processed", 5*time.Second, func() bool {
			return len(r.out.find("CAAA2601", ChannelBook)) == 1 && len(r.out.find("CAAA2601", ChannelTrade)) == 1
		})
	}
	r.start(t)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })

	seed := r.out.find("CAAA2601", ChannelSnapshot)
	if len(seed) != 1 {
		t.Fatalf("want one seed quote, got %d", len(seed))
	}
	if seed[0].HasDepth || !seed[0].LastPrice.IsZero() {
		t.Fatalf("the older snapshot must not overwrite the live book or last: %+v", seed[0])
	}
	if seed[0].Ceiling.IntPart() != 32390 {
		t.Fatal("session bounds only come from the snapshot and must still be delivered")
	}
	// The untouched symbol is seeded in full.
	other := r.out.find("CBBB2602", ChannelSnapshot)
	if len(other) != 1 || !other[0].HasDepth || other[0].LastPrice.IntPart() != 25900 {
		t.Fatalf("CBBB2602 seed %+v", other)
	}
}

func TestLiveBooksTradesAndEmptyBook(t *testing.T) {
	r := newRig(t, "CAAA2601")
	r.start(t)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })

	book := quoteTickPayload("CAAA2601", "104859043", [][2]uint64{{26000, 1000}, {25900, 2000}}, [][2]uint64{{26300, 500}})
	r.broker.publishAll(quoteTopicPrefix+"CAAA2601", book)
	waitFor(t, "book", 5*time.Second, func() bool { return len(r.out.find("CAAA2601", ChannelBook)) == 1 })
	q := r.out.find("CAAA2601", ChannelBook)[0]
	if !q.HasDepth || len(q.Bids) != 2 || len(q.Asks) != 1 || q.BestBid.IntPart() != 26000 || q.AskQty != 500 {
		t.Fatalf("book %+v", q)
	}
	if q.Timestamp.In(ict).Format("15:04:05.000") != "10:48:59.043" {
		t.Fatalf("exchange time %v", q.Timestamp)
	}

	// The same book again is not re-delivered.
	r.broker.publishAll(quoteTopicPrefix+"CAAA2601", book)

	// The market maker pulls everything: three index-only slots per side.
	empty := quoteTickPayload("CAAA2601", "104900000", [][2]uint64{{0, 0}, {0, 0}, {0, 0}}, [][2]uint64{{0, 0}, {0, 0}, {0, 0}})
	r.broker.publishAll(quoteTopicPrefix+"CAAA2601", empty)
	waitFor(t, "empty book", 5*time.Second, func() bool { return len(r.out.find("CAAA2601", ChannelBook)) == 2 })
	e := r.out.find("CAAA2601", ChannelBook)[1]
	if !e.HasDepth || len(e.Bids) != 0 || len(e.Asks) != 0 || !e.BestBid.IsZero() {
		t.Fatalf("an empty book must be delivered as depth with no levels: %+v", e)
	}

	// An ETF heartbeat (header only) says nothing about the book.
	hb := wrapAny(typeQuoteTick, pbBytes(1, pbCat(pbVarint(1, 1796244540000), pbBytes(6, []byte("CAAA2601")))))
	r.broker.publishAll(quoteTopicPrefix+"CAAA2601", hb)

	r.broker.publishAll(tradeTopicPrefix+"CAAA2601", lastTradePayload("CAAA2601", "104901000", 26100, 300, 900))
	waitFor(t, "trade", 5*time.Second, func() bool { return len(r.out.find("CAAA2601", ChannelTrade)) == 1 })
	tr := r.out.find("CAAA2601", ChannelTrade)[0]
	if tr.LastPrice.IntPart() != 26100 || tr.LastQty != 300 || tr.TotalVol != 900 || tr.HasDepth {
		t.Fatalf("trade %+v", tr)
	}
	if got := len(r.out.find("CAAA2601", ChannelBook)); got != 2 {
		t.Fatalf("duplicate and heartbeat must not produce books, have %d", got)
	}
	if r.client.LastMessageAt().IsZero() {
		t.Fatal("LastMessageAt not updated")
	}
}

func TestReseedOnlyDeliversChangedBooksAndReportsDrift(t *testing.T) {
	r := newRig(t, "CAAA2601", "CBBB2602")
	r.start(t)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	before := len(r.out.all())

	// A periodic reseed in which only CBBB2602 changed (a stream message was lost).
	r.fetch.mu.Lock()
	r.fetch.snaps = func(symbols []string) []Snapshot {
		s := defaultSnaps(symbols)
		for i := range s {
			if s[i].Symbol == "CBBB2602" {
				s[i].Bids = []Level{{26200, 100}}
			}
		}
		return s
	}
	r.fetch.mu.Unlock()
	r.client.reseed(r.client.Symbols, r.client.gen.Load(), false)

	got := r.out.all()[before:]
	var hasBookFor []string
	for _, q := range got {
		if q.HasDepth {
			hasBookFor = append(hasBookFor, q.Symbol)
		}
	}
	if len(hasBookFor) != 1 || hasBookFor[0] != "CBBB2602" {
		t.Fatalf("only the changed book should be re-delivered, got %v", hasBookFor)
	}
}

func TestPeriodicReseedRuns(t *testing.T) {
	r := newRig(t, "CAAA2601")
	reseedInterval = 40 * time.Millisecond // set before start: the session goroutine reads it
	r.start(t)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	waitFor(t, "periodic reseeds", 5*time.Second, func() bool { return r.fetch.callCount() >= 4 })
	// Every reseed refreshes the session bounds, but an unchanged book is delivered once.
	books := 0
	for _, q := range r.out.find("CAAA2601", ChannelSnapshot) {
		if q.HasDepth {
			books++
		}
	}
	if books != 1 {
		t.Fatalf("an unchanged book must not be delivered again by a reseed: %d", books)
	}
}

func TestAuctionIndicativeMatchIsNotATrade(t *testing.T) {
	r := newRig(t, "CAAA2601")
	r.start(t)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	topic := tradeTopicPrefix + "CAAA2601"

	// A normal trade in the continuous session sets the volume baseline.
	r.broker.publishAll(topic, lastTradePayload("CAAA2601", "142000000", 40, 100, 4200))
	// Closing auction: indicative price and volume, cumulative volume has not moved.
	r.broker.publishAll(topic, lastTradePayload("CAAA2601", "143427000", 30, 80000, 4200))
	// Opening auction style message with no volume yet.
	r.broker.publishAll(topic, lastTradePayload("CAAA2601", "090500000", 31, 5000, 0))
	// The real auction match, after the window, with the volume added.
	r.broker.publishAll(topic, lastTradePayload("CAAA2601", "144519000", 30, 80000, 84200))

	waitFor(t, "two trades", 5*time.Second, func() bool { return len(r.out.find("CAAA2601", ChannelTrade)) == 2 })
	time.Sleep(100 * time.Millisecond) // let anything wrongly accepted arrive
	got := r.out.find("CAAA2601", ChannelTrade)
	if len(got) != 2 {
		t.Fatalf("expected the continuous trade and the real match only, got %d trades", len(got))
	}
	if got[0].LastPrice.IntPart() != 40 || got[1].LastPrice.IntPart() != 30 || got[1].TotalVol != 84200 {
		t.Fatalf("wrong trades delivered: %+v / %+v", got[0], got[1])
	}
	if n := r.client.indicative.Load(); n != 2 {
		t.Fatalf("expected 2 indicative messages ignored, got %d", n)
	}
}

func TestAuctionTradeThatAddsVolumeIsKept(t *testing.T) {
	// If the exchange ever matches inside the window, the volume grows: that is a trade.
	r := newRig(t, "CAAA2601")
	r.start(t)
	waitFor(t, "ready", 5*time.Second, func() bool { return r.ready.Load() == 1 })
	topic := tradeTopicPrefix + "CAAA2601"
	r.broker.publishAll(topic, lastTradePayload("CAAA2601", "142000000", 40, 100, 4200))
	r.broker.publishAll(topic, lastTradePayload("CAAA2601", "143500000", 41, 200, 4400))
	waitFor(t, "both trades", 5*time.Second, func() bool { return len(r.out.find("CAAA2601", ChannelTrade)) == 2 })
}

func TestInAuctionWindow(t *testing.T) {
	at := func(h, m, s int) time.Time { return time.Date(2026, 12, 3, h, m, s, 0, ict) }
	for _, c := range []struct {
		t    time.Time
		want bool
	}{
		{at(8, 59, 59), false}, {at(9, 0, 0), true}, {at(9, 14, 59), true}, {at(9, 15, 0), false},
		{at(11, 0, 0), false}, {at(14, 29, 59), false}, {at(14, 30, 0), true}, {at(14, 44, 59), true},
		{at(14, 45, 0), false}, {time.Time{}, false},
	} {
		if got := inAuctionWindow(c.t); got != c.want {
			t.Errorf("%s: got %v want %v", c.t.Format("15:04:05"), got, c.want)
		}
	}
}
