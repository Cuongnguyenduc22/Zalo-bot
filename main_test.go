package main

import (
	"testing"
	"time"

	"cw_board_iv_prod/alerts"
	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/iv"
	"cw_board_iv_prod/mm"

	"github.com/shopspring/decimal"
)

func TestIsStaleReplay(t *testing.T) {
	ict := ictLocation()
	now := time.Date(2026, 12, 1, 13, 38, 5, 0, ict)
	yesterday := time.Date(2026, 11, 30, 14, 45, 5, 0, ict)
	today := time.Date(2026, 12, 1, 13, 30, 0, 0, ict)

	cases := []struct {
		name string
		q    domain.Quote
		want bool
	}{
		{"retained tick from an earlier day", domain.Quote{Retained: true, RawChannel: "mdds_trade", Timestamp: yesterday}, true},
		{"retained tick from today is a real price", domain.Quote{Retained: true, RawChannel: "mdds_trade", Timestamp: today}, false},
		{"live tick with an old timestamp is not a replay", domain.Quote{Retained: false, RawChannel: "mdds_trade", Timestamp: yesterday}, false},
		{"retained book is accepted", domain.Quote{Retained: true, RawChannel: "mdds_topprice", Timestamp: yesterday}, false},
		{"retained tick without exchange time is kept", domain.Quote{Retained: true, RawChannel: "mdds_trade"}, false},
	}
	for _, tc := range cases {
		if got := isStaleReplay(tc.q, now); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestStreamFault(t *testing.T) {
	now := time.Date(2026, 12, 1, 13, 40, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }

	cases := []struct {
		name         string
		trading      bool
		healthy      bool
		downSince    time.Time
		lastMsg      time.Time
		connectedAt  time.Time
		subscribedOK bool
		wantFault    bool
	}{
		{"short drop is left to paho", true, false, ago(20 * time.Second), ago(25 * time.Second), ago(time.Hour), true, false},
		{"long drop rebuilds the client", true, false, ago(95 * time.Second), ago(100 * time.Second), ago(time.Hour), true, true},
		{"healthy with fresh data", true, true, time.Time{}, ago(2 * time.Second), ago(time.Hour), true, false},
		{"open socket but silent in trading hours", true, true, time.Time{}, ago(2 * time.Minute), ago(time.Hour), true, true},
		{"silence outside trading hours is normal", false, true, time.Time{}, ago(2 * time.Minute), ago(time.Hour), true, false},
		{"silence is measured from the connect, not an old message", true, true, time.Time{}, ago(10 * time.Minute), ago(20 * time.Second), true, false},
		{"incomplete subscribe is not tolerated for long", true, true, time.Time{}, ago(time.Second), ago(50 * time.Second), false, true},
		{"subscribe still in progress", true, true, time.Time{}, ago(time.Second), ago(10 * time.Second), false, false},
	}
	for _, tc := range cases {
		got := streamFault(now, tc.trading, tc.healthy, tc.downSince, tc.lastMsg, tc.connectedAt, tc.subscribedOK)
		if (got != "") != tc.wantFault {
			t.Errorf("%s: fault=%q, wantFault=%v", tc.name, got, tc.wantFault)
		}
	}
}

func newBoundsTestState(cwSymbol, underlying string) *BoardState {
	cfg := alerts.DefaultConfig()
	cfg.StartupGrace = 0
	cfg.MissingSideWarning = 0
	cfg.MissingSideCritical = time.Hour
	return &BoardState{
		Metadata:    map[string]domain.CWMetadata{cwSymbol: {Symbol: cwSymbol, UnderlyingSymbol: underlying, IssuerName: "TEST"}},
		Quotes:      map[string]domain.Quote{},
		LastQuotes:  map[string]time.Time{},
		Detectors:   map[string]*mm.MMDetectorV2{},
		Trackers:    map[string]*iv.IVTracker{},
		Monitored:   map[string]bool{cwSymbol: true},
		AlertEngine: alerts.NewEngine(cfg, nil),
	}
}

func TestReplayedSessionBoundsFromAnEarlierDayAreIgnored(t *testing.T) {
	ict := ictLocation()
	s := newBoundsTestState("CACB2615", "ACB")
	yesterday := time.Now().In(ict).AddDate(0, 0, -1)

	stale := domain.Quote{Symbol: "ACB", RawChannel: "mdds_trade", Retained: true, Timestamp: yesterday,
		Ceiling: decimal.NewFromInt(20000), Floor: decimal.NewFromInt(17000), RefPrice: decimal.NewFromInt(18500)}
	s.OnQuote("ACB", stale)
	if q := s.Quotes["ACB"]; !q.Ceiling.IsZero() || !q.Floor.IsZero() || !q.RefPrice.IsZero() {
		t.Fatalf("yesterday's replayed bounds must not be stored, got ceiling=%s floor=%s ref=%s", q.Ceiling, q.Floor, q.RefPrice)
	}

	today := domain.Quote{Symbol: "ACB", RawChannel: "mdds_trade", Retained: true, Timestamp: time.Now().In(ict),
		Ceiling: decimal.NewFromInt(21150), Floor: decimal.NewFromInt(18450), RefPrice: decimal.NewFromInt(19800)}
	s.OnQuote("ACB", today)
	if q := s.Quotes["ACB"]; !q.Ceiling.Equal(decimal.NewFromInt(21150)) || !q.Floor.Equal(decimal.NewFromInt(18450)) {
		t.Fatalf("today's retained bounds must be stored, got ceiling=%s floor=%s", q.Ceiling, q.Floor)
	}
}

// noAskAlerts runs one evaluation pass for a warrant that has bids and no asks.
func noAskAlerts(t *testing.T, undQuote domain.Quote) []alerts.Alert {
	t.Helper()
	t.Setenv("FORCE_TRADING_HOURS", "1")
	s := newBoundsTestState("CACB2615", "ACB")
	var got []alerts.Alert
	cfg := alerts.DefaultConfig()
	cfg.StartupGrace = 0
	cfg.MissingSideWarning = 0
	cfg.MissingSideCritical = time.Hour
	s.AlertEngine = alerts.NewEngine(cfg, func(a alerts.Alert) { got = append(got, a) })
	s.Quotes["CACB2615"] = domain.Quote{
		Symbol: "CACB2615", LastPrice: decimal.NewFromInt(500), HasDepth: true,
		BestBid: decimal.NewFromInt(480), BidQty: 100000,
	}
	s.Quotes["ACB"] = undQuote
	s.EvaluateAlerts()
	return got
}

func TestUnderlyingAtCeilingExemptsTheMissingAsk(t *testing.T) {
	atCeiling := domain.Quote{Symbol: "ACB", LastPrice: decimal.NewFromInt(21150), Ceiling: decimal.NewFromInt(21150), Floor: decimal.NewFromInt(18450)}
	if got := noAskAlerts(t, atCeiling); len(got) != 0 {
		t.Fatalf("an underlying locked at its ceiling has no sellers; the missing ask must be exempt, got %#v", got)
	}

	// Control: the same book with the underlying away from its bounds does alert,
	// so the test would fail if the exemption silently stopped working.
	midBand := domain.Quote{Symbol: "ACB", LastPrice: decimal.NewFromInt(19500), Ceiling: decimal.NewFromInt(21150), Floor: decimal.NewFromInt(18450)}
	if got := noAskAlerts(t, midBand); len(got) != 1 || got[0].Rule != "NO_ASK" {
		t.Fatalf("expected one NO_ASK alert away from the bounds, got %#v", got)
	}
}
