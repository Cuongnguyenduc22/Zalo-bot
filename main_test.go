package main

import (
	"errors"
	"testing"
	"time"

	"cw_board_iv_prod/alerts"
	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/iv"
	"cw_board_iv_prod/mbs"
	"cw_board_iv_prod/mm"
	"cw_board_iv_prod/scanner"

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
		{"retained tick from an earlier day", domain.Quote{Retained: true, RawChannel: domain.ChannelTrade, Timestamp: yesterday}, true},
		{"retained tick from today is a real price", domain.Quote{Retained: true, RawChannel: domain.ChannelTrade, Timestamp: today}, false},
		{"live tick with an old timestamp is not a replay", domain.Quote{Retained: false, RawChannel: domain.ChannelTrade, Timestamp: yesterday}, false},
		{"retained book is accepted", domain.Quote{Retained: true, RawChannel: domain.ChannelBook, Timestamp: yesterday}, false},
		{"retained tick without exchange time is kept", domain.Quote{Retained: true, RawChannel: domain.ChannelTrade}, false},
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

	stale := domain.Quote{Symbol: "ACB", RawChannel: domain.ChannelTrade, Retained: true, Timestamp: yesterday,
		Ceiling: decimal.NewFromInt(20000), Floor: decimal.NewFromInt(17000), RefPrice: decimal.NewFromInt(18500)}
	s.OnQuote("ACB", stale)
	if q := s.Quotes["ACB"]; !q.Ceiling.IsZero() || !q.Floor.IsZero() || !q.RefPrice.IsZero() {
		t.Fatalf("yesterday's replayed bounds must not be stored, got ceiling=%s floor=%s ref=%s", q.Ceiling, q.Floor, q.RefPrice)
	}

	today := domain.Quote{Symbol: "ACB", RawChannel: domain.ChannelTrade, Retained: true, Timestamp: time.Now().In(ict),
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

// missingAskAlerts runs one evaluation pass for a warrant that has a bid and no ask.
func missingAskAlerts(t *testing.T, cw domain.Quote) []alerts.Alert {
	t.Helper()
	t.Setenv("FORCE_TRADING_HOURS", "1")
	s := newBoundsTestState("CACB2615", "ACB")
	var got []alerts.Alert
	cfg := alerts.DefaultConfig()
	cfg.StartupGrace = 0
	cfg.MissingSideWarning = 0
	cfg.MissingSideCritical = time.Hour
	s.AlertEngine = alerts.NewEngine(cfg, func(a alerts.Alert) { got = append(got, a) })
	cw.Symbol, cw.HasDepth = "CACB2615", true
	cw.BestBid, cw.BidQty = decimal.NewFromInt(480), 100000
	s.Quotes["CACB2615"] = cw
	s.EvaluateAlerts()
	return got
}

func TestWarrantWithNoTradeTodayIsAlertedOnItsReferencePrice(t *testing.T) {
	// No trade yet: no last price, but a reference price above the 200 VND filter.
	// The market maker must already be quoting, so the missing ask must alert.
	got := missingAskAlerts(t, domain.Quote{RefPrice: decimal.NewFromInt(500)})
	if len(got) != 1 || got[0].Rule != "NO_ASK" {
		t.Fatalf("a warrant with no trade today must still be alerted from its reference price, got %#v", got)
	}

	// The 200 VND filter still applies, to the reference price.
	if got := missingAskAlerts(t, domain.Quote{RefPrice: decimal.NewFromInt(150)}); len(got) != 0 {
		t.Fatalf("a warrant referenced at 150 VND is below the filter, got %#v", got)
	}
	// Nothing known about the price at all: stay silent rather than guess.
	if got := missingAskAlerts(t, domain.Quote{}); len(got) != 0 {
		t.Fatalf("no last and no reference price must not alert, got %#v", got)
	}
	// Once it trades, the last price decides: 150 VND is below the filter even though
	// the reference was 500.
	if got := missingAskAlerts(t, domain.Quote{RefPrice: decimal.NewFromInt(500), LastPrice: decimal.NewFromInt(150)}); len(got) != 0 {
		t.Fatalf("the last traded price must win over the reference, got %#v", got)
	}
}

func TestAlertFilterPrice(t *testing.T) {
	d := decimal.NewFromInt
	cases := []struct {
		q    domain.Quote
		want float64
	}{
		{domain.Quote{LastPrice: d(300), RefPrice: d(500)}, 300},
		{domain.Quote{RefPrice: d(500)}, 500},
		{domain.Quote{}, 0},
	}
	for _, c := range cases {
		if got := alertFilterPrice(c.q); got != c.want {
			t.Errorf("%+v: got %v want %v", c.q, got, c.want)
		}
	}
}

func TestFeedSelection(t *testing.T) {
	for in, want := range map[string]string{"": "dnse", "dnse": "dnse", " MBS ": "mbs", "Mbs": "mbs"} {
		if got, err := normalizeFeed(in); err != nil || got != want {
			t.Errorf("normalizeFeed(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := normalizeFeed("ssi"); err == nil {
		t.Error("an unknown feed must be rejected, not silently replaced")
	}
	if feedExchange("mbs") != "MBS" || feedExchange("dnse") != "DNSE" {
		t.Error("exchange labels")
	}

	state := newBoundsTestState("CACB2615", "ACB")
	cfg := scanner.DefaultConfig()

	t.Setenv("MBS_MQTT_USER", "")
	t.Setenv("MBS_MQTT_PASS", "")
	if _, err := newFeed("mbs", cfg, state); !errors.Is(err, mbs.ErrNoCredentials) {
		t.Fatalf("mbs without a login must fail loudly, got %v", err)
	}
	t.Setenv("MBS_MQTT_USER", "u")
	t.Setenv("MBS_MQTT_PASS", "p")
	f, err := newFeed("mbs", cfg, state)
	if err != nil || f.name != "mbs" || !f.distrustUntilReady {
		t.Fatalf("mbs feed: %+v %v", f, err)
	}
	f, err = newFeed("", cfg, state)
	if err != nil || f.name != "dnse" || f.distrustUntilReady {
		t.Fatalf("default feed must be dnse: %+v %v", f, err)
	}
}
