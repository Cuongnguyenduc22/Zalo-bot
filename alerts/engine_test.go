package alerts

import (
	"testing"
	"time"
)

func TestMissingSideEscalatesAndResolves(t *testing.T) {
	now := time.Date(2026, 11, 26, 10, 0, 0, 0, time.Local)
	cfg := DefaultConfig()
	cfg.StartupGrace = 0
	cfg.MissingSideWarning = time.Minute
	cfg.MissingSideCritical = 2 * time.Minute
	var got []Alert
	engine := NewEngine(cfg, func(a Alert) { got = append(got, a) })
	base := Input{Now: now, Symbol: "CACB2616", TradingHours: true, HasDepth: true, DepthAt: now, FeedAt: now, BestBid: 100, BidQty: 100000}
	engine.Evaluate(base)
	base.Now = now.Add(time.Minute)
	base.DepthAt = base.Now
	base.FeedAt = base.Now
	engine.Evaluate(base)
	base.Now = now.Add(2 * time.Minute)
	base.DepthAt = base.Now
	base.FeedAt = base.Now
	engine.Evaluate(base)
	base.Now = now.Add(3 * time.Minute)
	base.DepthAt = base.Now
	base.FeedAt = base.Now
	base.BestAsk, base.AskQty = 105, 100000
	engine.Evaluate(base)
	if len(got) != 3 || got[0].Kind != EventFiring || got[1].Kind != EventEscalated || got[2].Kind != EventResolved {
		t.Fatalf("unexpected lifecycle: %#v", got)
	}
}

func TestStaleSuppressesMissingSide(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.StartupGrace = 0
	cfg.MarketDataStale = 10 * time.Second
	var got []Alert
	engine := NewEngine(cfg, func(a Alert) { got = append(got, a) })
	engine.Evaluate(Input{Now: now, Symbol: "CACB2616", TradingHours: true, FeedStale: true, HasDepth: true, DepthAt: now, FeedAt: now.Add(-11 * time.Second)})
	if len(got) != 0 {
		t.Fatalf("expected stale feed to suppress per-symbol alerts, got %#v", got)
	}
}

func TestFeedStaleIsOneGlobalAlert(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.MarketDataStale = 151 * time.Second
	var got []Alert
	engine := NewEngine(cfg, func(a Alert) { got = append(got, a) })
	engine.startedAt = now.Add(-151 * time.Second)
	if !engine.EvaluateFeed(now, time.Time{}, true) {
		t.Fatal("expected feed to be stale after the full threshold")
	}
	// Per-symbol evaluation must not create another stale event.
	engine.Evaluate(Input{Now: now, Symbol: "CVIC2607", TradingHours: true, FeedStale: true, HasDepth: true})
	if len(got) != 1 || got[0].Symbol != "MARKET_FEED" || got[0].Rule != "MARKET_DATA_STALE" {
		t.Fatalf("expected one global stale alert, got %#v", got)
	}
}

func TestSpreadUsesAskPriceAsDenominator(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.StartupGrace = 0
	cfg.SpreadWarningPct = 4.8
	cfg.SpreadPersist = 0
	var got []Alert
	engine := NewEngine(cfg, func(a Alert) { got = append(got, a) })
	engine.Evaluate(Input{Now: now, Symbol: "CACB2616", TradingHours: true, HasDepth: true, DepthAt: now, FeedAt: now, BestBid: 200, BidQty: 100000, BestAsk: 210, AskQty: 100000})
	if len(got) != 0 {
		t.Fatalf("200/210 is 4.76%% against ask and must not fire, got %#v", got)
	}
}

func TestClearSymbolRemovesActiveAlertWithoutEmittingResolution(t *testing.T) {
	var got []Alert
	engine := NewEngine(DefaultConfig(), func(a Alert) { got = append(got, a) })
	state := &ruleState{alertID: "ALT-TEST"}
	engine.states["CACB2616|NO_ASK"] = state
	engine.alerts[state.alertID] = state
	if len(engine.Active()) != 1 {
		t.Fatal("expected an active alert before clearing")
	}
	engine.ClearSymbol("CACB2616")
	if len(engine.Active()) != 0 {
		t.Fatal("expected active alert to be removed")
	}
	if len(got) != 0 {
		t.Fatalf("clear must not emit an event, got %#v", got)
	}
}
