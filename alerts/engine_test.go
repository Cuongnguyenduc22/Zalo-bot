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

func reconnectTestEngine(t *testing.T) (*Engine, *[]Alert, time.Time) {
	t.Helper()
	t0 := time.Date(2026, 11, 26, 10, 0, 0, 0, time.Local)
	cfg := DefaultConfig()
	cfg.StartupGrace = 10 * time.Second
	cfg.MissingSideWarning = time.Minute
	cfg.MissingSideCritical = 5 * time.Minute
	var got []Alert
	engine := NewEngine(cfg, func(a Alert) { got = append(got, a) })
	engine.startedAt = t0.Add(-time.Hour)
	return engine, &got, t0
}

func noAskInput(now time.Time) Input {
	return Input{Now: now, Symbol: "CACB2616", TradingHours: true, HasDepth: true, DepthAt: now, FeedAt: now, BestBid: 100, BidQty: 100000}
}

func TestReconnectKeepsOpenAlertWithoutResolveOrEscalation(t *testing.T) {
	engine, got, t0 := reconnectTestEngine(t)
	engine.Evaluate(noAskInput(t0))
	engine.Evaluate(noAskInput(t0.Add(time.Minute)))
	if len(*got) != 1 || (*got)[0].Kind != EventFiring {
		t.Fatalf("expected one FIRING before the drop, got %#v", *got)
	}
	id := (*got)[0].ID

	// An 8 minute outage: far more than the 5 minute critical threshold.
	engine.FeedDown(t0.Add(90 * time.Second))
	engine.Evaluate(noAskInput(t0.Add(2 * time.Minute)))
	engine.FeedUp(t0.Add(10 * time.Minute))
	engine.Evaluate(noAskInput(t0.Add(10*time.Minute + 5*time.Second))) // inside the hold window
	engine.Evaluate(noAskInput(t0.Add(10*time.Minute + 11*time.Second)))
	if len(*got) != 1 {
		t.Fatalf("outage must not resolve, re-fire or escalate the open alert, got %#v", *got)
	}

	// Fresh data shows the ask is back: now it resolves, under the original ID.
	fresh := noAskInput(t0.Add(10*time.Minute + 20*time.Second))
	fresh.BestAsk, fresh.AskQty = 105, 100000
	engine.Evaluate(fresh)
	if len(*got) != 2 || (*got)[1].Kind != EventResolved || (*got)[1].ID != id {
		t.Fatalf("expected RESOLVED with ID %s, got %#v", id, *got)
	}
}

func TestReconnectRestartsPendingTimers(t *testing.T) {
	engine, got, t0 := reconnectTestEngine(t)
	engine.Evaluate(noAskInput(t0)) // pending timer starts, 1 minute to fire
	engine.FeedDown(t0.Add(10 * time.Second))
	engine.FeedUp(t0.Add(10 * time.Minute))
	resume := t0.Add(10*time.Minute + 10*time.Second)
	engine.Evaluate(noAskInput(resume))
	engine.Evaluate(noAskInput(resume.Add(30 * time.Second)))
	if len(*got) != 0 {
		t.Fatalf("outage time must not count toward the warning threshold, got %#v", *got)
	}
	engine.Evaluate(noAskInput(resume.Add(70 * time.Second)))
	if len(*got) != 1 || (*got)[0].Kind != EventFiring {
		t.Fatalf("expected FIRING one minute after the feed resumed, got %#v", *got)
	}
}

func TestStaleFeedFreezesOpenAlertsInsteadOfResolvingThem(t *testing.T) {
	engine, got, t0 := reconnectTestEngine(t)
	engine.Evaluate(noAskInput(t0))
	engine.Evaluate(noAskInput(t0.Add(time.Minute)))
	stale := noAskInput(t0.Add(2 * time.Minute))
	stale.FeedStale = true
	engine.Evaluate(stale)
	if len(*got) != 1 {
		t.Fatalf("a stale feed must not emit RESOLVED for open alerts, got %#v", *got)
	}
}

func TestStartupGraceFreezesEvaluation(t *testing.T) {
	t0 := time.Date(2026, 11, 26, 10, 0, 0, 0, time.Local)
	cfg := DefaultConfig()
	cfg.StartupGrace = 30 * time.Second
	cfg.MissingSideWarning = 0
	var got []Alert
	engine := NewEngine(cfg, func(a Alert) { got = append(got, a) })
	engine.startedAt = t0
	engine.Evaluate(noAskInput(t0.Add(10 * time.Second)))
	if len(got) != 0 {
		t.Fatalf("no alerts may fire inside the startup grace, got %#v", got)
	}
	engine.Evaluate(noAskInput(t0.Add(31 * time.Second)))
	if len(got) != 1 || !got[0].StartedAt.Equal(t0.Add(31*time.Second)) {
		t.Fatalf("the timer must start after the grace (at +31s), got %#v", got)
	}
}
