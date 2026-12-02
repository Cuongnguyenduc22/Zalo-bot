package alerts

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

type Severity string

const (
	SeverityInfo     Severity = "INFO"
	SeverityWarning  Severity = "P1"
	SeverityCritical Severity = "P0"
)

type EventKind string

const (
	EventFiring    EventKind = "FIRING"
	EventEscalated EventKind = "ESCALATED"
	EventAck       EventKind = "ACKNOWLEDGED"
	EventResolved  EventKind = "RESOLVED"
)

type Config struct {
	Enabled             bool
	MissingSideWarning  time.Duration
	MissingSideCritical time.Duration
	SpreadWarningPct    float64
	SpreadCriticalPct   float64
	SpreadPersist       time.Duration
	SpreadRecoveryPct   float64
	MarketDataStale     time.Duration
	Reminder            time.Duration
	StartupGrace        time.Duration
}

func DefaultConfig() Config {
	return Config{
		Enabled:             true,
		MissingSideWarning:  3 * time.Minute,
		MissingSideCritical: 5 * time.Minute,
		SpreadWarningPct:    4.5,
		SpreadCriticalPct:   5.0,
		SpreadPersist:       10 * time.Second,
		SpreadRecoveryPct:   4.5,
		MarketDataStale:     15 * time.Second,
		Reminder:            5 * time.Minute,
		StartupGrace:        30 * time.Second,
	}
}

type Input struct {
	Now             time.Time
	Symbol          string
	Issuer          string
	Underlying      string
	TradingHours    bool
	HasDepth        bool
	DepthAt         time.Time
	FeedAt          time.Time
	FeedStale       bool
	BestBid         float64
	BestAsk         float64
	BidQty          int64
	AskQty          int64
	ExemptBid       bool
	ExemptAsk       bool
	ExemptAll       bool
	ExemptionReason string
}

type Alert struct {
	ID              string
	Kind            EventKind
	Severity        Severity
	Rule            string
	Symbol          string
	Issuer          string
	Underlying      string
	StartedAt       time.Time
	OccurredAt      time.Time
	Duration        time.Duration
	BestBid         float64
	BestAsk         float64
	BidQty          int64
	AskQty          int64
	SpreadPct       float64
	ExemptionReason string
	Actor           string
}

type ruleState struct {
	since        time.Time
	alertID      string
	severity     Severity
	lastSent     time.Time
	acknowledged bool
	last         Alert
}

type Engine struct {
	mu        sync.Mutex
	cfg       Config
	startedAt time.Time
	states    map[string]*ruleState
	alerts    map[string]*ruleState
	seq       uint64
	onEvent   func(Alert)

	// Feed continuity. While the market-data connection is down, right after it
	// came back (holdUntil) or while the feed is stale, per-symbol rules are
	// frozen: no new timers, no firing, and above all no RESOLVED events, which
	// would otherwise flood the notifier and re-fire under new IDs afterwards.
	feedDown  bool
	holdUntil time.Time
	paused    bool
	pausedAt  time.Time
}

func NewEngine(cfg Config, onEvent func(Alert)) *Engine {
	return &Engine{
		cfg:       cfg,
		startedAt: time.Now(),
		states:    make(map[string]*ruleState),
		alerts:    make(map[string]*ruleState),
		onEvent:   onEvent,
	}
}

// EvaluateFeed creates one global feed-health alert instead of duplicating
// MARKET_DATA_STALE for every monitored covered warrant.
func (e *Engine) EvaluateFeed(now, feedAt time.Time, tradingHours bool) bool {
	if !e.cfg.Enabled {
		return false
	}
	if now.IsZero() {
		now = time.Now()
	}
	in := Input{Now: now, Symbol: "MARKET_FEED", Issuer: "SYSTEM", Underlying: "MARKET_DATA", TradingHours: tradingHours}
	e.mu.Lock()
	var events []Alert
	if !tradingHours {
		e.resolveSymbolLocked(in, &events)
		e.mu.Unlock()
		e.emit(events)
		return false
	}
	stale := false
	if feedAt.IsZero() {
		// A new process has no feed timestamp yet. Wait for the full stale
		// threshold rather than the shorter visual startup grace period.
		stale = now.Sub(e.startedAt) >= e.cfg.MarketDataStale
	} else {
		stale = now.Sub(feedAt) >= e.cfg.MarketDataStale
	}
	e.processLocked(in, "MARKET_DATA_STALE", stale, 0, 0, SeverityCritical, 0, &events)
	e.mu.Unlock()
	e.emit(events)
	return stale
}

// FeedDown tells the engine the market-data connection dropped. Per-symbol
// evaluation is frozen until FeedUp and the following hold window have passed.
func (e *Engine) FeedDown(now time.Time) {
	if now.IsZero() {
		now = time.Now()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.feedDown = true
	if !e.paused {
		e.paused = true
		e.pausedAt = now
	}
}

// FeedUp tells the engine the market-data connection is back. Evaluation stays
// frozen for StartupGrace so the broker's retained replay can refill every book
// before any rule judges it.
func (e *Engine) FeedUp(now time.Time) {
	if now.IsZero() {
		now = time.Now()
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.feedDown = false
	e.holdUntil = now.Add(e.cfg.StartupGrace)
	if !e.paused {
		e.paused = true
		e.pausedAt = now
	}
}

// holdLocked is the instant before which evaluation stays frozen: the later of
// the reconnect hold and the process start grace.
func (e *Engine) holdLocked() time.Time {
	var hold time.Time
	if e.cfg.StartupGrace > 0 {
		hold = e.startedAt.Add(e.cfg.StartupGrace)
	}
	if e.holdUntil.After(hold) {
		hold = e.holdUntil
	}
	return hold
}

// resumeLocked ends a pause. Pending (not yet fired) timers are dropped so the
// outage never counts toward a threshold; open alerts keep their ID and have
// their start shifted by the pause so they do not escalate on outage time.
func (e *Engine) resumeLocked(now time.Time) {
	shift := time.Duration(0)
	if !e.pausedAt.IsZero() && now.After(e.pausedAt) {
		shift = now.Sub(e.pausedAt)
	}
	for key, st := range e.states {
		if st.alertID == "" {
			delete(e.states, key)
			continue
		}
		st.since = st.since.Add(shift)
		st.lastSent = now
	}
	e.paused = false
	e.pausedAt = time.Time{}
}

func (e *Engine) Evaluate(in Input) {
	if !e.cfg.Enabled || in.Symbol == "" {
		return
	}
	if in.Now.IsZero() {
		in.Now = time.Now()
	}

	e.mu.Lock()
	var events []Alert
	if !in.TradingHours || in.ExemptAll {
		e.resolveSymbolLocked(in, &events)
		e.mu.Unlock()
		e.emit(events)
		return
	}

	// Frozen: the connection is down, was just re-established, or the feed is
	// stale. State is left untouched on purpose (see the feedDown field comment).
	if e.feedDown || in.FeedStale || in.Now.Before(e.holdLocked()) {
		if !e.paused {
			e.paused = true
			e.pausedAt = in.Now
		}
		e.mu.Unlock()
		return
	}
	if e.paused {
		e.resumeLocked(in.Now)
	}

	if !in.HasDepth {
		e.resolveRulesLocked(in, []string{"NO_BOTH_SIDES", "NO_BID", "NO_ASK", "SPREAD_HIGH"}, &events)
		e.mu.Unlock()
		e.emit(events)
		return
	}

	noBid := in.BestBid <= 0 || in.BidQty <= 0
	noAsk := in.BestAsk <= 0 || in.AskQty <= 0
	if noBid && noAsk {
		e.processLocked(in, "NO_BOTH_SIDES", !(in.ExemptBid && in.ExemptAsk), e.cfg.MissingSideWarning, e.cfg.MissingSideCritical, SeverityWarning, 0, &events)
		e.resolveRulesLocked(in, []string{"NO_BID", "NO_ASK"}, &events)
	} else {
		e.processLocked(in, "NO_BID", noBid && !in.ExemptBid, e.cfg.MissingSideWarning, e.cfg.MissingSideCritical, SeverityWarning, 0, &events)
		e.processLocked(in, "NO_ASK", noAsk && !in.ExemptAsk, e.cfg.MissingSideWarning, e.cfg.MissingSideCritical, SeverityWarning, 0, &events)
		e.resolveRulesLocked(in, []string{"NO_BOTH_SIDES"}, &events)
	}

	spread := 0.0
	if !noBid && !noAsk && in.BestAsk > 0 {
		// Compliance spread is measured against the ask price. For example,
		// 200 bid / 210 ask is 4.76%, not 5.00%.
		spread = (in.BestAsk - in.BestBid) / in.BestAsk * 100
	}
	spreadHigh := spread >= e.cfg.SpreadWarningPct && !in.ExemptBid && !in.ExemptAsk
	if st := e.states[e.key(in.Symbol, "SPREAD_HIGH")]; st != nil && st.alertID != "" && spread > e.cfg.SpreadRecoveryPct {
		spreadHigh = true
	}
	spreadSeverity := SeverityWarning
	if spread >= e.cfg.SpreadCriticalPct {
		spreadSeverity = SeverityCritical
	}
	e.processLocked(in, "SPREAD_HIGH", spreadHigh, e.cfg.SpreadPersist, e.cfg.SpreadPersist, spreadSeverity, spread, &events)
	if spreadHigh && spread >= e.cfg.SpreadCriticalPct {
		e.escalateLocked(in, "SPREAD_HIGH", SeverityCritical, spread, &events)
	}

	e.mu.Unlock()
	e.emit(events)
}

func (e *Engine) processLocked(in Input, rule string, active bool, warnAfter, criticalAfter time.Duration, initial Severity, spread float64, events *[]Alert) {
	key := e.key(in.Symbol, rule)
	st := e.states[key]
	if !active {
		if st != nil && st.alertID != "" {
			*events = append(*events, e.eventFromState(in, rule, st, EventResolved, st.severity, spread))
			delete(e.alerts, st.alertID)
		}
		delete(e.states, key)
		return
	}
	if st == nil {
		st = &ruleState{since: in.Now}
		e.states[key] = st
	}
	age := in.Now.Sub(st.since)
	if st.alertID == "" && age >= warnAfter {
		severity := initial
		if rule != "SPREAD_HIGH" && criticalAfter > 0 && age >= criticalAfter {
			severity = SeverityCritical
		}
		st.alertID = e.nextIDLocked(in.Now)
		st.severity = severity
		st.lastSent = in.Now
		alert := e.eventFromState(in, rule, st, EventFiring, severity, spread)
		st.last = alert
		e.alerts[st.alertID] = st
		*events = append(*events, alert)
		return
	}
	if st.alertID != "" && rule != "SPREAD_HIGH" && criticalAfter > 0 && age >= criticalAfter && st.severity != SeverityCritical {
		e.escalateLocked(in, rule, SeverityCritical, spread, events)
		return
	}
	if st.alertID != "" && !st.acknowledged && e.cfg.Reminder > 0 && in.Now.Sub(st.lastSent) >= e.cfg.Reminder {
		st.lastSent = in.Now
		alert := e.eventFromState(in, rule, st, EventFiring, st.severity, spread)
		st.last = alert
		*events = append(*events, alert)
	}
}

func (e *Engine) escalateLocked(in Input, rule string, severity Severity, spread float64, events *[]Alert) {
	st := e.states[e.key(in.Symbol, rule)]
	if st == nil || st.alertID == "" || st.severity == severity {
		return
	}
	st.severity = severity
	st.lastSent = in.Now
	alert := e.eventFromState(in, rule, st, EventEscalated, severity, spread)
	st.last = alert
	*events = append(*events, alert)
}

func (e *Engine) Acknowledge(id, actor string) bool {
	e.mu.Lock()
	st := e.alerts[id]
	if st == nil || st.acknowledged {
		e.mu.Unlock()
		return false
	}
	st.acknowledged = true
	alert := st.last
	alert.Kind = EventAck
	alert.OccurredAt = time.Now()
	alert.Actor = actor
	e.mu.Unlock()
	e.emit([]Alert{alert})
	return true
}

func (e *Engine) Active() []Alert {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Alert, 0, len(e.alerts))
	for _, st := range e.alerts {
		out = append(out, st.last)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out
}

// ClearSymbol removes in-flight rule state without emitting a resolution.
// It is used when a symbol falls outside the configured monitoring universe,
// so neither reminders nor a misleading recovery notification are sent.
func (e *Engine) ClearSymbol(symbol string) {
	if symbol == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	prefix := symbol + "|"
	for key, st := range e.states {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			if st.alertID != "" {
				delete(e.alerts, st.alertID)
			}
			delete(e.states, key)
		}
	}
}

func (e *Engine) resolveSymbolLocked(in Input, events *[]Alert) {
	prefix := in.Symbol + "|"
	for key, st := range e.states {
		if len(key) < len(prefix) || key[:len(prefix)] != prefix {
			continue
		}
		if st.alertID != "" {
			rule := key[len(prefix):]
			*events = append(*events, e.eventFromState(in, rule, st, EventResolved, st.severity, 0))
			delete(e.alerts, st.alertID)
		}
		delete(e.states, key)
	}
}

func (e *Engine) resolveRulesLocked(in Input, rules []string, events *[]Alert) {
	for _, rule := range rules {
		e.processLocked(in, rule, false, 0, 0, SeverityInfo, 0, events)
	}
}

func (e *Engine) eventFromState(in Input, rule string, st *ruleState, kind EventKind, severity Severity, spread float64) Alert {
	return Alert{
		ID: st.alertID, Kind: kind, Severity: severity, Rule: rule,
		Symbol: in.Symbol, Issuer: in.Issuer, Underlying: in.Underlying,
		StartedAt: st.since, OccurredAt: in.Now, Duration: in.Now.Sub(st.since),
		BestBid: in.BestBid, BestAsk: in.BestAsk, BidQty: in.BidQty, AskQty: in.AskQty,
		SpreadPct: spread, ExemptionReason: in.ExemptionReason,
	}
}

func (e *Engine) nextIDLocked(now time.Time) string {
	e.seq++
	return fmt.Sprintf("ALT-%s-%04d", now.Format("20060102"), e.seq)
}

func (e *Engine) key(symbol, rule string) string { return symbol + "|" + rule }

func (e *Engine) emit(events []Alert) {
	if e.onEvent == nil {
		return
	}
	for _, event := range events {
		e.onEvent(event)
	}
}
