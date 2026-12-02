package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"cw_board_iv_prod/alerts"
	"cw_board_iv_prod/dashboard"
	"cw_board_iv_prod/dnse"
	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/iv"
	"cw_board_iv_prod/mm"
	"cw_board_iv_prod/notifier"
	"cw_board_iv_prod/presentation"
	"cw_board_iv_prod/scanner"
	"cw_board_iv_prod/telemetry"
	"github.com/shopspring/decimal"
)

func isTradingHours() bool {
	if force := os.Getenv("FORCE_TRADING_HOURS"); strings.EqualFold(force, "1") || strings.EqualFold(force, "true") {
		return true
	}
	loc, err := time.LoadLocation("Asia/Ho_Chi_Minh")
	if err != nil {
		loc = time.FixedZone("ICT", 7*3600)
	}
	now := time.Now().In(loc)
	hour := now.Hour()
	minute := now.Minute()

	if hour < 9 || (hour == 9 && minute < 15) {
		return false
	}
	if hour > 14 || (hour == 14 && minute >= 30) {
		return false
	}
	if (hour == 11 && minute >= 30) || (hour == 12) {
		return false
	}
	return true
}

type BoardState struct {
	mu             sync.RWMutex
	Metadata       map[string]domain.CWMetadata
	Quotes         map[string]domain.Quote
	LastQuotes     map[string]time.Time
	Detectors      map[string]*mm.MMDetectorV2
	Trackers       map[string]*iv.IVTracker
	Events         []string
	eventsMu       sync.Mutex
	TUI            *presentation.TUIDashboard
	RiskFreeRate   float64
	Monitored      map[string]bool
	AlertEngine    *alerts.Engine
	LastMarketData time.Time
}

func (s *BoardState) GetMetadata(sym string) (dashboard.MetaInfo, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	meta, ok := s.Metadata[sym]
	if !ok {
		return dashboard.MetaInfo{}, false
	}
	return dashboard.MetaInfo{
		ExercisePrice: meta.ExercisePrice,
		ExerciseRatio: meta.ExerciseRatio,
		MaturityDate:  meta.MaturityDate,
	}, true
}

func (s *BoardState) AddEvent(msg string) {
	s.eventsMu.Lock()
	defer s.eventsMu.Unlock()
	s.Events = append(s.Events, fmt.Sprintf("[%s] %s", time.Now().Format("15:04:05"), msg))
	if len(s.Events) > 10 {
		s.Events = s.Events[1:]
	}
}

func (s *BoardState) DashboardSnapshot() dashboard.Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	issuers := make(map[string]int)
	symbols := make([]dashboard.Symbol, 0, len(s.Metadata))
	for sym, meta := range s.Metadata {
		quote := s.Quotes[sym]
		det := s.Detectors[sym]
		last, _ := quote.LastPrice.Float64()
		bid, _ := quote.BestBid.Float64()
		ask, _ := quote.BestAsk.Float64()
		underlyingPrice, liveIV, refills := 0.0, 0.0, 0
		if det != nil {
			underlyingPrice = det.UnderlyingPrice
			liveIV = det.LastIV * 100
			refills = det.Refills
		}
		issuers[meta.IssuerName]++
		symbols = append(symbols, dashboard.Symbol{
			Symbol: sym, Issuer: meta.IssuerName, Underlying: meta.UnderlyingSymbol,
			UnderlyingPrice: underlyingPrice, Last: last, BestBid: bid, BestAsk: ask,
			BidQty: quote.BidQty, AskQty: quote.AskQty, LiveIV: liveIV,
			TotalVolume: quote.TotalVol, Refills: refills, UpdatedAt: s.LastQuotes[sym],
		})
	}
	sort.Slice(symbols, func(i, j int) bool { return symbols[i].Symbol < symbols[j].Symbol })
	return dashboard.Snapshot{GeneratedAt: time.Now(), TradingHours: isTradingHours(), Issuers: issuers, Symbols: symbols}
}

func (s *BoardState) writeTickLog(sym string, price float64, qty int64, ivValue float64, undPx float64, totalVol int64) {
	if tw := telemetry.GetTicksWriter(); tw != nil {
		tw.WriteRecord([]string{
			time.Now().Format(time.RFC3339),
			sym,
			s.Metadata[sym].UnderlyingSymbol,
			fmt.Sprintf("%.2f", price),
			fmt.Sprintf("%d", qty),
			fmt.Sprintf("%.2f", ivValue*100),
			fmt.Sprintf("%.2f", undPx),
			fmt.Sprintf("%d", totalVol),
		})
	}
}

func (s *BoardState) recalculateIV(sym string, incomingQuote domain.Quote) {
	meta := s.Metadata[sym]
	quote := s.Quotes[sym]
	det := s.Detectors[sym]
	tracker := s.Trackers[sym]
	if det == nil || tracker == nil {
		return
	}

	priceF, _ := quote.LastPrice.Float64()
	undPx := det.UnderlyingPrice
	if priceF > 0 && undPx > 0 {
		T := time.Until(meta.MaturityDate).Hours() / 24.0 / 365.0
		if T < 0 {
			T = 0
		}

		r := s.RiskFreeRate
		if r <= 0 {
			r = 0.06
		}

		if undPx != tracker.S() || math.Abs(T-tracker.T()) > 1e-5 {
			tracker.Reparametrize(undPx, meta.ExercisePrice, T, r)
		}

		ivValue, _ := tracker.Update(priceF)
		det.LastIV = ivValue

		if incomingQuote.RawChannel == "mdds_trade" && incomingQuote.Symbol == sym {
			s.writeTickLog(sym, priceF, incomingQuote.LastQty, ivValue, undPx, incomingQuote.TotalVol)
		}
	}
}

// ictLocation is the Vietnam exchange time zone.
func ictLocation() *time.Location {
	loc, err := time.LoadLocation("Asia/Ho_Chi_Minh")
	if err != nil {
		return time.FixedZone("ICT", 7*3600)
	}
	return loc
}

// isStaleReplay reports whether q is a retained Tick replayed by the broker
// from an earlier trading day.
func isStaleReplay(q domain.Quote, now time.Time) bool {
	if !q.Retained || q.RawChannel != "mdds_trade" || q.Timestamp.IsZero() {
		return false
	}
	loc := ictLocation()
	ey, em, ed := q.Timestamp.In(loc).Date()
	ny, nm, nd := now.In(loc).Date()
	return time.Date(ey, em, ed, 0, 0, 0, 0, loc).Before(time.Date(ny, nm, nd, 0, 0, 0, 0, loc))
}

// Stream supervision thresholds. paho reconnects by itself within seconds; the
// supervisor only steps in when it has not, or when the session is "up" but
// useless.
const (
	streamDownRestartAfter = 90 * time.Second // socket closed this long: rebuild the client
	streamSilenceLimit     = 90 * time.Second // open socket, no frame at all in trading hours
	streamSubscribeLimit   = 45 * time.Second // open socket, SUBSCRIBE not fully acknowledged
	streamPollInterval     = 2 * time.Second
)

// streamFault returns why the stream needs a fresh client, or "" if it is fine.
// downSince is when the socket was first seen closed (zero while open).
func streamFault(now time.Time, tradingHours, healthy bool, downSince, lastMsg, connectedAt time.Time, subscribedOK bool) string {
	if !healthy {
		if !downSince.IsZero() && now.Sub(downSince) >= streamDownRestartAfter {
			return fmt.Sprintf("connection down for %s", now.Sub(downSince).Round(time.Second))
		}
		return ""
	}
	if !subscribedOK && !connectedAt.IsZero() && now.Sub(connectedAt) >= streamSubscribeLimit {
		return fmt.Sprintf("subscribe not fully acknowledged %s after connect", now.Sub(connectedAt).Round(time.Second))
	}
	if tradingHours {
		ref := lastMsg
		if ref.IsZero() || ref.Before(connectedAt) {
			ref = connectedAt
		}
		if !ref.IsZero() && now.Sub(ref) >= streamSilenceLimit {
			return fmt.Sprintf("no market data for %s on an open connection", now.Sub(ref).Round(time.Second))
		}
	}
	return ""
}

func (s *BoardState) OnQuote(symbol string, quote domain.Quote) {
	s.mu.Lock()
	s.LastMarketData = time.Now()
	if isStaleReplay(quote, time.Now()) {
		// The broker re-sends each topic's last Tick on every connect and
		// reconnect, flagged Retained, with its original exchange time: it can be
		// days old. It must not overwrite today's last price (which drives the
		// price threshold and the floor/ceiling exemptions), nor be logged as a tick.
		quote.LastPrice = decimal.Zero
		quote.LastQty = 0
		quote.TotalVol = 0
		// The session bounds (reference, ceiling, floor) belong to the day of the
		// frame too: yesterday's ceiling must never decide today's exemptions.
		quote.RefPrice = decimal.Zero
		quote.Ceiling = decimal.Zero
		quote.Floor = decimal.Zero
		quote.RawChannel = "mdds_replay"
	}
	originalQuote := quote
	existing, exists := s.Quotes[symbol]
	if exists {
		if quote.Exchange != "" {
			existing.Exchange = quote.Exchange
		}
		if !quote.LastPrice.IsZero() {
			existing.LastPrice = quote.LastPrice
		}
		if quote.LastQty > 0 {
			existing.LastQty = quote.LastQty
		}
		if quote.TotalVol > 0 {
			existing.TotalVol = quote.TotalVol
		}
		if quote.TotalVal > 0 {
			existing.TotalVal = quote.TotalVal
		}
		if !quote.Floor.IsZero() {
			existing.Floor = quote.Floor
		}
		if !quote.Ceiling.IsZero() {
			existing.Ceiling = quote.Ceiling
		}
		if !quote.RefPrice.IsZero() {
			existing.RefPrice = quote.RefPrice
		}
		if !quote.High.IsZero() {
			existing.High = quote.High
		}
		if !quote.Low.IsZero() {
			existing.Low = quote.Low
		}
		if !quote.Open.IsZero() {
			existing.Open = quote.Open
		}
		// A top-price message replaces the whole book, including a side that is
		// now empty, so missing-side SLA alerts can trigger. A message carrying no
		// level at all is dropped by the DNSE parser before it gets here, so a book
		// that empties completely is not visible in this path.
		if quote.HasDepth {
			existing.Bids = quote.Bids
			existing.Asks = quote.Asks
			existing.BestBid = quote.BestBid
			existing.BestAsk = quote.BestAsk
			existing.BidQty = quote.BidQty
			existing.AskQty = quote.AskQty
			existing.HasDepth = true
			existing.DepthAt = quote.DepthAt
		}
		if quote.ForeignBuyQty > 0 {
			existing.ForeignBuyQty = quote.ForeignBuyQty
		}
		if quote.ForeignSellQty > 0 {
			existing.ForeignSellQty = quote.ForeignSellQty
		}
		if quote.ForeignRoom > 0 {
			existing.ForeignRoom = quote.ForeignRoom
		}
		if quote.ForeignMaxRoom > 0 {
			existing.ForeignMaxRoom = quote.ForeignMaxRoom
		}
		s.Quotes[symbol] = existing
		quote = existing
	} else {
		s.Quotes[symbol] = quote
	}
	s.LastQuotes[symbol] = time.Now()

	if _, ok := s.Metadata[symbol]; !ok {
		price, _ := quote.LastPrice.Float64()
		if price == 0 {
			price, _ = quote.BestBid.Add(quote.BestAsk).Div(decimal.NewFromInt(2)).Float64()
		}

		if price > 0 {
			for sym, det := range s.Detectors {
				if det.Metadata.UnderlyingSymbol == symbol {
					det.UpdateUnderlying(price)
					s.recalculateIV(sym, originalQuote)
				}
			}
		}
	} else {
		if det, ok := s.Detectors[symbol]; ok {
			det.OnQuote(quote)
		}
		s.recalculateIV(symbol, originalQuote)
	}
	s.mu.Unlock()
}

func (s *BoardState) EvaluateAlerts() {
	if s.AlertEngine == nil {
		return
	}
	now := time.Now()
	tradingHours := isTradingHours()
	s.mu.RLock()
	feedAt := s.LastMarketData
	s.mu.RUnlock()
	feedStale := s.AlertEngine.EvaluateFeed(now, feedAt, tradingHours)
	s.mu.RLock()
	inputs := make([]alerts.Input, 0, len(s.Monitored))
	suppressed := make([]string, 0)
	for sym := range s.Monitored {
		meta, ok := s.Metadata[sym]
		if !ok {
			continue
		}
		quote := s.Quotes[sym]
		last, _ := quote.LastPrice.Float64()
		// Symbols at or below the threshold remain visible on the dashboard,
		// but are excluded from alerting and notification delivery.
		if last <= 200 {
			suppressed = append(suppressed, sym)
			continue
		}
		undQuote := s.Quotes[meta.UnderlyingSymbol]
		bid, _ := quote.BestBid.Float64()
		ask, _ := quote.BestAsk.Float64()

		input := alerts.Input{
			Now: now, Symbol: sym, Issuer: meta.IssuerName, Underlying: meta.UnderlyingSymbol,
			TradingHours: tradingHours, HasDepth: quote.HasDepth, DepthAt: quote.DepthAt, FeedStale: feedStale,
			BestBid: bid, BestAsk: ask, BidQty: quote.BidQty, AskQty: quote.AskQty,
		}

		var reasons []string
		if !meta.MaturityDate.IsZero() && meta.MaturityDate.Sub(now) <= 14*24*time.Hour {
			input.ExemptAll = true
			reasons = append(reasons, "còn không quá 14 ngày tới đáo hạn")
		}
		if !quote.LastPrice.IsZero() && !quote.Ceiling.IsZero() && quote.LastPrice.Equal(quote.Ceiling) {
			input.ExemptAsk = true
			reasons = append(reasons, "CW ở giá trần")
		}
		if !quote.LastPrice.IsZero() && !quote.Floor.IsZero() && quote.LastPrice.Equal(quote.Floor) {
			input.ExemptBid = true
			reasons = append(reasons, "CW ở giá sàn")
		}
		if !undQuote.LastPrice.IsZero() && !undQuote.Ceiling.IsZero() && undQuote.LastPrice.Equal(undQuote.Ceiling) {
			input.ExemptAsk = true
			reasons = append(reasons, "CKCS ở giá trần")
		}
		if !undQuote.LastPrice.IsZero() && !undQuote.Floor.IsZero() && undQuote.LastPrice.Equal(undQuote.Floor) {
			input.ExemptBid = true
			reasons = append(reasons, "CKCS ở giá sàn")
		}
		input.ExemptionReason = strings.Join(reasons, "; ")
		inputs = append(inputs, input)
	}
	s.mu.RUnlock()
	for _, sym := range suppressed {
		s.AlertEngine.ClearSymbol(sym)
	}
	for _, input := range inputs {
		s.AlertEngine.Evaluate(input)
	}
}

func (s *BoardState) Render() {
	s.mu.RLock()
	defer s.mu.RUnlock()

	clock := time.Now().Format("15:04:05")

	if !isTradingHours() {
		header := fmt.Sprintf("%s%s%s CW Board IV Monitor | %s🕒 Outside Market Hours (09:15 - 14:30)%s | [%s]%s",
			presentation.AnsiBold, presentation.AnsiCyan, "📊", presentation.AnsiYellow, presentation.AnsiCyan, clock, presentation.AnsiReset)
		s.TUI.Render(header, []string{presentation.AnsiDim + "Waiting for market open..." + presentation.AnsiReset}, nil)
		return
	}

	header := fmt.Sprintf("%s%s%s CW Board IV Monitor | Symbols: %d | [%s]%s",
		presentation.AnsiBold, presentation.AnsiCyan, "📊", len(s.Metadata), clock, presentation.AnsiReset)

	type symRank struct {
		symbol string
		last   time.Time
	}
	var ranks []symRank
	for sym, last := range s.LastQuotes {
		if _, ok := s.Metadata[sym]; ok {
			ranks = append(ranks, symRank{sym, last})
		}
	}
	sort.Slice(ranks, func(i, j int) bool {
		return ranks[i].last.After(ranks[j].last)
	})

	var rows []string
	rows = append(rows, fmt.Sprintf("%-10s │ %-10s │ %-8s │ %-10s │ %-10s │ %-10s │ %-10s │ %-6s",
		"SYMBOL", "ISSUER", "UND", "CW PX", "UND PX", "IV%", "VOL", "PATS"))

	s.eventsMu.Lock()
	alertCount := len(s.Events)
	s.eventsMu.Unlock()

	maxRows := s.TUI.DashboardHeight - 3
	if alertCount > 0 {
		maxRows -= alertCount
	}
	if maxRows < 5 {
		maxRows = 5
	}

	count := 0
	for _, r := range ranks {
		sym := r.symbol
		meta := s.Metadata[sym]
		quote := s.Quotes[sym]
		det := s.Detectors[sym]

		priceF, _ := quote.LastPrice.Float64()

		undPx := det.UnderlyingPrice
		ivValue := det.LastIV
		ivStr := "N/A"
		if ivValue > 0 {
			ivStr = fmt.Sprintf("%.2f%%", ivValue*100)
		}

		age := time.Since(r.last).Seconds()
		ageColor := presentation.AnsiGreen
		if age > 5 {
			ageColor = presentation.AnsiYellow
		}
		if age > 30 {
			ageColor = presentation.AnsiRed
		}

		rows = append(rows, fmt.Sprintf("%s%-10s%s │ %-10s │ %-8s │ %s%10.0f%s │ %10.0f │ %10s │ %10.1fK │ %-6d",
			presentation.AnsiBold+presentation.AnsiYellow, sym, ageColor,
			meta.IssuerName, meta.UnderlyingSymbol,
			presentation.AnsiGreen, priceF, presentation.AnsiReset,
			undPx, ivStr, float64(quote.TotalVol)/1000.0, det.Refills))

		count++
		if count >= maxRows {
			break
		}
	}

	var alerts []string
	s.eventsMu.Lock()
	for _, ev := range s.Events {
		alerts = append(alerts, "🔔 "+ev)
	}
	s.eventsMu.Unlock()

	s.TUI.Render(header, rows, alerts)
}

// --- Metadata Parser (from ssi/iboard.go) ---

type iBoardCWResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Data    struct {
		CoveredWarrantData []struct {
			domain.CWMetadata
			ExerciseRatioRaw string `json:"exerciseRatio"`
			MaturityDateRaw  string `json:"maturityDate"`
		} `json:"coveredWarrantData"`
	} `json:"data"`
}

func parseCWBoardMetadata(body []byte) (map[string]domain.CWMetadata, error) {
	var wrapper iBoardCWResponse
	if err := json.Unmarshal(body, &wrapper); err != nil {
		return nil, err
	}

	if wrapper.Code != "SUCCESS" {
		return nil, fmt.Errorf("iboard API error: %s", wrapper.Message)
	}

	result := make(map[string]domain.CWMetadata)
	for _, raw := range wrapper.Data.CoveredWarrantData {
		meta := raw.CWMetadata

		ratioParts := strings.Split(raw.ExerciseRatioRaw, ":")
		if len(ratioParts) > 0 {
			val, _ := strconv.ParseFloat(ratioParts[0], 64)
			meta.ExerciseRatio = val
		}
		if meta.ExerciseRatio == 0 {
			meta.ExerciseRatio = 1.0
		}

		t, err := time.Parse("02/01/2006", raw.MaturityDateRaw)
		if err == nil {
			meta.MaturityDate = t
		}

		result[meta.Symbol] = meta
	}

	return result, nil
}

func isCacheValid(modTime, now time.Time) bool {
	cutoff := time.Date(now.Year(), now.Month(), now.Day(), 8, 30, 0, 0, now.Location())
	if now.Before(cutoff) {
		cutoff = cutoff.AddDate(0, 0, -1)
	}
	for cutoff.Weekday() == time.Saturday || cutoff.Weekday() == time.Sunday {
		cutoff = cutoff.AddDate(0, 0, -1)
	}
	return modTime.After(cutoff)
}

func GetCWBoardMetadataWithCache(cachePath string) (map[string]domain.CWMetadata, error) {
	if cachePath != "" {
		info, err := os.Stat(cachePath)
		if err == nil {
			if isCacheValid(info.ModTime(), time.Now()) {
				data, err := os.ReadFile(cachePath)
				if err == nil {
					meta, err := parseCWBoardMetadata(data)
					if err == nil {
						return meta, nil
					}
				}
			}
		}
	}

	url := "https://iboard-query.ssi.com.vn/stock/cw/hose"
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}

	req.Header.Set("device-id", "EE0D6E68-6A93-4A81-8BC7-7512EE316020")
	req.Header.Set("referer", "https://iboard.ssi.com.vn/")
	req.Header.Set("user-agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("iboard API returned status: %s", resp.Status)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	if cachePath != "" {
		_ = os.MkdirAll(filepath.Dir(cachePath), 0755)
		_ = os.WriteFile(cachePath, body, 0644)
	}

	return parseCWBoardMetadata(body)
}

// --- Main Execution Engine ---

func main() {
	sysLogger := telemetry.GetSystemLogger()
	sysLogger.Silent = true

	cfg, err := scanner.LoadConfig("config.json")
	if err != nil {
		sysLogger.Warn("CONFIG", fmt.Sprintf("Using default config (config.json error: %v)", err))
		cfg = scanner.DefaultConfig()
	}

	forceHours := flag.Bool("force-hours", false, "Force trading hours to true for testing")
	webPort := flag.String("web-port", cfg.WebPort, "Web dashboard port (empty disables the dashboard)")
	startupNotice := flag.Bool("startup-notice", false, "Send the Zalo startup notice for a deliberate manual start")
	flag.Parse()

	if *forceHours {
		_ = os.Setenv("FORCE_TRADING_HOURS", "true")
	}

	sysLogger.Info("SYS", "🚀 Initializing Production CW Board IV Monitor...")

	// Initialize async CSV writers for ticks and pattern logs with weekly archiving
	telemetry.InitTicksWriter("logs/board_iv_ticks.csv", cfg.ArchiveWeekly)
	telemetry.InitPatternsWriter("logs/mm_patterns_board.csv", cfg.ArchiveWeekly)

	cacheDir := "data"
	_ = os.MkdirAll(cacheDir, 0755)
	cacheFile := cacheDir + "/cw_hose.json"

	metaMap, err := GetCWBoardMetadataWithCache(cacheFile)
	if err != nil {
		fmt.Printf("Metadata fetch error: %v\n", err)
		return
	}
	fmt.Printf("✅ Loaded %d Covered Warrants from HOSE.\n", len(metaMap))

	state := &BoardState{
		Metadata:     metaMap,
		Quotes:       make(map[string]domain.Quote),
		LastQuotes:   make(map[string]time.Time),
		Detectors:    make(map[string]*mm.MMDetectorV2),
		Trackers:     make(map[string]*iv.IVTracker),
		TUI:          presentation.NewTUIDashboard(),
		RiskFreeRate: cfg.RiskFreeRate,
		Monitored:    make(map[string]bool),
	}
	for sym := range cfg.UserRefTickers {
		state.Monitored[sym] = true
	}

	alertWriter := telemetry.NewAsyncCSVWriter("logs/alerts.csv", []string{
		"OccurredAt", "AlertID", "Kind", "Severity", "Rule", "Symbol", "Underlying", "DurationSeconds", "BestBid", "BestAsk", "BidQty", "AskQty", "SpreadPct", "Exemption", "Actor",
	}, cfg.ArchiveWeekly)
	zalo, zaloErr := notifier.NewZalo(cfg.Zalo.Enabled, cfg.Zalo.TokenEnv, cfg.Zalo.ChatIDsEnv)
	if zaloErr != nil {
		sysLogger.Warn("ZALO", zaloErr.Error()+"; Zalo notifications disabled")
		zalo = nil
	}
	if *startupNotice && zalo != nil && cfg.Zalo.Enabled {
		go zalo.SendStartupNotice(time.Now())
	}
	alertCfg := alerts.Config{
		Enabled:             cfg.Alerts.Enabled,
		MissingSideWarning:  time.Duration(cfg.Alerts.MissingSideWarningSeconds) * time.Second,
		MissingSideCritical: time.Duration(cfg.Alerts.MissingSideCriticalSeconds) * time.Second,
		SpreadWarningPct:    cfg.Alerts.SpreadWarningPct,
		SpreadCriticalPct:   cfg.Alerts.SpreadCriticalPct,
		SpreadPersist:       time.Duration(cfg.Alerts.SpreadPersistSeconds) * time.Second,
		SpreadRecoveryPct:   cfg.Alerts.SpreadRecoveryPct,
		MarketDataStale:     time.Duration(cfg.Alerts.MarketDataStaleSeconds) * time.Second,
		Reminder:            time.Duration(cfg.Alerts.ReminderSeconds) * time.Second,
		StartupGrace:        time.Duration(cfg.Alerts.StartupGraceSeconds) * time.Second,
	}
	state.AlertEngine = alerts.NewEngine(alertCfg, func(a alerts.Alert) {
		state.AddEvent(fmt.Sprintf("%s %s %s %s (%s)", a.Severity, a.Kind, a.Symbol, a.Rule, a.ID))
		sysLogger.Info("ALERT", notifier.FormatAlert(a))
		alertWriter.WriteRecord([]string{
			a.OccurredAt.Format(time.RFC3339), a.ID, string(a.Kind), string(a.Severity), a.Rule, a.Symbol, a.Underlying,
			fmt.Sprintf("%.0f", a.Duration.Seconds()), fmt.Sprintf("%.2f", a.BestBid), fmt.Sprintf("%.2f", a.BestAsk),
			fmt.Sprintf("%d", a.BidQty), fmt.Sprintf("%d", a.AskQty), fmt.Sprintf("%.4f", a.SpreadPct), a.ExemptionReason, a.Actor,
		})
		if zalo != nil {
			zalo.Notify(a)
		}
	})
	state.TUI.InitSplitScreen(40)

	if *webPort != "" {
		webServer := dashboard.NewServer(state.DashboardSnapshot, state.GetMetadata, cfg, "logs/scan_best_ask_iv.csv")
		if cfg.Zalo.Enabled && zalo != nil {
			secret := os.Getenv(cfg.Zalo.WebhookSecretEnv)
			webhook := zalo.WebhookHandler(secret, state.AlertEngine.Acknowledge)
			webServer.SetZaloWebhook(webhook)
			webhookPort := cfg.Zalo.WebhookPort
			if webhookPort == "" {
				webhookPort = "8087"
			}
			// Keep the public tunnel isolated from the dashboard.  Only the signed
			// Zalo callback route is served by this loopback listener.
			webhookMux := http.NewServeMux()
			webhookMux.Handle("/webhooks/zalo", webhook)
			go func() {
				addr := "127.0.0.1:" + webhookPort
				if err := http.ListenAndServe(addr, webhookMux); err != nil && err != http.ErrServerClosed {
					state.AddEvent(fmt.Sprintf("Zalo webhook server error: %v", err))
				}
			}()
			fmt.Printf("Zalo webhook listener: http://%s/webhooks/zalo\n", "127.0.0.1:"+webhookPort)
		}
		go func() {
			if err := webServer.ListenAndServe(":" + *webPort); err != nil && err != http.ErrServerClosed {
				state.AddEvent(fmt.Sprintf("Web dashboard error: %v", err))
			}
		}()
		fmt.Printf("Web dashboard: http://localhost:%s\n", *webPort)
	}

	unds := make(map[string]bool)
	logDir := "logs"
	_ = os.MkdirAll(logDir, 0755)

	// The dashboard starts its scan loop in a separate goroutine.  Keep the
	// initial population of all shared maps under the same lock used by the
	// snapshot and market-data paths so it cannot read a map mid-write.
	state.mu.Lock()
	for sym, meta := range metaMap {
		d := mm.NewMMDetectorV2(sym, meta, logDir+"/mm_patterns_board.csv")
		d.OnEvent = func(symbol, eventType string, price float64, qty int64, level int) {
			state.AddEvent(fmt.Sprintf("%s: %s (Lvl %d) @ %.0f (%d)", symbol, eventType, level, price, qty))
		}
		state.Detectors[sym] = d
		unds[meta.UnderlyingSymbol] = true

		T := time.Until(meta.MaturityDate).Hours() / 24.0 / 365.0
		if T < 0 {
			T = 0
		}
		state.Trackers[sym] = iv.NewIVTracker(0, meta.ExercisePrice, T, cfg.RiskFreeRate, meta.ExerciseRatio, 0)

		state.Quotes[sym] = domain.Quote{Symbol: sym, Exchange: "DNSE"}
		state.LastQuotes[sym] = time.Now()
	}

	allSyms := make([]string, 0, len(metaMap)+len(unds))
	for sym := range metaMap {
		allSyms = append(allSyms, sym)
	}
	for und := range unds {
		allSyms = append(allSyms, und)
	}
	state.mu.Unlock()

	brokerURL := os.Getenv("DNSE_MDDS_URL")
	if brokerURL == "" {
		brokerURL = "wss://datafeed-krx.dnse.com.vn/wss"
	}

	stream := dnse.NewDNSEMddsStreamClient(brokerURL)
	stream.SubscribeOddLot = false
	stream.SubscribePostClosing = false
	stream.SubscribeSecDef = false

	// Priority: the alerted CWs and their underlyings are subscribed first after
	// every (re)connect, so their retained books arrive before the rest of the board.
	for sym, und := range cfg.UserRefTickers {
		stream.PrioritySymbols = append(stream.PrioritySymbols, sym, und)
	}
	stream.OnConnected = func(epoch uint64) {
		state.AddEvent(fmt.Sprintf("MDDS connected (epoch %d)", epoch))
		if state.AlertEngine != nil {
			state.AlertEngine.FeedUp(time.Now())
		}
	}
	stream.OnDisconnected = func(err error) {
		state.AddEvent(fmt.Sprintf("MDDS connection lost: %v", err))
		if state.AlertEngine != nil {
			state.AlertEngine.FeedDown(time.Now())
		}
	}

	go func() {
		backoff := 1 * time.Second
		for {
			sysLogger.Info("DNSE-MDDS-Stream", "Connecting to stream...")
			err := stream.StartMarketData(allSyms, func(symbol string, quote domain.Quote) {
				state.OnQuote(symbol, quote)
			})
			if err != nil {
				sysLogger.Warn("DNSE-MDDS-Stream", fmt.Sprintf("Stream error: %v. Reconnecting in %s...", err, backoff))
				if state.AlertEngine != nil {
					state.AlertEngine.FeedDown(time.Now())
				}
				time.Sleep(backoff)
				backoff *= 2
				if backoff > 60*time.Second {
					backoff = 60 * time.Second
				}
				continue
			}
			backoff = 1 * time.Second

			// paho owns short reconnects. Poll the real socket state (not paho's
			// IsConnected, which stays true while it retries) and rebuild the client
			// only when it is down too long, silent, or subscribed incompletely.
			var downSince time.Time
			for {
				time.Sleep(streamPollInterval)
				now := time.Now()
				healthy := stream.IsHealthy()
				if healthy {
					downSince = time.Time{}
				} else if downSince.IsZero() {
					downSince = now
				}
				if reason := streamFault(now, isTradingHours(), healthy, downSince, stream.LastMessageAt(), stream.ConnectedAt(), stream.SubscribedOK()); reason != "" {
					sysLogger.Warn("DNSE-MDDS-Stream", "Stream unusable ("+reason+"). Rebuilding the connection...")
					state.AddEvent("MDDS rebuilt: " + reason)
					if state.AlertEngine != nil {
						state.AlertEngine.FeedDown(now)
					}
					break
				}
			}
			stream.Close()
		}
	}()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		state.TUI.Cleanup()
		telemetry.CloseAllAsyncWriters()
		fmt.Println("\n🛑 Exiting Production Board Monitor...")
		os.Exit(0)
	}()

	for range ticker.C {
		state.EvaluateAlerts()
		state.Render()
	}
}
