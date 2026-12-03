package scanner

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"cw_board_iv_prod/iv"
)

// UserRefTickers maps user reference CW symbols to underlying stock tickers (default fallback).
var UserRefTickers = map[string]string{
	"CACB2616": "ACB",
	"CHDB2610": "HDB",
	"CHPG2629": "HPG",
	"CLPB2607": "LPB",
	"CMWG2621": "MWG",
	"CSHB2615": "SHB",
	"CSTB2624": "STB",
	"CTCB2615": "TCB",
	"CTPB2609": "TPB",
	"CVIB2606": "VIB",
	"CVIC2607": "VIC",
	"CVPB2619": "VPB",
	"CVHM2615": "VHM",
}

const (
	StdMultiplier = 1.0
	MinMMQty      = 100000
	RiskFreeRate  = 0.06
)

type Config struct {
	// Feed selects the market-data source: "dnse" (default) or "mbs".
	Feed           string            `json:"feed"`
	RiskFreeRate   float64           `json:"risk_free_rate"`
	WebPort        string            `json:"web_port"`
	MinMMQty       float64           `json:"min_mm_qty"`
	StdMultiplier  float64           `json:"std_multiplier"`
	ArchiveWeekly  bool              `json:"archive_weekly"`
	UserRefTickers map[string]string `json:"user_ref_tickers"`
	Alerts         AlertConfig       `json:"alerts"`
	Zalo           ZaloConfig        `json:"zalo"`
}

type AlertConfig struct {
	Enabled                    bool    `json:"enabled"`
	MissingSideWarningSeconds  int     `json:"missing_side_warning_seconds"`
	MissingSideCriticalSeconds int     `json:"missing_side_critical_seconds"`
	SpreadWarningPct           float64 `json:"spread_warning_pct"`
	SpreadCriticalPct          float64 `json:"spread_critical_pct"`
	SpreadPersistSeconds       int     `json:"spread_persist_seconds"`
	SpreadRecoveryPct          float64 `json:"spread_recovery_pct"`
	MarketDataStaleSeconds     int     `json:"market_data_stale_seconds"`
	ReminderSeconds            int     `json:"reminder_seconds"`
	StartupGraceSeconds        int     `json:"startup_grace_seconds"`
}

type ZaloConfig struct {
	Enabled          bool   `json:"enabled"`
	TokenEnv         string `json:"token_env"`
	ChatIDsEnv       string `json:"chat_ids_env"`
	WebhookSecretEnv string `json:"webhook_secret_env"`
	WebhookPort      string `json:"webhook_port"`
}

func DefaultConfig() *Config {
	refs := make(map[string]string)
	for k, v := range UserRefTickers {
		refs[k] = v
	}
	return &Config{
		Feed:           "dnse",
		RiskFreeRate:   RiskFreeRate,
		WebPort:        "8086",
		MinMMQty:       MinMMQty,
		StdMultiplier:  StdMultiplier,
		ArchiveWeekly:  true,
		UserRefTickers: refs,
		Alerts:         AlertConfig{Enabled: true, MissingSideWarningSeconds: 180, MissingSideCriticalSeconds: 300, SpreadWarningPct: 4.5, SpreadCriticalPct: 5, SpreadPersistSeconds: 10, SpreadRecoveryPct: 4.5, MarketDataStaleSeconds: 15, ReminderSeconds: 300, StartupGraceSeconds: 30},
		Zalo:           ZaloConfig{Enabled: false, TokenEnv: "ZALO_BOT_TOKEN", ChatIDsEnv: "ZALO_CHAT_IDS", WebhookSecretEnv: "ZALO_WEBHOOK_SECRET", WebhookPort: "8087"},
	}
}

func LoadConfig(path string) (*Config, error) {
	cfg := DefaultConfig()
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	if err := json.Unmarshal(data, cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

// CalculateAskIV uses the high-precision SQB-1H Halley algorithm from iv package
func CalculateAskIV(Pcw, S, K, T, r, kRatio float64) float64 {
	if Pcw <= 0 || S <= 0 || K <= 0 || T <= 0 || kRatio <= 0 {
		return math.NaN()
	}
	sig := iv.CalculateIVSQB1H(Pcw, S, K, T, r, kRatio, 0.4)
	if sig <= 0 || math.IsNaN(sig) || math.IsInf(sig, 0) {
		return math.NaN()
	}
	return sig * 100.0
}

type IBoardCWItem struct {
	StockSymbol      string      `json:"stockSymbol"`
	UnderlyingSymbol string      `json:"underlyingSymbol"`
	IssuerName       string      `json:"issuerName"`
	Best1Offer       interface{} `json:"best1Offer"`
	Best1OfferVol    interface{} `json:"best1OfferVol"`
	ExercisePrice    interface{} `json:"exercisePrice"`
	ExerciseRatio    interface{} `json:"exerciseRatio"`
	MaturityDate     string      `json:"maturityDate"`
}

type IBoardCWWrapper struct {
	Data struct {
		CoveredWarrantData []IBoardCWItem `json:"coveredWarrantData"`
	} `json:"data"`
}

type CWData struct {
	Symbol          string
	Underlying      string
	Issuer          string
	BestAsk         float64
	BestAskVol      float64
	ExercisePrice   float64
	ExerciseRatio   float64
	UnderlyingPrice float64
	AskIV           float64
	MMQty           float64
	MMEvent         string
}

type GroupStats struct {
	Median    float64 `json:"median"`
	StdDev    float64 `json:"stdDev"`
	Threshold float64 `json:"threshold"`
}

type CandidateResult struct {
	Symbol       string  `json:"symbol"`
	Underlying   string  `json:"underlying"`
	Issuer       string  `json:"issuer"`
	BestAsk      float64 `json:"bestAsk"`
	AskIV        float64 `json:"askIV"`
	RefSymbol    string  `json:"refSymbol"`
	RefAskIV     float64 `json:"refAskIV"`
	UndMedian    float64 `json:"undMedian"`
	UndThreshold float64 `json:"undThreshold"`
	MMQty        float64 `json:"mmQty"`
	Cond1Pass    bool    `json:"cond1Pass"`
	Cond2Pass    bool    `json:"cond2Pass"`
	Cond3Pass    bool    `json:"cond3Pass"`
	AllPass      bool    `json:"allPass"`
	Event        string  `json:"event"`
}

type LiveSymbol struct {
	Symbol          string
	Issuer          string
	Underlying      string
	UnderlyingPrice float64
	BestAsk         float64
	AskQty          int64
	LiveIV          float64
	ExercisePrice   float64
	ExerciseRatio   float64
	MaturityDate    time.Time
}

func parseFloat(val interface{}) float64 {
	if val == nil {
		return 0
	}
	switch v := val.(type) {
	case float64:
		return v
	case string:
		f, _ := strconv.ParseFloat(v, 64)
		return f
	}
	return 0
}

func parseRatio(val interface{}) float64 {
	s := fmt.Sprintf("%v", val)
	parts := strings.Split(s, ":")
	if len(parts) > 0 {
		f, err := strconv.ParseFloat(parts[0], 64)
		if err == nil && f > 0 {
			return f
		}
	}
	return 1.0
}

func calcMedian(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	sorted := make([]float64, len(vals))
	copy(sorted, vals)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2.0
}

func calcStdDev(vals []float64, mean float64) float64 {
	if len(vals) < 2 {
		return 0
	}
	var sumSq float64
	for _, v := range vals {
		diff := v - mean
		sumSq += diff * diff
	}
	return math.Sqrt(sumSq / float64(len(vals)-1))
}

// ScanLiveSymbols performs in-memory scanning without touching the disk CSV files
func ScanLiveSymbols(items []LiveSymbol, cfg *Config, outCsvPath string) ([]CandidateResult, map[string]GroupStats, error) {
	if cfg == nil {
		cfg = DefaultConfig()
	}

	userRefs := cfg.UserRefTickers
	if len(userRefs) == 0 {
		userRefs = UserRefTickers
	}

	now := time.Now()
	var cwList []CWData

	for _, item := range items {
		T := 0.0
		if !item.MaturityDate.IsZero() {
			T = item.MaturityDate.Sub(now).Hours() / 24.0 / 365.0
			if T < 0 {
				T = 0
			}
		}

		askIV := 0.0
		if item.BestAsk > 0 && item.UnderlyingPrice > 0 && item.ExercisePrice > 0 && T > 0 {
			askIV = CalculateAskIV(item.BestAsk, item.UnderlyingPrice, item.ExercisePrice, T, cfg.RiskFreeRate, item.ExerciseRatio)
		}
		if math.IsNaN(askIV) || askIV <= 0 {
			askIV = item.LiveIV
		}

		cwList = append(cwList, CWData{
			Symbol:          item.Symbol,
			Underlying:      item.Underlying,
			Issuer:          item.Issuer,
			BestAsk:         item.BestAsk,
			BestAskVol:      float64(item.AskQty),
			ExercisePrice:   item.ExercisePrice,
			ExerciseRatio:   item.ExerciseRatio,
			UnderlyingPrice: item.UnderlyingPrice,
			AskIV:           askIV,
			MMQty:           float64(item.AskQty),
			MMEvent:         "BEST_ASK",
		})
	}

	return evaluateCandidates(cwList, userRefs, cfg.StdMultiplier, cfg.MinMMQty, outCsvPath)
}

func evaluateCandidates(cwList []CWData, userRefs map[string]string, stdMultiplier, minMMQty float64, outCsvPath string) ([]CandidateResult, map[string]GroupStats, error) {
	refAskIV := make(map[string]float64)
	refByUnd := make(map[string]string)
	for refSym, und := range userRefs {
		refByUnd[und] = refSym
	}

	for refSym, und := range userRefs {
		for _, cw := range cwList {
			if cw.Symbol == refSym && !math.IsNaN(cw.AskIV) && cw.AskIV > 0 {
				refAskIV[und] = cw.AskIV
				break
			}
		}
	}

	groupIVs := make(map[string][]float64)
	for _, cw := range cwList {
		if !math.IsNaN(cw.AskIV) && cw.AskIV > 0 {
			groupIVs[cw.Underlying] = append(groupIVs[cw.Underlying], cw.AskIV)
		}
	}

	undStats := make(map[string]GroupStats)
	for und, ivs := range groupIVs {
		med := calcMedian(ivs)
		var mean float64
		for _, v := range ivs {
			mean += v
		}
		mean /= float64(len(ivs))
		std := calcStdDev(ivs, mean)
		thresh := med - (stdMultiplier * std)
		undStats[und] = GroupStats{Median: med, StdDev: std, Threshold: thresh}
	}

	var results []CandidateResult
	for _, cw := range cwList {
		if math.IsNaN(cw.AskIV) || cw.AskIV <= 0 {
			continue
		}

		refIV, hasRef := refAskIV[cw.Underlying]
		cond1 := hasRef && (cw.AskIV < refIV)

		st, hasSt := undStats[cw.Underlying]
		cond2 := hasSt && (cw.AskIV < st.Threshold)

		cond3 := cw.MMQty >= minMMQty

		results = append(results, CandidateResult{
			Symbol:       cw.Symbol,
			Underlying:   cw.Underlying,
			Issuer:       cw.Issuer,
			BestAsk:      cw.BestAsk,
			AskIV:        cw.AskIV,
			RefSymbol:    refByUnd[cw.Underlying],
			RefAskIV:     refIV,
			UndMedian:    st.Median,
			UndThreshold: st.Threshold,
			MMQty:        cw.MMQty,
			Cond1Pass:    cond1,
			Cond2Pass:    cond2,
			Cond3Pass:    cond3,
			AllPass:      cond1 && cond2 && cond3,
			Event:        cw.MMEvent,
		})
	}

	sort.Slice(results, func(i, j int) bool {
		return results[i].AskIV < results[j].AskIV
	})

	if outCsvPath != "" {
		_ = os.MkdirAll(filepath.Dir(outCsvPath), 0755)
		outFile, err := os.Create(outCsvPath)
		if err == nil {
			defer outFile.Close()
			wCSV := csv.NewWriter(outFile)
			defer wCSV.Flush()

			_ = wCSV.Write([]string{
				"Symbol", "Underlying", "Issuer", "BestAsk", "Ask_IV%",
				"Ref_Symbol", "Ref_Ask_IV%", "Und_Ask_Median", "Und_Threshold",
				"MM_Qty", "Cond1_Pass", "Cond2_Pass", "Cond3_Pass", "All_Pass", "Event",
			})

			for _, r := range results {
				_ = wCSV.Write([]string{
					r.Symbol,
					r.Underlying,
					r.Issuer,
					fmt.Sprintf("%.2f", r.BestAsk),
					fmt.Sprintf("%.2f", r.AskIV),
					r.RefSymbol,
					fmt.Sprintf("%.2f", r.RefAskIV),
					fmt.Sprintf("%.2f", r.UndMedian),
					fmt.Sprintf("%.2f", r.UndThreshold),
					fmt.Sprintf("%.0f", r.MMQty),
					fmt.Sprintf("%t", r.Cond1Pass),
					fmt.Sprintf("%t", r.Cond2Pass),
					fmt.Sprintf("%t", r.Cond3Pass),
					fmt.Sprintf("%t", r.AllPass),
					r.Event,
				})
			}
		}
	}

	return results, undStats, nil
}

// RunScanner executes the scanner engine from files (for CLI and backward compatibility)
func RunScanner(jsonPath, logPath, outCsvPath string) ([]CandidateResult, map[string]GroupStats, error) {
	logFile, err := os.Open(logPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to open log file %s: %w", logPath, err)
	}
	defer logFile.Close()

	r := csv.NewReader(logFile)
	header, err := r.Read()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read log header: %w", err)
	}

	colIdx := make(map[string]int)
	for i, name := range header {
		colIdx[name] = i
	}

	symToUndPx := make(map[string]float64)
	eventIVMap := make(map[string]float64)
	eventQtyMap := make(map[string]float64)
	eventNameMap := make(map[string]string)

	for {
		record, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			continue
		}

		sym := record[colIdx["Symbol"]]
		event := record[colIdx["Event"]]
		pxStr := record[colIdx["Price"]]
		qtyStr := record[colIdx["Qty"]]
		ivStr := record[colIdx["IV%"]]
		undStr := record[colIdx["Underlying"]]

		_ = pxStr
		undPx, _ := strconv.ParseFloat(undStr, 64)
		if undPx > 0 {
			symToUndPx[sym] = undPx
		}

		ivVal, _ := strconv.ParseFloat(ivStr, 64)
		qtyVal, _ := strconv.ParseFloat(qtyStr, 64)

		if ivVal > 0 {
			eventIVMap[sym] = ivVal
			eventQtyMap[sym] = qtyVal
			eventNameMap[sym] = event
		}
	}

	jsonBytes, err := os.ReadFile(jsonPath)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to read JSON file %s: %w", jsonPath, err)
	}

	var wrapper IBoardCWWrapper
	if err := json.Unmarshal(jsonBytes, &wrapper); err != nil {
		return nil, nil, fmt.Errorf("failed to unmarshal JSON: %w", err)
	}

	now := time.Now()
	var cwList []CWData

	for _, item := range wrapper.Data.CoveredWarrantData {
		sym := item.StockSymbol
		und := item.UnderlyingSymbol
		issuer := item.IssuerName
		bestAsk := parseFloat(item.Best1Offer)
		bestAskVol := parseFloat(item.Best1OfferVol)
		exPx := parseFloat(item.ExercisePrice)
		ratio := parseRatio(item.ExerciseRatio)

		var T float64
		if item.MaturityDate != "" {
			tMat, err := time.Parse("02/01/2006", item.MaturityDate)
			if err == nil {
				T = tMat.Sub(now).Hours() / 24.0 / 365.0
			}
		}

		undPx := symToUndPx[sym]
		askIV := CalculateAskIV(bestAsk, undPx, exPx, T, RiskFreeRate, ratio)
		if math.IsNaN(askIV) || askIV <= 0 {
			if val, ok := eventIVMap[sym]; ok {
				askIV = val
			}
		}

		mmQty := bestAskVol
		if q, ok := eventQtyMap[sym]; ok && q > 0 {
			mmQty = q
		}

		mmEv := "BEST_ASK"
		if ev, ok := eventNameMap[sym]; ok {
			mmEv = ev
		}

		cwList = append(cwList, CWData{
			Symbol:          sym,
			Underlying:      und,
			Issuer:          issuer,
			BestAsk:         bestAsk,
			BestAskVol:      bestAskVol,
			ExercisePrice:   exPx,
			ExerciseRatio:   ratio,
			UnderlyingPrice: undPx,
			AskIV:           askIV,
			MMQty:           mmQty,
			MMEvent:         mmEv,
		})
	}

	return evaluateCandidates(cwList, UserRefTickers, StdMultiplier, MinMMQty, outCsvPath)
}
