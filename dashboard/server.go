package dashboard

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"sort"
	"sync"
	"time"

	"cw_board_iv_prod/scanner"
)

//go:embed web/*
var assets embed.FS

type Symbol struct {
	Symbol          string    `json:"symbol"`
	Issuer          string    `json:"issuer"`
	Underlying      string    `json:"underlying"`
	UnderlyingPrice float64   `json:"underlyingPrice"`
	Last            float64   `json:"last"`
	BestBid         float64   `json:"bestBid"`
	BestAsk         float64   `json:"bestAsk"`
	BidQty          int64     `json:"bidQty"`
	AskQty          int64     `json:"askQty"`
	LiveIV          float64   `json:"liveIv"`
	TotalVolume     int64     `json:"totalVolume"`
	Refills         int       `json:"refills"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

type Snapshot struct {
	GeneratedAt  time.Time      `json:"generatedAt"`
	TradingHours bool           `json:"tradingHours"`
	Issuers      map[string]int `json:"issuers"`
	Symbols      []Symbol       `json:"symbols"`
}

type MetaInfo struct {
	ExercisePrice float64
	ExerciseRatio float64
	MaturityDate  time.Time
}

type payload struct {
	Snapshot
	Candidates       []scanner.CandidateResult `json:"candidates"`
	ScannerUpdatedAt time.Time                 `json:"scannerUpdatedAt"`
	ScannerError     string                    `json:"scannerError,omitempty"`
}

type Server struct {
	snapshot         func() Snapshot
	getMeta          func(sym string) (MetaInfo, bool)
	cfg              *scanner.Config
	outPath          string
	mu               sync.RWMutex
	candidates       []scanner.CandidateResult
	scannerUpdatedAt time.Time
	scannerError     string
	zaloWebhook      http.Handler
}

func (s *Server) SetZaloWebhook(handler http.Handler) { s.zaloWebhook = handler }

func NewServer(snapshot func() Snapshot, getMeta func(sym string) (MetaInfo, bool), cfg *scanner.Config, outPath string) *Server {
	return &Server{
		snapshot: snapshot,
		getMeta:  getMeta,
		cfg:      cfg,
		outPath:  outPath,
	}
}

func (s *Server) scan() {
	snap := s.snapshot()
	items := make([]scanner.LiveSymbol, 0, len(snap.Symbols))
	for _, sym := range snap.Symbols {
		exPx := 0.0
		ratio := 1.0
		var matDate time.Time
		if s.getMeta != nil {
			if m, ok := s.getMeta(sym.Symbol); ok {
				exPx = m.ExercisePrice
				ratio = m.ExerciseRatio
				matDate = m.MaturityDate
			}
		}
		items = append(items, scanner.LiveSymbol{
			Symbol:          sym.Symbol,
			Issuer:          sym.Issuer,
			Underlying:      sym.Underlying,
			UnderlyingPrice: sym.UnderlyingPrice,
			BestAsk:         sym.BestAsk,
			AskQty:          sym.AskQty,
			LiveIV:          sym.LiveIV,
			ExercisePrice:   exPx,
			ExerciseRatio:   ratio,
			MaturityDate:    matDate,
		})
	}

	results, _, err := scanner.ScanLiveSymbols(items, s.cfg, s.outPath)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.scannerUpdatedAt = time.Now()
	if err != nil {
		s.scannerError = err.Error()
		return
	}
	s.scannerError = ""
	s.candidates = results
}

func (s *Server) scanLoop() {
	s.scan()
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		s.scan()
	}
}

func (s *Server) apiSnapshot(w http.ResponseWriter, _ *http.Request) {
	s.mu.RLock()
	result := append([]scanner.CandidateResult(nil), s.candidates...)
	updated, scanErr := s.scannerUpdatedAt, s.scannerError
	s.mu.RUnlock()
	sort.Slice(result, func(i, j int) bool { return result[i].AskIV < result[j].AskIV })
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(payload{Snapshot: s.snapshot(), Candidates: result, ScannerUpdatedAt: updated, ScannerError: scanErr})
}

func (s *Server) ListenAndServe(addr string) error {
	web, err := fs.Sub(assets, "web")
	if err != nil {
		return fmt.Errorf("load dashboard assets: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/snapshot", s.apiSnapshot)
	if s.zaloWebhook != nil {
		mux.Handle("/webhooks/zalo", s.zaloWebhook)
	}
	mux.Handle("/", http.FileServer(http.FS(web)))
	go s.scanLoop()
	return (&http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe()
}
