package mm

import (
	"encoding/csv"
	"fmt"
	"math"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/iv"
	"cw_board_iv_prod/telemetry"
)

type OnEventV2Func func(symbol, eventType string, price float64, qty int64, level int)

type MMDetectorV2 struct {
	mu              sync.Mutex
	Symbol          string
	Metadata        domain.CWMetadata
	LogFile         string
	OnEvent         OnEventV2Func
	UnderlyingPrice float64
	Refills         int
	LastRefillAt    time.Time
	LastIV          float64
	BidDepthHistory map[string]int64
	AskDepthHistory map[string]int64
	MinQty          int64
	MinRefillDelta  int64
	TrackingPercent float64
}

func NewMMDetectorV2(symbol string, meta domain.CWMetadata, logFile string) *MMDetectorV2 {
	return &MMDetectorV2{
		Symbol:          symbol,
		Metadata:        meta,
		LogFile:         logFile,
		BidDepthHistory: make(map[string]int64),
		AskDepthHistory: make(map[string]int64),
		MinQty:          20000,
		MinRefillDelta:  1000,
		TrackingPercent: 0.025,
	}
}

func (d *MMDetectorV2) UpdateUnderlying(price float64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.UnderlyingPrice = price
}

func (d *MMDetectorV2) OnQuote(quote domain.Quote) {
	d.mu.Lock()
	defer d.mu.Unlock()

	var currentBids []domain.PricePoint
	var currentAsks []domain.PricePoint

	for i := 0; i < 3 && i < len(quote.Bids); i++ {
		currentBids = append(currentBids, quote.Bids[i])
	}
	for i := 0; i < 3 && i < len(quote.Asks); i++ {
		currentAsks = append(currentAsks, quote.Asks[i])
	}

	if len(currentBids) == 0 && !quote.BestBid.IsZero() && quote.BidQty > 0 {
		currentBids = append(currentBids, domain.PricePoint{Price: quote.BestBid, Quantity: quote.BidQty})
	}
	if len(currentAsks) == 0 && !quote.BestAsk.IsZero() && quote.AskQty > 0 {
		currentAsks = append(currentAsks, domain.PricePoint{Price: quote.BestAsk, Quantity: quote.AskQty})
	}

	activeBidPrices := make(map[string]bool)
	for _, bp := range currentBids {
		activeBidPrices[bp.Price.String()] = true
	}
	activeAskPrices := make(map[string]bool)
	for _, ap := range currentAsks {
		activeAskPrices[ap.Price.String()] = true
	}

	cancelledBids := make(map[string]int64)
	var lowestActiveBid decimal.Decimal
	hasBidBoundary := len(currentBids) == 3
	if hasBidBoundary {
		lowestActiveBid = currentBids[2].Price
	}

	for priceStr, prevQty := range d.BidDepthHistory {
		if prevQty > 0 && !activeBidPrices[priceStr] {
			pDecimal, err := decimal.NewFromString(priceStr)
			if err == nil && hasBidBoundary && pDecimal.LessThan(lowestActiveBid) {
				continue
			}
			cancelledBids[priceStr] = prevQty
			d.BidDepthHistory[priceStr] = 0
		}
	}

	cancelledAsks := make(map[string]int64)
	var highestActiveAsk decimal.Decimal
	hasAskBoundary := len(currentAsks) == 3
	if hasAskBoundary {
		highestActiveAsk = currentAsks[2].Price
	}

	for priceStr, prevQty := range d.AskDepthHistory {
		if prevQty > 0 && !activeAskPrices[priceStr] {
			pDecimal, err := decimal.NewFromString(priceStr)
			if err == nil && hasAskBoundary && pDecimal.GreaterThan(highestActiveAsk) {
				continue
			}
			cancelledAsks[priceStr] = prevQty
			d.AskDepthHistory[priceStr] = 0
		}
	}

	appearedBids := make(map[string]int64)
	for level, bp := range currentBids {
		priceStr := bp.Price.String()
		qty := bp.Quantity

		prevQty, exists := d.BidDepthHistory[priceStr]
		if !exists {
			prevQty = 0
		}

		d.BidDepthHistory[priceStr] = qty

		if exists && qty > prevQty && qty >= d.MinQty {
			delta := qty - prevQty
			if delta >= d.MinRefillDelta {
				d.logEvent("BID_REFILL", bp.Price, qty, level)
				d.Refills++
				d.LastRefillAt = time.Now()
			}
		}

		if qty >= d.MinQty && qty > prevQty {
			appearedBids[priceStr] = qty
		}
	}

	appearedAsks := make(map[string]int64)
	for level, ap := range currentAsks {
		priceStr := ap.Price.String()
		qty := ap.Quantity

		prevQty, exists := d.AskDepthHistory[priceStr]
		if !exists {
			prevQty = 0
		}

		d.AskDepthHistory[priceStr] = qty

		if exists && qty > prevQty && qty >= d.MinQty {
			delta := qty - prevQty
			if delta >= d.MinRefillDelta {
				d.logEvent("ASK_REFILL", ap.Price, qty, level)
				d.Refills++
				d.LastRefillAt = time.Now()
			}
		}

		if qty >= d.MinQty && qty > prevQty {
			appearedAsks[priceStr] = qty
		}
	}

	for pOldStr, qOld := range cancelledBids {
		for pNewStr, qNew := range appearedBids {
			if pOldStr == pNewStr {
				continue
			}

			diff := math.Abs(float64(qNew - qOld))
			maxDiff := float64(qOld) * d.TrackingPercent

			if diff <= maxDiff {
				pNewDecimal, _ := decimal.NewFromString(pNewStr)
				level := 0
				for lvl, bp := range currentBids {
					if bp.Price.String() == pNewStr {
						level = lvl
						break
					}
				}
				d.logEvent("PRICE_TRACKING_BID", pNewDecimal, qNew, level)
				delete(appearedBids, pNewStr)
				break
			}
		}
	}

	for pOldStr, qOld := range cancelledAsks {
		for pNewStr, qNew := range appearedAsks {
			if pOldStr == pNewStr {
				continue
			}

			diff := math.Abs(float64(qNew - qOld))
			maxDiff := float64(qOld) * d.TrackingPercent

			if diff <= maxDiff {
				pNewDecimal, _ := decimal.NewFromString(pNewStr)
				level := 0
				for lvl, ap := range currentAsks {
					if ap.Price.String() == pNewStr {
						level = lvl
						break
					}
				}
				d.logEvent("PRICE_TRACKING_ASK", pNewDecimal, qNew, level)
				delete(appearedAsks, pNewStr)
				break
			}
		}
	}

	d.evictStaleEntries(d.BidDepthHistory, currentBids)
	d.evictStaleEntries(d.AskDepthHistory, currentAsks)
}

func (d *MMDetectorV2) logEvent(eventType string, price decimal.Decimal, qty int64, level int) {
	priceF, _ := price.Float64()

	T := time.Until(d.Metadata.MaturityDate).Hours() / 24.0 / 365.0
	if T < 0 {
		T = 0
	}
	ivVal := iv.CalculateIV(priceF, d.UnderlyingPrice, d.Metadata.ExercisePrice, T, 0.06, d.Metadata.ExerciseRatio, d.LastIV)
	d.LastIV = ivVal

	telemetry.GetSystemLogger().Info("MMV2", fmt.Sprintf("%s: %s (Lvl %d) @ %.2f (Qty %d, IV %.2f%%, Und %.2f)",
		eventType, d.Symbol, level, priceF, qty, ivVal*100, d.UnderlyingPrice))

	if d.OnEvent != nil {
		d.OnEvent(d.Symbol, eventType, priceF, qty, level)
	}

	if pw := telemetry.GetPatternsWriter(); pw != nil {
		pw.WriteRecord([]string{
			time.Now().Format(time.RFC3339),
			d.Symbol,
			eventType,
			fmt.Sprintf("%.2f", priceF),
			fmt.Sprintf("%d", qty),
			fmt.Sprintf("%.2f", ivVal*100),
			fmt.Sprintf("%.2f", d.UnderlyingPrice),
			fmt.Sprintf("%d", level),
		})
	} else if d.LogFile != "" {
		go d.writeToCSV(eventType, priceF, qty, ivVal, d.UnderlyingPrice, level)
	}
}

var csvMuV2 sync.Mutex

func (d *MMDetectorV2) writeToCSV(eventType string, price float64, qty int64, iv float64, und float64, level int) {
	csvMuV2.Lock()
	defer csvMuV2.Unlock()

	f, err := os.OpenFile(d.LogFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()

	writer := csv.NewWriter(f)
	defer writer.Flush()

	info, _ := f.Stat()
	if info.Size() == 0 {
		writer.Write([]string{"Timestamp", "Symbol", "Event", "Price", "Qty", "IV%", "Underlying", "Level"})
	}

	record := []string{
		time.Now().Format(time.RFC3339),
		d.Symbol,
		eventType,
		fmt.Sprintf("%.2f", price),
		fmt.Sprintf("%d", qty),
		fmt.Sprintf("%.2f", iv*100),
		fmt.Sprintf("%.2f", und),
		fmt.Sprintf("%d", level),
	}
	writer.Write(record)
}

func (d *MMDetectorV2) evictStaleEntries(history map[string]int64, current []domain.PricePoint) {
	if len(history) <= 50 {
		return
	}

	var refPrice decimal.Decimal
	if len(current) > 0 {
		refPrice = current[0].Price
	} else {
		for k, v := range history {
			if v == 0 {
				delete(history, k)
			}
		}
		return
	}

	activeSet := make(map[string]bool)
	for _, p := range current {
		activeSet[p.Price.String()] = true
	}

	type entry struct {
		priceStr string
		distance decimal.Decimal
	}

	var entries []entry
	for priceStr, qty := range history {
		if activeSet[priceStr] {
			continue
		}
		if qty > 0 {
			continue
		}

		pDecimal, err := decimal.NewFromString(priceStr)
		if err != nil {
			delete(history, priceStr)
			continue
		}

		dist := refPrice.Sub(pDecimal).Abs()
		entries = append(entries, entry{priceStr: priceStr, distance: dist})
	}

	sort.Slice(entries, func(i, j int) bool {
		return entries[i].distance.GreaterThan(entries[j].distance)
	})

	target := 40
	for _, ent := range entries {
		if len(history) <= target {
			break
		}
		delete(history, ent.priceStr)
	}
}
