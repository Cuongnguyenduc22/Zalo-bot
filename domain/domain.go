package domain

import (
	"strings"
	"time"

	"github.com/shopspring/decimal"
)

// PricePoint represents a single level in the order book.
type PricePoint struct {
	Price    decimal.Decimal `json:"price"`
	Quantity int64           `json:"quantity"`
}

// Quote.RawChannel values. They are feed-neutral: every market-data feed labels its
// frames with these, and the consumer keys behaviour on them.
const (
	ChannelBook     = "book"     // a full replacement of the order book
	ChannelTrade    = "trade"    // a matched trade (and session data riding with it)
	ChannelSnapshot = "snapshot" // a seed from an HTTP snapshot, not a live frame
	ChannelReplay   = "replay"   // a retained trade from an earlier day, stripped of prices
)

// Quote represents a multi-level market data snapshot.
type Quote struct {
	Symbol     string          `json:"symbol"`
	LastPrice  decimal.Decimal `json:"last_price"`
	LastQty    int64           `json:"last_qty"`
	Bids       []PricePoint    `json:"bids"`
	Asks       []PricePoint    `json:"asks"`
	Timestamp  time.Time       `json:"timestamp"`
	Exchange   string          `json:"exchange"`
	RawChannel string          `json:"raw_channel"`
	HasDepth   bool            `json:"has_depth"`
	DepthAt    time.Time       `json:"depth_at"`

	BestBid decimal.Decimal `json:"best_bid"`
	BestAsk decimal.Decimal `json:"best_ask"`
	BidQty  int64           `json:"bid_qty"`
	AskQty  int64           `json:"ask_qty"`

	RefPrice decimal.Decimal `json:"ref_price"`
	Open     decimal.Decimal `json:"open"`
	High     decimal.Decimal `json:"high"`
	Low      decimal.Decimal `json:"low"`
	Ceiling  decimal.Decimal `json:"ceiling"`
	Floor    decimal.Decimal `json:"floor"`

	TotalVol int64 `json:"total_vol"`
	TotalVal int64 `json:"total_val"`

	ForeignBuyQty  int64 `json:"foreign_buy_qty"`
	ForeignSellQty int64 `json:"foreign_sell_qty"`
	ForeignRoom    int64 `json:"foreign_room"`
	ForeignMaxRoom int64 `json:"foreign_max_room"`

	// Retained is true when the MQTT broker replayed this frame from its
	// last-value store right after a SUBSCRIBE (every connect and reconnect).
	// Such a frame can be days old: its Timestamp is the original exchange time.
	Retained bool `json:"retained"`

	Side             string          `json:"side"`
	Board            string          `json:"board"`
	TradingSessionID int64           `json:"trading_session_id"`
	ExpectedPrice    decimal.Decimal `json:"expected_price"`
	ExpectedQuantity int64           `json:"expected_qty"`
}

// CWMetadata represents technical parameters for a Covered Warrant.
type CWMetadata struct {
	Symbol           string    `json:"stockSymbol"`
	UnderlyingSymbol string    `json:"underlyingSymbol"`
	IssuerName       string    `json:"issuerName"`
	WarrantType      string    `json:"coveredWarrantType"`
	ExercisePrice    float64   `json:"exercisePrice"`
	ExerciseRatio    float64   `json:"-"`
	MaturityDate     time.Time `json:"-"`
	LastTradingDate  string    `json:"lastTradingDate"`
}

type InstrumentType string

const (
	STOCK   InstrumentType = "STOCK"
	WARRANT InstrumentType = "WARRANT"
	FUTURE  InstrumentType = "FUTURE"
	UNKNOWN InstrumentType = "UNKNOWN"
)

func GetInstrumentType(symbol string) InstrumentType {
	symbol = strings.ToUpper(symbol)
	symbolLen := len(symbol)

	if symbolLen == 3 {
		return STOCK
	}
	if symbolLen == 8 && symbol[0] == 'C' {
		return WARRANT
	}
	if symbolLen > 3 && (strings.HasPrefix(symbol, "E1") || strings.HasPrefix(symbol, "FU")) {
		return STOCK
	}
	if symbolLen > 3 && symbol[0] != 'C' {
		return FUTURE
	}
	return UNKNOWN
}

func ScalePriceToVND(price decimal.Decimal, symbol string, exchange string) decimal.Decimal {
	if price.IsZero() || price.IsNegative() {
		return price
	}

	instType := GetInstrumentType(symbol)
	shouldScale := false
	switch instType {
	case STOCK:
		if price.LessThan(decimal.NewFromInt(1000)) {
			shouldScale = true
		}
	case WARRANT:
		if price.LessThan(decimal.NewFromInt(10)) {
			shouldScale = true
		}
	case FUTURE:
		shouldScale = false
	}

	if shouldScale {
		return price.Mul(decimal.NewFromInt(1000))
	}
	return price
}

const (
	VNStockLotSize      = 10
	VNDerivativeLotSize = 1
)

func LotsToShares(lots int64, symbol string) int64 {
	symbolUpper := strings.ToUpper(symbol)
	if strings.HasPrefix(symbolUpper, "VN30F") {
		return lots * VNDerivativeLotSize
	}
	return lots * VNStockLotSize
}
