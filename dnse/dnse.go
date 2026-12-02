package dnse

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/telemetry"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/shopspring/decimal"
)

type DNSEMddsStreamClient struct {
	BrokerURL            string
	Symbols              []string
	OnQuote              func(symbol string, quote domain.Quote)
	client               mqtt.Client
	mu                   sync.Mutex
	lastQuoteFP          map[string]string
	isClosing            bool
	SubscribeOddLot      bool
	SubscribePostClosing bool
	SubscribeSecDef      bool
}

func NewDNSEMddsStreamClient(brokerURL string) *DNSEMddsStreamClient {
	if brokerURL == "" {
		brokerURL = "wss://datafeed-krx.dnse.com.vn/wss"
	}
	return &DNSEMddsStreamClient{
		BrokerURL:   brokerURL,
		lastQuoteFP: make(map[string]string),
	}
}

// Subscription pacing. The KRX datafeed broker closes the WebSocket when a
// connect fires a large burst of individual SUBSCRIBE frames. The web client
// (banggia.dnse.com.vn) instead batches ~40 topics per SUBSCRIBE at QoS 0,
// paced ~100ms apart. We mirror that behavior here.
const (
	mddsSubscribeQoS        byte          = 0
	mddsSubscribeBatchSize  int           = 40
	mddsSubscribeBatchDelay time.Duration = 100 * time.Millisecond
)

func (c *DNSEMddsStreamClient) Connect() error {
	c.mu.Lock()
	c.isClosing = false
	c.mu.Unlock()

	username := os.Getenv("DNSE_MQTT_USER")
	if username == "" {
		username = "entrade"
	}
	password := os.Getenv("DNSE_MQTT_PASS")
	if password == "" {
		password = "entrade"
	}

	opts := mqtt.NewClientOptions()
	opts.AddBroker(c.BrokerURL)
	opts.SetClientID(fmt.Sprintf("WebTrading_c3ce41bf_%d", time.Now().UnixNano()/1e6))
	opts.SetUsername(username)
	opts.SetPassword(password)
	opts.SetProtocolVersion(4)
	opts.SetTLSConfig(&tls.Config{InsecureSkipVerify: false})

	opts.SetHTTPHeaders(http.Header{
		"Origin":                 []string{"https://banggia.dnse.com.vn"},
		"User-Agent":             []string{"Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0 Safari/537.36"},
		"Sec-WebSocket-Protocol": []string{"mqtt"},
	})

	opts.OnConnect = func(client mqtt.Client) {
		telemetry.GetSystemLogger().Info("DNSE-MDDS-Stream", "Connected to DNSE MDDS MQTT broker")
		c.mu.Lock()
		symbols := c.Symbols
		c.mu.Unlock()

		// Collect every topic first, then send them in batched SubscribeMultiple
		// frames off the OnConnect goroutine (see batchSubscribe). Firing one
		// SUBSCRIBE per topic synchronously here overwhelms the broker and triggers
		// a disconnect/reconnect loop for large universes.
		topics := make([]string, 0, len(symbols)*4)
		for _, sym := range symbols {
			// StockInfo variants
			topics = append(topics, fmt.Sprintf("quotes/krx/mdds/stockinfo/v1/roundlot/symbol/%s", sym))
			if c.SubscribeOddLot {
				topics = append(topics, fmt.Sprintf("quotes/krx/mdds/stockinfo/v1/oddlot/symbol/%s", sym))
			}
			if c.SubscribePostClosing {
				topics = append(topics, fmt.Sprintf("quotes/krx/mdds/stockinfo/v1/postclosing/symbol/%s", sym))
			}

			// TopPrice (Depth) variants
			topics = append(topics, fmt.Sprintf("quotes/krx/mdds/topprice/v1/roundlot/symbol/%s", sym))
			if c.SubscribeOddLot {
				topics = append(topics, fmt.Sprintf("quotes/krx/mdds/topprice/v1/oddlot/symbol/%s", sym))
			}

			// Tick (Trade)
			topics = append(topics, fmt.Sprintf("quotes/krx/mdds/tick/v1/roundlot/symbol/%s", sym))

			// SecurityDefinition
			if c.SubscribeSecDef {
				topics = append(topics, fmt.Sprintf("quotes/krx/mdds/secdef/v1/roundlot/symbol/%s", sym))
			}
		}

		go c.batchSubscribe(client, topics)
	}

	opts.SetDefaultPublishHandler(c.handleMddsPublish)

	c.client = mqtt.NewClient(opts)
	if token := c.client.Connect(); token.Wait() && token.Error() != nil {
		return token.Error()
	}
	return nil
}

// batchSubscribe sends the given topics as batched SubscribeMultiple frames,
// pausing mddsSubscribeBatchDelay between batches, so a large universe doesn't
// hit the broker with one giant burst of SUBSCRIBE packets (which the KRX
// datafeed answers by closing the connection). Mirrors the web client, which
// batches ~40 topics per QoS-0 SUBSCRIBE paced ~100ms apart. Intended to run
// in its own goroutine so it never blocks paho's OnConnect callback.
func (c *DNSEMddsStreamClient) batchSubscribe(client mqtt.Client, topics []string) {
	if len(topics) == 0 {
		return
	}

	for i := 0; i < len(topics); i += mddsSubscribeBatchSize {
		end := i + mddsSubscribeBatchSize
		if end > len(topics) {
			end = len(topics)
		}
		filters := make(map[string]byte, end-i)
		for _, t := range topics[i:end] {
			filters[t] = mddsSubscribeQoS
		}

		// Bail out if the connection was closed mid-subscribe (e.g. shutdown or a
		// drop) so we don't spin sending into a dead client.
		c.mu.Lock()
		closing := c.isClosing
		c.mu.Unlock()
		if closing || !client.IsConnectionOpen() {
			return
		}

		client.SubscribeMultiple(filters, nil)

		if end < len(topics) {
			time.Sleep(mddsSubscribeBatchDelay)
		}
	}
	telemetry.GetSystemLogger().Info("DNSE-MDDS-Stream", fmt.Sprintf("Subscribed to %d KRX topics (batched)", len(topics)))
}

func (c *DNSEMddsStreamClient) handleMddsPublish(client mqtt.Client, msg mqtt.Message) {
	now := time.Now()
	payload := msg.Payload()
	topic := msg.Topic()

	parts := strings.Split(topic, "/")
	symbol := parts[len(parts)-1]

	if sdRaw, ok := extractWrapperField1(payload); ok {
		// We don't act on secdef in cw_board_iv, but we extract it to prevent parsing crashes
		_ = sdRaw
		return
	}

	parsedSym, eventType, price, qty, totalVol, isQuote, bids, bidVols, asks, askVols, side, buyForeignQty, sellForeignQty, foreignRoom, expectedPrice, expectedQty, tradingSessionID, exchTime, buyForeignValue, sellForeignValue, closePrice := ParseDNSEProto(payload)
	if parsedSym != "" {
		symbol = parsedSym
	}

	if symbol == "" {
		return
	}

	board := ""
	if strings.Contains(topic, "/roundlot/") {
		board = "G1"
	} else if strings.Contains(topic, "/oddlot/") {
		board = "G4"
	} else if strings.Contains(topic, "/postclosing/") {
		board = "G6"
	}

	tTime := now
	if !exchTime.IsZero() {
		tTime = exchTime
	}

	if isQuote {
		c.mu.Lock()
		qfp := getMddsQuoteFingerprint(bids, bidVols, asks, askVols)
		lastFP, exists := c.lastQuoteFP[symbol]
		if exists && qfp == lastFP {
			c.mu.Unlock()
			return
		}
		c.lastQuoteFP[symbol] = qfp
		c.mu.Unlock()

		if c.OnQuote != nil {
			domainBids := make([]domain.PricePoint, len(bids))
			for idx, p := range bids {
				domainBids[idx] = domain.PricePoint{
					Price:    domain.ScalePriceToVND(decimal.NewFromFloat(p), symbol, "DNSE"),
					Quantity: domain.LotsToShares(int64(bidVols[idx]), symbol),
				}
			}

			domainAsks := make([]domain.PricePoint, len(asks))
			for idx, p := range asks {
				domainAsks[idx] = domain.PricePoint{
					Price:    domain.ScalePriceToVND(decimal.NewFromFloat(p), symbol, "DNSE"),
					Quantity: domain.LotsToShares(int64(askVols[idx]), symbol),
				}
			}

			quote := domain.Quote{
				Symbol:           symbol,
				Bids:             domainBids,
				Asks:             domainAsks,
				Timestamp:        tTime,
				Exchange:         "DNSE",
				RawChannel:       "mdds_topprice",
				HasDepth:         true,
				DepthAt:          tTime,
				Board:            board,
				TradingSessionID: tradingSessionID,
			}

			if len(domainBids) > 0 {
				quote.BestBid = domainBids[0].Price
				quote.BidQty = domainBids[0].Quantity
			}
			if len(domainAsks) > 0 {
				quote.BestAsk = domainAsks[0].Price
				quote.AskQty = domainAsks[0].Quantity
			}

			c.OnQuote(symbol, quote)
		}
	} else if eventType == "TRADE" {
		hasForeign := buyForeignQty > 0 || sellForeignQty > 0 || foreignRoom > 0 ||
			buyForeignValue > 0 || sellForeignValue > 0
		hasExpected := expectedPrice > 0
		if (price <= 0 || qty <= 0) && !hasForeign && !hasExpected {
			return
		}
		if c.OnQuote != nil {
			quote := domain.Quote{
				Symbol:           symbol,
				LastPrice:        domain.ScalePriceToVND(decimal.NewFromFloat(price), symbol, "DNSE"),
				LastQty:          domain.LotsToShares(int64(qty), symbol),
				TotalVol:         domain.LotsToShares(int64(totalVol), symbol),
				Timestamp:        tTime,
				Exchange:         "DNSE",
				RawChannel:       "mdds_trade",
				Side:             side,
				Board:            board,
				TradingSessionID: tradingSessionID,
				ForeignBuyQty:    domain.LotsToShares(buyForeignQty, symbol),
				ForeignSellQty:   domain.LotsToShares(sellForeignQty, symbol),
				ForeignRoom:      domain.LotsToShares(foreignRoom, symbol),
			}
			_ = buyForeignValue
			_ = sellForeignValue
			_ = closePrice
			if expectedPrice > 0 {
				quote.ExpectedPrice = domain.ScalePriceToVND(decimal.NewFromFloat(expectedPrice), symbol, "DNSE")
			}
			if expectedQty > 0 {
				quote.ExpectedQuantity = domain.LotsToShares(expectedQty, symbol)
			}
			c.OnQuote(symbol, quote)
		}
	}
}

func (c *DNSEMddsStreamClient) StartMarketData(symbols []string, onQuote func(string, domain.Quote)) error {
	c.mu.Lock()
	c.Symbols = symbols
	c.OnQuote = onQuote
	c.mu.Unlock()

	return c.Connect()
}

func (c *DNSEMddsStreamClient) Close() {
	c.mu.Lock()
	c.isClosing = true
	if c.client != nil {
		c.client.Disconnect(250)
	}
	c.mu.Unlock()
}

func (c *DNSEMddsStreamClient) IsHealthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isClosing {
		return false
	}
	return c.client != nil && c.client.IsConnected()
}

func getMddsQuoteFingerprint(bids []float64, bidVols []float64, asks []float64, askVols []float64) string {
	var parts []string
	for i := 0; i < len(bids); i++ {
		parts = append(parts, fmt.Sprintf("%.2f:%f", bids[i], bidVols[i]))
	}
	for i := 0; i < len(asks); i++ {
		parts = append(parts, fmt.Sprintf("%.2f:%f", asks[i], askVols[i]))
	}
	return strings.Join(parts, "|")
}

func ParseDNSEProto(data []byte) (
	symbol string,
	eventType string,
	price float64,
	qty float64,
	totalVol float64,
	isQuote bool,
	bids []float64,
	bidVols []float64,
	asks []float64,
	askVols []float64,
	side string,
	buyForeignQty int64,
	sellForeignQty int64,
	foreignRoom int64,
	expectedPrice float64,
	expectedQty int64,
	tradingSessionID int64,
	exchTime time.Time,
	buyForeignValue float64,
	sellForeignValue float64,
	closePrice float64,
) {
	i := 0
	for i < len(data) {
		tag, n := decodeVarint(data[i:])
		if n == 0 {
			break
		}
		i += n
		wireType := tag & 0x07
		fieldNum := tag >> 3

		if wireType == 2 {
			length, nL := decodeVarint(data[i:])
			if nL == 0 {
				break
			}
			i += nL
			if i+int(length) > len(data) {
				break
			}
			subData := data[i : i+int(length)]
			i += int(length)

			if fieldNum == 41 {
				symbol, price, qty, totalVol, buyForeignQty, sellForeignQty, foreignRoom, expectedPrice, expectedQty, tradingSessionID, exchTime, buyForeignValue, sellForeignValue, closePrice = parseMddsStockInfo(subData)
				eventType = "TRADE"
			} else if fieldNum == 45 {
				symbol, price, qty, totalVol, side, tradingSessionID, exchTime = parseMddsTick(subData)
				eventType = "TRADE"
			} else if fieldNum == 46 {
				symbol, isQuote, bids, bidVols, asks, askVols = parseMddsTopPrice(subData)
				eventType = "QUOTE"
			}
		} else {
			i = skipProtoField(data, i, wireType)
		}
	}
	return
}

func parseMddsTimestamp(data []byte) time.Time {
	var seconds int64
	var nanos int32
	i := 0
	for i < len(data) {
		tag, n := decodeVarint(data[i:])
		if n == 0 {
			break
		}
		i += n
		wireType := tag & 0x07
		fieldNum := tag >> 3
		if fieldNum == 1 && wireType == 0 {
			val, nV := decodeVarint(data[i:])
			seconds = int64(val)
			i += nV
		} else if fieldNum == 2 && wireType == 0 {
			val, nV := decodeVarint(data[i:])
			nanos = int32(val)
			i += nV
		} else {
			i = skipProtoField(data, i, wireType)
		}
	}
	if seconds == 0 {
		return time.Time{}
	}
	return time.Unix(seconds, int64(nanos))
}

func parseMddsStockInfo(data []byte) (
	symbol string,
	price float64,
	qty float64,
	totalVol float64,
	buyForeignQty int64,
	sellForeignQty int64,
	foreignRoom int64,
	expectedPrice float64,
	expectedQty int64,
	tradingSessionID int64,
	exchTime time.Time,
	buyForeignValue float64,
	sellForeignValue float64,
	closePrice float64,
) {
	i := 0
	for i < len(data) {
		tag, n := decodeVarint(data[i:])
		if n == 0 {
			break
		}
		i += n
		wireType := tag & 0x07
		fieldNum := tag >> 3

		if fieldNum == 4 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			symbol = string(data[i : i+int(length)])
			i += int(length)
		} else if fieldNum == 5 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			exchTime = parseMddsTimestamp(data[i : i+int(length)])
			i += int(length)
		} else if fieldNum == 15 && wireType == 1 {
			closePrice, i = readFloat64Field(data, i)
		} else if fieldNum == 17 {
			val, nV := decodeVarint(data[i:])
			buyForeignQty = int64(val)
			i += nV
		} else if fieldNum == 18 {
			val, nV := decodeVarint(data[i:])
			sellForeignQty = int64(val)
			i += nV
		} else if fieldNum == 21 && wireType == 1 {
			expectedPrice, i = readFloat64Field(data, i)
		} else if fieldNum == 22 {
			val, nV := decodeVarint(data[i:])
			expectedQty = int64(val)
			i += nV
		} else if fieldNum == 24 {
			if wireType == 1 {
				totalVol, i = readFloat64Field(data, i)
			} else if wireType == 0 {
				val, nV := decodeVarint(data[i:])
				totalVol = float64(val)
				i += nV
			}
		} else if fieldNum == 28 && wireType == 1 {
			price, i = readFloat64Field(data, i)
		} else if fieldNum == 29 && wireType == 1 {
			qty, i = readFloat64Field(data, i)
		} else if fieldNum == 33 {
			val, nV := decodeVarint(data[i:])
			tradingSessionID = int64(val)
			i += nV
		} else if fieldNum == 58 && wireType == 1 {
			buyForeignValue, i = readFloat64Field(data, i)
		} else if fieldNum == 59 && wireType == 1 {
			sellForeignValue, i = readFloat64Field(data, i)
		} else if fieldNum == 60 {
			val, nV := decodeVarint(data[i:])
			foreignRoom = int64(val)
			i += nV
		} else {
			i = skipProtoField(data, i, wireType)
		}
	}
	return
}

func parseMddsTick(data []byte) (
	symbol string,
	price float64,
	qty float64,
	totalVol float64,
	side string,
	tradingSessionID int64,
	exchTime time.Time,
) {
	i := 0
	for i < len(data) {
		tag, n := decodeVarint(data[i:])
		if n == 0 {
			break
		}
		i += n
		wireType := tag & 0x07
		fieldNum := tag >> 3

		if fieldNum == 4 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			symbol = string(data[i : i+int(length)])
			i += int(length)
		} else if fieldNum == 5 && wireType == 1 {
			price, i = readFloat64Field(data, i)
		} else if fieldNum == 6 && wireType == 1 {
			qty, i = readFloat64Field(data, i)
		} else if fieldNum == 7 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			exchTime = parseMddsTimestamp(data[i : i+int(length)])
			i += int(length)
		} else if fieldNum == 9 {
			val, nV := decodeVarint(data[i:])
			tradingSessionID = int64(val)
			i += nV
		} else if fieldNum == 10 {
			if wireType == 0 {
				val, nV := decodeVarint(data[i:])
				totalVol = float64(val)
				i += nV
			} else if wireType == 1 {
				totalVol, i = readFloat64Field(data, i)
			}
		} else if fieldNum == 12 {
			val, nV := decodeVarint(data[i:])
			sideInt := int64(val)
			i += nV
			if sideInt == 1 {
				side = "B"
			} else if sideInt == 2 {
				side = "S"
			}
		} else {
			i = skipProtoField(data, i, wireType)
		}
	}
	return
}

func parseMddsTopPrice(data []byte) (symbol string, isQuote bool, bids []float64, bidVols []float64, asks []float64, askVols []float64) {
	i := 0
	for i < len(data) {
		tag, n := decodeVarint(data[i:])
		if n == 0 {
			break
		}
		i += n
		wireType := tag & 0x07
		fieldNum := tag >> 3

		if fieldNum == 4 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			symbol = string(data[i : i+int(length)])
			i += int(length)
		} else if fieldNum == 6 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			p, q := parseMddsOrderMini(data[i : i+int(length)])
			bids = append(bids, p)
			bidVols = append(bidVols, q)
			i += int(length)
			isQuote = true
		} else if fieldNum == 7 && wireType == 2 {
			length, nL := decodeVarint(data[i:])
			i += nL
			if length > uint64(len(data)) || i+int(length) > len(data) {
				break
			}
			p, q := parseMddsOrderMini(data[i : i+int(length)])
			asks = append(asks, p)
			askVols = append(askVols, q)
			i += int(length)
			isQuote = true
		} else {
			i = skipProtoField(data, i, wireType)
		}
	}
	return
}

func parseMddsOrderMini(data []byte) (price float64, qty float64) {
	i := 0
	for i < len(data) {
		tag, n := decodeVarint(data[i:])
		if n == 0 {
			break
		}
		i += n
		wireType := tag & 0x07
		fieldNum := tag >> 3

		if fieldNum == 1 && wireType == 1 {
			price, i = readFloat64Field(data, i)
		} else if fieldNum == 2 && wireType == 1 {
			qty, i = readFloat64Field(data, i)
		} else {
			i = skipProtoField(data, i, wireType)
		}
	}
	return
}

func extractWrapperField1(data []byte) ([]byte, bool) {
	if len(data) < 2 {
		return nil, false
	}
	tag, n := decodeVarint(data)
	if n == 0 {
		return nil, false
	}
	wireType := tag & 0x07
	fieldNum := tag >> 3
	if fieldNum != 1 || wireType != 2 {
		return nil, false
	}
	length, nL := decodeVarint(data[n:])
	if nL == 0 || n+nL+int(length) > len(data) {
		return nil, false
	}
	return data[n+nL : n+nL+int(length)], true
}

func decodeVarint(data []byte) (uint64, int) {
	var val uint64
	var shift uint
	for i, b := range data {
		val |= uint64(b&0x7F) << shift
		if (b & 0x80) == 0 {
			return val, i + 1
		}
		shift += 7
		if shift >= 64 {
			break
		}
	}
	return 0, 0
}

func skipProtoField(data []byte, i int, wireType uint64) int {
	switch wireType {
	case 0:
		_, n := decodeVarint(data[i:])
		return i + n
	case 1:
		return i + 8
	case 2:
		length, n := decodeVarint(data[i:])
		return i + n + int(length)
	case 5:
		return i + 4
	default:
		return i
	}
}

func readFloat64Field(data []byte, i int) (float64, int) {
	if i+8 <= len(data) {
		bits := binary.LittleEndian.Uint64(data[i : i+8])
		return math.Float64frombits(bits), i + 8
	}
	return 0, i
}
