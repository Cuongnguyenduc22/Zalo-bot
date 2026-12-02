package dnse

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/telemetry"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/shopspring/decimal"
)

type DNSEMddsStreamClient struct {
	BrokerURL string
	Symbols   []string
	// PrioritySymbols are subscribed first after every (re)connect, so the
	// symbols that drive alerts get their retained book before the rest of the
	// universe. Symbols not in Symbols are ignored.
	PrioritySymbols []string
	OnQuote         func(symbol string, quote domain.Quote)

	// Lifecycle callbacks. They run on paho goroutines and must not block.
	OnConnected    func(epoch uint64)                // every successful connect and reconnect
	OnDisconnected func(err error)                   // the MQTT session dropped; paho will retry
	OnSubscribed   func(epoch uint64, complete bool) // subscribe pass finished for this epoch

	client               mqtt.Client
	mu                   sync.Mutex
	lastQuoteFP          map[string]string
	isClosing            bool
	SubscribeOddLot      bool
	SubscribePostClosing bool
	SubscribeSecDef      bool

	epoch           atomic.Uint64 // incremented by every OnConnect
	subGen          atomic.Uint64 // cancels superseded batchSubscribe loops
	subOK           atomic.Bool   // every batch of the current epoch was acknowledged
	connectedAtNano atomic.Int64
	lastMsgNano     atomic.Int64
	retainedCount   atomic.Int64 // retained frames received in the current epoch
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

// Subscription pacing. The KRX datafeed broker rate-limits SUBSCRIBE bursts and
// closes the WebSocket when a connect fires too many frames too quickly (see
// trading-client-go docs/core/ERROR_REFERENCE.md 3.3.23: 40 topics per frame
// fired 60+ frames in 6 s and caused disconnect loops on large universes). The
// reference client batches 100 topics per SUBSCRIBE at QoS 0, 150 ms apart.
const (
	mddsSubscribeQoS        byte          = 0
	mddsSubscribeBatchSize  int           = 100
	mddsSubscribeBatchDelay time.Duration = 150 * time.Millisecond

	mddsKeepAlive           = 30 * time.Second
	mddsPingTimeout         = 10 * time.Second
	mddsConnectTimeout      = 15 * time.Second
	mddsMaxReconnectBackoff = 15 * time.Second
)

// mddsSubackWait bounds how long batchSubscribe waits, after the last batch is
// sent, for the remaining SUBACKs. A var only so tests can shorten it.
var mddsSubackWait = 15 * time.Second

// mddsReplayLogDelay is how long after a connect the retained-frame count is
// logged. A var only so tests can shorten it.
var mddsReplayLogDelay = 5 * time.Second

// Epoch returns the number of MQTT sessions established so far (0 before the
// first connect). It changes on every connect and reconnect.
func (c *DNSEMddsStreamClient) Epoch() uint64 { return c.epoch.Load() }

// SubscribedOK reports whether every SUBSCRIBE batch of the current epoch was
// acknowledged by the broker without refusal.
func (c *DNSEMddsStreamClient) SubscribedOK() bool { return c.subOK.Load() }

// ConnectedAt is when the current MQTT session was established (zero before the
// first connect).
func (c *DNSEMddsStreamClient) ConnectedAt() time.Time {
	n := c.connectedAtNano.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// LastMessageAt is when the last publish was received on any topic (zero if none).
func (c *DNSEMddsStreamClient) LastMessageAt() time.Time {
	n := c.lastMsgNano.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// isCurrent reports whether client is the client this struct currently owns. A
// superseded client (replaced by Connect) must not feed callbacks or subscribe.
func (c *DNSEMddsStreamClient) isCurrent(client mqtt.Client) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.client != nil && c.client == client
}

func (c *DNSEMddsStreamClient) Connect() error {
	// Tear down any previous client first. Without this a second Connect leaves
	// the old paho client auto-reconnecting in the background, feeding the same
	// callbacks in parallel with the new one.
	c.mu.Lock()
	old := c.client
	c.client = nil
	c.isClosing = false
	c.mu.Unlock()
	if old != nil {
		c.subGen.Add(1)
		old.Disconnect(250)
	}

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
	opts.SetKeepAlive(mddsKeepAlive)
	opts.SetPingTimeout(mddsPingTimeout)
	opts.SetConnectTimeout(mddsConnectTimeout)

	// Bound paho's reconnect backoff. It doubles its sleep while the same loss
	// repeats, capped at MaxReconnectInterval, which defaults to TEN MINUTES: two
	// drops a few seconds apart can otherwise leave the process with no socket
	// for minutes (trading-client-go 2026-08-06/07 incident).
	opts.SetAutoReconnect(true)
	opts.SetMaxReconnectInterval(mddsMaxReconnectBackoff)

	// Surface drops. paho's default handler writes a single DEBUG line to a
	// discard logger, so without this a drop leaves no trace in the log.
	opts.SetConnectionLostHandler(func(client mqtt.Client, err error) {
		if !c.isCurrent(client) {
			return
		}
		c.subOK.Store(false)
		telemetry.GetSystemLogger().Warn("DNSE-MDDS-Stream",
			fmt.Sprintf("Connection lost: %v — paho will retry (max interval %s)", err, mddsMaxReconnectBackoff))
		c.mu.Lock()
		onLost := c.OnDisconnected
		c.mu.Unlock()
		if onLost != nil {
			onLost(err)
		}
	})
	opts.SetReconnectingHandler(func(client mqtt.Client, _ *mqtt.ClientOptions) {
		if !c.isCurrent(client) {
			return
		}
		telemetry.GetSystemLogger().Info("DNSE-MDDS-Stream", "Reconnect attempt starting")
	})

	opts.SetHTTPHeaders(http.Header{
		"Origin":                 []string{"https://banggia.dnse.com.vn"},
		"User-Agent":             []string{"Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0 Safari/537.36"},
		"Sec-WebSocket-Protocol": []string{"mqtt"},
	})

	opts.OnConnect = c.onConnect
	opts.SetDefaultPublishHandler(c.handleMddsPublish)

	client := mqtt.NewClient(opts)
	c.mu.Lock()
	c.client = client
	c.mu.Unlock()
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return token.Error()
	}
	return nil
}

// onConnect runs on every connect and reconnect. The session is clean, so the
// broker has forgotten every subscription: all of them must be re-sent.
func (c *DNSEMddsStreamClient) onConnect(client mqtt.Client) {
	if !c.isCurrent(client) {
		return
	}
	epoch := c.epoch.Add(1)
	gen := c.subGen.Add(1) // cancels any batchSubscribe loop of an earlier epoch
	c.subOK.Store(false)
	c.connectedAtNano.Store(time.Now().UnixNano())
	c.retainedCount.Store(0)

	c.mu.Lock()
	// A book identical to the last one before the drop would otherwise be
	// swallowed by the fingerprint filter, so the consumer would never learn that
	// the replayed (retained) book arrived.
	c.lastQuoteFP = make(map[string]string)
	symbols := append([]string(nil), c.Symbols...)
	priority := append([]string(nil), c.PrioritySymbols...)
	onConnected := c.OnConnected
	c.mu.Unlock()

	telemetry.GetSystemLogger().Info("DNSE-MDDS-Stream", fmt.Sprintf("Connected to DNSE MDDS MQTT broker (epoch %d)", epoch))
	time.AfterFunc(mddsReplayLogDelay, func() {
		if c.epoch.Load() == epoch {
			telemetry.GetSystemLogger().Info("DNSE-MDDS-Stream",
				fmt.Sprintf("MDDS replay: %d retained frames in the first %s of epoch %d", c.retainedCount.Load(), mddsReplayLogDelay, epoch))
		}
	})
	if onConnected != nil {
		onConnected(epoch)
	}

	go c.batchSubscribe(client, c.buildTopics(symbols, priority), epoch, gen)
}

// buildTopics lists every topic to subscribe, priority symbols first.
func (c *DNSEMddsStreamClient) buildTopics(symbols, priority []string) []string {
	inUniverse := make(map[string]bool, len(symbols))
	for _, s := range symbols {
		inUniverse[s] = true
	}
	ordered := make([]string, 0, len(symbols))
	seen := make(map[string]bool, len(symbols))
	for _, s := range priority {
		if inUniverse[s] && !seen[s] {
			seen[s] = true
			ordered = append(ordered, s)
		}
	}
	for _, s := range symbols {
		if !seen[s] {
			seen[s] = true
			ordered = append(ordered, s)
		}
	}

	topics := make([]string, 0, len(ordered)*4)
	for _, sym := range ordered {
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
	return topics
}

// subAborted reports whether a subscribe pass must stop: the client is closing,
// was superseded by a newer connect (gen), or the socket is down.
func (c *DNSEMddsStreamClient) subAborted(client mqtt.Client, gen uint64) bool {
	c.mu.Lock()
	closing := c.isClosing
	c.mu.Unlock()
	return closing || c.subGen.Load() != gen || !client.IsConnectionOpen()
}

type subscribeBatch struct {
	filters map[string]byte
	token   mqtt.Token
	failed  bool
}

// batchSubscribe sends the topics as paced SubscribeMultiple frames, then waits
// for every SUBACK. It runs in its own goroutine so it never blocks paho's
// OnConnect callback, and it exits as soon as its generation is superseded.
func (c *DNSEMddsStreamClient) batchSubscribe(client mqtt.Client, topics []string, epoch, gen uint64) {
	if len(topics) == 0 {
		return
	}
	started := time.Now()
	batches := make([]*subscribeBatch, 0, len(topics)/mddsSubscribeBatchSize+1)
	sent := 0
	for i := 0; i < len(topics); i += mddsSubscribeBatchSize {
		end := i + mddsSubscribeBatchSize
		if end > len(topics) {
			end = len(topics)
		}
		if c.subAborted(client, gen) {
			telemetry.GetSystemLogger().Warn("DNSE-MDDS-Stream",
				fmt.Sprintf("Subscribe aborted after %d of %d topics (%v): connection closed or superseded", sent, len(topics), time.Since(started).Round(time.Millisecond)))
			return
		}
		filters := make(map[string]byte, end-i)
		for _, t := range topics[i:end] {
			filters[t] = mddsSubscribeQoS
		}
		batches = append(batches, &subscribeBatch{filters: filters, token: client.SubscribeMultiple(filters, nil)})
		sent = end
		if end < len(topics) {
			time.Sleep(mddsSubscribeBatchDelay)
		}
	}

	refused, errs, unacked := collectSubacks(batches)
	// A batch that errored or never got a SUBACK on a socket that is still up is
	// retried once; the refused (0x80) topics are the broker's decision and are
	// only reported.
	if errs+unacked > 0 && !c.subAborted(client, gen) {
		var retry []*subscribeBatch
		for _, b := range batches {
			if b.failed {
				retry = append(retry, &subscribeBatch{filters: b.filters, token: client.SubscribeMultiple(b.filters, nil)})
			}
		}
		r2, e2, u2 := collectSubacks(retry)
		refused = append(refused, r2...)
		errs, unacked = e2, u2
	}

	complete := len(refused) == 0 && errs == 0 && unacked == 0
	msg := fmt.Sprintf("Subscribed to %d KRX topics in %d batches (%v): %d refused, %d batch errors, %d batches without SUBACK",
		len(topics), len(batches), time.Since(started).Round(time.Millisecond), len(refused), errs, unacked)
	if complete {
		telemetry.GetSystemLogger().Info("DNSE-MDDS-Stream", msg)
	} else {
		sort.Strings(refused)
		if len(refused) > 5 {
			msg += fmt.Sprintf("; refused e.g. %v", refused[:5])
		} else if len(refused) > 0 {
			msg += fmt.Sprintf("; refused %v", refused)
		}
		telemetry.GetSystemLogger().Warn("DNSE-MDDS-Stream", msg)
	}

	// Only the newest generation may publish a result; a superseded pass has
	// nothing to say about the current session.
	if c.subGen.Load() != gen {
		return
	}
	c.subOK.Store(complete)
	c.mu.Lock()
	onSub := c.OnSubscribed
	c.mu.Unlock()
	if onSub != nil {
		onSub(epoch, complete)
	}
}

// collectSubacks waits (up to mddsSubackWait in total) for every batch's SUBACK
// and marks the batches that errored or timed out as failed.
func collectSubacks(batches []*subscribeBatch) (refused []string, errs, unacked int) {
	deadline := time.Now().Add(mddsSubackWait)
	for _, b := range batches {
		b.failed = false
		if !b.token.WaitTimeout(time.Until(deadline)) {
			unacked++
			b.failed = true
			continue
		}
		if err := b.token.Error(); err != nil {
			errs++
			b.failed = true
			continue
		}
		if st, ok := b.token.(*mqtt.SubscribeToken); ok {
			for topic, code := range st.Result() {
				if code == 0x80 {
					refused = append(refused, topic)
				}
			}
		}
	}
	return refused, errs, unacked
}

func (c *DNSEMddsStreamClient) handleMddsPublish(client mqtt.Client, msg mqtt.Message) {
	// A superseded client (replaced by Connect) must not feed the consumer.
	if !c.isCurrent(client) {
		return
	}
	now := time.Now()
	c.lastMsgNano.Store(now.UnixNano())
	retained := msg.Retained()
	if retained {
		c.retainedCount.Add(1)
	}
	payload := msg.Payload()
	topic := msg.Topic()

	parts := strings.Split(topic, "/")
	symbol := parts[len(parts)-1]

	if sdRaw, ok := extractWrapperField1(payload); ok {
		// We don't act on secdef in cw_board_iv, but we extract it to prevent parsing crashes
		_ = sdRaw
		return
	}

	parsedSym, eventType, price, qty, totalVol, isQuote, bids, bidVols, asks, askVols, side, buyForeignQty, sellForeignQty, foreignRoom, expectedPrice, expectedQty, tradingSessionID, exchTime, buyForeignValue, sellForeignValue, closePrice, refPrice, ceilingPrice, floorPrice := ParseDNSEProto(payload)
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
				Retained:         retained,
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
		// A StockInfo can carry only the session bounds (reference/ceiling/floor),
		// republished each morning without any last trade. They drive the
		// at-ceiling / at-floor exemptions, so such a frame must be delivered.
		hasSession := refPrice > 0 || ceilingPrice > 0 || floorPrice > 0
		if (price <= 0 || qty <= 0) && !hasForeign && !hasExpected && !hasSession {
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
				Retained:         retained,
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
			quote.RefPrice = scaleSessionPrice(refPrice, symbol)
			quote.Ceiling = scaleSessionPrice(ceilingPrice, symbol)
			quote.Floor = scaleSessionPrice(floorPrice, symbol)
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

// scaleSessionPrice converts a StockInfo session bound (reference, ceiling or
// floor) from the wire's thousands of VND to VND. Unlike domain.ScalePriceToVND
// it does not guess from the magnitude: every MDDS equity and covered-warrant
// price is in thousands (trading-client-go normalizeMddsPrice), and a warrant
// ceiling can legitimately exceed the 10 that heuristic treats as already-VND.
// A zero (absent) bound stays zero.
func scaleSessionPrice(p float64, symbol string) decimal.Decimal {
	if p <= 0 {
		return decimal.Zero
	}
	d := decimal.NewFromFloat(p)
	if domain.GetInstrumentType(symbol) == domain.FUTURE {
		return d
	}
	return d.Mul(decimal.NewFromInt(1000))
}

func (c *DNSEMddsStreamClient) StartMarketData(symbols []string, onQuote func(string, domain.Quote)) error {
	c.mu.Lock()
	// Copy: the caller's slice must not be aliased by later appends.
	c.Symbols = append([]string(nil), symbols...)
	c.OnQuote = onQuote
	c.mu.Unlock()

	return c.Connect()
}

// Close tears the session down and cancels any in-flight subscribe pass. A later
// StartMarketData / Connect starts a fresh client.
func (c *DNSEMddsStreamClient) Close() {
	c.mu.Lock()
	c.isClosing = true
	client := c.client
	c.mu.Unlock()
	c.subGen.Add(1)
	c.subOK.Store(false)
	if client != nil {
		client.Disconnect(250)
	}
}

// IsHealthy reports whether the MQTT socket is actually open. paho's
// IsConnected() is deliberately not used: with AutoReconnect enabled it keeps
// returning true while paho is still retrying, which hides a dead connection
// from the supervisor.
func (c *DNSEMddsStreamClient) IsHealthy() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.isClosing {
		return false
	}
	return c.client != nil && c.client.IsConnectionOpen()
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
	refPrice float64,
	ceilingPrice float64,
	floorPrice float64,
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
				symbol, price, qty, totalVol, buyForeignQty, sellForeignQty, foreignRoom, expectedPrice, expectedQty, tradingSessionID, exchTime, buyForeignValue, sellForeignValue, closePrice, refPrice, ceilingPrice, floorPrice = parseMddsStockInfo(subData)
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
	refPrice float64,
	ceilingPrice float64,
	floorPrice float64,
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
		} else if fieldNum == 9 && wireType == 1 {
			// Exchange reference price (tham chieu), thousands of VND. Captured live
			// 2026-12-02: ACB f9=19.8 with f10=21.15 / f11=18.45 (the +/-7% HOSE band).
			refPrice, i = readFloat64Field(data, i)
		} else if fieldNum == 10 && wireType == 1 {
			ceilingPrice, i = readFloat64Field(data, i)
		} else if fieldNum == 11 && wireType == 1 {
			floorPrice, i = readFloat64Field(data, i)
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
