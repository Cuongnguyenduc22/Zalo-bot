package dnse

import (
	"encoding/binary"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cw_board_iv_prod/domain"

	"github.com/gorilla/websocket"
)

// --- Minimal MQTT 3.1.1 broker stub over WebSocket -------------------------
//
// CONNECT -> CONNACK, SUBSCRIBE -> SUBACK (one return code per filter, 0x80 for
// topics containing "REFUSE"), PINGREQ -> PINGRESP, and a publish helper. It
// records every subscribed topic per session so a test can assert what a
// reconnect re-subscribed.

type stubBroker struct {
	server *httptest.Server

	mu       sync.Mutex
	conns    []*websocket.Conn
	connects int
	reject   atomic.Bool // refuse new sessions (simulates an unreachable broker)
	subs     map[int][]string // session number (1-based) -> subscribed topics
}

func readPacket(buf []byte) (pktType byte, hdrLen, total int, ok bool) {
	if len(buf) < 2 {
		return 0, 0, 0, false
	}
	pktType = buf[0] >> 4
	remaining, multiplier, idx := 0, 1, 1
	for {
		if idx >= len(buf) || idx > 4 {
			return 0, 0, 0, false
		}
		b := buf[idx]
		remaining += int(b&0x7F) * multiplier
		idx++
		if b&0x80 == 0 {
			break
		}
		multiplier *= 128
	}
	total = idx + remaining
	if len(buf) < total {
		return 0, 0, 0, false
	}
	return pktType, idx, total, true
}

func newStubBroker(t *testing.T) *stubBroker {
	t.Helper()
	b := &stubBroker{subs: map[int][]string{}}
	up := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }, Subprotocols: []string{"mqtt"}}

	b.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.reject.Load() {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		b.mu.Lock()
		b.connects++
		session := b.connects
		b.conns = append(b.conns, conn)
		b.mu.Unlock()

		write := func(p []byte) error {
			b.mu.Lock()
			defer b.mu.Unlock()
			return conn.WriteMessage(websocket.BinaryMessage, p)
		}

		var buf []byte
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			buf = append(buf, data...)
			for {
				pktType, hdrLen, total, ok := readPacket(buf)
				if !ok {
					break
				}
				packet := buf[:total]
				buf = buf[total:]
				switch pktType {
				case 1: // CONNECT
					if write([]byte{0x20, 0x02, 0x00, 0x00}) != nil {
						return
					}
				case 8: // SUBSCRIBE: id(2) then repeated len(2) topic qos(1)
					id := packet[hdrLen : hdrLen+2]
					var codes []byte
					i := hdrLen + 2
					b.mu.Lock()
					for i+2 <= len(packet) {
						n := int(binary.BigEndian.Uint16(packet[i:]))
						topic := string(packet[i+2 : i+2+n])
						i += 2 + n + 1
						b.subs[session] = append(b.subs[session], topic)
						if strings.Contains(topic, "REFUSE") {
							codes = append(codes, 0x80)
						} else {
							codes = append(codes, 0x00)
						}
					}
					b.mu.Unlock()
					ack := append([]byte{0x90, byte(2 + len(codes)), id[0], id[1]}, codes...)
					if write(ack) != nil {
						return
					}
				case 12: // PINGREQ
					if write([]byte{0xD0, 0x00}) != nil {
						return
					}
				case 14: // DISCONNECT
					return
				}
			}
		}
	}))
	t.Cleanup(b.server.Close)
	return b
}

func (b *stubBroker) url() string { return "ws://" + strings.TrimPrefix(b.server.URL, "http://") }

func (b *stubBroker) connectCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.connects
}

func (b *stubBroker) subscribed(session int) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.subs[session]...)
}

// dropAll closes every open session, as a broker-side or network reset would.
func (b *stubBroker) dropAll() {
	b.mu.Lock()
	conns := b.conns
	b.conns = nil
	b.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
}

func (b *stubBroker) openSessions() int {
	// A closed websocket is only noticed on the next read/write; probe with a ping frame.
	b.mu.Lock()
	defer b.mu.Unlock()
	open := 0
	for _, c := range b.conns {
		if c.WriteControl(websocket.PingMessage, nil, time.Now().Add(time.Second)) == nil {
			open++
		}
	}
	return open
}

// publishAll sends one PUBLISH (QoS 0) to every open session.
func (b *stubBroker) publishAll(topic string, payload []byte, retained bool) {
	hdr := byte(0x30)
	if retained {
		hdr |= 0x01
	}
	body := append([]byte{byte(len(topic) >> 8), byte(len(topic))}, []byte(topic)...)
	body = append(body, payload...)
	pkt := append([]byte{hdr, byte(len(body))}, body...) // bodies in these tests are < 128 bytes
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, c := range b.conns {
		_ = c.WriteMessage(websocket.BinaryMessage, pkt)
	}
}

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, what)
}

func newTestClient(b *stubBroker, symbols ...string) *DNSEMddsStreamClient {
	c := NewDNSEMddsStreamClient(b.url())
	c.Symbols = symbols
	return c
}

// --- tests -----------------------------------------------------------------

func TestBuildTopicsPutsPrioritySymbolsFirst(t *testing.T) {
	c := NewDNSEMddsStreamClient("ws://unused")
	got := c.buildTopics([]string{"AAA", "BBB", "CCC", "DDD"}, []string{"CCC", "ZZZ", "BBB", "CCC"})
	want := []string{"CCC", "BBB", "AAA", "DDD"}
	var order []string
	for _, topic := range got {
		if strings.Contains(topic, "/stockinfo/") {
			order = append(order, topic[strings.LastIndex(topic, "/")+1:])
		}
	}
	if strings.Join(order, ",") != strings.Join(want, ",") {
		t.Fatalf("subscribe order = %v, want %v (priority first, unknown symbols ignored, no duplicates)", order, want)
	}
	if len(got) != 4*3 {
		t.Fatalf("expected stockinfo+topprice+tick for 4 symbols = 12 topics, got %d", len(got))
	}
}

func TestReconnectResubscribesEveryTopicAndReportsLifecycle(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "AAA", "BBB", "CCC")

	var connected, disconnected, subscribedOK atomic.Int32
	c.OnConnected = func(uint64) { connected.Add(1) }
	c.OnDisconnected = func(error) { disconnected.Add(1) }
	c.OnSubscribed = func(_ uint64, complete bool) {
		if complete {
			subscribedOK.Add(1)
		}
	}
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	waitFor(t, "first subscribe pass", 5*time.Second, func() bool { return subscribedOK.Load() == 1 })
	if !c.IsHealthy() || !c.SubscribedOK() || c.Epoch() != 1 {
		t.Fatalf("after first connect: healthy=%v subOK=%v epoch=%d", c.IsHealthy(), c.SubscribedOK(), c.Epoch())
	}
	if n := len(broker.subscribed(1)); n != 9 {
		t.Fatalf("first session subscribed %d topics, want 9", n)
	}

	broker.dropAll()
	waitFor(t, "connection-lost callback", 5*time.Second, func() bool { return disconnected.Load() == 1 })
	waitFor(t, "second subscribe pass", 20*time.Second, func() bool { return subscribedOK.Load() == 2 })

	if c.Epoch() != 2 || connected.Load() != 2 {
		t.Fatalf("epoch=%d connected callbacks=%d, want 2 and 2", c.Epoch(), connected.Load())
	}
	if n := len(broker.subscribed(2)); n != 9 {
		t.Fatalf("reconnect re-subscribed %d topics, want all 9 (clean session forgets subscriptions)", n)
	}
	if !c.IsHealthy() || !c.SubscribedOK() {
		t.Fatalf("after reconnect: healthy=%v subOK=%v", c.IsHealthy(), c.SubscribedOK())
	}
}

func TestRefusedTopicMakesSubscribeIncomplete(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "AAA", "REFUSE")

	got := make(chan bool, 1)
	c.OnSubscribed = func(_ uint64, complete bool) { got <- complete }
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)

	select {
	case complete := <-got:
		if complete {
			t.Fatal("a refused (0x80) topic must not be reported as a complete subscription")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no subscribe result")
	}
	if c.SubscribedOK() {
		t.Fatal("SubscribedOK must be false after a refusal")
	}
}

func TestConnectReplacesThePreviousClient(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "AAA")
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "first session", 5*time.Second, func() bool { return broker.connectCount() == 1 })

	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	waitFor(t, "second session", 5*time.Second, func() bool { return broker.connectCount() == 2 })
	waitFor(t, "old session closed, one left", 5*time.Second, func() bool { return broker.openSessions() == 1 })
}

func TestIsHealthyIsFalseWhileDisconnected(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "AAA")
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	waitFor(t, "healthy", 5*time.Second, c.IsHealthy)

	broker.reject.Store(true) // paho keeps retrying against an unreachable broker
	broker.dropAll()
	waitFor(t, "unhealthy once the socket is gone", 10*time.Second, func() bool { return !c.IsHealthy() })
}

func pbBytes(field int, b []byte) []byte {
	out := binary.AppendUvarint(nil, uint64(field<<3|2))
	out = binary.AppendUvarint(out, uint64(len(b)))
	return append(out, b...)
}

func pbFixed64(field int, f float64) []byte {
	out := binary.AppendUvarint(nil, uint64(field<<3|1))
	var raw [8]byte
	binary.LittleEndian.PutUint64(raw[:], math.Float64bits(f))
	return append(out, raw[:]...)
}

func TestRetainedFlagReachesTheQuote(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "AAA")
	quotes := make(chan domain.Quote, 4)
	c.OnQuote = func(_ string, q domain.Quote) { quotes <- q }
	subscribed := make(chan struct{}, 1)
	c.OnSubscribed = func(uint64, bool) { subscribed <- struct{}{} }
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	<-subscribed

	tick := pbBytes(4, []byte("AAA"))
	tick = append(tick, pbFixed64(5, 12.3)...)
	tick = append(tick, pbFixed64(6, 100)...)
	payload := pbBytes(45, tick)

	topic := "quotes/krx/mdds/tick/v1/roundlot/symbol/AAA"
	broker.publishAll(topic, payload, true)
	broker.publishAll(topic, payload, false)

	for _, wantRetained := range []bool{true, false} {
		select {
		case q := <-quotes:
			if q.Retained != wantRetained {
				t.Fatalf("Quote.Retained = %v, want %v", q.Retained, wantRetained)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no quote received")
		}
	}
	if c.LastMessageAt().IsZero() {
		t.Fatal("LastMessageAt must be set once a frame arrived")
	}
}

// stockInfoFrame builds a Wrapper field 41 frame carrying only the symbol and the
// session bounds, as DNSE republishes them each morning (no last trade).
func stockInfoFrame(symbol string, ref, ceil, floor float64) []byte {
	inner := pbBytes(4, []byte(symbol))
	inner = append(inner, pbFixed64(9, ref)...)
	inner = append(inner, pbFixed64(10, ceil)...)
	inner = append(inner, pbFixed64(11, floor)...)
	return pbBytes(41, inner)
}

func TestParseDNSEProtoReadsSessionBounds(t *testing.T) {
	// Values captured live on 2026-12-02: ACB ref 19.8, ceiling 21.15, floor 18.45.
	_, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, _, ref, ceil, floor := ParseDNSEProto(stockInfoFrame("ACB", 19.8, 21.15, 18.45))
	if ref != 19.8 || ceil != 21.15 || floor != 18.45 {
		t.Fatalf("ref/ceil/floor = %v/%v/%v, want 19.8/21.15/18.45", ref, ceil, floor)
	}
}

func TestSessionBoundsAreDeliveredAndScaledToVND(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "ACB", "CACB2615")
	quotes := make(chan domain.Quote, 8)
	c.OnQuote = func(_ string, q domain.Quote) { quotes <- q }
	subscribed := make(chan struct{}, 1)
	c.OnSubscribed = func(uint64, bool) { subscribed <- struct{}{} }
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	<-subscribed

	// Bounds-only frames: no last price and no quantity, so before this fix they were dropped.
	broker.publishAll("quotes/krx/mdds/stockinfo/v1/roundlot/symbol/ACB", stockInfoFrame("ACB", 19.8, 21.15, 18.45), false)
	// A warrant ceiling of 12.5 (12,500 VND) is above the 10 that domain.ScalePriceToVND
	// would treat as already being VND.
	broker.publishAll("quotes/krx/mdds/stockinfo/v1/roundlot/symbol/CACB2615", stockInfoFrame("CACB2615", 0.47, 12.5, 0.01), false)

	want := map[string][3]int64{"ACB": {19800, 21150, 18450}, "CACB2615": {470, 12500, 10}}
	for range want {
		select {
		case q := <-quotes:
			w, ok := want[q.Symbol]
			if !ok {
				t.Fatalf("unexpected symbol %q", q.Symbol)
			}
			got := [3]int64{q.RefPrice.IntPart(), q.Ceiling.IntPart(), q.Floor.IntPart()}
			if got != w || !q.LastPrice.IsZero() {
				t.Fatalf("%s: ref/ceiling/floor = %v (last %s), want %v with no last price", q.Symbol, got, q.LastPrice, w)
			}
			delete(want, q.Symbol)
		case <-time.After(5 * time.Second):
			t.Fatalf("bounds-only StockInfo frames were not delivered; still waiting for %v", want)
		}
	}
}

func TestWarrantPricesOfTenThousandVNDOrMoreAreScaled(t *testing.T) {
	broker := newStubBroker(t)
	c := newTestClient(broker, "CVIC2516")
	quotes := make(chan domain.Quote, 8)
	c.OnQuote = func(_ string, q domain.Quote) { quotes <- q }
	subscribed := make(chan struct{}, 1)
	c.OnSubscribed = func(uint64, bool) { subscribed <- struct{}{} }
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	<-subscribed

	next := func() domain.Quote {
		t.Helper()
		select {
		case q := <-quotes:
			return q
		case <-time.After(5 * time.Second):
			t.Fatal("no quote received")
			return domain.Quote{}
		}
	}
	level := func(price, qty float64) []byte { return append(pbFixed64(1, price), pbFixed64(2, qty)...) }

	// Book captured live on 2026-12-03: CVIC2516 bid 26.18 / ask 26.46, thousands of VND.
	book := pbBytes(4, []byte("CVIC2516"))
	book = append(book, pbBytes(6, level(26.18, 250))...)
	book = append(book, pbBytes(7, level(26.46, 80))...)
	broker.publishAll("quotes/krx/mdds/topprice/v1/roundlot/symbol/CVIC2516", pbBytes(46, book), false)
	q := next()
	if q.BestBid.IntPart() != 26180 || q.BestAsk.IntPart() != 26460 {
		t.Fatalf("book = %s / %s, want 26180 / 26460", q.BestBid, q.BestAsk)
	}

	tick := pbBytes(4, []byte("CVIC2516"))
	tick = append(tick, pbFixed64(5, 25.9)...)
	tick = append(tick, pbFixed64(6, 10)...)
	broker.publishAll("quotes/krx/mdds/tick/v1/roundlot/symbol/CVIC2516", pbBytes(45, tick), false)
	if q = next(); q.LastPrice.IntPart() != 25900 {
		t.Fatalf("last price = %s, want 25900", q.LastPrice)
	}

	// StockInfo expected (auction) price, field 21.
	info := append(pbBytes(4, []byte("CVIC2516")), pbFixed64(21, 28.24)...)
	broker.publishAll("quotes/krx/mdds/stockinfo/v1/roundlot/symbol/CVIC2516", pbBytes(41, info), false)
	if q = next(); q.ExpectedPrice.IntPart() != 28240 {
		t.Fatalf("expected price = %s, want 28240", q.ExpectedPrice)
	}
}
