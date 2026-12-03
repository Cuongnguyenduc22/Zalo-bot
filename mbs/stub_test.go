package mbs

import (
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Minimal MQTT 3.1.1 broker over WebSocket: CONNECT -> CONNACK, SUBSCRIBE -> SUBACK
// (0x80 for a topic containing "REFUSE"), PINGREQ -> PINGRESP, a publish helper, and a
// record of every topic each session subscribed. Like the real MBS broker it keeps no
// state between sessions and replays nothing.

type stubBroker struct {
	server *httptest.Server

	mu       sync.Mutex
	conns    []*websocket.Conn
	connects int
	reject   atomic.Bool
	subs     map[int][]string // session number (1-based) -> subscribed topics
	user     string
	pass     string
	origin   string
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
		b.origin = r.Header.Get("Origin")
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
				case 1: // CONNECT: record the login
					b.recordLogin(packet[hdrLen:])
					if write([]byte{0x20, 0x02, 0x00, 0x00}) != nil {
						return
					}
				case 8: // SUBSCRIBE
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

// recordLogin pulls the user name and password out of a CONNECT body.
func (b *stubBroker) recordLogin(body []byte) {
	i := 0
	str := func() string {
		if i+2 > len(body) {
			return ""
		}
		n := int(binary.BigEndian.Uint16(body[i:]))
		i += 2
		if i+n > len(body) {
			return ""
		}
		s := string(body[i : i+n])
		i += n
		return s
	}
	_ = str() // protocol name
	i += 4    // level, flags, keep-alive
	_ = str() // client id
	user, pass := str(), str()
	b.mu.Lock()
	b.user, b.pass = user, pass
	b.mu.Unlock()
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

// publishAll sends one PUBLISH (QoS 0, never retained) to every open session.
func (b *stubBroker) publishAll(topic string, payload []byte) {
	body := append([]byte{byte(len(topic) >> 8), byte(len(topic))}, []byte(topic)...)
	body = append(body, payload...)
	pkt := []byte{0x30}
	for n := len(body); ; {
		d := byte(n % 128)
		n /= 128
		if n > 0 {
			d |= 0x80
		}
		pkt = append(pkt, d)
		if n == 0 {
			break
		}
	}
	pkt = append(pkt, body...)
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
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, what)
}

// ---- protobuf builders for stream payloads ----------------------------------

func pbVarint(field int, v uint64) []byte {
	return append(binary.AppendUvarint(nil, uint64(field<<3)), binary.AppendUvarint(nil, v)...)
}

func pbBytes(field int, b []byte) []byte {
	out := binary.AppendUvarint(nil, uint64(field<<3|2))
	out = binary.AppendUvarint(out, uint64(len(b)))
	return append(out, b...)
}

func pbCat(parts ...[]byte) []byte {
	var out []byte
	for _, p := range parts {
		out = append(out, p...)
	}
	return out
}

func wrapAny(typ string, value []byte) []byte {
	a := pbCat(pbBytes(1, []byte("type.googleapis.com/"+typ)), pbBytes(2, value))
	return pbBytes(1, a)
}

func testHeader(symbol, clock string) []byte {
	return pbCat(pbVarint(1, 1796244074047), pbBytes(2, []byte("20261203")), pbBytes(3, []byte(clock)), pbVarint(4, 1), pbVarint(5, 1), pbBytes(6, []byte(symbol)))
}

// quoteTickPayload builds a StockQuoteTick. A level with price 0 is an index-only slot.
func quoteTickPayload(symbol, clock string, bids, asks [][2]uint64) []byte {
	slots := func(field int, l [][2]uint64) []byte {
		var out []byte
		for i, x := range l {
			var s []byte
			if x[0] > 0 {
				s = pbCat(pbVarint(1, x[0]), pbVarint(2, x[1]))
			}
			s = pbCat(s, pbVarint(3, uint64(i+1)))
			out = append(out, pbBytes(field, s)...)
		}
		return out
	}
	return wrapAny(typeQuoteTick, pbCat(pbBytes(1, testHeader(symbol, clock)), slots(3, bids), slots(4, asks)))
}

func lastTradePayload(symbol, clock string, price, qty, totalVol uint64) []byte {
	return wrapAny(typeLastTrade, pbCat(pbBytes(1, testHeader(symbol, clock)), pbVarint(2, price), pbVarint(3, qty), pbVarint(4, totalVol)))
}
