package mbs

import (
	"bufio"
	"encoding/base64"
	"os"
	"strings"
	"testing"
	"time"
)

type capture struct {
	topic   string
	payload []byte
}

// loadCapture reads a fixture of `ms|PUB|retain|qos|topic|base64` lines.
func loadCapture(t *testing.T, name string) []capture {
	t.Helper()
	f, err := os.Open("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []capture
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		parts := strings.Split(strings.TrimSpace(sc.Text()), "|")
		if len(parts) != 6 {
			continue
		}
		p, err := base64.StdEncoding.DecodeString(parts[5])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		out = append(out, capture{topic: parts[4], payload: p})
	}
	if len(out) == 0 {
		t.Fatalf("%s: no lines", name)
	}
	return out
}

func decodeOne(t *testing.T, c capture) []Message {
	t.Helper()
	msgs, err := DecodeStream(c.payload)
	if err != nil {
		t.Fatalf("%s: %v", c.topic, err)
	}
	return msgs
}

func TestTenLevelStockBook(t *testing.T) {
	c := loadCapture(t, "edge_cases.txt")[0] // LAS, HNX-style 10 slots
	msgs := decodeOne(t, c)
	if len(msgs) != 1 || msgs[0].Book == nil {
		t.Fatalf("want one book, got %+v", msgs)
	}
	b := msgs[0].Book
	if b.Symbol != "LAS" {
		t.Fatalf("symbol %q", b.Symbol)
	}
	// Ten ask slots, nine real bid slots: the tenth bid holds only its index.
	if len(b.Bids) != 9 || len(b.Asks) != 10 {
		t.Fatalf("levels bids=%d asks=%d", len(b.Bids), len(b.Asks))
	}
	if b.Bids[0] != (Level{10300, 1900}) || b.Asks[0] != (Level{10400, 1100}) {
		t.Fatalf("best bid/ask %+v %+v", b.Bids[0], b.Asks[0])
	}
	if b.Bids[8].Price != 9500 || b.Asks[9].Price != 11300 {
		t.Fatalf("deep levels %+v %+v", b.Bids[8], b.Asks[9])
	}
	// Header date 20261203, time 104859043, read as ICT.
	want := time.Date(2026, 12, 3, 10, 48, 59, 43*int(time.Millisecond), ict)
	if !b.Time.Equal(want) {
		t.Fatalf("time %v want %v", b.Time, want)
	}
}

func TestHeaderOnlyETFTickIsNotABook(t *testing.T) {
	c := loadCapture(t, "edge_cases.txt")[1] // E1VFVN30: header, no slots, no date
	if msgs := decodeOne(t, c); len(msgs) != 0 {
		t.Fatalf("a heartbeat must produce nothing, got %+v", msgs)
	}
}

func TestEmptyWarrantBookIsDeliveredAsEmptyBook(t *testing.T) {
	c := loadCapture(t, "edge_cases.txt")[2] // CSTB2537: six slots, each only an index
	msgs := decodeOne(t, c)
	if len(msgs) != 1 || msgs[0].Book == nil {
		t.Fatalf("an empty book must still be delivered, got %+v", msgs)
	}
	b := msgs[0].Book
	if b.Symbol != "CSTB2537" || len(b.Bids) != 0 || len(b.Asks) != 0 {
		t.Fatalf("want empty book for CSTB2537, got %+v", b)
	}
}

func TestWatchlistBooksAndTrades(t *testing.T) {
	books, trades := 0, 0
	for _, c := range loadCapture(t, "watchlist_head.txt") {
		for _, m := range decodeOne(t, c) {
			switch {
			case m.Book != nil:
				books++
				b := m.Book
				if b.Time.IsZero() || len(b.Bids) == 0 || len(b.Asks) == 0 {
					t.Fatalf("incomplete book %+v", b)
				}
				for i := 1; i < len(b.Bids); i++ {
					if b.Bids[i].Price >= b.Bids[i-1].Price {
						t.Fatalf("bids not best-first: %+v", b.Bids)
					}
				}
				for i := 1; i < len(b.Asks); i++ {
					if b.Asks[i].Price <= b.Asks[i-1].Price {
						t.Fatalf("asks not best-first: %+v", b.Asks)
					}
				}
				if b.Bids[0].Price >= b.Asks[0].Price {
					t.Fatalf("crossed book %+v", b)
				}
			case m.Trade != nil:
				trades++
				tr := m.Trade
				if tr.Price <= 0 || tr.Qty <= 0 || tr.TotalVol < tr.Qty || tr.Time.IsZero() {
					t.Fatalf("bad trade %+v", tr)
				}
			}
		}
	}
	if books == 0 || trades == 0 {
		t.Fatalf("books=%d trades=%d", books, trades)
	}
}

// First TCB LastTrade of the watch list capture, checked field by field against
// the protobuf dump: price 20850 VND, 200 shares, 6,240,100 shares so far.
func TestLastTradeValues(t *testing.T) {
	for _, c := range loadCapture(t, "watchlist_head.txt") {
		if !strings.HasPrefix(c.topic, "mkt/lasttrade/main/TCB") {
			continue
		}
		tr := decodeOne(t, c)[0].Trade
		if tr.Symbol != "TCB" || tr.Price != 20850 || tr.Qty != 200 || tr.TotalVol != 6240100 || tr.TotalVal != 130629380000 {
			t.Fatalf("got %+v", tr)
		}
		if tr.Time.In(ict).Format("2006-01-02 15:04:05") != "2026-12-03 10:41:14" {
			t.Fatalf("time %v", tr.Time)
		}
		return
	}
	t.Fatal("no TCB trade in fixture")
}

func TestMalformedPayloadsNeverPanic(t *testing.T) {
	good := loadCapture(t, "edge_cases.txt")[0].payload
	// Every truncation and every single-byte corruption must return, not panic.
	for i := 0; i < len(good); i++ {
		_, _ = DecodeStream(good[:i])
		bad := append([]byte(nil), good...)
		bad[i] ^= 0xFF
		_, _ = DecodeStream(bad)
	}
	for _, p := range [][]byte{nil, {}, {0x0a}, {0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f}, {0xff}, {0x08}} {
		_, _ = DecodeStream(p)
	}
}

func TestUnknownTypesAreSkipped(t *testing.T) {
	typ := []byte("type.googleapis.com/mkt.ForeignerRoom")
	anyMsg := append([]byte{0x0a, byte(len(typ))}, typ...)
	anyMsg = append(anyMsg, 0x12, 0x00)
	payload := append([]byte{0x0a, byte(len(anyMsg))}, anyMsg...)
	msgs, err := DecodeStream(payload)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("msgs=%v err=%v", msgs, err)
	}
}

func loadSnapshot(t *testing.T) map[string]Snapshot {
	t.Helper()
	body, err := os.ReadFile("testdata/snapshot_sample.grpcweb.bin")
	if err != nil {
		t.Fatal(err)
	}
	snaps, err := ParseSnapshot(body)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]Snapshot{}
	for _, s := range snaps {
		m[s.Symbol] = s
	}
	return m
}

func TestSnapshotBoundsAndBooks(t *testing.T) {
	m := loadSnapshot(t)
	if len(m) != 4 {
		t.Fatalf("want 4 symbols, got %d", len(m))
	}

	// CVIC2516: floor/ceiling/reference are basic fields 8/9/10, in VND.
	v := m["CVIC2516"]
	if v.Floor != 24090 || v.Ceiling != 32390 || v.Reference != 28240 {
		t.Fatalf("bounds %d/%d/%d", v.Floor, v.Ceiling, v.Reference)
	}
	if !v.HasBook || len(v.Bids) != 3 || len(v.Asks) != 3 {
		t.Fatalf("book %+v", v)
	}
	if v.Bids[0] != (Level{26210, 2500}) || v.Asks[0] != (Level{26490, 800}) {
		t.Fatalf("best %+v %+v", v.Bids[0], v.Asks[0])
	}
	if v.LastPrice != 25900 || v.LastQty != 100 {
		t.Fatalf("last %d x %d", v.LastPrice, v.LastQty)
	}
	if v.TotalVol != 200 || v.TotalVal != 5190000 {
		t.Fatalf("totals %d %d", v.TotalVol, v.TotalVal)
	}
	// 1796266998 s is 10:03:18 ICT on 2026-12-03.
	if got := v.LastTime.Format("2006-01-02 15:04:05"); got != "2026-12-03 10:03:18" {
		t.Fatalf("last time %s", got)
	}
	if !v.TradedOn(time.Date(2026, 12, 3, 14, 0, 0, 0, ict)) || v.TradedOn(time.Date(2026, 12, 4, 9, 0, 0, 0, ict)) {
		t.Fatal("TradedOn must compare the ICT calendar day")
	}

	// CACB2616: one level per side, no trade today.
	a := m["CACB2616"]
	if a.Floor != 10 || a.Ceiling != 540 || a.Reference != 80 {
		t.Fatalf("CACB2616 bounds %d/%d/%d", a.Floor, a.Ceiling, a.Reference)
	}
	if len(a.Bids) != 2 || len(a.Asks) != 1 || a.Bids[0] != (Level{50, 200000}) || a.Asks[0] != (Level{60, 5000}) {
		t.Fatalf("CACB2616 book %+v / %+v", a.Bids, a.Asks)
	}
	// The price echoes the reference, but there is no last-sale time: no trade today.
	if a.LastPrice != 80 || !a.LastTime.IsZero() || a.TradedOn(time.Date(2026, 12, 3, 11, 0, 0, 0, ict)) {
		t.Fatalf("CACB2616 must report no trade today: %+v", a)
	}

	// CVPB2619: bid side holds a single level; ask side too.
	p := m["CVPB2619"]
	if len(p.Bids) != 1 || p.Bids[0] != (Level{110, 160000}) || len(p.Asks) != 1 {
		t.Fatalf("CVPB2619 book %+v / %+v", p.Bids, p.Asks)
	}

	// ACB, a stock: ceiling and floor are VND, not thousands.
	s := m["ACB"]
	if s.Floor != 18950 || s.Ceiling != 21750 || s.Reference != 20350 || len(s.Bids) != 3 || len(s.Asks) != 3 {
		t.Fatalf("ACB %+v", s)
	}
}

func TestSnapshotRejectsBadResponses(t *testing.T) {
	good, err := os.ReadFile("testdata/snapshot_sample.grpcweb.bin")
	if err != nil {
		t.Fatal(err)
	}
	// No trailer: the response was cut off.
	if _, err := ParseSnapshot(good[:len(good)-35]); err == nil {
		t.Fatal("a response without its status trailer must be an error")
	}
	// A failing status.
	trailer := []byte("grpc-status:14\r\ngrpc-message:unavailable\r\n")
	frame := append([]byte{0x80, 0, 0, 0, byte(len(trailer))}, trailer...)
	if _, err := ParseSnapshot(frame); err == nil || !strings.Contains(err.Error(), "14") {
		t.Fatalf("grpc failure must surface: %v", err)
	}
	// Truncation anywhere and corruption anywhere must not panic.
	for i := 0; i < len(good); i += 7 {
		_, _ = ParseSnapshot(good[:i])
		bad := append([]byte(nil), good...)
		bad[i] ^= 0xFF
		_, _ = ParseSnapshot(bad)
	}
}
