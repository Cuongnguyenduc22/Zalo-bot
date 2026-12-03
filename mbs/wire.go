// Package mbs reads market data from the MBS S24 broker: an MQTT stream for live
// books and trades, plus an HTTP snapshot used to seed state after every connect.
//
// MBS prices are VND and quantities are shares, so unlike the DNSE feed nothing is
// scaled. See docs/mbs-migration-plan.md for the wire format and its provenance.
package mbs

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ict is the exchange time zone. A fixed zone avoids depending on the tz database,
// which a Windows machine may not have.
var ict = time.FixedZone("ICT", 7*3600)

// Level is one price level. Price is VND, Qty is shares.
type Level struct {
	Price int64
	Qty   int64
}

// Book is a full replacement of one symbol's book (StockQuoteTick).
type Book struct {
	Symbol string
	Time   time.Time
	// Bids and Asks are best first. A side with no real level is empty: that is a
	// valid state (a warrant whose market maker has pulled out), not a parse failure.
	Bids, Asks []Level
}

// Trade is one matched trade (LastTrade).
type Trade struct {
	Symbol   string
	Time     time.Time
	Price    int64
	Qty      int64
	TotalVol int64
	TotalVal int64
	Side     int64 // MBS side code; meaning not established, not used by alerts
}

// Message is one decoded item of a stream publish. Exactly one of Book and Trade
// is set.
type Message struct {
	Book  *Book
	Trade *Trade
}

const (
	typeQuoteTick = "mkt.StockQuoteTick"
	typeLastTrade = "mkt.LastTrade"
)

// maxLevels bounds a book side. HNX / UPCOM stocks carry 10; anything far beyond
// that is not a book.
const maxLevels = 32

// DecodeStream decodes the payload of one publish on mkt/quote/main/<S> or
// mkt/lasttrade/main/<S>: Wrappers{1: Any{1 type_url, 2 value}}.
//
// Types that are not a book or a trade (foreigner room, foreign net, ...) are
// skipped, and so is a StockQuoteTick that carries no level slot at all: ETFs send
// those as a heartbeat roughly every minute, and it says nothing about the book.
// A malformed payload returns an error and no messages.
func DecodeStream(payload []byte) ([]Message, error) {
	anys, err := splitAnys(payload)
	if err != nil {
		return nil, err
	}
	var out []Message
	for _, a := range anys {
		switch a.typ {
		case typeQuoteTick:
			b, hasSlots, err := decodeQuoteTick(a.value)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", typeQuoteTick, err)
			}
			if hasSlots {
				out = append(out, Message{Book: b})
			}
		case typeLastTrade:
			t, err := decodeLastTrade(a.value)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", typeLastTrade, err)
			}
			if t != nil {
				out = append(out, Message{Trade: t})
			}
		}
	}
	return out, nil
}

// ---- protobuf reading ------------------------------------------------------

var errMalformed = errors.New("malformed protobuf")

type pbField struct {
	num  int
	wire int
	v    uint64 // varint, fixed32 or fixed64 value
	data []byte // length-delimited payload
}

// nextField reads one field. It never reads past b and never panics.
func nextField(b []byte) (pbField, []byte, error) {
	tag, n := binary.Uvarint(b)
	if n <= 0 {
		return pbField{}, nil, errMalformed
	}
	b = b[n:]
	f := pbField{num: int(tag >> 3), wire: int(tag & 7)}
	if f.num <= 0 {
		return pbField{}, nil, errMalformed
	}
	switch f.wire {
	case 0:
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return pbField{}, nil, errMalformed
		}
		f.v = v
		b = b[n:]
	case 1:
		if len(b) < 8 {
			return pbField{}, nil, errMalformed
		}
		f.v = binary.LittleEndian.Uint64(b)
		b = b[8:]
	case 2:
		l, n := binary.Uvarint(b)
		if n <= 0 || l > uint64(len(b)-n) {
			return pbField{}, nil, errMalformed
		}
		f.data = b[n : n+int(l)]
		b = b[n+int(l):]
	case 5:
		if len(b) < 4 {
			return pbField{}, nil, errMalformed
		}
		f.v = uint64(binary.LittleEndian.Uint32(b))
		b = b[4:]
	default:
		return pbField{}, nil, errMalformed
	}
	return f, b, nil
}

// eachField calls fn for every field of b, stopping at the first error.
func eachField(b []byte, fn func(pbField) error) error {
	for len(b) > 0 {
		f, rest, err := nextField(b)
		if err != nil {
			return err
		}
		b = rest
		if err := fn(f); err != nil {
			return err
		}
	}
	return nil
}

type anyMsg struct {
	typ   string // type_url after the last '/'
	value []byte
}

func splitAnys(payload []byte) ([]anyMsg, error) {
	var out []anyMsg
	err := eachField(payload, func(f pbField) error {
		if f.num != 1 || f.wire != 2 {
			return nil
		}
		// A bare Any starts with the type URL as text; a Wrappers starts with an
		// embedded message. Text never parses as a field whose number is 1 with a
		// printable payload, so the printable check is enough to tell them apart.
		if isTypeURL(f.data) {
			a, err := parseAny(payload)
			if err != nil {
				return err
			}
			out = append(out, a)
			return errStop
		}
		a, err := parseAny(f.data)
		if err != nil {
			return err
		}
		out = append(out, a)
		return nil
	})
	if err != nil && err != errStop {
		return nil, err
	}
	return out, nil
}

var errStop = errors.New("stop")

func parseAny(b []byte) (anyMsg, error) {
	var a anyMsg
	err := eachField(b, func(f pbField) error {
		switch {
		case f.num == 1 && f.wire == 2:
			u := string(f.data)
			if i := strings.LastIndexByte(u, '/'); i >= 0 {
				u = u[i+1:]
			}
			a.typ = u
		case f.num == 2 && f.wire == 2:
			a.value = f.data
		}
		return nil
	})
	return a, err
}

func isTypeURL(b []byte) bool {
	if len(b) < 3 || len(b) > 256 {
		return false
	}
	dot := false
	for _, c := range b {
		if c < 32 || c >= 127 {
			return false
		}
		if c == '.' || c == '/' {
			dot = true
		}
	}
	return dot
}

// ---- stream messages -------------------------------------------------------

type header struct {
	symbol string
	t      time.Time
}

// decodeHeader reads {1 epoch ms, 2 date YYYYMMDD, 3 time HHMMSSmmm, 6 symbol}.
// The time is built from the date and time strings in ICT. Field 1 is seven hours
// behind true UTC, so it is only a fallback.
func decodeHeader(b []byte) (header, error) {
	var h header
	var epochMs int64
	var date, clock string
	err := eachField(b, func(f pbField) error {
		switch {
		case f.num == 1 && f.wire == 0:
			epochMs = int64(f.v)
		case f.num == 2 && f.wire == 2:
			date = string(f.data)
		case f.num == 3 && f.wire == 2:
			clock = string(f.data)
		case f.num == 6 && f.wire == 2:
			h.symbol = string(f.data)
		}
		return nil
	})
	if err != nil {
		return h, err
	}
	if t, ok := parseExchangeTime(date, clock); ok {
		h.t = t
	} else if epochMs > 0 {
		h.t = time.UnixMilli(epochMs + 7*3600*1000)
	}
	return h, nil
}

func parseExchangeTime(date, clock string) (time.Time, bool) {
	if len(date) != 8 || len(clock) == 0 || len(clock) > 9 {
		return time.Time{}, false
	}
	clock = strings.Repeat("0", 9-len(clock)) + clock
	n := func(s string) (int, bool) {
		v, err := strconv.Atoi(s)
		return v, err == nil && v >= 0
	}
	y, ok1 := n(date[0:4])
	mo, ok2 := n(date[4:6])
	d, ok3 := n(date[6:8])
	hh, ok4 := n(clock[0:2])
	mm, ok5 := n(clock[2:4])
	ss, ok6 := n(clock[4:6])
	ms, ok7 := n(clock[6:9])
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6 && ok7) ||
		mo < 1 || mo > 12 || d < 1 || d > 31 || hh > 23 || mm > 59 || ss > 59 {
		return time.Time{}, false
	}
	return time.Date(y, time.Month(mo), d, hh, mm, ss, ms*int(time.Millisecond), ict), true
}

type slot struct {
	idx   int64
	level Level
}

// decodeSlot reads {1 price, 2 qty, 3 index, 4 colour}. A slot that holds only its
// index is an empty level and reports ok=false.
func decodeSlot(b []byte) (slot, bool, error) {
	var s slot
	err := eachField(b, func(f pbField) error {
		if f.wire != 0 {
			return nil
		}
		switch f.num {
		case 1:
			s.level.Price = int64(f.v)
		case 2:
			s.level.Qty = int64(f.v)
		case 3:
			s.idx = int64(f.v)
		}
		return nil
	})
	// A level needs both a price and a quantity. A quantity without a price would
	// be an ATO / ATC order; its encoding has not been captured yet, and it is not a
	// quotable level, so it is dropped here (see "Not yet verified" in the plan).
	return s, err == nil && s.level.Price > 0 && s.level.Qty > 0, err
}

// decodeQuoteTick returns the book and whether the message carried any level slot.
func decodeQuoteTick(b []byte) (*Book, bool, error) {
	book := &Book{}
	var bids, asks []slot
	hasSlots := false
	err := eachField(b, func(f pbField) error {
		if f.wire != 2 {
			return nil
		}
		switch f.num {
		case 1:
			h, err := decodeHeader(f.data)
			if err != nil {
				return err
			}
			book.Symbol, book.Time = h.symbol, h.t
		case 3, 4:
			hasSlots = true
			s, ok, err := decodeSlot(f.data)
			if err != nil {
				return err
			}
			if !ok {
				return nil
			}
			if f.num == 3 {
				bids = append(bids, s)
			} else {
				asks = append(asks, s)
			}
			if len(bids) > maxLevels || len(asks) > maxLevels {
				return errMalformed
			}
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	if book.Symbol == "" {
		return nil, false, errors.New("no symbol in header")
	}
	book.Bids, book.Asks = levels(bids), levels(asks)
	return book, hasSlots, nil
}

func levels(s []slot) []Level {
	if len(s) == 0 {
		return nil
	}
	sort.SliceStable(s, func(i, j int) bool { return s[i].idx < s[j].idx })
	out := make([]Level, len(s))
	for i, x := range s {
		out[i] = x.level
	}
	return out
}

// decodeLastTrade returns nil, nil for a LastTrade without a price or quantity.
func decodeLastTrade(b []byte) (*Trade, error) {
	t := &Trade{}
	err := eachField(b, func(f pbField) error {
		switch {
		case f.num == 1 && f.wire == 2:
			h, err := decodeHeader(f.data)
			if err != nil {
				return err
			}
			t.Symbol, t.Time = h.symbol, h.t
		case f.wire == 0:
			switch f.num {
			case 2:
				t.Price = int64(f.v)
			case 3:
				t.Qty = int64(f.v)
			case 4:
				t.TotalVol = int64(f.v)
			case 8:
				t.TotalVal = int64(f.v)
			case 9:
				t.Side = int64(f.v)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if t.Symbol == "" {
		return nil, errors.New("no symbol in header")
	}
	if t.Price <= 0 || t.Qty <= 0 {
		return nil, nil
	}
	return t, nil
}

// ---- snapshot --------------------------------------------------------------

// Snapshot is one symbol of a GetStreamPriceInfoFull response.
type Snapshot struct {
	Symbol string

	// Session bounds. Zero when the broker did not send them.
	Floor, Ceiling, Reference int64

	// HasBook is true when the response carried a quotes section. Bids and Asks are
	// then the book (possibly empty on one or both sides).
	HasBook    bool
	Bids, Asks []Level

	// Last sale. LastTime is zero when there was no trade: the price then merely
	// echoes the reference, so callers must ignore LastPrice unless LastTime is set.
	LastPrice, LastQty int64
	LastTime           time.Time
	TotalVol, TotalVal int64
}

// TradedOn reports whether the last sale happened on the same ICT calendar day as now.
func (s Snapshot) TradedOn(now time.Time) bool {
	if s.LastTime.IsZero() {
		return false
	}
	ly, lm, ld := s.LastTime.In(ict).Date()
	ny, nm, nd := now.In(ict).Date()
	return ly == ny && lm == nm && ld == nd
}

// ParseSnapshot decodes a gRPC-web response body: length-prefixed frames, one
// PriceInfoFull per symbol, then a trailer frame (flag 0x80) holding grpc-status.
func ParseSnapshot(body []byte) ([]Snapshot, error) {
	var out []Snapshot
	sawTrailer := false
	for len(body) > 0 {
		if len(body) < 5 {
			return nil, errors.New("snapshot: truncated frame header")
		}
		flag := body[0]
		n := binary.BigEndian.Uint32(body[1:5])
		if uint64(n) > uint64(len(body)-5) {
			return nil, errors.New("snapshot: truncated frame")
		}
		frame := body[5 : 5+int(n)]
		body = body[5+int(n):]
		if flag&0x80 != 0 {
			sawTrailer = true
			if err := checkTrailer(frame); err != nil {
				return nil, err
			}
			continue
		}
		s, err := decodePriceInfoFull(frame)
		if err != nil {
			return nil, fmt.Errorf("snapshot: %w", err)
		}
		if s.Symbol != "" {
			out = append(out, s)
		}
	}
	if !sawTrailer {
		return nil, errors.New("snapshot: response ended without a status trailer")
	}
	return out, nil
}

func checkTrailer(b []byte) error {
	status, msg := "", ""
	for _, line := range strings.Split(string(b), "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "grpc-status:"):
			status = strings.TrimSpace(strings.TrimPrefix(line, "grpc-status:"))
		case strings.HasPrefix(line, "grpc-message:"):
			msg = strings.TrimSpace(strings.TrimPrefix(line, "grpc-message:"))
		}
	}
	if status != "" && status != "0" {
		return fmt.Errorf("snapshot: grpc-status %s %s", status, msg)
	}
	return nil
}

func decodePriceInfoFull(b []byte) (Snapshot, error) {
	var s Snapshot
	err := eachField(b, func(f pbField) error {
		if f.wire != 2 {
			return nil
		}
		switch f.num {
		case 1:
			s.Symbol = string(f.data)
		case 2:
			return decodeBasic(f.data, &s)
		case 3:
			return decodeQuotes(f.data, &s)
		case 4:
			return decodeLastSale(f.data, &s)
		case 5:
			return decodeSummary(f.data, &s)
		}
		return nil
	})
	return s, err
}

// wrapDouble reads a DoubleValue; an empty wrapper is zero. Prices are whole VND.
func wrapDouble(b []byte) (int64, error) {
	var v float64
	err := eachField(b, func(f pbField) error {
		if f.num == 1 && f.wire == 1 {
			v = math.Float64frombits(f.v)
		}
		return nil
	})
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 1e12 {
		return 0, err
	}
	return int64(math.Round(v)), nil
}

// wrapInt reads an Int64Value; an empty wrapper is zero.
func wrapInt(b []byte) (int64, error) {
	var v int64
	err := eachField(b, func(f pbField) error {
		if f.num == 1 && f.wire == 0 {
			v = int64(f.v)
		}
		return nil
	})
	if v < 0 {
		v = 0
	}
	return v, err
}

func decodeBasic(b []byte, s *Snapshot) error {
	return eachField(b, func(f pbField) error {
		if f.wire != 2 {
			return nil
		}
		var dst *int64
		switch f.num {
		case 8:
			dst = &s.Floor
		case 9:
			dst = &s.Ceiling
		case 10:
			dst = &s.Reference
		default:
			return nil
		}
		v, err := wrapDouble(f.data)
		*dst = v
		return err
	})
}

func decodeQuotes(b []byte, s *Snapshot) error {
	s.HasBook = true
	return eachField(b, func(f pbField) error {
		if f.wire != 2 {
			return nil
		}
		switch f.num {
		case 2:
			l, err := decodeSide(f.data)
			s.Bids = l
			return err
		case 3:
			l, err := decodeSide(f.data)
			s.Asks = l
			return err
		}
		return nil
	})
}

// decodeSide reads one side: repeated field 5 of {1 index, 2 price, 3 qty}.
func decodeSide(b []byte) ([]Level, error) {
	var sl []slot
	err := eachField(b, func(f pbField) error {
		if f.num != 5 || f.wire != 2 {
			return nil
		}
		var x slot
		err := eachField(f.data, func(g pbField) error {
			switch {
			case g.num == 1 && g.wire == 0:
				x.idx = int64(g.v)
			case g.num == 2 && g.wire == 2:
				v, err := wrapDouble(g.data)
				x.level.Price = v
				return err
			case g.num == 3 && g.wire == 2:
				v, err := wrapInt(g.data)
				x.level.Qty = v
				return err
			}
			return nil
		})
		if err != nil {
			return err
		}
		if x.level.Price > 0 && x.level.Qty > 0 {
			sl = append(sl, x)
		}
		if len(sl) > maxLevels {
			return errMalformed
		}
		return nil
	})
	return levels(sl), err
}

func decodeLastSale(b []byte, s *Snapshot) error {
	return eachField(b, func(f pbField) error {
		if f.wire != 2 {
			return nil
		}
		var err error
		switch f.num {
		case 4:
			s.LastPrice, err = wrapDouble(f.data)
		case 5:
			s.LastQty, err = wrapInt(f.data)
		case 6:
			// google.protobuf.Timestamp in true Unix time (not the shifted header epoch).
			var sec, nanos int64
			err = eachField(f.data, func(g pbField) error {
				if g.wire == 0 && g.num == 1 {
					sec = int64(g.v)
				} else if g.wire == 0 && g.num == 2 {
					nanos = int64(g.v)
				}
				return nil
			})
			if err == nil && sec > 0 && nanos >= 0 && nanos < 1e9 {
				s.LastTime = time.Unix(sec, nanos).In(ict)
			}
		case 22:
			s.TotalVol, err = wrapInt(f.data)
		case 23:
			s.TotalVal, err = wrapInt(f.data)
		}
		return err
	})
}

func decodeSummary(b []byte, s *Snapshot) error {
	return eachField(b, func(f pbField) error {
		if f.wire != 2 {
			return nil
		}
		switch f.num {
		case 3:
			// The summary's reference is the same figure as basic field 10; use it only
			// when the basic section did not supply one.
			v, err := wrapDouble(f.data)
			if s.Reference == 0 {
				s.Reference = v
			}
			return err
		case 20:
			v, err := wrapInt(f.data)
			if s.TotalVol == 0 {
				s.TotalVol = v
			}
			return err
		case 21:
			v, err := wrapInt(f.data)
			if s.TotalVal == 0 {
				s.TotalVal = v
			}
			return err
		}
		return nil
	})
}
