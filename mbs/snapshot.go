package mbs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"time"

	"cw_board_iv_prod/domain"

	"github.com/shopspring/decimal"
)

// DefaultSnapshotURL is the public gRPC-web endpoint the S24 board itself calls. It
// answered without credentials when probed on 2026-12-03.
const DefaultSnapshotURL = "https://mkt-api-web.mbs.com.vn/mktservice.MarketDataService/GetStreamPriceInfoFull"

const (
	snapshotChunk    = 500      // symbols per request (all 482 warrants fit in one)
	snapshotMaxBytes = 32 << 20 // cap on a response body
)

// Fetcher returns the current snapshot of the given symbols.
type Fetcher interface {
	Fetch(ctx context.Context, symbols []string) ([]Snapshot, error)
}

// SnapshotClient fetches PriceInfoFull snapshots over HTTP.
type SnapshotClient struct {
	URL  string
	HTTP *http.Client
}

// NewSnapshotClient returns a client for url ("" selects DefaultSnapshotURL).
func NewSnapshotClient(url string) *SnapshotClient {
	if url == "" {
		url = DefaultSnapshotURL
	}
	return &SnapshotClient{URL: url, HTTP: &http.Client{Timeout: 20 * time.Second}}
}

// Fetch requests the symbols (in chunks) and returns every snapshot the broker sent.
// A symbol the broker does not know is simply absent from the result.
func (c *SnapshotClient) Fetch(ctx context.Context, symbols []string) ([]Snapshot, error) {
	var out []Snapshot
	for i := 0; i < len(symbols); i += snapshotChunk {
		end := i + snapshotChunk
		if end > len(symbols) {
			end = len(symbols)
		}
		got, err := c.fetchChunk(ctx, symbols[i:end])
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

func (c *SnapshotClient) fetchChunk(ctx context.Context, symbols []string) ([]Snapshot, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(snapshotRequest(symbols)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/grpc-web+proto")
	req.Header.Set("Accept", "application/grpc-web+proto")
	req.Header.Set("X-User-Agent", "grpc-web-javascript/0.1")
	req.Header.Set("Origin", "https://mkt-stream-web.mbs.com.vn")
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("snapshot request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("snapshot request: HTTP %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, snapshotMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("snapshot response: %w", err)
	}
	if len(body) > snapshotMaxBytes {
		return nil, fmt.Errorf("snapshot response larger than %d bytes", snapshotMaxBytes)
	}
	return ParseSnapshot(body)
}

// snapshotRequest builds the gRPC-web frame for {1: request id, 2: repeated symbol}.
func snapshotRequest(symbols []string) []byte {
	var id [6]byte
	_, _ = rand.Read(id[:])
	var msg []byte
	msg = appendString(msg, 1, "req-"+hex.EncodeToString(id[:]))
	for _, s := range symbols {
		msg = appendString(msg, 2, s)
	}
	frame := make([]byte, 5, 5+len(msg))
	binary.BigEndian.PutUint32(frame[1:], uint32(len(msg)))
	return append(frame, msg...)
}

func appendString(b []byte, field int, s string) []byte {
	b = binary.AppendUvarint(b, uint64(field<<3|2))
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// ---- mapping to domain.Quote -----------------------------------------------

func dec(v int64) decimal.Decimal {
	if v <= 0 {
		return decimal.Zero
	}
	return decimal.NewFromInt(v)
}

func points(l []Level) []domain.PricePoint {
	out := make([]domain.PricePoint, len(l))
	for i, x := range l {
		out[i] = domain.PricePoint{Price: decimal.NewFromInt(x.Price), Quantity: x.Qty}
	}
	return out
}

// bookQuote maps a stream book to a domain quote that replaces the whole book.
func bookQuote(b *Book, now time.Time) domain.Quote {
	ts := b.Time
	if ts.IsZero() {
		ts = now
	}
	q := domain.Quote{
		Symbol:     b.Symbol,
		Bids:       points(b.Bids),
		Asks:       points(b.Asks),
		Timestamp:  ts,
		Exchange:   Exchange,
		RawChannel: ChannelBook,
		HasDepth:   true,
		DepthAt:    ts,
	}
	setBest(&q)
	return q
}

// tradeQuote maps a stream trade to a domain quote.
func tradeQuote(t *Trade, now time.Time) domain.Quote {
	ts := t.Time
	if ts.IsZero() {
		ts = now
	}
	return domain.Quote{
		Symbol:     t.Symbol,
		LastPrice:  dec(t.Price),
		LastQty:    t.Qty,
		TotalVol:   t.TotalVol,
		TotalVal:   t.TotalVal,
		Timestamp:  ts,
		Exchange:   Exchange,
		RawChannel: ChannelTrade,
	}
}

func setBest(q *domain.Quote) {
	if len(q.Bids) > 0 {
		q.BestBid, q.BidQty = q.Bids[0].Price, q.Bids[0].Quantity
	}
	if len(q.Asks) > 0 {
		q.BestAsk, q.AskQty = q.Asks[0].Price, q.Asks[0].Quantity
	}
}

// snapshotQuote maps a snapshot to a domain quote. The session bounds are always
// included (the stream never carries them). The book and the last sale are included
// only when the caller says the stream has not already delivered something newer
// (withBook, withTrade). A last sale is also dropped when it was not today's: its
// price then merely echoes the reference.
func snapshotQuote(s Snapshot, now time.Time, withBook, withTrade bool) domain.Quote {
	q := domain.Quote{
		Symbol:     s.Symbol,
		Timestamp:  now,
		Exchange:   Exchange,
		RawChannel: ChannelSnapshot,
		RefPrice:   dec(s.Reference),
		Ceiling:    dec(s.Ceiling),
		Floor:      dec(s.Floor),
	}
	if withBook && s.HasBook {
		q.Bids, q.Asks = points(s.Bids), points(s.Asks)
		q.HasDepth, q.DepthAt = true, now
		setBest(&q)
	}
	if withTrade && s.TradedOn(now) && s.LastPrice > 0 {
		q.LastPrice, q.LastQty = dec(s.LastPrice), s.LastQty
		q.TotalVol, q.TotalVal = s.TotalVol, s.TotalVal
	}
	return q
}
