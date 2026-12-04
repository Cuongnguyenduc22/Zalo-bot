// Command analyze summarises a capture written by mbscapture.
//
//	go run ./tools/mbscapture/analyze -in capture.tsv [-from 08:55 -to 09:20] [-symbol CACB2604]
//
// It decodes every frame with the production decoder (mbs.DecodeStream) and reports:
//   - frames the decoder rejected or that produced nothing,
//   - trade-stream volume gaps (total volume jumping by more than the trade size),
//   - per minute: trades, trades whose total volume did not grow (auction indicative),
//     books, and books whose best bid >= best ask (crossed, typical of auctions),
//   - with -symbol: every decoded frame for that symbol in the range.
package main

import (
	"bufio"
	"encoding/hex"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"cw_board_iv_prod/mbs"
)

func main() {
	in := flag.String("in", "", "capture file")
	from := flag.String("from", "00:00", "start (local HH:MM)")
	to := flag.String("to", "23:59", "end (local HH:MM, exclusive)")
	symbol := flag.String("symbol", "", "print every frame of this symbol")
	flag.Parse()

	f, err := os.Open(*in)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer f.Close()

	type minute struct{ trades, indicative, books, crossed, emptyBooks int }
	perMin := map[string]*minute{}
	get := func(k string) *minute {
		if perMin[k] == nil {
			perMin[k] = &minute{}
		}
		return perMin[k]
	}
	lastVol := map[string]int64{}
	var gaps []string
	var gapShares int64
	frames, rejected, nothing, events := 0, 0, 0, 0

	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") {
			events++
			fmt.Println(line)
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 4 {
			continue
		}
		t, err := time.Parse(time.RFC3339Nano, parts[0])
		if err != nil {
			continue
		}
		hm := t.Format("15:04")
		if hm < *from || hm >= *to {
			continue
		}
		payload, err := hex.DecodeString(parts[3])
		if err != nil {
			continue
		}
		frames++
		msgs, err := mbs.DecodeStream(payload)
		if err != nil {
			rejected++
			fmt.Printf("REJECTED %s %s: %v\n", parts[0], parts[1], err)
			continue
		}
		if len(msgs) == 0 {
			nothing++
			if strings.HasPrefix(parts[1], "mkt/lasttrade/") {
				fmt.Printf("NO TRADE %s %s %s\n", parts[0], parts[1], parts[3])
			}
		}
		m := get(hm)
		for _, msg := range msgs {
			switch {
			case msg.Trade != nil:
				tr := msg.Trade
				m.trades++
				prev, seen := lastVol[tr.Symbol]
				if tr.TotalVol <= prev {
					m.indicative++
				} else {
					if seen && tr.TotalVol > prev+tr.Qty {
						gaps = append(gaps, fmt.Sprintf("%s %s %d -> %d qty %d (missing %d)", t.Format("15:04:05.000"), tr.Symbol, prev, tr.TotalVol, tr.Qty, tr.TotalVol-prev-tr.Qty))
						gapShares += tr.TotalVol - prev - tr.Qty
					}
					lastVol[tr.Symbol] = tr.TotalVol
				}
				if *symbol == tr.Symbol {
					fmt.Printf("TRADE %s exch=%s price=%d qty=%d total=%d side=%d\n", t.Format("15:04:05.000"), tr.Time.Format("15:04:05.000"), tr.Price, tr.Qty, tr.TotalVol, tr.Side)
				}
			case msg.Book != nil:
				b := msg.Book
				m.books++
				if len(b.Bids) == 0 && len(b.Asks) == 0 {
					m.emptyBooks++
				}
				if len(b.Bids) > 0 && len(b.Asks) > 0 && b.Bids[0].Price >= b.Asks[0].Price {
					m.crossed++
				}
				if *symbol == b.Symbol {
					fmt.Printf("BOOK  %s exch=%s bids=%v asks=%v\n", t.Format("15:04:05.000"), b.Time.Format("15:04:05.000"), b.Bids, b.Asks)
				}
			}
		}
	}

	fmt.Printf("\nframes %d, rejected %d, decoded to nothing %d, connection events %d\n", frames, rejected, nothing, events)
	fmt.Printf("trade-stream gaps: %d (%d shares)\n", len(gaps), gapShares)
	for _, g := range gaps {
		fmt.Println("  gap", g)
	}
	keys := make([]string, 0, len(perMin))
	for k := range perMin {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Println("\nminute  trades  no-vol-growth  books  crossed  empty")
	for _, k := range keys {
		m := perMin[k]
		fmt.Printf("%s  %6d  %13d  %5d  %7d  %5d\n", k, m.trades, m.indicative, m.books, m.crossed, m.emptyBooks)
	}
}
