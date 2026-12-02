// iv_ban_daily.go
//
// MUC DICH:
//
//	Tinh IV BAN trung binh (WeightedSellIV%) cap nhat theo TUNG NGAY, dua tren
//	dung logic da kiem chung trong file MM_Detector.xlsx:
//
//	1) Xac nhan KHOP LENH THAT trong board_iv_ticks.csv: gom nhom theo
//	   (Symbol, Timestamp, Price), sap Qty tang dan trong nhom -> dong CUOI
//	   cua nhom (Qty lon nhat, nhom co >=2 dong) chinh la khoi luong duoc
//	   MM bom lai = khoi luong da khop that.
//
//	2) Suy luan CHIEU (Mua/Ban) cho tung muc gia bang mm_patterns_board.csv:
//	   voi moi cap (Symbol, Price), dem so lan BID_REFILL vs ASK_REFILL,
//	   ben nao nhieu hon la chieu chiem uu the (dominant side).
//
//	3) Voi cac dong khop duoc suy luan la "Ban" (dominant = ASK_REFILL),
//	   tinh IV% BINH QUAN GIA QUYEN THEO KHOI LUONG (IV% * Qty / tong Qty),
//	   gom theo TUNG NGAY (dua tren Timestamp).
//
//	4) Xuat ra:
//	     - iv_ban_daily.csv   : bang so lieu IV ban trung binh theo ngay
//	     - iv_ban_daily.svg   : bieu do duong (line chart) ve bang tay, khong
//	                             can thu vien ngoai (Go module proxy khong
//	                             truy cap duoc trong moi truong nay)
//
// CACH CHAY:
//
//	go run iv_ban_daily.go -board mm_patterns_board.csv -ticks board_iv_ticks.csv -out .
//
// Neu khong truyen co, mac dinh doc 2 file trong thu muc hien tai theo ten:
//
//	mm_patterns_board.csv  va  board_iv_ticks.csv
package main

import (
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// ---------- Cau truc du lieu ----------

type boardRow struct {
	Timestamp time.Time
	Symbol    string
	Event     string
	Price     float64
	Qty       float64
	IV        float64
}

type tickRow struct {
	Timestamp time.Time
	Symbol    string
	Price     float64
	Qty       float64
	IV        float64
}

// ---------- Doc CSV ----------

func readBoardCSV(path string) ([]boardRow, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	header, err := r.Read()
	if err != nil {
		return nil, err
	}
	idx := colIndex(header)

	var rows []boardRow
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		ts, err := parseTS(rec[idx["Timestamp"]])
		if err != nil {
			continue
		}
		price, _ := strconv.ParseFloat(rec[idx["Price"]], 64)
		qty, _ := strconv.ParseFloat(rec[idx["Qty"]], 64)
		iv, _ := strconv.ParseFloat(rec[idx["IV%"]], 64)
		rows = append(rows, boardRow{
			Timestamp: ts,
			Symbol:    rec[idx["Symbol"]],
			Event:     rec[idx["Event"]],
			Price:     price,
			Qty:       qty,
			IV:        iv,
		})
	}
	return rows, nil
}

func readTickCSV(path string) ([]tickRow, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	header, err := r.Read()
	if err != nil {
		return nil, err
	}
	idx := colIndex(header)

	var rows []tickRow
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		ts, err := parseTS(rec[idx["Timestamp"]])
		if err != nil {
			continue
		}
		price, _ := strconv.ParseFloat(rec[idx["Price"]], 64)
		qty, _ := strconv.ParseFloat(rec[idx["Qty"]], 64)
		iv, _ := strconv.ParseFloat(rec[idx["IV%"]], 64)
		rows = append(rows, tickRow{
			Timestamp: ts,
			Symbol:    rec[idx["Symbol"]],
			Price:     price,
			Qty:       qty,
			IV:        iv,
		})
	}
	return rows, nil
}

func colIndex(header []string) map[string]int {
	m := map[string]int{}
	for i, h := range header {
		m[strings.TrimSpace(h)] = i
	}
	return m
}

func parseTS(s string) (time.Time, error) {
	// Ho tro ca dinh dang co timezone (+07:00) lan khong co
	layouts := []string{
		time.RFC3339,
		"2006-01-02T15:04:05Z07:00",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05",
	}
	var lastErr error
	for _, layout := range layouts {
		t, err := time.Parse(layout, s)
		if err == nil {
			return t, nil
		}
		lastErr = err
	}
	return time.Time{}, lastErr
}

// ---------- Buoc 2: xac dinh chieu (Mua/Ban) theo tung muc gia ----------

type sideKey struct {
	Symbol string
	Price  float64
}

type sideStat struct {
	Bid int
	Ask int
}

// dominantSide: "Ban" neu Ask > Bid, "Mua" neu Bid >= Ask (giong logic Excel:
// D>=E -> Mua, nguoc lai -> Ban, xem sheet PriceLevelStats)
func buildSideLookup(board []boardRow) map[sideKey]sideStat {
	m := map[sideKey]sideStat{}
	for _, b := range board {
		if b.Event != "BID_REFILL" && b.Event != "ASK_REFILL" {
			continue
		}
		k := sideKey{Symbol: b.Symbol, Price: b.Price}
		s := m[k]
		if b.Event == "BID_REFILL" {
			s.Bid++
		} else {
			s.Ask++
		}
		m[k] = s
	}
	return m
}

func dominantSide(s sideStat) string {
	if s.Bid == 0 && s.Ask == 0 {
		return "KhongXacDinh"
	}
	if s.Bid >= s.Ask {
		return "Mua"
	}
	return "Ban"
}

// ---------- Buoc 1: xac nhan khop that trong tick data ----------
// Nhom theo (Symbol, Timestamp, Price). Trong tung nhom, dong co Qty LON
// NHAT (va nhom co >=2 dong, Qty>0) la khoi luong khop that.

type groupKey struct {
	Symbol string
	TS     int64 // unix seconds
	Price  float64
}

type matchedFill struct {
	Symbol string
	TS     time.Time
	Price  float64
	Qty    float64
	IV     float64
}

func detectMatches(ticks []tickRow) []matchedFill {
	groups := map[groupKey][]tickRow{}
	for _, t := range ticks {
		k := groupKey{Symbol: t.Symbol, TS: t.Timestamp.Unix(), Price: t.Price}
		groups[k] = append(groups[k], t)
	}

	var out []matchedFill
	for _, g := range groups {
		if len(g) < 2 {
			continue // nhom don le -> khong co khop (khong bi an roi bom lai)
		}
		// tim dong co Qty lon nhat trong nhom
		best := g[0]
		for _, row := range g[1:] {
			if row.Qty > best.Qty {
				best = row
			}
		}
		if best.Qty <= 0 {
			continue
		}
		out = append(out, matchedFill{
			Symbol: best.Symbol,
			TS:     best.Timestamp,
			Price:  best.Price,
			Qty:    best.Qty,
			IV:     best.IV,
		})
	}
	return out
}

// ---------- Buoc 3: IV Ban trung binh theo ngay ----------

type dailyStat struct {
	Date         string
	SumIVxQty    float64
	SumQty       float64
	NumFills     int
	SumIVxQtyAll float64 // ca so khong xac dinh chieu, de doi chieu
	SumQtyAll    float64
}

func computeDailySellIV(matches []matchedFill, sideLookup map[sideKey]sideStat) map[string]*dailyStat {
	daily := map[string]*dailyStat{}
	for _, m := range matches {
		date := m.TS.Format("2006-01-02")
		if _, ok := daily[date]; !ok {
			daily[date] = &dailyStat{Date: date}
		}
		d := daily[date]
		d.SumIVxQtyAll += m.IV * m.Qty
		d.SumQtyAll += m.Qty

		side := dominantSide(sideLookup[sideKey{Symbol: m.Symbol, Price: m.Price}])
		if side == "Ban" {
			d.SumIVxQty += m.IV * m.Qty
			d.SumQty += m.Qty
			d.NumFills++
		}
	}
	return daily
}

// ---------- Xuat CSV ----------

func writeCSV(path string, daily map[string]*dailyStat) ([]string, []float64, error) {
	var dates []string
	for d := range daily {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	f, err := os.Create(path)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()

	w.Write([]string{"Date", "WeightedSellIV%", "TotalSellVol", "SoLanKhopBan"})

	var ivSeries []float64
	for _, d := range dates {
		s := daily[d]
		wiv := 0.0
		if s.SumQty > 0 {
			wiv = s.SumIVxQty / s.SumQty
		}
		w.Write([]string{
			s.Date,
			fmt.Sprintf("%.4f", wiv),
			fmt.Sprintf("%.0f", s.SumQty),
			fmt.Sprintf("%d", s.NumFills),
		})
		ivSeries = append(ivSeries, wiv)
	}
	return dates, ivSeries, nil
}

// ---------- Ve bieu do SVG (tu ve, khong dung thu vien ngoai) ----------

func writeSVGChart(path string, dates []string, values []float64) error {
	const width, height = 900.0, 420.0
	const padL, padR, padT, padB = 70.0, 30.0, 40.0, 70.0
	plotW := width - padL - padR
	plotH := height - padT - padB

	if len(values) == 0 {
		return fmt.Errorf("khong co du lieu de ve bieu do")
	}

	minV, maxV := values[0], values[0]
	for _, v := range values {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	if maxV == minV {
		maxV += 1
		minV -= 1
	}
	// them dem tren/duoi cho de nhin
	rangePad := (maxV - minV) * 0.15
	minV -= rangePad
	maxV += rangePad

	xFor := func(i int) float64 {
		if len(values) == 1 {
			return padL + plotW/2
		}
		return padL + plotW*float64(i)/float64(len(values)-1)
	}
	yFor := func(v float64) float64 {
		return padT + plotH*(1-(v-minV)/(maxV-minV))
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf(`<svg viewBox="0 0 %.0f %.0f" xmlns="http://www.w3.org/2000/svg" font-family="Arial, sans-serif">`, width, height))
	sb.WriteString(`<rect x="0" y="0" width="100%" height="100%" fill="#ffffff"/>`)
	sb.WriteString(fmt.Sprintf(`<text x="%.0f" y="24" font-size="18" font-weight="bold" fill="#1F4E78">IV Ban Trung Binh Theo Ngay (Weighted Sell IV%%)</text>`, padL))

	// truc va luoi ngang (5 muc)
	for i := 0; i <= 4; i++ {
		v := minV + (maxV-minV)*float64(i)/4
		y := yFor(v)
		sb.WriteString(fmt.Sprintf(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#e0e0e0" stroke-width="1"/>`, padL, y, padL+plotW, y))
		sb.WriteString(fmt.Sprintf(`<text x="%.1f" y="%.1f" font-size="11" fill="#555" text-anchor="end">%.2f%%</text>`, padL-8, y+4, v))
	}

	// truc X: nhan ngay (bo bot nhan neu qua nhieu diem)
	step := 1
	if len(dates) > 12 {
		step = len(dates) / 12
	}
	for i, d := range dates {
		if i%step != 0 && i != len(dates)-1 {
			continue
		}
		x := xFor(i)
		sb.WriteString(fmt.Sprintf(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#ccc" stroke-width="1"/>`, x, padT, x, padT+plotH))
		sb.WriteString(fmt.Sprintf(`<text x="%.1f" y="%.1f" font-size="11" fill="#555" text-anchor="end" transform="rotate(-40 %.1f %.1f)">%s</text>`,
			x, padT+plotH+18, x, padT+plotH+18, d))
	}

	// duong noi cac diem
	var pts strings.Builder
	for i, v := range values {
		x, y := xFor(i), yFor(v)
		if i > 0 {
			pts.WriteString(" ")
		}
		pts.WriteString(fmt.Sprintf("%.1f,%.1f", x, y))
	}
	sb.WriteString(fmt.Sprintf(`<polyline points="%s" fill="none" stroke="#C00000" stroke-width="2.5"/>`, pts.String()))

	// diem tron + nhan gia tri
	for i, v := range values {
		x, y := xFor(i), yFor(v)
		sb.WriteString(fmt.Sprintf(`<circle cx="%.1f" cy="%.1f" r="4" fill="#C00000"/>`, x, y))
		sb.WriteString(fmt.Sprintf(`<text x="%.1f" y="%.1f" font-size="10" fill="#333" text-anchor="middle">%.2f%%</text>`, x, y-10, v))
	}

	// khung truc
	sb.WriteString(fmt.Sprintf(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#333" stroke-width="1.5"/>`, padL, padT+plotH, padL+plotW, padT+plotH))
	sb.WriteString(fmt.Sprintf(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#333" stroke-width="1.5"/>`, padL, padT, padL, padT+plotH))

	sb.WriteString(`</svg>`)

	return os.WriteFile(path, []byte(sb.String()), 0644)
}

// ---------- Buoc 3b: IV Ban trung binh theo TUNG MA (khong phai theo ngay) ----------

type symbolStat struct {
	Symbol    string
	SumIVxQty float64
	SumQty    float64
	NumFills  int
}

func computeSellIVBySymbol(matches []matchedFill, sideLookup map[sideKey]sideStat) map[string]*symbolStat {
	bySym := map[string]*symbolStat{}
	for _, m := range matches {
		side := dominantSide(sideLookup[sideKey{Symbol: m.Symbol, Price: m.Price}])
		if side != "Ban" {
			continue
		}
		s, ok := bySym[m.Symbol]
		if !ok {
			s = &symbolStat{Symbol: m.Symbol}
			bySym[m.Symbol] = s
		}
		s.SumIVxQty += m.IV * m.Qty
		s.SumQty += m.Qty
		s.NumFills++
	}
	return bySym
}

func writeSymbolCSV(path string, bySym map[string]*symbolStat) ([]symbolStat, error) {
	var list []symbolStat
	for _, s := range bySym {
		list = append(list, *s)
	}
	// sap xep giam dan theo IV ban trung binh
	sort.Slice(list, func(i, j int) bool {
		wi := 0.0
		if list[i].SumQty > 0 {
			wi = list[i].SumIVxQty / list[i].SumQty
		}
		wj := 0.0
		if list[j].SumQty > 0 {
			wj = list[j].SumIVxQty / list[j].SumQty
		}
		return wi > wj
	})

	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	w.Write([]string{"Symbol", "WeightedSellIV%", "TotalSellVol", "SoLanKhopBan"})
	for _, s := range list {
		wiv := 0.0
		if s.SumQty > 0 {
			wiv = s.SumIVxQty / s.SumQty
		}
		w.Write([]string{
			s.Symbol,
			fmt.Sprintf("%.4f", wiv),
			fmt.Sprintf("%.0f", s.SumQty),
			fmt.Sprintf("%d", s.NumFills),
		})
	}
	return list, nil
}

// ---------- Ve bar chart NGANG cho toan bo cac ma (phu hop khi co hang tram muc) ----------
// Line chart chi hop voi truc X lien tuc (vd theo ngay). Voi hang tram ma CW,
// bar chart ngang (moi ma 1 hang) de doc hon nhieu so voi line/bar dung.

func writeSymbolBarChart(path string, list []symbolStat) error {
	if len(list) == 0 {
		return fmt.Errorf("khong co du lieu de ve")
	}

	const rowH = 15.0
	const width = 1000.0
	const padL, padR, padT = 190.0, 90.0, 50.0
	padB := 20.0
	plotW := width - padL - padR
	height := padT + rowH*float64(len(list)) + padB

	maxV := 0.0
	for _, s := range list {
		wiv := 0.0
		if s.SumQty > 0 {
			wiv = s.SumIVxQty / s.SumQty
		}
		if wiv > maxV {
			maxV = wiv
		}
	}
	if maxV == 0 {
		maxV = 1
	}
	maxV *= 1.08 // chua cho nhan gia tri o dau cot

	xFor := func(v float64) float64 { return padL + plotW*v/maxV }

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf(`<svg viewBox="0 0 %.0f %.0f" xmlns="http://www.w3.org/2000/svg" font-family="Arial, sans-serif">`, width, height))
	sb.WriteString(`<rect x="0" y="0" width="100%" height="100%" fill="#ffffff"/>`)
	sb.WriteString(fmt.Sprintf(`<text x="%.0f" y="26" font-size="18" font-weight="bold" fill="#1F4E78">IV Ban Trung Binh Theo Tung Ma (%d ma, sap giam dan)</text>`, padL, len(list)))

	// luoi doc + nhan truc tren cung
	for i := 0; i <= 4; i++ {
		v := maxV * float64(i) / 4
		x := xFor(v)
		sb.WriteString(fmt.Sprintf(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#e8e8e8" stroke-width="1"/>`, x, padT-10, x, height-padB))
		sb.WriteString(fmt.Sprintf(`<text x="%.1f" y="%.1f" font-size="10" fill="#555" text-anchor="middle">%.0f%%</text>`, x, padT-16, v))
	}

	for i, s := range list {
		wiv := 0.0
		if s.SumQty > 0 {
			wiv = s.SumIVxQty / s.SumQty
		}
		y := padT + rowH*float64(i)
		barW := xFor(wiv) - padL

		// mau: top 10% do dam (canh bao IV ban cao bat thuong), con lai xanh duong MM chuan
		color := "#4472C4"
		if float64(i) < float64(len(list))*0.10 {
			color = "#C00000"
		}

		sb.WriteString(fmt.Sprintf(`<text x="%.1f" y="%.1f" font-size="10" fill="#333" text-anchor="end">%s</text>`,
			padL-8, y+rowH*0.72, s.Symbol))
		sb.WriteString(fmt.Sprintf(`<rect x="%.1f" y="%.1f" width="%.1f" height="%.1f" fill="%s"/>`,
			padL, y+1, barW, rowH-3, color))
		sb.WriteString(fmt.Sprintf(`<text x="%.1f" y="%.1f" font-size="9" fill="#333">%.1f%%</text>`,
			padL+barW+4, y+rowH*0.72, wiv))
	}

	sb.WriteString(fmt.Sprintf(`<line x1="%.1f" y1="%.1f" x2="%.1f" y2="%.1f" stroke="#333" stroke-width="1.2"/>`, padL, padT-10, padL, height-padB))

	sb.WriteString(`</svg>`)
	return os.WriteFile(path, []byte(sb.String()), 0644)
}

// ---------- Buoc 3c: IV Ban trung binh theo TUNG NGAY + TUNG MA (de theo doi xu huong) ----------

type dayseriesKey struct {
	Date   string
	Symbol string
}

type dayseriesStat struct {
	SumIVxQty float64
	SumQty    float64
	NumFills  int
}

func computeSellIVBySymbolDay(matches []matchedFill, sideLookup map[sideKey]sideStat) map[dayseriesKey]*dayseriesStat {
	out := map[dayseriesKey]*dayseriesStat{}
	for _, m := range matches {
		side := dominantSide(sideLookup[sideKey{Symbol: m.Symbol, Price: m.Price}])
		if side != "Ban" {
			continue
		}
		k := dayseriesKey{Date: m.TS.Format("2006-01-02"), Symbol: m.Symbol}
		s, ok := out[k]
		if !ok {
			s = &dayseriesStat{}
			out[k] = s
		}
		s.SumIVxQty += m.IV * m.Qty
		s.SumQty += m.Qty
		s.NumFills++
	}
	return out
}

// historyRecord la 1 dong trong file lich su tich luy qua nhieu lan chay
type historyRecord struct {
	Date     string
	Symbol   string
	WIV      float64
	Vol      float64
	NumFills int
}

// loadHistory doc file lich su cu (neu co). Khong loi neu file chua ton tai.
func loadHistory(path string) (map[dayseriesKey]historyRecord, error) {
	m := map[dayseriesKey]historyRecord{}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return m, nil // lan dau chay, chua co lich su
		}
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	header, err := r.Read()
	if err == io.EOF {
		return m, nil
	}
	if err != nil {
		return nil, err
	}
	idx := colIndex(header)
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		wiv, _ := strconv.ParseFloat(rec[idx["WeightedSellIV%"]], 64)
		vol, _ := strconv.ParseFloat(rec[idx["TotalSellVol"]], 64)
		n, _ := strconv.Atoi(rec[idx["SoLanKhopBan"]])
		k := dayseriesKey{Date: rec[idx["Date"]], Symbol: rec[idx["Symbol"]]}
		m[k] = historyRecord{Date: k.Date, Symbol: k.Symbol, WIV: wiv, Vol: vol, NumFills: n}
	}
	return m, nil
}

// upsertHistory ghi de (Date,Symbol) cua lan chay nay vao lich su cu, roi luu lai.
// Nho vay: chay lai voi du lieu cua CUNG 1 ngay se CAP NHAT dung ngay do (khong nhan doi),
// con chay voi du lieu NGAY MOI se CONG THEM diem moi vao chuoi thoi gian.
func upsertHistory(path string, newData map[dayseriesKey]*dayseriesStat) ([]historyRecord, error) {
	history, err := loadHistory(path)
	if err != nil {
		return nil, err
	}
	for k, s := range newData {
		wiv := 0.0
		if s.SumQty > 0 {
			wiv = s.SumIVxQty / s.SumQty
		}
		history[k] = historyRecord{Date: k.Date, Symbol: k.Symbol, WIV: wiv, Vol: s.SumQty, NumFills: s.NumFills}
	}

	var list []historyRecord
	for _, v := range history {
		list = append(list, v)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].Symbol != list[j].Symbol {
			return list[i].Symbol < list[j].Symbol
		}
		return list[i].Date < list[j].Date
	})

	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	w.Write([]string{"Date", "Symbol", "WeightedSellIV%", "TotalSellVol", "SoLanKhopBan"})
	for _, r := range list {
		w.Write([]string{
			r.Date, r.Symbol,
			fmt.Sprintf("%.4f", r.WIV),
			fmt.Sprintf("%.0f", r.Vol),
			fmt.Sprintf("%d", r.NumFills),
		})
	}
	return list, nil
}

// ---------- Xuat dashboard HTML tuong tac (chon ma -> xem duong IV ban theo ngay) ----------
// Khong dung CDN/thu vien ngoai (moi truong build khong co internet) - tu ve bang SVG + JS thuan.

func writeHistoryDashboard(path string, history []historyRecord) error {
	bySymbol := map[string][]historyRecord{}
	dateSet := map[string]bool{}
	for _, r := range history {
		bySymbol[r.Symbol] = append(bySymbol[r.Symbol], r)
		dateSet[r.Date] = true
	}
	var symbols []string
	for s := range bySymbol {
		symbols = append(symbols, s)
	}
	sort.Strings(symbols)
	var dates []string
	for d := range dateSet {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	var jb strings.Builder
	jb.WriteString("{")
	jb.WriteString(fmt.Sprintf(`"dates":[%s],`, quoteJoin(dates)))
	jb.WriteString(`"series":{`)
	for i, s := range symbols {
		recs := bySymbol[s]
		byDate := map[string]historyRecord{}
		for _, r := range recs {
			byDate[r.Date] = r
		}
		var vals []string
		var vols []string
		for _, d := range dates {
			if r, ok := byDate[d]; ok {
				vals = append(vals, fmt.Sprintf("%.4f", r.WIV))
				vols = append(vols, fmt.Sprintf("%.0f", r.Vol))
			} else {
				vals = append(vals, "null")
				vols = append(vols, "null")
			}
		}
		if i > 0 {
			jb.WriteString(",")
		}
		jb.WriteString(fmt.Sprintf(`"%s":{"iv":[%s],"vol":[%s]}`, s, strings.Join(vals, ","), strings.Join(vols, ",")))
	}
	jb.WriteString("}}")

	html := `<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<meta http-equiv="refresh" content="30">
<title>IV Ban Trung Binh Theo Ngay - Tung Ma</title>
<style>
  body { font-family: Arial, sans-serif; margin: 0; padding: 20px; background: #f7f8fa; color: #222; }
  h1 { font-size: 20px; color: #1F4E78; margin-bottom: 4px; }
  .sub { color: #666; font-size: 13px; margin-bottom: 16px; }
  .controls { display: flex; gap: 12px; align-items: center; margin-bottom: 14px; flex-wrap: wrap; }
  input[type=text] { padding: 6px 10px; width: 260px; border: 1px solid #ccc; border-radius: 4px; }
  select { padding: 6px; border-radius: 4px; border: 1px solid #ccc; min-width: 160px; height: 120px; }
  .card { background: #fff; border-radius: 8px; padding: 16px; box-shadow: 0 1px 4px rgba(0,0,0,0.08); margin-bottom: 16px; }
  svg { width: 100%; height: 420px; }
  .legend { display:flex; gap:14px; flex-wrap:wrap; font-size:12px; margin-top:8px; }
  .legend span { display:inline-flex; align-items:center; gap:5px; }
  .swatch { width:12px; height:12px; display:inline-block; border-radius:2px; }
  .hint { color:#888; font-size:12px; }
  table { border-collapse: collapse; font-size: 12px; width: 100%; }
  th, td { border-bottom: 1px solid #eee; padding: 5px 8px; text-align: right; }
  th:first-child, td:first-child { text-align: left; }
  th { background: #1F4E78; color: #fff; position: sticky; top: 0; }
  .tablewrap { max-height: 320px; overflow-y: auto; }
</style>
</head>
<body>
  <h1>IV Ban Trung Binh Theo Ngay - Chon Ma De So Sanh</h1>
  <div class="sub">Trang tu dong tai lai moi 30 giay. Cap nhat luc: ` + time.Now().Format("15:04:05 02/01/2006") + `. Nguon: mm_patterns_board.csv + board_iv_ticks.csv</div>

  <div class="card">
    <div class="controls">
      <input type="text" id="search" placeholder="Tim ma (vd CACB2511)...">
      <select id="symbolList" multiple></select>
      <span class="hint">Giu Ctrl (Cmd tren Mac) de chon nhieu ma cung luc. Mac dinh dang chon 5 ma co IV ban cao nhat.</span>
    </div>
    <svg id="chart" viewBox="0 0 1000 420" xmlns="http://www.w3.org/2000/svg"></svg>
    <div class="legend" id="legend"></div>
  </div>

  <div class="card">
    <div class="hint" style="margin-bottom:8px;">Bang du lieu ngay gan nhat, sap giam dan theo IV ban trung binh</div>
    <div class="tablewrap">
      <table id="latestTable">
        <thead><tr><th>Ma</th><th>IV Ban TB (%)</th><th>Khoi luong Ban</th><th>So lan khop</th></tr></thead>
        <tbody></tbody>
      </table>
    </div>
  </div>

<script>
const DATA = __DATA_JSON__;
const dates = DATA.dates;
const series = DATA.series;
const colors = ["#C00000","#1F4E78","#4CAF50","#E67E22","#9B59B6","#16A085","#D35400","#2980B9","#8E44AD","#27AE60"];

const symbolSelect = document.getElementById('symbolList');
const searchBox = document.getElementById('search');
const allSymbols = Object.keys(series).sort();

function populateSymbolList(filter) {
  symbolSelect.innerHTML = '';
  allSymbols.filter(s => s.toLowerCase().includes(filter.toLowerCase())).forEach(s => {
    const opt = document.createElement('option');
    opt.value = s; opt.textContent = s;
    symbolSelect.appendChild(opt);
  });
}
populateSymbolList('');

const lastDateIdx = dates.length - 1;
const defaultTop = allSymbols
  .map(s => ({s, v: series[s].iv[lastDateIdx]}))
  .filter(x => x.v !== null)
  .sort((a,b) => b.v - a.v)
  .slice(0,5)
  .map(x => x.s);

function selectDefaults() {
  const saved = localStorage.getItem('ivban_selected_symbols');
  let want = defaultTop;
  if (saved) {
    try {
      const parsed = JSON.parse(saved);
      if (Array.isArray(parsed) && parsed.length > 0) want = parsed;
    } catch (e) {}
  }
  for (const opt of symbolSelect.options) {
    if (want.includes(opt.value)) opt.selected = true;
  }
}
selectDefaults();

symbolSelect.addEventListener('change', () => {
  const chosen = Array.from(symbolSelect.selectedOptions).map(o => o.value);
  localStorage.setItem('ivban_selected_symbols', JSON.stringify(chosen));
});

searchBox.addEventListener('input', () => { populateSymbolList(searchBox.value); selectDefaults(); render(); });
symbolSelect.addEventListener('change', render);

function render() {
  const chosen = Array.from(symbolSelect.selectedOptions).map(o => o.value);
  const svg = document.getElementById('chart');
  const legend = document.getElementById('legend');
  svg.innerHTML = '';
  legend.innerHTML = '';

  const W = 1000, H = 420, padL = 60, padR = 20, padT = 20, padB = 60;
  const plotW = W - padL - padR, plotH = H - padT - padB;

  let allVals = [];
  chosen.forEach(s => series[s].iv.forEach(v => { if (v !== null) allVals.push(v); }));
  if (allVals.length === 0) {
    svg.innerHTML = '<text x="20" y="40" font-size="14" fill="#999">Chon it nhat 1 ma de xem bieu do</text>';
    return;
  }
  let minV = Math.min(...allVals), maxV = Math.max(...allVals);
  if (minV === maxV) { minV -= 1; maxV += 1; }
  const pad = (maxV - minV) * 0.15;
  minV -= pad; maxV += pad;

  const xFor = i => dates.length === 1 ? padL + plotW/2 : padL + plotW * i / (dates.length - 1);
  const yFor = v => padT + plotH * (1 - (v - minV) / (maxV - minV));

  function el(tag, attrs) {
    const e = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const k in attrs) e.setAttribute(k, attrs[k]);
    return e;
  }

  for (let i = 0; i <= 4; i++) {
    const v = minV + (maxV - minV) * i / 4;
    const y = yFor(v);
    svg.appendChild(el('line', {x1:padL,y1:y,x2:padL+plotW,y2:y,stroke:'#eee','stroke-width':1}));
    const t = el('text', {x:padL-8,y:y+4,'font-size':11,fill:'#555','text-anchor':'end'});
    t.textContent = v.toFixed(1) + '%';
    svg.appendChild(t);
  }
  const step = dates.length > 10 ? Math.ceil(dates.length/10) : 1;
  dates.forEach((d,i) => {
    if (i % step !== 0 && i !== dates.length-1) return;
    const x = xFor(i);
    svg.appendChild(el('line',{x1:x,y1:padT,x2:x,y2:padT+plotH,stroke:'#f2f2f2'}));
    const t = el('text',{x:x,y:padT+plotH+16,'font-size':10,fill:'#555','text-anchor':'middle'});
    t.textContent = d;
    svg.appendChild(t);
  });

  chosen.forEach((s, idx) => {
    const color = colors[idx % colors.length];
    const pts = [];
    series[s].iv.forEach((v,i) => { if (v !== null) pts.push([xFor(i), yFor(v)]); });
    if (pts.length > 0) {
      const poly = el('polyline', {points: pts.map(p=>p.join(',')).join(' '), fill:'none', stroke:color, 'stroke-width':2.5});
      svg.appendChild(poly);
      pts.forEach(p => svg.appendChild(el('circle',{cx:p[0],cy:p[1],r:3.5,fill:color})));
    }
    const legendItem = document.createElement('span');
    legendItem.innerHTML = '<span class="swatch" style="background:'+color+'"></span>' + s;
    legend.appendChild(legendItem);
  });

  const tbody = document.querySelector('#latestTable tbody');
  tbody.innerHTML = '';
  const rows = allSymbols
    .map(s => ({s, v: series[s].iv[lastDateIdx], vol: series[s].vol[lastDateIdx]}))
    .filter(x => x.v !== null)
    .sort((a,b) => b.v - a.v);
  rows.forEach(r => {
    const tr = document.createElement('tr');
    tr.innerHTML = '<td>'+r.s+'</td><td>'+r.v.toFixed(2)+'</td><td>'+Math.round(r.vol).toLocaleString('vi-VN')+'</td><td></td>';
    tbody.appendChild(tr);
  });
}
render();
</script>
</body>
</html>`
	html = strings.Replace(html, "__DATA_JSON__", jb.String(), 1)
	return os.WriteFile(path, []byte(html), 0644)
}

func quoteJoin(items []string) string {
	quoted := make([]string, len(items))
	for i, s := range items {
		quoted[i] = `"` + s + `"`
	}
	return strings.Join(quoted, ",")
}

// ---------- main ----------

func main() {
	boardPath := flag.String("board", "mm_patterns_board.csv", "duong dan file mm_patterns_board.csv")
	ticksPath := flag.String("ticks", "board_iv_ticks.csv", "duong dan file board_iv_ticks.csv")
	outDir := flag.String("out", ".", "thu muc xuat ket qua")
	flag.Parse()

	board, err := readBoardCSV(*boardPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Loi doc board CSV:", err)
		os.Exit(1)
	}
	ticks, err := readTickCSV(*ticksPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Loi doc tick CSV:", err)
		os.Exit(1)
	}

	fmt.Printf("Da doc %d dong board events, %d dong tick.\n", len(board), len(ticks))

	sideLookup := buildSideLookup(board)
	matches := detectMatches(ticks)
	fmt.Printf("Phat hien %d lan khop that (Qty 0 -> duong) trong tick data.\n", len(matches))

	// ---- Theo ngay (line chart) ----
	daily := computeDailySellIV(matches, sideLookup)
	dailyCSV := filepath.Join(*outDir, "iv_ban_daily.csv")
	dates, values, err := writeCSV(dailyCSV, daily)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Loi ghi CSV:", err)
		os.Exit(1)
	}
	fmt.Println("Da ghi:", dailyCSV)

	dailySVG := filepath.Join(*outDir, "iv_ban_daily.svg")
	if err := writeSVGChart(dailySVG, dates, values); err != nil {
		fmt.Fprintln(os.Stderr, "Loi ve bieu do ngay:", err)
		os.Exit(1)
	}
	fmt.Println("Da ghi:", dailySVG)

	// ---- Theo tung ma (bar chart ngang, phu hop hang tram ma) ----
	bySym := computeSellIVBySymbol(matches, sideLookup)
	symCSV := filepath.Join(*outDir, "iv_ban_by_symbol.csv")
	symList, err := writeSymbolCSV(symCSV, bySym)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Loi ghi CSV theo ma:", err)
		os.Exit(1)
	}
	fmt.Println("Da ghi:", symCSV)

	symSVG := filepath.Join(*outDir, "iv_ban_by_symbol.svg")
	if err := writeSymbolBarChart(symSVG, symList); err != nil {
		fmt.Fprintln(os.Stderr, "Loi ve bieu do theo ma:", err)
		os.Exit(1)
	}
	fmt.Println("Da ghi:", symSVG, fmt.Sprintf("(%d ma)", len(symList)))

	// ---- TICH LUY THEO THOI GIAN: Ngay x Ma, luu lich su + dashboard tuong tac ----
	bySymDay := computeSellIVBySymbolDay(matches, sideLookup)
	historyCSV := filepath.Join(*outDir, "iv_ban_history.csv")
	history, err := upsertHistory(historyCSV, bySymDay)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Loi cap nhat lich su:", err)
		os.Exit(1)
	}
	fmt.Println("Da cap nhat lich su:", historyCSV, fmt.Sprintf("(%d dong, tich luy qua cac lan chay)", len(history)))

	dashboardPath := filepath.Join(*outDir, "iv_ban_dashboard.html")
	if err := writeHistoryDashboard(dashboardPath, history); err != nil {
		fmt.Fprintln(os.Stderr, "Loi tao dashboard:", err)
		os.Exit(1)
	}
	fmt.Println("Da ghi dashboard tuong tac:", dashboardPath)

	fmt.Println()
	fmt.Println("=== KET QUA IV BAN TRUNG BINH THEO NGAY ===")
	for i, d := range dates {
		fmt.Printf("  %s : %.2f%%\n", d, values[i])
	}
	_ = math.Abs // giu import math cho ro rang tinh toan so hoc (khong dung truc tiep o day)
}
