package main

import (
	"flag"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"cw_board_iv_prod/scanner"
)

func main() {
	defaultProdDir := `C:\Users\cuong.nguyenduc\Documents\Cường\Python\cw_board_iv_prod`

	jsonFlag := flag.String("json", filepath.Join(defaultProdDir, "data", "cw_hose.json"), "Path to cw_hose.json")
	logFlag := flag.String("log", filepath.Join(defaultProdDir, "logs", "mm_patterns_board.csv"), "Path to mm_patterns_board.csv")
	outFlag := flag.String("out", filepath.Join(defaultProdDir, "logs", "scan_best_ask_iv.csv"), "Output CSV path")
	watchFlag := flag.Bool("watch", false, "Run in continuous realtime watch mode")
	intervalFlag := flag.Int("interval", 3, "Interval in seconds for watch mode")
	flag.Parse()

	fmt.Println(strings.Repeat("=", 85))
	fmt.Println("🚀 CW IV AUTOMATED SCANNER (REALTIME GO ENGINE - BEST ASK PRICE)")
	fmt.Println(strings.Repeat("=", 85))

	if *watchFlag {
		fmt.Printf("⚡ Realtime Watch Mode Started (Interval: %ds). Press Ctrl+C to stop...\n\n", *intervalFlag)
		iteration := 1
		for {
			results, _, err := scanner.RunScanner(*jsonFlag, *logFlag, *outFlag)
			if err != nil {
				fmt.Printf("[%s] ❌ Scanner error: %v\n", time.Now().Format("15:04:05"), err)
			} else {
				superCount := 0
				for _, r := range results {
					if r.AllPass {
						if superCount == 0 {
							fmt.Printf("[%s] Scan #%d Results:\n", time.Now().Format("15:04:05"), iteration)
						}
						fmt.Printf("   🔥 [SUPER CANDIDATE] Mã: %-10s | CS: %-5s | Giá Bán: %-6.0f | Ask IV: %-6.2f%% | Ask IV Mã của Anh: %-6.2f%% | Ngưỡng 1-Std: %-6.2f%% | MM Qty: %-8.0f\n",
							r.Symbol, r.Underlying, r.BestAsk, r.AskIV, r.RefAskIV, r.UndThreshold, r.MMQty)
						superCount++
					}
				}
				if superCount == 0 {
					fmt.Printf("[%s] Scan #%d Complete - No candidates matching all 3 conditions.\n", time.Now().Format("15:04:05"), iteration)
				}
			}
			iteration++
			sleepDuration := time.Duration(*intervalFlag) * time.Second
			time.Sleep(sleepDuration)
		}
	} else {
		results, _, err := scanner.RunScanner(*jsonFlag, *logFlag, *outFlag)
		if err != nil {
			fmt.Printf("❌ Scanner error: %v\n", err)
			return
		}

		fmt.Println("\n" + strings.Repeat("=", 85))
		fmt.Println("🎯 DANH SÁCH THỎA MÃN TẤT CẢ 3 ĐIỀU KIỆN (Super Candidates - 1 StdDev)")
		fmt.Println(strings.Repeat("=", 85))

		superCount := 0
		for _, r := range results {
			if r.AllPass {
				fmt.Printf("Mã: %-10s | CS: %-5s | Giá Bán: %-6.0f | Ask IV: %-6.2f%% | Ask IV Mã của Anh: %-6.2f%% | Ngưỡng 1-Std: %-6.2f%% | MM Qty: %-8.0f\n",
					r.Symbol, r.Underlying, r.BestAsk, r.AskIV, r.RefAskIV, r.UndThreshold, r.MMQty)
				superCount++
			}
		}
		if superCount == 0 {
			fmt.Println("Không có mã nào thỏa mãn đồng thời cả 3 điều kiện ở thời điểm hiện tại.")
		}

		fmt.Println("\n" + strings.Repeat("=", 85))
		fmt.Println("🌟 TOP CÁC MÃ RẺ HƠN DANH MỤC CỦA ANH & LỆNH MM >= 100K (ĐK 1 & ĐK 3)")
		fmt.Println(strings.Repeat("=", 85))

		topCount := 0
		for _, r := range results {
			if r.Cond1Pass && r.Cond3Pass {
				fmt.Printf("Mã: %-10s | CS: %-5s | NPH: %-8s | Giá Bán: %-6.0f | Ask IV: %-6.2f%% | Ask IV Mã của Anh (%s): %-6.2f%% | Lệnh MM: %-8.0f\n",
					r.Symbol, r.Underlying, r.Issuer, r.BestAsk, r.AskIV, r.RefSymbol, r.RefAskIV, r.MMQty)
				topCount++
				if topCount >= 20 {
					break
				}
			}
		}

		fmt.Printf("\n✅ Đã lưu toàn bộ kết quả quét vào file: %s\n", *outFlag)
	}
}
