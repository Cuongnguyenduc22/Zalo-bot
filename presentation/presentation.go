package presentation

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"syscall"
	"time"

	"golang.org/x/term"
)

func init() {
	if runtime.GOOS == "windows" {
		enableWindowsANSI()
	}
}

func enableWindowsANSI() {
	const enableVirtualTerminalProcessing = 0x0004

	var handle syscall.Handle
	var mode uint32

	handle = syscall.Handle(os.Stdout.Fd())
	if err := syscall.GetConsoleMode(handle, &mode); err == nil {
		mode |= enableVirtualTerminalProcessing
		_, _, _ = syscall.Syscall(
			syscall.NewLazyDLL("kernel32.dll").NewProc("SetConsoleMode").Addr(),
			2,
			uintptr(handle),
			uintptr(mode),
			0,
		)
	}

	handle = syscall.Handle(os.Stderr.Fd())
	if err := syscall.GetConsoleMode(handle, &mode); err == nil {
		mode |= enableVirtualTerminalProcessing
		_, _, _ = syscall.Syscall(
			syscall.NewLazyDLL("kernel32.dll").NewProc("SetConsoleMode").Addr(),
			2,
			uintptr(handle),
			uintptr(mode),
			0,
		)
	}
}

type TUIDashboard struct {
	lastRenderedLines int
	renderedOnce      bool
	lastRender        time.Time
	DashboardHeight   int
	TerminalHeight    int
	IsSplitScreen     bool
}

const (
	AnsiReset      = "\033[0m"
	AnsiBold       = "\033[1m"
	AnsiDim        = "\033[2m"
	AnsiRed        = "\033[31m"
	AnsiGreen      = "\033[32m"
	AnsiYellow     = "\033[33m"
	AnsiCyan       = "\033[36m"
	AnsiInvert     = "\033[7m"
	AnsiHome       = "\033[H"
	AnsiClearLine  = "\033[2K\r"
	AnsiClearDown  = "\033[J"
	AnsiRestCursor = "\033[u"
	AnsiSaveCursor = "\033[s"
)

func NewTUIDashboard() *TUIDashboard {
	return &TUIDashboard{}
}

func (d *TUIDashboard) InitSplitScreen(dashboardHeight int) {
	fmt.Print("\033[?25l")

	fd := int(os.Stdout.Fd())
	_, termHeight, err := term.GetSize(fd)
	if err == nil && dashboardHeight >= termHeight-2 {
		dashboardHeight = termHeight - 2
	}
	if dashboardHeight < 5 {
		dashboardHeight = 5
	}

	d.DashboardHeight = dashboardHeight
	fmt.Print("\033[H\033[2J")
	fmt.Printf("\033[%d;r", dashboardHeight+1)
	fmt.Print(AnsiHome)
	d.IsSplitScreen = true
	fmt.Print("\033[?25h")
}

func (d *TUIDashboard) Render(header string, rows []string, alerts []string) {
	if d.renderedOnce && !d.lastRender.IsZero() && time.Since(d.lastRender) < 100*time.Millisecond {
		return
	}
	d.lastRender = time.Now()

	var sb strings.Builder

	if d.IsSplitScreen {
		sb.WriteString(AnsiHome)
		sb.WriteString(fmt.Sprintf("%s%s%s", AnsiClearLine, header, AnsiReset))
		newLineCount := 1

		for i, row := range rows {
			if i+2 > d.DashboardHeight {
				break
			}
			sb.WriteString(fmt.Sprintf("\033[%d;1H%s%s", i+2, AnsiClearLine, row))
			newLineCount++
		}

		if len(alerts) > 0 && newLineCount+1 < d.DashboardHeight {
			lineNo := newLineCount + 1
			sb.WriteString(fmt.Sprintf("\033[%d;1H%s%s", lineNo, AnsiClearLine, "── ALERTS ────────────────────────────────────────────────────────"))
			newLineCount++
			for _, alert := range alerts {
				if newLineCount+1 >= d.DashboardHeight {
					break
				}
				lineNo := newLineCount + 1
				sb.WriteString(fmt.Sprintf("\033[%d;1H%s%s", lineNo, AnsiClearLine, alert))
				newLineCount++
			}
		}

		for i := newLineCount + 1; i <= d.DashboardHeight; i++ {
			sb.WriteString(fmt.Sprintf("\033[%d;1H%s", i, AnsiClearLine))
		}

		sb.WriteString(fmt.Sprintf("\033[%d;1H", d.DashboardHeight+1))
	} else {
		if d.renderedOnce && d.lastRenderedLines > 0 {
			sb.WriteString(fmt.Sprintf("\033[%dA\r", d.lastRenderedLines))
		}

		sb.WriteString(AnsiClearLine + header + "\n")
		newLineCount := 1
		for _, row := range rows {
			sb.WriteString(AnsiClearLine + row + "\n")
			newLineCount++
		}
		if len(alerts) > 0 {
			sb.WriteString(AnsiClearLine + "── ALERTS ───────────────────────────────────────────────────────\n")
			newLineCount++
			for _, alert := range alerts {
				sb.WriteString(AnsiClearLine + alert + "\n")
				newLineCount++
			}
		}
		d.lastRenderedLines = newLineCount
	}

	fmt.Print(sb.String())
	d.renderedOnce = true
}

func (d *TUIDashboard) Cleanup() {
	if d.IsSplitScreen {
		fmt.Print("\033[r")
		fmt.Printf("\033[%dB", d.DashboardHeight+2)
		fmt.Println("\n[TUI] Session ended. Terminal restored.")
	}
}
