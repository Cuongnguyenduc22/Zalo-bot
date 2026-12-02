package notifier

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"cw_board_iv_prod/alerts"
)

type Zalo struct {
	enabled     bool
	token       string
	pairingCode string
	chatIDs     []string
	allowed     map[string]bool
	client      *http.Client
	queue       chan alerts.Alert
}

func NewZalo(enabled bool, tokenEnv, chatIDsEnv string) (*Zalo, error) {
	if tokenEnv == "" {
		tokenEnv = "ZALO_BOT_TOKEN"
	}
	if chatIDsEnv == "" {
		chatIDsEnv = "ZALO_CHAT_IDS"
	}
	z := &Zalo{enabled: enabled, client: &http.Client{Timeout: 10 * time.Second}, queue: make(chan alerts.Alert, 500), allowed: make(map[string]bool)}
	if !enabled {
		return z, nil
	}
	z.token = strings.TrimSpace(os.Getenv(tokenEnv))
	z.pairingCode = strings.TrimSpace(os.Getenv("ZALO_PAIRING_CODE"))
	for _, id := range strings.Split(os.Getenv(chatIDsEnv), ",") {
		id = strings.TrimSpace(id)
		if id != "" {
			z.chatIDs = append(z.chatIDs, id)
			z.allowed[id] = true
		}
	}
	if z.token == "" {
		return nil, fmt.Errorf("Zalo enabled but %s is empty", tokenEnv)
	}
	// A chat ID is deliberately optional at startup.  In bootstrap mode the
	// webhook answers /start with the chat ID, so an operator can allow-list it
	// without relying on the unreliable polling endpoint.
	go z.worker()
	return z, nil
}

func (z *Zalo) Notify(alert alerts.Alert) {
	if z == nil || !z.enabled {
		return
	}
	select {
	case z.queue <- alert:
	default:
	}
}

// SendStartupNotice confirms that this tracker process has started and is
// ready to deliver alerts. It intentionally bypasses the alert queue so the
// confirmation is not delayed by live market notifications.
func (z *Zalo) SendStartupNotice(now time.Time) {
	if z == nil || !z.enabled || len(z.chatIDs) == 0 {
		return
	}
	loc, err := time.LoadLocation("Asia/Ho_Chi_Minh")
	if err != nil {
		loc = time.FixedZone("ICT", 7*60*60)
	}
	started := now.In(loc)
	text := fmt.Sprintf("☀️ Good morning!\n🤖 Bot CW monitor đã bật\nNgày: %s | Giờ: %s\nTrạng thái: Đang theo dõi 13 mã CW MBS.", started.Format("02.01.2006"), started.Format("15:04:05"))
	for _, chatID := range z.chatIDs {
		_ = z.SendText(context.Background(), chatID, text)
	}
}

// Alerts that arrive together are sent as one summary instead of one message
// each. A reconnect or a mass quote change can fire or resolve dozens of rules
// in the same second; every event is still written to logs/alerts.csv, only the
// chat channel is collapsed.
const (
	burstWindow    = time.Second // how long to gather alerts after the first one
	burstThreshold = 6           // more than this many alerts in one window become a summary
	burstMax       = 500
	summaryListMax = 15
)

func (z *Zalo) worker() {
	for first := range z.queue {
		batch := []alerts.Alert{first}
		timer := time.NewTimer(burstWindow)
	collect:
		for len(batch) < burstMax {
			select {
			case a, ok := <-z.queue:
				if !ok {
					break collect
				}
				batch = append(batch, a)
			case <-timer.C:
				break collect
			}
		}
		timer.Stop()
		for _, text := range FormatBatch(batch) {
			for _, chatID := range z.chatIDs {
				_ = z.SendText(context.Background(), chatID, text)
			}
		}
	}
}

// FormatBatch renders alerts gathered in one window: each on its own up to
// burstThreshold, otherwise a single summary that still lists the alert IDs
// (needed for "ACK <id>") of the events that need a reply.
func FormatBatch(batch []alerts.Alert) []string {
	if len(batch) <= burstThreshold {
		out := make([]string, 0, len(batch))
		for _, a := range batch {
			out = append(out, FormatAlert(a))
		}
		return out
	}
	counts := map[string]int{}
	var keys []string
	for _, a := range batch {
		k := fmt.Sprintf("%s %s", a.Kind, a.Rule)
		if counts[k] == 0 {
			keys = append(keys, k)
		}
		counts[k]++
	}
	lines := []string{fmt.Sprintf("⚠️ %d thay đổi cảnh báo trong ~%ds (thường do mất/khôi phục kết nối dữ liệu)", len(batch), int(burstWindow.Seconds()))}
	for _, k := range keys {
		lines = append(lines, fmt.Sprintf("• %s: %d", k, counts[k]))
	}
	listed := 0
	for _, a := range batch {
		if a.Kind != alerts.EventFiring && a.Kind != alerts.EventEscalated {
			continue
		}
		if listed == summaryListMax {
			lines = append(lines, "…")
			break
		}
		lines = append(lines, fmt.Sprintf("%s %s %s | %s", a.Severity, a.Rule, a.Symbol, a.ID))
		listed++
	}
	lines = append(lines, "Chi tiết đầy đủ: logs/alerts.csv")
	return []string{strings.Join(lines, "\n")}
}

func FormatAlert(a alerts.Alert) string {
	icon := "🟡"
	if a.Kind == alerts.EventResolved {
		icon = "🟢"
	} else if a.Kind == alerts.EventAck {
		icon = "✅"
	} else if a.Severity == alerts.SeverityCritical {
		icon = "🔴"
	}
	lines := []string{
		fmt.Sprintf("%s %s | %s | %s", icon, a.Severity, a.Kind, a.Rule),
		fmt.Sprintf("Mã: %s | CKCS: %s", a.Symbol, a.Underlying),
		fmt.Sprintf("Thời gian: %s | Kéo dài: %s", a.OccurredAt.Format("15:04:05"), a.Duration.Round(time.Second)),
		fmt.Sprintf("Bid/Ask: %.0f x %d / %.0f x %d", a.BestBid, a.BidQty, a.BestAsk, a.AskQty),
	}
	if a.SpreadPct > 0 {
		lines = append(lines, fmt.Sprintf("Spread: %.2f%%", a.SpreadPct))
	}
	if a.ExemptionReason != "" {
		lines = append(lines, "Miễn trừ: "+a.ExemptionReason)
	} else {
		lines = append(lines, "Miễn trừ: chưa ghi nhận")
	}
	if a.Actor != "" {
		lines = append(lines, "Người xử lý: "+a.Actor)
	}
	lines = append(lines, "Alert ID: "+a.ID)
	return strings.Join(lines, "\n")
}

func (z *Zalo) SendText(ctx context.Context, chatID, text string) error {
	if z == nil || !z.enabled {
		return nil
	}
	payload, _ := json.Marshal(map[string]any{"chat_id": chatID, "text": text})
	// Keep outbound delivery on the same Bot API host used to register the
	// webhook. This matches the current Bot Creator workflow endpoint.
	url := "https://bot-api.zapps.me/bot" + z.token + "/sendMessage"
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := z.client.Do(req)
		if err == nil {
			var result struct {
				OK          bool   `json:"ok"`
				Description string `json:"description"`
			}
			decodeErr := json.NewDecoder(resp.Body).Decode(&result)
			_ = resp.Body.Close()
			if resp.StatusCode < 300 && decodeErr == nil && result.OK {
				return nil
			}
			lastErr = fmt.Errorf("Zalo API status=%d description=%s", resp.StatusCode, result.Description)
		} else {
			lastErr = err
		}
		time.Sleep(time.Duration(attempt+1) * time.Second)
	}
	return lastErr
}

func (z *Zalo) WebhookHandler(secret string, acknowledge func(id, actor string) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Zalo verifies callback URLs before it has attached the configured
		// secret. A verification request receives a harmless 2xx response; only
		// a signed POST is decoded and allowed to affect alert state.
		if r.Method != http.MethodPost {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"message":"Success"}`))
			return
		}
		if secret == "" || r.Header.Get("X-Bot-Api-Secret-Token") != secret {
			// Do not expose whether the endpoint expects a secret. This also lets
			// the provider's unsigned verification POST complete safely.
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"message":"Success"}`))
			return
		}
		var body struct {
			EventName string `json:"event_name"`
			Message   struct {
				Text string `json:"text"`
				Chat struct {
					ID string `json:"id"`
				} `json:"chat"`
				From struct{ ID, DisplayName string } `json:"from"`
			} `json:"message"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		parts := strings.Fields(body.Message.Text)
		chatID := strings.TrimSpace(body.Message.Chat.ID)
		if chatID == "" {
			http.Error(w, "missing chat id", http.StatusBadRequest)
			return
		}
		if !z.allowed[chatID] {
			// Bootstrap has no recipient configured yet.  A valid, signed webhook
			// carrying /start is enough to disclose only the sender's own chat ID.
			if len(z.chatIDs) == 0 && len(parts) > 0 &&
				(strings.EqualFold(parts[0], "/start") || strings.EqualFold(parts[0], "start")) {
				msg := "Đã nhận lệnh khởi tạo. Chat ID của cuộc trò chuyện này: " + chatID +
					"\nCấu hình giá trị này vào ZALO_CHAT_IDS, rồi khởi động lại tracker."
				go func() { _ = z.SendText(context.Background(), chatID, msg) }()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"message":"Success"}`))
				return
			}
			// A non-empty pairing code permits a one-time, explicit group setup
			// without opening alert delivery to every chat that can find the bot.
			pairRequested := false
			for i := 0; i+1 < len(parts); i++ {
				if (strings.EqualFold(parts[i], "/pair") || strings.EqualFold(parts[i], "pair")) && parts[i+1] == z.pairingCode {
					pairRequested = true
					break
				}
			}
			if z.pairingCode != "" && pairRequested {
				msg := "Đã xác nhận ghép nhóm. Chat ID của nhóm này: " + chatID +
					"\nQuản trị viên hãy thêm ID này vào ZALO_CHAT_IDS rồi khởi động lại tracker."
				go func() { _ = z.SendText(context.Background(), chatID, msg) }()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"message":"Success"}`))
				return
			}
			http.Error(w, "chat not allowed", http.StatusForbidden)
			return
		}
		if len(parts) == 2 && strings.EqualFold(parts[0], "ACK") {
			actor := body.Message.From.DisplayName
			if actor == "" {
				actor = body.Message.From.ID
			}
			ok := acknowledge(parts[1], actor)
			msg := "Không tìm thấy alert đang mở: " + parts[1]
			if ok {
				msg = "Đã ACK " + parts[1]
			}
			go func() { _ = z.SendText(context.Background(), body.Message.Chat.ID, msg) }()
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"message":"Success"}`))
	})
}
