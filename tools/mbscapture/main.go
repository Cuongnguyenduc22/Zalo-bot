// Command mbscapture records raw MBS S24 stream frames for offline analysis.
//
// Every frame on a last-trade topic is written all day. Book frames are written only
// inside the -windows (by default the opening and closing auctions, with a margin),
// because the full book stream is too large to keep.
//
// Output: one line per frame, tab separated:
//
//	receive time (RFC 3339, ns)  topic  retained(0/1)  payload hex
//
// Lines starting with '#' are connection events. The login comes from the -env file
// (MBS_MQTT_USER / MBS_MQTT_PASS) or the environment; it is never written out.
package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
	symbolsPath := flag.String("symbols", "", "file with one symbol per line")
	outPath := flag.String("out", "mbs_capture.tsv", "output file (appended)")
	envPath := flag.String("env", ".env", "file with MBS_MQTT_USER / MBS_MQTT_PASS")
	broker := flag.String("broker", "wss://mkt-stream-web.mbs.com.vn/wss", "MQTT over WebSocket URL")
	windows := flag.String("windows", "08:55-09:20,14:25-14:50", "local ICT windows in which book frames are kept")
	until := flag.String("until", "15:00", "stop at this local ICT time")
	flag.Parse()

	loadEnv(*envPath)
	user, pass := os.Getenv("MBS_MQTT_USER"), os.Getenv("MBS_MQTT_PASS")
	if user == "" || pass == "" {
		fatal("no MBS login: set MBS_MQTT_USER / MBS_MQTT_PASS or pass -env")
	}
	symbols := readSymbols(*symbolsPath)
	if len(symbols) == 0 {
		fatal("no symbols")
	}
	wins := parseWindows(*windows)
	ict := time.FixedZone("ICT", 7*3600)
	stopAt := clockToday(*until, ict)

	f, err := os.OpenFile(*outPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		fatal(err.Error())
	}
	defer f.Close()
	var mu sync.Mutex
	w := bufio.NewWriterSize(f, 1<<20)
	write := func(line string) {
		mu.Lock()
		w.WriteString(line)
		mu.Unlock()
	}
	event := func(msg string) {
		write(fmt.Sprintf("# %s %s\n", time.Now().In(ict).Format(time.RFC3339Nano), msg))
		fmt.Println(time.Now().In(ict).Format("15:04:05"), msg)
	}
	go func() {
		for range time.Tick(time.Second) {
			mu.Lock()
			w.Flush()
			mu.Unlock()
		}
	}()

	var topics []string
	for _, s := range symbols {
		topics = append(topics, "mkt/quote/main/"+s, "mkt/lasttrade/main/"+s)
	}

	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	opts := mqtt.NewClientOptions()
	opts.AddBroker(*broker)
	opts.SetClientID(fmt.Sprintf("web_%x", rnd))
	opts.SetUsername(user)
	opts.SetPassword(pass)
	opts.SetProtocolVersion(4)
	opts.SetKeepAlive(30 * time.Second)
	opts.SetAutoReconnect(true)
	opts.SetMaxReconnectInterval(15 * time.Second)
	opts.SetHTTPHeaders(http.Header{
		"Origin":     []string{"https://mkt-stream-web.mbs.com.vn"},
		"User-Agent": []string{"Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/120.0.0.0 Safari/537.36"},
	})
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) { event("connection lost: " + err.Error()) })
	opts.SetDefaultPublishHandler(func(_ mqtt.Client, m mqtt.Message) {
		now := time.Now().In(ict)
		if !strings.HasPrefix(m.Topic(), "mkt/lasttrade/") && !inWindows(now, wins) {
			return
		}
		r := "0"
		if m.Retained() {
			r = "1"
		}
		write(now.Format(time.RFC3339Nano) + "\t" + m.Topic() + "\t" + r + "\t" + hex.EncodeToString(m.Payload()) + "\n")
	})
	opts.OnConnect = func(c mqtt.Client) {
		// Clean session: subscribe again after every (re)connect, in batches of 100.
		refused := 0
		for i := 0; i < len(topics); i += 100 {
			end := min(i+100, len(topics))
			filters := map[string]byte{}
			for _, t := range topics[i:end] {
				filters[t] = 0
			}
			tok := c.SubscribeMultiple(filters, nil)
			if tok.WaitTimeout(10*time.Second) && tok.Error() == nil {
				if st, ok := tok.(*mqtt.SubscribeToken); ok {
					for _, code := range st.Result() {
						if code >= 0x80 {
							refused++
						}
					}
				}
			} else {
				event(fmt.Sprintf("subscribe batch %d failed: %v", i/100, tok.Error()))
			}
			time.Sleep(150 * time.Millisecond)
		}
		event(fmt.Sprintf("connected; subscribed %d topics, %d refused", len(topics), refused))
	}

	client := mqtt.NewClient(opts)
	if tok := client.Connect(); tok.Wait() && tok.Error() != nil {
		fatal("connect: " + tok.Error().Error())
	}
	time.Sleep(time.Until(stopAt))
	event("stopping at " + *until)
	client.Disconnect(250)
	mu.Lock()
	w.Flush()
	mu.Unlock()
}

type window struct{ from, to int } // minutes after midnight, [from, to)

func parseWindows(s string) []window {
	var out []window
	for _, part := range strings.Split(s, ",") {
		a, b, ok := strings.Cut(strings.TrimSpace(part), "-")
		if !ok {
			fatal("bad window " + part)
		}
		out = append(out, window{minutes(a), minutes(b)})
	}
	return out
}

func minutes(hhmm string) int {
	var h, m int
	if _, err := fmt.Sscanf(strings.TrimSpace(hhmm), "%d:%d", &h, &m); err != nil {
		fatal("bad time " + hhmm)
	}
	return h*60 + m
}

func inWindows(t time.Time, ws []window) bool {
	m := t.Hour()*60 + t.Minute()
	for _, w := range ws {
		if m >= w.from && m < w.to {
			return true
		}
	}
	return false
}

func clockToday(hhmm string, loc *time.Location) time.Time {
	m := minutes(hhmm)
	n := time.Now().In(loc)
	return time.Date(n.Year(), n.Month(), n.Day(), m/60, m%60, 0, 0, loc)
}

func readSymbols(path string) []string {
	if path == "" {
		return nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		fatal(err.Error())
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if s := strings.TrimSpace(l); s != "" && !strings.HasPrefix(s, "#") {
			out = append(out, s)
		}
	}
	return out
}

// loadEnv sets KEY=VALUE lines from path without overriding the environment.
func loadEnv(path string) {
	b, err := os.ReadFile(path)
	if err != nil {
		return
	}
	for _, l := range strings.Split(strings.TrimPrefix(string(b), "\xef\xbb\xbf"), "\n") {
		l = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(l), "export "))
		if l == "" || strings.HasPrefix(l, "#") {
			continue
		}
		k, v, ok := strings.Cut(l, "=")
		if !ok {
			continue
		}
		k, v = strings.TrimSpace(k), strings.Trim(strings.TrimSpace(v), `"'`)
		if os.Getenv(k) == "" {
			os.Setenv(k, v)
		}
	}
}

func fatal(msg string) {
	fmt.Fprintln(os.Stderr, "mbscapture:", msg)
	os.Exit(1)
}
