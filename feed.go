package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	"cw_board_iv_prod/dnse"
	"cw_board_iv_prod/domain"
	"cw_board_iv_prod/mbs"
	"cw_board_iv_prod/scanner"
	"cw_board_iv_prod/telemetry"
)

// Supported values of the `feed` setting.
const (
	feedDNSE = "dnse"
	feedMBS  = "mbs"
)

// normalizeFeed maps the setting to a known feed name ("" means the default).
func normalizeFeed(s string) (string, error) {
	switch f := strings.ToLower(strings.TrimSpace(s)); f {
	case "", feedDNSE:
		return feedDNSE, nil
	case feedMBS:
		return feedMBS, nil
	default:
		return "", fmt.Errorf("unknown feed %q (use %q or %q)", s, feedDNSE, feedMBS)
	}
}

// feedExchange is the Exchange label put on quotes before the first frame arrives.
func feedExchange(feed string) string {
	if feed == feedMBS {
		return mbs.Exchange
	}
	return "DNSE"
}

// marketStream is what the supervisor needs from a market-data client.
type marketStream interface {
	StartMarketData(symbols []string, onQuote func(string, domain.Quote)) error
	Close()
	IsHealthy() bool
	LastMessageAt() time.Time
	ConnectedAt() time.Time
	SubscribedOK() bool
}

// feed is one configured market-data source.
type feed struct {
	name   string // "dnse" or "mbs"
	label  string // for logs and events
	stream marketStream
	// distrustUntilReady: the alert engine treats the feed as down from the moment a
	// connection attempt starts until the stream reports ready. MBS needs it because
	// it is seeded from a snapshot after connecting; DNSE replays its last values
	// itself and keeps its existing behaviour.
	distrustUntilReady bool
}

// newFeed builds the client for the configured feed and hooks its lifecycle to the
// alert engine.
func newFeed(name string, cfg *scanner.Config, state *BoardState) (*feed, error) {
	name, err := normalizeFeed(name)
	if err != nil {
		return nil, err
	}
	// The alerted warrants and their underlyings are subscribed first.
	var priority []string
	for sym, und := range cfg.UserRefTickers {
		priority = append(priority, sym, und)
	}
	feedUp := func() {
		if state.AlertEngine != nil {
			state.AlertEngine.FeedUp(time.Now())
		}
	}
	feedDown := func() {
		if state.AlertEngine != nil {
			state.AlertEngine.FeedDown(time.Now())
		}
	}

	switch name {
	case feedMBS:
		user, pass := os.Getenv("MBS_MQTT_USER"), os.Getenv("MBS_MQTT_PASS")
		if user == "" || pass == "" {
			return nil, mbs.ErrNoCredentials
		}
		c := mbs.NewClient(os.Getenv("MBS_MQTT_URL"), mbs.NewSnapshotClient(os.Getenv("MBS_SNAPSHOT_URL")))
		c.Username, c.Password = user, pass
		c.PrioritySymbols = priority
		// MBS must not call FeedUp on connect: the books held from before a drop may
		// be wrong until the snapshot has been applied.
		c.OnReady = func(epoch uint64) {
			state.AddEvent(fmt.Sprintf("MBS ready (epoch %d): subscribed and seeded", epoch))
			feedUp()
		}
		c.OnDisconnected = func(err error) {
			state.AddEvent(fmt.Sprintf("MBS connection lost: %v", err))
			feedDown()
		}
		return &feed{name: feedMBS, label: "MBS", stream: c, distrustUntilReady: true}, nil

	default:
		brokerURL := os.Getenv("DNSE_MDDS_URL")
		if brokerURL == "" {
			brokerURL = "wss://datafeed-krx.dnse.com.vn/wss"
		}
		c := dnse.NewDNSEMddsStreamClient(brokerURL)
		c.SubscribeOddLot = false
		c.SubscribePostClosing = false
		c.SubscribeSecDef = false
		c.PrioritySymbols = priority
		c.OnConnected = func(epoch uint64) {
			state.AddEvent(fmt.Sprintf("MDDS connected (epoch %d)", epoch))
			feedUp()
		}
		c.OnDisconnected = func(err error) {
			state.AddEvent(fmt.Sprintf("MDDS connection lost: %v", err))
			feedDown()
		}
		return &feed{name: feedDNSE, label: "DNSE", stream: c}, nil
	}
}

// superviseFeed runs the stream forever. paho owns short reconnects. The loop polls
// the real socket state (not paho's IsConnected, which stays true while it retries)
// and rebuilds the client only when it has been down too long, is silent, or did not
// finish subscribing.
func superviseFeed(f *feed, state *BoardState, symbols []string) {
	logger := telemetry.GetSystemLogger()
	component := f.label + "-Stream"
	backoff := 1 * time.Second
	for {
		logger.Info(component, "Connecting to stream...")
		if f.distrustUntilReady && state.AlertEngine != nil {
			state.AlertEngine.FeedDown(time.Now())
		}
		err := f.stream.StartMarketData(symbols, func(symbol string, quote domain.Quote) {
			state.OnQuote(symbol, quote)
		})
		if err != nil {
			logger.Warn(component, fmt.Sprintf("Stream error: %v. Reconnecting in %s...", err, backoff))
			if state.AlertEngine != nil {
				state.AlertEngine.FeedDown(time.Now())
			}
			time.Sleep(backoff)
			backoff *= 2
			if backoff > 60*time.Second {
				backoff = 60 * time.Second
			}
			continue
		}
		backoff = 1 * time.Second

		var downSince time.Time
		for {
			time.Sleep(streamPollInterval)
			now := time.Now()
			healthy := f.stream.IsHealthy()
			if healthy {
				downSince = time.Time{}
			} else if downSince.IsZero() {
				downSince = now
			}
			if reason := streamFault(now, isTradingHours(), healthy, downSince, f.stream.LastMessageAt(), f.stream.ConnectedAt(), f.stream.SubscribedOK()); reason != "" {
				logger.Warn(component, "Stream unusable ("+reason+"). Rebuilding the connection...")
				state.AddEvent(f.label + " stream rebuilt: " + reason)
				if state.AlertEngine != nil {
					state.AlertEngine.FeedDown(now)
				}
				break
			}
		}
		f.stream.Close()
	}
}
