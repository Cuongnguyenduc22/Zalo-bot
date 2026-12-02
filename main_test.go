package main

import (
	"testing"
	"time"

	"cw_board_iv_prod/domain"
)

func TestIsStaleReplay(t *testing.T) {
	ict := ictLocation()
	now := time.Date(2026, 12, 1, 13, 38, 5, 0, ict)
	yesterday := time.Date(2026, 11, 30, 14, 45, 5, 0, ict)
	today := time.Date(2026, 12, 1, 13, 30, 0, 0, ict)

	cases := []struct {
		name string
		q    domain.Quote
		want bool
	}{
		{"retained tick from an earlier day", domain.Quote{Retained: true, RawChannel: "mdds_trade", Timestamp: yesterday}, true},
		{"retained tick from today is a real price", domain.Quote{Retained: true, RawChannel: "mdds_trade", Timestamp: today}, false},
		{"live tick with an old timestamp is not a replay", domain.Quote{Retained: false, RawChannel: "mdds_trade", Timestamp: yesterday}, false},
		{"retained book is accepted", domain.Quote{Retained: true, RawChannel: "mdds_topprice", Timestamp: yesterday}, false},
		{"retained tick without exchange time is kept", domain.Quote{Retained: true, RawChannel: "mdds_trade"}, false},
	}
	for _, tc := range cases {
		if got := isStaleReplay(tc.q, now); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestStreamFault(t *testing.T) {
	now := time.Date(2026, 12, 1, 13, 40, 0, 0, time.UTC)
	ago := func(d time.Duration) time.Time { return now.Add(-d) }

	cases := []struct {
		name         string
		trading      bool
		healthy      bool
		downSince    time.Time
		lastMsg      time.Time
		connectedAt  time.Time
		subscribedOK bool
		wantFault    bool
	}{
		{"short drop is left to paho", true, false, ago(20 * time.Second), ago(25 * time.Second), ago(time.Hour), true, false},
		{"long drop rebuilds the client", true, false, ago(95 * time.Second), ago(100 * time.Second), ago(time.Hour), true, true},
		{"healthy with fresh data", true, true, time.Time{}, ago(2 * time.Second), ago(time.Hour), true, false},
		{"open socket but silent in trading hours", true, true, time.Time{}, ago(2 * time.Minute), ago(time.Hour), true, true},
		{"silence outside trading hours is normal", false, true, time.Time{}, ago(2 * time.Minute), ago(time.Hour), true, false},
		{"silence is measured from the connect, not an old message", true, true, time.Time{}, ago(10 * time.Minute), ago(20 * time.Second), true, false},
		{"incomplete subscribe is not tolerated for long", true, true, time.Time{}, ago(time.Second), ago(50 * time.Second), false, true},
		{"subscribe still in progress", true, true, time.Time{}, ago(time.Second), ago(10 * time.Second), false, false},
	}
	for _, tc := range cases {
		got := streamFault(now, tc.trading, tc.healthy, tc.downSince, tc.lastMsg, tc.connectedAt, tc.subscribedOK)
		if (got != "") != tc.wantFault {
			t.Errorf("%s: fault=%q, wantFault=%v", tc.name, got, tc.wantFault)
		}
	}
}
