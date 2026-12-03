package mbs

import (
	"os"
	"testing"
	"time"
)

// TestLiveBroker connects to the real MBS broker and snapshot endpoint. It is off by
// default; run it with MBS_LIVE=1 and MBS_MQTT_USER / MBS_MQTT_PASS set:
//
//	MBS_LIVE=1 go test ./mbs -run TestLiveBroker -v
//
// It proves the whole path (login, batched subscribe, SUBACK, snapshot seed, ready)
// against production. It does not need the market to be open.
func TestLiveBroker(t *testing.T) {
	if os.Getenv("MBS_LIVE") != "1" {
		t.Skip("set MBS_LIVE=1 to run against the live broker")
	}
	user, pass := os.Getenv("MBS_MQTT_USER"), os.Getenv("MBS_MQTT_PASS")
	if user == "" || pass == "" {
		t.Skip("MBS_MQTT_USER / MBS_MQTT_PASS not set")
	}

	symbols := []string{"CACB2616", "CHDB2610", "CHPG2629", "CLPB2607", "CMWG2621", "CSHB2615", "CSTB2624",
		"CTCB2615", "CTPB2609", "CVIB2606", "CVIC2607", "CVPB2619", "CVHM2615",
		"ACB", "HDB", "HPG", "LPB", "MWG", "SHB", "STB", "TCB", "TPB", "VIB", "VIC", "VPB", "VHM"}

	out := &sink{}
	ready := make(chan uint64, 4)
	c := NewClient(os.Getenv("MBS_MQTT_URL"), NewSnapshotClient(os.Getenv("MBS_SNAPSHOT_URL")))
	c.Username, c.Password = user, pass
	c.OnReady = func(epoch uint64) { ready <- epoch }
	defer c.Close()

	started := time.Now()
	if err := c.StartMarketData(symbols, out.add); err != nil {
		t.Fatal(err)
	}
	select {
	case epoch := <-ready:
		t.Logf("ready (epoch %d) after %v", epoch, time.Since(started).Round(time.Millisecond))
	case <-time.After(60 * time.Second):
		t.Fatal("not ready within 60 s")
	}
	if !c.SubscribedOK() || !c.IsHealthy() {
		t.Fatal("ready but not subscribed or not healthy")
	}

	withBounds, withBook, withLast := 0, 0, 0
	for _, q := range out.all() {
		if q.RawChannel != ChannelSnapshot {
			continue
		}
		if !q.Ceiling.IsZero() && !q.Floor.IsZero() && !q.RefPrice.IsZero() {
			withBounds++
			if q.Floor.GreaterThan(q.RefPrice) || q.RefPrice.GreaterThan(q.Ceiling) {
				t.Errorf("%s: floor %s ref %s ceiling %s out of order", q.Symbol, q.Floor, q.RefPrice, q.Ceiling)
			}
		}
		if q.HasDepth {
			withBook++
			if !q.BestBid.IsZero() && !q.BestAsk.IsZero() && q.BestBid.GreaterThanOrEqual(q.BestAsk) {
				t.Errorf("%s: crossed book %s / %s", q.Symbol, q.BestBid, q.BestAsk)
			}
		}
		if !q.LastPrice.IsZero() {
			withLast++
		}
	}
	t.Logf("seed: %d symbols with bounds, %d with a book, %d with a trade today (of %d)", withBounds, withBook, withLast, len(symbols))
	if withBounds < len(symbols)/2 {
		t.Fatalf("only %d of %d symbols got session bounds from the snapshot", withBounds, len(symbols))
	}
}
