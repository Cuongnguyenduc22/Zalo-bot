package notifier

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"cw_board_iv_prod/alerts"
)

func sampleAlert(i int, kind alerts.EventKind) alerts.Alert {
	return alerts.Alert{
		ID: fmt.Sprintf("ALT-20261201-%04d", i), Kind: kind, Severity: alerts.SeverityWarning,
		Rule: "SPREAD_HIGH", Symbol: fmt.Sprintf("CSYM%04d", i), OccurredAt: time.Now(),
	}
}

func TestFormatBatchKeepsSmallBatchesIndividual(t *testing.T) {
	var batch []alerts.Alert
	for i := 0; i < burstThreshold; i++ {
		batch = append(batch, sampleAlert(i, alerts.EventFiring))
	}
	if got := FormatBatch(batch); len(got) != burstThreshold {
		t.Fatalf("expected %d individual messages, got %d", burstThreshold, len(got))
	}
}

func TestFormatBatchCollapsesABurstIntoOneSummary(t *testing.T) {
	var batch []alerts.Alert
	for i := 0; i < 40; i++ {
		kind := alerts.EventResolved
		if i%2 == 0 {
			kind = alerts.EventFiring
		}
		batch = append(batch, sampleAlert(i, kind))
	}
	got := FormatBatch(batch)
	if len(got) != 1 {
		t.Fatalf("a burst must become one message, got %d", len(got))
	}
	msg := got[0]
	for _, want := range []string{"40 thay đổi", "FIRING SPREAD_HIGH: 20", "RESOLVED SPREAD_HIGH: 20", "ALT-20261201-0000", "alerts.csv"} {
		if !strings.Contains(msg, want) {
			t.Errorf("summary is missing %q:\n%s", want, msg)
		}
	}
	// 20 FIRING alerts but only the first summaryListMax are listed.
	if strings.Count(msg, "| ALT-") != summaryListMax || !strings.Contains(msg, "…") {
		t.Errorf("expected %d listed IDs followed by an ellipsis:\n%s", summaryListMax, msg)
	}
	// RESOLVED events need no ACK, so their IDs are not listed.
	if strings.Contains(msg, "ALT-20261201-0001") {
		t.Errorf("resolved alert IDs must not be listed:\n%s", msg)
	}
}
