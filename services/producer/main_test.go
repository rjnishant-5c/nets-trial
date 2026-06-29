package main

import (
	"testing"

	"github.com/nishant/nats-trial/shared"
)

func TestGenerateOrder(t *testing.T) {
	for i := 0; i < 100; i++ {
		o := generateOrder()
		if o.ID == "" {
			t.Fatalf("generateOrder returned empty ID")
		}
		if o.CustomerID == "" {
			t.Fatalf("generateOrder returned empty CustomerID")
		}
		if o.AmountCents <= 0 {
			t.Fatalf("generateOrder returned non-positive AmountCents: %d", o.AmountCents)
		}
		if len(o.Items) == 0 {
			t.Fatalf("generateOrder returned no items")
		}
	}
}

func TestPickLifecycleDistribution(t *testing.T) {
	const trials = 5000
	var paidShipped, cancelled int

	for i := 0; i < trials; i++ {
		stages := pickLifecycle()
		switch {
		case len(stages) == 2 && stages[0] == shared.StagePaid && stages[1] == shared.StageShipped:
			paidShipped++
		case len(stages) == 1 && stages[0] == shared.StageCancelled:
			cancelled++
		default:
			t.Fatalf("unexpected lifecycle: %v", stages)
		}
	}

	cancelledRate := float64(cancelled) / float64(trials)
	if cancelledRate < 0.15 || cancelledRate > 0.25 {
		t.Errorf("cancelled rate %.3f not in [0.15, 0.25] (expected ~0.20)", cancelledRate)
	}
	t.Logf("paid->shipped: %d, cancelled: %d (cancel rate %.3f)", paidShipped, cancelled, cancelledRate)
}

func TestSubjectFor(t *testing.T) {
	cases := []struct {
		stage shared.OrderStage
		want  string
	}{
		{shared.StageCreated, shared.SubjectCreated},
		{shared.StagePaid, shared.SubjectPaid},
		{shared.StageShipped, shared.SubjectShipped},
		{shared.StageCancelled, shared.SubjectCancelled},
	}
	for _, c := range cases {
		if got := shared.SubjectFor(c.stage); got != c.want {
			t.Errorf("SubjectFor(%q) = %q, want %q", c.stage, got, c.want)
		}
	}
}
