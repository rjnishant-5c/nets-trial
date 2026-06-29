package main

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nuid"

	"github.com/nishant/nats-trial/shared"
)

const (
	serviceName     = "producer"
	newOrderEvery   = 500 * time.Millisecond
	stageDelayMin   = 800 * time.Millisecond
	stageDelayMax   = 1800 * time.Millisecond
	cancelRate      = 0.20
	streamSetupCtxS = 5 * time.Second
)

var sampleItems = []string{
	"book", "lamp", "headphones", "mug", "notebook",
	"keyboard", "monitor", "chair", "plant", "candle",
}

func main() {
	nc := shared.MustConnect(serviceName)
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		shared.Logf(serviceName, "", "", "fatal: jetstream context: %v", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithTimeout(context.Background(), streamSetupCtxS)
	if _, err := shared.EnsureOrdersStream(ctx, js); err != nil {
		cancel()
		shared.Logf(serviceName, "", "", "fatal: ensure stream: %v", err)
		os.Exit(1)
	}
	cancel()
	shared.Logf(serviceName, "", "", "stream %q ready", shared.StreamName)

	stopCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	ticker := time.NewTicker(newOrderEvery)
	defer ticker.Stop()

	for {
		select {
		case <-stopCtx.Done():
			shared.Logf(serviceName, "", "", "shutdown signal received, draining")
			return
		case <-ticker.C:
			go runOrder(stopCtx, nc, generateOrder())
		}
	}
}

// runOrder publishes the lifecycle for a single order. Each publish goes only
// to Core NATS — the ORDERS JetStream stream's subject filter captures every
// publish automatically, so there is no separate js.Publish call (which would
// produce duplicate stream entries).
func runOrder(ctx context.Context, nc *nats.Conn, o shared.Order) {
	if err := publish(nc, shared.StageCreated, o); err != nil {
		shared.Logf(serviceName, shared.SubjectCreated, o.ID, "publish failed: %v", err)
		return
	}

	if !sleep(ctx, randDelay()) {
		return
	}

	for _, stage := range pickLifecycle() {
		if err := publish(nc, stage, o); err != nil {
			shared.Logf(serviceName, shared.SubjectFor(stage), o.ID, "publish failed: %v", err)
			return
		}
		if !sleep(ctx, randDelay()) {
			return
		}
	}
}

func publish(nc *nats.Conn, stage shared.OrderStage, o shared.Order) error {
	subject := shared.SubjectFor(stage)
	payload, err := json.Marshal(o)
	if err != nil {
		return err
	}
	if err := nc.Publish(subject, payload); err != nil {
		return err
	}
	shared.Logf(serviceName, subject, o.ID, "published")
	return nil
}

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func generateOrder() shared.Order {
	n := 1 + rand.IntN(3)
	items := make([]string, n)
	for i := range items {
		items[i] = sampleItems[rand.IntN(len(sampleItems))]
	}
	return shared.Order{
		ID:          nuid.Next()[:10],
		CustomerID:  "c-" + nuid.Next()[:6],
		AmountCents: 500 + rand.IntN(50_000),
		Items:       items,
	}
}

// pickLifecycle returns the stages that follow the initial 'created' event.
// 80% of orders go paid -> shipped; 20% are cancelled. Tested for distribution
// in main_test.go.
func pickLifecycle() []shared.OrderStage {
	if rand.Float64() < cancelRate {
		return []shared.OrderStage{shared.StageCancelled}
	}
	return []shared.OrderStage{shared.StagePaid, shared.StageShipped}
}

func randDelay() time.Duration {
	span := stageDelayMax - stageDelayMin
	return stageDelayMin + time.Duration(rand.Int64N(int64(span)))
}
