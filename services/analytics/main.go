package main

import (
	"context"
	"encoding/json"
	"os"
	"os/signal"
	"syscall"

	"github.com/nats-io/nats.go"

	"github.com/nishant/nats-trial/shared"
)

const serviceName = "analytics"

func main() {
	nc := shared.MustConnect(serviceName)
	defer nc.Drain()

	host := hostname()

	sub, err := nc.QueueSubscribe(shared.SubjectAll, shared.AnalyticsQueueGroup, func(msg *nats.Msg) {
		handle(host, msg)
	})
	if err != nil {
		shared.Logf(serviceName, "", "", "fatal: queue subscribe: %v", err)
		return
	}
	defer sub.Unsubscribe()
	shared.Logf(serviceName, shared.SubjectAll, "", "subscribed via queue group %q on replica %s",
		shared.AnalyticsQueueGroup, host)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	shared.Logf(serviceName, "", "", "shutdown")
}

func handle(host string, msg *nats.Msg) {
	var o shared.Order
	if err := json.Unmarshal(msg.Data, &o); err != nil {
		shared.Logf(serviceName, msg.Subject, "", "decode failed: %v", err)
		return
	}
	shared.Logf(serviceName, msg.Subject, o.ID, "processed by %s", host)
}

// hostname reads the container hostname via os.Hostname() (gethostname(2)),
// which Docker reliably sets to the container ID. Reading the HOSTNAME env
// var is not equivalent — HOSTNAME is a shell builtin that isn't exported to
// processes started directly from an ENTRYPOINT.
func hostname() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "unknown"
	}
	return h
}
