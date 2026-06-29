package main

import (
	"context"
	"encoding/json"
	"os/signal"
	"syscall"

	"github.com/nats-io/nats.go"

	"github.com/nishant/nats-trial/shared"
)

const serviceName = "email-sender"

func main() {
	nc := shared.MustConnect(serviceName)
	defer nc.Drain()

	sub, err := nc.Subscribe(shared.SubjectPaid, handle)
	if err != nil {
		shared.Logf(serviceName, "", "", "fatal: subscribe: %v", err)
		return
	}
	defer sub.Unsubscribe()
	shared.Logf(serviceName, shared.SubjectPaid, "", "subscribed (subject route)")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	shared.Logf(serviceName, "", "", "shutdown")
}

func handle(msg *nats.Msg) {
	var o shared.Order
	if err := json.Unmarshal(msg.Data, &o); err != nil {
		shared.Logf(serviceName, msg.Subject, "", "decode failed: %v", err)
		return
	}
	shared.Logf(serviceName, msg.Subject, o.ID, "sending receipt to customer %s", o.CustomerID)
}
