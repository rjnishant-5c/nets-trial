package shared

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	defaultNATSURL  = "nats://nats:4222"
	connectAttempts = 30
	connectInterval = time.Second
)

func Connect(serviceName string) (*nats.Conn, error) {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = defaultNATSURL
	}

	var (
		nc  *nats.Conn
		err error
	)
	for i := 1; i <= connectAttempts; i++ {
		nc, err = nats.Connect(url, nats.Name(serviceName))
		if err == nil {
			Logf(serviceName, "", "", "connected to %s", url)
			return nc, nil
		}
		Logf(serviceName, "", "", "connect attempt %d/%d failed: %v", i, connectAttempts, err)
		time.Sleep(connectInterval)
	}
	return nil, fmt.Errorf("nats connect: exhausted %d attempts: %w", connectAttempts, err)
}

func MustConnect(serviceName string) *nats.Conn {
	nc, err := Connect(serviceName)
	if err != nil {
		log.Fatalf("%s | fatal: %v", serviceName, err)
	}
	return nc
}

// EnsureOrdersStream idempotently creates or updates the ORDERS JetStream
// stream. CreateOrUpdateStream is safe to call concurrently from multiple
// services on startup; the JetStream server resolves the conflict server-side.
func EnsureOrdersStream(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	return js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:        StreamName,
		Subjects:    []string{StreamSubjects},
		Description: "Order lifecycle events captured for durable replay",
		Retention:   jetstream.LimitsPolicy,
		Storage:     jetstream.FileStorage,
		MaxMsgs:     10000,
	})
}

// Logf emits a consistent log line so every service shares the same shape:
//
//	<service> | <subject> | <order-id> | <message>
//
// Empty subject / orderID fields render as "-" so the columns stay aligned and
// scanning the combined `docker compose logs -f` output is uniform.
func Logf(service, subject, orderID, format string, args ...any) {
	if subject == "" {
		subject = "-"
	}
	if orderID == "" {
		orderID = "-"
	}
	msg := fmt.Sprintf(format, args...)
	log.Printf("%s | %s | %s | %s", service, subject, orderID, msg)
}
