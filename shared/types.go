package shared

type OrderStage string

const (
	StageCreated   OrderStage = "created"
	StagePaid      OrderStage = "paid"
	StageShipped   OrderStage = "shipped"
	StageCancelled OrderStage = "cancelled"
)

const (
	SubjectCreated   = "orders.created"
	SubjectPaid      = "orders.paid"
	SubjectShipped   = "orders.shipped"
	SubjectCancelled = "orders.cancelled"
	SubjectAll       = "orders.>"
)

const (
	StreamName     = "ORDERS"
	StreamSubjects = "orders.>"

	AnalyticsQueueGroup = "analytics-workers"
	AuditDurableName    = "audit-worker"
)

type Order struct {
	ID          string   `json:"id"`
	CustomerID  string   `json:"customer_id"`
	AmountCents int      `json:"amount_cents"`
	Items       []string `json:"items"`
}

// SubjectFor maps a lifecycle stage to its NATS subject. Producer publishes
// the same Order payload to whichever subject the current stage names; the
// JetStream ORDERS stream is configured with subject filter "orders.>" so it
// captures every Core publish automatically — no separate js.Publish needed.
func SubjectFor(stage OrderStage) string {
	switch stage {
	case StageCreated:
		return SubjectCreated
	case StagePaid:
		return SubjectPaid
	case StageShipped:
		return SubjectShipped
	case StageCancelled:
		return SubjectCancelled
	}
	return ""
}
