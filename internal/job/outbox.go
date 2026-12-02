package job

// OutboxEvent identifies a durable delivery intent. ID is stable across
// publication retries, including a crash after Redis accepts the event.
type OutboxEvent struct {
	ID int64
	Type string
	Attempt int
	OriginalMessageID string
	Error string
	Job Job
}
