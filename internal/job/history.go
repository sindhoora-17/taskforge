package job

import "time"

type Summary struct {
	ID string `json:"id"`
	Type string `json:"type"`
	Status Status `json:"status"`
	Attempts int `json:"attempts"`
	MaxAttempts int `json:"max_attempts"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type Event struct {
	ID int64 `json:"id"`
	Status Status `json:"status"`
	Attempt int `json:"attempt"`
	OccurredAt time.Time `json:"occurred_at"`
	Error *string `json:"error,omitempty"`
	NextAttemptAt *time.Time `json:"next_attempt_at,omitempty"`
}

type HistoryFilter struct {
	Status string
	Search string
	Limit int
	BeforeTime *time.Time
	BeforeID string
}

type HistoryPage struct {
	Items []Summary `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}
