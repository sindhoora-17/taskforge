package job

import "time"

type Worker struct {
	ID string `json:"id"`
	Capacity int `json:"capacity"`
	Active int `json:"active"`
	State string `json:"state"`
	StartedAt time.Time `json:"started_at"`
	LastSeen time.Time `json:"last_seen"`
}

type DeadLetter struct {
	Summary
	Error *string `json:"error,omitempty"`
	Delivery string `json:"delivery"`
	PublishedAt *time.Time `json:"published_at,omitempty"`
	RedriveID *string `json:"redrive_id,omitempty"`
}

type DeadLetterPage struct {
	Items []DeadLetter `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}
