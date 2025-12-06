package domain

import (
	"time"
)

// Declare enum
type JobType string

const (
	JobTypeEmail JobType = "SEND_EMAIL"
	JobTypeReport JobType = "GENERATE_REPORT"
	JobTypeImage JobType = "PROCESS_IMAGE"
)

type Job struct {
	ID string `json:"id"`
	Type 		JobType 	`json:"type"`
	Payload 	[]byte 		`json:"payload"`
	Priority 	int 		`json:"priority"`
	RetryCount 	int 		`json:"retry_count"`
	CreatedAt 	time.Time 	`json:"created_at"`
}