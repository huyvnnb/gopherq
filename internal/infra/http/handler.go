package http

import (
	"gopherq/internal/core/domain"
	"gopherq/internal/infra/broker"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

type JobSubmissionRequest struct {
	Type domain.JobType `json:"type" binding:"required"`
	Payload []byte `json:"payload" bindding:"required"`
	Priority int `json:"priority" default:"0"`
}

type JobHandler struct {
	Broker *broker.RabbitMQBroker
}

func (h *JobHandler) SubmitJob(c *gin.Context) {
	var req JobSubmissionRequest

	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	newJob := domain.Job {
		ID: 		uuid.New().String(),
		Type: 		req.Type,
		Payload: 	req.Payload,
		Priority: 	req.Priority,
		RetryCount: 0,
		CreatedAt: 	time.Now(),
	}

	if err := h.Broker.PublishJob(newJob); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to submit job to queue"})
		return
	}

	c.JSON(http.StatusAccepted,gin.H{
			"message": "Job submitted successfully",
			"job_id":  newJob.ID,
	})
}