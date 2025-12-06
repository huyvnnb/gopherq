package grpc

import (
	"context"
	pb "gopherq/api/proto"
	"gopherq/internal/core/domain"
	"gopherq/internal/infra/broker"
	"log"
	"time"

	"github.com/google/uuid"
)

type JobServer struct {
	pb.UnimplementedJobSubmitterServer
	Broker *broker.RabbitMQBroker
}

func (s *JobServer) SubmitJob(ctx context.Context, req *pb.SubmitJobRequest) (*pb.SubmitJobResponse, error) {
	newJob := domain.Job{
		ID: uuid.New().String(),
		Type: domain.JobType(req.JobType),
		Payload: req.Payload,
		Priority: int(req.Priority),
		RetryCount: 0,
		CreatedAt: time.Now(),
	}

	if err := s.Broker.PublishJob(newJob); err != nil {
		log.Printf("Lỗi đẩy Job qua gRPC: %v", err)
		return &pb.SubmitJobResponse{
			JobId: newJob.ID,
			StatusMessage: "Failed to submit job to queue",
		}, err
	}

	log.Printf("Job ID %s được gửi qua gRPC thành công.", newJob.ID)
	return &pb.SubmitJobResponse{
		JobId: newJob.ID,
		StatusMessage: "Job submitted successfully via gRPC",
	}, nil
}