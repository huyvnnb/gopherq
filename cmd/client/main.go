package main

import (
	"context"
	pb "gopherq/api/proto"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	ProducerAddress = "localhost:50051"
)

func main() {
	log.Println("--- GopherQueue Client: Bắt đầu gửi Job ---")

	conn, err := grpc.NewClient(ProducerAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Không thể kết nối gRPC server: %v", err)
	}
	defer conn.Close()

	client := pb.NewJobSubmitterClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	testPayload := []byte(`{"user_id": 101, "email": "test@example.com"}`)
	request := &pb.SubmitJobRequest{
		JobType: "SEND_MAIL",
		Payload: testPayload,
		Priority: 5,
	}

	response, err := client.SubmitJob(ctx, request)
	if err != nil {
		log.Fatalf("Lỗi RPC SubmitJob: %v", err)
	}

	log.Printf("Job gửi thành công!")
	log.Printf("Job ID: %s", response.GetJobId())
	log.Printf("Status: %s", response.GetStatusMessage())
}