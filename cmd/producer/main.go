package main

import (
	pb "gopherq/api/proto"
	"gopherq/internal/infra/broker"
	jobgrpc "gopherq/internal/infra/grpc"
	"log"
	"net"

	"google.golang.org/grpc"
)

const (
	RabbitMQURL = "amqp://user:password@localhost:5672/"
	GRPC_PORT   = ":50051"
)

func main() {
	log.Println("--- Khởi động GopherQueue Producer (gRPC) ---")

	rb, err := broker.ConnectRabbitMQ(RabbitMQURL)
	if err != nil {
		log.Fatalf("Không thể kết nối RabbitMQ: %v", err)
	}
	defer rb.Connection.Close()

	if err := rb.DeclareTopology(); err != nil {
        log.Fatalf("Không thể khai báo Topology: %v", err)
    }

	lis, err := net.Listen("tcp", GRPC_PORT)
	if err != nil {
        log.Fatalf("Không thể lắng nghe cổng %s: %v", GRPC_PORT, err)
    }

	s := grpc.NewServer()
	jobServer := &jobgrpc.JobServer{Broker: rb}
	pb.RegisterJobSubmitterServer(s, jobServer)

	log.Printf("gRPC server đang lắng nghe tại cổng %s", GRPC_PORT)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("Lỗi khi phục vụ gRPC server: %v", err)
	}

}