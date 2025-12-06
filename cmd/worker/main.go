package main

import (
	"gopherq/internal/infra/broker"
	"gopherq/internal/infra/workerpool"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const (
	RabbitMQURL   = "amqp://user:password@localhost:5672"
	MaxWorkerJobs = 5
)

func DemoJobProcessor(payload []byte) error {
	time.Sleep(5 * time.Second)
	log.Printf("Xử lý Payload thành công: %s", string(payload))
	return nil
}

func main() {
	log.Println("--- Khởi động GopherQueue Worker ---")
	rb, err := broker.ConnectRabbitMQ(RabbitMQURL)

	if err != nil {
		log.Fatalf("Không thể kết nối RabbitMQ: %v", err)
	}

	if err := rb.DeclareTopology(); err != nil {
		log.Fatalf("Không thể khai báo Topology: %v", err)
	}

	wp := workerpool.NewWorkerPool(rb, MaxWorkerJobs, DemoJobProcessor)
	if err := wp.StartConsuming(); err != nil {
		log.Fatalf("Không thể bắt đầu tiêu thụ: %v", err)
	}

	stopCh := make(chan os.Signal, 1)
	signal.Notify(stopCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <- stopCh
	log.Printf("Nhận tín hiệu dừng: %v", sig)

	wp.ShutDown()
	log.Println("GopherQueue Worker đã tắt an toàn.")
}