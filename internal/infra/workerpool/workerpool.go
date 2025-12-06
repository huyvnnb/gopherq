package workerpool

import (
	"encoding/json"
	"gopherq/internal/core/domain"
	"gopherq/internal/infra/broker"
	"log"
	"sync"

	amqp "github.com/rabbitmq/amqp091-go"
)

type WorkerPool struct {
	Broker 				*broker.RabbitMQBroker
	MaxConcurrentJobs 	int
	JobProcessor 		func([]byte) error
	Semaphore 			chan struct{}
	Wg 					sync.WaitGroup
	StopConsumeChannel 	chan struct{}
}

type DeliveryAcker interface {
	Ack(multiple bool) error
	Nack(multiple bool, requeue bool) error
}

func NewWorkerPool (b *broker.RabbitMQBroker, maxJobs int, processor func([]byte) error) *WorkerPool {
	return &WorkerPool{
		Broker: b,
		MaxConcurrentJobs: maxJobs,
		JobProcessor: processor,
		Semaphore: make(chan struct{}, maxJobs),
		StopConsumeChannel: make(chan struct{}),
	}
}

func (wp *WorkerPool) StartConsuming() error {
	ch := wp.Broker.Channel
	err := ch.Qos(
		wp.MaxConcurrentJobs,
		0,
		false,
	)
	if err != nil {
		return err
	}

	msgs, err := ch.Consume(
		broker.JobQueue,
		"",
		false,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}
	log.Printf("Bắt đầu lắng nghe Queue '%s'. Worker Pool size: %d", broker.JobQueue, wp.MaxConcurrentJobs)
	
	go func () {
		for {
			select {
			case d, ok := <-msgs:
				if !ok {
					log.Println("Kênh tin nhắn đã đóng. Ngừng tiêu thụ.")
					return
				}
				go wp.HandleDelivery(d)
			case <- wp.StopConsumeChannel:
				log.Println("Nhận tín hiệu dừng tiêu thụ. Đang chờ các Job hoàn tất...")
				return
			}
		}
	}()
	
	return nil
}

func (wp *WorkerPool) HandleDelivery(d amqp.Delivery) {
	wp.Semaphore <- struct{}{}

	wp.Wg.Add(1)

	defer func(){
		<-wp.Semaphore
		wp.Wg.Done()
	}()

	log.Printf("Nhận Job [%s] - Đang xử lý...", d.MessageId)

	var job domain.Job
	if err := json.Unmarshal(d.Body, &job); err != nil {
		log.Printf("ERROR: Failed to unmarshal Job body: %v. ACK ngay lập tức.", err)
		d.Ack(false)
		return
	}
	err := wp.JobProcessor(job.Payload)
	if err != nil {
		if job.RetryCount < 3 {
			job.RetryCount++
			log.Printf("Job ID %s thất bại: %v. Requeuing (Lần %d)...", job.ID, err, job.RetryCount)
			d.Nack(false, true)
		} else {
			log.Printf("Job ID %s thất bại sau %d lần thử. Đã vượt quá giới hạn. Chuyển sang DLQ (nếu có) hoặc ACK.", job.ID, job.RetryCount)
			d.Ack(false)
		}
		return
	}
	log.Printf("Job ID %s (Type: %s) xử lý thành công.", job.ID, job.Type)
	d.Ack(false)
}

func (wp *WorkerPool) ShutDown() {
	log.Println("Bắt đầu quy trình Graceful Shutdown...")

	wp.StopConsumeChannel <- struct{}{}
	log.Println("Đã gửi tín hiệu dừng lắng nghe Queue.")

	wp.Wg.Wait()
	log.Println("Tất cả các Job đang chạy đã hoàn tất.")

	if wp.Broker != nil && wp.Broker.Connection != nil {
		if err := wp.Broker.Connection.Close(); err != nil {
			log.Printf("Lỗi khi đóng kết nối RabbitMQ: %v", err)
		} else {
			log.Println("Đã đóng kết nối RabbitMQ thành công.")
		}
	}
}
