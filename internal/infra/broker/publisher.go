package broker

import (
	"context"
	"encoding/json"
	"gopherq/internal/core/domain"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func (r *RabbitMQBroker) PublishJob(job domain.Job) error {
	body, err := json.Marshal(job)

	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	publishing := amqp.Publishing {
		ContentType: "application/json",
		DeliveryMode: amqp.Persistent,
		Priority: uint8(job.Priority),
		Body: body,
	}

	err = r.Channel.PublishWithContext(
		ctx,
		JobExchange,
		JobRoutingKey,
		false,
		false,
		publishing,
	)
	if err != nil {
		log.Printf("Lỗi Publish Job ID %s: %v", job.ID, err)
		return err
	}
	log.Printf("Đã Publish Job ID %s (Type: %s) thành công.", job.ID, job.Type)
	return nil
}