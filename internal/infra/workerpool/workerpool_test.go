package workerpool_test

import (
	"encoding/json"
	"errors"
	"gopherq/internal/core/domain"
	"gopherq/internal/infra/workerpool"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type MockDelivery struct {
	amqp.Delivery
	AckCalled bool
	NackCalled bool
	Requeue bool
}

func (m *MockDelivery) Ack(multiple bool) error {
	m.AckCalled = true
	return nil
}

func (m *MockDelivery) Nack(multiple bool, requeue bool) error {
	m.NackCalled = true
	m.Requeue = requeue
	return nil
}

func setupWorkerPool(processor func([]byte) error) *workerpool.WorkerPool {
	wp := workerpool.NewWorkerPool(nil, 1, processor)
	wp.Wg.Add(1)
	wp.Semaphore <- struct{}{}
	return wp
}


func TestHandleDelivery_Success(t *testing.T){
	successProcessor := func ([]byte) error {
		return nil
	}

	wp := setupWorkerPool(successProcessor)
	defer wp.ShutDown()

	job := domain.Job{ID: "1", Type: domain.JobTypeEmail, Payload: []byte("test"), RetryCount: 0, CreatedAt: time.Now()}
    body, _ := json.Marshal(job)

	mockDelivery := &MockDelivery{
		Delivery: amqp.Delivery{Body: body},
	}

	wp.HandleDelivery(mockDelivery.Delivery)

	if !mockDelivery.AckCalled {
        t.Errorf("Kỳ vọng Ack được gọi, nhưng không xảy ra.")
    }
    if mockDelivery.NackCalled {
        t.Errorf("Kỳ vọng Nack KHÔNG được gọi, nhưng đã xảy ra.")
    }
}


func TestHandleDelivery_FailureAndRetry(t *testing.T) {
	failureProcessor := func(payload []byte) error { return errors.New("simulated failure") }
	wp := setupWorkerPool(failureProcessor)

	defer wp.ShutDown()

	job := domain.Job{
		ID: "2", RetryCount: 0, CreatedAt: time.Now(),
	}
	body, _ := json.Marshal(job)
    mockDelivery := &MockDelivery{
        Delivery: amqp.Delivery{Body: body},
    }

	wp.HandleDelivery(mockDelivery.Delivery)
	if !mockDelivery.Requeue {
        t.Errorf("Kỳ vọng Nack với requeue=true, nhưng requeue=false.")
    }
    if mockDelivery.AckCalled {
        t.Errorf("Kỳ vọng Ack KHÔNG được gọi, nhưng đã xảy ra.")
    }
}