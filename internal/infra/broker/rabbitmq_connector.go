package broker

import (
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type RabbitMQBroker struct {
	Connection *amqp.Connection
	Channel    *amqp.Channel
}

const (
	JobExchange 	= "gopherq.jobs.exchange"
	JobQueue		= "gopherq.jobs.queue"
	JobRoutingKey 	= "job.submit"
)

func (r *RabbitMQBroker) DeclareTopology() error {
	err := r.Channel.ExchangeDeclare(
		JobExchange,
		"direct",
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	_, err = r.Channel.QueueDeclare(
		JobQueue,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		return err
	}

	err = r.Channel.QueueBind(
		JobQueue,
		JobRoutingKey,
		JobExchange,
		false,
		nil,
	)

	return err
}

func ConnectRabbitMQ(url string) (*RabbitMQBroker, error) {
	var conn *amqp.Connection
	var err error

	for i:=0; i<5; i++ {
		conn, err = amqp.Dial(url)
		if err == nil {
			log.Println("Kết nối RabbitMQ thành công!")
			break;
		}
		log.Printf("Lỗi kết nối RabbitMQ: %v. Thử lại sau %d giây...", err, 2*i+1)
		time.Sleep(time.Duration(2*i+1))
	}
	if conn == nil {
		return nil, err
	}

	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return nil, err
	}

	go func ()  {
		closeErr := <-conn.NotifyClose(make(chan *amqp.Error))
		if closeErr != nil {
			log.Printf("Mất kết nối RabbitMQ: %v. Cần thực hiện kết nối lại...", closeErr)
		}
	}()

	return &RabbitMQBroker{
		Connection: conn,
		Channel: 	ch,
	}, nil
}