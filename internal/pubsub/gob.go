package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"log"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	buf := bytes.NewBuffer(nil)
	enc := gob.NewEncoder(buf)
	err := enc.Encode(val)
	if err != nil {
		return err
	}
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/gob",
		Body:        buf.Bytes(),
	})
	return err
}

func SubscribeGob[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType simpleQueueType,
	handler func(T) AckType,
) error {
	ch, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}

	err = ch.Qos(10, 0, false)
	if err != nil {
		return err
	}

	deliveries, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	go func() {
		for d := range deliveries {
			var val T
			buf := bytes.NewBuffer(d.Body)
			dec := gob.NewDecoder(buf)
			err := dec.Decode(&val)
			if err != nil {
				log.Fatal(err)
			}
			ackType := handler(val)
			switch ackType {
			case AckTypeAck:
				err = d.Ack(false)
			case AckTypeNackRequeue:
				err = d.Nack(false, true)
			case AckTypeNackDiscard:
				err = d.Nack(false, false)
			default:
				err = fmt.Errorf("unknown ack type: %v", ackType)
			}
			if err != nil {
				log.Fatal(err)
			}
		}
	}()

	return nil
}
