package main

import (
	"fmt"
	"time"

	"github.com/R0Xps/learn-pub-sub-starter/internal/pubsub"
	"github.com/R0Xps/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func publishLog(ch *amqp.Channel, username, message string) error {
	gl := routing.GameLog{Message: message, Username: username, CurrentTime: time.Now()}
	err := pubsub.PublishGob(ch, routing.ExchangePerilTopic, fmt.Sprintf("%s.%s", routing.GameLogSlug, username), gl)
	return err
}
