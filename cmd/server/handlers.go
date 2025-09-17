package main

import (
	"fmt"

	"github.com/R0Xps/learn-pub-sub-starter/internal/gamelogic"
	"github.com/R0Xps/learn-pub-sub-starter/internal/pubsub"
	"github.com/R0Xps/learn-pub-sub-starter/internal/routing"
)

func handlerLogs() func(log routing.GameLog) pubsub.AckType {
	return func(log routing.GameLog) pubsub.AckType {
		defer fmt.Println("> ")
		err := gamelogic.WriteLog(log)
		if err != nil {
			return pubsub.AckTypeNackRequeue
		}
		return pubsub.AckTypeAck
	}
}
