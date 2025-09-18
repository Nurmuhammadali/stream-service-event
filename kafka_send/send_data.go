package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

var topics = []string{"gnp-1"}

func main() {
	broker := os.Getenv("KAFKA_BROKERS")

	// Har bir topic uchun goroutine
	for _, topic := range topics {
		go produceMessages(broker, topic)
	}

	// Programma chiqib ketmasligi uchun
	select {}
}

func produceMessages(broker, topic string) {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(broker),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}

	defer writer.Close()

	// Sekundiga 30 ta xabar → har ~33ms da
	ticker := time.NewTicker(time.Second / 30)
	defer ticker.Stop()

	log.Printf("🚀 Producing 30 msg/s to %s %s", topic, broker)

	i := 0
	for t := range ticker.C {
		i++
		msg := fmt.Sprintf("Message %d for %s at %s", i, topic, t.Format(time.RFC3339Nano))

		err := writer.WriteMessages(context.Background(),
			kafka.Message{
				Key:   []byte(fmt.Sprintf("key-%d", rand.Intn(1000))),
				Value: []byte(msg),
			},
		)

		if err != nil {
			log.Printf("❌ Error writing to %s: %v", topic, err)
		} else {
			log.Printf("✅ Sent to %s: %s: %s", topic, msg, broker)
		}
	}
}
