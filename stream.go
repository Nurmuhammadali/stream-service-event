package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/segmentio/kafka-go"
)

var SecretKey = []byte("secret_key") // Django JWT

// topicChannels maps topic name to a slice of client channels
var (
	topicChannels = make(map[string]map[chan string]bool)
	topicMu       sync.Mutex
)

// topicReaders keeps track of running Kafka readers per topic
var topicReaders = make(map[string]*kafka.Reader)

func main() {
	http.Handle("/stream", jwtAuthMiddleware(http.HandlerFunc(streamHandler)))
	handler := corsMiddleware(http.DefaultServeMux)
	log.Println("Server started at :8080")
	log.Fatal(http.ListenAndServe(":8080", handler))
}

// CORS middleware
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*") // yoki frontend domeningizni yozing
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// JWT auth middleware
func jwtAuthMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		fmt.Println(auth)
		if !strings.HasPrefix(auth, "Bearer ") {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		tokenString := strings.TrimPrefix(auth, "Bearer ")
		token, err := jwt.Parse(tokenString, func(t *jwt.Token) (interface{}, error) {
			if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("unexpected signing method")
			}
			return SecretKey, nil
		})

		if err != nil || !token.Valid {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}

		next.ServeHTTP(w, r)
	})
}

// SSE handler
// SSE handler
func streamHandler(w http.ResponseWriter, r *http.Request) {
	topic := r.URL.Query().Get("topic")
	if topic == "" {
		http.Error(w, "topic required", http.StatusBadRequest)
		return
	}

	// SSE headerlar
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	// Flusher ni olish
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	ch := make(chan string, 100)

	// Register client
	topicMu.Lock()
	if _, ok := topicChannels[topic]; !ok {
		topicChannels[topic] = make(map[chan string]bool)
	}
	topicChannels[topic][ch] = true
	topicMu.Unlock()

	// Start Kafka reader agar ishlamayotgan bo‘lsa
	topicMu.Lock()
	if _, ok := topicReaders[topic]; !ok {
		go startKafkaReader(topic)
	}
	topicMu.Unlock()

	// Client uzilganda tozalash
	notify := r.Context().Done()
	go func() {
		<-notify
		topicMu.Lock()
		delete(topicChannels[topic], ch)
		close(ch)
		topicMu.Unlock()
		log.Println("❌ Client disconnected from", topic)
	}()

	// SSE keep-alive ping
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-notify:
				return
			case <-ticker.C:
				_, err := fmt.Fprintf(w, ":\n\n")
				if err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}()

	// Xabarlarni yozish
	for msg := range ch {
		_, err := fmt.Fprintf(w, "data: %s\n\n", msg)
		if err != nil {
			log.Println("write error:", err)
			return
		}
		flusher.Flush()
	}
}

// startKafkaReader reads messages from Kafka and broadcasts to all clients of that topic
func startKafkaReader(topic string) {
	brokersEnv := os.Getenv("KAFKA_BROKERS")
	if brokersEnv == "" {
		fmt.Println("KAFKA_BROKERS not set")
		return
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{brokersEnv},
		Topic:   topic,
		GroupID: "stream-group-" + topic,
	})
	defer reader.Close()

	topicMu.Lock()
	topicReaders[topic] = reader
	topicMu.Unlock()

	ctx := context.Background()
	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Println("Kafka error for topic", topic, ":", err)
			time.Sleep(3 * time.Second)
			continue
		}

		topicMu.Lock()
		for ch := range topicChannels[topic] {
			select {
			case ch <- string(msg.Value):
			default:
				// slow client → drop
			}
		}
		topicMu.Unlock()
	}
}
