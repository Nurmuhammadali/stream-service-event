package main

import (
	"bufio"
	"fmt"
	"log"
	"net/http"
	"sync"
)

func main() {
	var wg sync.WaitGroup
	clientCount := 1000
	token := "token" // Django JWT access token

	for i := 0; i < clientCount; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			connectClient(id, token)
		}(i)
	}

	wg.Wait()
}

func connectClient(id int, token string) {
	url := "http://localhost:8080/stream?topic=gnp-1"

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		log.Printf("❌ Client %d: request error: %v\n", id, err)
		return
	}

	// JWT qo‘shamiz
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		log.Printf("❌ Client %d: connection error: %v\n", id, err)
		return
	}
	defer resp.Body.Close()

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		text := scanner.Text()
		if len(text) > 0 {
			// fmt ishlatiladi
			fmt.Printf("Client %d <- %s\n", id, text)
		}
	}
	if err := scanner.Err(); err != nil {
		log.Printf("⚠️ Client %d: read error: %v\n", id, err)
	}
}
