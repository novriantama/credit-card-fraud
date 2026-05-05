package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Initialize a new reader connecting to the Redpanda broker
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{"localhost:19092"},
		GroupID:  "transaction-processor-group",
		Topic:    "transactions-stream",
		MaxBytes: 10e6, // 10MB
	})
	defer r.Close()

	fmt.Println("Started transaction stream processor. Listening for messages...")

	for {
		// Poll for new messages continuously
		m, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Error reading message: %v\n", err)
			continue
		}

		// Unmarshal the incoming JSON message
		var data map[string]interface{}
		if err := json.Unmarshal(m.Value, &data); err != nil {
			log.Printf("Error unmarshaling JSON: %v\n", err)
			continue
		}

		requiresReview := false

		// Apply Logic: Flag if Amount > 1000 or Class == 1
		if amount, ok := data["Amount"].(float64); ok && amount > 1000 {
			requiresReview = true
		} else if class, ok := data["Class"].(float64); ok && class == 1 {
			requiresReview = true
		}

		// Add the key-value pair and transform the payload if it was flagged
		if requiresReview {
			data["requires_review"] = true

			updatedJSON, err := json.Marshal(data)
			if err != nil {
				log.Printf("Error marshaling updated JSON: %v\n", err)
				continue
			}
			fmt.Printf("Alert! Transaction flagged for review: %s\n\n", string(updatedJSON))
		}
	}
}
