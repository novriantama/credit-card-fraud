package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/segmentio/kafka-go"
)

func main() {
	// Define the Kafka writer connecting to Redpanda
	w := &kafka.Writer{
		Addr:                   kafka.TCP("localhost:19092"),
		Topic:                  "transactions-stream",
		Balancer:               &kafka.LeastBytes{},
		AllowAutoTopicCreation: true,
	}
	defer w.Close()

	// Open the Kaggle CSV file
	file, err := os.Open("./data/creditcard.csv")
	if err != nil {
		log.Fatalf("Failed to open CSV file: %v\n", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)

	// Read the header row to use as JSON keys
	headers, err := reader.Read()
	if err != nil {
		log.Fatalf("Failed to read header row: %v\n", err)
	}

	var prevTime float64 = 0

	for {
		record, err := reader.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("Error reading row: %v\n", err)
			continue
		}

		data := make(map[string]interface{})
		var currentTime float64

		// Map the CSV row into a struct using headers
		for i, value := range record {
			header := headers[i]
			if floatVal, err := strconv.ParseFloat(value, 64); err == nil {
				data[header] = floatVal
				if header == "Time" {
					currentTime = floatVal
				}
			} else {
				data[header] = value
			}
		}

		// Calculate simulated sleep duration
		diff := currentTime - prevTime
		if diff > 0 {
			time.Sleep(time.Duration(diff) * time.Millisecond)
		}
		prevTime = currentTime

		// Marshal row data into JSON payload
		jsonData, err := json.Marshal(data)
		if err != nil {
			log.Printf("Error marshaling JSON: %v\n", err)
			continue
		}

		// Publish message to Redpanda
		err = w.WriteMessages(context.Background(), kafka.Message{
			Key:   []byte(fmt.Sprintf("%f", currentTime)),
			Value: jsonData,
		})
		if err != nil {
			log.Printf("Failed to write message: %v\n", err)
		}
		// else {
		// 	fmt.Printf("Published transaction at simulated time: %.2f\n", currentTime)
		// }
	}

	fmt.Println("Finished streaming data.")
}
