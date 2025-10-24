package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	_ "github.com/lib/pq"
)

type Media struct {
	Filename    string
	ContentType sql.NullString
}

func main() {
	// Read environment variables for config
	dbHost := getEnv("DB_HOST", "localhost")
	dbPort := getEnv("DB_PORT", "5432")
	dbUser := getEnv("DB_USER", "postgres")
	dbPassword := getEnv("DB_PASSWORD", "postgres")
	dbName := getEnv("DB_NAME", "postgres")

	kafkaBootstrap := getEnv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
	kafkaTopic := getEnv("KAFKA_TOPIC", "media-events")

	// Build PostgreSQL connection string
	connStr := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		dbHost, dbPort, dbUser, dbPassword, dbName,
	)

	db, err := sql.Open("postgres", connStr)
	if err != nil {
		log.Fatalf("Failed to connect to Postgres: %v", err)
	}
	defer db.Close()

	rows, err := db.Query(`SELECT filename, content_type FROM media where process_status = 'IN_QUEUE'`)
	if err != nil {
		log.Fatalf("Failed to query media table: %v", err)
	}
	defer rows.Close()

	// Configure Kafka producer
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": kafkaBootstrap,
	})
	if err != nil {
		log.Fatalf("Failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	// Optional: delivery report handler
	go func() {
		for e := range producer.Events() {
			switch ev := e.(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					log.Printf("Failed to deliver message: %v\n", ev.TopicPartition)
				}
			}
		}
	}()

	rand.Seed(time.Now().UnixNano())
	for rows.Next() {
		var m Media
		if err := rows.Scan(&m.Filename, &m.ContentType); err != nil {
			log.Printf("Failed to scan row: %v", err)
			continue
		}

		payload := map[string]interface{}{
			"filename":    m.Filename,
			"contentType": m.ContentType.String,
			"userId":      rand.Intn(36) + 1, // 1–36 inclusive
		}

		data, _ := json.Marshal(payload)
		err = producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &kafkaTopic, Partition: kafka.PartitionAny},
			Value:          data,
		}, nil)
		if err != nil {
			log.Printf("Failed to send message for %s: %v", m.Filename, err)
		} else {
			log.Printf("Sent: %s", string(data))
		}
	}

	producer.Flush(5000)
	log.Println("All messages sent successfully.")
}

func getEnv(key, defaultVal string) string {
	val := os.Getenv(key)
	if val == "" {
		return defaultVal
	}
	return val
}
