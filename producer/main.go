package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// Data Contract: Represent a payment order in object
type PaymentOrder struct{
	OrderID		string		`json:"order_id"`
	UserID		string		`json:"user_id"`
	Amount		float64		`json:"amount"`
	Status		string		`json:"status"`
	CreatedAt	time.Time	`json:"created_at"`
}

// Function to setting our producer
func newKafkaWriter(brokerURL, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:			kafka.TCP(brokerURL),
		Topic: 		topic,
		Balancer:	&kafka.Hash{}, // Garantiza que la misma Key vaya siempre a la misma particion
	}
}

func main() {
	brokerURL := "localhost:9092"
	topic	:= "payment-events"

	writer := newKafkaWriter(brokerURL,topic)
	defer writer.Close()

	// Test Event unique
	order := PaymentOrder{
		OrderID: "ORD-1",
		UserID:  "Gabrieluser-100",
		Amount: 99.50,
		Status: "COMPLETED",
		CreatedAt: time.Now(),
	}
	
	// Convert golang struct to byte in json
	payload, err := json.Marshal(order)
	if err != nil {
		log.Fatalf("Error serializando JSON: %v",err)
	}

	// Sent message to kafka
	err = writer.WriteMessages(context.Background(), kafka.Message{
		Key:	[]byte(order.UserID), // Use the UserID as key of particion
		Value: payload,								// JSON in byte
	})
	
	if err != nil {
		log.Fatalf("Error sending message to kafka: %v",err)
	}

	fmt.Println("Message sent success")
}
