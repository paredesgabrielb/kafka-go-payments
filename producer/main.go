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

	// mocking users
	users := []string{"user-100","user-200","user-003"}
	fmt.Println("Iniciando simulacion de pagos")

	for i := 1; i <= 9; i++{
	
		user := users[i%len(users)]			
		// Test Event unique
		order := PaymentOrder{
			OrderID: fmt.Sprintf("ORD-%d",i),
			UserID:  user,
			Amount: float64(i) * 25.0,
			Status: "COMPLETED",
			CreatedAt: time.Now(),
		}
		
		// Convert golang struct to byte in json
		payload, err := json.Marshal(order)
		if err != nil {
			log.Fatalf("Error serializando JSON: %v",err)
		}

		// Created the context with limit, in this case 5 seg
		ctx, cancel := context.WithTimeout(context.Background(), 5 * time.Second)

		// Sent message to kafka
		err = writer.WriteMessages(ctx, kafka.Message{
			Key:	[]byte(order.UserID), // Use the UserID as key of particion
			Value: payload,				// JSON in byte
		})
		cancel() // free the context
		
		if err != nil {
			log.Fatalf("Error sending message %s: %v", order.OrderID, err)
		}else {
			fmt.Printf("[Sent] Order: %s | Client: %s | Amount: $%.2f\n", order.OrderID, order.UserID ,order.Amount)
		}

		time.Sleep(1 * time.Second)
	}
}
