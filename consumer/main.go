
package main

import (
	"context"
//	"encoding/json"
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
func newKafkaReader(brokerURL, topic, groupID string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:	[]string{brokerURL},
		Topic: 		topic,
		GroupID: groupID,
		StartOffset:	kafka.FirstOffset, // If is a new group, read the first message in the history
	})	
}

func main() {
	brokerURL := "localhost:9092"
	topic	:= "payment-events"
	groupID := "payment-worker"

	reader := newKafkaReader(brokerURL, topic, groupID)
	defer reader.Close()

	for{
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Fatalf("Error leyendo: %v\n", err)
		}
		fmt.Printf("Mensaje crudo recibido: %s\n", string(msg.Value))
	}

}





