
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
	groupID := "payment-workers-group"

	reader := newKafkaReader(brokerURL, topic, groupID)
	defer reader.Close()

	fmt.Println("🎧 Consumidor activo esperando eventos...")

	for{
		ctx := context.Background()

		// FetchMessage get the event but not confirm or commit el offset
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			log.Fatalf("Error getting the message: %v\n", err)
		}

		// Convert the payload in JSON byte to struct
		var order PaymentOrder
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Printf("⚠️ JSON invalided in offset %d, error: %v",msg.Offset, err)
			
			// Still JSON is corrupt, do commit to not be stopped
			_ = reader.CommitMessages(ctx, msg)
			continue
		}

		// Simulate our buissness logic (save in db, sent to api)
		fmt.Printf("[Particion %d | Offset %d] Procesando %s de %s por $%.2f... \n", msg.Partition, msg.Offset, order.OrderID, order.UserID, order.Amount)
		time.Sleep(500 * time.Millisecond) // work time 
		
		
		// Manual Commit, it`s secure go to continue
		if err := reader.CommitMessages(ctx, msg) ; err != nil{
			log.Printf("😰 Error committing message in offset %d, error: %v", msg.Offset, err)	
		}
	}
}





