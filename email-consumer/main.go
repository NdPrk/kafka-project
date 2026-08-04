package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/segmentio/kafka-go"
)

type Order struct {
	ID       int     `json:"id"`
	Customer string  `json:"customer"`
	Amount   float64 `json:"amount"`
}

func main() {

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{
			"kafka.demo.svc.cluster.local:9092",
		},
		Topic: "orders",

		// This identifies this application
		GroupID: "email-service",
	})

	defer reader.Close()

	fmt.Println("Email consumer started...")

	for {

		message, err := reader.ReadMessage(context.Background())

		if err != nil {
			log.Fatal(err)
		}

		var order Order

		err = json.Unmarshal(message.Value, &order)

		if err != nil {
			log.Println(err)
			continue
		}

		sendEmail(order)
	}
}

func sendEmail(order Order) {

	fmt.Printf(
		"Sending email to customer: %s, order: %d, amount: %.2f\n",
		order.Customer,
		order.ID,
		order.Amount,
	)
}
