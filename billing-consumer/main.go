package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"

	_ "github.com/lib/pq"
	"github.com/segmentio/kafka-go"
)

type Order struct {
	ID       int     `json:"id"`
	Customer string  `json:"customer"`
	Amount   float64 `json:"amount"`
}

var db *sql.DB

func main() {

	var err error

	db, err = sql.Open(
		"postgres",
		"host=postgres.demo.svc.cluster.local port=5432 user=admin password=admin dbname=shop sslmode=disable",
	)

	if err != nil {
		log.Fatal(err)
	}

	defer db.Close()

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{
			"kafka.demo.svc.cluster.local:9092",
		},
		Topic:   "orders",
		GroupID: "billing-service",
	})

	defer reader.Close()

	fmt.Println("Billing consumer started...")

	for {

		msg, err := reader.ReadMessage(context.Background())

		if err != nil {
			log.Fatal(err)
		}

		var order Order

		err = json.Unmarshal(msg.Value, &order)

		if err != nil {
			log.Println(err)
			continue
		}

		saveOrder(order)
	}
}

func saveOrder(order Order) {

	_, err := db.Exec(
		`
		INSERT INTO orders(id, customer, amount)
		VALUES($1,$2,$3)
		ON CONFLICT(id) DO NOTHING
		`,
		order.ID,
		order.Customer,
		order.Amount,
	)

	if err != nil {
		log.Println(err)
		return
	}

	fmt.Printf(
		"Saved order %d for %s amount %.2f\n",
		order.ID,
		order.Customer,
		order.Amount,
	)
}
