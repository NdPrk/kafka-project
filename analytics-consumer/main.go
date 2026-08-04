package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type Order struct {
	ID       int     `json:"id"`
	Customer string  `json:"customer"`
	Amount   float64 `json:"amount"`
}

var ctx = context.Background()

func main() {

	rdb := redis.NewClient(&redis.Options{
		Addr: "redis.demo.svc.cluster.local:6379",
	})

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{
			"kafka.demo.svc.cluster.local:9092",
		},
		Topic:   "orders",
		GroupID: "analytics-service",
	})

	defer reader.Close()

	fmt.Println("Analytics consumer started...")

	for {

		msg, err := reader.ReadMessage(ctx)

		if err != nil {
			log.Fatal(err)
		}

		var order Order

		err = json.Unmarshal(msg.Value, &order)

		if err != nil {
			continue
		}

		updateAnalytics(rdb, order)
	}
}

func updateAnalytics(
	rdb *redis.Client,
	order Order,
) {

	rdb.Incr(
		ctx,
		"orders_count",
	)

	rdb.IncrByFloat(
		ctx,
		"orders_revenue",
		order.Amount,
	)

	fmt.Printf(
		"Analytics updated: order=%d amount=%.2f\n",
		order.ID,
		order.Amount,
	)
}
