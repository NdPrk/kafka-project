package main

import (
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

type Order struct {
	ID       int     `json:"id"`
	Customer string  `json:"customer"`
	Amount   float64 `json:"amount"`
}

var writer *kafka.Writer

func main() {

	writer = &kafka.Writer{
		Addr:         kafka.TCP("kafka.demo.svc.cluster.local:9092"),
		Topic:        "orders",
		RequiredAcks: kafka.RequireOne,
	}

	defer writer.Close()

	router := gin.Default()

	router.POST("/orders", createOrder)

	router.Run(":8080")
}

func createOrder(c *gin.Context) {

	var order Order

	if err := c.ShouldBindJSON(&order); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": err.Error(),
		})
		return
	}

	event, err := json.Marshal(order)

	if err != nil {
		c.JSON(500, gin.H{
			"error": err.Error(),
		})
		return
	}

	err = writer.WriteMessages(
		c.Request.Context(),
		kafka.Message{
			Key:   []byte(fmt.Sprintf("%d", order.ID)),
			Value: event,
		},
	)

	if err != nil {
		c.JSON(500, gin.H{
			"error": err.Error(),
		})
		return
	}

	c.JSON(201, gin.H{
		"status": "order created",
	})
}
