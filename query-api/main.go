package main

import (
	"context"
	"database/sql"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	_ "github.com/lib/pq"
)

var ctx = context.Background()

func main() {

	redisClient := redis.NewClient(
		&redis.Options{
			Addr: "redis.demo.svc.cluster.local:6379",
		},
	)

	db, err := sql.Open(
		"postgres",
		"host=postgres.demo.svc.cluster.local port=5432 user=admin password=admin dbname=shop sslmode=disable",
	)

	if err != nil {
		panic(err)
	}

	router := gin.Default()

	router.GET("/stats", func(c *gin.Context) {

		count, _ := redisClient.Get(
			ctx,
			"orders_count",
		).Result()

		revenue, _ := redisClient.Get(
			ctx,
			"orders_revenue",
		).Result()

		c.JSON(
			http.StatusOK,
			gin.H{
				"orders_count": count,
				"revenue":      revenue,
			},
		)

	})

	router.GET("/orders", func(c *gin.Context) {

		rows, err := db.Query(
			"SELECT id, customer, amount FROM orders",
		)

		if err != nil {
			c.JSON(500, gin.H{
				"error": err.Error(),
			})
			return
		}

		defer rows.Close()

		orders := []gin.H{}

		for rows.Next() {

			var (
				id       int
				customer string
				amount   float64
			)

			rows.Scan(
				&id,
				&customer,
				&amount,
			)

			orders = append(
				orders,
				gin.H{
					"id":       id,
					"customer": customer,
					"amount":   amount,
				},
			)

		}

		c.JSON(
			200,
			orders,
		)

	})

	router.Run(":8080")
}
