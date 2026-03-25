package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Order struct {
	ID       string `json:"id"`
	Product  string `json:"product"`
	Quantity int    `json:"quantity"`
}

func main() {
	client, err := kgo.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.ConsumerGroup("order-consumer-group"),
		kgo.ConsumeTopics("orders.created"),
	)

	if err != nil {
		log.Fatal("error conectando", err)
	}

	defer client.Close()

	fmt.Println("order consumer escuchando")

	for {
		fetches := client.PollFetches(context.Background())

		if errs := fetches.Errors(); len(errs) > 0 {
			log.Printf("errores %v", errs)
			continue
		}

		fetches.EachRecord(func(r *kgo.Record) {
			var order Order
			if err := json.Unmarshal(r.Value, &order); err != nil {
				log.Println("error parseando mensaje:", err)
				return
			}
			fmt.Printf("procesando orden: %s - %s x%d\n",
				order.ID, order.Product, order.Quantity)
		})
	}
}
