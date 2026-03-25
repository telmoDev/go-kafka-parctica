package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Order struct {
	ID       string    `json:"id"`
	Product  string    `json:"product"`
	Quantity int       `json:"quantity"`
	Created  time.Time `json:"created_at"`
}

var client *kgo.Client

func main() {
	var err error

	client, err = kgo.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.AllowAutoTopicCreation(),
	)

	if err != nil {
		log.Fatal("Error conectando a Kafka")
	}

	defer client.Close()

	http.HandleFunc("POST /orders", handleCreateOrder)

	fmt.Println("Producer HTTP escuchando en: 3000")
	log.Fatal(http.ListenAndServe(":3000", nil))
}

func handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Product  string `json:"product"`
		Quantity int    `json:"quantity"`
	}

	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
	}

	order := Order{
		ID:       fmt.Sprintf("order-%d", time.Now().UnixNano()),
		Product:  body.Product,
		Quantity: body.Quantity,
		Created:  time.Now(),
	}

	payload, _ := json.Marshal(order)

	record := &kgo.Record{
		Topic: "orders.created",
		Value: payload,
	}

	if err := client.ProduceSync(context.Background(), record).FirstErr(); err != nil {
		http.Error(w, "error publicando evento", http.StatusInternalServerError)
		return
	}

	fmt.Printf("Orden publicada %s\n", order.ID)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(order)
}
