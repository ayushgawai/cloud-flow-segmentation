package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"cloud-flow-segmentation/internal/broker"
	"cloud-flow-segmentation/internal/service"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tokens, err := service.ParseTokens(os.Getenv("TENANT_TOKENS"))
	if err != nil { log.Fatal(err) }
	producer, err := broker.NewProducer()
	if err != nil { log.Fatal(err) }
	defer producer.Close()
	metrics := &service.Metrics{}
	mux := service.Mux(metrics, producer.Ping)
	mux.HandleFunc("POST /v1/flows/{provider}", service.Ingest(tokens, producer, metrics, 32))
	if err := service.Serve(ctx, mux); err != nil { log.Fatal(err) }
}
