package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"cloud-flow-segmentation/internal/graph"
	"cloud-flow-segmentation/internal/service"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tokens, err := service.ParseTokens(os.Getenv("TENANT_TOKENS"))
	if err != nil { log.Fatal(err) }
	db, err := graph.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil { log.Fatal(err) }
	defer db.Close()
	mux := service.Mux(&service.Metrics{}, db.Ping)
	mux.HandleFunc("GET /v1/insights", service.Insights(tokens, db))
	if err := service.Serve(ctx, mux); err != nil { log.Fatal(err) }
}
