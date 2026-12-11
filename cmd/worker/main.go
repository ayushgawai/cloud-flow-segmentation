package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"cloud-flow-segmentation/internal/broker"
	"cloud-flow-segmentation/internal/graph"
	"cloud-flow-segmentation/internal/service"
)

func run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	db, err := graph.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil { return err }
	defer db.Close()
	metrics := &service.Metrics{}
	worker, err := broker.NewWorker(db, metrics)
	if err != nil { return err }
	defer worker.Close()
	mux := service.Mux(metrics, func(ctx context.Context) error {
		if err := worker.Ready(ctx); err != nil { return err }
		return db.Ping(ctx)
	})
	done := make(chan error, 2)
	go func() { done <- service.Serve(ctx, mux) }()
	go func() { done <- worker.Run(ctx) }()
	first := <-done
	cancel()
	second := <-done
	if first != nil { return first }
	return second
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil { log.Fatal(err) }
}
