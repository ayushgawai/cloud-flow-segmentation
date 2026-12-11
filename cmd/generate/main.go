package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"cloud-flow-segmentation/internal/provider"
)

func main() {
	name := flag.String("provider", "aws", "aws, azure or gcp")
	n := flag.Int("n", 1, "number of native payloads (one per line)")
	start := flag.Int("start", 0, "first sequence number")
	flag.Parse()
	if *n < 1 || *start < 0 { log.Fatal("n must be positive and start non-negative") }
	for i := 0; i < *n; i++ {
		body, err := provider.Generate(*name, *start+i, time.Now().UTC())
		if err != nil { log.Fatal(err) }
		if _, err := fmt.Fprintln(os.Stdout, string(body)); err != nil { log.Fatal(err) }
	}
}
