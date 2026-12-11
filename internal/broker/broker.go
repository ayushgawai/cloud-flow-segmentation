// Package broker connects the HTTP and graph services to Kafka.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"cloud-flow-segmentation/internal/graph"
	"cloud-flow-segmentation/internal/provider"
	"cloud-flow-segmentation/internal/service"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type Producer struct {
	*kgo.Client
	topic string
}

func base() []kgo.Opt {
	return []kgo.Opt{kgo.SeedBrokers(strings.Split(service.Env("KAFKA_BROKERS", "localhost:19092"), ",")...)}
}

func NewProducer() (*Producer, error) {
	cl, err := kgo.NewClient(append(base(), kgo.MaxBufferedRecords(64),
		kgo.RecordDeliveryTimeout(6*time.Second), kgo.ProduceRequestTimeout(4*time.Second),
		kgo.RequiredAcks(kgo.AllISRAcks()))...)
	if err != nil {
		return nil, err
	}
	return &Producer{cl, service.Env("KAFKA_TOPIC", "flows")}, nil
}

// The default partitioner hashes nonempty keys. The payload retains its native format.
func (p *Producer) Publish(ctx context.Context, tenant, source string, body []byte) error {
	record := &kgo.Record{Topic: p.topic, Key: []byte(tenant), Value: body,
		Headers: []kgo.RecordHeader{{Key: "provider", Value: []byte(source)}}}
	return p.ProduceSync(ctx, record).FirstErr()
}

type Worker struct {
	*kgo.Client
	topic   string
	store   graph.Store
	metrics *service.Metrics
	mu      sync.Mutex
	// Next durable offset for each partition seen by this owner.
	next map[int32]int64
}

func NewWorker(store graph.Store, metrics *service.Metrics) (*Worker, error) {
	w := &Worker{topic: service.Env("KAFKA_TOPIC", "flows"), store: store, metrics: metrics, next: map[int32]int64{}}
	forget := func(_ context.Context, _ *kgo.Client, assignment map[string][]int32) {
		w.mu.Lock()
		defer w.mu.Unlock()
		for _, p := range assignment[w.topic] {
			delete(w.next, p)
			w.metrics.Forget(p)
		}
	}
	cl, err := kgo.NewClient(append(base(), kgo.ConsumerGroup(service.Env("KAFKA_GROUP", "flow-workers")),
		kgo.ConsumeTopics(w.topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchMaxBytes(4<<20),
		kgo.OnPartitionsRevoked(forget), kgo.OnPartitionsLost(forget))...)
	if err != nil {
		return nil, err
	}
	w.Client = cl
	return w, nil
}

func (w *Worker) Ready(ctx context.Context) error {
	return w.Ping(ctx)
}

// readEndOffsets refreshes lag even when a database write is stalled.
func (w *Worker) readEndOffsets(ctx context.Context) {
	ticker := time.NewTicker(5*time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		topic := kmsg.NewListOffsetsRequestTopic()
		topic.Topic = w.topic
		w.mu.Lock()
		for p := range w.next {
			entry := kmsg.NewListOffsetsRequestTopicPartition()
			entry.Partition, entry.Timestamp = p, -1
			topic.Partitions = append(topic.Partitions, entry)
		}
		w.mu.Unlock()
		if len(topic.Partitions) == 0 {
			continue
		}
		req := kmsg.NewPtrListOffsetsRequest()
		req.Topics = append(req.Topics, topic)
		poll, cancel := context.WithTimeout(ctx, 4*time.Second)
		shards := w.RequestSharded(poll, req)
		cancel()
		w.mu.Lock()
		for _, shard := range shards {
			if shard.Err != nil {
				continue
			}
			for _, t := range shard.Resp.(*kmsg.ListOffsetsResponse).Topics {
				for _, p := range t.Partitions {
					if next, owned := w.next[p.Partition]; owned && p.ErrorCode == 0 {
						w.metrics.SetLag(p.Partition, p.Offset-next)
					}
				}
			}
		}
		w.mu.Unlock()
	}
}

// apply returns false for a permanently malformed record. Storage failures must
// stop the batch before offset commit so that Kafka can replay it on restart.
func (w *Worker) apply(ctx context.Context, r *kgo.Record) (bool, error) {
	var source string
	if len(r.Headers) == 1 && r.Headers[0].Key == "provider" {
		source = string(r.Headers[0].Value)
	}
	if !service.TenantID.Match(r.Key) || r.Topic != w.topic || len(r.Value) > service.MaxBody {
		return false, nil
	}
	flows, err := provider.Normalize(source, r.Value)
	if err != nil {
		return false, nil
	}
	return true, w.store.Apply(ctx, string(r.Key), r.Topic, int(r.Partition), r.Offset, flows)
}

func (w *Worker) process(ctx context.Context, fetches kgo.Fetches) error {
	for _, failure := range fetches.Errors() {
		return fmt.Errorf("fetch partition %d: %w", failure.Partition, failure.Err)
	}
	var processErr error
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		for _, record := range p.Records {
			if processErr != nil {
				return
			}
			w.mu.Lock()
			w.next[p.Partition] = record.Offset
			w.metrics.SetLag(p.Partition, p.HighWatermark-record.Offset)
			w.mu.Unlock()
			valid, err := w.apply(ctx, record)
			if err != nil {
				processErr = fmt.Errorf("apply partition %d offset %d: %w", p.Partition, record.Offset, err)
				return
			}
			if err := w.CommitRecords(ctx, record); err != nil {
				processErr = fmt.Errorf("commit partition %d: %w", p.Partition, err)
				return
			}
			if !valid {
				w.metrics.Dropped.Add(1)
				log.Printf("discarded invalid record partition=%d offset=%d", p.Partition, record.Offset)
			}
			w.mu.Lock()
			w.next[p.Partition] = record.Offset+1
			w.metrics.SetLag(p.Partition, p.HighWatermark-record.Offset-1)
			w.mu.Unlock()
		}
	})
	return processErr
}

func (w *Worker) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	stopped := make(chan struct{})
	go func() { defer close(stopped); w.readEndOffsets(ctx) }()
	defer func() { cancel(); <-stopped }()
	for ctx.Err() == nil {
		// Small polls keep a rebalance waiting on at most a few database writes.
		fetches := w.PollRecords(ctx, 64)
		err := w.process(ctx, fetches)
		w.AllowRebalance()
		if ctx.Err() != nil {
			break
		}
		if err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	}
	return nil
}
