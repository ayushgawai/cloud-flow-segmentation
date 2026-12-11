package graph

import (
	"context"
	"errors"
	"sync"

	"cloud-flow-segmentation/internal/model"
)

type Memory struct {
	mu sync.RWMutex
	data map[string]map[Tuple]Edge
	seen map[recordKey]bool
}

func NewMemory() *Memory {
	return &Memory{data:make(map[string]map[Tuple]Edge), seen:make(map[recordKey]bool)}
}

func (m *Memory) Apply(ctx context.Context, tenant, topic string, partition int, offset int64, flows []model.Connection) error {
	key := recordKey{tenant,topic,partition,offset}
	batch, err := batches(ctx,key,flows)
	if err != nil { return err }
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil { return err }
	if m.seen[key] { return nil }
	edges := m.data[tenant]
	if edges == nil { edges = make(map[Tuple]Edge); m.data[tenant] = edges }
	for tuple,e := range batch { edges[tuple] = merge(edges[tuple],e) }
	m.seen[key] = true
	return nil
}

func (m *Memory) Snapshot(ctx context.Context, tenant string) (Report,error) {
	if !validName(tenant) { return Report{},errors.New("invalid tenant") }
	m.mu.RLock()
	edges := ordered(m.data[tenant])
	m.mu.RUnlock()
	if err := ctx.Err(); err != nil { return Report{},err }
	return report(tenant, edges),nil
}
