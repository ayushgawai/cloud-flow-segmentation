// Package graph summarizes tenant-scoped observed network flows.
package graph

import (
	"context"
	"errors"
	"math"
	"net/netip"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"cloud-flow-segmentation/internal/model"
)

const (
	edgeLimit = 2048
	findingLimit = 256
)

type Store interface {
	Apply(ctx context.Context, tenant, topic string, partition int, offset int64, flows []model.Connection) error
	Snapshot(ctx context.Context, tenant string) (Report, error)
}

type Tuple struct {
	Src string `json:"src"`
	Dst string `json:"dst"`
	Protocol uint8 `json:"protocol"`
	DstPort uint16 `json:"dst_port"`
}

type Edge struct {
	Tuple
	Accepted uint64 `json:"accepted"`
	Rejected uint64 `json:"rejected"`
	Bytes uint64 `json:"bytes"`
	LastSeen time.Time `json:"last_seen"`
}

type Recommendation struct {
	Tuple
	Action string `json:"action"`
}

type ExposedPort struct {
	Tuple
}

type LateralPath struct {
	Src string `json:"src"`
	Via string `json:"via"`
	Dst string `json:"dst"`
}

type Report struct {
	Tenant string `json:"tenant"`
	Edges []Edge `json:"edges"`
	Recommendations []Recommendation `json:"recommendations"`
	ExposedPorts []ExposedPort `json:"exposed_ports"`
	LateralPaths []LateralPath `json:"lateral_paths"`
	Truncated bool `json:"truncated"`
}

type recordKey struct {
	tenant string
	topic string
	partition int
	offset int64
}

func validName(s string) bool {
	return strings.TrimSpace(s) != "" && len(s) <= 255 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func batches(ctx context.Context, k recordKey, flows []model.Connection) (map[Tuple]Edge, error) {
	if !validName(k.tenant) || !validName(k.topic) || k.partition < 0 || int64(k.partition) > math.MaxInt32 || k.offset < 0 {
		return nil, errors.New("invalid tenant, topic, partition or offset")
	}
	out := make(map[Tuple]Edge)
	for _, f := range flows {
		if err := ctx.Err(); err != nil { return nil, err }
		src, e1 := netip.ParseAddr(f.Src)
		dst, e2 := netip.ParseAddr(f.Dst)
		if e1 != nil || e2 != nil || src.Zone() != "" || dst.Zone() != "" { return nil, errors.New("invalid flow IP address") }
		ts := f.End.UTC().Truncate(time.Microsecond)
		if ts.Year() < 1 || ts.Year() > 9999 { return nil, errors.New("invalid flow timestamp") }
		tuple := Tuple{src.Unmap().String(), dst.Unmap().String(), f.Protocol, f.DstPort}
		e := Edge{Tuple: tuple, Bytes: f.Bytes, LastSeen: ts}
		if f.Accepted { e.Accepted = 1 } else { e.Rejected = 1 }
		out[tuple] = merge(out[tuple], e)
	}
	return out, ctx.Err()
}

func add(a, b uint64) uint64 {
	if math.MaxUint64-a < b { return math.MaxUint64 }
	return a+b
}

func merge(a, b Edge) Edge {
	b.Accepted = add(a.Accepted,b.Accepted)
	b.Rejected = add(a.Rejected,b.Rejected)
	b.Bytes = add(a.Bytes,b.Bytes)
	if a.LastSeen.After(b.LastSeen) { b.LastSeen = a.LastSeen }
	return b
}

func ordered(m map[Tuple]Edge) []Edge {
	edges := make([]Edge,0,len(m))
	for _, e := range m { edges = append(edges,e) }
	sort.Slice(edges, func(i,j int) bool {
		a,b := edges[i], edges[j]
		if a.Src != b.Src { return a.Src < b.Src }
		if a.Dst != b.Dst { return a.Dst < b.Dst }
		if a.Protocol != b.Protocol { return a.Protocol < b.Protocol }
		return a.DstPort < b.DstPort
	})
	return edges
}

func report(tenant string, edges []Edge) Report {
	r := Report{Tenant:tenant, Edges:edges, Recommendations:[]Recommendation{}, ExposedPorts:[]ExposedPort{}, LateralPaths:[]LateralPath{}}
	if len(edges) > edgeLimit { r.Edges = edges[:edgeLimit]; r.Truncated = true }
	neighbors := make(map[string][]string)
	var sources []string
	for _, e := range r.Edges {
		if e.Accepted == 0 { continue }
		if len(r.Recommendations) < findingLimit {
			r.Recommendations = append(r.Recommendations, Recommendation{e.Tuple, "review_exact_allow"})
		} else { r.Truncated = true }
		src, dst := netip.MustParseAddr(e.Src), netip.MustParseAddr(e.Dst)
		if !dst.IsPrivate() { continue }
		if !src.IsPrivate() {
			if src.IsGlobalUnicast() && (e.Protocol == 6 || e.Protocol == 17) {
				if len(r.ExposedPorts) < findingLimit { r.ExposedPorts = append(r.ExposedPorts, ExposedPort{e.Tuple}) } else { r.Truncated = true }
			}
			continue
		}
		if src == dst { continue }
		dests := neighbors[e.Src]
		if len(dests) == 0 { sources = append(sources,e.Src) }
		if len(dests) == 0 || dests[len(dests)-1] != e.Dst { neighbors[e.Src] = append(dests,e.Dst) }
	}
	for _, src := range sources {
		for _, via := range neighbors[src] {
			for _, dst := range neighbors[via] {
				if src == dst { continue }
				if len(r.LateralPaths) == findingLimit { r.Truncated = true; return r }
				r.LateralPaths = append(r.LateralPaths,LateralPath{src,via,dst})
			}
		}
	}
	return r
}
