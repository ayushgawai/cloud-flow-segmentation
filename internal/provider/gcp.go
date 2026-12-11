package provider

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"cloud-flow-segmentation/internal/model"
)

type gcpEntry struct {
	Payload struct {
		Connection struct {
			SrcIP string `json:"src_ip"`
			DstIP string `json:"dest_ip"`
			SrcPort json.Number `json:"src_port"`
			DstPort json.Number `json:"dest_port"`
			Protocol json.Number `json:"protocol"`
		} `json:"connection"`
		End string `json:"end_time"`
		BytesSent json.Number `json:"bytes_sent"`
		BytesDropped json.Number `json:"bytes_dropped"`
		Disposition string `json:"disposition"`
	} `json:"jsonPayload"`
}

func normalizeGCP(raw []byte) ([]model.Connection, error) {
	var entry gcpEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return nil, fmt.Errorf("GCP LogEntry: %w", err)
	}
	p := entry.Payload
	flow := p.Connection
	protocol, err := strconv.ParseUint(flow.Protocol.String(), 10, 8)
	if err != nil {
		return nil, fmt.Errorf("GCP: invalid IP protocol %q", flow.Protocol)
	}
	c, err := endpoints(flow.SrcIP, flow.DstIP, flow.SrcPort.String(), flow.DstPort.String(), uint8(protocol))
	if err != nil {
		return nil, fmt.Errorf("GCP connection: %w", err)
	}
	if c.End, err = time.Parse(time.RFC3339Nano, p.End); err != nil {
		return nil, fmt.Errorf("GCP end_time: %w", err)
	}
	c.End = c.End.UTC()
	counter := p.BytesSent
	switch p.Disposition {
	case "":
		c.Accepted = true
	case "DROPPED":
		counter = p.BytesDropped
	default:
		return nil, fmt.Errorf("GCP: unsupported disposition %q", p.Disposition)
	}
	if counter != "" {
		if c.Bytes, err = strconv.ParseUint(counter.String(), 10, 64); err != nil {
			return nil, fmt.Errorf("GCP: invalid byte count %q", counter)
		}
	}
	return []model.Connection{c}, nil
}
