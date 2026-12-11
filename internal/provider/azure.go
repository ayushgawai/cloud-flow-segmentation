package provider

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"cloud-flow-segmentation/internal/model"
)

type nsgEnvelope struct {
	Records []struct {
		Properties struct {
			Version int
			Flows []struct {
				Flows []struct {
					FlowTuples []string
				}
			}
		}
	}
}

func normalizeAzure(raw []byte) ([]model.Connection, error) {
	var log nsgEnvelope
	if err := json.Unmarshal(raw, &log); err != nil {
		return nil, fmt.Errorf("Azure NSG envelope: %w", err)
	}
	if log.Records == nil {
		return nil, fmt.Errorf("Azure NSG envelope requires records")
	}
	var out []model.Connection
	for r, record := range log.Records {
		if record.Properties.Version != 2 || record.Properties.Flows == nil {
			return nil, fmt.Errorf("Azure record %d: expected v2 properties.flows", r)
		}
		for g, rule := range record.Properties.Flows {
			if rule.Flows == nil {
				return nil, fmt.Errorf("Azure record %d rule %d: missing flows", r, g)
			}
			for m, group := range rule.Flows {
				if group.FlowTuples == nil {
					return nil, fmt.Errorf("Azure record %d rule %d group %d: missing flowTuples", r, g, m)
				}
				for t, tuple := range group.FlowTuples {
					c, err := azureTuple(tuple)
					if err != nil {
						return nil, fmt.Errorf("Azure record %d rule %d group %d tuple %d: %w", r, g, m, t, err)
					}
					out = append(out, c)
				}
			}
		}
	}
	return out, nil
}

func azureTuple(tuple string) (model.Connection, error) {
	f := strings.Split(tuple, ",")
	if len(f) != 13 {
		return model.Connection{}, fmt.Errorf("expected 13 NSG v2 tuple fields, got %d", len(f))
	}
	var protocol uint8
	switch f[5] {
	case "T":
		protocol = 6
	case "U":
		protocol = 17
	default:
		return model.Connection{}, fmt.Errorf("invalid protocol %q", f[5])
	}
	c, err := endpoints(f[1], f[2], f[3], f[4], protocol)
	if err != nil {
		return c, err
	}
	if c.End, err = unixTime(f[0]); err != nil {
		return c, err
	}
	if f[6] != "I" && f[6] != "O" {
		return c, fmt.Errorf("invalid direction %q", f[6])
	}
	switch f[7] {
	case "A":
		c.Accepted = true
	case "D":
	default:
		return c, fmt.Errorf("invalid decision %q", f[7])
	}
	switch f[8] {
	case "B":
		// Begin observations have no counters.
	case "C", "E":
		if c.Bytes, err = strconv.ParseUint(f[10], 10, 64); err != nil {
			return c, fmt.Errorf("invalid forward bytes %q", f[10])
		}
	default:
		return c, fmt.Errorf("invalid flow state %q", f[8])
	}
	return c, nil
}
