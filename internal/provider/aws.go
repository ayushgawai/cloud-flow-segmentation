package provider

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"

	"cloud-flow-segmentation/internal/model"
)

func normalizeAWS(raw []byte) ([]model.Connection, error) {
	var out []model.Connection
	for i, line := range bytes.Split(bytes.TrimSpace(raw), []byte{'\n'}) {
		f := strings.Fields(string(line))
		if len(f) != 14 || f[0] != "2" {
			return nil, fmt.Errorf("AWS line %d: expected 14 default v2 fields", i+1)
		}
		switch f[13] {
		case "NODATA", "SKIPDATA":
			continue
		case "OK":
		default:
			return nil, fmt.Errorf("AWS line %d: unknown log status %q", i+1, f[13])
		}
		c, err := awsConnection(f)
		if err != nil {
			return nil, fmt.Errorf("AWS line %d: %w", i+1, err)
		}
		out = append(out, c)
	}
	return out, nil
}

func awsConnection(f []string) (model.Connection, error) {
	p, err := strconv.ParseUint(f[7], 10, 8)
	if err != nil {
		return model.Connection{}, fmt.Errorf("invalid IP protocol %q", f[7])
	}
	c, err := endpoints(f[3], f[4], f[5], f[6], uint8(p))
	if err != nil {
		return c, err
	}
	if c.Bytes, err = strconv.ParseUint(f[9], 10, 64); err != nil {
		return c, fmt.Errorf("invalid bytes %q", f[9])
	}
	if c.End, err = unixTime(f[11]); err != nil {
		return c, err
	}
	switch f[12] {
	case "ACCEPT":
		c.Accepted = true
	case "REJECT":
	default:
		return c, fmt.Errorf("invalid action %q", f[12])
	}
	return c, nil
}
