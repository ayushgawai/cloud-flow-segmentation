// Package provider maps native cloud flow records to directed observations.
package provider

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"time"

	"cloud-flow-segmentation/internal/model"
)

// Normalize decodes a native input atomically. Status-only records yield no observations.
func Normalize(provider string, raw []byte) ([]model.Connection, error) {
	switch provider {
	case "aws":
		return normalizeAWS(raw)
	case "azure":
		return normalizeAzure(raw)
	case "gcp":
		return normalizeGCP(raw)
	default:
		return nil, fmt.Errorf("unknown provider %q", provider)
	}
}

// ErrLiveUnavailable indicates that live API collection has no implementation.
var ErrLiveUnavailable = errors.New("live flow collection is unavailable")

// APIClient reserves a raw-record source for a future live collector.
type APIClient interface {
	Next(context.Context) ([]byte, error)
}

type stubClient string

func (c stubClient) Next(context.Context) ([]byte, error) {
	return nil, fmt.Errorf("%s: %w", c, ErrLiveUnavailable)
}

// NewAPIClient provides a stub for each supported provider.
func NewAPIClient(provider string) (APIClient, error) {
	switch provider {
	case "aws", "azure", "gcp":
		return stubClient(provider), nil
	default:
		return nil, fmt.Errorf("unknown provider %q", provider)
	}
}

func address(value string) (string, error) {
	ip, err := netip.ParseAddr(value)
	if err != nil || ip.Zone() != "" {
		return "", fmt.Errorf("invalid IP address %q", value)
	}
	return ip.Unmap().String(), nil
}

func port(value string, protocol uint8) (uint16, error) {
	if (value == "-" || value == "") && protocol != 6 && protocol != 17 {
		return 0, nil
	}
	n, err := strconv.ParseUint(value, 10, 16)
	if err != nil {
		return 0, fmt.Errorf("invalid port %q", value)
	}
	return uint16(n), nil
}

func endpoints(src, dst, srcPort, dstPort string, protocol uint8) (model.Connection, error) {
	var c model.Connection
	var err error
	c.Protocol = protocol
	if c.Src, err = address(src); err != nil {
		return c, err
	}
	if c.Dst, err = address(dst); err != nil {
		return c, err
	}
	if c.SrcPort, err = port(srcPort, protocol); err != nil {
		return c, err
	}
	c.DstPort, err = port(dstPort, protocol)
	return c, err
}

func unixTime(value string) (time.Time, error) {
	sec, err := strconv.ParseInt(value, 10, 64)
	if err != nil || sec < 0 {
		return time.Time{}, fmt.Errorf("invalid Unix timestamp %q", value)
	}
	return time.Unix(sec, 0).UTC(), nil
}
