// Package model defines the directional connection shared by all providers.
package model

import "time"

type Connection struct {
	Src, Dst         string
	SrcPort, DstPort uint16
	Protocol         uint8
	Accepted         bool
	End              time.Time
	Bytes            uint64
}
