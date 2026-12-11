package provider

import (
	"fmt"
	"time"
)

// Generate emits one synthetic native record. Sequence and time fully determine
// the output, so the same workload can be replayed without credentials.
func Generate(provider string, seq int, at time.Time) ([]byte, error) {
	if seq < 0 || at.Unix() < 0 {
		return nil, fmt.Errorf("generator requires nonnegative sequence and Unix time")
	}
	src := fmt.Sprintf("10.0.1.%d", 1+seq%16)
	dst := fmt.Sprintf("10.0.2.%d", 1+(seq/4)%8)
	port := 8443
	if seq%4 == 0 {
		src, dst = dst, fmt.Sprintf("10.0.3.%d", 1+(seq/8)%4)
		port = 5432
	}
	denied := seq%17 == 16
	if denied {
		src, dst = fmt.Sprintf("192.0.2.%d", 1+seq%8), fmt.Sprintf("10.0.1.%d", 1+seq%16)
		port = 443
	}
	srcPort := 32768 + seq%28000
	size := 128 + seq%1400
	ts := at.UTC().Format(time.RFC3339Nano)
	switch provider {
	case "aws":
		action := "ACCEPT"
		if denied {
			action = "REJECT"
		}
		line := fmt.Sprintf("2 000000000000 eni-00000000000000001 %s %s %d %d 6 2 %d %d %d %s OK",
			src, dst, srcPort, port, size, at.Unix(), at.Unix(), action)
		return []byte(line), nil
	case "azure":
		decision, counters, rule := "A", fmt.Sprintf("C,2,%d,1,40", size), "SyntheticAllow"
		if denied {
			decision, counters, rule = "D", "B,,,,", "SyntheticDeny"
		}
		tuple := fmt.Sprintf("%d,%s,%s,%d,%d,T,I,%s,%s", at.Unix(), src, dst, srcPort, port, decision, counters)
		log := fmt.Sprintf(`{"records":[{"time":"%s","category":"NetworkSecurityGroupFlowEvent","operationName":"NetworkSecurityGroupFlowEvents","properties":{"Version":2,"flows":[{"rule":"%s","flows":[{"mac":"020000000001","flowTuples":["%s"]}]}]}}]}`, ts, rule, tuple)
		return []byte(log), nil
	case "gcp":
		count := fmt.Sprintf(`"bytes_sent":"%d","packets_sent":"2"`, size)
		if denied {
			count = fmt.Sprintf(`"disposition":"DROPPED","bytes_dropped":"%d","packets_dropped":"2","drop_reason":"FIREWALL_DENY","throughput_inclusion":"EXCLUDED"`, size)
		}
		log := fmt.Sprintf(`{"logName":"projects/example/logs/compute.googleapis.com%%2Fvpc_flows","timestamp":"%s","jsonPayload":{"connection":{"src_ip":"%s","dest_ip":"%s","src_port":%d,"dest_port":%d,"protocol":6},"reporter":"DEST","start_time":"%s","end_time":"%s",%s}}`, ts, src, dst, srcPort, port, ts, ts, count)
		return []byte(log), nil
	default:
		return nil, fmt.Errorf("unknown provider %q", provider)
	}
}
