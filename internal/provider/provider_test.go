package provider

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestAWSNativeAndStatus(t *testing.T) {
	input := "2 000000000000 eni-a 2001:db8::1 2001:db8::2 49001 443 6 3 420 100 105 REJECT OK\n" +
		"2 000000000000 eni-a - - - - - - - 100 105 - NODATA\n" +
		"2 000000000000 eni-a - - - - - - - 105 110 - SKIPDATA"
	cs, err := Normalize("aws", []byte(input))
	if err != nil || len(cs) != 1 {
		t.Fatalf("got %v, %v", cs, err)
	}
	c := cs[0]
	if c.Src != "2001:db8::1" || c.Dst != "2001:db8::2" || c.SrcPort != 49001 || c.DstPort != 443 || c.Protocol != 6 || c.Accepted || c.Bytes != 420 || c.End.Unix() != 105 {
		t.Fatalf("bad mapping: %+v", c)
	}
	partial, err := Normalize("aws", []byte(input+"\ninvalid"))
	if err == nil || len(partial) != 0 {
		t.Fatal("partially accepted invalid batch")
	}
}

func TestAzureEveryNestedTuple(t *testing.T) {
	const group1 = `{"flows":[{"flowTuples":["100,10.0.0.1,10.0.0.2,48000,443,T,O,A,B,,,,","105,10.0.0.1,10.0.0.2,48000,443,T,O,A,C,2,512,5,1400"]},{"flowTuples":["110,10.0.0.1,10.0.0.2,48000,443,T,O,A,E,1,100,1,94"]}]}`
	const group2 = `{"flows":[{"flowTuples":["111,10.0.0.3,10.0.0.4,48001,53,U,I,D,B,,,,"]}]}`
	input := `{"records":[{"properties":{"Version":2,"flows":[` + group1 + "," + group2 + `]}},{"properties":{"Version":2,"flows":[` + group2 + `]}}]}`
	cs, err := Normalize("azure", []byte(input))
	if err != nil || len(cs) != 5 {
		t.Fatalf("got %v, %v", cs, err)
	}
	if cs[0].Bytes != 0 || cs[1].Bytes != 512 || cs[2].Bytes != 100 || cs[2].End.Unix() != 110 || !cs[2].Accepted || cs[3].Protocol != 17 || cs[3].Accepted || cs[4].Src != "10.0.0.3" {
		t.Fatalf("bad tuple mapping: %+v", cs)
	}
	partial, err := Normalize("azure", []byte(strings.Replace(input, "1,100,1,94", "1,-7,1,94", 1)))
	if err == nil || len(partial) != 0 {
		t.Fatal("partially accepted invalid batch")
	}
}

func TestGCPFieldSemantics(t *testing.T) {
	const start = `{"timestamp":"2020-01-01T01:30:00Z","jsonPayload":{"end_time":"2020-01-01T03:00:00.123+02:00","connection":{"src_ip":"192.0.2.5","dest_ip":"198.51.100.2","protocol":1}`
	for _, tc := range []struct {
		name string
		extra string
		accepted bool
		count uint64
	}{
		{"observed", `,"bytes_sent":"9007199254740993"`, true, 9007199254740993},
		{"numeric", `,"bytes_sent":43`, true, 43},
		{"dropped", `,"disposition":"DROPPED","bytes_dropped":"47"`, false, 47},
		{"missing-counter", "", true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cs, err := Normalize("gcp", []byte(start+tc.extra+"}}"))
			if err != nil || len(cs) != 1 {
				t.Fatalf("got %v, %v", cs, err)
			}
			c := cs[0]
			if c.Accepted != tc.accepted || c.Bytes != tc.count || c.Protocol != 1 || c.SrcPort != 0 || c.End.Format(time.RFC3339Nano) != "2020-01-01T01:00:00.123Z" {
				t.Fatalf("bad mapping: %+v", c)
			}
		})
	}
}

func TestRejectMalformedInput(t *testing.T) {
	for _, tc := range []struct{ provider, raw string }{
		{"aws", "2 0 eni-a 10.0.0.1 10.0.0.2 65536 53 17 1 5 1 1 ACCEPT OK"},
		{"aws", "2 0 eni-a bad 10.0.0.2 1 53 17 1 5 1 1 ACCEPT OK"},
		{"azure", `{"records":[{"properties":{"Version":1,"flows":[]}}]}`},
		{"azure", `{"records":[{"properties":{"Version":2,"flows":[{}]}}]}`},
		{"gcp", `{"jsonPayload":{}}`},
		{"gcp", `{"jsonPayload":{"end_time":"2020-01-01T00:00:00Z","connection":{"src_ip":"10.0.0.1","dest_ip":"10.0.0.2","protocol":6,"dest_port":53}}}`},
		{"unknown", ""},
	} {
		if _, err := Normalize(tc.provider, []byte(tc.raw)); err == nil {
			t.Errorf("accepted invalid %s payload %q", tc.provider, tc.raw)
		}
	}
}

func TestGeneratorAndClient(t *testing.T) {
	at := time.Unix(1750000000, 0)
	for _, provider := range []string{"aws", "azure", "gcp"} {
		t.Run(provider, func(t *testing.T) {
			client, err := NewAPIClient(provider)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.Next(context.Background()); !errors.Is(err, ErrLiveUnavailable) {
				t.Fatalf("unexpected live result: %v", err)
			}
			for seq := 0; seq < 34; seq++ {
				raw, err := Generate(provider, seq, at)
				if err != nil {
					t.Fatal(err)
				}
				again, err := Generate(provider, seq, at)
				if err != nil || !bytes.Equal(raw, again) {
					t.Fatal("non-reproducible generator output")
				}
				cs, err := Normalize(provider, raw)
				if err != nil || len(cs) != 1 {
					t.Fatalf("seq %d: %s, %v", seq, raw, err)
				}
				if c := cs[0]; c.Accepted != (seq%17 != 16) || !c.End.Equal(at) || c.Src == c.Dst || c.DstPort == 0 {
					t.Fatalf("seq %d: %+v", seq, c)
				}
			}
		})
	}
}
