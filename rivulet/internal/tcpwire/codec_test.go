package tcpwire

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
)

func TestBinaryGolden(t *testing.T) {
	// This fixture fixes byte order, raw bytes, field order, flags and widths.
	entry := r.Entry{LSN: 1, Epoch: 2, Previous: "p", Digest: "d", Data: []byte{0, 0xff}, TransferTarget: "n", Noop: true}
	const golden = "00000000000000010000000000000002000000017000000001640000000300ff000000016e01"
	b, err := Encode(entry)
	if err != nil || hex.EncodeToString(b) != golden {
		t.Fatalf("RVT1 entry changed: %x (%v)", b, err)
	}
	var out r.Entry
	fixture, _ := hex.DecodeString(golden)
	if err := Decode(fixture, &out); err != nil || !reflect.DeepEqual(entry, out) {
		t.Fatal(out, err)
	}
	request := Request{Group: "g", Method: "m", Data: []byte{0xff}, Upload: true, Streaming: true, Size: 2}
	const envelope = "0000000167000000016d00000002ff01010000000000000002"
	b, err = Encode(request)
	if err != nil || hex.EncodeToString(b) != envelope {
		t.Fatalf("RVT1 request changed: %x (%v)", b, err)
	}
}

func TestBinaryRoundTrips(t *testing.T) {
	entry := r.Entry{LSN: math.MaxUint64, Epoch: 8, Previous: "prev", Digest: "digest", Data: []byte{0, '\n', '\r', 0xff}, TransferTarget: "next", Noop: true}
	anchor := r.RecoveryAnchor{Node: "n", Group: "g", Operation: "op", Epoch: 8, Committed: 9, Digest: "proof"}
	checkpoint := r.Checkpoint{Index: 9, Epoch: 8, Digest: "chain", Checksum: "hash", State: []byte{0, 0xff}, Streamed: true, Size: 2}
	topology := rivulet.Topology{
		Format: 1, Revision: 10,
		Nodes:      map[string]rivulet.NodeInfo{"a": {ID: "a", Endpoint: "tcp://host:1"}},
		Groups:     map[string]rivulet.GroupInfo{"g": {ID: "g", Primary: "a", Epoch: 8, Followers: []string{}, Recovering: map[string]uint64{"b": 7}, Switch: &rivulet.SwitchIntent{OldPrimary: "b", NewPrimary: "a", PreviousEpoch: 7}, Policy: &rivulet.ReplicationPolicy{Kind: "count", Count: 1, Condition: "durable"}}},
		Rejoins:    map[string]rivulet.RejoinOperation{},
		Placements: map[string]rivulet.PlacementOperation{"op": {Plan: rivulet.PlacementPlan{ID: "op", Followers: []string{"a"}, Policy: rivulet.ReplicationPolicy{Count: 2}}, Stage: rivulet.PlacementCopying}},
	}
	for _, value := range []any{
		true, false, int64(math.MinInt64), uint64(math.MaxUint64), "节点\x00\xff",
		[]byte(nil), []byte{}, []byte{0, 0xff}, []string(nil), []string{}, []string{"a", "b"},
		map[string]uint64(nil), map[string]uint64{}, map[string]uint64{"b": 2, "a": 1},
		(*struct{})(nil), &struct{}{}, struct{}{},
		Request{Group: "g", Method: "replicate", Data: []byte{0, 0xff}, Upload: true, Streaming: true, Size: 2},
		response{Error: &Error{Code: "in_doubt", Message: "unknown\x00outcome"}},
		response{Data: []byte{}, Stream: true, Size: 100},
		entry, []r.Entry{entry}, []r.Receipt{{ID: "n", Epoch: 8, Committed: 9}},
		r.Frame{Group: "g", Epoch: 8, Entries: []r.Entry{entry}, Commit: 9, PreviousIndex: 8, PreviousDigest: "prev", Probe: true, Snapshot: []byte{0xff}},
		r.Result{Data: []byte{0, 0xff}, Degraded: true},
		r.Status{ID: "n", Group: "g", Role: rivulet.Primary, Epoch: 8, Available: true, Persistent: true, ControlRole: rivulet.Maintenance},
		r.ElectionProbe{Node: "n", Group: "g", Priority: -10},
		r.VoteRequest{Group: "g", Candidate: "n", Epoch: 8, PreVote: true, TransferDigest: "proof", TransferIndex: 9},
		r.VoteReply{Node: "n", Epoch: 8, Granted: true},
		r.AppendRequest{Group: "g", Epoch: 8, Entries: []r.Entry{entry}, References: []r.LogReference{{Index: 9, Epoch: 8, Digest: "digest"}}, Sources: []string{"n"}},
		r.AppendReply{Node: "n", Epoch: 8, Match: 9, Success: true},
		r.FetchRequest{Group: "g", First: 1, End: 10},
		r.ConsensusSnapshot{Group: "g", Epoch: 8, Checkpoint: checkpoint},
		r.CheckpointFrame{Group: "g", Epoch: 8, Checkpoint: checkpoint},
		r.LeadershipTransfer{Group: "g", Epoch: 8}, anchor,
		r.Archive{Format: 1, Source: "n", Group: "g", Epoch: 8, Checkpoint: checkpoint, Anchor: &anchor},
		r.TransferOptions{BytesPerSecond: 1024, MaxBytes: 1 << 20, Concurrency: 2}, topology,
	} {
		t.Run(fmt.Sprintf("%T/%v", value, reflect.TypeOf(value).Kind()), func(t *testing.T) {
			b, err := Encode(value)
			if err != nil {
				t.Fatal(err)
			}
			out := reflect.New(reflect.TypeOf(value))
			if err := Decode(b, out.Interface()); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(value, out.Elem().Interface()) {
				t.Fatalf("round trip: %#v != %#v", value, out.Elem().Interface())
			}
			// Canonical map ordering makes repeated encodes stable.
			again, err := Encode(out.Elem().Interface())
			if err != nil || !bytes.Equal(b, again) {
				t.Fatal("unstable encoding", err)
			}
		})
	}
}

func TestBinaryRejectsMalformed(t *testing.T) {
	valid, err := Encode(r.AppendRequest{Group: "g", Entries: []r.Entry{{LSN: 1, Data: []byte{0xff}}}, Sources: []string{"n"}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(valid); i++ {
		var out r.AppendRequest
		if err := Decode(valid[:i], &out); err == nil {
			t.Fatalf("accepted truncation at %d", i)
		}
	}
	var out r.AppendRequest
	if err := Decode(append(bytes.Clone(valid), 0), &out); err == nil {
		t.Fatal("accepted trailing bytes")
	}
	for _, test := range []struct {
		data   []byte
		target any
	}{
		{[]byte{2}, new(bool)}, {[]byte{2}, new(*struct{})},
		{[]byte{0xff, 0xff, 0xff, 0xff}, new(string)},
		{[]byte{0xff, 0xff, 0xff, 0xff}, new([]byte)},
		{[]byte{0xff, 0xff, 0xff, 0xff}, new([]r.Entry)},
		{[]byte{0xff, 0xff, 0xff, 0xff}, new(map[string]rivulet.GroupInfo)},
		{bytes.Repeat([]byte{0xff}, 8), new(uint8)},
		{nil, nil}, {nil, (*string)(nil)}, {nil, "value"},
	} {
		if err := Decode(test.data, test.target); err == nil {
			t.Fatalf("accepted malformed %T: %x", test.target, test.data)
		}
	}
	// Duplicate map keys cannot silently overwrite a topology entry.
	duplicate, _ := hex.DecodeString("000000030000000161000000000000000100000001610000000000000002")
	var m map[string]uint64
	if err := Decode(duplicate, &m); err == nil {
		t.Fatal("accepted duplicate map key")
	}
	for _, input := range []any{make(chan int), struct{ private int }{}, []struct{}{{}}, map[int]string{1: "a"}} {
		if _, err := Encode(input); err == nil {
			t.Fatalf("accepted unsupported schema %T", input)
		}
	}
	type recursive struct{ Next *recursive }
	if _, err := Encode(recursive{}); err == nil {
		t.Fatal("accepted recursive schema")
	}
	if _, err := encode([]byte{1, 2}, 5); err == nil {
		t.Fatal("ignored encoding limit")
	}
}

func TestBinaryRPCPreservesRawBytes(t *testing.T) {
	want := bytes.Repeat([]byte{0, 0xff, '\r', '\n'}, 220)
	s := testServer(t, ServerOptions{MaxFrameBytes: 1024, Handler: func(_ context.Context, req Request) (Operation, error) {
		var input []byte
		if err := Decode(req.Data, &input); err != nil {
			return nil, err
		}
		if !bytes.Equal(input, want) {
			t.Error("request bytes changed")
		}
		return func(io.Reader) (Reply, error) { return Reply{Value: input}, nil }, nil
	}})
	c := NewClient(ClientOptions{MaxFrameBytes: 1024})
	defer c.Close()
	var out []byte
	if err := c.Call(context.Background(), s.URL(), "g", "echo", want, &out); err != nil || !bytes.Equal(want, out) {
		t.Fatal("raw binary RPC", err)
	}
	// Base64 alone would exceed this frame limit, before JSON metadata.
	if len(want)*4/3 <= 1024 {
		t.Fatal("fixture too small")
	}
}

func TestBinaryByteSlicesStayWithinTheirFields(t *testing.T) {
	in := []r.Entry{{LSN: 1, Data: []byte{1, 2}}, {LSN: 2, Data: []byte{3, 4}}}
	b, err := Encode(in)
	if err != nil {
		t.Fatal(err)
	}
	var out []r.Entry
	if err := Decode(b, &out); err != nil {
		t.Fatal(err)
	}
	for _, entry := range out {
		if cap(entry.Data) != len(entry.Data) {
			t.Fatal("byte slice can overwrite the next field through append")
		}
	}
	// The application can append to a decoded payload without changing the
	// remaining encoded fields or another payload in the same frame.
	before := bytes.Clone(b)
	out[0].Data = append(out[0].Data, 0xff)
	if !bytes.Equal(b, before) || !bytes.Equal(out[1].Data, in[1].Data) {
		t.Fatal("append corrupted the shared frame")
	}
}

func FuzzBinaryDecode(f *testing.F) {
	for _, value := range []any{r.AppendRequest{}, r.AppendRequest{Entries: []r.Entry{{LSN: 1, Data: []byte{0, 0xff}}}}, rivulet.Topology{}, response{Error: &Error{Code: "invalid", Message: "x"}}} {
		b, err := Encode(value)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > 4096 {
			return
		}
		for _, target := range []any{new(r.AppendRequest), new(rivulet.Topology), new(response)} {
			if err := Decode(b, target); err == nil {
				again, err := Encode(reflect.ValueOf(target).Elem().Interface())
				if err != nil {
					t.Fatal(err)
				}
				roundTrip := reflect.New(reflect.ValueOf(target).Elem().Type()).Interface()
				if err := Decode(again, roundTrip); err != nil || !reflect.DeepEqual(target, roundTrip) {
					t.Fatalf("unstable decode: %v", err)
				}
			}
		}
	})
}

func BenchmarkReplicationCodec(b *testing.B) {
	for _, n := range []int{1, 64} {
		in := r.AppendRequest{Group: "g", Configuration: "config", Leader: "n1", Epoch: 8, PreviousIndex: 9, PreviousEpoch: 8, Commit: 9, PreviousDigest: strings.Repeat("a", 64)}
		for i := 0; i < n; i++ {
			in.Entries = append(in.Entries, r.Entry{LSN: uint64(10 + i), Epoch: 8, Previous: strings.Repeat("a", 64), Digest: strings.Repeat("b", 64), Data: bytes.Repeat([]byte{0, 0xff, '\n', 'x'}, 256)})
		}
		binaryData, err := Encode(in)
		if err != nil {
			b.Fatal(err)
		}
		jsonData, err := json.Marshal(in)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			for _, mode := range []string{"BinaryEncode", "JSONEncode", "BinaryDecode", "JSONDecode"} {
				b.Run(mode, func(b *testing.B) {
					b.ReportAllocs()
					data := binaryData
					if strings.HasPrefix(mode, "JSON") {
						data = jsonData
					}
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						var err error
						switch mode {
						case "BinaryEncode":
							_, err = Encode(in)
						case "JSONEncode":
							_, err = json.Marshal(in)
						case "BinaryDecode":
							var out r.AppendRequest
							err = Decode(binaryData, &out)
						case "JSONDecode":
							var out r.AppendRequest
							err = json.Unmarshal(jsonData, &out)
						}
						if err != nil {
							b.Fatal(err)
						}
					}
					b.ReportMetric(float64(len(data)), "wire-B")
				})
			}
		})
	}
}
