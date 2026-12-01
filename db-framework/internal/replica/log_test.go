package replica

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	core "dbplan/framework/api"
	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

type measuredEngine struct {
	storage.Engine
	maxBatch int
	maxBytes int
}

func (e *measuredEngine) Write(updates []storage.Update) error {
	if len(updates) > e.maxBatch {
		e.maxBatch = len(updates)
	}
	bytes := 0
	for _, u := range updates {
		bytes += len(u.Value)
	}
	if bytes > e.maxBytes {
		e.maxBytes = bytes
	}
	return e.Engine.Write(updates)
}
func TestEngineLogWritesIndividualRecordsAndChecksMetadata(t *testing.T) {
	engine := &measuredEngine{Engine: storage.NewMemory()}
	defer engine.Close()
	n, err := New(Options{Options: r.Options{ID: "p", Group: "g", Epoch: 1, Role: Primary}, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		if _, err = n.Execute(context.Background(), core.Command{Op: "rollback", ID: string(rune('a' + i))}); err != nil {
			t.Fatal(err)
		}
	}
	if engine.maxBatch > 1 || engine.maxBytes > 4096 {
		t.Fatal("ordinary command rewrote full replication image", engine.maxBatch, engine.maxBytes)
	}
	_ = n.Close()
	if legacy, err := engine.Get([]byte("replica/g/state")); err != nil || legacy != nil {
		t.Fatal("new log wrote legacy full mirror", err)
	}
	log, err := openEngineLog(engine, "g")
	if err != nil {
		t.Fatal(err)
	}
	state, err := log.Load()
	if err != nil || state.Metadata.Commit != 30 {
		t.Fatal(state.Metadata, err)
	}
	_ = log.Close()
	values, err := engine.Scan([]byte("replica-log/v3/"))
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range values {
		if string(p.Key[len(p.Key)-8:]) == "metadata" {
			var envelope logEnvelope
			if err = json.Unmarshal(p.Value, &envelope); err != nil {
				t.Fatal(err)
			}
			// Modify valid JSON without changing its old checksum.
			envelope.Data = []byte(`{"ID":"p","Group":"g","Epoch":1,"Role":"primary","Commit":0}`)
			bad, err := json.Marshal(envelope)
			if err != nil {
				t.Fatal(err)
			}
			if err = engine.Write([]storage.Update{{Key: p.Key, Value: bad}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err = openEngineLog(engine, "g"); !errors.Is(err, r.ErrCorruptLog) {
		t.Fatal("metadata corruption not detected", err)
	}
}
