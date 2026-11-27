package replica

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sync"

	"dbplan/storage"
	r "github.com/koleter/rivulet/replication"
)

// legacyEngineLog reuses the selected engine's atomic batches. Ordinary writes store
// one entry or metadata record, never a complete database state image.
type legacyEngineLog struct {
	mu     sync.Mutex
	engine storage.Engine
	prefix string
	log    r.LogStore
	failed error
}

func openLegacyEngineLog(engine storage.Engine, shard string) (r.LogStore, error) {
	s := &legacyEngineLog{engine: engine, prefix: "replica-log/v3/" + hex.EncodeToString([]byte(shard)) + "/", log: r.NewMemoryLog()}
	meta, err := engine.Get([]byte(s.prefix + "metadata"))
	if err != nil {
		return nil, err
	}
	checkpoint, err := engine.Get([]byte(s.prefix + "checkpoint"))
	if err != nil {
		return nil, err
	}
	entries, err := engine.Scan([]byte(s.prefix + "entry/"))
	if err != nil {
		return nil, err
	}
	if meta == nil {
		if checkpoint != nil || len(entries) != 0 {
			return nil, fmt.Errorf("%w: log metadata missing", r.ErrCorruptLog)
		}
		return s, nil
	}
	var state r.LogState
	if err = decodeLogRecord(meta, &state.Metadata); err != nil {
		return nil, fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
	}
	if checkpoint != nil {
		if err = decodeLogRecord(checkpoint, &state.Checkpoint); err != nil {
			return nil, fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
		}
	}
	for _, pair := range entries {
		var e r.Entry
		if err = decodeLogRecord(pair.Value, &e); err != nil {
			return nil, fmt.Errorf("%w: %v", r.ErrCorruptLog, err)
		}
		if string(pair.Key) != string(s.entryKey(e.LSN)) {
			return nil, fmt.Errorf("%w: log entry key mismatch", r.ErrCorruptLog)
		}
		state.Entries = append(state.Entries, e)
	}
	if err = s.log.Install(state); err != nil {
		return nil, err
	}
	return s, nil
}
func (s *legacyEngineLog) entryKey(index uint64) []byte {
	key := append([]byte(s.prefix+"entry/"), make([]byte, 8)...)
	binary.BigEndian.PutUint64(key[len(key)-8:], index)
	return key
}
func (s *legacyEngineLog) Load() (r.LogState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return r.LogState{}, s.failed
	}
	return s.log.Load()
}
func (s *legacyEngineLog) Read(first, end uint64) ([]r.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return nil, s.failed
	}
	return s.log.Read(first, end)
}
func (s *legacyEngineLog) write(updates []storage.Update) error {
	if s.failed != nil {
		return s.failed
	}
	s.failed = s.engine.Write(updates)
	return s.failed
}
func (s *legacyEngineLog) Append(entries []r.Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if err := s.log.Append(entries); err != nil {
		return err
	}
	var updates []storage.Update
	for _, e := range entries {
		b, err := encodeLogRecord(e)
		if err != nil {
			return err
		}
		updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Value: b})
	}
	return s.write(updates)
}
func (s *legacyEngineLog) SaveMetadata(m r.LogMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	if err := s.log.SaveMetadata(m); err != nil {
		return err
	}
	b, err := encodeLogRecord(m)
	if err != nil {
		return err
	}
	return s.write([]storage.Update{{Key: []byte(s.prefix + "metadata"), Value: b}})
}
func (s *legacyEngineLog) TruncateSuffix(last uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	before, err := s.log.Load()
	if err != nil {
		return err
	}
	if err = s.log.TruncateSuffix(last); err != nil {
		return err
	}
	var updates []storage.Update
	for _, e := range before.Entries {
		if e.LSN > last {
			updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Delete: true})
		}
	}
	return s.write(updates)
}
func (s *legacyEngineLog) Install(state r.LogState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	before, err := s.log.Load()
	if err != nil {
		return err
	}
	if err = s.log.Install(state); err != nil {
		return err
	}
	metadata, err := encodeLogRecord(state.Metadata)
	if err != nil {
		return err
	}
	checkpoint, err := encodeLogRecord(state.Checkpoint)
	if err != nil {
		return err
	}
	updates := []storage.Update{{Key: []byte(s.prefix + "metadata"), Value: metadata}, {Key: []byte(s.prefix + "checkpoint"), Value: checkpoint}}
	for _, e := range before.Entries {
		updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Delete: true})
	}
	for _, e := range state.Entries {
		b, err := encodeLogRecord(e)
		if err != nil {
			return err
		}
		updates = append(updates, storage.Update{Key: s.entryKey(e.LSN), Value: b})
	}
	return s.write(updates)
}
func (s *legacyEngineLog) Sync() error      { s.mu.Lock(); defer s.mu.Unlock(); return s.failed } // Engine.Write already crosses its durability barrier.
func (s *legacyEngineLog) Persistent() bool { return s.engine.Persistent() }
func (s *legacyEngineLog) Close() error     { s.mu.Lock(); defer s.mu.Unlock(); return s.log.Close() } // Engine lifecycle belongs to Framework.

// The envelope also protects metadata and checkpoint boundaries when an engine
// does not itself checksum individual values.
type logEnvelope struct {
	Data     json.RawMessage
	Checksum string
}

func encodeLogRecord(v any) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return json.Marshal(logEnvelope{Data: b, Checksum: r.StateChecksum(b)})
}
func decodeLogRecord(b []byte, v any) error {
	var envelope logEnvelope
	if err := json.Unmarshal(b, &envelope); err != nil {
		return err
	}
	if envelope.Data == nil || r.StateChecksum(envelope.Data) != envelope.Checksum {
		return fmt.Errorf("%w: engine log checksum", r.ErrCorruptLog)
	}
	return json.Unmarshal(envelope.Data, v)
}
