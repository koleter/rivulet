package profile

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The profile supports its own shard/replica metadata, without an external SQL
// database. Reject the removed option rather than silently ignoring it.
func TestExternalMetadataDatabaseConfigIsRejected(t *testing.T) {
	c := clusterConfigs(t, false)[0]
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err = json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["cluster"].(map[string]any)["control_mysql"] = map[string]string{"dsn_env": "UNUSED_CONTROL_DSN", "namespace": "unused"}
	raw, err = json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = Decode(strings.NewReader(string(raw))); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatal("unsupported external metadata config accepted", err)
	}
	path := filepath.Join(t.TempDir(), "agent.json")
	if err = os.WriteFile(path, []byte(`{"control_mysql":{"dsn_env":"UNUSED_CONTROL_DSN","namespace":"unused"}}`), 0600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err = DecodeAgent(file); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatal("agent accepted external metadata database config", err)
	}
}
