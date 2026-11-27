package platform

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/koleter/rivulet"
)

// The helper honors the same lifetime-lock and lifeline contract as dbplan serve.
func TestAgentChild(t *testing.T) {
	if os.Getenv("DBPLAN_AGENT_CHILD") != "1" {
		return
	}
	lock := os.Getenv("DBPLAN_AGENT_LOCK")
	release, err := (rivulet.FileOwnership{Path: lock}).Acquire(context.Background())
	if err != nil {
		os.Exit(2)
	}
	defer release()
	file := os.NewFile(3, "lifeline")
	var b [1]byte
	_, _ = file.Read(b[:])
	_ = file.Close()
}
func TestAgentFencesExactProcessAndRejectsStaleGeneration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	lock := filepath.Join(dir, "node.lock")
	t.Setenv("DBPLAN_AGENT_CHILD", "1")
	t.Setenv("DBPLAN_AGENT_LOCK", lock)
	agent, err := New(ctx, Options{Directory: dir, Token: "test-agent-token-1234", Targets: []Spec{{ID: "n1", Executable: exe, Directory: dir, LockPath: lock, Args: []string{"-test.run=^TestAgentChild$"}}}, Verify: func(ctx context.Context, token rivulet.ManagementToken) error {
		if token.Domain != "test" || token.Generation < 1 {
			return context.Canceled
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer agent.Close()
	server := httptest.NewServer(agent.Handler())
	defer server.Close()
	client := &Client{Nodes: map[string]Endpoint{"n1": {URL: server.URL, Token: "test-agent-token-1234"}}}
	owned := rivulet.WithManagementToken(ctx, rivulet.ManagementToken{Domain: "test", Generation: 2, Session: 1}, nil)
	if err = client.Start(owned, "n1"); err != nil {
		t.Fatal(err)
	}
	first, err := client.Status(owned, "n1")
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Start(owned, "n1"); err != nil {
		t.Fatal(err)
	}
	same, _ := client.Status(owned, "n1")
	if first.Instance != same.Instance {
		t.Fatal("idempotent start replaced instance")
	}
	if err = client.Fence(owned, "n1", 1); err != nil {
		t.Fatal(err)
	}
	if err = client.Start(owned, "n1"); err != nil {
		t.Fatal(err)
	}
	if _, err = client.Stop(owned, "n1", first.Instance); err == nil {
		t.Fatal("stale stop killed successor")
	}
	stale := rivulet.WithManagementToken(ctx, rivulet.ManagementToken{Domain: "test", Generation: 1, Session: 1}, nil)
	if err = client.Fence(stale, "n1", 1); err == nil {
		t.Fatal("stale generation accepted")
	}
	if err = client.Start(owned, "other"); err == nil {
		t.Fatal("undeclared target accepted")
	}
	unauth := &Client{Nodes: map[string]Endpoint{"n1": {URL: server.URL, Token: "wrong"}}}
	if err = unauth.Start(owned, "n1"); err == nil {
		t.Fatal("bad authentication accepted")
	}
	if err = agent.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := New(ctx, Options{Directory: dir, Token: "test-agent-token-1234", Targets: []Spec{{ID: "n1", Executable: exe, Directory: dir, LockPath: lock}}})
	if err != nil {
		t.Fatal(err)
	}
	_ = reopened.Close()
}
