package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"reflect"
	"testing"
	"time"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/examples/internal/demoutil"
	"github.com/koleter/rivulet/internal/testcert"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/topologytcp"
)

func TestManagerProcessHelper(t *testing.T) {
	input := os.Getenv("RIVULET_MANAGER_CHILD")
	if input == "" {
		return
	}
	var o options
	if err := json.Unmarshal([]byte(input), &o); err != nil {
		t.Fatal(err)
	}
	if err := serve(context.Background(), o, os.Stdout, os.Stderr); err != nil {
		t.Fatal(err)
	}
}

func TestManagerProcessTracksTransfersFailuresAndRestarts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := demoutil.StartCluster(demoutil.ClusterOptions{Directory: t.TempDir(), Groups: []string{"a", "b", "c"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	o := options{Directory: t.TempDir(), Address: "127.0.0.1:0", Peers: c.URLs, Groups: []string{"a", "b", "c"}, Interval: 30 * time.Millisecond}
	input, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	start := func() (*exec.Cmd, *topologytcp.Client) {
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestManagerProcessHelper$")
		cmd.Env = append(os.Environ(), "RIVULET_MANAGER_CHILD="+string(input))
		stdout, e := cmd.StdoutPipe()
		if e != nil {
			t.Fatal(e)
		}
		// File logging avoids concurrent reads from a bytes.Buffer while the child
		// is still writing diagnostics, including under the race detector.
		log, e := os.CreateTemp(t.TempDir(), "manager-*.log")
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { _ = log.Close() })
		cmd.Stderr = log
		if e = cmd.Start(); e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		var ready struct{ URL string }
		if e = json.NewDecoder(stdout).Decode(&ready); e != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			b, _ := os.ReadFile(log.Name())
			t.Fatalf("manager startup: %v %s", e, b)
		}
		client := topologytcp.NewClient(topologytcp.ClientOptions{URL: ready.URL})
		t.Cleanup(func() { _ = client.Close() })
		return cmd, client
	}
	cmd, client := start()
	snapshot, err := client.Snapshot(ctx)
	if err != nil || len(snapshot.Groups) != 3 {
		t.Fatal(snapshot, err)
	}
	// A second process/owner must not write the same metadata directory.
	short, stop := context.WithTimeout(ctx, 80*time.Millisecond)
	other, e := openManager(short, o)
	stop()
	if e == nil {
		other.close()
		t.Fatal("two active metadata owners")
	}
	if !errors.Is(e, context.DeadlineExceeded) {
		t.Fatal(e)
	}
	old := snapshot.Groups["a"]
	target := "n2"
	if target == old.Primary {
		target = "n3"
	}
	if err = transfer(ctx, snapshot, "a", target, nil); err != nil {
		t.Fatal(err)
	}
	waitView := func(check func(rivulet.Topology) bool) rivulet.Topology {
		var view rivulet.Topology
		if err := demoutil.Wait(ctx, func() error {
			v, e := client.Snapshot(ctx)
			if e != nil {
				return e
			}
			if !check(v) {
				return fmt.Errorf("waiting for topology revision after %d", snapshot.Revision)
			}
			view = v
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return view
	}
	snapshot = waitView(func(v rivulet.Topology) bool {
		return v.Groups["a"].Primary == target && v.Groups["a"].Epoch > old.Epoch
	})
	transferredEpoch := snapshot.Groups["a"].Epoch
	c.Stop(target) // one physical process hosts all three groups
	snapshot = waitView(func(v rivulet.Topology) bool {
		for _, g := range v.Groups {
			if g.Primary == target {
				return false
			}
		}
		return v.Groups["a"].Epoch > transferredEpoch
	})
	if err = cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	// Data-plane writes continue while the metadata publisher is stopped.
	p, _, err := c.Primary(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(counter.Command{ID: "manager-down", Delta: 7})
	if _, err = p.Execute(ctx, b); err != nil {
		t.Fatal(err)
	}
	cmd, client = start()
	_ = cmd
	loaded, err := client.Snapshot(ctx)
	if err != nil || loaded.Revision < snapshot.Revision || loaded.Groups["a"].Epoch < snapshot.Groups["a"].Epoch {
		t.Fatal("restart regressed topology", loaded, err)
	}
	result, err := p.Query(ctx, []byte("value"))
	if err != nil {
		t.Fatal(err)
	}
	var value counter.Result
	if err = json.Unmarshal(result.Data, &value); err != nil || value.Value != 7 {
		t.Fatal(string(result.Data), err)
	}
}

func TestManagerRetainsConfirmedTopologyWithoutMajority(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := demoutil.StartCluster(demoutil.ClusterOptions{Directory: t.TempDir(), Groups: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, primary, err := c.Primary(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	partial := map[string]string{"n1": c.URLs["n1"], "n2": c.URLs["n2"]}
	bad, err := openManager(ctx, options{Directory: t.TempDir(), Peers: partial, Groups: []string{"a"}, Interval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = bad.refresh(ctx)
	bad.close()
	if !errors.Is(err, errConfiguration) {
		t.Fatal("incomplete voter set accepted", err)
	}
	m, err := openManager(ctx, options{Directory: t.TempDir(), Peers: c.URLs, Groups: []string{"a"}, Interval: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	if _, err = m.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := m.store.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if changed, e := m.refresh(ctx); changed || e != nil {
		t.Fatal("unchanged view created a revision", changed, e)
	}
	for _, id := range c.IDs {
		if id != primary.ID {
			c.Stop(id)
		}
	}
	if _, err = m.refresh(ctx); !errors.Is(err, errObservation) {
		t.Fatal("missing majority accepted", err)
	}
	after, err := m.store.Snapshot(ctx)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("unconfirmed view published", after, err)
	}
}

func TestManagerMTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	a := testcert.New(t)
	c, err := demoutil.StartCluster(demoutil.ClusterOptions{Directory: t.TempDir(), Groups: []string{"a"}, ServerTLS: a.Server(t, true), ClientTLS: a.Client(t, true)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	reader, writer := io.Pipe()
	defer reader.Close()
	// Plaintext peer configuration must fail before attempting a TLS connection.
	if m, e := openManager(ctx, options{Directory: t.TempDir(), Peers: c.URLs, Groups: []string{"a"}, Interval: time.Second}); e == nil {
		m.close()
		t.Fatal("TLS peers accepted without TLS configuration")
	}
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	o := options{Directory: t.TempDir(), Address: "127.0.0.1:0", Peers: c.URLs, Groups: []string{"a"}, Interval: 50 * time.Millisecond, TLS: a.Server(t, true)}
	go func() { err := serve(serveCtx, o, writer, io.Discard); _ = writer.CloseWithError(err); done <- err }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	var ready struct{ URL string }
	if err = json.NewDecoder(reader).Decode(&ready); err != nil {
		t.Fatal(err)
	}
	client := topologytcp.NewClient(topologytcp.ClientOptions{URL: ready.URL, TLSConfig: a.Client(t, true)})
	defer client.Close()
	snapshot, err := client.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	target := "n2"
	if snapshot.Groups["a"].Primary == target {
		target = "n3"
	}
	if err = transfer(ctx, snapshot, "a", target, a.Client(t, true)); err != nil {
		t.Fatal(err)
	}
	unauthorized := topologytcp.NewClient(topologytcp.ClientOptions{URL: ready.URL, TLSConfig: a.Client(t, false)})
	defer unauthorized.Close()
	if _, err = unauthorized.Snapshot(ctx); err == nil {
		t.Fatal("client without identity accepted")
	}
}
