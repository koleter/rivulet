// Package platform supplies a local process supervisor and an authenticated
// remote adapter for rivulet.Fencer and the manager's idempotent Start hook.
package platform

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"github.com/koleter/rivulet"
)

// Spec is declared by the operator, never supplied in an HTTP request. The child
// must hold LockPath for its whole lifetime and stop when supervisor FD 3 closes.
// The dbplan serve command implements both parts of this contract.
type Spec struct {
	ID, Executable, Directory, LockPath string
	Args                                []string
}
type Options struct {
	Directory, Token string
	Targets          []Spec
	Verify           func(context.Context, rivulet.ManagementToken) error
}
type Status struct {
	Node, Instance, State string
	PID                   int
	Generation            uint64
	Domain                string
}
type target struct {
	mu       sync.Mutex
	spec     Spec
	status   Status
	cmd      *exec.Cmd
	done     chan struct{}
	lifeline *os.File
	log      *os.File
}
type Agent struct {
	options Options
	targets map[string]*target
	release func() error
	mu      sync.RWMutex
	closed  bool
}

func New(ctx context.Context, o Options) (*Agent, error) {
	if len(o.Token) < 16 || !filepath.IsAbs(o.Directory) || len(o.Targets) == 0 {
		return nil, fmt.Errorf("agent needs absolute state directory, targets and token >=16 bytes")
	}
	if err := os.MkdirAll(o.Directory, 0700); err != nil {
		return nil, err
	}
	release, err := (rivulet.FileOwnership{Path: filepath.Join(o.Directory, "agent.lock")}).Acquire(ctx)
	if err != nil {
		return nil, err
	}
	a := &Agent{options: o, targets: map[string]*target{}, release: release}
	success := false
	defer func() {
		if !success {
			_ = release()
		}
	}()
	for _, s := range o.Targets {
		if s.ID == "" || len(s.ID) > 64 || a.targets[s.ID] != nil || !filepath.IsAbs(s.Executable) || !filepath.IsAbs(s.LockPath) || !filepath.IsAbs(s.Directory) {
			return nil, fmt.Errorf("invalid declared process target")
		}
		if err = os.MkdirAll(filepath.Dir(s.LockPath), 0700); err != nil {
			return nil, err
		}
		t := &target{spec: s, status: Status{Node: s.ID, State: "stopped"}}
		b, e := os.ReadFile(a.statePath(s.ID))
		if e == nil {
			if e = json.Unmarshal(b, &t.status); e != nil || t.status.Node != s.ID {
				return nil, fmt.Errorf("invalid agent receipt")
			}
		} else if !os.IsNotExist(e) {
			return nil, e
		}
		// 不根据持久 PID 杀进程，避免 PID 复用误杀。旧代理死亡会关闭生命管道；
		// 必须取得子进程持有的实例锁，才能证明旧实例已退出并接管此目标。
		probe, cancel := context.WithTimeout(ctx, 15*time.Second)
		unlock, e := (rivulet.FileOwnership{Path: s.LockPath}).Acquire(probe)
		cancel()
		if e != nil {
			return nil, fmt.Errorf("old instance has not stopped: %w", e)
		}
		_ = unlock()
		t.status.State = "stopped"
		t.status.PID = 0
		a.targets[s.ID] = t
		if err = a.save(t); err != nil {
			return nil, err
		}
	}
	success = true
	return a, nil
}
func (a *Agent) statePath(id string) string {
	return filepath.Join(a.options.Directory, hex.EncodeToString([]byte(id))+".json")
}
func (a *Agent) save(t *target) error {
	b, err := json.Marshal(t.status)
	if err != nil {
		return err
	}
	path := a.statePath(t.spec.ID)
	f, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(b)
	syncErr := f.Sync()
	closeErr := f.Close()
	if err = errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err = os.Rename(path+".tmp", path); err != nil {
		return err
	}
	dir, err := os.Open(a.options.Directory)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
func (a *Agent) authorize(ctx context.Context, t *target) error {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	token := rivulet.Token(ctx)
	if a.options.Verify != nil {
		if err := a.options.Verify(ctx, token); err != nil {
			return err
		}
	}
	if t.status.Generation > 0 && (token.Domain != t.status.Domain || token.Generation < t.status.Generation) {
		return fmt.Errorf("stale management generation")
	}
	if token.Generation > t.status.Generation {
		t.status.Generation = token.Generation
		t.status.Domain = token.Domain
		return a.save(t)
	}
	return nil
}
func (a *Agent) Status(ctx context.Context, node string) (Status, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Status{}, fmt.Errorf("agent closed")
	}
	t := a.targets[node]
	if t == nil {
		return Status{}, fmt.Errorf("undeclared target")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := a.authorize(ctx, t); err != nil {
		return Status{}, err
	}
	return t.status, nil
}
func (a *Agent) Start(ctx context.Context, node string) (Status, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Status{}, fmt.Errorf("agent closed")
	}
	t := a.targets[node]
	if t == nil {
		return Status{}, fmt.Errorf("undeclared target")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := a.authorize(ctx, t); err != nil {
		return t.status, err
	}
	if t.cmd != nil {
		select {
		case <-t.done:
			t.cmd = nil
		default:
			return t.status, nil
		}
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return t.status, err
	}
	t.status.Instance = hex.EncodeToString(nonce[:])
	t.status.State = "starting"
	t.status.PID = 0
	if err := a.save(t); err != nil {
		return t.status, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return t.status, err
	}
	defer reader.Close()
	log, err := os.OpenFile(filepath.Join(a.options.Directory, hex.EncodeToString([]byte(node))+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		_ = writer.Close()
		return t.status, err
	}
	cmd := exec.Command(t.spec.Executable, t.spec.Args...)
	cmd.Dir = t.spec.Directory
	cmd.ExtraFiles = []*os.File{reader}
	cmd.Stdout = log
	cmd.Stderr = log
	cmd.Env = append(os.Environ(), "DBPLAN_INSTANCE="+t.status.Instance)
	if err = rivulet.CheckOwnership(ctx); err == nil && a.options.Verify != nil {
		err = a.options.Verify(ctx, rivulet.Token(ctx))
	}
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		_ = writer.Close()
		_ = log.Close()
		return t.status, err
	}
	t.cmd = cmd
	t.done = make(chan struct{})
	t.lifeline = writer
	t.log = log
	t.status.State = "running"
	t.status.PID = cmd.Process.Pid
	done := t.done
	instance := t.status.Instance
	go func() {
		_ = cmd.Wait()
		_ = writer.Close()
		_ = log.Close()
		close(done)
		a.mu.RLock()
		defer a.mu.RUnlock()
		if a.closed {
			return
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.status.Instance == instance {
			t.status.State = "stopped"
			t.status.PID = 0
			_ = a.save(t)
		}
	}()
	if err = a.save(t); err != nil {
		_ = cmd.Process.Kill()
		<-done
		return t.status, err
	}
	return t.status, nil
}

// Stop fences exactly the observed instance; a delayed request cannot kill its successor.
func (a *Agent) Stop(ctx context.Context, node, instance string) (Status, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.closed {
		return Status{}, fmt.Errorf("agent closed")
	}
	t := a.targets[node]
	if t == nil {
		return Status{}, fmt.Errorf("undeclared target")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if err := a.authorize(ctx, t); err != nil {
		return t.status, err
	}
	if instance == "" || instance != t.status.Instance {
		return t.status, fmt.Errorf("stale instance identity")
	}
	if t.cmd != nil {
		_ = t.lifeline.Close()
		_ = t.cmd.Process.Kill()
		select {
		case <-t.done:
		case <-ctx.Done():
			return t.status, ctx.Err()
		}
		t.cmd = nil
	}
	t.status.State = "stopped"
	t.status.PID = 0
	return t.status, a.save(t)
}
func (a *Agent) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil
	}
	a.closed = true
	for _, t := range a.targets {
		t.mu.Lock()
		if t.cmd != nil {
			_ = t.lifeline.Close()
			_ = t.cmd.Process.Kill()
			<-t.done
			t.cmd = nil
		}
		t.status.State = "stopped"
		t.status.PID = 0
		_ = a.save(t)
		t.mu.Unlock()
	}
	return a.release()
}
func (a *Agent) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if subtle.ConstantTimeCompare([]byte(req.Header.Get("Authorization")), []byte("Bearer "+a.options.Token)) != 1 {
			http.Error(w, "unauthorized", 401)
			return
		}
		if req.Method != "POST" {
			http.Error(w, "POST required", 405)
			return
		}
		var in struct{ Node, Instance string }
		decoder := json.NewDecoder(io.LimitReader(req.Body, 4096))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&in); err != nil {
			http.Error(w, "invalid request", 400)
			return
		}
		ctx := req.Context()
		var token rivulet.ManagementToken
		if raw := req.Header.Get("X-DBPlan-Management"); raw != "" {
			if err := json.Unmarshal([]byte(raw), &token); err != nil {
				http.Error(w, "invalid token", 403)
				return
			}
		}
		ctx = rivulet.WithManagementToken(ctx, token, nil)
		var out Status
		var err error
		switch req.URL.Path {
		case "/v1/status":
			out, err = a.Status(ctx, in.Node)
		case "/v1/start":
			out, err = a.Start(ctx, in.Node)
		case "/v1/stop":
			out, err = a.Stop(ctx, in.Node, in.Instance)
		default:
			http.NotFound(w, req)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), 409)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
}
