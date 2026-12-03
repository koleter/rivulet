// Command manager observes real replication groups and publishes a durable
// topology over TCP. Elections remain with the groups themselves.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/examples/internal/demoutil"
	"github.com/koleter/rivulet/replication/tcptransport"
	"github.com/koleter/rivulet/topologytcp"
)

type options struct {
	Directory, Address string
	Peers              map[string]string
	Groups             []string
	Interval           time.Duration
	TLS                *tls.Config
}

type manager struct {
	options options
	store   *rivulet.StoredTopology
	clients map[string]map[string]*tcptransport.Client
	release func() error
}

var errObservation = errors.New("group observation unavailable")
var errConfiguration = errors.New("unexpected group configuration")

func openManager(ctx context.Context, o options) (_ *manager, err error) {
	if o.Directory == "" || len(o.Peers) == 0 || len(o.Groups) == 0 || o.Interval <= 0 {
		return nil, fmt.Errorf("directory, peers, groups and a positive interval required")
	}
	seen := map[string]bool{}
	for _, group := range o.Groups {
		if group == "" || seen[group] {
			return nil, fmt.Errorf("empty or duplicate group")
		}
		seen[group] = true
	}
	for id, endpoint := range o.Peers {
		u, e := url.Parse(endpoint)
		if e != nil || id == "" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("invalid peer %q", id)
		}
		want := "tcp"
		if o.TLS != nil {
			want = "tls"
		}
		if u.Scheme != want {
			return nil, fmt.Errorf("peers must use %s://host:port", want)
		}
	}
	file, err := rivulet.OpenFileStore(rivulet.FileStoreOptions{Path: filepath.Join(o.Directory, "topology.state")})
	if err != nil {
		return nil, err
	}
	ownership := rivulet.FileOwnership{Path: filepath.Join(o.Directory, "manager.lock")}
	// Hold the lock for the full process lifetime, including all external probes.
	_, release, err := rivulet.AcquireManagement(ctx, ownership)
	if err != nil {
		return nil, err
	}
	m := &manager{options: o, release: release, clients: map[string]map[string]*tcptransport.Client{}}
	defer func() {
		if err != nil {
			m.close()
		}
	}()
	m.store, err = rivulet.NewStoredTopology(rivulet.TopologyOptions{Store: file})
	if err != nil {
		return nil, err
	}
	t, err := m.store.Snapshot(ctx)
	if err != nil {
		return nil, err
	}
	if t.Revision != 0 {
		if len(t.Nodes) != len(o.Peers) || len(t.Groups) != len(o.Groups) {
			return nil, fmt.Errorf("stored membership differs from flags; use the original configuration")
		}
		for id, endpoint := range o.Peers {
			if t.Nodes[id].Endpoint != endpoint {
				return nil, fmt.Errorf("stored endpoint differs for %s", id)
			}
		}
		for _, g := range o.Groups {
			if t.Groups[g].ID != g {
				return nil, fmt.Errorf("stored groups differ from flags")
			}
		}
	}
	for _, group := range o.Groups {
		m.clients[group] = map[string]*tcptransport.Client{}
		for id, endpoint := range o.Peers {
			m.clients[group][id] = tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{endpoint}, Group: group, TLSConfig: o.TLS, Timeout: 500 * time.Millisecond})
		}
	}
	return m, nil
}

func (m *manager) close() {
	for _, peers := range m.clients {
		for _, c := range peers {
			_ = c.Close()
		}
	}
	if m.release != nil {
		_ = m.release()
	}
}

// observe requires a live majority barrier on the advertised primary. A stale
// isolated primary's Status alone is insufficient to publish a routing change.
func (m *manager) observe(ctx context.Context, group string) (rivulet.GroupInfo, error) {
	type reply struct {
		id  string
		s   rivulet.Status
		err error
	}
	replies := make(chan reply, len(m.options.Peers))
	for id, c := range m.clients[group] {
		go func(id string, c *tcptransport.Client) { s, err := c.Status(ctx); replies <- reply{id, s, err} }(id, c)
	}
	var best rivulet.Status
	var highest uint64
	// The demo pins the same group+sorted-voters configuration identity used by
	// the current protocol, so an incomplete -peers list cannot publish a group.
	ids := make([]string, 0, len(m.options.Peers))
	for id := range m.options.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	encoded, _ := json.Marshal(struct {
		Group  string
		Voters []string
	}{group, ids})
	expectedConfiguration := fmt.Sprintf("%x", sha256.Sum256(encoded))
	ambiguous := false
	for range m.options.Peers {
		r := <-replies
		if r.err != nil {
			continue
		}
		if r.s.ID != r.id || r.s.Group != group || r.s.Configuration != expectedConfiguration {
			return rivulet.GroupInfo{}, fmt.Errorf("%w: %s at %s", errConfiguration, group, r.id)
		}
		if r.s.Epoch > highest {
			highest = r.s.Epoch
		}
		if r.s.Available && r.s.Role == rivulet.Primary {
			if r.s.Epoch > best.Epoch {
				best = r.s
				ambiguous = false
			} else if r.s.Epoch == best.Epoch && r.id != best.ID {
				ambiguous = true
			}
		}
	}
	if best.ID == "" || best.Epoch < highest || ambiguous {
		return rivulet.GroupInfo{}, fmt.Errorf("no unambiguous current primary in %s", group)
	}
	c := m.clients[group][best.ID]
	if err := c.Flush(ctx); err != nil {
		return rivulet.GroupInfo{}, fmt.Errorf("%s majority barrier: %w", group, err)
	}
	current, err := c.Status(ctx)
	if err != nil {
		return rivulet.GroupInfo{}, err
	}
	if current.ID != best.ID || current.Group != group || current.Epoch != best.Epoch || current.Role != rivulet.Primary || !current.Available {
		return rivulet.GroupInfo{}, fmt.Errorf("%s leader changed during observation", group)
	}
	followers := []string{}
	for id := range m.options.Peers {
		if id != best.ID {
			followers = append(followers, id)
		}
	}
	sort.Strings(followers)
	return rivulet.GroupInfo{ID: group, Primary: best.ID, Followers: followers, Epoch: best.Epoch, RequireDurable: true}, nil
}

// refresh preserves the last confirmed view of unavailable groups. It never
// allocates epochs or changes replica roles itself.
func (m *manager) refresh(ctx context.Context) (bool, error) {
	t, err := m.store.Snapshot(ctx)
	if err != nil {
		return false, err
	}
	first := t.Revision == 0
	if first {
		t = rivulet.Topology{Format: 1, Nodes: map[string]rivulet.NodeInfo{}, Groups: map[string]rivulet.GroupInfo{}, Rejoins: map[string]rivulet.RejoinOperation{}}
		for id, endpoint := range m.options.Peers {
			t.Nodes[id] = rivulet.NodeInfo{ID: id, Endpoint: endpoint}
		}
	}
	changed := false
	var observationErr error
	for _, group := range m.options.Groups {
		g, e := m.observe(ctx, group)
		if e != nil {
			if errors.Is(e, errConfiguration) {
				return false, e
			}
			observationErr = e
			continue
		}
		old := t.Groups[group]
		if g.Epoch < old.Epoch || (g.Epoch == old.Epoch && old.Primary != "" && g.Primary != old.Primary) {
			observationErr = fmt.Errorf("refusing regressed/conflicting leader for %s", group)
			continue
		}
		if !reflect.DeepEqual(g, old) {
			t.Groups[group] = g
			changed = true
		}
	}
	if first && len(t.Groups) != len(m.options.Groups) {
		return false, errors.Join(errObservation, observationErr)
	}
	if changed {
		revision := t.Revision
		t.Revision++
		if err = m.store.CompareAndSwap(ctx, revision, t); err != nil {
			return false, err
		}
	}
	if observationErr != nil {
		return changed, errors.Join(errObservation, observationErr)
	}
	return changed, nil
}

func serve(ctx context.Context, o options, out, diagnostics io.Writer) error {
	m, err := openManager(ctx, o)
	if err != nil {
		return err
	}
	defer m.close()
	// A fresh store is published only after every configured group is observed.
	for {
		_, err = m.refresh(ctx)
		if err == nil {
			break
		}
		if !errors.Is(err, errObservation) {
			return err
		}
		t, e := m.store.Snapshot(ctx)
		if e != nil {
			return e
		}
		if t.Revision > 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	s, err := topologytcp.Start(topologytcp.ServerOptions{Address: o.Address, Provider: m.store, TLSConfig: o.TLS})
	if err != nil {
		return err
	}
	defer s.Close(context.Background())
	if err = json.NewEncoder(out).Encode(struct{ URL string }{s.URL()}); err != nil {
		return err
	}
	ticker := time.NewTicker(o.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-s.Errors:
			return err
		case <-ticker.C:
			changed, e := m.refresh(ctx)
			if ctx.Err() != nil {
				return nil
			}
			if e != nil {
				if !errors.Is(e, errObservation) {
					return e
				}
				fmt.Fprintln(diagnostics, "observation:", e)
			}
			if changed {
				t, e := m.store.Snapshot(ctx)
				if e != nil {
					return e
				}
				fmt.Fprintf(diagnostics, "topology revision=%d\n", t.Revision)
			}
		}
	}
}

func pairs(input string) (map[string]string, error) {
	out := map[string]string{}
	for _, part := range strings.Split(input, ",") {
		id, endpoint, ok := strings.Cut(part, "=")
		if !ok || id == "" || endpoint == "" || out[id] != "" {
			return nil, fmt.Errorf("peers must be unique node=url pairs")
		}
		out[id] = endpoint
	}
	return out, nil
}

func transfer(ctx context.Context, t rivulet.Topology, group, target string, secure *tls.Config) error {
	g, ok := t.Groups[group]
	if !ok || !rivulet.Contains(append([]string{g.Primary}, g.Followers...), target) {
		return fmt.Errorf("unknown group or transfer target")
	}
	urls := []string{t.Nodes[g.Primary].Endpoint}
	for _, id := range g.Followers {
		urls = append(urls, t.Nodes[id].Endpoint)
	}
	c := tcptransport.NewClient(tcptransport.ClientOptions{URLs: urls, Group: group, DiscoverLeader: true, TLSConfig: secure})
	defer c.Close()
	return c.TransferLeadership(ctx, target)
}

func run() error {
	action := flag.String("action", "serve", "serve, snapshot or transfer")
	listen := flag.String("listen", "127.0.0.1:7100", "topology listen address")
	directory := flag.String("dir", "data/manager", "exclusive metadata directory")
	peers := flag.String("peers", "", "node=tcp://host:port,...; each node hosts every listed group")
	groups := flag.String("groups", "a,b,c", "comma-separated groups")
	interval := flag.Duration("interval", 500*time.Millisecond, "topology observation interval")
	endpoint := flag.String("url", "tcp://127.0.0.1:7100", "topology service URL")
	group := flag.String("group", "a", "group for transfer")
	target := flag.String("target", "", "target member for transfer")
	ca := flag.String("tls-ca", "", "CA PEM file")
	cert := flag.String("tls-cert", "", "identity certificate PEM file")
	key := flag.String("tls-key", "", "identity key PEM file")
	flag.Parse()
	secure, err := demoutil.LoadTLS(*ca, *cert, *key, "", *action == "serve", true)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *action == "serve" {
		p, err := pairs(*peers)
		if err != nil {
			return err
		}
		return serve(ctx, options{Directory: *directory, Address: *listen, Peers: p, Groups: strings.Split(*groups, ","), Interval: *interval, TLS: secure}, os.Stdout, os.Stderr)
	}
	if *action != "snapshot" && *action != "transfer" {
		return fmt.Errorf("unknown action %q", *action)
	}
	ctx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	c := topologytcp.NewClient(topologytcp.ClientOptions{URL: *endpoint, TLSConfig: secure})
	defer c.Close()
	t, err := c.Snapshot(ctx)
	if err != nil {
		return err
	}
	if *action == "transfer" {
		if err = transfer(ctx, t, *group, *target, secure); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(struct{ Group, Target string }{*group, *target})
	}
	return json.NewEncoder(os.Stdout).Encode(t)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
