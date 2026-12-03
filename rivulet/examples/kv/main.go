// Command kv hosts replicated shards with automatic failure elections and
// controlled leadership transfer. Startup primary assignments are preferences;
// every leader must acquire the group's voting majority.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/koleter/rivulet"
	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/kv"
	"github.com/koleter/rivulet/replication/tcptransport"
)

// Options is the assembled configuration for one serve process.
type Options struct {
	ID, Address, Directory                        string            // node ID, TCP listen address, WAL persistent WAL directory
	Peers                                         map[string]string // node ID -> replication URL of every process
	Primaries                                     map[string]string // shard -> preferred initial leader
	AckCount                                      int               // follower ACKs required on shards this node leads
	AckMode                                       string
	FixedNodes, Targets                           []string
	ReplicaSources                                bool
	ElectionTimeout, HeartbeatInterval, RankDelay time.Duration
	Logger                                        *slog.Logger
	TLSConfig                                     *tls.Config // nil = plaintext; normally require mutual TLS
}

// pairs parses "k=v,k=v" into a map, rejecting empty or duplicate keys.
func pairs(s string) (map[string]string, error) {
	out := map[string]string{}
	if s == "" {
		return out, nil
	}
	for _, part := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(part, "=")
		if !ok || k == "" || v == "" || out[k] != "" {
			return nil, fmt.Errorf("expected unique name=value pairs")
		}
		out[k] = v
	}
	return out, nil
}

// serve hosts every shard on this node, starts the replication TCP server,
// announces itself on stdout, and flushes primary batches until shutdown.
func serve(ctx context.Context, o Options) error {
	if o.Directory == "" {
		return fmt.Errorf("automatic elections require -dir on every node")
	}
	if o.ID == "" || len(o.Primaries) == 0 {
		return fmt.Errorf("node ID and primaries required")
	}
	if _, ok := o.Peers[o.ID]; !ok {
		return fmt.Errorf("peers must include this node")
	}
	scheme := "tcp"
	if o.TLSConfig != nil {
		scheme = "tls"
	}
	for _, endpoint := range o.Peers {
		u, err := url.Parse(endpoint)
		if err != nil || u.Scheme != scheme || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("all peers must use %s://host:port", scheme)
		}
		if _, _, err = net.SplitHostPort(u.Host); err != nil {
			return err
		}
	}
	var clients []*tcptransport.Client
	defer func() {
		for _, client := range clients {
			_ = client.Close()
		}
	}()
	var ids []string
	for id := range o.Peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	groups := map[string]*r.Node{}
	defer func() {
		for _, n := range groups {
			_ = n.Close()
		}
	}()
	for group, primary := range o.Primaries {
		if _, ok := o.Peers[primary]; !ok {
			return fmt.Errorf("unknown primary %s", primary)
		}
		log, err := r.OpenFileLog(r.FileLogOptions{Path: filepath.Join(o.Directory, hex.EncodeToString([]byte(group))+".wal")})
		if err != nil {
			return err
		}
		peers := map[string]r.ConsensusPeer{}
		for _, id := range ids {
			if id == o.ID {
				continue
			}
			client := tcptransport.NewClient(tcptransport.ClientOptions{URLs: []string{o.Peers[id]}, Group: group, TLSConfig: o.TLSConfig})
			clients = append(clients, client)
			peers[id] = client
		}
		var policy r.AckPolicy
		mode := o.AckMode
		if mode == "" {
			mode = "quorum"
		}
		switch mode {
		case "quorum":
			policy = r.Quorum{}
		case "count":
			policy = r.Count(o.AckCount)
		case "all":
			policy = r.All{}
		case "fixed":
			policy = r.Fixed{Nodes: o.FixedNodes, Required: o.AckCount}
		default:
			_ = log.Close()
			return fmt.Errorf("unknown ACK mode %q", mode)
		}
		priority := 1
		if primary == o.ID {
			priority = 0
		}
		options := r.Options{ID: o.ID, Group: group, LogStore: log, NewStateMachine: kv.New, Voters: ids, Peers: peers, AckPolicy: policy, AckCondition: r.Durable{}, Timeout: time.Second, BatchEntries: 64, BatchBytes: 1 << 20, Logger: o.Logger, ReplicationTargets: o.Targets, Election: r.ElectionOptions{Priority: priority, ReplicaSources: o.ReplicaSources, ElectionTimeout: o.ElectionTimeout, HeartbeatInterval: o.HeartbeatInterval, RankDelay: o.RankDelay}}
		n, err := r.New(options)
		if err != nil {
			_ = log.Close()
			return err
		}
		groups[group] = n
	}
	server, err := tcptransport.Start(tcptransport.ServerOptions{Address: o.Address, Groups: groups, TLSConfig: o.TLSConfig})
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Close(closeCtx)
	}()
	if err = json.NewEncoder(os.Stdout).Encode(struct{ ID, URL string }{o.ID, server.URL()}); err != nil {
		return err
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-server.Errors:
			return err
		case <-ticker.C:
			for _, n := range groups {
				if n.Status().Role == rivulet.Primary {
					attempt, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
					if err := n.Flush(attempt); err != nil {
						logger := o.Logger
						if logger == nil {
							logger = slog.Default()
						}
						logger.Debug("kv.flush_failed", "node", o.ID, "group", n.Status().Group, "error", err)
					}
					cancel()
				}
			}
		}
	}
}

// run parses flags and dispatches to serve or one of the client actions.
func run() error {
	action := flag.String("action", "serve", "serve, put, delete, get, result, status, checkpoint, flush or transfer")
	node := flag.String("node", "n1", "physical node ID")
	listen := flag.String("listen", "127.0.0.1:7101", "server address")
	dir := flag.String("dir", "", "persistent data directory; defaults to data/<node>")
	peersText := flag.String("peers", "", "all node IDs and tcp:// or tls:// URLs; defaults to local n1")
	primariesText := flag.String("primaries", "a=n1", "shard-to-primary assignments; every node hosts all listed shards")
	acks := flag.Int("acks", 0, "required follower ACK count; fixed mode: 0 waits for all fixed nodes")
	ackMode := flag.String("ack-mode", "", "count, all, fixed or quorum; defaults to quorum")
	fixed := flag.String("ack-nodes", "", "comma-separated fixed confirmation nodes")
	targets := flag.String("replication-targets", "", "comma-separated physical log destinations; default all")
	replicaSources := flag.Bool("replica-sources", true, "allow leader-authorized log fetching from followers")
	electionTimeout := flag.Duration("election-timeout", time.Second, "base failure detection/election timeout")
	heartbeat := flag.Duration("heartbeat", 100*time.Millisecond, "consensus heartbeat interval")
	rankDelay := flag.Duration("rank-delay", 150*time.Millisecond, "additional election delay per fresher candidate")
	logLevel := flag.String("log-level", "info", "debug, info, warn or error")
	urls := flag.String("urls", "", "comma-separated client seed URLs; discovers current primary before requests")
	endpoint := flag.String("url", "", "client tcp:// or tls:// endpoint; defaults to local port 7101")
	ca := flag.String("tls-ca", "", "trusted CA PEM file; enables TLS")
	cert := flag.String("tls-cert", "", "node or client certificate PEM file")
	keyFile := flag.String("tls-key", "", "certificate private key PEM file")
	serverName := flag.String("tls-server-name", "", "expected server DNS name; defaults to the endpoint host")
	mutualTLS := flag.Bool("tls-client-auth", true, "require and verify client certificates on the server")
	group := flag.String("group", "a", "client shard")
	id := flag.String("request", "", "idempotency ID for mutations or result lookup")
	key := flag.String("key", "", "KV key")
	value := flag.String("value", "", "KV value")
	min := flag.Uint64("min-lsn", 0, "minimum applied position for reads")
	target := flag.String("target", "", "target node for controlled leadership transfer")
	flag.Parse()
	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)
	secure, err := loadTLS(*ca, *cert, *keyFile, *serverName, *action == "serve", *mutualTLS)
	if err != nil {
		return err
	}
	scheme := "tcp://"
	if secure != nil {
		scheme = "tls://"
	}
	if *peersText == "" {
		*peersText = "n1=" + scheme + "127.0.0.1:7101"
	}
	if *endpoint == "" {
		*endpoint = scheme + "127.0.0.1:7101"
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *action == "serve" {
		if *dir == "" {
			*dir = filepath.Join("data", *node)
		}
		peers, err := pairs(*peersText)
		if err != nil {
			return err
		}
		primaries, err := pairs(*primariesText)
		if err != nil {
			return err
		}
		return serve(ctx, Options{ID: *node, Address: *listen, Directory: *dir, Peers: peers, Primaries: primaries, AckCount: *acks, TLSConfig: secure, AckMode: *ackMode, FixedNodes: splitList(*fixed), Targets: splitList(*targets), ReplicaSources: *replicaSources, ElectionTimeout: *electionTimeout, HeartbeatInterval: *heartbeat, RankDelay: *rankDelay, Logger: logger})
	}
	seedURLs := []string{*endpoint}
	if *urls != "" {
		seedURLs = splitList(*urls)
	}
	client := tcptransport.NewClient(tcptransport.ClientOptions{URLs: seedURLs, Group: *group, TLSConfig: secure, DiscoverLeader: true})
	defer client.Close()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var output any
	switch *action {
	case "put", "delete", "get", "result":
		if (*action == "put" || *action == "delete" || *action == "result") && *id == "" {
			return fmt.Errorf("request ID required")
		}
		b, _ := json.Marshal(kv.Command{ID: *id, Op: *action, Key: *key, Value: *value})
		var result r.Result
		var err error
		if *action == "get" || *action == "result" {
			result, err = client.Read(ctx, b, *min)
		} else {
			result, err = client.Execute(ctx, b)
		}
		if err != nil {
			return err
		}
		var decoded kv.Result
		if err = json.Unmarshal(result.Data, &decoded); err != nil {
			return err
		}
		if decoded.Error != "" {
			return errors.New(decoded.Error)
		}
		output = decoded
	case "transfer":
		if *target == "" {
			return fmt.Errorf("transfer target required")
		}
		if err := client.TransferLeadership(ctx, *target); err != nil {
			return err
		}
		output = struct{ Primary string }{*target}
	case "status":
		s, err := client.Status(ctx)
		if err != nil {
			return err
		}
		output = s
	case "checkpoint":
		if err := client.Checkpoint(ctx); err != nil {
			return err
		}
		output = struct{ OK bool }{true}
	case "flush":
		if err := client.Flush(ctx); err != nil {
			return err
		}
		output = struct{ OK bool }{true}
	default:
		return fmt.Errorf("unknown action %s", *action)
	}
	return json.NewEncoder(os.Stdout).Encode(output)
}

func splitList(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}
	return parts
}

// loadTLS enables certificate verification with an explicit CA. Servers use
// mutual authentication by default; clients may omit their identity for a
// server configured with -tls-client-auth=false.
func loadTLS(caFile, certFile, keyFile, serverName string, serving, mutual bool) (*tls.Config, error) {
	if caFile == "" {
		if certFile != "" || keyFile != "" || serverName != "" {
			return nil, fmt.Errorf("tls-ca is required with TLS options")
		}
		return nil, nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tls-ca contains no valid CA certificates")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: serverName}
	if (certFile == "") != (keyFile == "") {
		return nil, fmt.Errorf("tls-cert and tls-key must be provided together")
	}
	if certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, err
		}
		config.Certificates = []tls.Certificate{cert}
	}
	if serving {
		if len(config.Certificates) == 0 {
			return nil, fmt.Errorf("TLS server requires tls-cert and tls-key")
		}
		if mutual {
			config.ClientAuth = tls.RequireAndVerifyClientCert
			config.ClientCAs = roots
		}
	}
	return config, nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
