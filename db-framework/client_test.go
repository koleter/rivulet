package framework_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"dbplan/framework"
	core "dbplan/framework/api"
	"dbplan/framework/model"
	"dbplan/framework/model/kv"
	"dbplan/framework/policy/routing"
	"dbplan/framework/transaction"
	"dbplan/storage"
	"github.com/koleter/rivulet/replication"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func clientOptions(f *framework.Framework, o framework.Options) framework.ClientOptions {
	co := framework.ClientOptions{JournalShard: o.JournalShard, Model: o.Model, Router: o.Router}
	for _, n := range o.Nodes {
		co.Nodes = append(co.Nodes, framework.Endpoint{ID: n.ID, URL: f.NodeURL(n.ID)})
	}
	for _, s := range o.Shards {
		co.Shards = append(co.Shards, framework.ShardRoute{ID: s.ID, Nodes: append([]string{s.Primary}, s.Followers...), ReadPolicy: s.ReadPolicy})
	}
	return co
}
func TestRemoteLostReplyIsUnknownAndNotTransparentlyRetried(t *testing.T) {
	ctx := context.Background()
	o := options(t)
	f := start(t, ctx, o)
	defer f.Close()
	var submissions atomic.Int32
	httpClient := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		response, err := http.DefaultTransport.RoundTrip(req)
		if err == nil && strings.HasSuffix(req.URL.Path, "/transactions/execute") && submissions.Add(1) == 1 {
			_ = response.Body.Close()
			return nil, errors.New("lost reply after server completion")
		}
		return response, err
	})}
	co := clientOptions(f, o)
	co.Transport = framework.NewHTTPTransport(framework.HTTPOptions{Client: httpClient})
	c, err := framework.NewClient(co)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Execute(ctx, request("lost-network-reply"))
	var e *core.Error
	if !errors.As(err, &e) || e.Code != core.InDoubt || submissions.Load() != 1 {
		t.Fatal("unknown mutation retried or misreported", submissions.Load(), err)
	}
	status, err := c.Transaction(ctx, "lost-network-reply")
	if err != nil || !status.Done || status.State != core.Committed {
		t.Fatal(status, err)
	}
	before, err := c.Read(ctx, "a", "alice", 0)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := c.Execute(ctx, request("lost-network-reply")); err != nil || !done.Done {
		t.Fatal(done, err)
	}
	after, err := c.Read(ctx, "a", "alice", 0)
	if err != nil || after.Cell.Revision != before.Cell.Revision {
		t.Fatal("retry duplicated effects", before, after, err)
	}
	bad := request("network-abort")
	bad.Branches[0].Checks = []core.Check{{Key: "alice", Revision: 999}}
	record, err := c.Execute(ctx, bad)
	if err == nil || !record.Done || record.State != core.RolledBack {
		t.Fatal("RPC lost abort record", record, err)
	}
}
func TestRemoteHeterogeneousResourcesAreCalledOnlyOnUse(t *testing.T) {
	o := options(t)
	external := &unsupported{}
	o.Transactions.Heterogeneous = txn.HeterogeneousOptions{Enabled: true, Protocol: txn.XA{}, Participants: []txn.Participant{external}}
	f := start(t, context.Background(), o)
	defer f.Close()
	c, err := f.Client()
	if err != nil {
		t.Fatal(err)
	}
	if external.calls.Load() != 0 {
		t.Fatal("remote resource preflight")
	}
	r := request("remote-resource")
	r.Branches = append(r.Branches, core.Branch{Participant: external.ID(), Mutations: []core.Mutation{{Key: "x", Value: []byte("y")}}})
	record, err := c.Execute(context.Background(), r)
	var e *core.Error
	if !errors.As(err, &e) || e.Code != core.Unsupported || external.calls.Load() != 1 || !record.Done {
		t.Fatal("on-demand remote rejection", record, err)
	}
}
func TestPublicTransportTLSMiddlewareAndAdministration(t *testing.T) {
	certSource := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer certSource.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	secure := tls.NewListener(listener, certSource.TLS.Clone())
	var authorized atomic.Int32
	base := certSource.Client().Transport
	httpClient := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.Header.Set("X-Database-Key", "example")
		return base.RoundTrip(r)
	})}
	transport := framework.NewHTTPTransport(framework.HTTPOptions{Client: httpClient, Middleware: func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Database-Key") != "example" {
				http.Error(w, "unauthorized", 401)
				return
			}
			authorized.Add(1)
			next.ServeHTTP(w, r)
		})
	}})
	router, _ := routing.New([]string{"a"})
	o := framework.Options{Model: kv.Model{}, Router: router, JournalShard: "a", Transport: transport, Transactions: txn.Options{Local: true}, Nodes: []framework.NodeOptions{{ID: "n", Endpoint: "https://" + listener.Addr().String(), Listener: secure, OpenEngine: func(string) (storage.Engine, error) { return storage.NewMemory(), nil }}}, Shards: []framework.ShardOptions{{ID: "a", Primary: "n", Epoch: 1, AckPolicy: replication.Count(0), AckCondition: replication.Applied{}}}}
	s, err := framework.NewServer(framework.ServerOptions{NodeID: "n", Options: o})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c, err := s.Client()
	if err != nil {
		t.Fatal(err)
	}
	if r, err := c.Write(context.Background(), "tls", []model.Write{{Namespace: "x", Key: "k", Value: []byte("v")}}); err != nil || !r.Done {
		t.Fatal(r, err)
	}
	peer, err := c.Replica("a", "n")
	if err != nil {
		t.Fatal(err)
	}
	if err = peer.ChangeRole(context.Background(), 2, replication.Primary, 0); err == nil {
		t.Fatal("administration enabled by default")
	}
	status, err := peer.Status(context.Background())
	if err != nil || status.Epoch != 1 || authorized.Load() == 0 {
		t.Fatal(status, err)
	}
}
