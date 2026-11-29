package httptransport_test

import (
	"context"
	"encoding/json"
	"github.com/koleter/rivulet"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	r "github.com/koleter/rivulet/replication"
	"github.com/koleter/rivulet/replication/example/counter"
	"github.com/koleter/rivulet/replication/httptransport"
)

func TestIndependentHTTPReplication(t *testing.T) {
	ctx := context.Background()
	f, err := r.New(r.Options{ID: "f", Group: "g", Epoch: 1, Role: rivulet.Follower, Store: r.NewMemoryStore(), NewStateMachine: counter.New})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	server, err := httptransport.Start(httptransport.ServerOptions{Groups: map[string]*r.Node{"g": f}})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close(ctx)
	client := httptransport.NewClient(httptransport.ClientOptions{URLs: []string{server.URL()}, Group: "g"})
	p, err := r.New(r.Options{ID: "p", Group: "g", Epoch: 1, Role: rivulet.Primary, Store: r.NewMemoryStore(), NewStateMachine: counter.New, Members: []string{"f"}, Downstream: []r.Peer{client}, AckPolicy: r.All{}, AckCondition: r.Applied{}})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	b, _ := json.Marshal(counter.Command{ID: "one", Delta: 11})
	if _, err = p.Execute(ctx, b); err != nil {
		t.Fatal(err)
	}
	result, err := client.Read(ctx, []byte("value"), p.Status().Committed)
	if err != nil {
		t.Fatal(err)
	}
	var out counter.Result
	if err = json.Unmarshal(result.Data, &out); err != nil || out.Value != 11 {
		t.Fatal(string(result.Data), err)
	}
}
func TestAmbiguousWriteIsNotRetried(t *testing.T) {
	var calls atomic.Int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(503)
		_, _ = w.Write([]byte(`{"Error":{"Code":"in_doubt","Message":"reply lost"}}`))
	}))
	defer bad.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(100)
		_, _ = w.Write([]byte(`{"Data":"eA=="}`))
	}))
	defer second.Close()
	c := httptransport.NewClient(httptransport.ClientOptions{URLs: []string{bad.URL, second.URL}, Group: "g"})
	if _, err := c.Execute(context.Background(), []byte("write")); err == nil || calls.Load() != 1 {
		t.Fatal("ambiguous write retried", err, calls.Load())
	}
}
