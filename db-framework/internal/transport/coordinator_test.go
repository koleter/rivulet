package transport_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	core "dbplan/framework/api"
	"dbplan/framework/internal/transport"
)

func TestEmptyRPCReplyCannotConfirmExecutionOrRecovery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("{}")) }))
	defer server.Close()
	c := transport.NewCoordinatorClient(transport.CoordinatorClientOptions{URL: server.URL})
	_, err := c.Execute(context.Background(), core.Request{ID: "x"})
	var e *core.Error
	if !errors.As(err, &e) || e.Code != core.InDoubt {
		t.Fatal("empty reply confirmed execution", err)
	}
	_, err = c.Recover(context.Background())
	if !errors.As(err, &e) || e.Code != core.InDoubt {
		t.Fatal("empty reply confirmed recovery", err)
	}
}
