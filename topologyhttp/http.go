// Package topologyhttp serves read-only runtime metadata. Management writes
// remain with the application's single active TopologyStore owner.
package topologyhttp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/koleter/rivulet"
)

// reply is the JSON envelope exchanged by the handler and client.
type reply struct {
	Version  int
	Topology rivulet.Topology
	Error    string
}

// NewHandler builds the read-only GET endpoint that serves a validated
// topology snapshot from provider, answering 503 on any error.
func NewHandler(provider rivulet.TopologyProvider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != "GET" {
			w.WriteHeader(405)
			return
		}
		out := reply{Version: 1}
		var err error
		if provider == nil {
			err = fmt.Errorf("topology provider required")
		} else {
			out.Topology, err = provider.Snapshot(r.Context())
			if err == nil {
				err = rivulet.ValidateTopology(out.Topology)
			}
		}
		if err != nil {
			out.Error = err.Error()
			w.WriteHeader(503)
		}
		_ = json.NewEncoder(w).Encode(out)
	})
}

// ClientOptions configures the topology HTTP client.
type ClientOptions struct {
	URL  string       // endpoint of the read-only topology service
	HTTP *http.Client // optional custom client, defaults to 3s timeout
}

// Client fetches topology snapshots from the read-only HTTP service.
type Client struct{ options ClientOptions }

// NewClient creates a client, installing a default HTTP client when omitted.
func NewClient(o ClientOptions) *Client {
	if o.HTTP == nil {
		o.HTTP = &http.Client{Timeout: 3 * time.Second}
	}
	return &Client{options: o}
}

// Snapshot fetches, decodes (bounded to 8 MiB) and validates the current
// topology, failing on transport errors, non-200 replies or bad payloads.
func (c *Client) Snapshot(ctx context.Context) (rivulet.Topology, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", strings.TrimRight(c.options.URL, "/"), nil)
	if err != nil {
		return rivulet.Topology{}, err
	}
	r, err := c.options.HTTP.Do(req)
	if err != nil {
		return rivulet.Topology{}, err
	}
	defer r.Body.Close()
	var out reply
	if err = json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&out); err != nil {
		return out.Topology, err
	}
	if r.StatusCode != 200 || out.Error != "" || out.Version != 1 {
		return out.Topology, fmt.Errorf("topology unavailable: %s (HTTP %d)", out.Error, r.StatusCode)
	}
	return out.Topology, rivulet.ValidateTopology(out.Topology)
}
