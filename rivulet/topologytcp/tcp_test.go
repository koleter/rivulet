package topologytcp_test

import (
	"context"
	"crypto/tls"
	"testing"

	"github.com/koleter/rivulet"
	"github.com/koleter/rivulet/internal/tcpwire"
	"github.com/koleter/rivulet/internal/testcert"
	"github.com/koleter/rivulet/topologytcp"
)

func TestReadOnlyTopologyTCPAndMTLS(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		name := "TCP"
		if encrypted {
			name = "mTLS"
		}
		t.Run(name, func(t *testing.T) {
			var serverTLS, clientTLS *tls.Config
			if encrypted {
				a := testcert.New(t)
				serverTLS = a.Server(t, true)
				clientTLS = a.Client(t, true)
			}
			initial := rivulet.Topology{Format: 1, Revision: 1, Nodes: map[string]rivulet.NodeInfo{"n": {ID: "n", Endpoint: "tcp://127.0.0.1:7101"}}, Groups: map[string]rivulet.GroupInfo{"g": {ID: "g", Primary: "n", Epoch: 1}}}
			provider, err := rivulet.NewStaticTopology(initial)
			if err != nil {
				t.Fatal(err)
			}
			s, err := topologytcp.Start(topologytcp.ServerOptions{Provider: provider, TLSConfig: serverTLS})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background())
			c := topologytcp.NewClient(topologytcp.ClientOptions{URL: s.URL(), TLSConfig: clientTLS})
			defer c.Close()
			for i := 0; i < 2; i++ {
				out, err := c.Snapshot(context.Background())
				if err != nil || out.Revision != 1 || out.Groups["g"].Primary != "n" {
					t.Fatal(out, err)
				}
			}
			wire := tcpwire.NewClient(tcpwire.ClientOptions{TLSConfig: clientTLS})
			defer wire.Close()
			if err = wire.Call(context.Background(), s.URL(), "", "compare-and-swap", initial, nil); err == nil {
				t.Fatal("management writes exposed over network")
			}
			if err = wire.Call(context.Background(), s.URL(), "", "snapshot", []byte("unexpected parameters"), nil); err == nil {
				t.Fatal("snapshot accepted malformed parameters")
			}
			if _, err = c.Snapshot(context.Background()); err != nil {
				t.Fatal("malformed request affected topology service", err)
			}
		})
	}
}
