package tcptransport

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/koleter/rivulet/internal/tcpwire"
	r "github.com/koleter/rivulet/replication"
)

// ServerOptions configures replication RPCs. Nil TLSConfig permits plaintext
// TCP; use RequireAndVerifyClientCert and ClientCAs for mutually trusted nodes.
// Recovery RPCs remain disabled unless AllowRejoin is explicitly set.
type ServerOptions struct {
	Address                                                      string
	Listener                                                     net.Listener
	Groups                                                       map[string]*r.Node
	TLSConfig                                                    *tls.Config
	AllowRejoin                                                  bool
	RequestTimeout, StreamTimeout, IdleTimeout, HandshakeTimeout time.Duration
	MaxFrameBytes, MaxConnections                                int
	MaxStreamBytes                                               int64
}

type Server struct {
	server *tcpwire.Server
	Errors <-chan error
}

// URL returns a tcp:// or tls:// endpoint matching the listener's security.
func (s *Server) URL() string { return s.server.URL() }

// Close cancels active work, closes connections and waits for handlers.
func (s *Server) Close(ctx context.Context) error { return s.server.Close(ctx) }

func Start(o ServerOptions) (*Server, error) {
	maxStream := o.MaxStreamBytes
	if maxStream == 0 {
		maxStream = tcpwire.DefaultMaxStreamBytes
	}
	groups := map[string]*r.Node{}
	for id, node := range o.Groups {
		if id == "" || node == nil {
			return nil, fmt.Errorf("invalid group")
		}
		groups[id] = node
	}
	handler := func(ctx context.Context, req tcpwire.Request) (tcpwire.Operation, error) {
		n := groups[req.Group]
		if n == nil {
			return nil, &tcpwire.Error{Code: string(r.Invalid), Message: "group not hosted"}
		}
		op, err := prepare(ctx, req, n, o.AllowRejoin, maxStream)
		return op, wireError(err)
	}
	s, err := tcpwire.Start(tcpwire.ServerOptions{Address: o.Address, Listener: o.Listener, TLSConfig: o.TLSConfig, Handler: handler, RequestTimeout: o.RequestTimeout, StreamTimeout: o.StreamTimeout, IdleTimeout: o.IdleTimeout, HandshakeTimeout: o.HandshakeTimeout, MaxFrameBytes: o.MaxFrameBytes, MaxConnections: o.MaxConnections, MaxStreamBytes: o.MaxStreamBytes})
	if err != nil {
		return nil, err
	}
	return &Server{server: s, Errors: s.Errors}, nil
}

func wireError(err error) error {
	if err == nil {
		return nil
	}
	var coded *r.Error
	if errors.As(err, &coded) {
		return &tcpwire.Error{Code: string(coded.Code), Message: coded.Message}
	}
	return &tcpwire.Error{Code: string(r.Unavailable), Message: err.Error()}
}

func operation[T any](req tcpwire.Request, f func(T, io.Reader) (tcpwire.Reply, error)) (tcpwire.Operation, error) {
	var input T
	if err := tcpwire.Decode(req.Data, &input); err != nil {
		return nil, r.E(r.Invalid, "%v", err)
	}
	return func(reader io.Reader) (tcpwire.Reply, error) {
		out, err := f(input, reader)
		return out, wireError(err)
	}, nil
}

func unary[T any](req tcpwire.Request, f func(T) (any, error)) (tcpwire.Operation, error) {
	return operation(req, func(input T, _ io.Reader) (tcpwire.Reply, error) {
		out, err := f(input)
		return tcpwire.Reply{Value: out}, err
	})
}

func prepare(ctx context.Context, req tcpwire.Request, n *r.Node, allowRejoin bool, maxStream int64) (tcpwire.Operation, error) {
	wantsUpload := req.Method == "sync-checkpoint" || req.Method == "rejoin-archive" || req.Method == "election-snapshot-stream"
	wantsStream := wantsUpload || req.Method == "recovery-archive"
	if req.Upload != wantsUpload || req.Streaming != wantsStream {
		return nil, r.E(r.Invalid, "invalid RPC stream mode")
	}
	switch req.Method {
	case "rejoin-anchor", "recovery-snapshot", "rejoin-install", "rejoin-activate", "recovery-archive", "rejoin-archive":
		if !allowRejoin {
			return nil, r.E(r.Unavailable, "rejoin RPC is disabled")
		}
	}
	switch req.Method {
	case "transfer-leadership":
		return unary(req, func(in struct{ Target string }) (any, error) { return nil, n.TransferLeadership(ctx, in.Target) })
	case "election-transfer":
		return unary(req, func(in r.LeadershipTransfer) (any, error) { return nil, n.RequestLeadership(ctx, in) })
	case "election-probe":
		return unary(req, func(_ *struct{}) (any, error) { return n.ProbeElection(ctx) })
	case "election-vote":
		return unary(req, func(in r.VoteRequest) (any, error) { return n.RequestVote(ctx, in) })
	case "election-append":
		return unary(req, func(in r.AppendRequest) (any, error) { return n.AppendEntries(ctx, in) })
	case "election-fetch":
		return unary(req, func(in r.FetchRequest) (any, error) { return n.FetchEntries(ctx, in) })
	case "election-snapshot-stream":
		return operation(req, func(in r.ConsensusSnapshot, reader io.Reader) (tcpwire.Reply, error) {
			if in.Checkpoint.Size != req.Size || req.Size <= 0 || req.Size > maxStream {
				return tcpwire.Reply{}, r.E(r.Invalid, "invalid consensus snapshot stream size")
			}
			out, err := n.InstallConsensusSnapshotStream(ctx, in, reader)
			return tcpwire.Reply{Value: out}, err
		})
	case "election-snapshot":
		return unary(req, func(in r.ConsensusSnapshot) (any, error) { return n.InstallConsensusSnapshot(ctx, in) })
	case "command":
		return unary(req, func(b []byte) (any, error) { return n.Execute(ctx, b) })
	case "query":
		return unary(req, func(b []byte) (any, error) { return n.Query(ctx, b) })
	case "read":
		return unary(req, func(in readRequest) (any, error) { return n.Read(ctx, in.Command, in.MinLSN) })
	case "replicate":
		return unary(req, func(f r.Frame) (any, error) { return n.Sync(ctx, f) })
	case "status":
		return unary(req, func(_ *struct{}) (any, error) { return n.Status(), nil })
	case "snapshot":
		return unary(req, func(_ *struct{}) (any, error) { return n.Snapshot() })
	case "install":
		return unary(req, func(b []byte) (any, error) { return struct{}{}, n.Install(ctx, b) })
	case "checkpoint":
		return unary(req, func(_ *struct{}) (any, error) { return struct{}{}, n.Checkpoint(ctx) })
	case "flush":
		return unary(req, func(_ *struct{}) (any, error) { return struct{}{}, n.Flush(ctx) })
	case "rejoin-anchor":
		return unary(req, func(_ *struct{}) (any, error) { return n.RejoinAnchor(ctx) })
	case "recovery-snapshot":
		return unary(req, func(a r.RecoveryAnchor) (any, error) { return n.RecoverySnapshot(ctx, a) })
	case "rejoin-install":
		return unary(req, func(in recoveryInstall) (any, error) {
			return struct{}{}, n.InstallRejoin(ctx, in.Anchor, in.Source, in.Image)
		})
	case "rejoin-activate":
		return unary(req, func(in recoveryActivate) (any, error) {
			return struct{}{}, n.ActivateRejoin(ctx, in.Operation, in.Epoch, in.Committed, in.Digest)
		})
	case "sync-checkpoint":
		return operation(req, func(f r.CheckpointFrame, reader io.Reader) (tcpwire.Reply, error) {
			if f.Checkpoint.Size != req.Size {
				return tcpwire.Reply{}, r.E(r.Invalid, "checkpoint stream size mismatch")
			}
			out, err := n.SyncCheckpoint(ctx, f, reader)
			return tcpwire.Reply{Value: out}, err
		})
	case "recovery-archive":
		return operation(req, func(in archiveRequest, _ io.Reader) (tcpwire.Reply, error) {
			// Apply the server's limit while creating the archive, before it
			// can allocate an oversized staging file or memory buffer.
			if in.Budget.MaxBytes == 0 || in.Budget.MaxBytes > maxStream {
				in.Budget.MaxBytes = maxStream
			}
			a, reader, err := n.OpenRecoveryArchive(ctx, in.Anchor, in.Budget)
			if err != nil {
				return tcpwire.Reply{}, err
			}
			return tcpwire.Reply{Value: a, Stream: &pacedStream{Reader: r.PaceReader(ctx, reader, in.Budget), Closer: reader}, Size: a.Checkpoint.Size}, nil
		})
	case "rejoin-archive":
		return operation(req, func(in archiveInstall, reader io.Reader) (tcpwire.Reply, error) {
			if in.Archive.Checkpoint.Size != req.Size {
				return tcpwire.Reply{}, r.E(r.Invalid, "archive stream size mismatch")
			}
			return tcpwire.Reply{Value: struct{}{}}, n.InstallRecoveryArchive(ctx, in.Archive, reader, in.Budget)
		})
	default:
		return nil, r.E(r.Invalid, "unsupported RPC method")
	}
}

type pacedStream struct {
	io.Reader
	io.Closer
}
