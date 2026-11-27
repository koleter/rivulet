package transport

import (
	"bytes"
	"context"
	"dbplan/framework/backupformat"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	core "dbplan/framework/api"
	"github.com/koleter/rivulet/replication"
)

type Coordinator interface {
	Execute(context.Context, core.Request) (core.Record, error)
	Recover(context.Context) ([]core.Record, error)
	Transaction(context.Context, string) (core.Record, error)
}
type coordinatorReply struct {
	Version  int
	Record   core.Record
	Records  []core.Record
	Error    *core.Error
	Snapshot core.Snapshot
	Result   core.Result
}
type snapshotCoordinator interface {
	OpenReadSnapshot(context.Context, string) (core.Snapshot, error)
	ReadSnapshot(context.Context, string, string, string) (core.Result, error)
	CloseReadSnapshot(context.Context, string) error
}
type snapshotRequest struct{ ID, Shard, Key string }
type directCoordinator interface {
	ExecuteDirect(context.Context, core.Request) (core.Result, error)
}
type maintenanceCoordinator interface {
	BeginMaintenance(context.Context, string) error
	EndMaintenance(context.Context, string) error
}

type backupCoordinator interface {
	ExportBackup(context.Context, backupformat.Options, io.Writer) error
}

type learnerCoordinator interface {
	AttachLearner(context.Context, string, string) error
}

func registerCoordinator(mux *http.ServeMux, c Coordinator, administration bool) {
	mux.HandleFunc("/v1/transactions/{action}", func(w http.ResponseWriter, r *http.Request) {
		if c == nil {
			write(w, 503, coordinatorReply{Error: core.E(core.NotLeader, "coordinator not hosted")})
			return
		}
		reply := coordinatorReply{Version: 1}
		if !administration && (strings.HasPrefix(r.PathValue("action"), "maintenance-") || strings.HasPrefix(r.PathValue("action"), "placement-") || r.PathValue("action") == "backup") {
			write(w, 403, coordinatorReply{Error: core.E(core.Disabled, "administration is disabled")})
			return
		}
		var err error
		switch r.Method + " " + r.PathValue("action") {
		case "POST backup":
			service, ok := c.(backupCoordinator)
			if !ok {
				err = core.E(core.Unsupported, "backup service unavailable")
				break
			}
			var input backupformat.Options
			if err = decode(w, r, &input); err != nil {
				break
			}
			// A complete seal is required by the receiver; an interrupted 200 response is not a valid backup.
			w.Header().Set("Content-Type", "application/x-tar")
			_ = service.ExportBackup(r.Context(), input, w)
			return
		case "POST placement-attach":
			service, ok := c.(learnerCoordinator)
			if !ok {
				err = core.E(core.Unsupported, "learner service unavailable")
				break
			}
			var input snapshotRequest
			if err = decode(w, r, &input); err == nil {
				err = service.AttachLearner(r.Context(), input.Shard, input.ID)
			}
		case "POST maintenance-start", "POST maintenance-end":
			service, ok := c.(maintenanceCoordinator)
			if !ok {
				err = core.E(core.Unsupported, "maintenance service unavailable")
				break
			}
			var input snapshotRequest
			if err = decode(w, r, &input); err != nil {
				break
			}
			if r.PathValue("action") == "maintenance-start" {
				err = service.BeginMaintenance(r.Context(), input.ID)
			} else {
				err = service.EndMaintenance(r.Context(), input.ID)
			}
		case "POST direct":
			service, ok := c.(directCoordinator)
			if !ok {
				err = core.E(core.Unsupported, "direct service unavailable")
				break
			}
			var input core.Request
			if err = decode(w, r, &input); err == nil {
				reply.Result, err = service.ExecuteDirect(r.Context(), input)
			}
		case "POST snapshot-open", "POST snapshot-read", "POST snapshot-close":
			service, ok := c.(snapshotCoordinator)
			if !ok {
				err = core.E(core.Unsupported, "snapshot service unavailable")
				break
			}
			var input snapshotRequest
			if err = decode(w, r, &input); err != nil {
				break
			}
			switch r.PathValue("action") {
			case "snapshot-open":
				reply.Snapshot, err = service.OpenReadSnapshot(r.Context(), input.ID)
			case "snapshot-read":
				reply.Result, err = service.ReadSnapshot(r.Context(), input.ID, input.Shard, input.Key)
			case "snapshot-close":
				err = service.CloseReadSnapshot(r.Context(), input.ID)
			}
		case "POST execute":
			var request core.Request
			if err = decode(w, r, &request); err != nil {
				write(w, 400, coordinatorReply{Error: core.E(core.Invalid, "%v", err)})
				return
			}
			reply.Record, err = c.Execute(r.Context(), request)
		case "POST recover":
			reply.Records, err = c.Recover(r.Context())
		case "GET status":
			reply.Record, err = c.Transaction(r.Context(), r.URL.Query().Get("id"))
		default:
			write(w, 405, coordinatorReply{Error: core.E(core.Invalid, "unsupported coordinator action")})
			return
		}
		if err != nil {
			if !errors.As(err, &reply.Error) {
				reply.Error = core.E(core.InDoubt, "%v", err)
			}
		}
		// Preserve both the durable record and a business/protocol error.
		write(w, 200, reply)
	})
}

type CoordinatorClientOptions struct {
	URL  string
	HTTP *http.Client
}
type CoordinatorClient struct{ options CoordinatorClientOptions }

func NewCoordinatorClient(o CoordinatorClientOptions) *CoordinatorClient {
	if o.HTTP == nil {
		o.HTTP = &http.Client{Timeout: 10 * time.Second}
	}
	return &CoordinatorClient{options: o}
}
func (c *CoordinatorClient) call(ctx context.Context, method, path string, input any) (coordinatorReply, error) {
	var reply coordinatorReply
	err := request(ctx, c.options.HTTP, c.options.URL, method, "/v1/transactions/"+path, input, &reply)
	if err == nil && reply.Version != 1 {
		err = core.E(core.InDoubt, "invalid coordinator reply version")
	}
	if err == nil && reply.Error != nil {
		err = reply.Error
	}
	return reply, err
}
func (c *CoordinatorClient) Execute(ctx context.Context, r core.Request) (core.Record, error) {
	reply, err := c.call(ctx, "POST", "execute", r)
	return reply.Record, err
}
func (c *CoordinatorClient) ExecuteDirect(ctx context.Context, r core.Request) (core.Result, error) {
	out, err := c.call(ctx, "POST", "direct", r)
	return out.Result, err
}
func (c *CoordinatorClient) BeginMaintenance(ctx context.Context, id string) error {
	_, err := c.call(ctx, "POST", "maintenance-start", snapshotRequest{ID: id})
	return err
}
func (c *CoordinatorClient) AttachLearner(ctx context.Context, group, id string) error {
	_, err := c.call(ctx, "POST", "placement-attach", snapshotRequest{ID: id, Shard: group})
	return err
}
func (c *CoordinatorClient) EndMaintenance(ctx context.Context, id string) error {
	_, err := c.call(ctx, "POST", "maintenance-end", snapshotRequest{ID: id})
	return err
}
func (c *CoordinatorClient) Recover(ctx context.Context) ([]core.Record, error) {
	reply, err := c.call(ctx, "POST", "recover", nil)
	return reply.Records, err
}
func (c *CoordinatorClient) Transaction(ctx context.Context, id string) (core.Record, error) {
	reply, err := c.call(ctx, "GET", "status?id="+url.QueryEscape(id), nil)
	return reply.Record, err
}
func (c *CoordinatorClient) OpenReadSnapshot(ctx context.Context, id string) (core.Snapshot, error) {
	r, err := c.call(ctx, "POST", "snapshot-open", snapshotRequest{ID: id})
	return r.Snapshot, err
}
func (c *CoordinatorClient) ReadSnapshot(ctx context.Context, id, shard, key string) (core.Result, error) {
	r, err := c.call(ctx, "POST", "snapshot-read", snapshotRequest{ID: id, Shard: shard, Key: key})
	return r.Result, err
}
func (c *CoordinatorClient) CloseReadSnapshot(ctx context.Context, id string) error {
	_, err := c.call(ctx, "POST", "snapshot-close", snapshotRequest{ID: id})
	return err
}

type roleChange struct {
	Epoch  uint64
	Role   replication.Role
	Commit uint64
}

func (c *Client) admin(ctx context.Context, path string, input any) error {
	if len(c.options.URLs) != 1 {
		return core.E(core.Invalid, "one endpoint required")
	}
	var out struct{}
	return c.request(ctx, c.options.URLs[0], "POST", path, input, &out)
}
func (c *Client) Checkpoint(ctx context.Context) error { return c.admin(ctx, "/checkpoint", nil) }
func (c *Client) Flush(ctx context.Context) error      { return c.admin(ctx, "/flush", nil) }
func (c *Client) ChangeRole(ctx context.Context, epoch uint64, role replication.Role, commit uint64) error {
	return c.admin(ctx, "/role", roleChange{epoch, role, commit})
}

func (c *CoordinatorClient) ExportBackup(ctx context.Context, o backupformat.Options, writer io.Writer) error {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return err
	}
	b, err := json.Marshal(o)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(c.options.URL, "/")+"/v1/transactions/backup", bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token := rivulet.Token(ctx); token.Generation > 0 {
		b, _ := json.Marshal(token)
		req.Header.Set("X-DBPlan-Management", string(b))
	}
	client := *c.options.HTTP
	client.Timeout = 0
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return fmt.Errorf("backup HTTP %d", response.StatusCode)
	}
	_, err = io.CopyBuffer(writer, response.Body, make([]byte, 64<<10))
	return err
}
