package httptransport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/koleter/rivulet"
	"io"
	"net/http"
	"net/url"
	"strings"

	r "github.com/koleter/rivulet/replication"
)

// archiveRequest asks a primary to open a recovery archive.
type archiveRequest struct {
	Anchor *r.RecoveryAnchor
	Budget r.TransferOptions
}

// archiveInstall carries an archive descriptor plus its transfer budget.
type archiveInstall struct {
	Archive r.Archive
	Budget  r.TransferOptions
}

// archiveBody exposes an HTTP response body as an io.ReadCloser.
type archiveBody struct {
	io.Reader
	io.Closer
}

// archiveURL builds an archive endpoint URL from the single configured URL.
func (c *Client) archiveURL(path string) (string, error) {
	if len(c.options.URLs) != 1 {
		return "", fmt.Errorf("one archive endpoint required")
	}
	return strings.TrimRight(c.options.URLs[0], "/") + "/v1/groups/" + url.PathEscape(c.options.Group) + path, nil
}

// archiveRequest posts body to an archive path with the ordinary RPC timeout
// disabled so a throttled transfer is governed only by the caller's context.
func (c *Client) archiveRequest(ctx context.Context, path string, body io.Reader) (*http.Response, error) {
	if err := rivulet.CheckOwnership(ctx); err != nil {
		return nil, err
	}
	url, err := c.archiveURL(path)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if token := rivulet.Token(ctx); token.Generation > 0 {
		b, _ := json.Marshal(token)
		req.Header.Set("X-DBPlan-Management", string(b))
	}
	// The caller's context controls a potentially throttled transfer. Preserve
	// transport/authentication while avoiding the short ordinary-RPC timeout.
	client := *c.options.HTTP
	client.Timeout = 0
	response, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if response.StatusCode != 200 {
		_ = response.Body.Close()
		return nil, fmt.Errorf("archive HTTP %d", response.StatusCode)
	}
	return response, nil
}

// OpenRecoveryArchive fetches an archive: a JSON header line followed by the
// payload stream.
func (c *Client) OpenRecoveryArchive(ctx context.Context, a *r.RecoveryAnchor, o r.TransferOptions) (r.Archive, io.ReadCloser, error) {
	var archive r.Archive
	b, err := json.Marshal(archiveRequest{a, o})
	if err != nil {
		return archive, nil, err
	}
	response, err := c.archiveRequest(ctx, "/recovery-archive", bytes.NewReader(b))
	if err != nil {
		return archive, nil, err
	}
	reader := bufio.NewReaderSize(response.Body, 32<<10)
	header, err := reader.ReadSlice('\n')
	if err != nil {
		_ = response.Body.Close()
		return archive, nil, err
	}
	if err = json.Unmarshal(header, &archive); err != nil {
		_ = response.Body.Close()
		return archive, nil, err
	}
	return archive, &archiveBody{Reader: reader, Closer: response.Body}, nil
}

// InstallRecoveryArchive uploads an archive: a JSON header line followed by
// the payload stream.
func (c *Client) InstallRecoveryArchive(ctx context.Context, a r.Archive, reader io.Reader, o r.TransferOptions) error {
	header, err := json.Marshal(archiveInstall{a, o})
	if err != nil {
		return err
	}
	response, err := c.archiveRequest(ctx, "/rejoin-archive", io.MultiReader(bytes.NewReader(append(header, '\n')), reader))
	if err != nil {
		return err
	}
	defer response.Body.Close()
	var result struct{}
	return json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&result)
}

// serveRecoveryArchive streams an opened archive: a JSON header line, then
// the paced payload.
func serveRecoveryArchive(w http.ResponseWriter, req *http.Request, n r.RecoveryArchiver) error {
	source := n
	var input archiveRequest
	if err := decode(w, req, &input); err != nil {
		return err
	}
	archive, reader, err := source.OpenRecoveryArchive(req.Context(), input.Anchor, input.Budget)
	if err != nil {
		return err
	}
	defer reader.Close()
	w.Header().Set("Content-Type", "application/octet-stream")
	if err = json.NewEncoder(w).Encode(archive); err != nil {
		return nil
	}
	_, _ = io.CopyBuffer(w, r.PaceReader(req.Context(), reader, input.Budget), make([]byte, 64<<10))
	return nil
}

// receiveRecoveryArchive installs an uploaded archive from its JSON header
// line and remaining body.
func receiveRecoveryArchive(w http.ResponseWriter, req *http.Request, n r.RecoveryArchiver) error {
	target := n
	reader := bufio.NewReaderSize(req.Body, 32<<10)
	header, err := reader.ReadSlice('\n')
	if err != nil {
		return err
	}
	var input archiveInstall
	if err = json.Unmarshal(header, &input); err != nil {
		return err
	}
	if err = target.InstallRecoveryArchive(req.Context(), input.Archive, reader, input.Budget); err != nil {
		return err
	}
	write(w, 200, struct{}{})
	return nil
}
