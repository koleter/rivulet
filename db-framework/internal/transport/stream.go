package transport

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	r "github.com/koleter/rivulet/replication"
)

func (c *Client) SyncCheckpoint(ctx context.Context, frame r.CheckpointFrame, reader io.Reader) ([]r.Receipt, error) {
	if len(c.options.URLs) != 1 {
		return nil, fmt.Errorf("one checkpoint endpoint required")
	}
	b, err := json.Marshal(frame)
	if err != nil {
		return nil, err
	}
	body := io.MultiReader(bytes.NewReader(append(b, '\n')), reader)
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimRight(c.options.URLs[0], "/")+"/v1/shards/"+url.PathEscape(c.options.Shard)+"/checkpoint-stream", body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	response, err := c.options.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("checkpoint HTTP %d", response.StatusCode)
	}
	var receipts []r.Receipt
	err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&receipts)
	return receipts, err
}
func receiveCheckpoint(w http.ResponseWriter, req *http.Request, n Replica) error {
	target, ok := n.(r.CheckpointPeer)
	if !ok {
		return fmt.Errorf("stream checkpoint unsupported")
	}
	reader := bufio.NewReaderSize(req.Body, 32<<10)
	header, err := reader.ReadSlice('\n')
	if err != nil {
		return err
	}
	var frame r.CheckpointFrame
	if err = json.Unmarshal(header, &frame); err != nil {
		return err
	}
	receipts, err := target.SyncCheckpoint(req.Context(), frame, reader)
	if err != nil {
		return err
	}
	write(w, 200, receipts)
	return nil
}
