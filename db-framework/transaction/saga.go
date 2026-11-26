package txn

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	core "dbplan/framework/api"
	"dbplan/storage"
)

// Saga actions must honor their idempotency key: a process may crash after the
// side effect but before checkpointing. A saga has visible intermediate states.
type SagaStep struct {
	ID       string
	Do, Undo func(context.Context, string) error
}
type SagaRequest struct {
	ID, Fingerprint string
	Steps           []SagaStep
}
type SagaResult struct {
	State           core.State
	Next, Undo      int
	Digest, Failure string
}
type SagaOptions struct {
	Engine    storage.Engine
	Namespace string
}
type Saga struct {
	mu      sync.Mutex
	options SagaOptions
}

func NewSaga(o SagaOptions) (*Saga, error) {
	if o.Engine == nil || o.Namespace == "" {
		return nil, core.E(core.Invalid, "saga engine and namespace required")
	}
	return &Saga{options: o}, nil
}
func (s *Saga) Execute(ctx context.Context, r SagaRequest) (SagaResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.ID == "" || r.Fingerprint == "" || len(r.Steps) == 0 {
		return SagaResult{}, core.E(core.Invalid, "saga id, fingerprint and steps required")
	}
	var names []string
	seen := map[string]bool{}
	for _, step := range r.Steps {
		if step.ID == "" || seen[step.ID] || step.Do == nil || step.Undo == nil {
			return SagaResult{}, core.E(core.Invalid, "invalid saga step")
		}
		seen[step.ID] = true
		names = append(names, step.ID)
	}
	digest := core.Digest([]any{r.Fingerprint, names})
	key := []byte("saga/" + core.Digest([]string{s.options.Namespace, r.ID}))
	result := SagaResult{State: core.Preparing, Digest: digest, Undo: -1}
	b, err := s.options.Engine.Get(key)
	if err != nil {
		return result, err
	}
	if b != nil {
		if err = json.Unmarshal(b, &result); err != nil {
			return result, err
		}
		if result.Digest != digest {
			return result, core.E(core.Mismatch, "saga id reused")
		}
	}
	save := func() error {
		b, err := json.Marshal(result)
		if err != nil {
			return err
		}
		return s.options.Engine.Write([]storage.Update{{Key: key, Value: b}})
	}
	if b == nil {
		if err = save(); err != nil {
			return result, err
		}
	}
	if result.State == core.Committed {
		return result, nil
	}
	if result.State == core.RolledBack {
		return result, core.E(core.Aborted, "%s", result.Failure)
	}
	// 'prepared' is the persisted compensation phase; no XA lock is implied.
	if result.State == core.Preparing {
		for result.Next < len(r.Steps) {
			step := r.Steps[result.Next]
			if err = step.Do(ctx, core.BranchID(r.ID, step.ID)); err != nil {
				if ctx.Err() != nil {
					return result, uncertain(r.ID, err)
				}
				result.State = core.Prepared
				result.Undo = result.Next
				result.Failure = err.Error()
				if err = save(); err != nil {
					return result, uncertain(r.ID, err)
				}
				break
			}
			result.Next++
			if err = save(); err != nil {
				return result, uncertain(r.ID, err)
			}
		}
		if result.Next == len(r.Steps) {
			result.State = core.Committed
			if err = save(); err != nil {
				return result, uncertain(r.ID, err)
			}
			return result, nil
		}
	}
	for result.Undo >= 0 {
		step := r.Steps[result.Undo]
		if err = step.Undo(ctx, core.BranchID(r.ID, step.ID)); err != nil {
			return result, uncertain(r.ID, err)
		}
		result.Undo--
		if err = save(); err != nil {
			return result, uncertain(r.ID, err)
		}
	}
	result.State = core.RolledBack
	if err = save(); err != nil {
		return result, uncertain(r.ID, err)
	}
	return result, fmt.Errorf("%w: %s", core.E(core.Aborted, "saga %s", r.ID), result.Failure)
}
