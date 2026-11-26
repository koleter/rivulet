package mvcc

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

// Errors belong to the reusable MVCC API, independently of any database
// framework's wire protocol or transaction coordinator.
type Code string

const (
	Invalid  Code = "invalid"
	Conflict Code = "conflict"
	Mismatch Code = "id_reused"
	InDoubt  Code = "in_doubt"
)

type Error struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }
func E(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}
func digest(v any) string {
	b, _ := json.Marshal(v)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
