// Package routing implements static rendezvous hashing. Changing membership
// requires an explicit migration protocol, which this version does not provide.
package routing

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

type Static struct{ Groups []string }

func New(groups []string) (*Static, error) {
	if len(groups) == 0 {
		return nil, fmt.Errorf("at least one group required")
	}
	seen := map[string]bool{}
	for _, g := range groups {
		if g == "" || seen[g] {
			return nil, fmt.Errorf("empty or duplicate group")
		}
		seen[g] = true
	}
	return &Static{Groups: append([]string(nil), groups...)}, nil
}
func (s *Static) Route(key string) string {
	var best [32]byte
	chosen := ""
	for _, g := range s.Groups {
		h := sha256.Sum256(Tuple(g, key))
		if chosen == "" || bytes.Compare(h[:], best[:]) > 0 {
			chosen = g
			best = h
		}
	}
	return chosen
}

// Tuple is an injective binary tuple encoding; delimiters in user input cannot
// cause namespace collisions. It is not an order-preserving range-key codec.
func Tuple(parts ...string) []byte {
	var out []byte
	for _, p := range parts {
		out = binary.BigEndian.AppendUint64(out, uint64(len(p)))
		out = append(out, []byte(p)...)
	}
	return out
}
