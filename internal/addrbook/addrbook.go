// Package addrbook parses the node address lists taken by the command-line
// tools, such as "1=10.0.0.1:7001,2=10.0.0.2:7001".
package addrbook

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/sunilsk17/Keel/raft"
)

// Parse parses a comma-separated list of id=address pairs.
func Parse(s string) (map[raft.NodeID]string, error) {
	out := make(map[raft.NodeID]string)
	for _, f := range strings.Split(s, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		k, v, ok := strings.Cut(f, "=")
		if !ok || v == "" {
			return nil, fmt.Errorf("address list: %q is not id=address", f)
		}
		id, err := strconv.ParseUint(k, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("address list: bad node id %q", k)
		}
		if _, dup := out[raft.NodeID(id)]; dup {
			return nil, fmt.Errorf("address list: node %d listed twice", id)
		}
		out[raft.NodeID(id)] = v
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("address list is empty")
	}
	return out, nil
}

// IDs parses a comma-separated list of node IDs.
func IDs(s string) ([]raft.NodeID, error) {
	var out []raft.NodeID
	for _, f := range strings.Split(s, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		id, err := strconv.ParseUint(f, 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("bad node id %q", f)
		}
		out = append(out, raft.NodeID(id))
	}
	return out, nil
}

// Sorted returns the IDs of an address map in increasing order.
func Sorted(m map[raft.NodeID]string) []raft.NodeID {
	ids := make([]raft.NodeID, 0, len(m))
	for id := range m {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}
