package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
)

// ConfChangeType selects the kind of membership change.
type ConfChangeType uint8

const (
	ConfChangeAddNode ConfChangeType = iota + 1
	ConfChangeRemoveNode
)

func (t ConfChangeType) String() string {
	switch t {
	case ConfChangeAddNode:
		return "add"
	case ConfChangeRemoveNode:
		return "remove"
	}
	return fmt.Sprintf("ConfChangeType(%d)", uint8(t))
}

// ConfChange adds or removes a single voter. Changing one server at a time
// guarantees that the old and new majorities overlap, so no joint consensus
// phase is needed (Ongaro, "Consensus: Bridging Theory and Practice", §4.1).
type ConfChange struct {
	Type ConfChangeType
	Node NodeID
}

func (cc ConfChange) String() string { return fmt.Sprintf("%s %d", cc.Type, cc.Node) }

const confChangeSize = 9

// Encode returns the wire form stored in an EntryConfChange entry.
func (cc ConfChange) Encode() []byte {
	b := make([]byte, confChangeSize)
	b[0] = byte(cc.Type)
	binary.BigEndian.PutUint64(b[1:], uint64(cc.Node))
	return b
}

// DecodeConfChange parses the payload of an EntryConfChange entry.
func DecodeConfChange(b []byte) (ConfChange, error) {
	if len(b) != confChangeSize {
		return ConfChange{}, fmt.Errorf("raft: conf change payload has %d bytes, want %d", len(b), confChangeSize)
	}
	cc := ConfChange{Type: ConfChangeType(b[0]), Node: NodeID(binary.BigEndian.Uint64(b[1:]))}
	if cc.Type != ConfChangeAddNode && cc.Type != ConfChangeRemoveNode {
		return ConfChange{}, fmt.Errorf("raft: unknown conf change type %d", b[0])
	}
	if cc.Node == None {
		return ConfChange{}, errors.New("raft: conf change names node 0")
	}
	return cc, nil
}

// applyConfChange returns the membership that results from applying cc to c.
// It reports an error if the change is a no-op or would leave no voters.
func applyConfChange(c ConfState, cc ConfChange) (ConfState, error) {
	switch cc.Type {
	case ConfChangeAddNode:
		if c.Contains(cc.Node) {
			return c, fmt.Errorf("raft: node %d is already a voter", cc.Node)
		}
		voters := append(slices.Clone(c.Voters), cc.Node)
		slices.Sort(voters)
		return ConfState{Voters: voters}, nil
	case ConfChangeRemoveNode:
		if !c.Contains(cc.Node) {
			return c, fmt.Errorf("raft: node %d is not a voter", cc.Node)
		}
		if len(c.Voters) == 1 {
			return c, errors.New("raft: cannot remove the last voter")
		}
		voters := make([]NodeID, 0, len(c.Voters)-1)
		for _, v := range c.Voters {
			if v != cc.Node {
				voters = append(voters, v)
			}
		}
		return ConfState{Voters: voters}, nil
	}
	return c, fmt.Errorf("raft: unknown conf change type %d", cc.Type)
}
