// SPDX-License-Identifier: Apache-2.0

package overlay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// The index is a persistent treap of key boundaries. The hash of a key
// determines its priority independently of insertion order. Updating a
// range splits off its old middle subtree without loading the subtree.
type boundary struct {
	Key     []byte
	Binding *Binding
}

type node struct {
	boundary
	Left, Right string
}

type tree struct {
	ctx     context.Context
	store   Store
	cache   map[string]node
	pending map[string][]byte
}

func openTree(ctx context.Context, s Store) *tree {
	return &tree{ctx: ctx, store: s, cache: make(map[string]node), pending: make(map[string][]byte)}
}

func digest(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}

func validID(id string) bool {
	if len(id) != 2*sha256.Size {
		return false
	}
	for _, c := range id {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// A deliberately conservative ceiling bounds recursion even for inputs
// selected to give this deterministic priority function a skewed tree.
func (t *tree) load(id string, depth int) (node, error) {
	if err := t.ctx.Err(); err != nil {
		return node{}, err
	}
	if depth > 128 {
		return node{}, errors.New("overlay index depth exceeds 128")
	}
	if n, ok := t.cache[id]; ok {
		return n, nil
	}
	if !validID(id) {
		return node{}, errors.New("invalid overlay node reference")
	}

	data, err := t.store.Get(t.ctx, id)
	if err != nil {
		return node{}, err
	}
	if digest(data) != id {
		return node{}, fmt.Errorf("overlay node %s has wrong digest", id)
	}
	var n node
	if err := json.Unmarshal(data, &n); err != nil {
		return node{}, err
	}
	canonical, err := json.Marshal(n)
	if err != nil || !bytes.Equal(canonical, data) {
		return node{}, errors.New("invalid overlay node encoding")
	}
	if n.Key == nil || n.Left != "" && !validID(n.Left) || n.Right != "" && !validID(n.Right) {
		return node{}, errors.New("invalid overlay boundary")
	}
	t.cache[id] = n
	return n, nil
}

func (t *tree) stage(n node) (string, error) {
	data, err := json.Marshal(n)
	if err != nil {
		return "", err
	}
	id := digest(data)
	if _, ok := t.cache[id]; !ok {
		t.cache[id] = n
		t.pending[id] = data
	}
	return id, nil
}

// flush writes only the new nodes reachable from the completed edit.
// Children are put before their parent. Store defines the commit boundary.
func (t *tree) flush(id string, depth int) error {
	data, ok := t.pending[id]
	if !ok {
		return nil
	}
	n, err := t.load(id, depth)
	if err != nil {
		return err
	}
	if err := t.flush(n.Left, depth+1); err != nil {
		return err
	}
	if err := t.flush(n.Right, depth+1); err != nil {
		return err
	}
	if err := t.store.Put(t.ctx, id, data); err != nil {
		return err
	}
	delete(t.pending, id)
	return nil
}

// split returns boundaries strictly below and strictly above key.
func (t *tree) split(id string, key []byte, depth int) (left, right string, err error) {
	if id == "" {
		return "", "", nil
	}
	n, err := t.load(id, depth)
	if err != nil {
		return "", "", err
	}
	switch cmp := bytes.Compare(n.Key, key); {
	case cmp < 0:
		n.Right, right, err = t.split(n.Right, key, depth+1)
		if err == nil {
			left, err = t.stage(n)
		}
	case cmp > 0:
		left, n.Left, err = t.split(n.Left, key, depth+1)
		if err == nil {
			right, err = t.stage(n)
		}
	default:
		left, right = n.Left, n.Right
	}
	return left, right, err
}

// join requires every left key to precede every right key.
func (t *tree) join(left, right string, depth int) (string, error) {
	if left == "" {
		return right, nil
	}
	if right == "" {
		return left, nil
	}
	a, err := t.load(left, depth)
	if err != nil {
		return "", err
	}
	b, err := t.load(right, depth)
	if err != nil {
		return "", err
	}
	ap, bp := sha256.Sum256(a.Key), sha256.Sum256(b.Key)
	if bytes.Compare(ap[:], bp[:]) <= 0 {
		a.Right, err = t.join(a.Right, right, depth+1)
		if err != nil {
			return "", err
		}
		return t.stage(a)
	}
	b.Left, err = t.join(left, b.Left, depth+1)
	if err != nil {
		return "", err
	}
	return t.stage(b)
}

func (t *tree) floor(id string, key []byte) (*Binding, error) {
	var found *Binding
	for depth := 0; id != ""; depth++ {
		n, err := t.load(id, depth)
		if err != nil {
			return nil, err
		}
		switch cmp := bytes.Compare(n.Key, key); {
		case cmp == 0:
			return n.Binding, nil
		case cmp < 0:
			found, id = n.Binding, n.Right
		default:
			id = n.Left
		}
	}
	return found, nil
}

func (t *tree) replace(id string, r Range, b Binding) (string, error) {
	var after string
	if r.End != nil {
		restore, err := t.floor(id, r.End)
		if err != nil {
			return "", err
		}
		_, right, err := t.split(id, r.End, 0)
		if err != nil {
			return "", err
		}
		end, err := t.stage(node{boundary: boundary{Key: r.End, Binding: restore}})
		if err != nil {
			return "", err
		}
		after, err = t.join(end, right, 0)
		if err != nil {
			return "", err
		}
	}

	var left string
	if len(r.Start) > 0 {
		var err error
		left, _, err = t.split(id, r.Start, 0)
		if err != nil {
			return "", err
		}
	}

	start, err := t.stage(node{boundary: boundary{Key: append([]byte{}, r.Start...), Binding: &b}})
	if err != nil {
		return "", err
	}
	before, err := t.join(left, start, 0)
	if err != nil {
		return "", err
	}
	return t.join(before, after, 0)
}

func (t *tree) between(id string, lo, hi []byte, depth int, fn func(boundary) error) error {
	if id == "" {
		return nil
	}
	n, err := t.load(id, depth)
	if err != nil {
		return err
	}
	if bytes.Compare(n.Key, lo) <= 0 {
		return t.between(n.Right, lo, hi, depth+1, fn)
	}
	if hi != nil && bytes.Compare(n.Key, hi) >= 0 {
		return t.between(n.Left, lo, hi, depth+1, fn)
	}
	if err := t.between(n.Left, lo, hi, depth+1, fn); err != nil {
		return err
	}
	if err := fn(n.boundary); err != nil {
		return err
	}
	return t.between(n.Right, lo, hi, depth+1, fn)
}
