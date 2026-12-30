// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package seekparquet

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/seekparquet/go/internal/testutil"
)

// First keys are retained routing information, even if page bounds are
// shortened to only a few bytes. They share the index budget.
func TestFirstKeysShareIndexBudget(t *testing.T) {
	const groups = 32
	const keyBytes = 128 * 1024
	keys := make([]string, groups)
	for i := range keys {
		keys[i] = fmt.Sprintf("%04d", i) + strings.Repeat("x", keyBytes-4)
	}
	dir := write(t, parts(testutil.Part{GroupRows: 1, PageBytes: 256 * 1024, IndexSizeLimit: 2}, keys))
	if err := verifyErr(dir, OpenOptions{Limits: Limits{IndexMemory: 4096}}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("Verify: %v, want ErrLimitExceeded", err)
	}
	warm := verified(t, dir, OpenOptions{})
	var want int64
	for _, p := range warm.r.parts {
		for i := range p.index {
			want += p.index[i].Load().size
		}
	}
	want += groups * keyBytes
	if got := warm.r.indexMemory.Load(); got != want {
		t.Fatalf("charged %d, want %d", got, want)
	}
	exact := verified(t, dir, OpenOptions{Limits: Limits{IndexMemory: want}})
	if got := exact.r.indexMemory.Load(); got != want {
		t.Fatalf("exact budget charged %d, want %d", got, want)
	}
	if err := verifyErr(dir, OpenOptions{Limits: Limits{IndexMemory: want - 1}}); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("one byte short: %v, want ErrLimitExceeded", err)
	}
}

func TestConcurrentFirstKeyAdmission(t *testing.T) {
	key := []byte("first")
	r := oneGroup(Limits{IndexMemory: int64(len(key))})
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			if err := r.noteFirst(groupRef{}, key); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := r.indexMemory.Load(); got != int64(len(key)) {
		t.Fatalf("charged %d, want %d", got, len(key))
	}
	key[0] = 'X'
	if got := string(*r.group(groupRef{}).first.Load()); got != "first" {
		t.Fatalf("retained key aliases input: %q", got)
	}
}

func TestFirstKeyAdmissionFailureDoesNotPublish(t *testing.T) {
	r := oneGroup(Limits{IndexMemory: 4})
	if err := r.noteFirst(groupRef{}, []byte("first")); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("admit: %v", err)
	}
	if r.group(groupRef{}).first.Load() != nil || r.indexMemory.Load() != 0 {
		t.Fatal("failed admission retained or charged a key")
	}
	must(t, r.noteFirst(groupRef{}, []byte("fits")))
	if r.indexMemory.Load() != 4 {
		t.Fatal("failed admission consumed budget")
	}
}

// oneGroup returns a reader of one checked part holding one row group.
func oneGroup(lim Limits) *reader {
	r := &reader{limits: lim}
	p := &part{dataFile: &dataFile{r: r}, groups: []*group{{}}}
	p.ready.Store(true)
	r.parts = []*part{p}
	return r
}
