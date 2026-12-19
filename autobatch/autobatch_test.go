package autobatch

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	ds "github.com/ipfs/go-datastore"
	dstest "github.com/ipfs/go-datastore/test"
)

func TestAutobatch(t *testing.T) {
	dstest.SubtestAll(t, NewAutoBatching(ds.NewMapDatastore(), 16))
}

func TestFlushing(t *testing.T) {
	ctx := context.Background()

	child := ds.NewMapDatastore()
	d := NewAutoBatching(child, 16)

	var keys []ds.Key
	for i := range 16 {
		keys = append(keys, ds.NewKey(fmt.Sprintf("test%d", i)))
	}
	v := []byte("hello world")

	for _, k := range keys {
		err := d.Put(ctx, k, v)
		if err != nil {
			t.Fatal(err)
		}
	}

	// Get works normally.
	for _, k := range keys {
		val, err := d.Get(ctx, k)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(val, v) {
			t.Fatal("wrong value")
		}
	}

	// Not flushed
	_, err := child.Get(ctx, keys[0])
	if err != ds.ErrNotFound {
		t.Fatal("shouldnt have found value")
	}

	// Delete works.
	err = d.Delete(ctx, keys[14])
	if err != nil {
		t.Fatal(err)
	}
	_, err = d.Get(ctx, keys[14])
	if err != ds.ErrNotFound {
		t.Fatal(err)
	}

	// Still not flushed
	_, err = child.Get(ctx, keys[0])
	if err != ds.ErrNotFound {
		t.Fatal("shouldnt have found value")
	}

	// Final put flushes.
	err = d.Put(ctx, ds.NewKey("test16"), v)
	if err != nil {
		t.Fatal(err)
	}

	// should be flushed now, try to get keys from child datastore
	for _, k := range keys[:14] {
		val, err := child.Get(ctx, k)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(val, v) {
			t.Fatal("wrong value")
		}
	}

	// Never flushed the deleted key.
	_, err = child.Get(ctx, keys[14])
	if err != ds.ErrNotFound {
		t.Fatal("shouldnt have found value")
	}

	// Delete doesn't flush
	err = d.Delete(ctx, keys[0])
	if err != nil {
		t.Fatal(err)
	}

	val, err := child.Get(ctx, keys[0])
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(val, v) {
		t.Fatal("wrong value")
	}
}

func TestSync(t *testing.T) {
	ctx := context.Background()

	child := ds.NewMapDatastore()
	d := NewAutoBatching(child, 100)

	put := func(key ds.Key) {
		if err := d.Put(ctx, key, []byte(key.String())); err != nil {
			t.Fatal(err)
		}
	}
	del := func(key ds.Key) {
		if err := d.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
	}

	get := func(d ds.Datastore, key ds.Key) {
		val, err := d.Get(ctx, key)
		if err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(val, []byte(key.String())) {
			t.Fatal("wrong value")
		}
	}
	invalidGet := func(d ds.Datastore, key ds.Key) {
		if _, err := d.Get(ctx, key); err != ds.ErrNotFound {
			t.Fatal("should not have found value")
		}
	}

	// Test if Syncing Puts works
	internalSyncTest(t, d, child, put, del, get, invalidGet)

	// Test if Syncing Deletes works
	internalSyncTest(t, d, child, del, put, invalidGet, get)
}

// This function can be used to test Sync Puts and Deletes
// For clarity comments are written as if op = Put and undoOp = Delete
func internalSyncTest(t *testing.T, d, child ds.Datastore, op, undoOp func(ds.Key),
	checkOp, checkUndoOp func(ds.Datastore, ds.Key)) {

	ctx := context.Background()

	var keys []ds.Key
	keymap := make(map[ds.Key]int)
	for i := range 4 {
		k := ds.NewKey(fmt.Sprintf("%d", i))
		keymap[k] = len(keys)
		keys = append(keys, k)
		for j := range 2 {
			k := ds.NewKey(fmt.Sprintf("%d/%d", i, j))
			keymap[k] = len(keys)
			keys = append(keys, k)
			for k := range 2 {
				k := ds.NewKey(fmt.Sprintf("%d/%d/%d", i, j, k))
				keymap[k] = len(keys)
				keys = append(keys, k)
			}
		}
	}

	for _, k := range keys {
		op(k)
	}

	// Get works normally.
	for _, k := range keys {
		checkOp(d, k)
	}

	// Put not flushed
	checkUndoOp(child, ds.NewKey("0"))

	// Delete works.
	deletedKey := ds.NewKey("2/1/1")
	undoOp(deletedKey)
	checkUndoOp(d, deletedKey)

	// Put still not flushed
	checkUndoOp(child, ds.NewKey("0"))

	// Sync the tree "0/*/*"
	if err := d.Sync(ctx, ds.NewKey("0")); err != nil {
		t.Fatal(err)
	}

	// Try to get keys "0/*/*" from the child datastore
	checkKeyRange(t, keymap, keys, d, [][]string{{"0", "0/1/1"}}, checkOp)

	// Verify no other keys were synchronized
	checkKeyRange(t, keymap, keys, child, [][]string{{"1", "3/1/1"}}, checkUndoOp)

	// Sync the tree "1/1/*"
	if err := d.Sync(ctx, ds.NewKey("1/1")); err != nil {
		t.Fatal(err)
	}

	// Try to get keys "0/*/*" and "1/1/*" from the child datastore
	checkKeyRange(t, keymap, keys, d, [][]string{{"0", "0/1/1"}, {"1/1", "1/1/1"}}, checkOp)

	// Verify no other keys were synchronized
	checkKeyRange(t, keymap, keys, child, [][]string{{"1", "1/0/1"}, {"2", "3/1/1"}}, checkUndoOp)

	// Sync the tree "3/1/1"
	if err := d.Sync(ctx, ds.NewKey("3/1/1")); err != nil {
		t.Fatal(err)
	}

	// Try to get keys "0/*/*", "1/1/*", "3/1/1" from the child datastore
	checkKeyRange(t, keymap, keys, d, [][]string{{"0", "0/1/1"}, {"1/1", "1/1/1"}, {"3/1/1", "3/1/1"}}, checkOp)

	// Verify no other keys were synchronized
	checkKeyRange(t, keymap, keys, child, [][]string{{"1", "1/0/1"}, {"2", "3/1/0"}}, checkUndoOp)

	if err := d.Sync(ctx, ds.Key{}); err != nil {
		t.Fatal(err)
	}

	// Never flushed the deleted key.
	checkUndoOp(child, deletedKey)

	// Try to get all keys except the deleted key from the child datastore
	checkKeyRange(t, keymap, keys, d, [][]string{{"0", "2/1/0"}, {"3", "3/1/1"}}, checkOp)

	// Add the deleted key into the datastore
	op(deletedKey)

	// Sync it
	if err := d.Sync(ctx, deletedKey); err != nil {
		t.Fatal(err)
	}

	// Check it
	checkOp(d, deletedKey)
}

func checkKeyRange(t *testing.T, keymap map[ds.Key]int, keys []ds.Key,
	d ds.Datastore, validKeyRanges [][]string, checkFn func(ds.Datastore, ds.Key)) {
	t.Helper()
	for _, validKeyBoundaries := range validKeyRanges {
		start, end := keymap[ds.NewKey(validKeyBoundaries[0])], keymap[ds.NewKey(validKeyBoundaries[1])]
		for _, k := range keys[start:end] {
			checkFn(d, k)
		}
	}
}

type failingCommitBatch struct {
	ds.Batch
	commitErr error
}

func (b *failingCommitBatch) Commit(ctx context.Context) error {
	if b.commitErr != nil {
		return b.commitErr
	}
	return b.Batch.Commit(ctx)
}

type failingCommitDS struct {
	ds.Batching
	commitErr error
}

func (d *failingCommitDS) Batch(ctx context.Context) (ds.Batch, error) {
	b, err := d.Batching.Batch(ctx)
	if err != nil {
		return nil, err
	}
	return &failingCommitBatch{Batch: b, commitErr: d.commitErr}, nil
}

func TestFlushAndSyncPreserveBufferOnCommitError(t *testing.T) {
	ctx := context.Background()
	commitErr := ds.ErrBatchUnsupported
	child := &failingCommitDS{Batching: ds.NewMapDatastore(), commitErr: commitErr}
	ab := NewAutoBatching(child, 10)

	k1 := ds.NewKey("/a/1")
	if err := ab.Put(ctx, k1, []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := ab.Flush(ctx); err != commitErr {
		t.Fatalf("expected commitErr, got %v", err)
	}
	if got, err := ab.Get(ctx, k1); err != nil || string(got) != "v1" {
		t.Fatalf("Flush lost buffered key on commit failure: got (%q, %v)", got, err)
	}

	if err := ab.Sync(ctx, ds.NewKey("/a")); err != commitErr {
		t.Fatalf("expected commitErr from Sync, got %v", err)
	}
	if got, err := ab.Get(ctx, k1); err != nil || string(got) != "v1" {
		t.Fatalf("Sync lost buffered key on commit failure: got (%q, %v)", got, err)
	}

	// Once commit succeeds, Flush commits to child and clears buffer.
	child.commitErr = nil
	if err := ab.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := child.Get(ctx, k1); err != nil || string(got) != "v1" {
		t.Fatalf("expected committed value in child, got (%q, %v)", got, err)
	}
}
