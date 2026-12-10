package keytransform

import (
	"context"
	"errors"

	ds "github.com/ipfs/go-datastore"
	dsq "github.com/ipfs/go-datastore/query"
)

// Wrap wraps a given datastore with a KeyTransform function.
// The resulting wrapped datastore will use the transform on all Datastore
// operations.
func Wrap(child ds.Datastore, t KeyTransform) *Datastore {
	if t == nil {
		panic("t (KeyTransform) is nil")
	}

	if child == nil {
		panic("child (ds.Datastore) is nil")
	}

	return &Datastore{child: child, KeyTransform: t}
}

// Datastore keeps a KeyTransform function
type Datastore struct {
	child ds.Datastore

	KeyTransform
}

var _ ds.Datastore = (*Datastore)(nil)
var _ ds.Batching = (*Datastore)(nil)
var _ ds.TxnDatastore = (*Datastore)(nil)
var _ ds.Shim = (*Datastore)(nil)
var _ ds.PersistentDatastore = (*Datastore)(nil)
var _ ds.CheckedDatastore = (*Datastore)(nil)
var _ ds.ScrubbedDatastore = (*Datastore)(nil)
var _ ds.GCDatastore = (*Datastore)(nil)

// Children implements ds.Shim
func (d *Datastore) Children() []ds.Datastore {
	return []ds.Datastore{d.child}
}

// Put stores the given value, transforming the key first.
func (d *Datastore) Put(ctx context.Context, key ds.Key, value []byte) (err error) {
	return d.child.Put(ctx, d.ConvertKey(key), value)
}

// Sync implements Datastore.Sync
func (d *Datastore) Sync(ctx context.Context, prefix ds.Key) error {
	return d.child.Sync(ctx, d.ConvertKey(prefix))
}

// Get returns the value for given key, transforming the key first.
func (d *Datastore) Get(ctx context.Context, key ds.Key) (value []byte, err error) {
	return d.child.Get(ctx, d.ConvertKey(key))
}

// Has returns whether the datastore has a value for a given key, transforming
// the key first.
func (d *Datastore) Has(ctx context.Context, key ds.Key) (exists bool, err error) {
	return d.child.Has(ctx, d.ConvertKey(key))
}

// GetSize returns the size of the value named by the given key, transforming
// the key first.
func (d *Datastore) GetSize(ctx context.Context, key ds.Key) (size int, err error) {
	return d.child.GetSize(ctx, d.ConvertKey(key))
}

// Delete removes the value for given key
func (d *Datastore) Delete(ctx context.Context, key ds.Key) (err error) {
	return d.child.Delete(ctx, d.ConvertKey(key))
}

// Query implements Query, inverting keys on the way back out.
func (d *Datastore) Query(ctx context.Context, q dsq.Query) (dsq.Results, error) {
	nq, cq := d.prepareQuery(q)

	cqr, err := d.child.Query(ctx, cq)
	if err != nil {
		return nil, err
	}

	qr := dsq.ResultsFromIterator(q, dsq.Iterator{
		Next: func() (dsq.Result, bool) {
			r, ok := cqr.NextSync()
			if !ok {
				return r, false
			}
			if r.Error == nil {
				r.Entry.Key = d.InvertKey(ds.RawKey(r.Entry.Key)).String()
			}
			return r, true
		},
		Close: func() error {
			return cqr.Close()
		},
	})
	return dsq.NaiveQueryApply(nq, qr), nil
}

// Split the query into a child query and a naive query. That way, we can make
// the child datastore do as much work as possible.
func (d *Datastore) prepareQuery(q dsq.Query) (naive, child dsq.Query) {

	// First, put everything in the child query. Then, start taking things
	// out.
	child = q

	// Always let the child handle the key prefix.
	child.Prefix = d.ConvertKey(ds.NewKey(child.Prefix)).String()

	// A PrefixTransform maps a key to the plain concatenation of its prefix
	// and that key. That makes it order-preserving, so the child datastore's
	// built-in ordering can be used, and it also makes the raw key strings in
	// the query filters mappable onto the child's key space by prepending the
	// same prefix. No other transform gives us either property.
	var keyPrefix string
	orderPreserving := false
	switch t := d.KeyTransform.(type) {
	case PrefixTransform:
		keyPrefix, orderPreserving = t.Prefix.String(), true
	case *PrefixTransform:
		keyPrefix, orderPreserving = t.Prefix.String(), true
	}
	if keyPrefix == "/" {
		// The root prefix is the identity on keys.
		keyPrefix = ""
	}

	// Try to let the child handle ordering.
orders:
	for i, o := range child.Orders {
		switch o.(type) {
		case dsq.OrderByValue, *dsq.OrderByValue,
			dsq.OrderByValueDescending, *dsq.OrderByValueDescending:
			// Key doesn't matter.
			continue
		case dsq.OrderByKey, *dsq.OrderByKey,
			dsq.OrderByKeyDescending, *dsq.OrderByKeyDescending:
			// if the key transform preserves order, we can delegate to the
			// child datastore.
			if orderPreserving {
				// When sorting, we compare with the first Order, then, if
				// equal, we compare with the second Order, etc. However, keys
				// are _unique_ so we'll never apply any additional orders
				// after ordering by key.
				child.Orders = child.Orders[:i+1]
				break orders
			}
		}

		// Can't handle this order under transform, punt it to a naive
		// ordering.
		naive.Orders = q.Orders
		child.Orders = nil
		naive.Offset = q.Offset
		child.Offset = 0
		naive.Limit = q.Limit
		child.Limit = 0
		break
	}

	// Try to let the child handle the filters.

	// don't modify the original filters.
	child.Filters = append([]dsq.Filter(nil), child.Filters...)

	for i, f := range child.Filters {
		switch f := f.(type) {
		case dsq.FilterValueCompare, *dsq.FilterValueCompare:
			continue
		case dsq.FilterKeyCompare:
			if orderPreserving {
				child.Filters[i] = dsq.FilterKeyCompare{
					Op:  f.Op,
					Key: keyPrefix + f.Key,
				}
				continue
			}
		case *dsq.FilterKeyCompare:
			if orderPreserving {
				child.Filters[i] = &dsq.FilterKeyCompare{
					Op:  f.Op,
					Key: keyPrefix + f.Key,
				}
				continue
			}
		case dsq.FilterKeyPrefix:
			if orderPreserving {
				child.Filters[i] = dsq.FilterKeyPrefix{
					Prefix: keyPrefix + f.Prefix,
				}
				continue
			}
		case *dsq.FilterKeyPrefix:
			if orderPreserving {
				child.Filters[i] = &dsq.FilterKeyPrefix{
					Prefix: keyPrefix + f.Prefix,
				}
				continue
			}
		}

		// Not a known filter, or a key filter that cannot be mapped onto the
		// child's key space; defer to the naive implementation.
		naive.Filters = q.Filters
		child.Filters = nil
		naive.Offset = q.Offset
		child.Offset = 0
		naive.Limit = q.Limit
		child.Limit = 0
		break
	}
	return
}

func (d *Datastore) Close() error {
	return d.child.Close()
}

// DiskUsage implements the PersistentDatastore interface.
func (d *Datastore) DiskUsage(ctx context.Context) (uint64, error) {
	return ds.DiskUsage(ctx, d.child)
}

func (d *Datastore) Batch(ctx context.Context) (ds.Batch, error) {
	bds, ok := d.child.(ds.Batching)
	if !ok {
		return nil, ds.ErrBatchUnsupported
	}

	childbatch, err := bds.Batch(ctx)
	if err != nil {
		return nil, err
	}
	return &transformBatch{
		dst: childbatch,
		f:   d.ConvertKey,
	}, nil
}

func (d *Datastore) NewTransaction(ctx context.Context, readOnly bool) (ds.Txn, error) {
	tds, ok := d.child.(ds.TxnDatastore)
	if !ok {
		return nil, errors.New("keytransform: transaction feature not supported")
	}

	childTxn, err := tds.NewTransaction(ctx, readOnly)
	if err != nil {
		return nil, err
	}

	return &transformTxn{
		dst: childTxn,
		f:   d.ConvertKey,
	}, nil
}

type transformBatch struct {
	dst ds.Batch

	f KeyMapping
}

var _ ds.Batch = (*transformBatch)(nil)

func (t *transformBatch) Put(ctx context.Context, key ds.Key, val []byte) error {
	return t.dst.Put(ctx, t.f(key), val)
}

func (t *transformBatch) Delete(ctx context.Context, key ds.Key) error {
	return t.dst.Delete(ctx, t.f(key))
}

func (t *transformBatch) Commit(ctx context.Context) error {
	return t.dst.Commit(ctx)
}

type transformTxn struct {
	ds  *Datastore
	dst ds.Txn

	f KeyMapping
}

var _ ds.Txn = (*transformTxn)(nil)

func (t *transformTxn) Put(ctx context.Context, key ds.Key, val []byte) error {
	return t.dst.Put(ctx, t.f(key), val)
}

func (t *transformTxn) Delete(ctx context.Context, key ds.Key) error {
	return t.dst.Delete(ctx, t.f(key))
}

func (t *transformTxn) Commit(ctx context.Context) error {
	return t.dst.Commit(ctx)
}

func (t *transformTxn) Get(ctx context.Context, key ds.Key) (value []byte, err error) {
	return t.dst.Get(ctx, t.f(key))
}

func (t *transformTxn) Has(ctx context.Context, key ds.Key) (exists bool, err error) {
	return t.dst.Has(ctx, t.f(key))
}

func (t *transformTxn) GetSize(ctx context.Context, key ds.Key) (size int, err error) {
	return t.dst.GetSize(ctx, t.f(key))
}

func (t *transformTxn) Query(ctx context.Context, q dsq.Query) (dsq.Results, error) {
	return t.ds.Query(ctx, q)
}

func (t *transformTxn) Discard(ctx context.Context) {
	t.dst.Discard(ctx)
}

func (d *Datastore) Check(ctx context.Context) error {
	if c, ok := d.child.(ds.CheckedDatastore); ok {
		return c.Check(ctx)
	}
	return nil
}

func (d *Datastore) Scrub(ctx context.Context) error {
	if c, ok := d.child.(ds.ScrubbedDatastore); ok {
		return c.Scrub(ctx)
	}
	return nil
}

func (d *Datastore) CollectGarbage(ctx context.Context) error {
	if c, ok := d.child.(ds.GCDatastore); ok {
		return c.CollectGarbage(ctx)
	}
	return nil
}
