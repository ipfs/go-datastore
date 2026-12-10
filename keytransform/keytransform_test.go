package keytransform_test

import (
	"context"
	"slices"
	"testing"

	ds "github.com/ipfs/go-datastore"
	kt "github.com/ipfs/go-datastore/keytransform"
	dsq "github.com/ipfs/go-datastore/query"
	dstest "github.com/ipfs/go-datastore/test"
	"github.com/stretchr/testify/require"
)

var pair = &kt.Pair{
	Convert: func(k ds.Key) ds.Key {
		return ds.NewKey("/abc").Child(k)
	},
	Invert: func(k ds.Key) ds.Key {
		// remove abc prefix
		l := k.List()
		if l[0] != "abc" {
			panic("key does not have prefix. convert failed?")
		}
		return ds.KeyWithNamespaces(l[1:])
	},
}

func TestBasic(t *testing.T) {
	ctx := context.Background()

	mpds := dstest.NewTestDatastore(true)
	ktds := kt.Wrap(mpds, pair)

	keys := strsToKeys([]string{
		"foo",
		"foo/bar",
		"foo/bar/baz",
		"foo/barb",
		"foo/bar/bazb",
		"foo/bar/baz/barb",
	})

	for _, k := range keys {
		err := ktds.Put(ctx, k, []byte(k.String()))
		require.NoError(t, err)
	}

	for _, k := range keys {
		v1, err := ktds.Get(ctx, k)
		require.NoError(t, err)
		require.Equal(t, []byte(k.String()), v1)

		v2, err := mpds.Get(ctx, ds.NewKey("abc").Child(k))
		require.NoError(t, err)
		require.Equal(t, []byte(k.String()), v2)
	}

	run := func(d ds.Datastore, q dsq.Query) []ds.Key {
		r, err := d.Query(ctx, q)
		require.NoError(t, err)

		e, err := r.Rest()
		require.NoError(t, err)

		return ds.EntryKeys(e)
	}

	listA := run(mpds, dsq.Query{})
	listB := run(ktds, dsq.Query{})
	require.Equal(t, len(listA), len(listB))

	// sort them cause yeah.
	slices.SortFunc(listA, func(a, b ds.Key) int {
		return a.Compare(b)
	})
	slices.SortFunc(listB, func(a, b ds.Key) int {
		return a.Compare(b)
	})

	for i, kA := range listA {
		kB := listB[i]
		require.Equal(t, kB, pair.Invert(kA))
		require.Equal(t, pair.Convert(kB), kA)
	}

	t.Log("listA: ", listA)
	t.Log("listB: ", listB)

	require.ErrorIs(t, ktds.Check(ctx), dstest.ErrTest)
	require.ErrorIs(t, ktds.CollectGarbage(ctx), dstest.ErrTest)
	require.ErrorIs(t, ktds.Scrub(ctx), dstest.ErrTest)
}

func strsToKeys(strs []string) []ds.Key {
	keys := make([]ds.Key, len(strs))
	for i, s := range strs {
		keys[i] = ds.NewKey(s)
	}
	return keys
}

// reversePair reverses the namespaces of a key, so it preserves neither key
// order nor key prefixes.
var reversePair = &kt.Pair{
	Convert: func(k ds.Key) ds.Key { return k.Reverse() },
	Invert:  func(k ds.Key) ds.Key { return k.Reverse() },
}

func TestQueryKeyFilters(t *testing.T) {
	ctx := context.Background()

	put := func(t *testing.T, d ds.Datastore, keys ...string) {
		t.Helper()
		for _, k := range keys {
			require.NoError(t, d.Put(ctx, ds.NewKey(k), []byte(k)))
		}
	}

	run := func(t *testing.T, d ds.Datastore, f dsq.Filter) []string {
		t.Helper()
		r, err := d.Query(ctx, dsq.Query{Filters: []dsq.Filter{f}})
		require.NoError(t, err)

		e, err := r.Rest()
		require.NoError(t, err)

		keys := make([]string, 0, len(e))
		for _, entry := range e {
			keys = append(keys, entry.Key)
		}
		slices.Sort(keys)
		return keys
	}

	t.Run("key prefix under a prefix transform", func(t *testing.T) {
		ktds := kt.Wrap(ds.NewMapDatastore(), kt.PrefixTransform{Prefix: ds.NewKey("/foo")})
		put(t, ktds, "/a/1", "/abc")

		// "/a/" selects the children of /a, so /abc must not come back.
		keys := run(t, ktds, dsq.FilterKeyPrefix{Prefix: "/a/"})
		require.Equal(t, []string{"/a/1"}, keys)
	})

	t.Run("key compare under a prefix transform", func(t *testing.T) {
		ktds := kt.Wrap(ds.NewMapDatastore(), kt.PrefixTransform{Prefix: ds.NewKey("/foo")})
		put(t, ktds, "/a.", "/b")

		keys := run(t, ktds, dsq.FilterKeyCompare{Op: dsq.LessThan, Key: "/a/"})
		require.Equal(t, []string{"/a."}, keys)
	})

	t.Run("key prefix under a transform that is not a prefix", func(t *testing.T) {
		ktds := kt.Wrap(ds.NewMapDatastore(), reversePair)
		put(t, ktds, "/a/1", "/b/1")

		keys := run(t, ktds, dsq.FilterKeyPrefix{Prefix: "/a/"})
		require.Equal(t, []string{"/a/1"}, keys)
	})
}

func TestSuiteDefaultPair(t *testing.T) {
	mpds := dstest.NewTestDatastore(true)
	ktds := kt.Wrap(mpds, pair)
	dstest.SubtestAll(t, ktds)
}

func TestSuitePrefixTransform(t *testing.T) {
	mpds := dstest.NewTestDatastore(true)
	ktds := kt.Wrap(mpds, kt.PrefixTransform{Prefix: ds.NewKey("/foo")})
	dstest.SubtestAll(t, ktds)
}
