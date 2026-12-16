package kgo

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kmsg"
)

// Regression tests for client.go internals.

// A recreated topic comes back under a new topic ID; storing the new entry
// must drop the old ID's byID mapping, else the cache accumulates stale IDs
// forever and keeps resolving IDs that no longer exist.
func TestStoreCachedMetaTopicIDChange(t *testing.T) {
	t.Parallel()
	cl := &Client{cfg: defaultCfg()}
	mkmeta := func(id byte) *kmsg.MetadataResponse {
		resp := kmsg.NewPtrMetadataResponse()
		rt := kmsg.NewMetadataResponseTopic()
		rt.Topic = kmsg.StringPtr("foo")
		rt.TopicID = [16]byte{id}
		resp.Topics = append(resp.Topics, rt)
		return resp
	}
	cl.storeCachedMeta(mkreq("foo"), mkmeta(1), true, nil)
	cl.storeCachedMeta(mkreq("foo"), mkmeta(2), true, nil)

	cl.metaCache.mu.Lock()
	defer cl.metaCache.mu.Unlock()
	if name, ok := cl.metaCache.byID[[16]byte{1}]; ok {
		t.Errorf("stale byID mapping for the old topic ID survived the ID change (resolves to %q)", name)
	}
	if name := cl.metaCache.byID[[16]byte{2}]; name != "foo" {
		t.Errorf("byID mapping for the new topic ID = %q, want %q", name, "foo")
	}
	if ct := cl.metaCache.topics["foo"]; ct.id != ([16]byte{2}) {
		t.Errorf("cached topic id = %v, want the new ID", ct.id)
	}
}

// OptValue(TransactionalID) must return the string input (like ClientID and
// InstanceID, and as documented), not the internal *string; the Share group
// options must be present in the switch at all; ConsumeTopics, WithHooks, and
// WithPools must come back as plain slices, not internal types.
func TestOptValuesTxnIDAndShare(t *testing.T) {
	t.Parallel()

	cl, err := NewClient(
		SeedBrokers("127.0.0.1:1"), // never successfully dialed
		TransactionalID("txid"),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if v := cl.OptValue(TransactionalID); v != "txid" {
		t.Errorf("OptValue(TransactionalID) = %v (%T), want the string %q", v, v, "txid")
	}
	if vs := cl.OptValues(TransactionalID); len(vs) != 2 || vs[0] != "txid" || vs[1] != any(true) {
		t.Errorf("OptValues(TransactionalID) = %v, want [txid true]", vs)
	}

	shcl, err := NewClient(
		SeedBrokers("127.0.0.1:1"),
		ShareGroup("sg"),
		ConsumeTopics("t", "a"),
		ShareMaxRecords(10),
		ShareMaxRecordsStrict(),
		WithHooks(&someHook{}),
		WithPools(&decompressPool{}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer shcl.Close()
	if v := shcl.OptValue(ShareGroup); v != "sg" {
		t.Errorf("OptValue(ShareGroup) = %v, want %q", v, "sg")
	}
	if v := shcl.OptValue(ShareMaxRecords); v != int32(10) {
		t.Errorf("OptValue(ShareMaxRecords) = %v (%T), want int32(10)", v, v)
	}
	if v := shcl.OptValue(ShareMaxRecordsStrict); v != any(true) {
		t.Errorf("OptValue(ShareMaxRecordsStrict) = %v, want true", v)
	}
	if vs := shcl.OptValues(ShareAckCallback); vs == nil {
		t.Errorf("OptValues(ShareAckCallback) = nil; the option exists and must be returned")
	}
	if v, ok := shcl.OptValue(ConsumeTopics).([]string); !ok || !slices.Equal(v, []string{"a", "t"}) {
		t.Errorf("OptValue(ConsumeTopics) = %v (%T), want the sorted []string{a t}", v, shcl.OptValue(ConsumeTopics))
	}
	if v, ok := shcl.OptValue(WithHooks).([]Hook); !ok || len(v) != 1 {
		t.Errorf("OptValue(WithHooks) = %v (%T), want a one-element []Hook", v, shcl.OptValue(WithHooks))
	}
	if v, ok := shcl.OptValue(WithPools).([]Pool); !ok || len(v) != 1 {
		t.Errorf("OptValue(WithPools) = %v (%T), want a one-element []Pool", v, shcl.OptValue(WithPools))
	}
}

// Every exported option constructor in config.go must have a case in
// OptValues; a new option is easy to add without touching the switch.
func TestOptValuesCoversEveryOption(t *testing.T) {
	t.Parallel()

	f, err := parser.ParseFile(token.NewFileSet(), "config.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := NewClient(SeedBrokers("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()

	var n int
	for _, decl := range f.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Recv != nil || !fn.Name.IsExported() || fn.Type.Results == nil || len(fn.Type.Results.List) != 1 {
			continue
		}
		ret, ok := fn.Type.Results.List[0].Type.(*ast.Ident)
		if !ok {
			continue
		}
		switch ret.Name {
		case "Opt", "ProducerOpt", "ConsumerOpt", "GroupOpt":
		default:
			continue
		}
		n++
		if cl.OptValues(fn.Name.Name) == nil {
			t.Errorf("OptValues(%q) = nil; the option exists and must be returned", fn.Name.Name)
		}
	}
	if n == 0 {
		t.Fatal("found no option constructors in config.go")
	}
}

// mkreq returns a metadata request for the given topics.
func mkreq(topics ...string) *kmsg.MetadataRequest {
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{}
	for _, topic := range topics {
		rt := kmsg.NewMetadataRequestTopic()
		rt.Topic = kmsg.StringPtr(topic)
		req.Topics = append(req.Topics, rt)
	}
	return req
}

// We evict cached topics only from a request that says something about what
// we want cached. A broker only request asks for no topics, and internal
// targeted fetches (topic IDs, unknown produce topics, the group's topics)
// ask only about their own, so neither can drop what else we have.
func TestStoreCachedMetaEviction(t *testing.T) {
	t.Parallel()

	foo := func() *kmsg.MetadataResponse {
		resp := kmsg.NewPtrMetadataResponse()
		rt := kmsg.NewMetadataResponseTopic()
		rt.Topic = kmsg.StringPtr("foo")
		resp.Topics = append(resp.Topics, rt)
		return resp
	}

	for _, test := range []struct {
		name  string
		req   *kmsg.MetadataRequest
		prune bool
		exp   bool // whether foo survives
	}{
		{"broker only request", mkreq(), true, true},
		{"targeted fetch of another topic", mkreq("bar"), false, true},
		{"interested request for another topic", mkreq("bar"), true, false},
		{"all topics", new(kmsg.MetadataRequest), true, false},
	} {
		cl := &Client{cfg: defaultCfg()}
		cl.storeCachedMeta(new(kmsg.MetadataRequest), foo(), true, nil)

		// Age the entry past metadataMinAge; a fresh entry is never
		// pruned.
		cl.metaCache.mu.Lock()
		ct := cl.metaCache.topics["foo"]
		ct.when = time.Now().Add(-time.Hour)
		cl.metaCache.topics["foo"] = ct
		cl.metaCache.mu.Unlock()

		bar := kmsg.NewPtrMetadataResponse()
		if len(test.req.Topics) > 0 {
			rt := kmsg.NewMetadataResponseTopic()
			rt.Topic = kmsg.StringPtr("bar")
			bar.Topics = append(bar.Topics, rt)
		}
		cl.storeCachedMeta(test.req, bar, test.prune, nil)

		cl.metaCache.mu.Lock()
		_, got := cl.metaCache.topics["foo"]
		hasAll := !cl.metaCache.allAt.IsZero()
		cl.metaCache.mu.Unlock()
		if got != test.exp {
			t.Errorf("%s: foo cached = %v, expected %v", test.name, got, test.exp)
		}
		// If we evict a topic, we no longer have all topics, unless we
		// evict because a response for all topics did not have the topic.
		if exp := test.exp || test.req.Topics == nil; hasAll != exp {
			t.Errorf("%s: all topics cached = %v, expected %v", test.name, hasAll, exp)
		}
	}

	cl := &Client{cfg: defaultCfg()}
	cl.storeCachedMeta(new(kmsg.MetadataRequest), foo(), true, nil)
	cl.maybeDeleteCachedMeta(false, "foo")
	if !cl.metaCache.allAt.IsZero() {
		t.Error("all topics are still cached after deleting foo")
	}
}
