package sr

import (
	"context"
	"net/http"
	"net/url"
	"reflect"
	"testing"
)

func TestMergeParamsRawParams(t *testing.T) {
	first := url.Values{"a": {"1"}, "b": {"2"}}
	merged := mergeParams(
		RawParams(first),
		RawParams(url.Values{"b": {"3"}, "c": {"4"}}),
	)
	first.Set("a", "mutated")

	want := url.Values{"a": {"1"}, "b": {"3"}, "c": {"4"}}
	if got := merged.rawParams; !reflect.DeepEqual(got, want) {
		t.Fatalf("merged rawParams = %v, want %v", got, want)
	}
}

func TestWithParamsRawParamsStack(t *testing.T) {
	ctx := WithParams(context.Background(), RawParams(url.Values{"tenant": {"a"}}))
	ctx = WithParams(ctx, RawParams(url.Values{"findTags": {"PII"}}))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.com/subjects", nil)
	if err != nil {
		t.Fatal(err)
	}
	var cl Client
	cl.applyParams(ctx, req)

	q := req.URL.Query()
	if q.Get("tenant") != "a" || q.Get("findTags") != "PII" {
		t.Fatalf("query = %v, want tenant=a and findTags=PII", q)
	}
}
