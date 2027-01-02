package sr

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSchemaRegistryAPI(t *testing.T) {
	dummySchema := SubjectSchema{
		Subject: "foo",
		Version: 1,
		ID:      1,
		GUID:    "11111111-2222-4333-8444-555555555555",
		Schema:  Schema{Schema: `{"name":"foo", "type": "record", "fields":[{"name":"str", "type": "string"}]}`},
	}
	dummySchemaWithRef := SubjectSchema{
		Subject: "bar",
		Version: 1,
		ID:      2,
		GUID:    "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
		Schema: Schema{
			Schema:     `{"name":"bar",  "type": "record", "fields":[{"name":"data", "type": "foo"}]}}`,
			References: []SchemaReference{{Name: "foo", Subject: "foo", Version: 1}},
		},
	}
	dummyAuthToken := "foobar"
	versions := []SubjectSchema{{Version: 1}, {Version: 2}, {Version: 3}, {Version: 4}, {Version: 5}}
	ts := httptest.NewServer(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != dummyAuthToken {
				http.Error(w, "missing Authorization header", http.StatusBadRequest)
				return
			}

			path := r.URL.EscapedPath()
			var output any
			switch path {
			case "/compatibility/subjects/foo/versions/1":
				output = CheckCompatibilityResult{Is: true}
			case "/config/foo":
				switch r.Method {
				case http.MethodDelete:
					output = map[string]any{"compatibilityLevel": "FULL", "normalize": true}
				default:
					output = CompatibilityResult{Subject: dummySchema.Subject, Level: CompatFull}
				}
			case "/config/bar":
				output = json.RawMessage(`{"compatibility":"NONE","validateFields":true,"validateRules":true,"defaultMetadata":{"properties":{"k":"dm"}},"overrideMetadata":{"properties":{"k":"om"}},"defaultRuleSet":{"domainRules":[{"name":"dr"}],"encodingRules":[{"name":"er"}],"enableAt":"CLIENT"},"overrideRuleSet":{"domainRules":[{"name":"or"}]}}`)
			case "/config/echo":
				body, _ := io.ReadAll(r.Body)
				output = map[string]string{"compatibilityGroup": string(body)}
			case "/config":
				output = json.RawMessage(`{}`)
			case "/mode":
				output = map[string]string{"mode": "READWRITE"}
			case "/mode/foo":
				switch r.Method {
				case http.MethodPut:
					var body map[string]string
					json.NewDecoder(r.Body).Decode(&body)
					output = body
				case http.MethodDelete:
					output = map[string]string{"mode": "READWRITE"}
				default:
					http.Error(w, "unexpected method "+r.Method, http.StatusMethodNotAllowed)
					return
				}
			case "/subjects":
				output = []string{dummySchema.Subject, dummySchemaWithRef.Subject}
			case "/subjects/foo/versions", "/subjects/bar/versions":
				switch r.Method {
				case http.MethodGet:
					output = []int{1}
				case http.MethodPost:
					if path == "/subjects/foo/versions" {
						output = dummySchema
					} else {
						output = dummySchemaWithRef
					}
				default:
					http.Error(w, fmt.Sprintf("method not supported: %s", r.Method), http.StatusBadRequest)
					return
				}
			case "/subjects/foo":
				switch r.Method {
				case http.MethodDelete:
					output = []int{1}
				default:
					output = dummySchema
				}
			case "/subjects/foo/versions/1":
				output = dummySchema
			case "/subjects/foo/versions/1/schema":
				output = dummySchema.Schema.Schema
			case "/subjects/foo/versions/1/referencedby":
				output = []int{2}
			case "/subjects/tagged/versions/1":
				output = json.RawMessage(`{"schemaTags":[{"schemaEntity":{"entityPath":"foo.str","entityType":"sr_field"},"tags":["` + r.URL.Query().Get("findTags") + `"]}]}`)
			case "/subjects/bar/versions/1":
				output = dummySchemaWithRef
			case "/schemas":
				output = []SubjectSchema{dummySchema, dummySchemaWithRef}
			case "/contexts/.short/schemas": // a limit of 2
				offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
				output = versions[min(offset, 5):min(offset+2, 5)]
			case "/contexts/.changing/schemas": // ignores paging; version 1 is deleted and 5 is registered after the first request
				output = versions[:4]
				if r.URL.Query().Has("offset") {
					output = versions[1:]
				}
			case "/contexts/.empty/schemas":
				output = []SubjectSchema{}
			case "/schemas/ids/1":
				output = dummySchema
			case "/schemas/ids/1/schema":
				output = dummySchema.Schema.Schema
			case "/schemas/ids/2":
				output = dummySchemaWithRef
			case "/schemas/ids/1/subjects":
				output = []string{dummySchema.Subject}
			case "/schemas/ids/2/subjects":
				output = []string{dummySchemaWithRef.Subject}
			case "/schemas/ids/1/versions":
				output = []map[string]any{{"subject": dummySchema.Subject, "version": dummySchema.Version}}
			case "/schemas/ids/2/versions":
				output = []map[string]any{{"subject": dummySchemaWithRef.Subject, "version": dummySchemaWithRef.Version}}
			case "/schemas/guids/11111111-2222-4333-8444-555555555555":
				output = dummySchema
			case "/schemas/guids/11111111-2222-4333-8444-555555555555/ids":
				output = []map[string]any{{"context": ".", "id": dummySchema.ID}}
			case "/schemas/types":
				output = []string{"AVRO", "JSON"}
			case "/contexts":
				all := []string{".mycontext", ".other"}
				prefix := r.URL.Query().Get("contextPrefix")
				if prefix != "" {
					var filtered []string
					for _, c := range all {
						if len(c) >= len(prefix) && c[:len(prefix)] == prefix {
							filtered = append(filtered, c)
						}
					}
					all = filtered
				}
				output = all
			case "/contexts/.mycontext/subjects":
				output = []string{"foo"}
			case "/contexts/.mycontext/schemas/ids/1":
				output = dummySchema.Schema
			case "/contexts/.mycontext/schemas/ids/1/subjects":
				output = []string{"foo"}
			case "/contexts/.mycontext/schemas/ids/1/versions":
				output = []map[string]any{{"subject": "foo", "version": 1}}
			case "/contexts/.mycontext":
				if r.Method != http.MethodDelete {
					http.Error(w, fmt.Sprintf("method not supported: %s", r.Method), http.StatusBadRequest)
					return
				}
				w.WriteHeader(http.StatusNoContent)
				return
			default:
				http.Error(w, fmt.Sprintf("path not found: %s", path), http.StatusNotFound)
				return
			}

			b, err := json.Marshal(output)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			if len(b) == 0 {
				http.NotFound(w, r)
				return
			}
			_, err = w.Write(b)
			if err != nil {
				http.Error(w, fmt.Sprintf("unable to write response: %s", err), http.StatusInternalServerError)
				return
			}
		}),
	)
	t.Cleanup(ts.Close)

	c, err := NewClient(URLs(ts.URL), PreReq(func(req *http.Request) error {
		req.Header.Set("Authorization", dummyAuthToken)
		return nil
	}))
	if err != nil {
		t.Fatalf("unable to create client: %s", err)
	}

	// Most paths here ignore paging. If AllSchemas or SchemaReferences
	// requests pages forever, this timeout ends the test.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	allVersions := func(registry string) (versions string, err error) {
		ss, err := c.AllSchemas(InContext(ctx, registry))
		for _, s := range ss {
			versions += strconv.Itoa(s.Version)
		}
		return versions, err
	}

	// notSent reports whether err is an error from the client itself: the
	// test server answers a path it does not know with a ResponseError.
	notSent := func(err error) bool {
		_, isResp := errors.AsType[*ResponseError](err)
		return err != nil && !isResp
	}

	tests := []struct {
		name     string
		fn       func() (any, error)
		expected string
		err      bool
	}{
		{
			name:     "get supported types",
			fn:       func() (any, error) { return c.SupportedTypes(ctx) },
			expected: `["AVRO","JSON"]`,
		},
		{
			name:     "get schema by ID",
			fn:       func() (any, error) { return c.SchemaByID(ctx, dummySchema.ID) },
			expected: `{"schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name:     "get schema text by ID",
			fn:       func() (any, error) { return c.SchemaTextByID(ctx, dummySchema.ID) },
			expected: `"\"{\\\"name\\\":\\\"foo\\\", \\\"type\\\": \\\"record\\\", \\\"fields\\\":[{\\\"name\\\":\\\"str\\\", \\\"type\\\": \\\"string\\\"}]}\""`,
		},
		{
			name:     "get subjects by ID",
			fn:       func() (any, error) { return c.SubjectsByID(ctx, dummySchema.ID) },
			expected: `["foo"]`,
		},
		{
			name:     "get schema versions by ID",
			fn:       func() (any, error) { return c.SchemaVersionsByID(ctx, dummySchema.ID) },
			expected: `[{"subject":"foo","version":1}]`,
		},
		{
			name:     "get subject versions",
			fn:       func() (any, error) { return c.SubjectVersions(ctx, dummySchema.Subject) },
			expected: `[1]`,
		},
		{
			name:     "get schema by version",
			fn:       func() (any, error) { return c.SchemaByVersion(ctx, dummySchema.Subject, dummySchema.Version) },
			expected: `{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name:     "get schema text by version",
			fn:       func() (any, error) { return c.SchemaTextByVersion(ctx, dummySchema.Subject, dummySchema.Version) },
			expected: `"\"{\\\"name\\\":\\\"foo\\\", \\\"type\\\": \\\"record\\\", \\\"fields\\\":[{\\\"name\\\":\\\"str\\\", \\\"type\\\": \\\"string\\\"}]}\""`,
		},
		{
			name:     "get all schemas",
			fn:       func() (any, error) { return c.AllSchemas(ctx) },
			expected: `[{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"},{"subject":"bar","version":1,"id":2,"guid":"aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee","schema":"{\"name\":\"bar\",  \"type\": \"record\", \"fields\":[{\"name\":\"data\", \"type\": \"foo\"}]}}","references":[{"name":"foo","subject":"foo","version":1}]}]`,
		},
		{
			name:     "get all schemas from a registry with a limit of 2",
			fn:       func() (any, error) { return allVersions(".short") },
			expected: `"12345"`,
		},
		{
			name:     "get all schemas from a registry that does not page, while schemas change",
			fn:       func() (any, error) { return allVersions(".changing") },
			expected: `"12345"`,
		},
		{
			name:     "get all schemas from an empty registry",
			fn:       func() (any, error) { return c.AllSchemas(InContext(ctx, ".empty")) },
			expected: `[]`,
		},
		{
			name:     "get all schemas for subject",
			fn:       func() (any, error) { return c.Schemas(ctx, dummySchema.Subject) },
			expected: `[{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}]`,
		},
		{
			name:     "register schema",
			fn:       func() (any, error) { return c.RegisterSchema(ctx, dummySchema.Subject, dummySchema.Schema, -1, -1) },
			expected: `1`,
		},
		{
			name: "register schema with ID and version",
			fn: func() (any, error) {
				return c.RegisterSchema(ctx, dummySchema.Subject, dummySchema.Schema, dummySchema.ID, dummySchema.Version)
			},
			expected: `1`,
		},
		{
			name:     "create schema",
			fn:       func() (any, error) { return c.CreateSchema(ctx, dummySchema.Subject, dummySchema.Schema) },
			expected: `{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name: "create schema with ID and version",
			fn: func() (any, error) {
				return c.CreateSchemaWithIDAndVersion(ctx, dummySchema.Subject, dummySchema.Schema, dummySchema.ID, dummySchema.Version)
			},
			expected: `{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name:     "lookup schema",
			fn:       func() (any, error) { return c.LookupSchema(ctx, dummySchema.Subject, dummySchema.Schema) },
			expected: `{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name:     "delete subject",
			fn:       func() (any, error) { return c.DeleteSubject(ctx, dummySchema.Subject, SoftDelete) },
			expected: `[1]`,
		},
		{
			name: "delete schema",
			fn: func() (any, error) {
				return c.DeleteSchema(ctx, dummySchema.Subject, dummySchema.Version, SoftDelete), nil
			},
			expected: `null`,
		},
		{
			name: "get schema tags",
			fn: func() (any, error) {
				ss, err := c.SchemaByVersion(WithParams(ctx, RawParams(url.Values{"findTags": {"PII"}})), "tagged", 1)
				return ss.SchemaTags, err
			},
			expected: `[{"schemaEntity":{"entityPath":"foo.str","entityType":"sr_field"},"tags":["PII"]}]`,
		},
		{
			name:     "get schema references",
			fn:       func() (any, error) { return c.SchemaReferences(ctx, dummySchema.Subject, dummySchema.Version) },
			expected: `[{"subject":"bar","version":1,"id":2,"guid":"aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee","schema":"{\"name\":\"bar\",  \"type\": \"record\", \"fields\":[{\"name\":\"data\", \"type\": \"foo\"}]}}","references":[{"name":"foo","subject":"foo","version":1}]}]`,
		},
		{
			name:     "get schema usages by ID",
			fn:       func() (any, error) { return c.SchemaUsagesByID(ctx, dummySchema.ID) },
			expected: `[{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}]`,
		},
		{
			name:     "get schema by guid",
			fn:       func() (any, error) { return c.SchemaByGUID(ctx, "11111111-2222-4333-8444-555555555555") },
			expected: `{"subject":"foo","version":1,"id":1,"guid":"11111111-2222-4333-8444-555555555555","schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name:     "get schema ids by guid",
			fn:       func() (any, error) { return c.SchemaIDsByGUID(ctx, "11111111-2222-4333-8444-555555555555") },
			expected: `[{"context":".","id":1}]`,
		},
		{
			name:     "get subject compatibility",
			fn:       func() (any, error) { return c.Compatibility(ctx, dummySchema.Subject), nil },
			expected: `[{"compatibilityLevel":"FULL","alias":"","normalize":false,"compatibilityGroup":"","defaultMetadata":null,"overrideMetadata":null,"defaultRuleSet":null,"overrideRuleSet":null}]`,
		},
		{
			name: "set subject compatibility",
			fn: func() (any, error) {
				return c.SetCompatibility(ctx, SetCompatibility{Level: CompatForward}, dummySchema.Subject), nil
			},
			expected: `[{"compatibilityLevel":"FORWARD","alias":"","normalize":false,"compatibilityGroup":"","defaultMetadata":null,"overrideMetadata":null,"defaultRuleSet":null,"overrideRuleSet":null}]`,
		},
		{
			name: "set compatibility leaves the caller's config alone", // the global response omits every field
			fn: func() (any, error) {
				meta := func() *SchemaMetadata { return &SchemaMetadata{Properties: map[string]string{"k": "sent"}} }
				rules := func() *SchemaRuleSet { return &SchemaRuleSet{DomainRules: []SchemaRule{{Name: "sent"}}} }
				in := SetCompatibility{
					Level:            CompatFull,
					ValidateFields:   new(bool),
					ValidateRules:    new(bool),
					DefaultMetadata:  meta(),
					OverrideMetadata: meta(),
					DefaultRuleSet:   rules(),
					OverrideRuleSet:  rules(),
				}
				results := c.SetCompatibility(ctx, in, "bar", GlobalSubject)
				return []any{results[0], results[1], in}, errors.Join(results[0].Err, results[1].Err)
			},
			expected: `[{"compatibilityLevel":"NONE","alias":"","normalize":false,"validateFields":true,"validateRules":true,"compatibilityGroup":"","defaultMetadata":{"properties":{"k":"dm"}},"overrideMetadata":{"properties":{"k":"om"}},"defaultRuleSet":{"domainRules":[{"name":"dr","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}],"encodingRules":[{"name":"er","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}],"enableAt":"CLIENT"},"overrideRuleSet":{"domainRules":[{"name":"or","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}]}},{"compatibilityLevel":"FULL","alias":"","normalize":false,"validateFields":false,"validateRules":false,"compatibilityGroup":"","defaultMetadata":{"properties":{"k":"sent"}},"overrideMetadata":{"properties":{"k":"sent"}},"defaultRuleSet":{"domainRules":[{"name":"sent","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}]},"overrideRuleSet":{"domainRules":[{"name":"sent","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}]}},{"compatibility":"FULL","validateFields":false,"validateRules":false,"defaultMetadata":{"properties":{"k":"sent"}},"overrideMetadata":{"properties":{"k":"sent"}},"defaultRuleSet":{"domainRules":[{"name":"sent","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}]},"overrideRuleSet":{"domainRules":[{"name":"sent","kind":"TRANSFORM","mode":"UPGRADE","type":"","tags":null,"expr":""}]}}]`,
		},
		{
			name: "set compatibility sends only what is set", // the group in each response is the request body
			fn: func() (any, error) {
				var sent []string
				for _, in := range []SetCompatibility{
					{Level: CompatFull, Group: "g"},
					{Level: CompatFull, Normalize: true},
					{Level: CompatFull, Group: "g", SendEmpty: ConfigGroup | ConfigNormalize},
					{Level: CompatFull, SendEmpty: ConfigAlias},
					{Level: CompatFull, SendEmpty: ConfigDefaultMetadata},
					{Level: CompatFull, SendEmpty: ConfigOverrideMetadata},
					{Level: CompatFull, SendEmpty: ConfigDefaultRuleSet},
					{Level: CompatFull, SendEmpty: ConfigOverrideRuleSet},
				} {
					r := c.SetCompatibility(ctx, in, "echo")[0]
					if r.Err != nil {
						return nil, r.Err
					}
					sent = append(sent, r.Group)
				}
				return sent, nil
			},
			expected: `["{\"compatibility\":\"FULL\",\"compatibilityGroup\":\"g\"}","{\"compatibility\":\"FULL\",\"normalize\":true}","{\"compatibility\":\"FULL\",\"compatibilityGroup\":\"g\",\"normalize\":false}","{\"alias\":null,\"compatibility\":\"FULL\"}","{\"compatibility\":\"FULL\",\"defaultMetadata\":null}","{\"compatibility\":\"FULL\",\"overrideMetadata\":null}","{\"compatibility\":\"FULL\",\"defaultRuleSet\":null}","{\"compatibility\":\"FULL\",\"overrideRuleSet\":null}"]`,
		},
		{
			name: "every field that can be sent empty has a ConfigField", // the fields in expected have no ConfigField on purpose
			fn: func() (any, error) {
				b, err := json.Marshal(setCompatibilityBody{Level: CompatFull, SendEmpty: ConfigOverrideRuleSet<<1 - 1})
				var body map[string]any
				if err := errors.Join(err, json.Unmarshal(b, &body)); err != nil {
					return nil, err
				}
				var missing []string
				for _, f := range reflect.VisibleFields(reflect.TypeFor[SetCompatibility]()) {
					name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
					if _, ok := body[name]; !ok && name != "-" {
						missing = append(missing, name)
					}
				}
				return missing, nil
			},
			expected: `["validateFields","validateRules"]`,
		},
		{
			name: "reject an unset compatibility level",
			fn: func() (any, error) {
				return nil, c.SetCompatibility(ctx, SetCompatibility{Normalize: true}, "echo")[0].Err
			},
			err: true,
		},
		{
			name: "reject an unknown ConfigField",
			fn: func() (any, error) {
				return nil, c.SetCompatibility(ctx, SetCompatibility{Level: CompatFull, SendEmpty: ConfigOverrideRuleSet << 1}, "echo")[0].Err
			},
			err: true,
		},
		{
			name:     "reset subject compatibility",
			fn:       func() (any, error) { return c.ResetCompatibility(ctx, dummySchema.Subject), nil },
			expected: `[{"compatibilityLevel":"FULL","alias":"","normalize":true,"compatibilityGroup":"","defaultMetadata":null,"overrideMetadata":null,"defaultRuleSet":null,"overrideRuleSet":null}]`,
		},
		{
			name: "check schema compatibility",
			fn: func() (any, error) {
				return c.CheckCompatibility(ctx, dummySchema.Subject, dummySchema.Version, dummySchema.Schema)
			},
			expected: `{"is_compatible":true,"messages":null}`,
		},
		{
			name:     "get mode",
			fn:       func() (any, error) { return c.Mode(ctx), nil },
			expected: `[{"Subject":"","Mode":"READWRITE","Err":null}]`,
		},
		{
			name:     "set subject mode",
			fn:       func() (any, error) { return c.SetMode(ctx, ModeReadOnly, dummySchema.Subject), nil },
			expected: `[{"Subject":"foo","Mode":"READONLY","Err":null}]`,
		},
		{
			name:     "reset subject mode",
			fn:       func() (any, error) { return c.ResetMode(ctx, dummySchema.Subject), nil },
			expected: `[{"Subject":"foo","Mode":"READWRITE","Err":null}]`,
		},
		{
			name:     "get contexts",
			fn:       func() (any, error) { return c.Contexts(ctx) },
			expected: `[".mycontext",".other"]`,
		},
		{
			name: "get contexts with prefix",
			fn: func() (any, error) {
				return c.Contexts(WithParams(ctx, ContextPrefix(".my")))
			},
			expected: `[".mycontext"]`,
		},
		{
			name: "a second WithParams keeps the first call's params",
			fn: func() (any, error) {
				return c.Contexts(WithParams(WithParams(ctx, ContextPrefix(".my")), Verbose))
			},
			expected: `[".mycontext"]`,
		},
		{
			name: "a second RawParams keeps the first one's keys",
			fn: func() (any, error) {
				return c.Contexts(WithParams(WithParams(ctx, RawParams(url.Values{"contextPrefix": {".my"}})), RawParams(url.Values{"x": {"1"}})))
			},
			expected: `[".mycontext"]`,
		},
		{
			name:     "get contexts in schema context",
			fn:       func() (any, error) { return c.Contexts(InContext(ctx, ".mycontext")) },
			expected: `[".mycontext",".other"]`,
		},
		{
			name: "delete context",
			fn: func() (any, error) {
				return nil, c.DeleteContext(ctx, ".mycontext")
			},
			expected: `null`,
		},
		{
			name:     "get context subjects",
			fn:       func() (any, error) { return c.Subjects(InContext(ctx, ".mycontext")) },
			expected: `["foo"]`,
		},
		{
			name:     "get context schema by ID",
			fn:       func() (any, error) { return c.SchemaByID(InContext(ctx, ".mycontext"), 1) },
			expected: `{"schema":"{\"name\":\"foo\", \"type\": \"record\", \"fields\":[{\"name\":\"str\", \"type\": \"string\"}]}"}`,
		},
		{
			name:     "get context subjects by ID",
			fn:       func() (any, error) { return c.SubjectsByID(InContext(ctx, ".mycontext"), 1) },
			expected: `["foo"]`,
		},
		{
			name:     "get context schema versions by ID",
			fn:       func() (any, error) { return c.SchemaVersionsByID(InContext(ctx, ".mycontext"), 1) },
			expected: `[{"subject":"foo","version":1}]`,
		},
		{
			name: "reject subject named dot", // would be PUT /mode, the global mode
			fn:   func() (any, error) { return nil, c.SetMode(ctx, ModeReadOnly, ".")[0].Err },
			err:  true,
		},
		{
			name: "reject empty subject before sending", // would be GET /subjects/versions
			fn: func() (any, error) {
				_, err := c.SubjectVersions(ctx, "")
				return notSent(err), nil
			},
			expected: `true`,
		},
		{
			name: "a URL's password stays out of errors",
			fn: func() (any, error) {
				pc, err := NewClient(URLs("http://user:secret@127.0.0.1:1")) // nothing listens on port 1
				if err != nil {
					return nil, err
				}
				_, err = pc.Subjects(ctx)
				return err != nil && !strings.Contains(err.Error(), "secret"), nil
			},
			expected: `true`,
		},
		{
			name: "reject Do path with a bad escape before sending", // would be GET on the base URL
			fn: func() (any, error) {
				return notSent(c.Do(ctx, http.MethodGet, "/subjects/100%/versions", nil, nil)), nil
			},
			expected: `true`,
		},
		{
			name:     "context dot is the default context",
			fn:       func() (any, error) { return c.SubjectVersions(InContext(ctx, "."), dummySchema.Subject) },
			expected: `[1]`,
		},
		{
			name: "reject context named dot dot", // would be GET /subjects
			fn:   func() (any, error) { return c.Subjects(InContext(ctx, "..")) },
			err:  true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result, err := test.fn()
			if test.err {
				if err == nil {
					t.Errorf("expected an error, got %v", result)
				}
				return
			}
			if err != nil {
				t.Errorf("failed to call test function: %s", err)
				return
			}
			b, err := json.Marshal(result)
			if err != nil {
				t.Errorf("unable to marshal input: %s", err)
				return
			}
			got := string(b)
			if got != test.expected {
				t.Errorf("expected %q, got %q", test.expected, got)
			}
		})
	}
}

func TestOptValue(t *testing.T) {
	httpcl := &http.Client{}
	tlscfg := &tls.Config{}

	urls := []string{"localhost:8081", "localhost2:8082"}
	c, err := NewClient(
		HTTPClient(httpcl),
		URLs(urls...),
		UserAgent("some-ua"),
		DialTLSConfig(tlscfg),
		BasicAuth("some-user", "some-pass"),
		BearerToken("some-bearer"),
		PreReq(func(req *http.Request) error {
			req.Header.Set("Authorization", "foobar")
			return nil
		}),
		DefaultParams(Normalize, Verbose),
	)
	if err != nil {
		t.Fatalf("unable to create client: %s", err)
	}
	if urls[0] != "localhost:8081" {
		t.Errorf("URLs wrote %q into the slice passed to it", urls[0])
	}

	cd, err := NewClient()
	if err != nil {
		t.Fatalf("unable to create default client: %s", err)
	}

	tests := []struct {
		name        string
		opt         any
		assertFn    func(v any) bool
		assertDefFn func(v any) bool
	}{
		{
			name:        "HTTPClient",
			opt:         "HTTPClient",
			assertFn:    func(v any) bool { return v.(*http.Client) == httpcl },
			assertDefFn: func(v any) bool { return v.(*http.Client).Timeout == time.Second*5 },
		},
		{
			name: "URLs",
			opt:  "URLs",
			assertFn: func(v any) bool {
				vs := v.([]string)
				return vs[0] == "http://localhost:8081" && vs[1] == "http://localhost2:8082"
			},
			assertDefFn: func(v any) bool {
				vs := v.([]string)
				return vs[0] == "http://localhost:8081"
			},
		},
		{
			name:        "UserAgent",
			opt:         "UserAgent",
			assertFn:    func(v any) bool { return v.(string) == "some-ua" },
			assertDefFn: func(v any) bool { return v.(string) == "franz-go" },
		},
		{
			name:        "DialTLSConfig",
			opt:         "DialTLSConfig",
			assertFn:    func(v any) bool { return v.(*tls.Config) == tlscfg },
			assertDefFn: func(v any) bool { return v.(*tls.Config) == nil },
		},
		{
			name:        "BasicAuth",
			opt:         BasicAuth,
			assertFn:    func(v any) bool { return v.(string) == "some-user" },
			assertDefFn: func(v any) bool { return v == nil },
		},
		{
			name:        "BearerToken",
			opt:         BearerToken,
			assertFn:    func(v any) bool { return v.(string) == "some-bearer" },
			assertDefFn: func(v any) bool { return v.(string) == "" },
		},
		{
			name:        "PreReq",
			opt:         "PreReq",
			assertFn:    func(v any) bool { return v.(func(*http.Request) error) != nil },
			assertDefFn: func(v any) bool { return v.(func(*http.Request) error) == nil },
		},
		{
			name:     "DefaultParams",
			opt:      DefaultParams,
			assertFn: func(v any) bool { return v.(Param).normalize && v.(Param).verbose },
			assertDefFn: func(v any) bool {
				vp := v.(Param)
				return !vp.normalize &&
					!vp.verbose &&
					!vp.fetchMaxID &&
					!vp.defaultToGlobal &&
					!vp.force &&
					!vp.latestOnly &&
					!vp.showDeleted &&
					!vp.deletedOnly &&
					vp.format == "" &&
					vp.subjectPrefix == "" &&
					vp.subject == "" &&
					vp.page == nil &&
					vp.limit == 0 &&
					vp.offset == 0 &&
					vp.contextPrefix == "" &&
					!vp.hardDelete &&
					len(vp.rawParams) == 0
			},
		},
		{
			name:        "unknown option name",
			opt:         "Unknown",
			assertFn:    func(v any) bool { return v == nil },
			assertDefFn: func(v any) bool { return v == nil },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := c.OptValue(test.opt)
			if !test.assertFn(got) {
				t.Errorf("assertion failed: %q", got)
			}
			gotDef := cd.OptValue(test.opt)
			if !test.assertDefFn(gotDef) {
				t.Errorf("assertion for default failed: %q", gotDef)
			}
		})
	}
}

func TestOptValues(t *testing.T) {
	c, err := NewClient(
		BasicAuth("some-user", "some-pass"),
	)
	if err != nil {
		t.Fatalf("unable to create client: %s", err)
	}

	cd, err := NewClient()
	if err != nil {
		t.Fatalf("unable to create default client: %s", err)
	}

	t.Run("BasicAuth", func(t *testing.T) {
		got := c.OptValues(BasicAuth)
		if len(got) != 2 {
			t.Errorf("number of return values: expected 2, got %d", len(got))
		}
		expected := []string{"some-user", "some-pass"}
		if got[0] != expected[0] || got[1] != expected[1] {
			t.Errorf("values: expected %q, got %q", expected, got)
		}
		gotDef := cd.OptValues(BasicAuth)
		if len(gotDef) != 0 {
			t.Errorf("number of return values for default: expected 0, got %d", len(gotDef))
		}
	})
}

// TestCreateSchemaWithContext tests that CreateSchema correctly matches
// context-prefixed subjects returned by the registry.
func TestCreateSchemaWithContext(t *testing.T) {
	dummySchema := Schema{Schema: `{"type":"string"}`}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The real registry adds a leading dot to a context name that
		// has none.
		path := strings.Replace(r.URL.EscapedPath(), "/contexts/myctx/", "/contexts/.myctx/", 1)
		var output any
		switch {
		case path == "/contexts/.myctx/subjects/foo/versions" && r.Method == http.MethodPost:
			output = map[string]int{"id": 1}
		case path == "/contexts/.myctx/schemas/ids/1/versions" && r.Method == http.MethodGet:
			// The real registry returns subjects with context prefix.
			output = []map[string]any{{"subject": ":.myctx:foo", "version": 1}}
		case path == "/contexts/.myctx/subjects/:.myctx:foo/versions/1" && r.Method == http.MethodGet:
			output = SubjectSchema{
				Subject: ":.myctx:foo",
				Version: 1,
				ID:      1,
				Schema:  dummySchema,
			}
		default:
			http.Error(w, fmt.Sprintf("path not found: %s (method: %s)", path, r.Method), http.StatusNotFound)
			return
		}
		b, err := json.Marshal(output)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Write(b)
	}))
	t.Cleanup(ts.Close)

	ctx := context.Background()

	for _, tt := range []struct {
		name string
		opts []ClientOpt
		ctx  context.Context
	}{
		{name: "InContext", ctx: InContext(ctx, ".myctx")},
		{name: "InContextNoDot", ctx: InContext(ctx, "myctx")},
		{name: "DefaultSchemaContext", opts: []ClientOpt{DefaultSchemaContext(".myctx")}, ctx: ctx},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewClient(append([]ClientOpt{URLs(ts.URL)}, tt.opts...)...)
			if err != nil {
				t.Fatalf("unable to create client: %s", err)
			}
			ss, err := c.CreateSchema(tt.ctx, "foo", dummySchema)
			if err != nil {
				t.Fatalf("CreateSchema failed: %s", err)
			}
			if ss.Subject != ":.myctx:foo" {
				t.Errorf("expected subject %q, got %q", ":.myctx:foo", ss.Subject)
			}
			if ss.ID != 1 {
				t.Errorf("expected ID 1, got %d", ss.ID)
			}
		})
	}
}

func TestCommSubjectSchemasDuplicates(t *testing.T) {
	a := SubjectSchema{Subject: "a", Version: 1, ID: 1}
	b := SubjectSchema{Subject: "b", Version: 1, ID: 2}
	c := SubjectSchema{Subject: "c", Version: 1, ID: 3}
	c2 := SubjectSchema{Subject: "c", Version: 1, ID: 4}

	// a is only in l, b is in both, c and c2 are only in r; every schema is
	// repeated on the side it is in. c2 has the same subject and version as
	// c and comes first in r, so the sort must compare IDs to put c first.
	luniq, runiq, common := CommSubjectSchemas(
		[]SubjectSchema{a, a, b, b},
		[]SubjectSchema{b, b, c2, c2, c, c},
	)
	for _, tt := range []struct {
		name string
		got  []SubjectSchema
		exp  []SubjectSchema
	}{
		{"luniq", luniq, []SubjectSchema{a}},
		{"runiq", runiq, []SubjectSchema{c, c2}},
		{"common", common, []SubjectSchema{b}},
	} {
		if !reflect.DeepEqual(tt.got, tt.exp) {
			t.Errorf("%s: got %v != exp %v", tt.name, tt.got, tt.exp)
		}
	}
}

// TestRequestsInFlight verifies that a client has at most
// maxConcurrentRequests requests in flight. Mode issues one request per
// subject. TestSchemaRegistryAPI runs one call per row, so it cannot observe
// requests in flight together.
func TestRequestsInFlight(t *testing.T) {
	t.Parallel()
	var (
		inFlight, peak atomic.Int32
		full           = make(chan struct{})
		closeFull      sync.Once
	)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for p := peak.Load(); n > p; p = peak.Load() {
			if peak.CompareAndSwap(p, n) {
				break
			}
		}
		// The first requests wait until maxConcurrentRequests are in
		// flight, so the peak does not depend on timing. If the client
		// allows fewer, the wait times out and the peak check fails.
		if n >= maxConcurrentRequests {
			closeFull.Do(func() { close(full) })
		}
		select {
		case <-full:
		case <-time.After(5 * time.Second):
		}
		// The sleep keeps requests in flight together, so that a
		// client with no limit shows a higher peak.
		time.Sleep(20 * time.Millisecond)
		w.Write([]byte(`{"mode":"READONLY"}`))
	}))
	defer ts.Close()
	cl, err := NewClient(URLs(ts.URL))
	if err != nil {
		t.Fatal(err)
	}
	subjects := make([]string, 4*maxConcurrentRequests)
	for i := range subjects {
		subjects[i] = "s" + strconv.Itoa(i)
	}
	for _, r := range cl.Mode(context.Background(), subjects...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	if p := peak.Load(); p != maxConcurrentRequests {
		t.Errorf("peak requests in flight: got %d, want %d", p, maxConcurrentRequests)
	}
}
