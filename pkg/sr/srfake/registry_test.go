// The _test package suffix indicates this is a black-box test. It can only
// access the exported APIs of the 'srfake' package, just like a real consumer.
package srfake_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/sr"
	"github.com/twmb/franz-go/pkg/sr/srfake"
)

var (
	userSchema = sr.Schema{
		Schema: `{"type":"record","name":"User","fields":[{"name":"id","type":"string"},{"name":"name","type":"string"}]}`,
		Type:   sr.TypeAvro,
	}
	userSchemaV2 = sr.Schema{
		Schema: `{"type":"record","name":"User","fields":[{"name":"id","type":"string"},{"name":"name","type":"string"},{"name":"email","type":"string","default":""}]}`,
		Type:   sr.TypeAvro,
	}
	productSchema = sr.Schema{
		Schema: `{"type":"record","name":"Product","fields":[{"name":"sku","type":"string"}]}`,
		Type:   sr.TypeAvro,
	}
)

func TestSubjectHandlers(t *testing.T) {
	del := func(r *srfake.Registry, path string) {
		req, _ := http.NewRequest(http.MethodDelete, r.URL()+path, http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("setup failed: DELETE %s: %v", path, err)
		}
		resp.Body.Close()
	}
	put := func(r *srfake.Registry, path, body string) {
		req, _ := http.NewRequest(http.MethodPut, r.URL()+path, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("setup failed: PUT %s: %v", path, err)
		}
		resp.Body.Close()
	}

	testCases := []struct {
		name       string
		method     string
		path       string
		body       string
		setup      func(*srfake.Registry)
		wantStatus int
		wantBody   string // Use jsonEqual for comparison
	}{
		// List Subjects
		{
			name:   "GET /subjects - no subjects",
			method: "GET",
			path:   "/subjects",
			setup: func(r *srfake.Registry) {
				// no setup needed
			},
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
		{
			name:   "GET /subjects - with subjects",
			method: "GET",
			path:   "/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("product-topic-value", 1, 2, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `["product-topic-value", "user-topic-value"]`,
		},
		{
			name:   "GET /subjects - with soft-deleted subject",
			method: "GET",
			path:   "/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("product-topic-value", 1, 2, productSchema)

				// Perform a soft-delete via the public HTTP API
				req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/user-topic-value", http.NoBody)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatalf("setup failed: could not delete subject: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusOK,
			wantBody:   `["product-topic-value"]`,
		},
		{
			name:   "GET /subjects - including soft-deleted",
			method: "GET",
			path:   "/subjects?deleted=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("product-topic-value", 1, 2, productSchema)
				// Perform a soft-delete via the public HTTP API
				req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/user-topic-value", http.NoBody)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatalf("setup failed: could not delete subject: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusOK,
			wantBody:   `["product-topic-value", "user-topic-value"]`,
		},

		// POST /subjects/{subject}/versions
		{
			name:       "POST /subjects/{s}/versions - register new schema",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "POST /subjects/{s}/versions - register existing schema same subject",
			method: "POST",
			path:   "/subjects/user-topic-value/versions",
			body:   `{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("user-topic-value", sr.Schema{Schema: `{"type":"record","name":"User","fields":[{"name":"id","type":"string"}]}`})
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "POST /subjects/{s}/versions - register existing schema new subject",
			method: "POST",
			path:   "/subjects/user-topic-key/versions",
			body:   `{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				// Schema exists under a different subject, should reuse the ID
				r.RegisterSchema("user-topic-value", sr.Schema{Schema: `{"type":"record","name":"User","fields":[{"name":"id","type":"string"}]}`})
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "POST /subjects/{s}/versions - reuses the ID last seeded for the schema",
			method: "POST",
			path:   "/subjects/d/versions",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("a", 1, 1, userSchema)
				r.SeedSchema("b", 1, 2, userSchema)
				r.SeedSchema("c", 1, 3, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 3}`,
		},
		{
			name:   "POST /subjects/{s}/versions - reuses the ID last soft-deleted for the schema",
			method: "POST",
			path:   "/subjects/c/versions",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("a", 1, 1, userSchema)
				r.SeedSchema("b", 1, 2, userSchema)
				req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/a/versions/1", http.NoBody)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatalf("setup failed: could not delete version: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:       "POST /subjects/{s}/versions - schema that does not parse",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema": "not json"}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42201, "message": "Invalid schema of type AVRO, details: invalid character 'o' in literal null (expecting 'u')"}`,
		},
		{
			name:       "POST /subjects/{s}/versions - missing reference",
			method:     "POST",
			path:       "/subjects/:.myctx:order/versions",
			body:       `{"schema":"\"string\"","references":[{"name":"Product","subject":"product","version":1}]}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42201, "message": "Invalid schema of type AVRO, details: No schema reference found for subject \":.myctx:product\" and version 1"}`,
		},
		{
			name:   "POST /subjects/{s}/versions - soft-deleted subject gets the next version",
			method: "POST",
			path:   "/subjects/user-topic-value/versions",
			body:   `{"schema": "{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				// First register a schema, then soft-delete the subject
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value")
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 2}`,
		},

		// GET /subjects/{subject}/versions
		{
			name:       "GET /subjects/{s}/versions - subject not found",
			method:     "GET",
			path:       "/subjects/no-such-subject/versions",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'no-such-subject' not found."}`,
		},
		{
			name:   "GET /subjects/{s}/versions - list versions",
			method: "GET",
			path:   "/subjects/user-topic-value/versions",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1, 2]`,
		},

		// GET /subjects/{subject}/versions/{version}
		{
			name:   "GET /subjects/{s}/versions/{v} - by number",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/2",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"user-topic-value","version":2,"id":2,"guid":"2d51477a-8eaa-8a8d-b0a6-a102a0e75476","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\",\"default\":\"\"}]}"}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - by 'latest'",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/latest",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"user-topic-value","version":2,"id":2,"guid":"2d51477a-8eaa-8a8d-b0a6-a102a0e75476","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\",\"default\":\"\"}]}"}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - latest with no active versions",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/latest",
			setup: func(r *srfake.Registry) {
				// Create a subject with a schema, then soft delete the
				// version so the subject has no active versions
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value/versions/1")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'user-topic-value' not found."}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - latest on soft-deleted subject",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/latest",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'user-topic-value' not found."}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - version of soft-deleted subject",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'user-topic-value' not found."}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - latest with deleted is the highest version",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/latest?deleted=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
				del(r, "/subjects/user-topic-value/versions/2")
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"user-topic-value","version":2,"id":2,"guid":"2d51477a-8eaa-8a8d-b0a6-a102a0e75476","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\",\"default\":\"\"}]}"}`,
		},
		{
			name:   "GET /subjects/{s}/versions - deletedOnly lists the versions of a soft-deleted subject",
			method: "GET",
			path:   "/subjects/user-topic-value/versions?deletedOnly=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
				del(r, "/subjects/user-topic-value")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1, 2]`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - latest on non-existent subject",
			method: "GET",
			path:   "/subjects/non-existent-subject/versions/latest",
			setup: func(r *srfake.Registry) {
				// No setup needed - subject doesn't exist
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'non-existent-subject' not found."}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - version not found",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/99",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40402, "message": "Version 99 not found."}`,
		},

		// DELETE /subjects/{subject}
		{
			name:   "DELETE /subjects/{s} - soft delete",
			method: "DELETE",
			path:   "/subjects/user-topic-value",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1, 2]`,
		},
		{
			name:   "DELETE /subjects/{s} - permanent delete requires a soft delete",
			method: "DELETE",
			path:   "/subjects/user-topic-value?permanent=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40405, "message": "Subject 'user-topic-value' was not deleted first before being permanently deleted"}`,
		},
		{
			name:   "DELETE /subjects/{s} - permanent delete after a soft delete",
			method: "DELETE",
			path:   "/subjects/user-topic-value?permanent=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1]`,
		},
		{
			name:   "DELETE /subjects/{s} - soft delete twice",
			method: "DELETE",
			path:   "/subjects/user-topic-value",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40404, "message": "Subject 'user-topic-value' was soft deleted.Set permanent=true to delete permanently"}`,
		},

		// DELETE /subjects/{subject}/versions/{version}
		{
			name:   "DELETE /subjects/{s}/versions/{v} - permanent delete requires a soft delete",
			method: "DELETE",
			path:   "/subjects/user-topic-value/versions/1?permanent=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40407, "message": "Subject 'user-topic-value' Version 1 was not deleted first before being permanently deleted"}`,
		},
		{
			name:   "DELETE /subjects/{s}/versions/{v} - soft delete twice",
			method: "DELETE",
			path:   "/subjects/user-topic-value/versions/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value/versions/1")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40406, "message": "Subject 'user-topic-value' Version 1 was soft deleted.Set permanent=true to delete permanently"}`,
		},
		{
			name:   "DELETE /subjects/{s}/versions/{v} - referenced schema",
			method: "DELETE",
			path:   "/subjects/product-value/versions/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				r.SeedSchema("order-value", 1, 2, sr.Schema{
					Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
					References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: 1}},
				})
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42206, "message": "One or more references exist to the schema {magic=1,keytype=SCHEMA,subject=product-value,version=1}."}`,
		},
		{
			name:   "DELETE /subjects/{s}/versions/{v} - permanent delete counts a soft-deleted referrer",
			method: "DELETE",
			path:   "/subjects/product-value/versions/1?permanent=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				r.SeedSchema("order-value", 1, 2, sr.Schema{
					Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
					References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: 1}},
				})
				del(r, "/subjects/order-value/versions/1")
				del(r, "/subjects/product-value/versions/1")
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42206, "message": "One or more references exist to the schema {magic=1,keytype=SCHEMA,subject=product-value,version=1}."}`,
		},
		{
			name:   "DELETE /subjects/{s} - references from the subject itself do not block",
			method: "DELETE",
			path:   "/subjects/product-value",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				r.SeedSchema("product-value", 2, 2, sr.Schema{
					Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
					References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: 1}},
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1, 2]`,
		},

		// POST /subjects/{subject} (check if schema registered)
		{
			name:   "POST /subjects/{s} - schema found",
			method: "POST",
			path:   "/subjects/user-topic-value",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"user-topic-value","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "POST /subjects/{s} - schema not found",
			method: "POST",
			path:   "/subjects/user-topic-value",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"DoesNotExist\"}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40403, "message": "Schema not found"}`,
		},
		{
			name:   "POST /subjects/{s} - answer has the metadata and rule set",
			method: "POST",
			path:   "/subjects/user-topic-value",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("user-topic-value", sr.Schema{
					Schema:         userSchema.Schema,
					SchemaMetadata: &sr.SchemaMetadata{Properties: map[string]string{"owner": "team"}},
					SchemaRuleSet:  &sr.SchemaRuleSet{DomainRules: []sr.SchemaRule{{Name: "r", Type: "CEL"}}},
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"user-topic-value","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}","metadata":{"properties":{"owner":"team"}},"ruleSet":{"domainRules":[{"name":"r","kind":"TRANSFORM","mode":"UPGRADE","type":"CEL","tags":null,"expr":""}]}}`,
		},
		{
			name:   "POST /subjects/{s} - soft-deleted subject",
			method: "POST",
			path:   "/subjects/user-topic-value",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				// First register a schema, then soft-delete the subject
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				// Perform a soft-delete via the public HTTP API
				req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/user-topic-value", http.NoBody)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					panic("setup failed: could not delete subject")
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'user-topic-value' not found."}`,
		},

		// Subjects in paths are normalized
		{
			name:       "GET /subjects/:.:{s}/versions - subject that names the default context",
			method:     "GET",
			path:       "/subjects/:.:user-topic-value/versions",
			setup:      func(r *srfake.Registry) { r.SeedSchema("user-topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `[1]`,
		},
		{
			name:       "GET /subjects/:.:/versions - the empty subject exists when the default context has a subject",
			method:     "GET",
			path:       "/subjects/:.:/versions",
			setup:      func(r *srfake.Registry) { r.SeedSchema("user-topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
		{
			name:   "GET /subjects - POST /subjects/:.:/versions registers the empty subject",
			method: "GET",
			path:   "/subjects",
			setup: func(r *srfake.Registry) {
				resp, err := http.Post(r.URL()+"/subjects/:.:/versions", "application/json", strings.NewReader(`{"schema":"\"string\""}`))
				if err != nil {
					t.Fatalf("setup failed: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusOK,
			wantBody:   `[""]`,
		},
		{
			name:       "GET /config - PUT /config/:.: sets the global level",
			method:     "GET",
			path:       "/config",
			setup:      func(r *srfake.Registry) { put(r, "/config/:.:", `{"compatibility": "FULL"}`) },
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "FULL"}`,
		},
		{
			name:       "GET /mode/:.{ctx} - context without its closing colon",
			method:     "GET",
			path:       "/mode/:.myctx",
			setup:      func(r *srfake.Registry) { r.SetMode(":.myctx:", sr.ModeReadOnly) },
			wantStatus: http.StatusOK,
			wantBody:   `{"mode": "READONLY"}`,
		},

		// Invalid subjects
		{
			name:       "POST /subjects/{s}/versions - subject named __GLOBAL returns 42208",
			method:     "POST",
			path:       "/subjects/__GLOBAL/versions",
			body:       `{"schema":"\"string\""}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42208, "message": "The specified subject '__GLOBAL' is not a valid."}`,
		},
		{
			name:       "POST /subjects/{s}/versions - control character returns 42208",
			method:     "POST",
			path:       "/subjects/a%01b/versions",
			body:       `{"schema":"\"string\""}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42208, "message": "The specified subject 'a\u0001b' is not a valid."}`,
		},
		{
			name:       "POST /subjects/{s}/versions - subject in the .__GLOBAL context returns 42208",
			method:     "POST",
			path:       "/subjects/:.__GLOBAL:topic/versions",
			body:       `{"schema":"\"string\""}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42208, "message": "The specified subject ':.__GLOBAL:topic' is not a valid."}`,
		},
		{
			name:       "POST /subjects/{s}/versions - subject has no length limit",
			method:     "POST",
			path:       "/subjects/" + strings.Repeat("a", 256) + "/versions",
			body:       `{"schema":"\"string\""}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:       "POST /subjects/{s} - lookup does not check the subject",
			method:     "POST",
			path:       "/subjects/a%00b",
			body:       `{"schema":"\"string\""}`,
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'a\u0000b' not found."}`,
		},
		{
			name:       "PUT /config/{s} - subject named __GLOBAL returns 42208",
			method:     "PUT",
			path:       "/config/__GLOBAL",
			body:       `{"compatibility": "FULL"}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42208, "message": "The specified subject '__GLOBAL' is not a valid."}`,
		},
		{
			name:       "PUT /mode/{s} - subject named __EMPTY returns 42208",
			method:     "PUT",
			path:       "/mode/__EMPTY",
			body:       `{"mode": "READONLY"}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42208, "message": "The specified subject '__EMPTY' is not a valid."}`,
		},

		// ?deletedOnly where Confluent's registry has only ?deleted
		{
			name:   "GET /subjects/{s}/versions/{v}?deletedOnly=true - deletedOnly is not supported",
			method: "GET",
			path:   "/subjects/user-topic-value/versions/2?deletedOnly=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
				del(r, "/subjects/user-topic-value/versions/2")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40402, "message": "Version 2 not found."}`,
		},
		{
			name:   "POST /subjects/{s}?deletedOnly=true - deletedOnly is not supported",
			method: "POST",
			path:   "/subjects/user-topic-value?deletedOnly=true",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"email\",\"type\":\"string\",\"default\":\"\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
				del(r, "/subjects/user-topic-value/versions/2")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40403, "message": "Schema not found"}`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v}/referencedby?deletedOnly=true - deletedOnly is not supported",
			method: "GET",
			path:   "/subjects/product-value/versions/1/referencedby?deletedOnly=true",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				r.SeedSchema("order-value", 1, 2, sr.Schema{
					Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
					References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: 1}},
				})
				del(r, "/subjects/order-value/versions/1")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},

		// GUIDs
		{
			name:   "GET /schemas/guids/{guid}/ids - soft-deleted version keeps its ID",
			method: "GET",
			path:   "/schemas/guids/5e7f40ce-ba13-8394-ab4a-c4e82c0ededd/ids",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value/versions/1")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"context":".","id":1}]`,
		},
		{
			name:   "GET /schemas/guids/{guid}/ids - hard-deleted version keeps its ID",
			method: "GET",
			path:   "/schemas/guids/5e7f40ce-ba13-8394-ab4a-c4e82c0ededd/ids",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				del(r, "/subjects/user-topic-value/versions/1")
				del(r, "/subjects/user-topic-value/versions/1?permanent=true")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"context":".","id":1}]`,
		},

		// Config and mode
		{
			name:       "GET /config/{s} - subject without a level returns 40408",
			method:     "GET",
			path:       "/config/user-topic-value",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40408, "message": "Subject 'user-topic-value' does not have subject-level compatibility configured"}`,
		},
		{
			name:       "GET /mode/{s} - subject without a mode returns 40409",
			method:     "GET",
			path:       "/mode/user-topic-value",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40409, "message": "Subject 'user-topic-value' does not have subject-level mode configured"}`,
		},
		{
			name:       "DELETE /config/{s} - returns the removed level",
			method:     "DELETE",
			path:       "/config/user-topic-value",
			setup:      func(r *srfake.Registry) { r.SetCompat("user-topic-value", sr.CompatFull) },
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "FULL"}`,
		},
		{
			name:       "DELETE /config - returns the global level",
			method:     "DELETE",
			path:       "/config",
			setup:      func(r *srfake.Registry) { r.SetCompat("", sr.CompatFull) },
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "FULL"}`,
		},
		{
			name:       "PUT /config/{s} - body without a level keeps the level",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{}`,
			setup:      func(r *srfake.Registry) { r.SetCompat("user-topic-value", sr.CompatFull) },
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibility": "FULL"}`,
		},
		{
			name:   "GET /config/{s} - level set to null answers the default",
			method: "GET",
			path:   "/config/user-topic-value",
			setup: func(r *srfake.Registry) {
				r.SetCompat("user-topic-value", sr.CompatFull)
				put(r, "/config/user-topic-value", `{"compatibility": null}`)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "BACKWARD"}`,
		},
		{
			name:   "PUT /config/{s} - changes only the fields in the body",
			method: "PUT",
			path:   "/config/user-topic-value",
			body:   `{"normalize": false, "alias": null, "validateRules": true}`,
			setup: func(r *srfake.Registry) {
				put(r, "/config/user-topic-value", `{"compatibility": "FULL", "normalize": true, "alias": "a", "compatibilityGroup": "g"}`)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibility": "FULL", "normalize": false, "validateRules": true, "compatibilityGroup": "g"}`,
		},
		{
			name:       "PUT /config/{s} - field of the wrong type returns 400",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{"normalize": "yes"}`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "The config or one of its fields has the wrong type"}`,
		},
		{
			name:       "PUT /config/{s} - null body returns 422",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `null`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 422, "message": "The config must not be null"}`,
		},
		{
			name:       "PUT /config/{s} - array body returns 400",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `[]`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "The config or one of its fields has the wrong type"}`,
		},
		{
			name:       "PUT /config/{s} - object level returns 400",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{"compatibility": {}}`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "The config or one of its fields has the wrong type"}`,
		},
		{
			name:       "PUT /config/{s} - unknown field is not stored",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{"alias": "a", "-": 1}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"alias": "a"}`,
		},
		{
			name:       "PUT /config/{s} - body over 1KiB",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{"compatibilityGroup": "` + strings.Repeat("g", 2<<10) + `"}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityGroup": "` + strings.Repeat("g", 2<<10) + `"}`,
		},
		{
			name:   "GET /config/{s}?defaultToGlobal=true - each field but the alias is inherited",
			method: "GET",
			path:   "/config/user-topic-value?defaultToGlobal=true",
			setup: func(r *srfake.Registry) {
				put(r, "/config/:.__GLOBAL:", `{"validateFields": true, "compatibilityGroup": "far"}`)
				put(r, "/config", `{"compatibility": "FULL", "alias": "a", "compatibilityGroup": "near"}`)
				put(r, "/config/user-topic-value", `{"normalize": true}`)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "FULL", "normalize": true, "validateFields": true, "compatibilityGroup": "near"}`,
		},
		{
			name:       "GET /config/:.__GLOBAL: - not set answers the default level",
			method:     "GET",
			path:       "/config/:.__GLOBAL:",
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "BACKWARD"}`,
		},
		{
			name:       "DELETE /config/:.__GLOBAL: - not set answers the default level",
			method:     "DELETE",
			path:       "/config/:.__GLOBAL:",
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "BACKWARD"}`,
		},
		{
			name:       "PUT /mode/{s} - null mode",
			method:     "PUT",
			path:       "/mode/user-topic-value",
			body:       `{"mode": null}`,
			setup:      func(r *srfake.Registry) { r.SetMode("user-topic-value", sr.ModeReadOnly) },
			wantStatus: http.StatusOK,
			wantBody:   `{"mode": null}`,
		},
		{
			name:   "GET /mode/{s} - body without a mode removes the mode",
			method: "GET",
			path:   "/mode/user-topic-value",
			setup: func(r *srfake.Registry) {
				r.SetMode("user-topic-value", sr.ModeReadOnly)
				put(r, "/mode/user-topic-value", `{}`)
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40409, "message": "Subject 'user-topic-value' does not have subject-level mode configured"}`,
		},
		{
			name:       "DELETE /config/{s} - subject without a level returns 40401",
			method:     "DELETE",
			path:       "/config/user-topic-value",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'user-topic-value' not found."}`,
		},
		{
			name:       "GET /subjects?deleted=true - a subject level does not create a subject",
			method:     "GET",
			path:       "/subjects?deleted=true",
			setup:      func(r *srfake.Registry) { r.SetCompat("user-topic-value", sr.CompatFull) },
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
		{
			name:       "POST /subjects/{s}/versions - global read-only mode refuses",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup:      func(r *srfake.Registry) { r.SetMode("", sr.ModeReadOnly) },
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42205, "message": "Subject user-topic-value in context  is in read-only mode"}`,
		},
		{
			name:       "POST /subjects/{s}/versions - import mode refuses",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup:      func(r *srfake.Registry) { r.SetMode("user-topic-value", sr.ModeImport) },
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42205, "message": "Subject user-topic-value in context  is not in read-write mode"}`,
		},
		{
			name:       "POST /subjects/{s}/versions - read-only mode of the context refuses",
			method:     "POST",
			path:       "/subjects/:.myctx:topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup:      func(r *srfake.Registry) { r.SetMode(":.myctx:", sr.ModeReadOnly) },
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42205, "message": "Subject :.myctx:topic-value in context :.myctx: is in read-only mode"}`,
		},
		{
			name:       "POST /subjects/{s}/versions - global read-only mode does not cover another context",
			method:     "POST",
			path:       "/subjects/:.myctx:topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup:      func(r *srfake.Registry) { r.SetMode("", sr.ModeReadOnly) },
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "DELETE /subjects/{s} - read-only mode refuses",
			method: "DELETE",
			path:   "/subjects/user-topic-value",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SetMode("user-topic-value", sr.ModeReadOnly)
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42205, "message": "Subject user-topic-value in context  is in read-only mode"}`,
		},
		{
			name:       "PUT /config/{s} - read-only mode refuses",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{"compatibility": "FULL"}`,
			setup:      func(r *srfake.Registry) { r.SetMode("user-topic-value", sr.ModeReadOnly) },
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42205, "message": "Subject user-topic-value in context  is in read-only mode"}`,
		},
		{
			name:       "PUT /config/{s} - invalid level returns 42203",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{"compatibility": "SIDEWAYS"}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42203, "message": "Invalid compatibility level. Valid values are none, backward, forward, full, backward_transitive, forward_transitive, and full_transitive"}`,
		},

		// Versions
		{
			name:       "GET /subjects/{s}/versions/{v} - version 0 returns 42202",
			method:     "GET",
			path:       "/subjects/user-topic-value/versions/0",
			setup:      func(r *srfake.Registry) { r.SeedSchema("user-topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42202, "message": "The specified version '0' is not a valid version id. Allowed values are between [1, 2^31-1] and the string \"latest\""}`,
		},
		{
			name:       "GET /subjects/{s}/versions/{v} - word returns 42202",
			method:     "GET",
			path:       "/subjects/user-topic-value/versions/newest",
			setup:      func(r *srfake.Registry) { r.SeedSchema("user-topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42202, "message": "The specified version 'newest' is not a valid version id. Allowed values are between [1, 2^31-1] and the string \"latest\""}`,
		},
		{
			name:       "GET /subjects/{s}/versions/{v} - version -1 is the latest",
			method:     "GET",
			path:       "/subjects/user-topic-value/versions/-1",
			setup:      func(r *srfake.Registry) { r.SeedSchema("user-topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"user-topic-value","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "DELETE /subjects/{s}/versions/latest - deletes the latest version",
			method: "DELETE",
			path:   "/subjects/user-topic-value/versions/latest",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `2`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v} - reference to version -1 stores the latest version",
			method: "GET",
			path:   "/subjects/order-value/versions/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				r.SeedSchema("product-value", 2, 2, userSchema)
				r.RegisterSchema("order-value", sr.Schema{
					Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
					References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: -1}},
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":"order-value","version":1,"id":3,"guid":"b8f7b70a-6bdb-8122-9dc2-c917a4f6adee","schema":"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"p\",\"type\":\"Product\"}]}","references":[{"name":"Product","subject":"product-value","version":2}]}`,
		},

		// Request bodies
		{
			name:       "POST /subjects/{s}/versions - unknown field is ignored",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}","color":"blue"}`,
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:       "POST /subjects/{s}/versions - data after the body is ignored",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema":"\"string\""} {`,
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:       "POST /subjects/{s}/versions - body that is not JSON returns 400",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{bad`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "invalid character 'b' looking for beginning of object key string"}`,
		},
		{
			name:       "POST /subjects/{s} - body that is not JSON returns 400",
			method:     "POST",
			path:       "/subjects/user-topic-value",
			body:       `{bad`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "invalid character 'b' looking for beginning of object key string"}`,
		},
		{
			name:       "POST /compatibility/subjects/{s}/versions/{v} - body that is not JSON returns 400",
			method:     "POST",
			path:       "/compatibility/subjects/user-topic-value/versions/latest",
			body:       `{bad`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "invalid character 'b' looking for beginning of object key string"}`,
		},
		{
			name:       "PUT /config/{s} - body that is not JSON returns 400",
			method:     "PUT",
			path:       "/config/user-topic-value",
			body:       `{bad`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "invalid character 'b' looking for beginning of object key string"}`,
		},
		{
			name:       "PUT /mode/{s} - body that is not JSON returns 400",
			method:     "PUT",
			path:       "/mode/user-topic-value",
			body:       `{bad`,
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "invalid character 'b' looking for beginning of object key string"}`,
		},
		{
			name:       "POST /subjects/{s}/versions - id needs import mode",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}","id":7}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42205, "message": "Subject user-topic-value in context  is not in import mode"}`,
		},
		{
			name:       "POST /subjects/{s}/versions - version must be the next one",
			method:     "POST",
			path:       "/subjects/user-topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}","version":5}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42201, "message": "Version is not one more than previous version"}`,
		},
		{
			name:   "GET /subjects?deleted=true - a failed registration leaves no subject",
			method: "GET",
			path:   "/subjects?deleted=true",
			setup: func(r *srfake.Registry) {
				resp, err := http.Post(r.URL()+"/subjects/user-topic-value/versions", "application/json",
					strings.NewReader(`{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"}]}","version":5}`))
				if err != nil {
					t.Fatalf("setup failed: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v}/referencedby - numbered soft-deleted version",
			method: "GET",
			path:   "/subjects/product-value/versions/1/referencedby",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				r.SeedSchema("order-value", 1, 2, sr.Schema{
					Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
					References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: 1}},
				})
				del(r, "/subjects/order-value/versions/1")
				del(r, "/subjects/product-value/versions/1")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
		{
			name:       "GET /subjects/{s}/versions/{v}/referencedby - missing subject returns 40401",
			method:     "GET",
			path:       "/subjects/user-topic-value/versions/1/referencedby",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40401, "message": "Subject 'user-topic-value' not found."}`,
		},

		// Paging and filters
		{
			name:   "GET /subjects - offset and limit",
			method: "GET",
			path:   "/subjects?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("a", 1, 1, userSchema)
				r.SeedSchema("b", 1, 1, userSchema)
				r.SeedSchema("c", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `["b"]`,
		},
		{
			name:   "GET /subjects/{s}/versions - offset and limit",
			method: "GET",
			path:   "/subjects/user-topic-value/versions?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("user-topic-value", 1, 1, userSchema)
				r.SeedSchema("user-topic-value", 2, 2, userSchemaV2)
				r.SeedSchema("user-topic-value", 3, 3, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[2]`,
		},
		{
			name:   "GET /subjects/{s}/versions/{v}/referencedby - offset and limit",
			method: "GET",
			path:   "/subjects/product-value/versions/1/referencedby?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("product-value", 1, 1, productSchema)
				for i, s := range []string{"A", "B", "C"} {
					r.SeedSchema(s, 1, 2+i, sr.Schema{
						Schema:     `{"type":"record","name":"` + s + `","fields":[{"name":"p","type":"Product"}]}`,
						References: []sr.SchemaReference{{Name: "Product", Subject: "product-value", Version: 1}},
					})
				}
			},
			wantStatus: http.StatusOK,
			wantBody:   `[3]`,
		},
		{
			name:   "GET /schemas - offset and limit",
			method: "GET",
			path:   "/schemas?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("a", 1, 1, userSchema)
				r.SeedSchema("b", 1, 2, productSchema)
				r.SeedSchema("c", 1, 3, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"b","version":1,"id":2,"guid":"3e3328fa-a65f-8325-b14d-93ec4ea81772","schema":"{\"type\":\"record\",\"name\":\"Product\",\"fields\":[{\"name\":\"sku\",\"type\":\"string\"}]}"}]`,
		},
		{
			name:   "GET /schemas?ruleType={t} - only schemas with a rule of the type",
			method: "GET",
			path:   "/schemas?ruleType=CEL",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("a", 1, 1, userSchema)
				r.SeedSchema("b", 1, 2, sr.Schema{
					Schema:        productSchema.Schema,
					SchemaRuleSet: &sr.SchemaRuleSet{DomainRules: []sr.SchemaRule{{Name: "r", Type: "CEL"}}},
				})
				r.SeedSchema("c", 1, 3, sr.Schema{
					Schema:        productSchema.Schema,
					SchemaRuleSet: &sr.SchemaRuleSet{EncodingRules: []sr.SchemaRule{{Name: "r", Type: "CEL"}}},
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"b","version":1,"id":2,"guid":"3e3328fa-a65f-8325-b14d-93ec4ea81772","schema":"{\"type\":\"record\",\"name\":\"Product\",\"fields\":[{\"name\":\"sku\",\"type\":\"string\"}]}","ruleSet":{"domainRules":[{"name":"r","kind":"TRANSFORM","mode":"UPGRADE","type":"CEL","tags":null,"expr":""}]}},{"subject":"c","version":1,"id":3,"guid":"3e3328fa-a65f-8325-b14d-93ec4ea81772","schema":"{\"type\":\"record\",\"name\":\"Product\",\"fields\":[{\"name\":\"sku\",\"type\":\"string\"}]}","ruleSet":{"encodingRules":[{"name":"r","kind":"TRANSFORM","mode":"UPGRADE","type":"CEL","tags":null,"expr":""}]}}]`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := srfake.New()
			t.Cleanup(reg.Close)
			client := &http.Client{}

			if tc.setup != nil {
				tc.setup(reg)
			}

			req, err := http.NewRequest(tc.method, reg.URL()+tc.path, strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("Failed to create request: %v", err)
			}
			req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")

			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("Failed to execute request: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				bodyBytes, _ := io.ReadAll(resp.Body)
				t.Errorf("got status %d, want %d\nbody: %s", resp.StatusCode, tc.wantStatus, string(bodyBytes))
			}

			bodyBytes, _ := io.ReadAll(resp.Body)
			bodyStr := string(bodyBytes)

			if !jsonEqual(bodyStr, tc.wantBody) {
				t.Errorf("body mismatch:\ngot:  %s\nwant: %s", bodyStr, tc.wantBody)
			}
		})
	}
}

func TestGetAllSchemas(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	reg.SeedSchema("user-value", 1, 1, userSchema)
	reg.SeedSchema("user-value", 2, 2, userSchemaV2)
	reg.SeedSchema("product-value", 1, 3, productSchema)

	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	all, err := cl.AllSchemas(ctx)
	if err != nil {
		t.Fatalf("AllSchemas: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("AllSchemas: got %d schemas, want 3", len(all))
	}
	// Sorted by subject then version.
	if all[0].Subject != "product-value" || all[1].Subject != "user-value" || all[1].Version != 1 || all[2].Version != 2 {
		t.Errorf("AllSchemas unexpected ordering: %+v", all)
	}

	latest, err := cl.AllSchemas(sr.WithParams(ctx, sr.LatestOnly))
	if err != nil {
		t.Fatalf("AllSchemas(latestOnly): %v", err)
	}
	if len(latest) != 2 {
		t.Fatalf("AllSchemas(latestOnly): got %d, want 2 (one per subject)", len(latest))
	}

	// As in Confluent's registry, GET /schemas and referencedby return at
	// most 1000 items by default.
	for i := range 1001 {
		reg.SeedSchema(fmt.Sprintf("ref-%d", i), 1, 10+i, sr.Schema{
			Schema:     fmt.Sprintf(`{"type":"record","name":"R%d","fields":[{"name":"u","type":"User"}]}`, i),
			References: []sr.SchemaReference{{Name: "User", Subject: "user-value", Version: 1}},
		})
	}
	for _, path := range []string{"/schemas", "/subjects/user-value/versions/1/referencedby"} {
		resp, err := http.Get(reg.URL() + path)
		if err != nil {
			t.Fatal(err)
		}
		var items []json.RawMessage
		err = json.NewDecoder(resp.Body).Decode(&items)
		resp.Body.Close()
		if err != nil || len(items) != 1000 {
			t.Errorf("%s: got %d items and error %v, want 1000", path, len(items), err)
		}
	}
	references := func(ctx context.Context) ([]sr.SubjectSchema, error) {
		return cl.SchemaReferences(ctx, "user-value", 1)
	}
	for _, test := range []struct {
		name   string
		list   func(context.Context) ([]sr.SubjectSchema, error) // nil is AllSchemas
		params []sr.Param
		want   int
	}{
		{"no params", nil, nil, 1004},
		{"subject prefix", nil, []sr.Param{sr.SubjectPrefix("ref-")}, 1001},
		{"offset", nil, []sr.Param{sr.Offset(2)}, 1000},
		{"raw offset", nil, []sr.Param{sr.RawParams(url.Values{"offset": {"2"}})}, 1000},
		{"limit", nil, []sr.Param{sr.Limit(5)}, 5},
		{"raw limit", nil, []sr.Param{sr.RawParams(url.Values{"limit": {"5"}})}, 5},
		{"references", references, nil, 1001},
	} {
		list := test.list
		if list == nil {
			list = cl.AllSchemas
		}
		if all, err := list(sr.WithParams(ctx, test.params...)); err != nil || len(all) != test.want {
			t.Errorf("%s: got %d schemas and error %v, want %d", test.name, len(all), err, test.want)
		}
	}
}

func TestCheckCompatibilityAllVersions(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	reg.SeedSchema("user-value", 1, 1, userSchema)

	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	// Version -2 posts to /compatibility/subjects/{subject}/versions (all versions).
	res, err := cl.CheckCompatibility(context.Background(), "user-value", -2, userSchemaV2)
	if err != nil {
		t.Fatalf("CheckCompatibility(all versions): %v", err)
	}
	if !res.Is {
		t.Fatal("want is_compatible true")
	}
}

func TestModeGlobal(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Default global mode is READWRITE.
	got := cl.Mode(ctx)
	if len(got) != 1 || got[0].Err != nil || got[0].Mode != sr.ModeReadWrite {
		t.Fatalf("default global mode: %+v", got)
	}

	// Set then read it back.
	set := cl.SetMode(ctx, sr.ModeReadOnly)
	if len(set) != 1 || set[0].Err != nil || set[0].Mode != sr.ModeReadOnly {
		t.Fatalf("set global mode: %+v", set)
	}
	if got = cl.Mode(ctx); got[0].Mode != sr.ModeReadOnly {
		t.Fatalf("global mode after set = %v, want READONLY", got[0].Mode)
	}

	// Reset with no subjects reverts the global mode to the default.
	rst := cl.ResetMode(ctx)
	if len(rst) != 1 || rst[0].Err != nil {
		t.Fatalf("reset global mode: %+v", rst)
	}
	if got = cl.Mode(ctx); got[0].Mode != sr.ModeReadWrite {
		t.Fatalf("global mode after reset = %v, want READWRITE", got[0].Mode)
	}

	// Registry.Reset restores the global mode as well.
	cl.SetMode(ctx, sr.ModeReadOnly)
	reg.Reset()
	if got = cl.Mode(ctx); got[0].Mode != sr.ModeReadWrite {
		t.Fatalf("global mode after Registry.Reset = %v, want READWRITE", got[0].Mode)
	}
}

func TestModeSubject(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	reg.SeedSchema("user-value", 1, 1, userSchema)
	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// With no subject override, the subject has no mode, and it falls back
	// to the global mode with DefaultToGlobal.
	if got := cl.Mode(ctx, "user-value"); got[0].Err == nil {
		t.Fatalf("subject mode without an override: %+v, want an error", got)
	}
	toGlobal := sr.WithParams(ctx, sr.DefaultToGlobal)
	got := cl.Mode(toGlobal, "user-value")
	if got[0].Err != nil || got[0].Mode != sr.ModeReadWrite {
		t.Fatalf("subject mode fallback: %+v", got)
	}

	// Set a per-subject override.
	set := cl.SetMode(ctx, sr.ModeReadOnly, "user-value")
	if set[0].Err != nil || set[0].Mode != sr.ModeReadOnly {
		t.Fatalf("set subject mode: %+v", set)
	}
	if got = cl.Mode(ctx, "user-value"); got[0].Mode != sr.ModeReadOnly {
		t.Fatalf("subject mode after set = %v, want READONLY", got[0].Mode)
	}

	// Reset reverts to the global default.
	rst := cl.ResetMode(ctx, "user-value")
	if len(rst) != 1 || rst[0].Err != nil {
		t.Fatalf("reset subject mode: %+v", rst)
	}
	if got = cl.Mode(toGlobal, "user-value"); got[0].Mode != sr.ModeReadWrite {
		t.Fatalf("subject mode after reset = %v, want READWRITE (global)", got[0].Mode)
	}
}

func TestDeletedQueryParams(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := cl.CreateSchema(ctx, "user-value", userSchema); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.CreateSchema(ctx, "user-value", userSchemaV2); err != nil {
		t.Fatal(err)
	}
	// Soft-delete version 1.
	if err := cl.DeleteSchema(ctx, "user-value", 1, sr.SoftDelete); err != nil {
		t.Fatalf("soft delete: %v", err)
	}

	eq := func(name string, got []int, want ...int) {
		t.Helper()
		if fmt.Sprintf("%v", got) != fmt.Sprintf("%v", want) {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}

	// Default: only active versions.
	v, err := cl.SubjectVersions(ctx, "user-value")
	if err != nil {
		t.Fatal(err)
	}
	eq("default versions", v, 2)

	// deleted=true: active + soft-deleted.
	v, err = cl.SubjectVersions(sr.WithParams(ctx, sr.ShowDeleted), "user-value")
	if err != nil {
		t.Fatal(err)
	}
	eq("deleted versions", v, 1, 2)

	// deletedOnly=true: only soft-deleted.
	v, err = cl.SubjectVersions(sr.WithParams(ctx, sr.DeletedOnly), "user-value")
	if err != nil {
		t.Fatal(err)
	}
	eq("deletedOnly versions", v, 1)

	// A soft-deleted version is hidden by default, visible with deleted=true.
	if _, err := cl.SchemaByVersion(ctx, "user-value", 1); err == nil {
		t.Error("expected soft-deleted version 1 to be hidden by default")
	}
	if _, err := cl.SchemaByVersion(sr.WithParams(ctx, sr.ShowDeleted), "user-value", 1); err != nil {
		t.Errorf("expected soft-deleted version 1 visible with deleted=true: %v", err)
	}
}

func TestSubjectQueryParamOnSchemaByID(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	reg.SeedSchema("user-value", 1, 1, userSchema)
	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Scoped to the owning subject: found.
	if _, err := cl.SchemaByID(sr.WithParams(ctx, sr.Subject("user-value")), 1); err != nil {
		t.Errorf("SchemaByID scoped to owning subject: %v", err)
	}
	// Scoped to a subject of another context: not found.
	if _, err := cl.SchemaByID(sr.WithParams(ctx, sr.Subject(":.other:user-value")), 1); err == nil {
		t.Error("expected SchemaByID scoped to another context to fail")
	}
	// Scoped to a different subject of the default context: as in Confluent's
	// registry, any subject of the default context with the ID answers.
	if _, err := cl.SchemaByID(sr.WithParams(ctx, sr.Subject("other-value")), 1); err != nil {
		t.Errorf("SchemaByID scoped to a non-owning subject: %v", err)
	}
}

func TestSchemaHandlers(t *testing.T) {
	client := &http.Client{}
	del := func(r *srfake.Registry, path string) {
		req, _ := http.NewRequest(http.MethodDelete, r.URL()+path, http.NoBody)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("setup failed: DELETE %s: %v", path, err)
		}
		resp.Body.Close()
	}

	testCases := []struct {
		name       string
		path       string
		setup      func(*srfake.Registry) // after user-topic is seeded at ID 123
		wantStatus int
		wantBody   string
	}{
		{
			name:       "GET /schemas/ids/{id} - found",
			path:       "/schemas/ids/123",
			wantStatus: http.StatusOK,
			wantBody:   `{"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:       "GET /schemas/ids/{id} - not found",
			path:       "/schemas/ids/999",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40403, "message": "Schema 999 not found"}`,
		},
		{
			name:       "GET /schemas/ids/{id}/schema - found",
			path:       "/schemas/ids/123/schema",
			wantStatus: http.StatusOK,
			wantBody:   `"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"`,
		},
		{
			name:       "GET /schemas/ids/{id}/schema - not found",
			path:       "/schemas/ids/999/schema",
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40403, "message": "Schema 999 not found"}`,
		},
		{
			name: "GET /schemas/ids/{id} - hard-deleted schema returns 404",
			path: "/schemas/ids/123",
			setup: func(r *srfake.Registry) {
				del(r, "/subjects/user-topic/versions/1")
				del(r, "/subjects/user-topic/versions/1?permanent=true")
			},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40403, "message": "Schema 123 not found"}`,
		},
		{
			name:       "GET /schemas/ids/{id}?subject={s} - subject of another context answers",
			path:       "/schemas/ids/1?subject=topic-value",
			setup:      func(r *srfake.Registry) { r.SeedSchema(":.myctx:topic-value", 1, 1, productSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"guid":"3e3328fa-a65f-8325-b14d-93ec4ea81772","schema":"{\"type\":\"record\",\"name\":\"Product\",\"fields\":[{\"name\":\"sku\",\"type\":\"string\"}]}"}`,
		},
		{
			name:       "GET /schemas/ids/{id}/versions?subject={s} - every subject of the context",
			path:       "/schemas/ids/123/versions?subject=user-topic",
			setup:      func(r *srfake.Registry) { r.RegisterSchema("other-topic", userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"other-topic","version":1},{"subject":"user-topic","version":1}]`,
		},
		{
			name:       "GET /schemas/ids/{id}/subjects?subject={s} - every subject of the context",
			path:       "/schemas/ids/123/subjects?subject=user-topic",
			setup:      func(r *srfake.Registry) { r.RegisterSchema("other-topic", userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `["other-topic","user-topic"]`,
		},
		{
			name:       "GET /schemas/ids/{id}/subjects - one ID seeded in two subjects",
			path:       "/schemas/ids/123/subjects",
			setup:      func(r *srfake.Registry) { r.SeedSchema("other-topic", 1, 123, userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `["other-topic","user-topic"]`,
		},
		{
			name: "GET /schemas/ids/{id}/versions?deletedOnly=true - deletedOnly is not supported",
			path: "/schemas/ids/123/versions?deletedOnly=true",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("other-topic", userSchema)
				del(r, "/subjects/other-topic/versions/1")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"user-topic","version":1}]`,
		},
		{
			name: "GET /schemas/ids/{id}/subjects - offset and limit",
			path: "/schemas/ids/123/subjects?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("a-topic", userSchema)
				r.RegisterSchema("b-topic", userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `["b-topic"]`,
		},
		{
			name: "GET /schemas/ids/{id}/versions - offset and limit",
			path: "/schemas/ids/123/versions?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("a-topic", userSchema)
				r.RegisterSchema("b-topic", userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"b-topic","version":1}]`,
		},
		{
			name:       "GET /schemas/guids/{guid} - soft-deleted version answers",
			path:       "/schemas/guids/5e7f40ce-ba13-8394-ab4a-c4e82c0ededd",
			setup:      func(r *srfake.Registry) { del(r, "/subjects/user-topic/versions/1") },
			wantStatus: http.StatusOK,
			wantBody:   `{"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := srfake.New()
			t.Cleanup(reg.Close)
			reg.SeedSchema("user-topic", 1, 123, userSchema)
			if tc.setup != nil {
				tc.setup(reg)
			}

			req, _ := http.NewRequest(http.MethodGet, reg.URL()+tc.path, http.NoBody)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("HTTP request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}

			bodyBytes, _ := io.ReadAll(resp.Body)
			if !jsonEqual(string(bodyBytes), tc.wantBody) {
				t.Errorf("body mismatch:\ngot:  %s\nwant: %s", string(bodyBytes), tc.wantBody)
			}
		})
	}
}

func TestSchemaByGUIDHandlers(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	client := &http.Client{}
	reg.SeedSchema("user-topic", 1, 123, userSchema)

	const guid = "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd" // deterministic GUID of userSchema
	const missing = "00000000-0000-0000-0000-000000000000"

	testCases := []struct {
		name       string
		path       string
		wantStatus int
		wantBody   string
	}{
		{
			name:       "GET /schemas/guids/{guid} - found",
			path:       "/schemas/guids/" + guid,
			wantStatus: http.StatusOK,
			wantBody:   `{"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:       "GET /schemas/guids/{guid} - not found",
			path:       "/schemas/guids/" + missing,
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40403, "message": "Schema 00000000-0000-0000-0000-000000000000 not found"}`,
		},
		{
			name:       "GET /schemas/guids/{guid}/ids - found",
			path:       "/schemas/guids/" + guid + "/ids",
			wantStatus: http.StatusOK,
			wantBody:   `[{"context":".","id":123}]`,
		},
		{
			name:       "GET /schemas/guids/{guid}/ids - unknown GUID returns an empty list",
			path:       "/schemas/guids/" + missing + "/ids",
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodGet, reg.URL()+tc.path, http.NoBody)
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("HTTP request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}

			bodyBytes, _ := io.ReadAll(resp.Body)
			if !jsonEqual(string(bodyBytes), tc.wantBody) {
				t.Errorf("body mismatch:\ngot:  %s\nwant: %s", string(bodyBytes), tc.wantBody)
			}
		})
	}
}

// TestSchemaGUIDClient exercises the sr client's GUID methods against the mock
// end to end: register a schema, discover its GUID, then look it back up.
func TestSchemaGUIDClient(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)

	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	reg.SeedSchema("user-value", 1, 7, userSchema)

	// Discover the GUID via an endpoint that returns it.
	got, err := cl.SchemaByVersion(ctx, "user-value", 1)
	if err != nil {
		t.Fatalf("SchemaByVersion: %v", err)
	}
	if got.GUID == "" {
		t.Fatal("SchemaByVersion returned an empty GUID")
	}

	byGUID, err := cl.SchemaByGUID(ctx, got.GUID)
	if err != nil {
		t.Fatalf("SchemaByGUID: %v", err)
	}
	if want := (sr.SubjectSchema{GUID: got.GUID, Schema: userSchema}); !reflect.DeepEqual(byGUID, want) {
		t.Errorf("SchemaByGUID = %+v, want %+v", byGUID, want)
	}

	ids, err := cl.SchemaIDsByGUID(ctx, got.GUID)
	if err != nil {
		t.Fatalf("SchemaIDsByGUID: %v", err)
	}
	if len(ids) != 1 || ids[0].Context != "." || ids[0].ID != 7 {
		t.Errorf("SchemaIDsByGUID = %+v, want [{Context:. ID:7}]", ids)
	}
}

// TestSchemaGUIDCrossContext verifies that a GUID is global: the same schema
// content registered in multiple contexts shares one GUID but keeps a distinct
// ID per context, and the /ids endpoint enumerates all of them.
func TestSchemaGUIDCrossContext(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	client := &http.Client{}

	reg.SeedSchema("user-topic", 1, 1, userSchema)
	reg.SeedSchema(":.myctx:user-topic", 1, 2, userSchema)

	const guid = "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd"

	do := func(path string) string {
		req, _ := http.NewRequest(http.MethodGet, reg.URL()+path, http.NoBody)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("HTTP request failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: got status %d, want 200", path, resp.StatusCode)
		}
		body, _ := io.ReadAll(resp.Body)
		return string(body)
	}

	// /ids enumerates every context, each with its own ID.
	if got, want := do("/schemas/guids/"+guid+"/ids"), `[{"context":".","id":1},{"context":".myctx","id":2}]`; !jsonEqual(got, want) {
		t.Errorf("ids mismatch:\ngot:  %s\nwant: %s", got, want)
	}

	// get-by-guid is global and prefers the default-context representative.
	if got, want := do("/schemas/guids/"+guid), `{"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`; !jsonEqual(got, want) {
		t.Errorf("schema mismatch:\ngot:  %s\nwant: %s", got, want)
	}
}

func TestConfigHandlers(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)
	client := &http.Client{}

	t.Run("Global config", func(t *testing.T) {
		// 1. Get initial global config
		req, _ := http.NewRequest(http.MethodGet, reg.URL()+"/config", http.NoBody)
		resp, _ := client.Do(req)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !jsonEqual(string(body), `{"compatibilityLevel": "BACKWARD"}`) {
			t.Errorf("unexpected initial global config: %s", string(body))
		}

		// 2. Update global config
		putReq, _ := http.NewRequest(http.MethodPut, reg.URL()+"/config", strings.NewReader(`{"compatibility": "FORWARD"}`))
		putReq.Header.Set("Content-Type", "application/json")
		putResp, _ := client.Do(putReq)
		putResp.Body.Close()
		if putResp.StatusCode != http.StatusOK {
			t.Errorf("unexpected status on PUT /config: %d", putResp.StatusCode)
		}

		// 3. Get updated global config
		req2, _ := http.NewRequest(http.MethodGet, reg.URL()+"/config", http.NoBody)
		resp2, _ := client.Do(req2)
		body2, _ := io.ReadAll(resp2.Body)
		resp2.Body.Close()
		if !jsonEqual(string(body2), `{"compatibilityLevel": "FORWARD"}`) {
			t.Errorf("unexpected updated global config: %s", string(body2))
		}
	})

	t.Run("Reset restores the default level", func(t *testing.T) {
		full := srfake.New(srfake.WithGlobalCompat(sr.CompatFull))
		t.Cleanup(full.Close)
		full.SetCompat("", sr.CompatNone)
		full.Reset()

		resp, err := client.Get(full.URL() + "/config")
		if err != nil {
			t.Fatalf("GET /config: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !jsonEqual(string(body), `{"compatibilityLevel": "FULL"}`) {
			t.Errorf("global config after Reset: %s", string(body))
		}
	})

	t.Run("Subject-level config", func(t *testing.T) {
		reg.Reset()
		subject := "my-topic"

		// 1. Get subject config, should fallback to global
		req, _ := http.NewRequest(http.MethodGet, reg.URL()+"/config/"+subject+"?defaultToGlobal=true", http.NoBody)
		resp, _ := client.Do(req)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if !jsonEqual(string(body), `{"compatibilityLevel": "BACKWARD"}`) {
			t.Errorf("unexpected initial subject config: %s", string(body))
		}

		// 2. Set subject config
		putReq, _ := http.NewRequest(http.MethodPut, reg.URL()+"/config/"+subject, strings.NewReader(`{"compatibility": "FULL"}`))
		putResp, _ := client.Do(putReq)
		putResp.Body.Close()
		if putResp.StatusCode != http.StatusOK {
			t.Errorf("unexpected status on PUT /config/{subject}: %d", putResp.StatusCode)
		}

		// 3. Get subject config, should show specific level
		req2, _ := http.NewRequest(http.MethodGet, reg.URL()+"/config/"+subject, http.NoBody)
		resp2, _ := client.Do(req2)
		body2, _ := io.ReadAll(resp2.Body)
		resp2.Body.Close()
		if !jsonEqual(string(body2), `{"compatibilityLevel": "FULL"}`) {
			t.Errorf("unexpected specific subject config: %s", string(body2))
		}

		// 4. Delete subject config
		delReq, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/config/"+subject, http.NoBody)
		delResp, _ := client.Do(delReq)
		delResp.Body.Close()
		if delResp.StatusCode != http.StatusOK {
			t.Errorf("unexpected status on DELETE /config/{subject}: %d", delResp.StatusCode)
		}

		// 5. Get subject config again, should fall back to global
		req3, _ := http.NewRequest(http.MethodGet, reg.URL()+"/config/"+subject+"?defaultToGlobal=true", http.NoBody)
		resp3, _ := client.Do(req3)
		body3, _ := io.ReadAll(resp3.Body)
		resp3.Body.Close()
		if !jsonEqual(string(body3), `{"compatibilityLevel": "BACKWARD"}`) {
			t.Errorf("unexpected reverted subject config: %s", string(body3))
		}
	})
}

func TestAuthMiddleware(t *testing.T) {
	const authToken = "Bearer my-secret-token"
	reg := srfake.New(srfake.WithAuth(authToken))
	t.Cleanup(reg.Close)
	client := &http.Client{}

	testCases := []struct {
		name       string
		authHeader string
		wantStatus int
	}{
		{
			name:       "no auth header",
			authHeader: "",
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "wrong auth header",
			authHeader: "Bearer wrong-token",
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "correct auth header",
			authHeader: authToken,
			wantStatus: http.StatusOK, // for GET /subjects
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodGet, reg.URL()+"/subjects", http.NoBody)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("HTTP request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}
		})
	}
}

// TestClientIntegration validates that the mock registry works correctly when
// used with the actual sr.Client, covering the most common user workflows.
func TestClientIntegration(t *testing.T) {
	const subject = "client-test-topic-value"

	// This struct is used for the body of PUT requests to the config endpoint.
	type compatBody struct {
		Compatibility sr.CompatibilityLevel `json:"compatibility"`
	}

	// A permanent delete requires a soft delete first.
	hardDelete := func(cl *sr.Client, subject string, version int) error {
		if err := cl.DeleteSchema(context.Background(), subject, version, sr.SoftDelete); err != nil {
			return err
		}
		return cl.DeleteSchema(context.Background(), subject, version, sr.HardDelete)
	}

	testCases := []struct {
		name       string
		setup      func(t *testing.T, r *srfake.Registry)
		act        func(t *testing.T, cl *sr.Client) (any, error)
		wantErr    any
		wantResult any
	}{
		// --- Schema Creation ---
		{
			name: "CreateSchema - new schema",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), subject, userSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: subject,
				Version: 1,
				ID:      1,
				GUID:    "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd",
				Schema:  userSchema,
			},
		},
		{
			name: "CreateSchema - existing schema same subject",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), subject, userSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: subject,
				Version: 1,
				ID:      1,
				GUID:    "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd",
				Schema:  userSchema,
			},
		},
		{
			name: "CreateSchema - new version for subject",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), subject, userSchemaV2)
			},
			wantResult: sr.SubjectSchema{
				Subject: subject,
				Version: 2,
				ID:      2,
				GUID:    "2d51477a-8eaa-8a8d-b0a6-a102a0e75476",
				Schema:  userSchemaV2,
			},
		},
		{
			name: "CreateSchema - existing schema different subject should reuse ID",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("another-subject", 1, 99, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), "new-subject-for-product", productSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: "new-subject-for-product",
				Version: 1,
				ID:      99,
				GUID:    "3e3328fa-a65f-8325-b14d-93ec4ea81772",
				Schema:  productSchema,
			},
		},

		// --- Schema Retrieval ---
		{
			name: "SchemaByID - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 123, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SchemaByID(context.Background(), 123)
			},
			wantResult: userSchema,
		},
		{
			name: "SchemaByVersion - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SchemaByVersion(context.Background(), subject, 2)
			},
			wantResult: sr.SubjectSchema{
				Subject: subject,
				Version: 2,
				ID:      2,
				GUID:    "2d51477a-8eaa-8a8d-b0a6-a102a0e75476",
				Schema:  userSchemaV2,
			},
		},
		{
			name: "LatestSchema - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SchemaByVersion(context.Background(), subject, -1)
			},
			wantResult: sr.SubjectSchema{
				Subject: subject,
				Version: 2,
				ID:      2,
				GUID:    "2d51477a-8eaa-8a8d-b0a6-a102a0e75476",
				Schema:  userSchemaV2,
			},
		},

		// --- Subject & Version Management ---
		{
			name: "Subjects - list all",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("subj-a", 1, 1, userSchema)
				r.SeedSchema("subj-b", 1, 2, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.Subjects(context.Background())
			},
			wantResult: []string{"subj-a", "subj-b"},
		},
		{
			name: "SchemaVersions - list all for subject",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SubjectVersions(context.Background(), subject)
			},
			wantResult: []int{1, 2},
		},
		{
			name: "DeleteSubject - permanent",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				if _, err := cl.DeleteSubject(context.Background(), subject, sr.SoftDelete); err != nil {
					return nil, err
				}
				return cl.DeleteSubject(context.Background(), subject, sr.HardDelete)
			},
			wantResult: []int{1, 2}, // returns deleted versions
		},
		{
			name: "DeleteSchemaVersion - then verify not found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// Action: Delete version 2
				err := hardDelete(cl, subject, 2)
				if err != nil {
					return nil, errors.New("delete call failed unexpectedly")
				}
				// Verify: Try to fetch the deleted version. This should fail.
				return cl.SchemaByVersion(context.Background(), subject, 2)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusNotFound},
		},
		{
			name: "DeleteSchemaVersion - latest version recalculation",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, and 3 with version 3 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema) // Different schema for version 3
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Verify latest is version 3
				latest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest before delete: %v", err)
				}
				if latest.Version != 3 {
					return nil, fmt.Errorf("expected latest version 3, got %d", latest.Version)
				}

				// 2. Hard delete version 3 (the latest)
				err = hardDelete(cl, subject, 3)
				if err != nil {
					return nil, fmt.Errorf("failed to delete version 3: %v", err)
				}

				// 3. Get latest again - should now be version 2
				newLatest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest after delete: %v", err)
				}

				return newLatest.Version, nil
			},
			wantResult: 2, // Latest should now be version 2
		},
		{
			name: "DeleteSchemaVersion - delete all versions",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up a single version
				r.SeedSchema(subject, 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Hard delete the only version
				err := hardDelete(cl, subject, 1)
				if err != nil {
					return nil, fmt.Errorf("failed to delete version 1: %v", err)
				}

				// 2. Try to get latest - should fail since no versions exist
				return cl.SchemaByVersion(context.Background(), subject, -1)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusNotFound},
		},
		{
			name: "DeleteSchemaVersion - delete non-latest version",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, and 3 with version 3 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Hard delete version 2 (not the latest)
				err := hardDelete(cl, subject, 2)
				if err != nil {
					return nil, fmt.Errorf("failed to delete version 2: %v", err)
				}

				// 2. Get latest - should still be version 3
				latest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest after delete: %v", err)
				}

				return latest.Version, nil
			},
			wantResult: 3, // Latest should still be version 3
		},
		{
			name: "DeleteSchemaVersion - soft delete latest version recalculation",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, and 3 with version 3 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Verify latest is version 3
				latest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest before delete: %v", err)
				}
				if latest.Version != 3 {
					return nil, fmt.Errorf("expected latest version 3, got %d", latest.Version)
				}

				// 2. Soft delete version 3 (the latest)
				err = cl.DeleteSchema(context.Background(), subject, 3, sr.SoftDelete)
				if err != nil {
					return nil, fmt.Errorf("failed to soft delete version 3: %v", err)
				}

				// 3. Get latest again - should now be version 2
				newLatest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest after soft delete: %v", err)
				}

				return newLatest.Version, nil
			},
			wantResult: 2, // Latest should now be version 2
		},
		{
			name: "DeleteSchemaVersion - soft delete all versions",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up a single version
				r.SeedSchema(subject, 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Soft delete the only version
				err := cl.DeleteSchema(context.Background(), subject, 1, sr.SoftDelete)
				if err != nil {
					return nil, fmt.Errorf("failed to soft delete version 1: %v", err)
				}

				// 2. Try to get latest - should fail since no non-soft-deleted versions exist
				return cl.SchemaByVersion(context.Background(), subject, -1)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusNotFound},
		},
		{
			name: "DeleteSchemaVersion - soft delete non-latest version",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, and 3 with version 3 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Soft delete version 2 (not the latest)
				err := cl.DeleteSchema(context.Background(), subject, 2, sr.SoftDelete)
				if err != nil {
					return nil, fmt.Errorf("failed to soft delete version 2: %v", err)
				}

				// 2. Get latest - should still be version 3
				latest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest after soft delete: %v", err)
				}

				return latest.Version, nil
			},
			wantResult: 3, // Latest should still be version 3
		},

		// --- Configuration Management ---
		{
			name: "GlobalCompatibility - get and set",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Get initial global config
				results := cl.Compatibility(context.Background())
				if len(results) != 1 || results[0].Err != nil {
					return nil, errors.New("failed to get initial global compat")
				}
				if results[0].Level != sr.CompatBackward {
					return nil, errors.New("initial global compat was not BACKWARD")
				}

				// 2. Set global config to FULL
				body := compatBody{Compatibility: sr.CompatFull}
				if err := cl.Do(context.Background(), http.MethodPut, "/config", body, nil); err != nil {
					return nil, err
				}

				// 3. Get updated global config
				finalResults := cl.Compatibility(context.Background())
				if len(finalResults) != 1 || finalResults[0].Err != nil {
					return nil, errors.New("failed to get final global compat")
				}
				return finalResults[0].Level, nil
			},
			wantResult: sr.CompatFull,
		},
		{
			name: "SubjectCompatibility - get, set, and delete",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Get initial subject compat (falls back to global BACKWARD)
				results := cl.Compatibility(sr.WithParams(context.Background(), sr.DefaultToGlobal), subject)
				if len(results) != 1 || results[0].Err != nil || results[0].Level != sr.CompatBackward {
					return nil, errors.New("initial subject compat did not fall back to BACKWARD")
				}

				// 2. Set subject-specific level
				body := compatBody{Compatibility: sr.CompatNone}
				if err := cl.Do(context.Background(), http.MethodPut, "/config/"+subject, body, nil); err != nil {
					return nil, errors.New("failed to set subject compatibility")
				}

				// 3. Get specific level
				results = cl.Compatibility(context.Background(), subject)
				if len(results) != 1 || results[0].Err != nil || results[0].Level != sr.CompatNone {
					return nil, errors.New("could not get specific subject compat")
				}

				// 4. Delete subject level
				if err := cl.Do(context.Background(), http.MethodDelete, "/config/"+subject, nil, nil); err != nil {
					return nil, errors.New("failed to delete subject compatibility")
				}

				// 5. Get again, should fall back to global
				finalResults := cl.Compatibility(sr.WithParams(context.Background(), sr.DefaultToGlobal), subject)
				if len(finalResults) != 1 || finalResults[0].Err != nil {
					return nil, errors.New("failed to get final subject compat")
				}
				return finalResults[0].Level, nil
			},
			wantResult: sr.CompatBackward,
		},
		{
			name: "SetCompatibility - a second call keeps the settings it leaves out",
			act: func(_ *testing.T, cl *sr.Client) (any, error) {
				ctx, no := context.Background(), false
				for _, c := range []sr.SetCompatibility{
					{Level: sr.CompatFull, Normalize: true, ValidateFields: &no, Group: "g"},
					{Level: sr.CompatNone},
				} {
					if err := cl.SetCompatibility(ctx, c, subject)[0].Err; err != nil {
						return nil, err
					}
				}
				return cl.Compatibility(ctx, subject)[0], nil
			},
			wantResult: sr.CompatibilityResult{Subject: subject, Level: sr.CompatNone, Normalize: true, ValidateFields: new(bool), Group: "g"},
		},
		{
			name: "SetCompatibility - SendEmpty removes settings",
			act: func(_ *testing.T, cl *sr.Client) (any, error) {
				for _, c := range []sr.SetCompatibility{
					{Level: sr.CompatFull, Alias: "a", Normalize: true, Group: "g"},
					{Level: sr.CompatFull, SendEmpty: sr.ConfigAlias | sr.ConfigNormalize},
				} {
					if err := cl.SetCompatibility(context.Background(), c, subject)[0].Err; err != nil {
						return nil, err
					}
				}
				return cl.Compatibility(context.Background(), subject)[0], nil
			},
			wantResult: sr.CompatibilityResult{Subject: subject, Level: sr.CompatFull, Group: "g"},
		},
		{
			name: "CreateSchema - reference to its own subject before the subject exists",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				selfRefSchema := sr.Schema{
					Schema: `{"type":"record","name":"SelfRef","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
					References: []sr.SchemaReference{
						{Name: "self", Subject: "self-ref", Version: 1},
					},
				}
				return cl.CreateSchema(context.Background(), "self-ref", selfRefSchema)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusUnprocessableEntity},
		},
		{
			name: "CreateSchema - reference to a schema that references an older version of the subject",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up schema A
				schemaA := sr.Schema{
					Schema: `{"type":"record","name":"SchemaA","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				}
				r.SeedSchema("schema-a", 1, 1, schemaA)

				// Set up schema B that references schema A
				schemaB := sr.Schema{
					Schema: `{"type":"record","name":"SchemaB","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
					References: []sr.SchemaReference{
						{Name: "refA", Subject: "schema-a", Version: 1},
					},
				}
				r.SeedSchema("schema-b", 1, 2, schemaB)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// As in Confluent's registry, A:2 can reference B:1, which
				// references A:1.
				return cl.CreateSchema(context.Background(), "schema-a", sr.Schema{
					Schema:     `{"type":"record","name":"SchemaA","fields":[{"name":"id","type":"string"},{"name":"b_ref","type":"string"}]}`,
					References: []sr.SchemaReference{{Name: "refB", Subject: "schema-b", Version: 1}},
				})
			},
			wantResult: sr.SubjectSchema{
				Subject: "schema-a",
				Version: 2,
				ID:      3,
				GUID:    "d5472882-826d-8a99-ad41-68eafa0a324f",
				Schema: sr.Schema{
					Schema:     `{"type":"record","name":"SchemaA","fields":[{"name":"id","type":"string"},{"name":"b_ref","type":"string"}]}`,
					References: []sr.SchemaReference{{Name: "refB", Subject: "schema-b", Version: 1}},
				},
			},
		},
		{
			name: "CreateSchema - valid references without cycles",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up a base schema with no references
				baseSchema := sr.Schema{
					Schema: `{"type":"record","name":"Base","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				}
				r.SeedSchema("base-schema", 1, 1, baseSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// Create a schema that references the base schema (valid, no cycle)
				derivedSchema := sr.Schema{
					Schema: `{"type":"record","name":"Derived","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
					References: []sr.SchemaReference{
						{Name: "base", Subject: "base-schema", Version: 1},
					},
				}
				return cl.CreateSchema(context.Background(), "derived-schema", derivedSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: "derived-schema",
				Version: 1,
				ID:      2,
				GUID:    "325f2d0d-a439-8003-ba82-5f0b32f0751d",
				Schema: sr.Schema{
					Schema: `{"type":"record","name":"Derived","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
					References: []sr.SchemaReference{
						{Name: "base", Subject: "base-schema", Version: 1},
					},
				},
			},
		},
		{
			name: "CreateSchema - soft-deleted subject gets the next version",
			setup: func(t *testing.T, r *srfake.Registry) {
				// First register a schema, then soft-delete the subject
				r.SeedSchema(subject, 1, 1, userSchema)
				// Soft-delete the subject
				resp, err := http.DefaultClient.Do(func() *http.Request {
					req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/"+subject, http.NoBody)
					return req
				}())
				if err != nil {
					t.Fatalf("setup failed: could not delete subject: %v", err)
				}
				resp.Body.Close()
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), subject, userSchemaV2)
			},
			wantResult: sr.SubjectSchema{
				Subject: subject,
				Version: 2,
				ID:      2,
				GUID:    "2d51477a-8eaa-8a8d-b0a6-a102a0e75476",
				Schema:  userSchemaV2,
			},
		},
		{
			name: "CreateSchema - empty subject name should fail",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), "", userSchema)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusUnprocessableEntity},
		},
		{
			name: "CreateSchema - subject name with null byte should fail",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.CreateSchema(context.Background(), "test\x00subject", userSchema)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusUnprocessableEntity},
		},
		{
			name: "Version numbering - reuse after hard deletion of the latest version",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, 3 with version 3 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Verify latest is version 3
				latest, err := cl.SchemaByVersion(context.Background(), subject, -1)
				if err != nil {
					return nil, fmt.Errorf("failed to get latest before delete: %v", err)
				}
				if latest.Version != 3 {
					return nil, fmt.Errorf("expected latest version 3, got %d", latest.Version)
				}

				// 2. Hard delete version 3 (the latest)
				err = hardDelete(cl, subject, 3)
				if err != nil {
					return nil, fmt.Errorf("failed to delete version 3: %v", err)
				}

				// 3. Register a new schema - gets version 3 again, as in Confluent's registry
				newSchema := sr.Schema{
					Schema: `{"type":"record","name":"NewSchema","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				}
				result, err := cl.CreateSchema(context.Background(), subject, newSchema)
				if err != nil {
					return nil, fmt.Errorf("failed to register new schema: %v", err)
				}

				return result.Version, nil
			},
			wantResult: 3,
		},
		{
			name: "Version numbering - no reuse after non-latest version deletion",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, 3, 4, 5 with version 5 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema)
				r.SeedSchema(subject, 4, 4, userSchema)   // Reuse existing schema
				r.SeedSchema(subject, 5, 5, userSchemaV2) // Reuse existing schema
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Hard delete version 3 (not the latest)
				err := hardDelete(cl, subject, 3)
				if err != nil {
					return nil, fmt.Errorf("failed to delete version 3: %v", err)
				}

				// 2. Register a new schema - should get version 6, NOT version 3
				newSchema := sr.Schema{
					Schema: `{"type":"record","name":"NewSchema","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				}
				result, err := cl.CreateSchema(context.Background(), subject, newSchema)
				if err != nil {
					return nil, fmt.Errorf("failed to register new schema: %v", err)
				}

				return result.Version, nil
			},
			wantResult: 6, // Should skip version 3 and use version 6
		},
		{
			name: "Version numbering - no reuse after soft delete",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up versions 1, 2, 3 with version 3 being latest
				r.SeedSchema(subject, 1, 1, userSchema)
				r.SeedSchema(subject, 2, 2, userSchemaV2)
				r.SeedSchema(subject, 3, 3, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Soft delete version 3 (the latest)
				err := cl.DeleteSchema(context.Background(), subject, 3, sr.SoftDelete)
				if err != nil {
					return nil, fmt.Errorf("failed to soft delete version 3: %v", err)
				}

				// 2. Register a new schema - should get version 4, NOT version 3
				newSchema := sr.Schema{
					Schema: `{"type":"record","name":"NewSchema","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				}
				result, err := cl.CreateSchema(context.Background(), subject, newSchema)
				if err != nil {
					return nil, fmt.Errorf("failed to register new schema: %v", err)
				}

				return result.Version, nil
			},
			wantResult: 4, // Should skip version 3 and use version 4
		},
		{
			name: "Schema ID allocation - no reuse after hard delete",
			setup: func(t *testing.T, r *srfake.Registry) {
				// Set up schemas with IDs 1, 2, 3
				r.SeedSchema("subject-1", 1, 1, userSchema)
				r.SeedSchema("subject-2", 1, 2, userSchemaV2)
				r.SeedSchema("subject-3", 1, 3, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				// 1. Hard delete schema with ID 2
				err := hardDelete(cl, "subject-2", 1)
				if err != nil {
					return nil, fmt.Errorf("failed to delete schema with ID 2: %v", err)
				}

				// 2. Register a new schema - should get ID 4, NOT ID 2
				newSchema := sr.Schema{
					Schema: `{"type":"record","name":"NewSchema","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				}
				result, err := cl.CreateSchema(context.Background(), "new-subject", newSchema)
				if err != nil {
					return nil, fmt.Errorf("failed to register new schema: %v", err)
				}

				return result.ID, nil
			},
			wantResult: 4, // Should skip ID 2 and use ID 4
		},

		// --- Context Methods ---
		{
			name: "Contexts - list all",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 2, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.Contexts(context.Background())
			},
			wantResult: []string{".", ".myctx"},
		},
		{
			name: "Contexts - with prefix filter",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 2, productSchema)
				r.SeedSchema(":.other:topic-value", 1, 3, sr.Schema{
					Schema: `{"type":"record","name":"Other","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				})
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.Contexts(sr.WithParams(context.Background(), sr.ContextPrefix(".my")))
			},
			wantResult: []string{".myctx"},
		},
		{
			name: "DeleteContext - empty context",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return nil, cl.DeleteContext(context.Background(), ".myctx")
			},
		},
		{
			name: "DeleteContext - non-empty context",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return nil, cl.DeleteContext(context.Background(), ".myctx")
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusUnprocessableEntity},
		},
		{
			name: "Context Subjects - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				r.SeedSchema("plain-topic", 1, 2, productSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.Subjects(sr.InContext(context.Background(), ".myctx"))
			},
			wantResult: []string{":.myctx:topic-value"},
		},
		{
			name: "Context Subjects - empty context",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.Subjects(sr.InContext(context.Background(), ".myctx"))
			},
			wantResult: []string{},
		},
		{
			name: "Context SchemaByID - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SchemaByID(sr.InContext(context.Background(), ".myctx"), 1)
			},
			wantResult: userSchema,
		},
		{
			name: "Context SchemaByID - not in context",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SchemaByID(sr.InContext(context.Background(), ".myctx"), 1)
			},
			wantErr: &sr.ResponseError{StatusCode: http.StatusNotFound},
		},
		{
			name: "Context SubjectsByID - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SubjectsByID(sr.InContext(context.Background(), ".myctx"), 1)
			},
			wantResult: []string{":.myctx:topic-value"},
		},
		{
			name: "Context SchemaVersionsByID - found",
			setup: func(t *testing.T, r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				return cl.SchemaVersionsByID(sr.InContext(context.Background(), ".myctx"), 1)
			},
			wantResult: []sr.SubjectVersion{{Subject: ":.myctx:topic-value", Version: 1}},
		},
		{
			name: "CreateSchema with context - end-to-end",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				ctx := sr.InContext(context.Background(), ".myctx")
				return cl.CreateSchema(ctx, ":.myctx:topic-value", userSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: ":.myctx:topic-value",
				Version: 1,
				ID:      1,
				GUID:    "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd",
				Schema:  userSchema,
			},
		},
		{
			name: "CreateSchema with a subject in another context",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				ctx := sr.InContext(context.Background(), ".other")
				return cl.CreateSchema(ctx, ":.myctx:topic-value", userSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: ":.myctx:topic-value",
				Version: 1,
				ID:      1,
				GUID:    "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd",
				Schema:  userSchema,
			},
		},
		{
			name: "CreateSchema in a context named with colons",
			act: func(t *testing.T, cl *sr.Client) (any, error) {
				ctx := sr.InContext(context.Background(), ":.myctx:")
				return cl.CreateSchema(ctx, "topic-value", userSchema)
			},
			wantResult: sr.SubjectSchema{
				Subject: ":.myctx:topic-value",
				Version: 1,
				ID:      1,
				GUID:    "5e7f40ce-ba13-8394-ab4a-c4e82c0ededd",
				Schema:  userSchema,
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := srfake.New()
			t.Cleanup(reg.Close)
			cl, err := sr.NewClient(sr.URLs(reg.URL()))
			if err != nil {
				t.Fatalf("Failed to create sr.Client: %v", err)
			}

			if tc.setup != nil {
				tc.setup(t, reg)
			}

			gotResult, gotErr := tc.act(t, cl)

			if tc.wantErr != nil {
				if gotErr == nil {
					t.Fatalf("got nil error, want %v", tc.wantErr)
				}
			} else if gotErr != nil {
				t.Fatalf("act() returned unexpected error: %v", gotErr)
			}

			// Only compare results if no error was expected
			if tc.wantErr == nil {
				if !reflect.DeepEqual(gotResult, tc.wantResult) {
					t.Errorf("act() returned unexpected result:\ngot:  %#v\nwant: %#v", gotResult, tc.wantResult)
				}
			}
		})
	}
}

// TestRaceConditionRegisterSchema tests that RegisterSchema is safe from race conditions
// where referenced schemas could be deleted between validation and registration.
func TestRaceConditionRegisterSchema(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)

	cl, err := sr.NewClient(sr.URLs(reg.URL()))
	if err != nil {
		t.Fatalf("Failed to create sr.Client: %v", err)
	}

	// Set up a referenced schema
	refSchema := sr.Schema{
		Schema: `{"type":"record","name":"RefSchema","fields":[{"name":"id","type":"string"}]}`,
		Type:   sr.TypeAvro,
	}
	reg.SeedSchema("ref-subject", 1, 1, refSchema)

	// Create a schema that references the above schema
	referencingSchema := sr.Schema{
		Schema: `{"type":"record","name":"MainSchema","fields":[{"name":"id","type":"string"}]}`,
		Type:   sr.TypeAvro,
		References: []sr.SchemaReference{
			{Name: "ref", Subject: "ref-subject", Version: 1},
		},
	}

	// Test case 1: Normal registration should succeed
	id1, version1, err := reg.RegisterSchema("main-subject-1", referencingSchema)
	if err != nil {
		t.Fatalf("Normal registration failed: %v", err)
	}
	if id1 == 0 || version1 == 0 {
		t.Fatalf("Invalid registration result: id=%d, version=%d", id1, version1)
	}

	// Test case 2: Cannot delete referenced schema (should fail)
	// Try to delete the referenced schema - should fail because it's still referenced
	req, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/ref-subject/versions/1", http.NoBody)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Delete request failed: %v", err)
	}
	resp.Body.Close()

	// Delete should have failed with 422, as the schema is referenced
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Errorf("Expected delete to fail with 422, got status %d", resp.StatusCode)
	}

	// Delete the referencing schema first
	req2, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/main-subject-1/versions/1", http.NoBody)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("Delete referencing schema request failed: %v", err)
	}
	resp2.Body.Close()

	if resp2.StatusCode != http.StatusOK {
		t.Errorf("Expected deletion of referencing schema to succeed, got status %d", resp2.StatusCode)
	}

	// Now try to delete the referenced schema - should succeed
	req3, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/ref-subject/versions/1", http.NoBody)
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatalf("Delete referenced schema request failed: %v", err)
	}
	resp3.Body.Close()

	if resp3.StatusCode != http.StatusOK {
		t.Errorf("Expected deletion of referenced schema to succeed after references removed, got status %d", resp3.StatusCode)
	}

	// Now try to register another schema with the same reference - should fail
	_, err = cl.CreateSchema(t.Context(), "main-subject-2", referencingSchema)
	if err == nil {
		t.Fatalf("Registration should have failed after referenced schema was deleted")
	}
	respErr, ok := errors.AsType[*sr.ResponseError](err)
	if !ok {
		t.Fatalf("expected ResponseError, got %T", err)
	}
	if respErr.ErrorCode != 42201 || respErr.StatusCode != http.StatusUnprocessableEntity {
		t.Errorf("expected reference not found error (422, 42201), got (%d, %d)", respErr.StatusCode, respErr.ErrorCode)
	}

	// Test case 3: Verify the referenced schema was actually deleted
	_, exists := reg.GetSchema("ref-subject", 1)
	if exists {
		t.Error("Referenced schema should have been deleted")
	}

	// Verify the referencing schema was also deleted
	_, exists = reg.GetSchema("main-subject-1", 1)
	if exists {
		t.Error("Referencing schema should have been deleted")
	}

	t.Logf("Race condition test passed: reference validation prevents deletion of referenced schemas")
}

// TestReferencedByEndpoint tests the /referencedby endpoint functionality
func TestReferencedByEndpoint(t *testing.T) {
	reg := srfake.New()
	t.Cleanup(reg.Close)

	// Set up a base schema that will be referenced
	baseSchema := sr.Schema{
		Schema: `{"type":"record","name":"BaseSchema","fields":[{"name":"id","type":"string"}]}`,
		Type:   sr.TypeAvro,
	}
	reg.SeedSchema("base-schema", 1, 1, baseSchema)

	// Set up schemas that reference the base schema
	refSchema1 := sr.Schema{
		Schema: `{"type":"record","name":"RefSchema1","fields":[{"name":"id","type":"string"}]}`,
		Type:   sr.TypeAvro,
		References: []sr.SchemaReference{
			{Name: "base", Subject: "base-schema", Version: 1},
		},
	}
	reg.SeedSchema("ref-schema-1", 1, 2, refSchema1)

	refSchema2 := sr.Schema{
		Schema: `{"type":"record","name":"RefSchema2","fields":[{"name":"id","type":"string"}]}`,
		Type:   sr.TypeAvro,
		References: []sr.SchemaReference{
			{Name: "base", Subject: "base-schema", Version: 1},
		},
	}
	reg.SeedSchema("ref-schema-2", 1, 3, refSchema2)

	// Set up a schema that doesn't reference anything
	independentSchema := sr.Schema{
		Schema: `{"type":"record","name":"IndependentSchema","fields":[{"name":"id","type":"string"}]}`,
		Type:   sr.TypeAvro,
	}
	reg.SeedSchema("independent-schema", 1, 4, independentSchema)

	testCases := []struct {
		name       string
		path       string
		wantStatus int
		wantBody   string
	}{
		{
			name:       "Get referencedby for base schema - should return referencing schema IDs",
			path:       "/subjects/base-schema/versions/1/referencedby",
			wantStatus: http.StatusOK,
			wantBody:   `[2,3]`, // IDs of schemas that reference base-schema:1
		},
		{
			name:       "Get referencedby for schema with no references - should return empty array",
			path:       "/subjects/independent-schema/versions/1/referencedby",
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},
		{
			name:       "Get referencedby for non-existent subject - should return 404",
			path:       "/subjects/non-existent/versions/1/referencedby",
			wantStatus: http.StatusNotFound,
			wantBody:   "",
		},
		{
			name:       "Get referencedby for non-existent version - should return 404",
			path:       "/subjects/base-schema/versions/999/referencedby",
			wantStatus: http.StatusNotFound,
			wantBody:   "",
		},
		{
			name:       "Get referencedby using 'latest' version",
			path:       "/subjects/base-schema/versions/latest/referencedby",
			wantStatus: http.StatusOK,
			wantBody:   `[2,3]`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(http.MethodGet, reg.URL()+tc.path, http.NoBody)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				t.Errorf("got status %d, want %d", resp.StatusCode, tc.wantStatus)
			}

			if tc.wantBody != "" {
				body, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Fatalf("failed to read response body: %v", err)
				}

				if !jsonEqual(string(body), tc.wantBody) {
					t.Errorf("got body %s, want %s", string(body), tc.wantBody)
				}
			}
		})
	}
}

// TestDeletionWithReferences tests schema deletion behavior when schemas are referenced
func TestDeletionWithReferences(t *testing.T) {
	t.Run("Cannot delete schema that is still referenced", func(t *testing.T) {
		reg := srfake.New()
		t.Cleanup(reg.Close)

		// Set up a base schema that will be referenced
		baseSchema := sr.Schema{
			Schema: `{"type":"record","name":"BaseSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
		}
		reg.SeedSchema("base-schema", 1, 1, baseSchema)

		// Set up a schema that references the base schema
		refSchema := sr.Schema{
			Schema: `{"type":"record","name":"RefSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
			References: []sr.SchemaReference{
				{Name: "base", Subject: "base-schema", Version: 1},
			},
		}
		reg.SeedSchema("ref-schema", 1, 2, refSchema)

		// Should NOT be able to delete the referenced schema (Confluent behavior)
		req, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/base-schema/versions/1?permanent=true", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Delete request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("Expected deletion to fail with 422, got status %d", resp.StatusCode)
		}

		// Verify the referenced schema was NOT deleted
		_, exists := reg.GetSchema("base-schema", 1)
		if !exists {
			t.Error("Referenced schema should NOT have been deleted")
		}

		// Should be able to delete the referencing schema first
		req2, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/ref-schema/versions/1", http.NoBody)
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatalf("Delete referencing schema request failed: %v", err)
		}
		resp2.Body.Close()

		if resp2.StatusCode != http.StatusOK {
			t.Errorf("Expected deletion of referencing schema to succeed, got status %d", resp2.StatusCode)
		}

		// Now should be able to delete the referenced schema
		req3, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/base-schema/versions/1", http.NoBody)
		resp3, err := http.DefaultClient.Do(req3)
		if err != nil {
			t.Fatalf("Delete referenced schema request failed: %v", err)
		}
		resp3.Body.Close()

		if resp3.StatusCode != http.StatusOK {
			t.Errorf("Expected deletion of referenced schema to succeed after references removed, got status %d", resp3.StatusCode)
		}
	})

	t.Run("Cannot delete entire subject when it has referenced schemas", func(t *testing.T) {
		reg := srfake.New()
		t.Cleanup(reg.Close)

		// Set up schemas
		baseSchema := sr.Schema{
			Schema: `{"type":"record","name":"BaseSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
		}
		reg.SeedSchema("base-schema", 1, 1, baseSchema)

		refSchema := sr.Schema{
			Schema: `{"type":"record","name":"RefSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
			References: []sr.SchemaReference{
				{Name: "base", Subject: "base-schema", Version: 1},
			},
		}
		reg.SeedSchema("ref-schema", 1, 2, refSchema)

		// Should NOT be able to delete entire subject when it's referenced
		req, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/base-schema?permanent=true", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Delete subject request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("Expected subject deletion to fail with 422, got status %d", resp.StatusCode)
		}
	})

	t.Run("Cannot soft delete referenced schema", func(t *testing.T) {
		reg := srfake.New()
		t.Cleanup(reg.Close)

		// Set up schemas
		baseSchema := sr.Schema{
			Schema: `{"type":"record","name":"BaseSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
		}
		reg.SeedSchema("base-schema", 1, 1, baseSchema)

		refSchema := sr.Schema{
			Schema: `{"type":"record","name":"RefSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
			References: []sr.SchemaReference{
				{Name: "base", Subject: "base-schema", Version: 1},
			},
		}
		reg.SeedSchema("ref-schema", 1, 2, refSchema)

		// Should NOT be able to soft delete referenced schema either
		req, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/base-schema/versions/1", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Soft delete request failed: %v", err)
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("Expected soft deletion to fail with 422, got status %d", resp.StatusCode)
		}
	})

	t.Run("Can delete schema with no references", func(t *testing.T) {
		reg := srfake.New()
		t.Cleanup(reg.Close)

		// Set up a schema with no references
		independentSchema := sr.Schema{
			Schema: `{"type":"record","name":"IndependentSchema","fields":[{"name":"id","type":"string"}]}`,
			Type:   sr.TypeAvro,
		}
		reg.SeedSchema("independent-schema", 1, 1, independentSchema)

		// Should be able to delete schema with no references
		req, _ := http.NewRequest(http.MethodDelete, reg.URL()+"/subjects/independent-schema/versions/1", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Delete request failed: %v", err)
		}
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("Expected deletion to succeed, got status %d", resp.StatusCode)
		}

		// Verify the schema was deleted
		_, exists := reg.GetSchema("independent-schema", 1)
		if exists {
			t.Error("Schema should have been deleted")
		}
	})
}

func TestContextHandlers(t *testing.T) {
	del := func(r *srfake.Registry, path string) {
		req, _ := http.NewRequest(http.MethodDelete, r.URL()+path, http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("setup failed: DELETE %s: %v", path, err)
		}
		resp.Body.Close()
	}

	// The order subject of .myctx references the product subject without a
	// context.
	withOrder := func(r *srfake.Registry) {
		r.SeedSchema(":.myctx:product", 1, 1, productSchema)
		r.RegisterSchema(":.myctx:order", sr.Schema{
			Schema:     `{"type":"record","name":"Order","fields":[{"name":"p","type":"Product"}]}`,
			References: []sr.SchemaReference{{Name: "Product", Subject: "product", Version: 1}},
		})
	}

	testCases := []struct {
		name       string
		method     string
		path       string
		body       string
		setup      func(*srfake.Registry)
		wantStatus int
		wantBody   string
	}{
		// GET /contexts
		{
			name:   "GET /contexts - no subjects returns default context only",
			method: "GET",
			path:   "/contexts",
			setup: func(r *srfake.Registry) {
				// no setup needed
			},
			wantStatus: http.StatusOK,
			wantBody:   `["."]`,
		},
		{
			name:   "GET /contexts - plain + contexted subjects",
			method: "GET",
			path:   "/contexts",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 2, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[".", ".myctx"]`,
		},
		{
			name:   "GET /contexts - soft-deleted contexted subject is still listed",
			method: "GET",
			path:   "/contexts",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 2, productSchema)
				del(r, "/subjects/:.myctx:topic-value")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[".", ".myctx"]`,
		},
		{
			name:   "GET /contexts - context of hard-deleted subjects is still listed",
			method: "GET",
			path:   "/contexts",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				del(r, "/subjects/:.myctx:topic-value")
				del(r, "/subjects/:.myctx:topic-value?permanent=true")
			},
			wantStatus: http.StatusOK,
			wantBody:   `[".", ".myctx"]`,
		},
		{
			name:   "GET /contexts - DELETE /contexts removes the context",
			method: "GET",
			path:   "/contexts",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				del(r, "/subjects/:.myctx:topic-value")
				del(r, "/subjects/:.myctx:topic-value?permanent=true")
				del(r, "/contexts/.myctx")
			},
			wantStatus: http.StatusOK,
			wantBody:   `["."]`,
		},

		// A subject without a context in every other context
		{
			name:       "GET /subjects/{s}/versions/{v} - subject of another context answers",
			method:     "GET",
			path:       "/subjects/topic-value/versions/1",
			setup:      func(r *srfake.Registry) { r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:       "POST /subjects/{s} - subject of another context answers",
			method:     "POST",
			path:       "/subjects/topic-value",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup:      func(r *srfake.Registry) { r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:       "GET /subjects/{s}/versions/{v}/referencedby - subject of another context answers",
			method:     "GET",
			path:       "/subjects/product/versions/1/referencedby",
			setup:      withOrder,
			wantStatus: http.StatusOK,
			wantBody:   `[2]`,
		},

		// subjectPrefix
		{
			name:   "GET /contexts/.myctx/subjects?subjectPrefix={p} - prefix within the context",
			method: "GET",
			path:   "/contexts/.myctx/subjects?subjectPrefix=topic",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				r.SeedSchema(":.myctx:other-value", 1, 2, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[":.myctx:topic-value"]`,
		},
		{
			name:   "GET /subjects?subjectPrefix= - empty prefix is the default context",
			method: "GET",
			path:   "/subjects?subjectPrefix=",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `["plain-topic"]`,
		},
		{
			name:   "GET /subjects?subjectPrefix=:*:{p} - prefix in every context",
			method: "GET",
			path:   "/subjects?subjectPrefix=:*:topic",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("topic-a", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-b", 1, 1, userSchema)
				r.SeedSchema("other", 1, 2, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[":.myctx:topic-b", "topic-a"]`,
		},
		{
			name:   "GET /schemas - default context only",
			method: "GET",
			path:   "/schemas",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 1, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"plain-topic","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}]`,
		},
		{
			name:   "GET /contexts - contextPrefix filter",
			method: "GET",
			path:   "/contexts?contextPrefix=.my",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 2, productSchema)
				r.SeedSchema(":.other:topic-value", 1, 3, sr.Schema{
					Schema: `{"type":"record","name":"Other","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `[".myctx"]`,
		},
		{
			name:   "GET /contexts - offset and limit",
			method: "GET",
			path:   "/contexts?offset=1&limit=1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.a:topic", 1, 2, productSchema)
				r.SeedSchema(":.b:topic", 1, 3, sr.Schema{
					Schema: `{"type":"record","name":"B","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `[".a"]`, // sorted: [".", ".a", ".b"], offset=1 limit=1 -> [".a"]
		},
		{
			name:       "GET /contexts - limit 0 lists every context",
			method:     "GET",
			path:       "/contexts?limit=0",
			setup:      func(r *srfake.Registry) { r.SeedSchema(":.a:topic", 1, 1, productSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `[".", ".a"]`,
		},

		// DELETE /contexts/{context}
		{
			name:   "DELETE /contexts/.myctx - empty context returns 204",
			method: "DELETE",
			path:   "/contexts/.myctx",
			setup: func(r *srfake.Registry) {
				// No subjects in .myctx context
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			wantStatus: http.StatusNoContent,
		},
		{
			name:   "DELETE /contexts/.myctx - non-empty context returns error",
			method: "DELETE",
			path:   "/contexts/.myctx",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42211, "message": "The specified context ':.myctx:' is not empty."}`,
		},

		// GET /contexts/{context}/schemas/ids/{id}
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id} - schema in context",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id} - schema not in context returns 404",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1",
			setup: func(r *srfake.Registry) {
				// Schema is in default context, not .myctx
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id} - same ID in the default context",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, productSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id} - soft-deleted schema",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/:.myctx:topic-value/versions/1", http.NoBody)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatalf("setup failed: could not delete version: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "GET /schemas/ids/{id} - ID only in .myctx returns 404",
			method: "GET",
			path:   "/schemas/ids/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "GET /schemas/ids/{id}?subject=:.myctx:{s} - looks the ID up in .myctx",
			method: "GET",
			path:   "/schemas/ids/1?subject=:.myctx:topic-value",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("topic-value", productSchema)
				r.RegisterSchema(":.myctx:topic-value", userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id}?subject={s} - adds .myctx to the subject",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1?subject=topic-value",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("topic-value", productSchema)
				r.RegisterSchema(":.myctx:topic-value", userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},

		// GET /contexts/{context}/schemas/ids/{id}/versions
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id}/versions - versions in context",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1/versions",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":":.myctx:topic-value","version":1}]`,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id}/versions - no versions in context returns 404",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1/versions",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "GET /schemas/ids/{id}/versions - versions in the default context only",
			method: "GET",
			path:   "/schemas/ids/1/versions",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("plain-topic", userSchema)
				r.RegisterSchema(":.myctx:topic-value", userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[{"subject":"plain-topic","version":1}]`,
		},

		// GET /contexts/{context}/schemas/ids/{id}/subjects
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id}/subjects - subjects in context",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[":.myctx:topic-value"]`,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id}/subjects - no subjects in context returns 404",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			wantStatus: http.StatusNotFound,
		},
		{
			name:   "GET /schemas/ids/{id}/subjects - subjects in the default context only",
			method: "GET",
			path:   "/schemas/ids/1/subjects",
			setup: func(r *srfake.Registry) {
				r.RegisterSchema("plain-topic", userSchema)
				r.RegisterSchema(":.myctx:topic-value", userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `["plain-topic"]`,
		},

		// GET /contexts/{context}/subjects
		{
			name:   "GET /contexts/.myctx/subjects - subjects in context",
			method: "GET",
			path:   "/contexts/.myctx/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				r.SeedSchema(":.myctx:other-topic", 1, 2, productSchema)
				r.SeedSchema("plain-topic", 1, 3, sr.Schema{
					Schema: `{"type":"record","name":"Plain","fields":[{"name":"id","type":"string"}]}`,
					Type:   sr.TypeAvro,
				})
			},
			wantStatus: http.StatusOK,
			wantBody:   `[":.myctx:other-topic", ":.myctx:topic-value"]`,
		},
		{
			name:   "GET /contexts/.myctx/subjects - no subjects in context returns empty array",
			method: "GET",
			path:   "/contexts/.myctx/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[]`,
		},

		// Context-prefixed operations (via middleware stripping)
		{
			name:       "POST /contexts/.myctx/subjects/{s}/versions - register schema in context",
			method:     "POST",
			path:       "/contexts/.myctx/subjects/:.myctx:topic-value/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup:      func(r *srfake.Registry) {},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "POST /contexts/.myctx/subjects/{s}/versions - IDs separate from the default context",
			method: "POST",
			path:   "/contexts/.myctx/subjects/:.myctx:topic-value/versions",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, productSchema)
				r.SeedSchema("plain-topic", 2, 2, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "GET /contexts/.myctx/subjects/{s}/versions - list versions in context",
			method: "GET",
			path:   "/contexts/.myctx/subjects/:.myctx:topic-value/versions",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 2, 2, userSchemaV2)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1, 2]`,
		},
		{
			name:   "GET /contexts/.myctx/subjects/{s}/versions/{v} - get version in context",
			method: "GET",
			path:   "/contexts/.myctx/subjects/:.myctx:topic-value/versions/1",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"subject":":.myctx:topic-value","version":1,"id":1,"guid":"5e7f40ce-ba13-8394-ab4a-c4e82c0ededd","schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
		},
		{
			name:   "DELETE /contexts/.myctx/subjects/{s} - delete subject in context",
			method: "DELETE",
			path:   "/contexts/.myctx/subjects/:.myctx:topic-value",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[1]`,
		},
		{
			name:       "GET /contexts/.myctx/config - context without a level returns 40408",
			method:     "GET",
			path:       "/contexts/.myctx/config",
			setup:      func(r *srfake.Registry) {},
			wantStatus: http.StatusNotFound,
			wantBody:   `{"error_code": 40408, "message": "Subject ':.myctx:' does not have subject-level compatibility configured"}`,
		},
		{
			name:   "GET /contexts/.myctx/schemas/ids/{id}/schema - get raw schema by ID in context",
			method: "GET",
			path:   "/contexts/.myctx/schemas/ids/1/schema",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"`,
		},

		// Subjects in context paths
		{
			name:   "POST /contexts/.myctx/subjects/{s}/versions - subject without a context goes into .myctx",
			method: "POST",
			path:   "/contexts/.myctx/subjects/topic-value/versions",
			body:   `{"schema":"{\"type\":\"record\",\"name\":\"User\",\"fields\":[{\"name\":\"id\",\"type\":\"string\"},{\"name\":\"name\",\"type\":\"string\"}]}"}`,
			setup: func(r *srfake.Registry) {
				r.SeedSchema("topic-value", 1, 1, productSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 1}`,
		},
		{
			name:   "GET /contexts/.myctx/mode/{s} - subject without a context is in .myctx",
			method: "GET",
			path:   "/contexts/.myctx/mode/topic-value",
			setup: func(r *srfake.Registry) {
				r.SetMode(":.myctx:topic-value", sr.ModeReadOnly)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"mode": "READONLY"}`,
		},
		{
			name:   "GET /contexts/.myctx/config - the context is the subject",
			method: "GET",
			path:   "/contexts/.myctx/config",
			setup: func(r *srfake.Registry) {
				r.SetCompat(":.myctx:", sr.CompatFull)
			},
			wantStatus: http.StatusOK,
			wantBody:   `{"compatibilityLevel": "FULL"}`,
		},

		// Context names
		{
			name:   "GET /contexts/myctx/subjects - name without a leading dot",
			method: "GET",
			path:   "/contexts/myctx/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `[":.myctx:topic-value"]`,
		},
		{
			name:   "GET /contexts/:.:/subjects - the default context",
			method: "GET",
			path:   "/contexts/:.:/subjects",
			setup: func(r *srfake.Registry) {
				r.SeedSchema("plain-topic", 1, 1, userSchema)
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusOK,
			wantBody:   `["plain-topic"]`,
		},
		{
			name:       "GET /contexts/a:b/subjects - colon inside the name returns 400",
			method:     "GET",
			path:       "/contexts/a:b/subjects",
			wantStatus: http.StatusBadRequest,
			wantBody:   `{"error_code": 400, "message": "Context name 'a:b' cannot contain a colon"}`,
		},
		{
			name:   "DELETE /contexts/.myctx - soft-deleted subject keeps the context",
			method: "DELETE",
			path:   "/contexts/.myctx",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
				req, _ := http.NewRequest(http.MethodDelete, r.URL()+"/subjects/:.myctx:topic-value", http.NoBody)
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatalf("setup failed: could not delete subject: %v", err)
				}
				resp.Body.Close()
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42211, "message": "The specified context ':.myctx:' is not empty."}`,
		},
		{
			name:   "DELETE /contexts/myctx - name without a leading dot",
			method: "DELETE",
			path:   "/contexts/myctx",
			setup: func(r *srfake.Registry) {
				r.SeedSchema(":.myctx:topic-value", 1, 1, userSchema)
			},
			wantStatus: http.StatusUnprocessableEntity,
			wantBody:   `{"error_code": 42211, "message": "The specified context ':.myctx:' is not empty."}`,
		},

		// References without a context in a context
		{
			name:       "POST /subjects/:.myctx:{s}/versions - reference resolves in .myctx",
			method:     "POST",
			path:       "/subjects/:.myctx:order/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"Order\",\"fields\":[{\"name\":\"p\",\"type\":\"Product\"}]}","references":[{"name":"Product","subject":"product","version":1}]}`,
			setup:      func(r *srfake.Registry) { r.SeedSchema(":.myctx:product", 1, 1, productSchema) },
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 2}`,
		},
		{
			name:       "GET /subjects/:.myctx:{s}/versions/{v}/referencedby - reference in .myctx",
			method:     "GET",
			path:       "/subjects/:.myctx:product/versions/1/referencedby",
			setup:      withOrder,
			wantStatus: http.StatusOK,
			wantBody:   `[2]`,
		},
		{
			name:       "DELETE /subjects/:.myctx:{s}/versions/{v} - referenced in .myctx",
			method:     "DELETE",
			path:       "/subjects/:.myctx:product/versions/1",
			setup:      withOrder,
			wantStatus: http.StatusUnprocessableEntity,
		},
		{
			name:       "POST /subjects/:.myctx:{s}/versions - reference to a schema that references an older version in .myctx",
			method:     "POST",
			path:       "/subjects/:.myctx:product/versions",
			body:       `{"schema":"{\"type\":\"record\",\"name\":\"Product\",\"fields\":[{\"name\":\"o\",\"type\":\"Order\"}]}","references":[{"name":"Order","subject":"order","version":1}]}`,
			setup:      withOrder,
			wantStatus: http.StatusOK,
			wantBody:   `{"id": 3}`,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg := srfake.New()
			t.Cleanup(reg.Close)
			client := &http.Client{}

			if tc.setup != nil {
				tc.setup(reg)
			}

			var reqBody io.Reader = http.NoBody
			if tc.body != "" {
				reqBody = strings.NewReader(tc.body)
			}
			req, err := http.NewRequest(tc.method, reg.URL()+tc.path, reqBody)
			if err != nil {
				t.Fatalf("Failed to create request: %v", err)
			}
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/vnd.schemaregistry.v1+json")
			}

			resp, err := client.Do(req)
			if err != nil {
				t.Fatalf("Failed to execute request: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tc.wantStatus {
				bodyBytes, _ := io.ReadAll(resp.Body)
				t.Errorf("got status %d, want %d\nbody: %s", resp.StatusCode, tc.wantStatus, string(bodyBytes))
				return
			}

			if tc.wantBody != "" {
				bodyBytes, _ := io.ReadAll(resp.Body)
				if !jsonEqual(string(bodyBytes), tc.wantBody) {
					t.Errorf("body mismatch:\ngot:  %s\nwant: %s", string(bodyBytes), tc.wantBody)
				}
			}
		})
	}
}

// jsonEqual compares two JSON strings for semantic equality, ignoring
// whitespace and key order.
func jsonEqual(a, b string) bool {
	var j1, j2 any
	if err := json.Unmarshal([]byte(a), &j1); err != nil {
		var j2Err error
		// If a is not json, check if b is also not json.
		if j2Err = json.Unmarshal([]byte(b), &j2); j2Err != nil {
			// Both are not json, compare as plain text.
			return strings.TrimSpace(a) == strings.TrimSpace(b)
		}
		// a is not json but b is, they are not equal.
		return false
	}
	// a is json, b must also be json.
	if err := json.Unmarshal([]byte(b), &j2); err != nil {
		return false
	}
	return reflect.DeepEqual(j1, j2)
}

// TestErrorHandling verifies that the mock registry returns proper sr.ResponseError objects
// that clients can use for error checking.
func TestErrorHandling(t *testing.T) {
	registry := srfake.New()
	t.Cleanup(registry.Close)

	cl, err := sr.NewClient(sr.URLs(registry.URL()))
	if err != nil {
		t.Fatalf("Failed to create sr.Client: %v", err)
	}

	// Test case 1: Subject not found error
	t.Run("subject not found error", func(t *testing.T) {
		registry.Reset()

		// Create and soft-delete a subject
		registry.SeedSchema("test", 1, 1, sr.Schema{
			Schema: `{"type": "string"}`,
			Type:   sr.TypeAvro,
		})

		// Soft-delete the subject by making an HTTP request
		req, _ := http.NewRequest(http.MethodDelete, registry.URL()+"/subjects/test", http.NoBody)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("failed to delete subject: %v", err)
		}
		resp.Body.Close()

		// Now list the versions of the soft-deleted subject using the client
		_, err = cl.SubjectVersions(t.Context(), "test")

		if err == nil {
			t.Fatalf("expected error, got nil")
		}

		// Test errors.AsType with ResponseError (the client-facing error type)
		if respErr, ok := errors.AsType[*sr.ResponseError](err); !ok {
			t.Errorf("errors.AsType failed: expected ResponseError, got %T", err)
		} else {
			if respErr.StatusCode != http.StatusNotFound {
				t.Errorf("expected HTTP status %d, got %d", http.StatusNotFound, respErr.StatusCode)
			}
			if respErr.ErrorCode != 40401 {
				t.Errorf("expected SR error code %d, got %d", 40401, respErr.ErrorCode)
			}
		}

		// Test that the error message is meaningful
		if err.Error() == "" {
			t.Error("error message should not be empty")
		}
	})

	// Test case 2: Invalid schema error
	t.Run("invalid schema error", func(t *testing.T) {
		registry.Reset()

		// Try to register an invalid schema using the client
		_, err := cl.CreateSchema(t.Context(), "test", sr.Schema{
			Schema: `invalid json`,
			Type:   sr.TypeAvro,
		})

		if err == nil {
			t.Fatalf("expected error, got nil")
		}

		// Test errors.AsType with ResponseError (the client-facing error type)
		if respErr, ok := errors.AsType[*sr.ResponseError](err); !ok {
			t.Errorf("errors.AsType failed: expected ResponseError, got %T", err)
		} else {
			if respErr.StatusCode != http.StatusUnprocessableEntity {
				t.Errorf("expected HTTP status %d, got %d", http.StatusUnprocessableEntity, respErr.StatusCode)
			}
			if respErr.ErrorCode != 42201 {
				t.Errorf("expected SR error code %d, got %d", 42201, respErr.ErrorCode)
			}
		}

		// Test that the error message is meaningful
		if err.Error() == "" {
			t.Error("error message should not be empty")
		}
	})
}
