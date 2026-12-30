package sr

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// This file is an implementation of:
//
//     https://docs.confluent.io/platform/current/schema-registry/develop/api.html
//

type (
	// SchemaReference is a way for one schema to reference another. The
	// details for how referencing is done are type specific; for example,
	// JSON objects that use the key "$ref" can refer to another schema via
	// URL. For more details on references, see the following link:
	//
	//	https://docs.confluent.io/platform/current/schema-registry/serdes-develop/index.html#schema-references
	//	https://docs.confluent.io/platform/current/schema-registry/develop/api.html
	SchemaReference struct {
		Name    string `json:"name"`
		Subject string `json:"subject"`
		Version int    `json:"version"`
	}

	// SchemaMetadata is arbitrary information about the schema or its
	// constituent parts, such as whether a field contains sensitive
	// information or who created a data contract.
	SchemaMetadata struct {
		Tags       map[string][]string `json:"tags,omitempty"`
		Properties map[string]string   `json:"properties,omitempty"`
		Sensitive  []string            `json:"sensitive,omitempty"`
	}

	// SchemaRule specifies integrity constraints or data policies in a
	// data contract. These data rules or policies can enforce that a field
	// that contains sensitive information must be encrypted, or that a
	// message containing an invalid age must be sent to a dead letter
	// queue
	//
	//	https://docs.confluent.io/platform/current/schema-registry/fundamentals/data-contracts.html#rules
	SchemaRule struct {
		Name      string            `json:"name"`                // Name is a user-defined name to reference the rule.
		Doc       string            `json:"doc,omitempty"`       // Doc is an optional description of the rule.
		Kind      SchemaRuleKind    `json:"kind"`                // Kind is the type of rule.
		Mode      SchemaRuleMode    `json:"mode"`                // Mode is the mode of the rule.
		Type      string            `json:"type"`                // Type is the type of rule, which invokes a specific rule executor, such as Google Common Expression Language (CEL) or JSONata.
		Tags      []string          `json:"tags"`                // Tags to which this rule applies.
		Params    map[string]string `json:"params,omitempty"`    // Optional params for the rule.
		Expr      string            `json:"expr"`                // Expr is the rule expression.
		OnSuccess string            `json:"onSuccess,omitempty"` // OnSuccess is an optional action to execute if the rule succeeds, otherwise the built-in action type NONE is used. For UPDOWN and WRITEREAD rules, one can specify two actions separated by commas, such as "NONE,ERROR" for a WRITEREAD rule. In this case NONE applies to WRITE and ERROR applies to READ
		OnFailure string            `json:"onFailure,omitempty"` // OnFailure is an optional action to execute if the rule fails, otherwise the built-in action type NONE is used. See OnSuccess for more details.
		Disabled  bool              `json:"disabled,omitempty"`  // Disabled specifies whether the rule is disabled.
	}

	// SchemaRuleSet groups migration rules, domain validation rules, and
	// encoding rules.
	SchemaRuleSet struct {
		MigrationRules []SchemaRule `json:"migrationRules,omitempty"`
		DomainRules    []SchemaRule `json:"domainRules,omitempty"`
		EncodingRules  []SchemaRule `json:"encodingRules,omitempty"` // EncodingRules apply to the encoded payload, such as to encrypt all of it. Introduced in Confluent Platform 8.0.1.
		EnableAt       string       `json:"enableAt,omitempty"`      // EnableAt is where the rules run: ALL, CLIENT, GATEWAY, SERVER, or NONE. Requires Confluent Platform 8.0.6+, 8.1.4+, or 8.2.2+.
	}

	// Schema is the object form of a schema for the HTTP API.
	Schema struct {
		// Schema is the actual unescaped text of a schema.
		Schema string `json:"schema"`

		// Type is the type of a schema. The default type is avro.
		Type SchemaType `json:"schemaType,omitempty"`

		// References declares other schemas this schema references. See the
		// docs on SchemaReference for more details.
		References []SchemaReference `json:"references,omitempty"`

		// SchemaMetadata is arbitrary information about the schema.
		SchemaMetadata *SchemaMetadata `json:"metadata,omitempty"`

		// SchemaRuleSet is a set of rules that govern the schema.
		SchemaRuleSet *SchemaRuleSet `json:"ruleSet,omitempty"`
	}

	// SubjectSchema pairs the subject, global identifier, and version of a
	// schema with the schema itself.
	SubjectSchema struct {
		// Subject is the subject for this schema. This usually corresponds to
		// a Kafka topic, and whether this is for a key or value. For example,
		// "foo-key" would be the subject for the foo topic for serializing the
		// key field of a record.
		Subject string `json:"subject,omitempty"`

		// Version is the version of this subject.
		Version int `json:"version,omitempty"`

		// ID is the unique numeric identifier of the schema.
		ID int `json:"id,omitempty"`

		// GUID is the globally unique string identifier of the schema,
		// carried in the Kafka record header rather than the payload
		// prefix. Introduced in Confluent Platform 8.x.
		GUID string `json:"guid,omitempty"`

		// SchemaTags are the tags on the records and fields of this
		// schema. The registry returns these from SchemaByVersion if you
		// use [RawParams] to set "findTags" to the tags to find, or to
		// "*" for all tags.
		SchemaTags []SchemaTags `json:"schemaTags,omitempty"`

		Schema
	}

	// SchemaTags are the tags on one record or field of a schema.
	SchemaTags struct {
		Entity SchemaEntity `json:"schemaEntity"`
		Tags   []string     `json:"tags"`
	}

	// SchemaEntity is a record or field in a schema.
	SchemaEntity struct {
		Path string `json:"entityPath"` // Path is the path to the record or field in the schema.
		Type string `json:"entityType"` // Type is "sr_record" or "sr_field".
	}
)

// SupportedTypes returns the schema types that are supported in the schema
// registry.
func (cl *Client) SupportedTypes(ctx context.Context) ([]SchemaType, error) {
	// GET /schemas/types
	var types []SchemaType
	defer func() { sort.Slice(types, func(i, j int) bool { return types[i] < types[j] }) }()
	err := cl.get(ctx, "/schemas/types", &types)
	return types, err
}

// CommSubjectSchemas splits l and r into three sets: what is unique in l, what
// is unique in r, and what is common in both. Duplicates in either slice are
// eliminated.
func CommSubjectSchemas(l, r []SubjectSchema) (luniq, runiq, common []SubjectSchema) {
	type svid struct {
		s  string
		v  int
		id int
		g  string
	}
	m := make(map[svid]SubjectSchema)

	for _, sl := range l {
		m[svid{
			sl.Subject,
			sl.Version,
			sl.ID,
			sl.GUID,
		}] = sl
	}
	// Matching a schema in r deletes it from m, so without tracking what
	// we have seen, a repeat in r of a common schema would no longer be
	// found in m and would be returned as unique to r.
	rseen := make(map[svid]struct{})
	for _, sr := range r {
		k := svid{
			sr.Subject,
			sr.Version,
			sr.ID,
			sr.GUID,
		}
		if _, dup := rseen[k]; dup {
			continue
		}
		rseen[k] = struct{}{}
		switch _, exists := m[k]; exists {
		case false:
			runiq = append(runiq, sr)
		case true:
			common = append(common, sr)
		}
		delete(m, k)
	}
	for _, v := range m {
		luniq = append(luniq, v)
	}

	for _, s := range [][]SubjectSchema{
		luniq,
		runiq,
		common,
	} {
		sort.Slice(s, func(i, j int) bool {
			l, r := s[i], s[j]
			return l.Subject < r.Subject ||
				l.Subject == r.Subject && l.Version > r.Version ||
				l.Subject == r.Subject && l.Version == r.Version && l.ID < r.ID ||
				l.Subject == r.Subject && l.Version == r.Version && l.ID == r.ID && l.GUID < r.GUID
		})
	}

	return luniq, runiq, common
}

// Contexts returns the schema registry contexts available in the schema registry.
//
// This supports params [ContextPrefix], [Offset], and [Limit].
func (cl *Client) Contexts(ctx context.Context) ([]string, error) {
	// GET /contexts
	var contexts []string
	err := cl.get(ctx, "/contexts", &contexts)
	return contexts, err
}

// DeleteContext deletes a schema registry context from the schema registry.
func (cl *Client) DeleteContext(ctx context.Context, srContext string) error {
	// DELETE /contexts/{context}
	return cl.delete(ctx, fmt.Sprintf("/contexts/%s", url.PathEscape(srContext)), nil)
}

// Subjects returns subjects available in the registry.
//
// This supports params [SubjectPrefix], [ShowDeleted], and [DeletedOnly].
func (cl *Client) Subjects(ctx context.Context) ([]string, error) {
	// GET /subjects
	var subjects []string
	err := cl.get(ctx, "/subjects", &subjects)
	return subjects, err
}

// SchemaByID returns the schema for a given schema ID.
//
// This supports params [Subject], [Format], and [FetchMaxID].
func (cl *Client) SchemaByID(ctx context.Context, id int) (Schema, error) {
	// GET /schemas/ids/{id}
	var s Schema
	err := cl.get(ctx, fmt.Sprintf("/schemas/ids/%d", id), &s)
	return s, err
}

// SchemaByGUID returns the schema for a given schema GUID.
func (cl *Client) SchemaByGUID(ctx context.Context, guid string) (SubjectSchema, error) {
	// GET /schemas/guids/{guid}
	var s SubjectSchema
	err := cl.get(ctx, fmt.Sprintf("/schemas/guids/%s", url.PathEscape(guid)), &s)
	return s, err
}

// ContextID is a (context, schema ID) pair. A schema GUID is globally unique,
// but the numeric schema ID it maps to is scoped to a context; this pairs the
// two.
type ContextID struct {
	// Context is the schema registry context the ID belongs to.
	Context string `json:"context"`
	// ID is the numeric schema identifier within the context.
	ID int `json:"id"`
}

// SchemaIDsByGUID returns the context/ID pairs that the given schema GUID
// resolves to.
func (cl *Client) SchemaIDsByGUID(ctx context.Context, guid string) ([]ContextID, error) {
	// GET /schemas/guids/{guid}/ids
	var ids []ContextID
	err := cl.get(ctx, fmt.Sprintf("/schemas/guids/%s/ids", url.PathEscape(guid)), &ids)
	return ids, err
}

// SchemaTextByID returns the actual text of a schema.
//
// For example, if the schema for an ID is
//
//	"{\"type\":\"boolean\"}"
//
// this will return
//
//	{"type":"boolean"}
//
// This supports params [Subject], [Format].
func (cl *Client) SchemaTextByID(ctx context.Context, id int) (string, error) {
	// GET /schemas/ids/{id}/schema
	var s []byte
	if err := cl.get(ctx, fmt.Sprintf("/schemas/ids/%d/schema", id), &s); err != nil {
		return "", err
	}
	return string(s), nil
}

// SubjectsByID returns the subjects associated with a schema ID.
//
// This supports params [Subject] and [ShowDeleted].
func (cl *Client) SubjectsByID(ctx context.Context, id int) ([]string, error) {
	// GET /schemas/ids/{id}/subjects
	var subjects []string
	err := cl.get(ctx, fmt.Sprintf("/schemas/ids/%d/subjects", id), &subjects)
	return subjects, err
}

// SubjectVersion is a subject version pair.
type SubjectVersion struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
}

// SchemaVersionsByID returns all subject versions associated with a schema ID.
//
// This supports params [Subject] and [ShowDeleted].
func (cl *Client) SchemaVersionsByID(ctx context.Context, id int) ([]SubjectVersion, error) {
	// GET /schemas/ids/{id}/versions
	var versions []SubjectVersion
	err := cl.get(ctx, fmt.Sprintf("/schemas/ids/%d/versions", id), &versions)
	return versions, err
}

func pathSubject(subject string) string            { return fmt.Sprintf("/subjects/%s", url.PathEscape(subject)) }
func pathSubjectWithVersion(subject string) string { return pathSubject(subject) + "/versions" }
func pathSubjectVersion(subject string, version int) string {
	if version == -1 {
		return pathSubjectWithVersion(subject) + "/latest"
	}
	return fmt.Sprintf("%s/%d", pathSubjectWithVersion(subject), version)
}

func pathConfig(subject string) string {
	if subject == "" {
		return "/config"
	}
	return fmt.Sprintf("/config/%s", url.PathEscape(subject))
}

func pathMode(subject string) string {
	if subject == "" {
		return "/mode"
	}
	return fmt.Sprintf("/mode/%s", url.PathEscape(subject))
}

// SubjectVersions returns all versions for a given subject.
//
// This supports params [ShowDeleted] and [DeletedOnly].
func (cl *Client) SubjectVersions(ctx context.Context, subject string) ([]int, error) {
	// GET /subjects/{subject}/versions
	var versions []int
	err := cl.get(ctx, pathSubjectWithVersion(subject), &versions)
	return versions, err
}

// SchemaByVersion returns the schema for a given subject and version. You can
// use -1 as the version to return the latest schema.
//
// This supports param [ShowDeleted].
func (cl *Client) SchemaByVersion(ctx context.Context, subject string, version int) (SubjectSchema, error) {
	// GET /subjects/{subject}/versions/{version}
	var ss SubjectSchema
	path := pathSubjectVersion(subject, version)
	err := cl.get(ctx, path, &ss)
	return ss, err
}

// SchemaTextByVersion returns the actual text of a schema, by subject and
// version. You can use -1 as the version to return the latest schema.
//
// For example, if the schema for an ID is
//
//	"{\"type\":\"boolean\"}"
//
// this will return
//
//	{"type":"boolean"}
//
// This supports param [ShowDeleted].
func (cl *Client) SchemaTextByVersion(ctx context.Context, subject string, version int) (string, error) {
	// GET /subjects/{subject}/versions/{version}/schema
	var s []byte
	path := pathSubjectVersion(subject, version) + "/schema"
	if err := cl.get(ctx, path, &s); err != nil {
		return "", err
	}
	return string(s), nil
}

// AllSchemas returns all schemas for all subjects.
//
// This supports params [SubjectPrefix], [ShowDeleted], and [LatestOnly].
// Confluent's registry returns at most 1000 schemas per request by default, so
// this requests pages until there are no more. If you pass [Offset] or [Limit],
// this makes one request with them.
//
// Note that if a schema is deleted while AllSchemas requests pages, a different
// schema can be missed.
func (cl *Client) AllSchemas(ctx context.Context) ([]SubjectSchema, error) {
	// GET /schemas => []SubjectSchema
	type key struct {
		subject string
		version int
	}
	return getPaged(ctx, cl, "/schemas", func(s SubjectSchema) key { return key{s.Subject, s.Version} })
}

// getPaged returns every item of a listing, or makes one request if you passed
// an offset or a limit. The key identifies an item. A registry can have any
// page size, or, as Karapace does, ignore paging and answer every request with
// every item, so we stop at the first page with no new item.
func getPaged[T any, K comparable](ctx context.Context, cl *Client, path string, key func(T) K) ([]T, error) {
	all := []T{}
	if p := cl.params(ctx); p.offset > 0 || p.limit > 0 || p.rawParams.Has("offset") || p.rawParams.Has("limit") {
		err := cl.get(ctx, path, &all)
		return all, err
	}
	seen := make(map[K]bool)
	for offset := 0; ; {
		var page []T
		if err := cl.get(WithParams(ctx, Offset(offset)), path, &page); err != nil {
			return nil, err
		}
		offset += len(page)
		page = slices.DeleteFunc(page, func(item T) bool { return seen[key(item)] })
		if len(page) == 0 {
			return all, nil
		}
		for _, item := range page {
			seen[key(item)] = true
		}
		all = append(all, page...)
	}
}

// maxConcurrentRequests is how many requests a client has in flight at the
// same time: do waits for a free slot, whichever method or caller goroutine
// the request comes from. Schemas, SchemaUsagesByID, and SchemaReferences
// also start at most this many goroutines per call, since each issues one
// request per entry of a list the registry returns, which can be long.
const maxConcurrentRequests = 16

// Schemas returns all schemas for the given subject.
//
// This supports param [ShowDeleted].
func (cl *Client) Schemas(ctx context.Context, subject string) ([]SubjectSchema, error) {
	// GET /subjects/{subject}/versions => []int (versions)
	var versions []int
	path := pathSubjectWithVersion(subject)
	if err := cl.get(ctx, path, &versions); err != nil {
		return nil, err
	}
	sort.Ints(versions)

	var (
		schemas      = make([]SubjectSchema, len(versions))
		firstErr     error
		errOnce      uint32
		wg           sync.WaitGroup
		cctx, cancel = context.WithCancel(ctx)
	)
	defer cancel()
	sem := make(chan struct{}, maxConcurrentRequests)
	for i := range versions {
		version := versions[i]
		slot := i
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			s, err := cl.SchemaByVersion(cctx, subject, version)
			schemas[slot] = s
			if err != nil && atomic.SwapUint32(&errOnce, 1) == 0 {
				firstErr = err
				cancel()
			}
		}()
	}
	wg.Wait()

	return schemas, firstErr
}

// RegisterSchema attempts to create a schema with a fixed ID and version in the given subject, and
// returns the globally unique identifier assigned by the registry. If the id is set to -1 or 0,
// the registry will try to allocate a new identifier or reuse an existing one. If the version is
// set to -1 or 0, the registry will interpret it as "latest".
//
// If the schema is already registered, the original ID will be returned and a new version will not be created.
//
// If you want to register a schema and receive more details back, you can use [CreateSchema] or
// [CreateSchemaWithIDAndVersion] at the expense of more HTTP requests to the registry.
//
// This supports param [Normalize].
func (cl *Client) RegisterSchema(ctx context.Context, subject string, s Schema, id, version int) (int, error) {
	// POST /subjects/{subject}/versions => returns ID
	path := pathSubjectWithVersion(subject)
	var into struct {
		ID int `json:"id"`
	}
	if id == -1 {
		if err := cl.post(ctx, path, s, &into); err != nil {
			return 0, err
		}
	} else {
		ss := SubjectSchema{Schema: s, ID: id}
		if version != -1 {
			ss.Version = version
		}
		if err := cl.post(ctx, path, ss, &into); err != nil {
			return 0, err
		}
	}
	return into.ID, nil
}

// CreateSchema attempts to create a schema in the given subject.
//
// If you want to register or create a schema with a specific ID and/or version,
// you can use [RegisterSchema] or [CreateSchemaWithIDAndVersion].
//
// This supports param [Normalize].
func (cl *Client) CreateSchema(ctx context.Context, subject string, s Schema) (SubjectSchema, error) {
	return cl.CreateSchemaWithIDAndVersion(ctx, subject, s, -1, -1)
}

// CreateSchemaWithIDAndVersion attempts to create a schema with a fixed ID and
// version in the given subject. If the id is set to -1 or 0, this method is
// equivalent to [CreateSchema]. If the version is set to -1 or 0, the registry
// will interpret it as "latest".
//
// This function first registers the schema and then looks up all details.
// If you want to register a schema, only receive the registered ID back, and avoid further
// HTTP requests to the registry, you can use [RegisterSchema] instead.
//
// This supports param [Normalize].
func (cl *Client) CreateSchemaWithIDAndVersion(ctx context.Context, subject string, s Schema, id, version int) (SubjectSchema, error) {
	// Newer SR returns the full SubjectSchema, but old does not, so we
	// re-request to find the full information.
	sid, err := cl.RegisterSchema(ctx, subject, s, id, version)
	if err != nil {
		return SubjectSchema{}, err
	}
	// The registry registers a subject that names a context in that
	// context, whichever context the request is in, so we look the ID up
	// in the context the subject names.
	sctx, want := splitSubjectContext(subject)
	if sctx != "" {
		ctx = InContext(ctx, sctx)
	}
	usages, err := cl.SchemaUsagesByID(ctx, sid)
	if err != nil {
		return SubjectSchema{}, err
	}
	// When using schema contexts, the registry stores subjects with a
	// context prefix (e.g. ":.myctx:subject"), with the context's name
	// spelled the registry's way. We compare the subjects without their
	// contexts.
	for _, usage := range usages {
		if _, got := splitSubjectContext(usage.Subject); got == want {
			return usage, nil
		}
	}
	return SubjectSchema{}, fmt.Errorf("created schema under id %d, but unable to find SubjectSchema", sid)
}

// Splits a subject that names its context, ":.ctx:subject", into the context
// and the subject. A subject that names no context has an empty context.
func splitSubjectContext(subject string) (srContext, unqualified string) {
	if rest, ok := strings.CutPrefix(subject, ":."); ok {
		if c, s, ok := strings.Cut(rest, ":"); ok {
			return "." + c, s
		}
	}
	return "", subject
}

// LookupSchema checks to see if a schema is already registered and if so,
// returns its ID and version in the SubjectSchema.
//
// This supports params Normalize and ShowDeleted.
func (cl *Client) LookupSchema(ctx context.Context, subject string, s Schema) (SubjectSchema, error) {
	// POST /subjects/{subject}/
	var ss SubjectSchema
	err := cl.post(ctx, pathSubject(subject), s, &ss)
	return ss, err
}

// DeleteHow is a typed bool indicating how subjects or schemas should be
// deleted.
type DeleteHow bool

const (
	// SoftDelete performs a soft deletion.
	SoftDelete DeleteHow = false
	// HardDelete performs a hard deletion. Values must be soft deleted
	// before they can be hard deleted.
	HardDelete DeleteHow = true
)

// DeleteSubject deletes the subject. You must soft delete a subject before it
// can be hard deleted. This returns all versions that were deleted.
func (cl *Client) DeleteSubject(ctx context.Context, subject string, how DeleteHow) ([]int, error) {
	// DELETE /subjects/{subject}?permanent={x}
	path := pathSubject(subject)
	if how == HardDelete {
		ctx = WithParams(ctx, hardDelete)
	}
	var versions []int
	defer func() { sort.Ints(versions) }()
	err := cl.delete(ctx, path, &versions)
	return versions, err
}

// DeleteSchema deletes the schema at the given version. You must soft delete
// a schema before it can be hard deleted. You can use -1 to delete the latest
// version.
func (cl *Client) DeleteSchema(ctx context.Context, subject string, version int, how DeleteHow) error {
	// DELETE /subjects/{subject}/versions/{version}?permanent={x}
	path := pathSubjectVersion(subject, version)
	if how == HardDelete {
		ctx = WithParams(ctx, hardDelete)
	}
	return cl.delete(ctx, path, nil)
}

// SchemaReferences returns all schemas that reference the input
// subject-version. You can use -1 to check the latest version.
//
// This supports param [ShowDeleted]. Confluent's registry returns at most 1000
// referencing schema IDs per request by default, so this requests pages as
// [Client.AllSchemas] does.
func (cl *Client) SchemaReferences(ctx context.Context, subject string, version int) ([]SubjectSchema, error) {
	// GET /subjects/{subject}/versions/{version}/referencedby
	// SchemaUsagesByID
	ids, err := getPaged(ctx, cl, pathSubjectVersion(subject, version)+"/referencedby", func(id int) int { return id })
	if err != nil {
		return nil, err
	}

	var (
		schemas      []SubjectSchema
		firstErr     error
		mu           sync.Mutex
		wg           sync.WaitGroup
		cctx, cancel = context.WithCancel(ctx)
	)
	defer cancel()
	// Each SchemaUsagesByID call has its own semaphore. If SchemaReferences
	// shared its semaphore with the SchemaUsagesByID calls, every slot
	// could be taken by a call that waits for a slot, and the calls would
	// deadlock.
	sem := make(chan struct{}, maxConcurrentRequests)
	for i := range ids {
		id := ids[i]
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			idSchemas, err := cl.SchemaUsagesByID(cctx, id)
			mu.Lock()
			defer mu.Unlock()
			schemas = append(schemas, idSchemas...)
			if err != nil && firstErr == nil {
				firstErr = err
				cancel()
			}
		}()
	}
	wg.Wait()

	return schemas, firstErr
}

// SchemaUsagesByID returns all usages of a given schema ID. A single schema
// can be reused in many subject-versions; this function can be used to map a
// schema to all subject-versions that use it.
//
// This supports param [ShowDeleted].
func (cl *Client) SchemaUsagesByID(ctx context.Context, id int) ([]SubjectSchema, error) {
	// GET /schemas/ids/{id}/versions
	// SchemaByVersion
	type subjectVersion struct {
		Subject string `json:"subject"`
		Version int    `json:"version"`
	}
	var subjectVersions []subjectVersion
	path := fmt.Sprintf("/schemas/ids/%d/versions", id)
	if err := cl.get(ctx, path, &subjectVersions); err != nil {
		return nil, err
	}

	var (
		schemas      = make([]SubjectSchema, len(subjectVersions))
		firstErr     error
		errOnce      uint32
		wg           sync.WaitGroup
		cctx, cancel = context.WithCancel(ctx)
	)
	defer cancel()
	sem := make(chan struct{}, maxConcurrentRequests)
	for i := range subjectVersions {
		sv := subjectVersions[i]
		slot := i
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			s, err := cl.SchemaByVersion(cctx, sv.Subject, sv.Version)
			schemas[slot] = s
			if err != nil && atomic.SwapUint32(&errOnce, 1) == 0 {
				firstErr = err
				cancel()
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}

	type ssi struct {
		subject string
		version int
		id      int
		guid    string
	}

	uniq := make(map[ssi]SubjectSchema)
	for _, s := range schemas {
		uniq[ssi{
			subject: s.Subject,
			version: s.Version,
			id:      s.ID,
			guid:    s.GUID,
		}] = s
	}
	schemas = nil
	for _, s := range uniq {
		schemas = append(schemas, s)
	}
	return schemas, nil
}

// GlobalSubject is a constant to make API usage of requesting global subjects
// clearer.
const GlobalSubject = ""

// CompatibilityResult is the compatibility level for a subject.
type CompatibilityResult struct {
	Subject string `json:"-"` // The subject this compatibility result is for, or empty for the global compatibility.

	Level            CompatibilityLevel `json:"compatibilityLevel"`       // The subject (or global) compatibility level.
	Alias            string             `json:"alias"`                    // The subject alias, if any.
	Normalize        bool               `json:"normalize"`                // Whether or not schemas are normalized by default.
	ValidateFields   *bool              `json:"validateFields,omitempty"` // Whether the registry validates field names, or nil if unset.
	ValidateRules    *bool              `json:"validateRules,omitempty"`  // Whether the registry validates rules, or nil if unset.
	Group            string             `json:"compatibilityGroup"`       // The compatibility group, if any. Only schemas in the same group are checked for compatibility.
	DefaultMetadata  *SchemaMetadata    `json:"defaultMetadata"`          // Default metadata used for schema registration.
	OverrideMetadata *SchemaMetadata    `json:"overrideMetadata"`         // Override metadata used for schema registration.
	DefaultRuleSet   *SchemaRuleSet     `json:"defaultRuleSet"`           // Default rule set used for schema registration.
	OverrideRuleSet  *SchemaRuleSet     `json:"overrideRuleSet"`          // Override rule set used for schema registration.

	Err error `json:"-"` // The error received for getting this compatibility.
}

// Compatibility returns the subject compatibility and global compatibility of
// each requested subject. The global compatibility can be requested by using
// either an empty subject or by specifying no subjects.
//
// This supports params [DefaultToGlobal].
//
// This can return 200, 404, or 500 per result.
func (cl *Client) Compatibility(ctx context.Context, subjects ...string) []CompatibilityResult {
	// GET /config/{subject}
	// GET /config
	if len(subjects) == 0 {
		subjects = append(subjects, GlobalSubject)
	}
	var (
		wg      sync.WaitGroup
		results = make([]CompatibilityResult, len(subjects))
	)
	for i := range subjects {
		subject := subjects[i]
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			var c CompatibilityResult
			err := cl.get(ctx, pathConfig(subject), &c)
			c.Subject = subject
			c.Err = err
			results[slot] = c
		}()
	}
	wg.Wait()

	return results
}

// SetCompatibility contains information used for setting global or per-subject
// compatibility configuration.
//
// The main difference between this and the CompatibilityResult is that this
// struct marshals the compatibility level as "compatibility".
type SetCompatibility struct {
	Level            CompatibilityLevel `json:"compatibility"`                // The subject (or global) compatibility level. This is required: if this is unset, SetCompatibility returns an error and sends nothing.
	Alias            string             `json:"alias,omitempty"`              // The subject alias, if any.
	Normalize        bool               `json:"normalize,omitempty"`          // Whether to normalize schemas by default. To turn this off, set ConfigNormalize in SendEmpty.
	ValidateFields   *bool              `json:"validateFields,omitempty"`     // Whether the registry validates field names. The registry keeps the current setting if this is nil.
	ValidateRules    *bool              `json:"validateRules,omitempty"`      // Whether the registry validates rules. The registry keeps the current setting if this is nil.
	Group            string             `json:"compatibilityGroup,omitempty"` // The compatibility group, if any. Only schemas in the same group are checked for compatibility.
	DefaultMetadata  *SchemaMetadata    `json:"defaultMetadata,omitempty"`    // Default metadata used for schema registration.
	OverrideMetadata *SchemaMetadata    `json:"overrideMetadata,omitempty"`   // Override metadata used for schema registration.
	DefaultRuleSet   *SchemaRuleSet     `json:"defaultRuleSet,omitempty"`     // Default rule set used for schema registration.
	OverrideRuleSet  *SchemaRuleSet     `json:"overrideRuleSet,omitempty"`    // Override rule set used for schema registration.

	// SendEmpty is the set of fields to send even if they are zero or nil. By
	// default, such a field is left out of the request, and the registry keeps
	// the current value of that field.
	//
	// A false Normalize is sent as false. Any other zero or nil field is sent
	// as null, and the registry removes the value of that field. Confluent
	// Platform honors null from 7.7.4, 7.8.3, 7.9.2, and 8.0.0; older releases
	// ignore null.
	SendEmpty ConfigField `json:"-"`
}

// ConfigField is a set of [SetCompatibility] fields. You can combine fields
// with |.
type ConfigField uint16

const (
	ConfigAlias            ConfigField = 1 << iota // ConfigAlias is the Alias field.
	ConfigNormalize                                // ConfigNormalize is the Normalize field.
	ConfigGroup                                    // ConfigGroup is the Group field.
	ConfigDefaultMetadata                          // ConfigDefaultMetadata is the DefaultMetadata field.
	ConfigOverrideMetadata                         // ConfigOverrideMetadata is the OverrideMetadata field.
	ConfigDefaultRuleSet                           // ConfigDefaultRuleSet is the DefaultRuleSet field.
	ConfigOverrideRuleSet                          // ConfigOverrideRuleSet is the OverrideRuleSet field.
)

// setCompatibilityBody encodes a SetCompatibility with its SendEmpty fields.
type setCompatibilityBody SetCompatibility

func (b setCompatibilityBody) MarshalJSON() ([]byte, error) {
	set, err := json.Marshal(SetCompatibility(b))
	if err != nil || b.SendEmpty == 0 {
		return set, err
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(set, &body); err != nil {
		return nil, err
	}
	names := []string{ // in the order of the ConfigField constants
		"alias", "normalize", "compatibilityGroup",
		"defaultMetadata", "overrideMetadata", "defaultRuleSet", "overrideRuleSet",
	}
	if b.SendEmpty>>len(names) != 0 {
		return nil, fmt.Errorf("unknown fields in SendEmpty: %#b", b.SendEmpty)
	}
	for i, name := range names {
		if _, ok := body[name]; ok || b.SendEmpty&(1<<i) == 0 {
			continue
		}
		body[name] = json.RawMessage("null")
		if name == "normalize" {
			body[name] = json.RawMessage("false")
		}
	}
	return json.Marshal(body)
}

// SetCompatibility sets the compatibility for each requested subject. The
// global compatibility can be set by either using an empty subject or by
// specifying no subjects. If specifying no subjects, this returns one element.
func (cl *Client) SetCompatibility(ctx context.Context, compat SetCompatibility, subjects ...string) []CompatibilityResult {
	// PUT /config/{subject}
	// PUT /config
	if len(subjects) == 0 {
		subjects = append(subjects, GlobalSubject)
	}
	var (
		wg      sync.WaitGroup
		results = make([]CompatibilityResult, len(subjects))
	)
	for i := range subjects {
		subject := subjects[i]
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			// The pointers in compat are shared with the caller and
			// with every request, so we decode the response into nil
			// pointers. The result has the sent value of any field
			// that the response omits.
			c := compat
			c.ValidateFields, c.ValidateRules = nil, nil
			c.DefaultMetadata, c.OverrideMetadata = nil, nil
			c.DefaultRuleSet, c.OverrideRuleSet = nil, nil
			err := cl.put(ctx, pathConfig(subject), setCompatibilityBody(compat), &c)
			results[slot] = CompatibilityResult{
				Subject:          subject,
				Level:            c.Level,
				Alias:            c.Alias,
				Normalize:        c.Normalize,
				ValidateFields:   cmp.Or(c.ValidateFields, compat.ValidateFields),
				ValidateRules:    cmp.Or(c.ValidateRules, compat.ValidateRules),
				Group:            c.Group,
				DefaultMetadata:  cmp.Or(c.DefaultMetadata, compat.DefaultMetadata),
				OverrideMetadata: cmp.Or(c.OverrideMetadata, compat.OverrideMetadata),
				DefaultRuleSet:   cmp.Or(c.DefaultRuleSet, compat.DefaultRuleSet),
				OverrideRuleSet:  cmp.Or(c.OverrideRuleSet, compat.OverrideRuleSet),
				Err:              err,
			}
		}()
	}
	wg.Wait()

	return results
}

// ResetCompatibility deletes any subject-level compatibility and reverts to the
// global default. The global compatibility can be reset by either using an
// empty subject or by specifying no subjects.
//
// This can return 200, 404, or 500.
func (cl *Client) ResetCompatibility(ctx context.Context, subjects ...string) []CompatibilityResult {
	// DELETE /config/{subject}
	if len(subjects) == 0 {
		subjects = append(subjects, GlobalSubject)
	}
	var (
		wg      sync.WaitGroup
		results = make([]CompatibilityResult, len(subjects))
	)
	for i := range subjects {
		subject := subjects[i]
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Confluent's registry returns the deleted config with
			// "compatibilityLevel"; another registry may return
			// "compatibility" instead.
			var c struct {
				CompatibilityResult
				Compatibility CompatibilityLevel `json:"compatibility"`
			}
			err := cl.delete(ctx, pathConfig(subject), &c)
			if c.Level == 0 {
				c.Level = c.Compatibility
			}
			c.Subject, c.Err = subject, err
			results[slot] = c.CompatibilityResult
		}()
	}
	wg.Wait()

	return results
}

// CheckCompatibilityResult is the response from the check compatibility endpoint.
type CheckCompatibilityResult struct {
	Is       bool     `json:"is_compatible"` // Is is true if the schema is compatible.
	Messages []string `json:"messages"`      // Messages contains reasons a schema is not compatible.
}

// CheckCompatibility checks if a schema is compatible with the given version
// that exists. You can use -1 to check compatibility with the latest version,
// and -2 to check compatibility against all versions.
//
// This supports params [Normalize] and [Verbose].
func (cl *Client) CheckCompatibility(ctx context.Context, subject string, version int, s Schema) (CheckCompatibilityResult, error) {
	// POST /compatibility/subjects/{subject}/versions/{version}
	// POST /compatibility/subjects/{subject}/versions
	path := "/compatibility" + pathSubjectVersion(subject, version)
	if version == -2 {
		path = "/compatibility" + pathSubjectWithVersion(subject)
	}
	var is CheckCompatibilityResult
	err := cl.post(ctx, path, s, &is)
	return is, err
}

// ModeResult is the mode for a subject.
type ModeResult struct {
	Subject string // The subject this mode result is for, or empty for the global mode.
	Mode    Mode   // The subject (or global) mode.
	Err     error  // The error received for getting this mode.
}

type modeResponse struct {
	Mode Mode `json:"mode"`
}

// Mode returns the subject and global mode of each requested subject. The
// global mode can be requested by using either an empty subject or by
// specifying no subjects.
//
// This supports params [DefaultToGlobal].
func (cl *Client) Mode(ctx context.Context, subjects ...string) []ModeResult {
	// GET /mode/{subject}
	// GET /mode
	if len(subjects) == 0 {
		subjects = append(subjects, GlobalSubject)
	}
	var (
		wg      sync.WaitGroup
		results = make([]ModeResult, len(subjects))
	)
	for i := range subjects {
		subject := subjects[i]
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			var m modeResponse
			err := cl.get(ctx, pathMode(subject), &m)
			results[slot] = ModeResult{
				Subject: subject,
				Mode:    m.Mode,
				Err:     err,
			}
		}()
	}
	wg.Wait()

	return results
}

// SetMode sets the mode for each requested subject. The global mode can be set
// by either using an empty subject or by specifying no subjects. If specifying
// no subjects, this returns one element.
//
// This supports params [Force].
func (cl *Client) SetMode(ctx context.Context, mode Mode, subjects ...string) []ModeResult {
	// PUT /mode/{subject}
	// PUT /mode
	if len(subjects) == 0 {
		subjects = append(subjects, GlobalSubject)
	}
	var (
		wg      sync.WaitGroup
		results = make([]ModeResult, len(subjects))
	)
	for i := range subjects {
		subject := subjects[i]
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			var m modeResponse
			body := struct {
				Mode Mode `json:"mode"`
			}{mode}
			err := cl.put(ctx, pathMode(subject), body, &m)
			results[slot] = ModeResult{
				Subject: subject,
				Mode:    m.Mode,
				Err:     err,
			}
		}()
	}
	wg.Wait()

	return results
}

// ResetMode deletes any subject modes and reverts them to the global default.
// The global mode can be reset by either using an empty subject or by
// specifying no subjects.
func (cl *Client) ResetMode(ctx context.Context, subjects ...string) []ModeResult {
	// DELETE /mode/{subject}
	// DELETE /mode
	if len(subjects) == 0 {
		subjects = append(subjects, GlobalSubject)
	}
	var (
		wg      sync.WaitGroup
		results = make([]ModeResult, len(subjects))
	)
	for i := range subjects {
		subject := subjects[i]
		slot := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			var m modeResponse
			err := cl.delete(ctx, pathMode(subject), &m)
			results[slot] = ModeResult{
				Subject: subject,
				Mode:    m.Mode,
				Err:     err,
			}
		}()
	}
	wg.Wait()

	return results
}
