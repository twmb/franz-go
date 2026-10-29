package sr

import "time"

// cfg holds schema-id resolution settings shared by format-specific serdes.
// The zero value is not usable; see defaultCfg.
type cfg struct {
	autoRegister     bool
	useSchemaID      *int
	useVersion       *int
	useLatestVersion bool
	latestCacheTTL   time.Duration
	normalize        bool
	part             Part
	strategy         Strategy
	referenceSubject func(fileName string) string
}

// defaultCfg returns settings matching Confluent's default serializer behavior
// for subject naming and auto registration.
func defaultCfg() cfg {
	return cfg{
		autoRegister:   true,
		latestCacheTTL: 5 * time.Minute,
		part:           PartValue,
		strategy:       TopicName,
	}
}

func (c cfg) subjectFor(fileName string) string {
	if c.referenceSubject == nil {
		return fileName
	}
	return c.referenceSubject(fileName)
}

type resolverOpt struct{ fn func(*cfg) }

func (o resolverOpt) apply(c *cfg) { o.fn(c) }

// ResolverOpt configures a Resolver or format-specific serde.
type ResolverOpt interface {
	apply(*cfg)
}

// AutoRegister sets whether schemas are registered on encode. The default is
// true; when false, schemas are looked up and encoding fails if the schema is
// not already registered.
func AutoRegister(v bool) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.autoRegister = v }}
}

// UseSchemaID pins encode to an existing schema id. Schema text is neither
// derived nor sent to the registry, and the id is resolved at most once.
func UseSchemaID(id int) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.useSchemaID = &id }}
}

// UseVersion encodes against a specific registered version of the subject
// rather than deriving and registering schema text, and decodes nothing
// differently. The version is resolved to an id at most once per subject and
// cached. This is how a producer pins to "subject at version N", as kcl does.
func UseVersion(version int) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.useVersion = &version }}
}

// UseLatestVersion uses the latest schema version for a subject rather than
// deriving and registering schema text. The lookup is cached for
// LatestCacheTTL.
func UseLatestVersion(v bool) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.useLatestVersion = v }}
}

// LatestCacheTTL sets how long a latest-schema lookup is reused.
// Zero disables the cache. The default is 5 minutes.
func LatestCacheTTL(d time.Duration) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.latestCacheTTL = d }}
}

// NormalizeSchemas enables registry schema normalization on register and
// lookup requests.
func NormalizeSchemas(v bool) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.normalize = v }}
}

// SubjectPart selects whether subjects are derived for record keys or values.
// The default is PartValue.
func SubjectPart(p Part) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.part = p }}
}

// SubjectStrategy sets how subjects are derived from topics. The default is
// TopicName.
func SubjectStrategy(s Strategy) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.strategy = s }}
}

// ReferenceSubject sets how a referenced schema file is named in the registry.
// Nil, the default, uses the file name.
func ReferenceSubject(fn func(fileName string) string) ResolverOpt {
	return resolverOpt{func(c *cfg) { c.referenceSubject = fn }}
}

func applyOpts(c cfg, opts []ResolverOpt) cfg {
	for _, o := range opts {
		o.apply(&c)
	}
	return c
}
