package kadm

import (
	"context"
	"fmt"
	"sort"
	"strconv"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// ConfigSynonym is a fallback value for a config.
type ConfigSynonym struct {
	Key    string            // Key is the fallback config name.
	Value  *string           // Value is the fallback config value, if any (sensitive is elided).
	Source kmsg.ConfigSource // Source is where this config synonym is defined from.
}

// Config is a configuration for a resource (topic, broker, broker logger,
// client metrics, group).
type Config struct {
	Key           string            // Key is the config name.
	Value         *string           // Value is the config value, if any.
	Sensitive     bool              // Sensitive is if this config is sensitive (if so, Value is nil).
	Source        kmsg.ConfigSource // Source is where this config is defined from.
	Type          kmsg.ConfigType   // Type is the config's data type in a describe response from Kafka 2.6+.
	Documentation string            // Documentation is the config's documentation, if requested with [WithConfigDocs] from Kafka 2.6+.

	// Synonyms contains fallback key/value pairs for this same
	// configuration key in order of preference. That is, if a config entry
	// is both dynamically defined and has a default value as well, the top
	// level config will be the dynamic value, while the synonym will be
	// the default.
	Synonyms []ConfigSynonym
}

// MaybeValue returns the config's value if it is non-nil, otherwise an empty
// string.
func (c *Config) MaybeValue() string {
	if c.Value != nil {
		return *c.Value
	}
	return ""
}

// DescribedConfig contains the configuration values for a resource (topic,
// broker, broker logger, client metrics, group).
type DescribedConfig struct {
	Name       string             // Name is the name of this resource.
	Type       ConfigResourceType // Type is the resource type, which matters only when one DescribeConfigs call describes resources of different types with the same name.
	Configs    []Config           // Configs are the configs for this resource.
	Err        error              // Err is any error preventing configs from loading (such as an unknown topic).
	ErrMessage string             // ErrMessage is a potential extra message describing any error.
}

// DescribedConfigs contains the configuration values for many resources.
type DescribedConfigs []DescribedConfig

// ResourceConfig is the old name of DescribedConfig.
//
// Deprecated: Use DescribedConfig.
type ResourceConfig = DescribedConfig

// ResourceConfigs is the old name of DescribedConfigs.
//
// Deprecated: Use DescribedConfigs.
type ResourceConfigs = DescribedConfigs

// On calls fn for the response config if it exists, returning the config and
// the error returned from fn. If fn is nil, this simply returns the config.
//
// The fn is given a copy of the config. This function returns the copy as
// well; any modifications within fn are modifications on the returned copy.
//
// If the resource does not exist, this returns kerr.UnknownTopicOrPartition.
func (rs DescribedConfigs) On(name string, fn func(*DescribedConfig) error) (DescribedConfig, error) {
	for _, r := range rs {
		if r.Name == name {
			if fn == nil {
				return r, nil
			}
			return r, fn(&r)
		}
	}
	return DescribedConfig{}, kerr.UnknownTopicOrPartition
}

// DescribeTopicConfigs returns the configuration for the requested topics.
//
// This may return *ShardErrors or *AuthError.
func (cl *Client) DescribeTopicConfigs(
	ctx context.Context,
	topics ...string,
) (DescribedConfigs, error) {
	return cl.DescribeConfigs(ctx, configResources(ConfigResourceTopic, topics)...)
}

// DescribeBrokerConfigs returns configuration for the requested brokers. If no
// brokers are requested, a single request is issued and any broker in the
// cluster replies with the cluster-level dynamic config values.
//
// This may return *ShardErrors or *AuthError.
func (cl *Client) DescribeBrokerConfigs(
	ctx context.Context,
	brokers ...int32,
) (DescribedConfigs, error) {
	return cl.DescribeConfigs(ctx, configResources(ConfigResourceBroker, brokerNames(brokers))...)
}

var configDocs = func() *string { s := "config_docs"; return &s }()

// WithConfigDocs returns a context that makes the Describe<>Configs methods
// ask Kafka 2.6+ for each config's documentation.
func WithConfigDocs(ctx context.Context) context.Context {
	return context.WithValue(ctx, configDocs, configDocs)
}

// DescribeConfigs returns the configuration for the requested resources, of
// any type, in one request. A broker's name is its ID, or "" for the
// cluster-wide broker configs, and a broker logger's name is its broker's ID.
// Broker loggers require Kafka 2.4+, client metrics require Kafka 3.7+ in
// KRaft mode, and groups require Kafka 4.0+.
//
// Every resource needs its Type: this returns an error, and sends nothing, if
// any resource has ConfigResourceUnknown.
//
// This may return *ShardErrors or *AuthError.
func (cl *Client) DescribeConfigs(ctx context.Context, resources ...ConfigResource) (DescribedConfigs, error) {
	if len(resources) == 0 {
		return nil, nil
	}
	for _, r := range resources {
		if r.Type == ConfigResourceUnknown {
			return nil, fmt.Errorf("config resource %q has no type", r.Name)
		}
	}
	req := kmsg.NewPtrDescribeConfigsRequest()
	req.IncludeSynonyms = true
	req.IncludeDocumentation = ctx.Value(configDocs) != nil
	for _, r := range resources {
		rr := kmsg.NewDescribeConfigsRequestResource()
		rr.ResourceName = r.Name
		rr.ResourceType = r.Type
		req.Resources = append(req.Resources, rr)
	}
	shards := cl.cl.RequestSharded(ctx, req)

	var configs []DescribedConfig
	return configs, shardErrEach(req, shards, func(kr kmsg.Response) error {
		resp := kr.(*kmsg.DescribeConfigsResponse)
		for _, r := range resp.Resources {
			if err := maybeAuthErr(r.ErrorCode); err != nil {
				return err
			}
			rc := DescribedConfig{
				Name:       r.ResourceName,
				Type:       r.ResourceType,
				Err:        kerr.ErrorForCode(r.ErrorCode),
				ErrMessage: unptrStr(r.ErrorMessage),
			}
			for _, c := range r.Configs {
				rcv := Config{
					Key:           c.Name,
					Value:         c.Value,
					Sensitive:     c.IsSensitive,
					Source:        c.Source,
					Type:          c.ConfigType,
					Documentation: unptrStr(c.Documentation),
				}
				for _, syn := range c.ConfigSynonyms {
					rcv.Synonyms = append(rcv.Synonyms, ConfigSynonym{
						Key:    syn.Name,
						Value:  syn.Value,
						Source: syn.Source,
					})
				}
				rc.Configs = append(rc.Configs, rcv)
			}
			configs = append(configs, rc) // we are not storing in a map, no existence-check possible
		}
		return nil
	})
}

// IncrementalOp is a typed int8 that is used for incrementally updating
// configuration keys.
type IncrementalOp int8

const (
	// SetConfig is an incremental operation to set an individual config
	// key.
	SetConfig IncrementalOp = iota

	// DeleteConfig is an incremental operation to delete an individual
	// config key.
	DeleteConfig

	// AppendConfig is an incremental operation to append a value to a
	// config key that is a list type.
	AppendConfig

	// SubtractConfig is an incremental operation to remove a value from a
	// config key that is a list type.
	SubtractConfig
)

// AlterConfig is an individual key/value operation to perform when altering
// configs.
//
// This package includes a StringPtr function to aid in building config values.
type AlterConfig struct {
	Op    IncrementalOp // Op is the incremental alter operation to perform. This is ignored for State alter functions.
	Name  string        // Name is the name of the config to alter.
	Value *string       // Value is the value to use when altering, if any.
}

// AlterConfigsResponse contains the response for an individual alteration.
type AlterConfigsResponse struct {
	Name       string             // Name is the name of this resource (a topic, a broker number, a client metrics resource, or a group).
	Type       ConfigResourceType // Type is the resource type, which matters only when one AlterConfigs call alters resources of different types with the same name.
	Err        error              // Err is non-nil if the config could not be altered.
	ErrMessage string             // ErrMessage is a potential extra message describing any error.
}

// AlterConfigsResponses contains responses for many alterations.
type AlterConfigsResponses []AlterConfigsResponse

// On calls fn for the response name if it exists, returning the response and
// the error returned from fn. If fn is nil, this simply returns the response.
//
// The fn is given a copy of the response. This function returns the copy as
// well; any modifications within fn are modifications on the returned copy.
//
// If the resource does not exist, this returns kerr.UnknownTopicOrPartition.
func (rs AlterConfigsResponses) On(name string, fn func(*AlterConfigsResponse) error) (AlterConfigsResponse, error) {
	for _, r := range rs {
		if r.Name == name {
			if fn == nil {
				return r, nil
			}
			return r, fn(&r)
		}
	}
	return AlterConfigsResponse{}, kerr.UnknownTopicOrPartition
}

// AlterTopicConfigs incrementally alters topic configuration values.
//
// This method requires talking to a cluster that supports
// IncrementalAlterConfigs (officially introduced in Kafka v2.3, but many
// broker reimplementations support this request even if they do not support
// all other requests from Kafka v2.3).
//
// If you want to alter the entire configs state using the older AlterConfigs
// request, use AlterTopicConfigsState.
//
// This may return *ShardErrors. You may consider checking
// ValidateAlterTopicConfigs before using this method.
func (cl *Client) AlterTopicConfigs(ctx context.Context, configs []AlterConfig, topics ...string) (AlterConfigsResponses, error) {
	return cl.alterConfigs(ctx, false, sameAlters(configs, ConfigResourceTopic, topics))
}

// ValidateAlterTopicConfigs validates an incremental alter config for the given
// topics.
//
// This returns exactly what AlterTopicConfigs returns, but does not actually
// alter configurations.
func (cl *Client) ValidateAlterTopicConfigs(ctx context.Context, configs []AlterConfig, topics ...string) (AlterConfigsResponses, error) {
	return cl.alterConfigs(ctx, true, sameAlters(configs, ConfigResourceTopic, topics))
}

// AlterBrokerConfigs incrementally alters broker configuration values. If
// brokers are specified, this updates each specific broker. If no brokers are
// specified, this updates whole-cluster broker configuration values.
//
// This method requires talking to a cluster that supports
// IncrementalAlterConfigs (officially introduced in Kafka v2.3, but many
// broker reimplementations support this request even if they do not support
// all other requests from Kafka v2.3).
//
// If you want to alter the entire configs state using the older AlterConfigs
// request, use AlterBrokerConfigsState.
//
// This may return *ShardErrors. You may consider checking
// ValidateAlterBrokerConfigs before using this method.
func (cl *Client) AlterBrokerConfigs(ctx context.Context, configs []AlterConfig, brokers ...int32) (AlterConfigsResponses, error) {
	return cl.alterConfigs(ctx, false, sameAlters(configs, ConfigResourceBroker, brokerNames(brokers)))
}

// ValidateAlterBrokerConfigs validates an incremental alter config for the given
// brokers.
//
// This returns exactly what AlterBrokerConfigs returns, but does not actually
// alter configurations.
func (cl *Client) ValidateAlterBrokerConfigs(ctx context.Context, configs []AlterConfig, brokers ...int32) (AlterConfigsResponses, error) {
	return cl.alterConfigs(ctx, true, sameAlters(configs, ConfigResourceBroker, brokerNames(brokers)))
}

// AlterConfigsReq is the input for AlterConfigs: each resource, of any type,
// maps to the alterations of its configs. Resources are named, and need a
// Type, as in DescribeConfigs. For a broker logger, each config name is a
// logger name, and each value is a log level.
type AlterConfigsReq map[ConfigResource][]AlterConfig

// Add adds alterations of a resource's configs.
func (r *AlterConfigsReq) Add(resource ConfigResource, configs ...AlterConfig) {
	if *r == nil {
		*r = make(AlterConfigsReq)
	}
	(*r)[resource] = append((*r)[resource], configs...)
}

// Set sets a config on a resource.
func (r *AlterConfigsReq) Set(resource ConfigResource, name, value string) {
	r.Add(resource, AlterConfig{Op: SetConfig, Name: name, Value: &value})
}

// Delete deletes a config from a resource, so that the resource falls back to
// the config's broker value or default.
func (r *AlterConfigsReq) Delete(resource ConfigResource, name string) {
	r.Add(resource, AlterConfig{Op: DeleteConfig, Name: name})
}

// Append appends a value to a list config on a resource.
func (r *AlterConfigsReq) Append(resource ConfigResource, name, value string) {
	r.Add(resource, AlterConfig{Op: AppendConfig, Name: name, Value: &value})
}

// Subtract removes a value from a list config on a resource.
func (r *AlterConfigsReq) Subtract(resource ConfigResource, name, value string) {
	r.Add(resource, AlterConfig{Op: SubtractConfig, Name: name, Value: &value})
}

// AlterConfigs incrementally alters each resource's configs in req, for
// resources of any type, in one request.
//
// This may return *ShardErrors. You may consider checking
// ValidateAlterConfigs before using this method.
func (cl *Client) AlterConfigs(ctx context.Context, req AlterConfigsReq) (AlterConfigsResponses, error) {
	return cl.alterConfigs(ctx, false, reqAlters(req))
}

// ValidateAlterConfigs validates an AlterConfigs of req.
//
// This returns exactly what AlterConfigs returns, but does not actually alter
// configurations.
func (cl *Client) ValidateAlterConfigs(ctx context.Context, req AlterConfigsReq) (AlterConfigsResponses, error) {
	return cl.alterConfigs(ctx, true, reqAlters(req))
}

// resourceAlter is the alter of one resource's configs.
type resourceAlter struct {
	resource ConfigResource
	configs  []AlterConfig
}

// sameAlters applies the same configs to each named resource of one type,
// keeping a name the caller repeated.
func sameAlters(configs []AlterConfig, typ ConfigResourceType, names []string) []resourceAlter {
	alters := make([]resourceAlter, 0, len(names))
	for _, name := range names {
		alters = append(alters, resourceAlter{ConfigResource{Name: name, Type: typ}, configs})
	}
	return alters
}

func reqAlters(req AlterConfigsReq) []resourceAlter {
	alters := make([]resourceAlter, 0, len(req))
	for r, configs := range req {
		alters = append(alters, resourceAlter{r, configs})
	}
	return alters
}

func configResources(typ ConfigResourceType, names []string) []ConfigResource {
	rs := make([]ConfigResource, 0, len(names))
	for _, name := range names {
		rs = append(rs, ConfigResource{Name: name, Type: typ})
	}
	return rs
}

// brokerNames returns each broker's ID as a resource name, or "" for the
// cluster-wide broker configs if there are no brokers.
func brokerNames(brokers []int32) []string {
	if len(brokers) == 0 {
		return []string{""}
	}
	names := make([]string, 0, len(brokers))
	for _, b := range brokers {
		names = append(names, strconv.Itoa(int(b)))
	}
	return names
}

func (cl *Client) alterConfigs(ctx context.Context, dry bool, alters []resourceAlter) (AlterConfigsResponses, error) {
	for _, a := range alters {
		if a.resource.Type == ConfigResourceUnknown {
			return nil, fmt.Errorf("config resource %q has no type", a.resource.Name)
		}
	}
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	req.ValidateOnly = dry
	for _, a := range alters {
		rr := kmsg.NewIncrementalAlterConfigsRequestResource()
		rr.ResourceType = a.resource.Type
		rr.ResourceName = a.resource.Name
		for _, config := range a.configs {
			rc := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
			rc.Name = config.Name
			rc.Value = config.Value
			switch config.Op {
			case SetConfig:
				rc.Op = kmsg.IncrementalAlterConfigOpSet
			case DeleteConfig:
				rc.Op = kmsg.IncrementalAlterConfigOpDelete
			case AppendConfig:
				rc.Op = kmsg.IncrementalAlterConfigOpAppend
			case SubtractConfig:
				rc.Op = kmsg.IncrementalAlterConfigOpSubtract
			}
			rr.Configs = append(rr.Configs, rc)
		}
		req.Resources = append(req.Resources, rr)
	}

	shards := cl.cl.RequestSharded(ctx, req)

	var rs []AlterConfigsResponse
	return rs, shardErrEach(req, shards, func(kr kmsg.Response) error {
		resp := kr.(*kmsg.IncrementalAlterConfigsResponse)
		for _, r := range resp.Resources {
			rs = append(rs, AlterConfigsResponse{ // we are not storing in a map, no existence check possible
				Name:       r.ResourceName,
				Type:       r.ResourceType,
				Err:        kerr.ErrorForCode(r.ErrorCode),
				ErrMessage: unptrStr(r.ErrorMessage),
			})
		}
		return nil
	})
}

// AlterTopicConfigsState alters the full state of topic configurations.
// All prior configuration is lost.
//
// This may return *ShardErrors. You may consider checking
// ValidateAlterTopicConfigsState before using this method.
func (cl *Client) AlterTopicConfigsState(ctx context.Context, configs []AlterConfig, topics ...string) (AlterConfigsResponses, error) {
	return cl.alterConfigsState(ctx, false, configs, kmsg.ConfigResourceTypeTopic, topics)
}

// ValidateAlterTopicConfigsState validates an AlterTopicConfigsState for the given
// topics.
//
// This returns exactly what AlterTopicConfigsState returns, but does not
// actually alter configurations.
func (cl *Client) ValidateAlterTopicConfigsState(ctx context.Context, configs []AlterConfig, topics ...string) (AlterConfigsResponses, error) {
	return cl.alterConfigsState(ctx, true, configs, kmsg.ConfigResourceTypeTopic, topics)
}

// AlterBrokerConfigsState alters the full state of broker configurations. If
// broker are specified, this updates each specific broker. If no brokers are
// specified, this updates whole-cluster broker configuration values.
// All prior configuration is lost.
//
// This may return *ShardErrors. You may consider checking
// ValidateAlterBrokerConfigsState before using this method.
func (cl *Client) AlterBrokerConfigsState(ctx context.Context, configs []AlterConfig, brokers ...int32) (AlterConfigsResponses, error) {
	return cl.alterConfigsState(ctx, false, configs, kmsg.ConfigResourceTypeBroker, brokerNames(brokers))
}

// ValidateAlterBrokerConfigsState validates an AlterBrokerConfigsState for the
// given brokers.
//
// This returns exactly what AlterBrokerConfigsState returns, but does not actually
// alter configurations.
func (cl *Client) ValidateAlterBrokerConfigsState(ctx context.Context, configs []AlterConfig, brokers ...int32) (AlterConfigsResponses, error) {
	return cl.alterConfigsState(ctx, true, configs, kmsg.ConfigResourceTypeBroker, brokerNames(brokers))
}

func (cl *Client) alterConfigsState(
	ctx context.Context,
	dry bool,
	configs []AlterConfig,
	kind kmsg.ConfigResourceType,
	names []string,
) (AlterConfigsResponses, error) {
	req := kmsg.NewPtrAlterConfigsRequest()
	req.ValidateOnly = dry
	for _, name := range names {
		rr := kmsg.NewAlterConfigsRequestResource()
		rr.ResourceType = kind
		rr.ResourceName = name
		for _, config := range configs {
			rc := kmsg.NewAlterConfigsRequestResourceConfig()
			rc.Name = config.Name
			rc.Value = config.Value
			rr.Configs = append(rr.Configs, rc)
		}
		req.Resources = append(req.Resources, rr)
	}

	shards := cl.cl.RequestSharded(ctx, req)

	var rs []AlterConfigsResponse
	return rs, shardErrEach(req, shards, func(kr kmsg.Response) error {
		resp := kr.(*kmsg.AlterConfigsResponse)
		for _, r := range resp.Resources {
			rs = append(rs, AlterConfigsResponse{ // we are not storing in a map, no existence check possible
				Name:       r.ResourceName,
				Type:       r.ResourceType,
				Err:        kerr.ErrorForCode(r.ErrorCode),
				ErrMessage: unptrStr(r.ErrorMessage),
			})
		}
		return nil
	})
}

//////////////////////
// CONFIG RESOURCES //
//////////////////////

type ConfigResourceType = kmsg.ConfigResourceType

const (
	ConfigResourceUnknown       ConfigResourceType = kmsg.ConfigResourceTypeUnknown
	ConfigResourceTopic         ConfigResourceType = kmsg.ConfigResourceTypeTopic
	ConfigResourceBroker        ConfigResourceType = kmsg.ConfigResourceTypeBroker
	ConfigResourceBrokerLogger  ConfigResourceType = kmsg.ConfigResourceTypeBrokerLogger
	ConfigResourceClientMetrics ConfigResourceType = kmsg.ConfigResourceTypeClientMetrics
	ConfigResourceGroupConfig   ConfigResourceType = kmsg.ConfigResourceTypeGroupConfig
)

// ConfigResource represents a single config resource.
type ConfigResource struct {
	Name string             // Name is the resource name.
	Type ConfigResourceType // Type is the resource type.
}

// ListedConfigResources contains the results of listing config resources.
type ListedConfigResources struct {
	Resources []ConfigResource // Resources contains all listed config resources.
	Err       error            // Err is non-nil if the request failed.
}

// Sorted returns all resources sorted by type, then by name.
func (l ListedConfigResources) Sorted() []ConfigResource {
	s := make([]ConfigResource, len(l.Resources))
	copy(s, l.Resources)
	sort.Slice(s, func(i, j int) bool {
		return s[i].Type < s[j].Type ||
			s[i].Type == s[j].Type && s[i].Name < s[j].Name
	})
	return s
}

// FilterTypes returns all resources of the given types.
func (l ListedConfigResources) FilterTypes(resourceType ...ConfigResourceType) []ConfigResource {
	var filtered []ConfigResource
	for _, r := range l.Resources {
		for _, typ := range resourceType {
			if r.Type == typ {
				filtered = append(filtered, r)
				break // duplicate requested types must not duplicate results
			}
		}
	}
	return filtered
}

// Names returns all resource names in sorted order.
func (l ListedConfigResources) Names() []string {
	names := make([]string, 0, len(l.Resources))
	for _, r := range l.Resources {
		names = append(names, r.Name)
	}
	sort.Strings(names)
	return names
}

// ListConfigResources lists config resources. The resource types are sent only
// to Kafka 4.1+; Kafka 3.7 through 4.0 list only client metrics resources.
//
// If no resource types are specified, Kafka uses its default supported config
// resource types.
//
// This may return *AuthError.
func (cl *Client) ListConfigResources(ctx context.Context, resourceTypes ...ConfigResourceType) (ListedConfigResources, error) {
	req := kmsg.NewPtrListConfigResourcesRequest()
	for _, t := range resourceTypes {
		req.ResourceTypes = append(req.ResourceTypes, int8(t))
	}

	resp, err := req.RequestWith(ctx, cl.cl)
	if err != nil {
		return ListedConfigResources{}, err
	}

	if err := maybeAuthErr(resp.ErrorCode); err != nil {
		return ListedConfigResources{}, err
	}

	result := ListedConfigResources{
		Err: kerr.ErrorForCode(resp.ErrorCode),
	}

	for _, r := range resp.ConfigResources {
		result.Resources = append(result.Resources, ConfigResource{
			Name: r.Name,
			Type: ConfigResourceType(r.Type),
		})
	}

	return result, nil
}
