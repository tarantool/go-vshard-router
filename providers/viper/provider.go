package viper

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	srcviper "github.com/spf13/viper"
	vshardrouter "github.com/tarantool/go-vshard-router/v3"
	"github.com/tarantool/go-vshard-router/v3/providers/viper/moonlibs"
	"github.com/tarantool/go-vshard-router/v3/providers/viper/tarantool3"
)

// Check that provider implements TopologyProvider interface
var _ vshardrouter.TopologyProvider = (*Provider)(nil)

type Provider struct {
	ctx context.Context

	v  *srcviper.Viper
	rs map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo
}

type ConfigType int

const (
	ConfigTypeMoonlibs ConfigType = iota
	ConfigTypeTarantool3
)

type Convertable interface {
	Convert() (map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo, error)
}

func NewProvider(ctx context.Context, v *srcviper.Viper, cfgType ConfigType) *Provider {
	if v == nil {
		panic("viper entity is nil")
	}

	var cfg Convertable
	var err error

	switch cfgType {
	case ConfigTypeMoonlibs:
		cfg = &moonlibs.Config{}
		err = v.Unmarshal(cfg)
	case ConfigTypeTarantool3:
		t3cfg := &tarantool3.Config{}
		err = unmarshalTarantool3(v, t3cfg)
		cfg = t3cfg
	default:
		panic("unknown config type")
	}

	if err != nil {
		panic(err)
	}

	resultMap, err := cfg.Convert()
	if err != nil {
		panic(err)
	}

	return &Provider{ctx: ctx, v: v, rs: resultMap}
}

// unmarshalTarantool3 decodes every section from its raw subtree.
// Viper.Unmarshal goes through AllSettings, which drops empty maps, and a
// Tarantool 3 config describes an instance as `instance-001: {}` when it
// inherits all its options, so the instance and then its replicaset would be
// lost.
func unmarshalTarantool3(v *srcviper.Viper, cfg *tarantool3.Config) error {
	sections := []struct {
		key string
		dst any
	}{
		{"sharding", &cfg.Sharding},
		{"iproto", &cfg.IProto},
		{"groups", &cfg.Groups},
	}

	for _, section := range sections {
		if err := v.UnmarshalKey(section.key, section.dst); err != nil {
			return fmt.Errorf("decode %s: %w", section.key, err)
		}
	}

	return nil
}

func (p *Provider) WatchChanges() *Provider {
	// todo
	return p
}

func (p *Provider) Topology() map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo {
	return p.rs
}

func (p *Provider) Validate() error {
	if len(p.rs) < 1 {
		return fmt.Errorf("replicasets are empty")
	}

	for rs := range p.rs {
		// check replicaset name
		if rs.Name == "" {
			return fmt.Errorf("one of replicaset name is empty")
		}

		// check replicaset uuid
		if rs.UUID == uuid.Nil {
			return fmt.Errorf("one of replicaset uuid is empty")
		}
	}

	return nil
}

func (p *Provider) Init(c vshardrouter.TopologyController) error {
	return c.AddReplicasets(p.ctx, p.rs)
}

func (p *Provider) Close() {}
