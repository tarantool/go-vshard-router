package tarantool3

import (
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"

	vshardrouter "github.com/tarantool/go-vshard-router/v3"
)

// Convert returns the storage replicasets of the cluster, as Tarantool
// builds the vshard configuration from it: a replicaset of any group is a
// storage if its effective sharding.roles include "storage".
func (cfg *Config) Convert() (map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo, error) {
	m := make(map[vshardrouter.ReplicasetInfo][]vshardrouter.InstanceInfo)

	for groupName, group := range cfg.Groups {
		for rsName, rs := range group.Replicasets {
			roles := firstNonNil(rs.Sharding.Roles, group.Sharding.Roles, cfg.Sharding.Roles)
			if !slices.Contains(roles, "storage") {
				continue
			}

			rsInfo := vshardrouter.ReplicasetInfo{
				Name: rsName,
				Weight: shardingWeight(
					rs.Sharding.Weight,
					group.Sharding.Weight,
					cfg.Sharding.Weight,
				),
			}
			instances := make([]vshardrouter.InstanceInfo, 0, len(rs.Instances))

			for instanceName, instance := range rs.Instances {
				vars := map[string]string{
					"instance_name":   instanceName,
					"replicaset_name": rsName,
					"group_name":      groupName,
				}

				addr, err := shardingAddr(vars, instance.IProto, rs.IProto, group.IProto, cfg.IProto)
				if err != nil {
					return nil, fmt.Errorf("instance %q: %w", instanceName, err)
				}

				instances = append(instances, vshardrouter.InstanceInfo{
					Name: instanceName,
					Addr: addr,
				})
			}

			m[rsInfo] = instances
		}
	}

	if len(m) == 0 {
		return nil, fmt.Errorf("no replicaset has the storage sharding role")
	}

	return m, nil
}

// shardingAddr returns the address vshard connects to an instance by, given
// its iproto options from the most specific scope to the least specific one.
// It is iproto.advertise.sharding, or iproto.advertise.peer if the former is
// not set at all; if the chosen one has no URI, the first iproto.listen URI a
// client can connect to.
func shardingAddr(vars map[string]string, scopes ...IProto) (string, error) {
	advertise := func(get func(IProto) *AdvertiseURI) (uri string, set bool) {
		for _, scope := range scopes {
			if a := get(scope); a != nil {
				set = true
				if uri == "" {
					uri = a.URI
				}
			}
		}

		return uri, set
	}

	uri, set := advertise(func(p IProto) *AdvertiseURI { return p.Advertise.Sharding })
	if !set {
		uri, _ = advertise(func(p IProto) *AdvertiseURI { return p.Advertise.Peer })
	}
	if uri != "" {
		return applyVars(uri, vars)
	}

	var listen []Listen
	for _, scope := range scopes {
		if scope.Listen != nil {
			listen = scope.Listen
			break
		}
	}

	for _, l := range listen {
		uri, err := applyVars(l.URI, vars)
		if err != nil {
			return "", err
		}

		if suitableToConnect(uri) {
			return uri, nil
		}
	}

	return "", fmt.Errorf("no suitable URI to connect in iproto.advertise or iproto.listen")
}

var templateVar = regexp.MustCompile(`{{ *(.*?) *}}`)

// applyVars substitutes {{ instance_name }}, {{ replicaset_name }} and
// {{ group_name }}, as Tarantool does in its config.
func applyVars(s string, vars map[string]string) (string, error) {
	var err error

	result := templateVar.ReplaceAllStringFunc(s, func(match string) string {
		name := templateVar.FindStringSubmatch(match)[1]
		value, ok := vars[name]
		if !ok && err == nil {
			err = fmt.Errorf("unknown variable %q in %q", name, s)
		}

		return value
	})

	return result, err
}

// suitableToConnect rejects listen URIs that only make sense for bind(), as
// Tarantool does: any address (0.0.0.0, ::) and a zero port.
func suitableToConnect(uri string) bool {
	if strings.HasPrefix(uri, "unix/:") || strings.HasPrefix(uri, "unix:") {
		return true
	}

	host, port, err := net.SplitHostPort(uri)
	if err != nil {
		return true
	}

	return host != "0.0.0.0" && host != "::" && port != "0"
}

func firstNonNil[T any](values ...[]T) []T {
	for _, v := range values {
		if v != nil {
			return v
		}
	}

	return nil
}

// defaultShardingWeight is Tarantool's default for sharding.weight.
const defaultShardingWeight = 1

// shardingWeight returns the first weight set, from the most specific scope
// to the least specific one.
func shardingWeight(weights ...*float64) float64 {
	for _, weight := range weights {
		if weight != nil {
			return *weight
		}
	}

	return defaultShardingWeight
}
