package tarantool3

import (
	"testing"

	"github.com/stretchr/testify/require"
)

var storageRole = Sharding{Roles: []string{"storage"}}

func listenOn(uris ...string) IProto {
	listen := make([]Listen, 0, len(uris))
	for _, uri := range uris {
		listen = append(listen, Listen{URI: uri})
	}

	return IProto{Listen: listen}
}

// addrs converts cfg and returns the address of every instance by its name,
// and the names of the replicasets.
func addrs(t *testing.T, cfg Config) (map[string]string, []string) {
	t.Helper()

	topology, err := cfg.Convert()
	require.NoError(t, err)

	result := make(map[string]string)
	names := make([]string, 0, len(topology))
	for rs, instances := range topology {
		names = append(names, rs.Name)
		for _, instance := range instances {
			result[instance.Name] = instance.Addr
		}
	}

	return result, names
}

func TestConvert_ShardingWeight(t *testing.T) {
	weight := func(w float64) *float64 { return &w }
	instances := map[string]Instance{
		"i": {IProto: listenOn("127.0.0.1:3301")},
	}
	weights := func(cfg Config) map[string]float64 {
		t.Helper()
		topology, err := cfg.Convert()
		require.NoError(t, err)
		result := make(map[string]float64, len(topology))
		for rs := range topology {
			result[rs.Name] = rs.Weight
		}
		return result
	}

	t.Run("default", func(t *testing.T) {
		cfg := Config{Groups: map[string]Group{"storages": {
			Sharding:    storageRole,
			Replicasets: map[string]Replicaset{"a": {Instances: instances}},
		}}}
		require.Equal(t, map[string]float64{"a": 1}, weights(cfg))
	})

	t.Run("most specific scope wins", func(t *testing.T) {
		cfg := Config{
			Sharding: Sharding{Weight: weight(2)},
			Groups: map[string]Group{"storages": {
				Sharding: Sharding{Roles: []string{"storage"}, Weight: weight(3)},
				Replicasets: map[string]Replicaset{
					"group":      {Instances: instances},
					"replicaset": {Sharding: Sharding{Weight: weight(4)}, Instances: instances},
					"zero":       {Sharding: Sharding{Weight: weight(0)}, Instances: instances},
				},
			}},
		}
		require.Equal(t, map[string]float64{"group": 3, "replicaset": 4, "zero": 0}, weights(cfg))
	})

	t.Run("global", func(t *testing.T) {
		cfg := Config{
			Sharding: Sharding{Weight: weight(2)},
			Groups: map[string]Group{"storages": {
				Sharding:    storageRole,
				Replicasets: map[string]Replicaset{"a": {Instances: instances}},
			}},
		}
		require.Equal(t, map[string]float64{"a": 2}, weights(cfg))
	})
}

// Group names are arbitrary: storages are the replicasets with the storage
// sharding role, set in any scope.
func TestConvert_StorageRole(t *testing.T) {
	instance := func(addr string) map[string]Instance {
		return map[string]Instance{addr: {IProto: listenOn(addr)}}
	}

	cfg := Config{
		Sharding: Sharding{Roles: []string{"storage", "rebalancer"}},
		Groups: map[string]Group{
			"routers": {
				Sharding:    Sharding{Roles: []string{"router"}},
				Replicasets: map[string]Replicaset{"router": {Instances: instance("r:1")}},
			},
			"hot": {
				// Inherits the global roles.
				Replicasets: map[string]Replicaset{"hot-a": {Instances: instance("h:1")}},
			},
			"mixed": {
				Sharding: Sharding{Roles: []string{"router"}},
				Replicasets: map[string]Replicaset{
					"mixed-router":  {Instances: instance("m:1")},
					"mixed-storage": {Sharding: storageRole, Instances: instance("m:2")},
					"mixed-none":    {Sharding: Sharding{Roles: []string{}}, Instances: instance("m:3")},
				},
			},
		},
	}

	_, names := addrs(t, cfg)
	require.ElementsMatch(t, []string{"hot-a", "mixed-storage"}, names)
}

func TestConvert_NoStorages(t *testing.T) {
	cfg := Config{Groups: map[string]Group{"routers": {
		Sharding: Sharding{Roles: []string{"router"}},
		Replicasets: map[string]Replicaset{"router": {Instances: map[string]Instance{
			"router-001": {IProto: listenOn("127.0.0.1:3301")},
		}}},
	}}}

	_, err := cfg.Convert()
	require.EqualError(t, err, "no replicaset has the storage sharding role")
}

func TestConvert_Addr(t *testing.T) {
	storages := func(cfg Config, rs Replicaset) Config {
		cfg.Groups = map[string]Group{"storages": {
			Sharding:    storageRole,
			IProto:      cfg.Groups["storages"].IProto,
			Replicasets: map[string]Replicaset{"rs": rs},
		}}
		return cfg
	}

	t.Run("listen is inherited and templated", func(t *testing.T) {
		cfg := storages(Config{
			IProto: listenOn("unix/:./var/run/{{ instance_name }}.iproto"),
		}, Replicaset{Instances: map[string]Instance{
			"a": {},
			"b": {IProto: listenOn("127.0.0.1:3302")},
		}})

		result, _ := addrs(t, cfg)
		require.Equal(t, map[string]string{
			"a": "unix/:./var/run/a.iproto",
			"b": "127.0.0.1:3302",
		}, result)
	})

	t.Run("unsuitable listen URIs are skipped", func(t *testing.T) {
		cfg := storages(Config{}, Replicaset{Instances: map[string]Instance{
			"a": {IProto: listenOn("0.0.0.0:3301", "[::]:3301", "localhost:0", "10.0.0.1:3301")},
		}})

		result, _ := addrs(t, cfg)
		require.Equal(t, map[string]string{"a": "10.0.0.1:3301"}, result)
	})

	t.Run("advertise sharding wins", func(t *testing.T) {
		cfg := storages(Config{
			IProto: IProto{Advertise: Advertise{
				Peer:     &AdvertiseURI{URI: "peer:3301"},
				Sharding: &AdvertiseURI{URI: "{{ instance_name }}.{{ replicaset_name }}.{{ group_name }}:3301"},
			}},
		}, Replicaset{Instances: map[string]Instance{
			"a": {IProto: listenOn("127.0.0.1:3301")},
		}})

		result, _ := addrs(t, cfg)
		require.Equal(t, map[string]string{"a": "a.rs.storages:3301"}, result)
	})

	t.Run("advertise peer is used without advertise sharding", func(t *testing.T) {
		cfg := storages(Config{
			IProto: IProto{Advertise: Advertise{Peer: &AdvertiseURI{URI: "peer:3301"}}},
		}, Replicaset{Instances: map[string]Instance{
			"a": {IProto: listenOn("127.0.0.1:3301")},
		}})

		result, _ := addrs(t, cfg)
		require.Equal(t, map[string]string{"a": "peer:3301"}, result)
	})

	// As in Tarantool, advertise.sharding with a login only still takes the
	// place of advertise.peer, and the address comes from listen.
	t.Run("advertise sharding without URI falls back to listen", func(t *testing.T) {
		cfg := storages(Config{
			IProto: IProto{Advertise: Advertise{
				Peer:     &AdvertiseURI{URI: "peer:3301"},
				Sharding: &AdvertiseURI{},
			}},
		}, Replicaset{Instances: map[string]Instance{
			"a": {IProto: listenOn("127.0.0.1:3301")},
		}})

		result, _ := addrs(t, cfg)
		require.Equal(t, map[string]string{"a": "127.0.0.1:3301"}, result)
	})

	t.Run("no URI", func(t *testing.T) {
		cfg := storages(Config{}, Replicaset{Instances: map[string]Instance{
			"a": {IProto: listenOn("0.0.0.0:3301")},
		}})

		_, err := cfg.Convert()
		require.EqualError(t, err,
			`instance "a": no suitable URI to connect in iproto.advertise or iproto.listen`)
	})

	t.Run("unknown variable", func(t *testing.T) {
		cfg := storages(Config{}, Replicaset{Instances: map[string]Instance{
			"a": {IProto: listenOn("{{ host }}:3301")},
		}})

		_, err := cfg.Convert()
		require.EqualError(t, err, `instance "a": unknown variable "host" in "{{ host }}:3301"`)
	})
}
