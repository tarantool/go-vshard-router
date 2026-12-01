package tarantool3

// ----- Tarantool 3 configuration -----

// Config is the part of a Tarantool 3 cluster configuration the router needs,
// see https://www.tarantool.io/en/doc/latest/reference/configuration/configuration_reference/.
//
// Options that Tarantool lets set at several scopes are read at each of them,
// and the most specific one wins: instance, replicaset, group, global.
type Config struct {
	Sharding Sharding         `yaml:"sharding"`
	IProto   IProto           `yaml:"iproto"`
	Groups   map[string]Group `yaml:"groups"`
}

// Group is a group of replicasets. Its name does not matter: replicasets with
// the storage sharding role are storages in any group.
type Group struct {
	App         App                   `yaml:"app"`
	Sharding    Sharding              `yaml:"sharding"`
	IProto      IProto                `yaml:"iproto"`
	Replication Replication           `yaml:"replication"`
	Replicasets map[string]Replicaset `yaml:"replicasets"`
}

// App - general information about the module
type App struct {
	Module string `yaml:"module"`
}

// Sharding configuration
type Sharding struct {
	// Roles are the sharding roles of a replicaset: router, storage and
	// rebalancer. Tarantool accepts them globally, in a group or in a
	// replicaset.
	Roles []string `yaml:"roles"`
	// Weight is the relative amount of data a replicaset stores. Tarantool
	// accepts it globally, in a group or in a replicaset, and the most
	// specific one wins; it defaults to 1.
	Weight *float64 `yaml:"weight"`
}

// Replication configuration
type Replication struct {
	Failover string `yaml:"failover"`
}

// Replicaset configuration
type Replicaset struct {
	Leader    string              `yaml:"leader"`
	Sharding  Sharding            `yaml:"sharding"`
	IProto    IProto              `yaml:"iproto"`
	Instances map[string]Instance `yaml:"instances"`
}

// Instance in the Replicaset
type Instance struct {
	IProto IProto `yaml:"iproto"`
}

// IProto configuration
type IProto struct {
	Listen    []Listen  `yaml:"listen"`
	Advertise Advertise `yaml:"advertise"`
}

// Listen configuration (URI for connection)
type Listen struct {
	URI string `yaml:"uri"`
}

// Advertise holds the URIs an instance advertises to other members of the
// cluster. vshard connects to a storage by its sharding URI.
type Advertise struct {
	Peer     *AdvertiseURI `yaml:"peer"`
	Sharding *AdvertiseURI `yaml:"sharding"`
}

// AdvertiseURI is an advertised URI. Only its address is used: the router
// connects with the credentials from its own config.
type AdvertiseURI struct {
	URI string `yaml:"uri"`
}
