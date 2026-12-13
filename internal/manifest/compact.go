package manifest

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"gopkg.in/yaml.v3"
)

type compactManifest struct {
	SingleHost     bool                     `yaml:"single_host"`
	Version        Version                  `yaml:"version"`
	ClusterID      string                   `yaml:"cluster_id"`
	EnginesPerNode *integer                 `yaml:"engines_per_node"`
	Defaults       nodeSettings             `yaml:"defaults"`
	Profiles       map[string]engineProfile `yaml:"engine_profiles"`
	Nodes          map[string]compactNode   `yaml:"nodes"`
	Sets           []shardSet               `yaml:"shard_sets"`
}

type integer int

func (i *integer) UnmarshalYAML(node *yaml.Node) error {
	if node.ShortTag() != "!!int" {
		return fmt.Errorf("line %d: expected integer", node.Line)
	}
	return node.Decode((*int)(i))
}

type yamlText string

func (v *yamlText) UnmarshalYAML(node *yaml.Node) error {
	if node.ShortTag() != "!!str" {
		return fmt.Errorf("line %d: expected a string", node.Line)
	}
	return node.Decode((*string)(v))
}

func validateYAMLKeys(node *yaml.Node) error {
	if node.Kind == yaml.MappingNode {
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			if tag := key.ShortTag(); tag != "!!str" && tag != "!!merge" {
				return fmt.Errorf("line %d: expected a string key", key.Line)
			}
		}
	}
	for _, child := range node.Content {
		if err := validateYAMLKeys(child); err != nil {
			return err
		}
	}
	return nil
}

type stringList []string

func (list *stringList) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.SequenceNode {
		return fmt.Errorf("line %d: expected a list of strings", node.Line)
	}
	for _, item := range node.Content {
		if item.Kind == yaml.AliasNode {
			item = item.Alias
		}
		if item.ShortTag() != "!!str" {
			return fmt.Errorf("line %d: expected a string", item.Line)
		}
	}
	return node.Decode((*[]string)(list))
}

type engineProfile struct {
	Command stringList `yaml:"command"`
}

type nodeSettings struct {
	RestartDelay    *Duration `yaml:"restart_delay"`
	ShutdownTimeout *Duration `yaml:"shutdown_timeout"`
	ListenHost      *yamlText `yaml:"listen_host"`
	ReplPort        *integer  `yaml:"repl_port"`
	EnginePort      *integer  `yaml:"engine_port"`
	MetricsPort     *integer  `yaml:"metrics_port"`
	DataDir         *yamlText `yaml:"data_dir"`
	LogDir          *yamlText `yaml:"log_dir"`
}

type compactNode struct {
	nodeSettings     `yaml:",inline"`
	ConnectHost      *yamlText           `yaml:"connect_host"`
	ProfileOverrides map[string]yamlText `yaml:"profile_overrides"`
}

type shardSet struct {
	IDs       shardIDs               `yaml:"ids"`
	Profile   yamlText               `yaml:"profile"`
	Placement *manualPlacement       `yaml:"placement"`
	Columns   map[string]shardColumn `yaml:"columns"`
}

type shardIDs struct {
	list      stringList
	generator *shardRange
}

type shardRange struct {
	Prefix yamlText `yaml:"prefix"`
	First  integer  `yaml:"first"`
	Count  integer  `yaml:"count"`
}

func (ids *shardIDs) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.SequenceNode:
		return ids.list.UnmarshalYAML(node)
	case yaml.MappingNode:
		for i := 0; i < len(node.Content); i += 2 {
			key := node.Content[i]
			switch key.Value {
			case "prefix", "first", "count":
			default:
				return fmt.Errorf("line %d: unknown ids field %q", key.Line, key.Value)
			}
		}
		ids.generator = new(shardRange)
		return node.Decode(ids.generator)
	default:
		return fmt.Errorf("line %d: expected shard IDs or a range", node.Line)
	}
}

func (ids shardIDs) expand() ([]string, error) {
	if ids.generator == nil {
		if len(ids.list) == 0 {
			return nil, errors.New("requires at least one shard ID")
		}
		return slices.Sorted(slices.Values(ids.list)), nil
	}
	r := ids.generator
	if strings.TrimSpace(string(r.Prefix)) == "" || r.First < 0 || r.Count < 1 {
		return nil, errors.New("requires a prefix, first >= 0 and count >= 1")
	}
	if r.Count > 65535 || r.First > math.MaxInt-(r.Count-1) {
		return nil, errors.New("shard range exceeds supported ports or integer range")
	}
	width := len(strconv.Itoa(int(r.First + r.Count - 1)))
	names := make([]string, r.Count)
	for i := range names {
		names[i] = fmt.Sprintf("%s%0*d", r.Prefix, width, int(r.First)+i)
	}
	return names, nil
}

type manualPlacement struct {
	Voters stringList `yaml:"voters"`
}

type shardColumn struct {
	Profile          *yamlText                  `yaml:"profile"`
	ReplicaOverrides map[string]replicaOverride `yaml:"replica_overrides"`
}

type replicaOverride struct {
	Profile yamlText `yaml:"profile"`
}

type compactReplica struct {
	nodeID, columnID, profile string
}

func (c compactManifest) expand() (Manifest, error) {
	m := Manifest{Version: c.Version, ClusterID: c.ClusterID}
	if c.Version != 1 {
		return m, fmt.Errorf("expected manifest version 1, got %d", c.Version)
	}
	if strings.TrimSpace(c.ClusterID) == "" || len(c.Profiles) == 0 || len(c.Sets) == 0 {
		return m, errors.New("cluster_id, engine_profiles and shard_sets are required")
	}
	if c.EnginesPerNode != nil && *c.EnginesPerNode < 1 {
		return m, errors.New("engines_per_node must be positive")
	}
	if err := c.validateProfiles(); err != nil {
		return m, err
	}
	placements, assignments, err := c.place()
	if err != nil {
		return m, err
	}
	for id := range c.Nodes {
		if _, exists := assignments[id]; !exists {
			assignments[id] = "nodes." + id
		}
	}
	nodes := make(map[string]compactNode, len(assignments))
	sockets := make(map[networkPort]string)
	for nodeIndex, id := range slices.Sorted(maps.Keys(assignments)) {
		node := c.Nodes[id]
		node.nodeSettings = node.withDefaults(c.Defaults)
		if c.SingleHost {
			node.ConnectHost = node.ListenHost
			if node.ReplPort != nil {
				port := *node.ReplPort + integer(nodeIndex)
				node.ReplPort = &port
			}
		}
		if node.ConnectHost == nil {
			host := yamlText(id)
			node.ConnectHost = &host
		}
		expanded, err := node.expand(id)
		if err != nil {
			return m, err
		}
		if err := claimPort(sockets, string(*node.ConnectHost), int(*node.ReplPort), "nodes."+id+".repl_port"); err != nil {
			return m, err
		}
		nodes[id] = node
		m.Nodes = append(m.Nodes, expanded)
	}
	replicaIndex := 0
	for index, id := range slices.Sorted(maps.Keys(placements)) {
		shard := Shard{ID: id}
		placements := placements[id]
		slices.SortFunc(placements, func(a, b compactReplica) int { return cmp.Compare(a.nodeID, b.nodeID) })
		for _, placement := range placements {
			// On a shared host even replicas of the same shard need distinct ports.
			portOffset := index
			if c.SingleHost {
				portOffset = replicaIndex
			}
			replicaIndex++
			replica, err := c.expandReplica(id, portOffset, placement, nodes[placement.nodeID], sockets)
			if err != nil {
				return m, err
			}
			shard.Replicas = append(shard.Replicas, replica)
		}
		m.Shards = append(m.Shards, shard)
	}
	return m, nil
}

func (c compactManifest) requireProfile(path string, name yamlText) error {
	if _, ok := c.Profiles[string(name)]; !ok {
		return fmt.Errorf("%s references unknown engine profile %q", path, name)
	}
	return nil
}

func (c compactManifest) validateProfiles() error {
	if err := c.Defaults.validate("defaults"); err != nil {
		return err
	}
	if c.SingleHost {
		ip, err := netip.ParseAddr(string(value(c.Defaults.ListenHost)))
		if err != nil || !ip.IsLoopback() {
			return errors.New("single_host requires a loopback IP in defaults.listen_host")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(c.Profiles)) {
		path := "engine_profiles." + name + ".command"
		if strings.TrimSpace(name) == "" {
			return errors.New("engine profile name is required")
		}
		command := c.Profiles[name].Command
		if len(command) == 0 || strings.TrimSpace(command[0]) == "" {
			return fmt.Errorf("%s must start with an executable", path)
		}
		for i, arg := range command {
			if _, err := substitute(fmt.Sprintf("%s[%d]", path, i), arg, replicaVariables("node", "shard", "0.0.0.0", 8000, "0.0.0.0:12000")); err != nil {
				return err
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(c.Nodes)) {
		node := c.Nodes[id]
		path := "nodes." + id
		if c.SingleHost && (node.ListenHost != nil || node.ConnectHost != nil) {
			return fmt.Errorf("%s cannot override hosts in single_host mode", path)
		}
		if err := node.nodeSettings.validate(path); err != nil {
			return err
		}
		for _, from := range slices.Sorted(maps.Keys(node.ProfileOverrides)) {
			key := path + ".profile_overrides." + from
			if err := c.requireProfile(key, yamlText(from)); err != nil {
				return err
			}
			if err := c.requireProfile(key, node.ProfileOverrides[from]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c compactManifest) place() (map[string][]compactReplica, map[string]string, error) {
	placements := make(map[string][]compactReplica)
	assigned := make(map[string]string)
	for i, set := range c.Sets {
		if set.Placement != nil {
			for _, voter := range set.Placement.Voters {
				assigned[voter] = fmt.Sprintf("shard_sets[%d].placement.voters (%q)", i, voter)
			}
		}
	}
	for i, set := range c.Sets {
		path := fmt.Sprintf("shard_sets[%d]", i)
		ids, err := set.IDs.expand()
		if err != nil {
			return nil, nil, fmt.Errorf("%s.ids: %w", path, err)
		}
		for _, id := range ids {
			if strings.TrimSpace(id) == "" {
				return nil, nil, fmt.Errorf("%s.ids contains an empty shard ID", path)
			}
			if _, exists := placements[id]; exists {
				return nil, nil, fmt.Errorf("%s.ids contains duplicate shard ID %q", path, id)
			}
			placements[id] = nil
		}
		if len(placements) > 65535 {
			return nil, nil, errors.New("shard_sets exceed the available range of engine ports")
		}
		columns, err := c.columns(path, set, ids)
		if err != nil {
			return nil, nil, err
		}
		if set.Placement != nil {
			for _, id := range ids {
				for _, column := range columns {
					placements[id] = append(placements[id], c.selectProfile(set, column, column, id))
				}
			}
			continue
		}
		if c.EnginesPerNode == nil {
			return nil, nil, fmt.Errorf("%s: engines_per_node is required for automatic placement", path)
		}
		for group := range slices.Chunk(ids, int(*c.EnginesPerNode)) {
			first, last := group[0], group[len(group)-1]
			for _, column := range columns {
				node := generatedNodeID(first, last, column)
				source := fmt.Sprintf("%s (shards %q through %q, column %q)", path, first, last, column)
				if previous, exists := assigned[node]; exists {
					return nil, nil, fmt.Errorf("node ID %q conflicts between %s and %s", node, previous, source)
				}
				assigned[node] = source
				for _, id := range group {
					placements[id] = append(placements[id], c.selectProfile(set, node, column, id))
				}
			}
		}
	}
	return placements, assigned, nil
}

func generatedNodeID(first, last, column string) string {
	if first == last {
		return first + "-" + column
	}
	prefix := strings.TrimRight(first, "0123456789")
	lastPrefix := strings.TrimRight(last, "0123456789")
	if first != prefix && last != lastPrefix && prefix == lastPrefix {
		last = last[len(prefix):]
	}
	return first + "-" + last + "-" + column
}

func (c compactManifest) columns(path string, set shardSet, ids []string) ([]string, error) {
	if err := c.requireProfile(path+".profile", set.Profile); err != nil {
		return nil, err
	}
	columns := slices.Sorted(maps.Keys(set.Columns))
	if set.Placement != nil {
		columns = slices.Sorted(slices.Values(set.Placement.Voters))
		if len(columns) == 0 {
			return nil, fmt.Errorf("%s.placement.voters requires at least one node", path)
		}
		if len(slices.Compact(slices.Clone(columns))) != len(columns) {
			return nil, fmt.Errorf("%s.placement.voters contains duplicate node IDs", path)
		}
	}
	if len(columns) == 0 {
		return nil, fmt.Errorf("%s.columns is required for automatic placement", path)
	}
	for _, id := range columns {
		if strings.TrimSpace(id) == "" {
			return nil, fmt.Errorf("%s contains an empty column name or voter ID", path)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(set.Columns)) {
		key := path + ".columns." + id
		if _, found := slices.BinarySearch(columns, id); !found {
			return nil, fmt.Errorf("%s does not reference a voter", key)
		}
		column := set.Columns[id]
		if column.Profile != nil {
			if err := c.requireProfile(key+".profile", *column.Profile); err != nil {
				return nil, err
			}
		}
		for _, shard := range slices.Sorted(maps.Keys(column.ReplicaOverrides)) {
			override := key + ".replica_overrides." + shard
			if _, found := slices.BinarySearch(ids, shard); !found {
				return nil, fmt.Errorf("%s does not reference a shard in this set", override)
			}
			if err := c.requireProfile(override+".profile", column.ReplicaOverrides[shard].Profile); err != nil {
				return nil, err
			}
		}
	}
	return columns, nil
}

func (c compactManifest) selectProfile(set shardSet, nodeID, columnID, shardID string) compactReplica {
	nodeProfile := c.Nodes[nodeID].ProfileOverrides[string(set.Profile)]
	column := set.Columns[columnID]
	profile := cmp.Or(column.ReplicaOverrides[shardID].Profile, value(column.Profile), nodeProfile, set.Profile)
	return compactReplica{nodeID: nodeID, columnID: columnID, profile: string(profile)}
}

func value[T any](field *T) T {
	if field != nil {
		return *field
	}
	var zero T
	return zero
}

func (n nodeSettings) withDefaults(d nodeSettings) nodeSettings {
	return nodeSettings{
		RestartDelay: cmp.Or(n.RestartDelay, d.RestartDelay), ShutdownTimeout: cmp.Or(n.ShutdownTimeout, d.ShutdownTimeout),
		ListenHost: cmp.Or(n.ListenHost, d.ListenHost), ReplPort: cmp.Or(n.ReplPort, d.ReplPort),
		EnginePort: cmp.Or(n.EnginePort, d.EnginePort), MetricsPort: cmp.Or(n.MetricsPort, d.MetricsPort),
		DataDir: cmp.Or(n.DataDir, d.DataDir), LogDir: cmp.Or(n.LogDir, d.LogDir),
	}
}

func (n nodeSettings) validate(path string) error {
	for _, port := range []struct {
		name string
		val  *integer
	}{{"repl_port", n.ReplPort}, {"engine_port", n.EnginePort}, {"metrics_port", n.MetricsPort}} {
		if port.val != nil && (*port.val < 1 || *port.val > 65535) {
			return fmt.Errorf("%s.%s must be between 1 and 65535", path, port.name)
		}
	}
	if n.RestartDelay != nil && n.RestartDelay.Duration <= 0 {
		return fmt.Errorf("%s.restart_delay must be positive", path)
	}
	if n.ShutdownTimeout != nil && n.ShutdownTimeout.Duration <= 0 {
		return fmt.Errorf("%s.shutdown_timeout must be positive", path)
	}
	if n.ListenHost != nil {
		if err := validateHost(string(*n.ListenHost)); err != nil {
			return fmt.Errorf("%s.listen_host: %w", path, err)
		}
	}
	if n.DataDir != nil {
		if _, err := substitute(path+".data_dir", string(*n.DataDir), map[string]string{"node_id": "node", "shard_id": "shard"}); err != nil {
			return err
		}
	}
	if n.LogDir != nil {
		if _, err := substitute(path+".log_dir", string(*n.LogDir), map[string]string{"node_id": "node"}); err != nil {
			return err
		}
	}
	return nil
}

func (n compactNode) expand(id string) (Node, error) {
	path := "nodes." + id
	if n.ListenHost == nil || n.ReplPort == nil {
		return Node{}, fmt.Errorf("%s requires listen_host and repl_port", path)
	}
	if err := validateHost(string(*n.ConnectHost)); err != nil {
		return Node{}, fmt.Errorf("%s.connect_host: %w", path, err)
	}
	logDir, err := substitute(path+".log_dir", string(value(n.LogDir)), map[string]string{"node_id": id})
	if err != nil {
		return Node{}, err
	}
	port := strconv.Itoa(int(*n.ReplPort))
	return Node{ID: id, Repl: Repl{
		ListenAddr: net.JoinHostPort(string(*n.ListenHost), port), ConnectAddr: net.JoinHostPort(string(*n.ConnectHost), port), LogDir: logDir,
	}}, nil
}

func validateHost(host string) error {
	if _, err := netip.ParseAddr(host); err == nil {
		return nil
	}
	if host == "" || strings.ContainsAny(host, ":/[]") || strings.ContainsFunc(host, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) {
		return fmt.Errorf("expected a DNS name or IP without a port, got %q", host)
	}
	return nil
}

func (c compactManifest) expandReplica(id string, portOffset int, p compactReplica, n compactNode, sockets map[networkPort]string) (Replica, error) {
	label := fmt.Sprintf("shard %q, column %q on node %q", id, p.columnID, p.nodeID)
	if n.EnginePort == nil || n.RestartDelay == nil || n.ShutdownTimeout == nil || strings.TrimSpace(string(value(n.DataDir))) == "" {
		return Replica{}, fmt.Errorf("%s requires engine_port, data_dir, restart_delay and shutdown_timeout", label)
	}
	enginePort := int(*n.EnginePort) + portOffset
	if err := claimPort(sockets, string(*n.ConnectHost), enginePort, label+" engine_port"); err != nil {
		return Replica{}, err
	}
	dataDir, err := substitute("nodes."+p.nodeID+".data_dir", string(*n.DataDir), map[string]string{"node_id": p.nodeID, "shard_id": id})
	if err != nil {
		return Replica{}, err
	}
	metricsAddr := ""
	command := slices.Clone(c.Profiles[p.profile].Command)
	if slices.ContainsFunc(command, func(arg string) bool { return strings.Contains(arg, "{metrics_listen_addr}") }) {
		if n.MetricsPort == nil {
			return Replica{}, fmt.Errorf("%s needs metrics_port for engine_profiles.%s.command", label, p.profile)
		}
		metricsPort := int(*n.MetricsPort) + portOffset
		if err := claimPort(sockets, string(*n.ConnectHost), metricsPort, label+" metrics_port"); err != nil {
			return Replica{}, err
		}
		metricsAddr = net.JoinHostPort(string(*n.ListenHost), strconv.Itoa(metricsPort))
	}
	vars := replicaVariables(p.nodeID, id, string(*n.ListenHost), enginePort, metricsAddr)
	for i, arg := range command {
		command[i], err = substitute(fmt.Sprintf("engine_profiles.%s.command[%d]", p.profile, i), arg, vars)
		if err != nil {
			return Replica{}, err
		}
	}
	return Replica{NodeID: p.nodeID, ColumnID: p.columnID, DataDir: dataDir, Engine: Engine{
		ConnectAddr: net.JoinHostPort(string(*n.ConnectHost), strconv.Itoa(enginePort)), Command: command,
		RestartDelay: *n.RestartDelay, ShutdownTimeout: *n.ShutdownTimeout,
	}}, nil
}

type networkPort struct {
	host string
	port int
}

func claimPort(ports map[networkPort]string, host string, port int, field string) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("%s: computed port %d must be between 1 and 65535", field, port)
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	}
	socket := networkPort{host, port}
	if previous, exists := ports[socket]; exists {
		return fmt.Errorf("%s and %s share port %d on host %q", previous, field, port, host)
	}
	ports[socket] = field
	return nil
}

func replicaVariables(node, shard, listen string, port int, metrics string) map[string]string {
	return map[string]string{"node_id": node, "shard_id": shard, "listen_host": listen,
		"engine_port": strconv.Itoa(port), "metrics_listen_addr": metrics}
}

func substitute(field, input string, vars map[string]string) (string, error) {
	if strings.ContainsRune(input, 0) {
		return "", fmt.Errorf("%s contains a NUL byte", field)
	}
	var result strings.Builder
	for {
		i := strings.IndexAny(input, "{}")
		if i < 0 {
			result.WriteString(input)
			return result.String(), nil
		}
		result.WriteString(input[:i])
		if input[i] == '}' {
			return "", fmt.Errorf("%s: unexpected } in template", field)
		}
		name, tail, closed := strings.Cut(input[i+1:], "}")
		if !closed {
			return "", fmt.Errorf("%s: unclosed substitution", field)
		}
		v, ok := vars[name]
		if !ok {
			return "", fmt.Errorf("%s: unknown substitution {%s}", field, name)
		}
		result.WriteString(v)
		input = tail
	}
}
