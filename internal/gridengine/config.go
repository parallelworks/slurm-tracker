package gridengine

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
)

// Config maps Grid Engine accounting data to ACTIVATE allocations and SKUs.
type Config struct {
	// GroupBy lists the record fields tried in order to find an allocation:
	// project, department, group, account, or owner.
	GroupBy []string `json:"groupBy"`

	// Allocations maps a GroupBy value to an allocation name.
	Allocations map[string]string `json:"allocations"`

	// DefaultAllocation is used when no GroupBy value is mapped. Leave it
	// empty to report unmapped usage without posting it.
	DefaultAllocation string `json:"defaultAllocation"`

	// Queues maps a cluster queue to a SKU code.
	Queues map[string]string `json:"queues"`

	// DefaultSku is used when a queue is not mapped.
	DefaultSku string `json:"defaultSku"`

	// Cluster is recorded on every usage event.
	Cluster string `json:"cluster"`
}

var groupFields = map[string]func(*Record) string{
	"project":    func(r *Record) string { return r.Project },
	"department": func(r *Record) string { return r.Department },
	"group":      func(r *Record) string { return r.Group },
	"account":    func(r *Record) string { return r.Account },
	"owner":      func(r *Record) string { return r.Owner },
}

// LoadConfig reads a configuration file.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}
	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config file %s: %w", path, err)
	}
	if len(cfg.GroupBy) == 0 {
		cfg.GroupBy = []string{"project", "department", "group"}
	}
	for _, name := range cfg.GroupBy {
		if _, ok := groupFields[name]; !ok {
			return nil, fmt.Errorf("config file %s: unknown groupBy field %q", path, name)
		}
	}
	return &cfg, nil
}

// Target returns the allocation and SKU a record is billed to. Either is empty
// when the configuration has no mapping for it.
func (c *Config) Target(r *Record) (allocation, sku string) {
	for _, name := range c.GroupBy {
		if a, ok := c.Allocations[groupFields[name](r)]; ok {
			allocation = a
			break
		}
	}
	if allocation == "" {
		allocation = c.DefaultAllocation
	}
	sku = c.Queues[r.Queue]
	if sku == "" {
		sku = c.DefaultSku
	}
	return allocation, sku
}
