package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"

	"github.com/redpanda-data/benthos/v4/public/service"
	"gopkg.in/yaml.v3"

	"github.com/AhmedShady/redpanda-connect-restate/internal/output"
)

const usage = "Usage: restate-connect {lint|check} <pipeline.yaml>"

const (
	maxOutputVisits = 4096
	maxOutputDepth  = 128
)

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "help" || args[0] == "--help" || args[0] == "-h") {
		fmt.Fprintln(stdout, usage)
		return 0
	}
	if len(args) != 2 || (args[0] != "lint" && args[0] != "check") {
		fmt.Fprintln(stderr, usage)
		return 2
	}
	pipeline, err := os.ReadFile(args[1])
	if err != nil {
		fmt.Fprintln(stderr, "Cannot read pipeline YAML")
		return 1
	}
	configs, err := readConfigs(pipeline)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}

	result := 0
	for _, item := range configs {
		if args[0] == "lint" {
			err = output.ValidateConfig(item.config)
			if err == nil {
				if item.checkProcessors {
					fmt.Fprintf(stderr, "%s: processor errors can be lost over RPC. Clear the event ID first and set it in metadata only after successful processing.\n", item.path)
				}
				fmt.Fprintf(stdout, "%s: Restate output configuration valid\n", item.path)
			}
		} else {
			err = output.CheckConnection(ctx, item.config, func(message string) {
				fmt.Fprintf(stdout, "%s: %s\n", item.path, message)
			})
		}
		if err != nil {
			fmt.Fprintf(stderr, "%s: %v\n", item.path, err)
			result = 1
		}
	}
	return result
}

type restateBlock struct {
	path            string
	config          output.Config
	checkProcessors bool
}

func readConfigs(pipeline []byte) ([]restateBlock, error) {
	// Use Connect's interpolation rules for both the environment check and the
	// values. In particular, ${! ... } is a runtime Bloblang expression.
	schema := new(service.ConfigSchema)
	schema.SetEnvironment(service.GlobalEnvironment())
	schema.Fields(
		service.NewOutputField("output").Optional(),
		service.NewOutputListField("output_resources").Optional(),
		service.NewObjectField("pipeline", service.NewAnyListField("processors").Optional()).Optional(),
	)
	// The directive skips Benthos's component walk after it checks environment
	// interpolation. Our output walk below limits alias expansion.
	lints, err := schema.NewStreamConfigLinter().LintYAML(append([]byte("# BENTHOS LINT DISABLE\n"), pipeline...))
	for _, lint := range lints {
		switch lint.Type {
		case service.LintMissingEnvVar:
			return nil, errors.New("required pipeline environment variables are missing")
		case service.LintFailedRead:
			return nil, errors.New("pipeline YAML must be valid UTF-8")
		}
	}
	if err != nil {
		return nil, errors.New("invalid pipeline YAML or environment interpolation")
	}
	query, err := schema.NewConfigQuerier().ParseYAML(string(pipeline))
	if err != nil {
		return nil, errors.New("invalid pipeline YAML")
	}

	collector := outputCollector{active: make(map[*yaml.Node]bool)}
	if field, err := query.FieldAtPath("output"); err == nil {
		value, _ := field.FieldAny()
		node, _ := value.(*yaml.Node)
		if err := collector.collect("output", node); err != nil {
			return nil, err
		}
	}
	if field, err := query.FieldAtPath("output_resources"); err == nil {
		value, _ := field.FieldAny()
		resources, ok := value.([]any)
		if !ok {
			return nil, errors.New("output_resources must be a list")
		}
		for i, resource := range resources {
			node, _ := resource.(*yaml.Node)
			if err := collector.collect(fmt.Sprintf("output_resources[%d]", i), node); err != nil {
				return nil, err
			}
		}
	}
	if len(collector.configs) == 0 {
		return nil, errors.New("no Restate output found in pipeline YAML")
	}
	if field, err := query.FieldAtPath("pipeline", "processors"); err == nil {
		value, _ := field.FieldAny()
		if processors, ok := value.([]any); ok && len(processors) > 0 {
			for i, block := range collector.configs {
				collector.configs[i].checkProcessors = strings.Contains(block.config.IdempotencyKey, "json(")
			}
		}
	}
	return collector.configs, nil
}

type outputCollector struct {
	configs []restateBlock
	active  map[*yaml.Node]bool
	visits  int
}

func (c *outputCollector) collect(path string, node *yaml.Node) error {
	if node != nil && node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node == nil || node.Kind != yaml.MappingNode {
		return fmt.Errorf("%s must be an output mapping", path)
	}
	if c.active[node] {
		return fmt.Errorf("%s contains a recursive output alias", path)
	}
	if len(c.active) >= maxOutputDepth {
		return fmt.Errorf("output nesting exceeds %d levels", maxOutputDepth)
	}
	if c.visits >= maxOutputVisits {
		return fmt.Errorf("pipeline exceeds %d output visits after resolving aliases", maxOutputVisits)
	}
	c.visits++
	c.active[node] = true
	defer delete(c.active, node)

	type wrapper struct{ Output yaml.Node }
	var component struct {
		Restate       yaml.Node
		Retry         wrapper
		DropOn        wrapper   `yaml:"drop_on"`
		RejectErrored yaml.Node `yaml:"reject_errored"`
		Broker        struct{ Outputs []yaml.Node }
		Fallback      []yaml.Node
		Switch        struct{ Cases []wrapper }
	}
	if node.Decode(&component) != nil {
		return fmt.Errorf("%s must be an output mapping", path)
	}
	if component.Restate.Kind != 0 {
		cfg, err := parseRestateConfig(&component.Restate)
		if err != nil {
			return fmt.Errorf("%s.restate: %w", path, err)
		}
		c.configs = append(c.configs, restateBlock{path: path + ".restate", config: cfg})
	}
	for _, nested := range []struct {
		path string
		node *yaml.Node
	}{
		{"retry.output", &component.Retry.Output},
		{"drop_on.output", &component.DropOn.Output},
		{"reject_errored", &component.RejectErrored},
	} {
		if nested.node.Kind != 0 {
			if err := c.collect(path+"."+nested.path, nested.node); err != nil {
				return err
			}
		}
	}
	for _, list := range []struct {
		path    string
		outputs []yaml.Node
	}{{"broker.outputs", component.Broker.Outputs}, {"fallback", component.Fallback}} {
		for i := range list.outputs {
			if err := c.collect(fmt.Sprintf("%s.%s[%d]", path, list.path, i), &list.outputs[i]); err != nil {
				return err
			}
		}
	}
	for i, branch := range component.Switch.Cases {
		if branch.Output.Kind != 0 {
			if err := c.collect(fmt.Sprintf("%s.switch.cases[%d].output", path, i), &branch.Output); err != nil {
				return err
			}
		}
	}
	return nil
}

func parseRestateConfig(node *yaml.Node) (output.Config, error) {
	cfg := output.DefaultConfig()
	var fields map[string]yaml.Node
	if err := node.Decode(&fields); err != nil || fields == nil {
		return cfg, errors.New("expected a mapping of Restate fields")
	}
	// Use RPC field names but decode scalars directly into their expected YAML
	// types, as Connect does. An unquoted date can therefore be a namespace.
	config := reflect.ValueOf(&cfg).Elem()
	for i := range config.NumField() {
		name, _, _ := strings.Cut(config.Type().Field(i).Tag.Get("json"), ",")
		if field, ok := fields[name]; ok {
			target := config.Field(i)
			target.SetZero()
			if err := field.Decode(target.Addr().Interface()); err != nil {
				return cfg, fmt.Errorf("%s has an invalid type", name)
			}
			delete(fields, name)
		}
	}
	if len(fields) != 0 {
		return cfg, errors.New("contains an unknown Restate field")
	}
	return cfg, nil
}
