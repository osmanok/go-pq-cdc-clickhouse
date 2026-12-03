package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// ReadConfigFile loads a Config from a YAML (.yml/.yaml) or JSON (.json) file
// with environment variable expansion (${VAR} / $VAR).
func ReadConfigFile(path string) (Config, error) {
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".yaml", ".yml":
		return ReadConfigYAML(path)
	case ".json":
		return ReadConfigJSON(path)
	default:
		return Config{}, fmt.Errorf("unsupported config file extension %q (expected .yaml, .yml, or .json)", ext)
	}
}

// ReadConfigYAML reads and parses a YAML config file with environment variable expansion.
func ReadConfigYAML(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read yaml config: %w", err)
	}

	expanded := os.ExpandEnv(string(b))
	var cfg Config
	if err := yaml.Unmarshal([]byte(expanded), &cfg); err != nil {
		return Config{}, fmt.Errorf("yaml config parse: %w", err)
	}
	return cfg, nil
}

// ReadConfigJSON reads and parses a JSON config file with environment variable expansion.
func ReadConfigJSON(path string) (Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read json config: %w", err)
	}

	expanded := os.ExpandEnv(string(b))
	var cfg Config
	if err := json.Unmarshal([]byte(expanded), &cfg); err != nil {
		return Config{}, fmt.Errorf("json config parse: %w", err)
	}
	return cfg, nil
}
