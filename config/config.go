package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/creasty/defaults"
	"gopkg.in/yaml.v3"
)

// Static errors returned while locating, reading and validating a
// configuration file.
var (
	ErrConfigNotFound    = errors.New("configuration file not found")
	ErrUnsupportedFormat = errors.New("unsupported configuration file format")
	ErrFileRead          = errors.New("unable to read configuration file")
	ErrJSONFormat        = errors.New("invalid JSON format")
	ErrYAMLFormat        = errors.New("invalid YAML format")
	ErrInvalidVerbosity  = errors.New("invalid verbosity level")
)

// Locate returns path when it names an existing file. When path is empty it
// returns the first existing file in searchPaths.
func Locate(path string, searchPaths []string) (string, error) {
	if path != "" {
		if !fileExists(path) {
			return "", fmt.Errorf("%w: %s", ErrConfigNotFound, path)
		}
		return path, nil
	}

	for _, candidate := range searchPaths {
		if fileExists(candidate) {
			return candidate, nil
		}
	}

	return "", fmt.Errorf("%w in search paths: %v", ErrConfigNotFound, searchPaths)
}

// Load decodes the configuration file at path into target. Struct-tag
// defaults are applied before decoding, so fields absent from the file keep
// their defaults. The format is chosen by file extension: JSON or YAML.
func Load(path string, target any) error {
	// Clean the path to prevent directory traversal
	cleanPath := filepath.Clean(path)

	data, err := os.ReadFile(cleanPath)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrFileRead, err)
	}

	if defaultsErr := defaults.Set(target); defaultsErr != nil {
		return fmt.Errorf("failed to set default values: %w", defaultsErr)
	}

	ext := strings.ToLower(filepath.Ext(cleanPath))

	switch ext {
	case ".json":
		if err := json.Unmarshal(data, target); err != nil {
			return fmt.Errorf("%w: %w", ErrJSONFormat, err)
		}
	case ".yaml", ".yml":
		if err := yaml.Unmarshal(data, target); err != nil {
			return fmt.Errorf("%w: %w", ErrYAMLFormat, err)
		}
	default:
		return fmt.Errorf("%w: %s", ErrUnsupportedFormat, ext)
	}

	return nil
}

// ValidVerbosityLevels returns the accepted values of a verbosity setting.
func ValidVerbosityLevels() []string {
	return []string{"none", "error", "warning", "info", "debug"}
}

// ValidateVerbosity returns ErrInvalidVerbosity when level is not one of
// ValidVerbosityLevels.
func ValidateVerbosity(level string) error {
	if !slices.Contains(ValidVerbosityLevels(), level) {
		return fmt.Errorf("%w %q, must be one of: %v", ErrInvalidVerbosity, level, ValidVerbosityLevels())
	}
	return nil
}

// fileExists reports whether path names an existing file rather than a
// directory. Paths that cannot be inspected are treated as absent.
func fileExists(path string) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return !info.IsDir()
}
