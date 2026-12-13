// Package healthcheck maintains the heartbeat file that container health
// checks poll.
//
// The file's modification time is the liveness signal: every successful
// device acquisition and every published reading touches it, so a restart or
// a stuck decoder is visible to Docker long before a container restart.
package healthcheck

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"time"
)

// File is a heartbeat file. A nil *File is a valid no-op value, so callers do
// not need to test whether a health check file is configured.
type File struct {
	path   string
	logger *slog.Logger
}

// New returns a heartbeat writer for path, or nil when path is empty.
func New(path string, logger *slog.Logger) *File {
	if path == "" {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &File{path: filepath.Clean(path), logger: logger}
}

// Path returns the monitored file path, or an empty string when the receiver
// is nil.
func (f *File) Path() string {
	if f == nil {
		return ""
	}
	return f.path
}

// Touch updates the file's modification time, creating it when missing. It is
// a no-op on a nil receiver.
func (f *File) Touch() error {
	if f == nil {
		return nil
	}

	now := time.Now()

	err := os.Chtimes(f.path, now, now)
	if err == nil {
		f.logger.Debug("Health check file touched", "file", f.path)
		return nil
	}

	if !os.IsNotExist(err) {
		return fmt.Errorf("failed to update health check file: %w", err)
	}

	file, err := os.Create(f.path)
	if err != nil {
		return fmt.Errorf("failed to create health check file: %w", err)
	}
	if closeErr := file.Close(); closeErr != nil {
		return fmt.Errorf("failed to close health check file: %w", closeErr)
	}

	f.logger.Debug("Health check file created", "file", f.path)
	return nil
}
