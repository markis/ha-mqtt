package healthcheck

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewWithoutPathReturnsNil(t *testing.T) {
	if file := New("", slog.New(slog.DiscardHandler)); file != nil {
		t.Fatalf("New(\"\") = %v, want nil", file)
	}
}

func TestNilFileIsNoOp(t *testing.T) {
	var file *File

	if file.Path() != "" {
		t.Errorf("nil Path() = %q, want empty", file.Path())
	}
	if err := file.Touch(); err != nil {
		t.Errorf("nil Touch() = %v, want nil", err)
	}
}

func TestTouchCreatesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "healthy")
	file := New(path, slog.New(slog.DiscardHandler))

	if file.Path() != path {
		t.Errorf("Path() = %q, want %q", file.Path(), path)
	}

	if err := file.Touch(); err != nil {
		t.Fatalf("Touch() failed: %v", err)
	}

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("health check file not created: %v", err)
	}
}

func TestTouchUpdatesModificationTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "healthy")
	file := New(path, slog.New(slog.DiscardHandler))

	if err := file.Touch(); err != nil {
		t.Fatalf("Touch() failed: %v", err)
	}

	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("failed to backdate file: %v", err)
	}

	if err := file.Touch(); err != nil {
		t.Fatalf("Touch() failed: %v", err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("failed to stat file: %v", err)
	}
	if time.Since(info.ModTime()) > time.Minute {
		t.Errorf("modification time not refreshed: %v", info.ModTime())
	}
}

func TestTouchFailsOnUnwritableDirectory(t *testing.T) {
	file := New(filepath.Join(t.TempDir(), "missing", "healthy"), slog.New(slog.DiscardHandler))

	if err := file.Touch(); err == nil {
		t.Fatal("Touch() succeeded in a missing directory, want error")
	}
}
