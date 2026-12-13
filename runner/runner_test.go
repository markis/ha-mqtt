package runner

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/markis/ha-mqtt/healthcheck"
)

const testTimeout = 2 * time.Second

// Test errors are static so err113 stays quiet.
var (
	errDecoderFailed = errors.New("decoder failed")
	errMQTTDown      = errors.New("mqtt unavailable")
	errNoAdapter     = errors.New("no adapter")
)

// fakeSource is an in-memory Source.
type fakeSource[M any] struct {
	mu         sync.Mutex
	starts     int
	stops      int
	running    bool
	startErr   error
	onAcquired func()

	msgChan  chan M
	errChan  chan error
	doneChan chan struct{}
}

func newFakeSource[M any]() *fakeSource[M] {
	return &fakeSource[M]{
		msgChan:  make(chan M),
		errChan:  make(chan error),
		doneChan: make(chan struct{}),
	}
}

func (f *fakeSource[M]) Start(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.startErr != nil {
		return f.startErr
	}

	f.starts++
	f.running = true

	return nil
}

func (f *fakeSource[M]) Stop() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.stops++
	f.running = false

	return nil
}

func (f *fakeSource[M]) IsRunning() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.running
}

func (f *fakeSource[M]) Channels() (<-chan M, <-chan error, <-chan struct{}) {
	return f.msgChan, f.errChan, f.doneChan
}

func (f *fakeSource[M]) SetOnDeviceAcquired(fn func()) {
	f.onAcquired = fn
}

// counts returns the number of starts and stops observed.
func (f *fakeSource[M]) counts() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.starts, f.stops
}

// markStopped simulates a decoder that stopped on its own, as it does before
// signaling the done channel.
func (f *fakeSource[M]) markStopped() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.running = false
}

// newTestRunner builds a Runner with a discarding logger.
func newTestRunner[M any](t *testing.T, opts Options[M]) *Runner[M] {
	t.Helper()

	if opts.Name == "" {
		opts.Name = "testapp"
	}
	opts.Logger = slog.New(slog.DiscardHandler)

	runner, err := New(opts)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	return runner
}

// waitUntil polls condition until it holds or the test times out.
func waitUntil(t *testing.T, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}

	t.Fatal("condition not met before timeout")
}

// waitFor receives one value or fails the test.
func waitFor[T any](t *testing.T, ch <-chan T) T {
	t.Helper()

	select {
	case value := <-ch:
		return value
	case <-time.After(testTimeout):
		t.Fatal("timed out waiting for event")
		var zero T
		return zero
	}
}

func TestNewRequiresSourceAndHandler(t *testing.T) {
	if _, err := New[int](Options[int]{}); !errors.Is(err, ErrSourceRequired) {
		t.Fatalf("New() error = %v, want %v", err, ErrSourceRequired)
	}

	if _, err := New(Options[int]{Source: newFakeSource[int]()}); !errors.Is(err, ErrHandlerRequired) {
		t.Fatalf("New() error = %v, want %v", err, ErrHandlerRequired)
	}
}

func TestNewWiresAcquisitionHealthCheck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "healthy")
	source := newFakeSource[int]()

	newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		HealthCheck:   healthcheck.New(path, slog.New(slog.DiscardHandler)),
	})

	if source.onAcquired == nil {
		t.Fatal("New() did not register an acquisition callback")
	}

	source.onAcquired()

	waitUntil(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	})
}

func TestRunLoopHandlesMessages(t *testing.T) {
	ctx := t.Context()

	source := newFakeSource[int]()
	handled := make(chan int, 1)

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(msg int) error { handled <- msg; return nil },
	})

	go func() { _ = runner.runLoop(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	source.msgChan <- 42

	if got := waitFor(t, handled); got != 42 {
		t.Errorf("handled message = %d, want 42", got)
	}
}

func TestRunLoopRestartsAfterError(t *testing.T) {
	ctx := t.Context()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	go func() { _ = runner.runLoop(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	source.errChan <- errDecoderFailed

	waitUntil(t, func() bool {
		starts, stops := source.counts()
		return starts == 2 && stops == 1
	})
}

func TestRunLoopRestartsAfterUnexpectedStop(t *testing.T) {
	ctx := t.Context()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	go func() { _ = runner.runLoop(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	source.markStopped()
	source.doneChan <- struct{}{}

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 2
	})
}

func TestRunLoopEntersSleepModeAndResumes(t *testing.T) {
	ctx := t.Context()

	source := newFakeSource[int]()
	slept := make(chan struct{}, 1)

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		ShouldSleep:   func() bool { return true },
		SleepFor:      10 * time.Millisecond,
		CheckInterval: time.Millisecond,
		OnSleep:       func() { slept <- struct{}{} },
	})

	go func() { _ = runner.runLoop(ctx) }()

	waitFor(t, slept)

	waitUntil(t, func() bool {
		starts, stops := source.counts()
		return starts >= 2 && stops >= 1
	})
}

func TestShutdownRunsHooksOnce(t *testing.T) {
	source := newFakeSource[int]()
	shutdowns := make(chan struct{}, 1)

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		OnShutdown:    func() { shutdowns <- struct{}{} },
	})

	runner.Shutdown()
	runner.Shutdown()

	waitFor(t, shutdowns)

	if _, stops := source.counts(); stops != 1 {
		t.Errorf("stops = %d, want 1", stops)
	}
}

func TestRunReturnsStartError(t *testing.T) {
	startErr := errMQTTDown

	runner := newTestRunner(t, Options[int]{
		Source:        newFakeSource[int](),
		HandleMessage: func(int) error { return nil },
		OnStart:       func() error { return startErr },
	})

	err := runner.Run()
	if !errors.Is(err, startErr) {
		t.Fatalf("Run() error = %v, want %v", err, startErr)
	}
}

func TestRunLoopFailsWhenSourceCannotStart(t *testing.T) {
	ctx := t.Context()

	source := newFakeSource[int]()
	source.startErr = errNoAdapter

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	if err := runner.runLoop(ctx); err == nil {
		t.Fatal("runLoop() succeeded, want the start error")
	}
}

func TestCheckIntervalDefault(t *testing.T) {
	runner := newTestRunner(t, Options[int]{
		Source:        newFakeSource[int](),
		HandleMessage: func(int) error { return nil },
	})

	if got := runner.checkInterval(); got != DefaultCheckInterval {
		t.Errorf("checkInterval() = %v, want %v", got, DefaultCheckInterval)
	}
}
