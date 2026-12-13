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

// setStartErr changes what the next Start returns.
func (f *fakeSource[M]) setStartErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startErr = err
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

func TestHandleMessageTouchesHeartbeatOnlyOnSuccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "healthy")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("failed to create health check file: %v", err)
	}

	stale := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, stale, stale); err != nil {
		t.Fatalf("failed to age health check file: %v", err)
	}

	handlerErr := errMQTTDown
	runner := newTestRunner(t, Options[int]{
		Source:        newFakeSource[int](),
		HandleMessage: func(int) error { return handlerErr },
		HealthCheck:   healthcheck.New(path, slog.New(slog.DiscardHandler)),
	})

	runner.handleMessage(1)

	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("failed to stat health check file: %v", err)
	}
	if !info.ModTime().Equal(stale) {
		t.Error("a failed HandleMessage touched the heartbeat, so the bridge looks healthy while every publish fails")
	}

	handlerErr = nil
	runner.handleMessage(2)

	info, err = os.Stat(path)
	if err != nil {
		t.Fatalf("failed to stat health check file: %v", err)
	}
	if !info.ModTime().After(stale) {
		t.Error("a successful HandleMessage did not touch the heartbeat")
	}
}

func TestSleepModeKeepsHeartbeatFresh(t *testing.T) {
	path := filepath.Join(t.TempDir(), "healthy")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatalf("failed to create health check file: %v", err)
	}

	stale := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, stale, stale); err != nil {
		t.Fatalf("failed to age health check file: %v", err)
	}

	runner := newTestRunner(t, Options[int]{
		Source:        newFakeSource[int](),
		HandleMessage: func(int) error { return nil },
		HealthCheck:   healthcheck.New(path, slog.New(slog.DiscardHandler)),
		SleepFor:      100 * time.Millisecond,
		CheckInterval: 10 * time.Millisecond,
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.enterSleepMode(t.Context()) }()

	// Nothing else touches the file while the source is stopped, so the sleep
	// itself must keep it fresh for health checks with a shorter threshold.
	waitUntil(t, func() bool {
		info, err := os.Stat(path)
		return err == nil && info.ModTime().After(stale)
	})

	if err := waitFor(t, returned); err != nil {
		t.Fatalf("enterSleepMode() error = %v, want nil", err)
	}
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
		Source:         source,
		HandleMessage:  func(int) error { return nil },
		RestartBackoff: time.Millisecond,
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
		Source:         source,
		HandleMessage:  func(int) error { return nil },
		RestartBackoff: time.Millisecond,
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

func TestRestartBackoffGrowsAndCaps(t *testing.T) {
	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:             source,
		HandleMessage:      func(int) error { return nil },
		RestartBackoff:     5 * time.Millisecond,
		RestartBackoffMax:  10 * time.Millisecond,
		RestartStableAfter: time.Hour,
	})

	ctx := t.Context()

	for attempt, want := range []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 10 * time.Millisecond} {
		if err := runner.restartSource(ctx); err != nil {
			t.Fatalf("restartSource() failed: %v", err)
		}
		if runner.restartBackoff != want {
			t.Errorf("restart %d backoff = %v, want %v", attempt+1, runner.restartBackoff, want)
		}
	}
}

func TestRestartBackoffResetsAfterStableRun(t *testing.T) {
	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:             source,
		HandleMessage:      func(int) error { return nil },
		RestartBackoff:     5 * time.Millisecond,
		RestartBackoffMax:  time.Second,
		RestartStableAfter: time.Minute,
	})

	// The previous run stayed up far longer than RestartStableAfter.
	runner.restartBackoff = 500 * time.Millisecond
	runner.startedAt = time.Now().Add(-2 * time.Hour)

	if err := runner.restartSource(t.Context()); err != nil {
		t.Fatalf("restartSource() failed: %v", err)
	}
	if runner.restartBackoff != 5*time.Millisecond {
		t.Errorf("backoff after a stable run = %v, want the base 5ms", runner.restartBackoff)
	}
}

func TestRunLoopThrottlesImmediateFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:             source,
		HandleMessage:      func(int) error { return nil },
		CheckInterval:      time.Hour,
		RestartBackoff:     20 * time.Millisecond,
		RestartBackoffMax:  20 * time.Millisecond,
		RestartStableAfter: time.Hour,
	})

	go func() { _ = runner.runLoop(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	// The source keeps erroring immediately, like a dongle that enumerates and
	// then fails. Without a backoff this restarts thousands of times.
	go func() {
		for {
			select {
			case source.errChan <- errDecoderFailed:
			case <-ctx.Done():
				return
			}
		}
	}()

	time.Sleep(120 * time.Millisecond)

	if starts, _ := source.counts(); starts > 10 {
		t.Errorf("starts = %d in 120ms, want the restart backoff to throttle the loop", starts)
	}
}

func TestSourceStoppingWhileAllDevicesReportedIsRestarted(t *testing.T) {
	// A stop the runner requests for sleep is not delivered on the done
	// channel (the loop is inside the sleep and re-fetches the channels), so a
	// done signal with ShouldSleep true is a crash, not a sleep entry.
	ctx := t.Context()

	source := newFakeSource[int]()
	slept := make(chan struct{}, 1)

	runner := newTestRunner(t, Options[int]{
		Source:         source,
		HandleMessage:  func(int) error { return nil },
		ShouldSleep:    func() bool { return true },
		SleepFor:       time.Hour,
		CheckInterval:  time.Hour,
		RestartBackoff: time.Millisecond,
		OnSleep:        func() { slept <- struct{}{} },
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

	select {
	case <-slept:
		t.Error("a crashed source was treated as a planned sleep entry")
	default:
	}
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

func TestRunLoopSkipsRestartWhenCanceledDuringSleep(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := newFakeSource[int]()
	slept := make(chan struct{}, 1)

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		ShouldSleep:   func() bool { return true },
		SleepFor:      testTimeout,
		CheckInterval: time.Millisecond,
		OnSleep:       func() { slept <- struct{}{} },
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.runLoop(ctx) }()

	waitFor(t, slept)

	// Canceling during the sleep must end the run, not restart the source for
	// the moment between the sleep returning and the loop observing ctx.Done.
	cancel()

	select {
	case err := <-returned:
		if err != nil {
			t.Fatalf("runLoop() error = %v, want nil", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("runLoop() did not return after cancellation")
	}

	if starts, stops := source.counts(); starts != 1 || stops != 1 {
		t.Errorf("starts, stops = %d, %d, want 1, 1", starts, stops)
	}
}

func TestRunLoopIgnoresClosedChannels(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := newFakeSource[int]()
	handled := make(chan int, 8)

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(msg int) error { handled <- msg; return nil },
		CheckInterval: time.Millisecond,
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.runLoop(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	// A source may close its channels when it stops; that must not read as a
	// zero-value message, a nil error or an unexpected stop.
	close(source.msgChan)
	close(source.errChan)
	close(source.doneChan)

	// Let several ticks pass so a spinning loop would restart the source.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-returned:
		if err != nil {
			t.Fatalf("runLoop() error = %v, want nil", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("runLoop() did not return after cancellation")
	}

	select {
	case msg := <-handled:
		t.Fatalf("HandleMessage called with %d from a closed channel", msg)
	default:
	}

	if starts, stops := source.counts(); starts != 1 || stops != 0 {
		t.Errorf("starts, stops = %d, %d, want 1, 0", starts, stops)
	}
}

func TestPeriodicCheckDoesNotSleepAfterCancellation(t *testing.T) {
	// A tick can win the select against ctx.Done. The check must not enter
	// sleep mode then, or shutdown stops the source a second time.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		ShouldSleep:   func() bool { return true },
		SleepFor:      time.Second,
	})

	runner.handlePeriodicCheck(ctx)

	if _, stops := source.counts(); stops != 0 {
		t.Errorf("stops = %d, want 0 after cancellation", stops)
	}
}

func TestEnsureRunningDoesNotStartAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	if err := runner.ensureRunning(ctx); err != nil {
		t.Fatalf("ensureRunning() error = %v, want nil", err)
	}

	if starts, _ := source.counts(); starts != 0 {
		t.Errorf("starts = %d, want 0", starts)
	}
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

func TestShutdownCancelsRun(t *testing.T) {
	// Shutdown is documented as callable from any goroutine; it must end Run
	// rather than leave the loop (and the source) running.
	source := newFakeSource[int]()

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		CheckInterval: 20 * time.Millisecond,
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.Run(t.Context()) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	runner.Shutdown()

	select {
	case err := <-returned:
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Run() did not return after Shutdown()")
	}

	if starts, stops := source.counts(); starts != 1 || stops != 1 {
		t.Errorf("starts, stops = %d, %d, want 1, 1", starts, stops)
	}
	if source.IsRunning() {
		t.Error("source is still running after Shutdown()")
	}
}

func TestRunnerCanRunAgain(t *testing.T) {
	source := newFakeSource[int]()
	startCalls := 0

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
		OnStart:       func() error { startCalls++; return nil },
	})

	// The first run ends immediately: ensureRunning refuses a canceled context.
	firstCtx, firstCancel := context.WithCancel(t.Context())
	firstCancel()
	if err := runner.Run(firstCtx); err != nil {
		t.Fatalf("first Run() error = %v, want nil", err)
	}

	// A later Run must start the source and run OnStart again instead of
	// silently doing nothing.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	returned := make(chan error, 1)
	go func() { returned <- runner.Run(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	cancel()

	if err := waitFor(t, returned); err != nil {
		t.Fatalf("second Run() error = %v, want nil", err)
	}
	if startCalls != 2 {
		t.Errorf("OnStart calls = %d, want 2", startCalls)
	}
}

func TestConcurrentRunReturnsError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.Run(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	if err := runner.Run(t.Context()); !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("concurrent Run() error = %v, want %v", err, ErrAlreadyRunning)
	}

	cancel()

	if err := waitFor(t, returned); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
}

func TestShutdownBeforeRunDoesNotStartSource(t *testing.T) {
	source := newFakeSource[int]()

	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	runner.Shutdown()

	if err := runner.Run(t.Context()); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	if starts, _ := source.counts(); starts != 0 {
		t.Errorf("starts = %d, want 0", starts)
	}
}

func TestRunReturnsStartError(t *testing.T) {
	startErr := errMQTTDown

	runner := newTestRunner(t, Options[int]{
		Source:        newFakeSource[int](),
		HandleMessage: func(int) error { return nil },
		OnStart:       func() error { return startErr },
	})

	err := runner.Run(t.Context())
	if !errors.Is(err, startErr) {
		t.Fatalf("Run() error = %v, want %v", err, startErr)
	}
}

func TestRunStopsOnContextCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:        source,
		HandleMessage: func(int) error { return nil },
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.Run(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	cancel()

	if err := waitFor(t, returned); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	if _, stops := source.counts(); stops != 1 {
		t.Errorf("stops = %d, want 1", stops)
	}
}

func TestRunCallsShutdownWhenOnStartFails(t *testing.T) {
	// A partially started bridge must be cleaned up even when OnStart fails.
	shutdowns := 0

	runner := newTestRunner(t, Options[int]{
		Source:        newFakeSource[int](),
		HandleMessage: func(int) error { return nil },
		OnStart:       func() error { return errMQTTDown },
		OnShutdown:    func() { shutdowns++ },
	})

	err := runner.Run(t.Context())
	if !errors.Is(err, errMQTTDown) {
		t.Fatalf("Run() error = %v, want %v", err, errMQTTDown)
	}
	if shutdowns != 1 {
		t.Errorf("OnShutdown ran %d times after a failed OnStart, want 1", shutdowns)
	}
}

func TestRunLoopReturnsWhenSourceCannotRestart(t *testing.T) {
	ctx := t.Context()

	source := newFakeSource[int]()
	runner := newTestRunner(t, Options[int]{
		Source:         source,
		HandleMessage:  func(int) error { return nil },
		RestartBackoff: time.Millisecond,
	})

	returned := make(chan error, 1)
	go func() { returned <- runner.runLoop(ctx) }()

	waitUntil(t, func() bool {
		starts, _ := source.counts()
		return starts == 1
	})

	// The first start succeeded; the source now fails to come back.
	source.setStartErr(errNoAdapter)
	source.errChan <- errDecoderFailed

	if err := waitFor(t, returned); !errors.Is(err, errNoAdapter) {
		t.Fatalf("runLoop() error = %v, want %v", err, errNoAdapter)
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
